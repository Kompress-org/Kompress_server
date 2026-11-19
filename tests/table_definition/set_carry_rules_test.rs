use crate::common::{
    SingleColumnAliasChange, set_single_column_alias, setup_isolated_db, superadmin_request,
    unique_profile_name,
};
use common::carry::{CarryDestination, CarryRule, CarryTransfer};
use common::proto::komp_ac::carry_rules::SetCarryRulesRequest;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, CopyProfileRequest, GetProfileDetailsRequest, PostTableDefinitionRequest,
    TableDetail,
};
use server::db::DatabaseContext;
use server::table_definition::{
    copy_profile, get_profile_details, post_table_definition, set_carry_rules,
};
use tonic::Code;

async fn create_table(pool: &DatabaseContext, profile: &str, table: &str, columns: &[(&str, &str)]) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            columns: columns
                .iter()
                .map(|(name, field_type)| ColumnDefinition {
                    name: (*name).into(),
                    field_type: (*field_type).into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
    )
    .await
    .expect("create table");
}

async fn records(pool: &DatabaseContext, profile: &str) -> TableDetail {
    get_profile_details(
        pool,
        superadmin_request(GetProfileDetailsRequest { profile_name: profile.into() }),
    )
    .await
    .expect("read profile details")
    .into_inner()
    .tables
    .into_iter()
    .find(|table| table.name == "records")
    .expect("records table")
}

fn transfer(destination: CarryDestination, field: &str, rule: CarryRule) -> CarryTransfer {
    CarryTransfer {
        destination,
        fields: [(field.into(), rule)].into(),
    }
}

#[tokio::test]
#[parallel(db)]
async fn carry_rules_are_validated_versioned_and_shared_in_profile_details() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name();
    create_table(&pool, &profile, "parents", &[("Label", "text")]).await;
    create_table(
        &pool,
        &profile,
        "records",
        &[("Note", "text"), ("Date", "date"), ("Parent", "link(parents)")],
    )
    .await;
    create_table(
        &pool,
        &profile,
        "children",
        &[("Label", "text"), ("Record", "link(records)"), ("Other", "link(parents)")],
    )
    .await;
    let initial = records(&pool, &profile).await;
    assert!(initial.carry_rules.is_empty());

    let transfers = [
        transfer(CarryDestination::This, "Date", CarryRule::Today),
        transfer(
            CarryDestination::Child { table: "children".into(), link_column: "Record".into() },
            "Label",
            CarryRule::Increment { source: "Note".into() },
        ),
        transfer(
            CarryDestination::Parent { link_column: "Parent".into() },
            "Label",
            CarryRule::Copy { source: "Note".into() },
        ),
    ];
    let mut request = SetCarryRulesRequest {
        profile_name: profile.clone(),
        table_name: "records".into(),
        transfers: transfers.iter().map(Into::into).collect(),
        expected_row_version: initial.row_version,
    };
    let saved = set_carry_rules(&pool, request.clone()).await.expect("save carry rules");
    assert_eq!(saved.row_version, initial.row_version + 1);
    let table = records(&pool, &profile).await;
    assert_eq!(table.row_version, saved.row_version);
    assert_eq!(table.carry_rules, request.transfers);

    let stale = set_carry_rules(&pool, request.clone()).await.expect_err("reject stale version");
    assert_eq!(stale.code(), Code::FailedPrecondition);
    request.expected_row_version = saved.row_version;

    let mut same_rules = request.clone();
    same_rules.transfers[0].fields[0].field = "date".into();
    let unchanged = set_carry_rules(&pool, same_rules).await.expect("save equivalent rules");
    assert_eq!(unchanged.row_version, saved.row_version);

    let mut duplicate = transfers[0].clone();
    duplicate.fields.insert("date".into(), CarryRule::Today);
    for invalid in [
        transfer(CarryDestination::This, "Missing", CarryRule::Clear),
        transfer(CarryDestination::This, "1", CarryRule::Clear),
        duplicate,
        transfer(CarryDestination::This, "Note", CarryRule::Today),
        transfer(
            CarryDestination::Child { table: "children".into(), link_column: "Other".into() },
            "Label",
            CarryRule::Clear,
        ),
    ] {
        let error = set_carry_rules(
            &pool,
            SetCarryRulesRequest { transfers: vec![(&invalid).into()], ..request.clone() },
        )
        .await
        .expect_err("reject invalid carry rules");
        assert_eq!(error.code(), Code::InvalidArgument);
    }
    let table = records(&pool, &profile).await;
    assert_eq!(table.row_version, saved.row_version);
    assert_eq!(table.carry_rules, request.transfers);

    let copied_profile = unique_profile_name();
    copy_profile(
        &pool,
        CopyProfileRequest {
            source_profile_name: profile.clone(),
            target_profile_name: copied_profile.clone(),
            table_names: Vec::new(),
        },
    )
    .await
    .expect("copy profile with carry rules");
    let copied = records(&pool, &copied_profile).await;
    assert_ne!(copied.id, initial.id);
    assert_eq!(copied.carry_rules, request.transfers);

    let renamed = set_single_column_alias(
        &pool,
        SingleColumnAliasChange {
            profile_name: profile.clone(),
            table_name: "records".into(),
            old_column_name: "Note".into(),
            new_column_name: "Message".into(),
        },
    )
    .await
    .expect("rename the carry source");
    request.transfers[1].fields[0].source = "Message".into();
    request.transfers[2].fields[0].source = "Message".into();
    assert_eq!(records(&pool, &profile).await.carry_rules, request.transfers);

    request.transfers.clear();
    request.expected_row_version = renamed.row_version;
    let cleared = set_carry_rules(&pool, request).await.expect("clear carry rules");
    assert_eq!(cleared.row_version, renamed.row_version + 1);
    assert!(records(&pool, &profile).await.carry_rules.is_empty());
    assert_eq!(records(&pool, &copied_profile).await.carry_rules, copied.carry_rules);
}
