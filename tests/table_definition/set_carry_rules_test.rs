use crate::common::{
    SingleColumnAliasChange, set_single_column_alias, setup_isolated_db, superadmin_request,
    unique_profile_name,
};
use common::carry::{CarryDestination, CarryRule, CarryRules, CarryTransfer};
use common::proto::kompress::carry_rules::{
    ResetMyCarryRulesRequest, SetCarryRulesRequest, SetMyCarryRulesRequest,
};
use common::proto::kompress::table_definition::{
    ColumnDefinition, CopyProfileRequest, GetProfileDetailsRequest, PostTableDefinitionRequest,
    TableDetail,
};
use server::auth::{error::AuthError, jwt::Claims, rbac};
use server::db::DatabaseContext;
use server::table_definition::{
    copy_profile, get_profile_details, post_table_definition, reset_my_carry_rules, set_carry_rules,
    set_my_carry_rules,
};
use tonic::{Code, Request};
use uuid::Uuid;

async fn setup() -> DatabaseContext {
    let pool = setup_isolated_db().await;
    match rbac::init_rbac(&pool).await {
        Ok(()) => {}
        Err(AuthError::ConfigError(message)) if message == "RBAC already initialized" => {}
        Err(error) => panic!("initialize carry rules test RBAC: {error}"),
    }
    pool
}

async fn create_user(pool: &DatabaseContext, username: &str, role: &str) -> Uuid {
    sqlx::query_scalar(
        "INSERT INTO users (username, role, timezone, phone_country) VALUES ($1, $2, 'UTC', 'SK') RETURNING id",
    )
    .bind(username)
    .bind(role)
    .fetch_one(pool)
    .await
    .expect("create carry rules test user")
}

fn user_request<T>(user_id: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(Claims {
        sub: user_id,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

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
    records_for(
        pool,
        superadmin_request(GetProfileDetailsRequest { profile_name: profile.into() }),
    )
    .await
}

async fn records_for(pool: &DatabaseContext, request: Request<GetProfileDetailsRequest>) -> TableDetail {
    get_profile_details(pool, request)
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
    let pool = setup().await;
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
    assert!(initial.carry_rules.as_ref().unwrap().defaults.is_empty());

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
        expected_table_revision: initial.table_revision,
    };
    let admin = create_user(&pool, "carry_admin", rbac::ADMIN).await;
    let denied = set_carry_rules(&pool, user_request(admin, request.clone()))
        .await
        .expect_err("reject defaults saved by an admin");
    assert_eq!(denied.code(), Code::PermissionDenied);

    let saved = set_carry_rules(&pool, superadmin_request(request.clone())).await.expect("save carry rules");
    assert_eq!(saved.table_revision, initial.table_revision + 1);
    let table = records(&pool, &profile).await;
    assert_eq!(table.table_revision, saved.table_revision);
    assert_eq!(table.carry_rules.as_ref().unwrap().defaults, request.transfers);

    let stale = set_carry_rules(&pool, superadmin_request(request.clone())).await.expect_err("reject stale version");
    assert_eq!(stale.code(), Code::FailedPrecondition);
    request.expected_table_revision = saved.table_revision;

    let mut same_rules = request.clone();
    same_rules.transfers[0].fields[0].field = "date".into();
    let unchanged = set_carry_rules(&pool, superadmin_request(same_rules)).await.expect("save equivalent rules");
    assert_eq!(unchanged.table_revision, saved.table_revision);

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
            superadmin_request(SetCarryRulesRequest { transfers: vec![(&invalid).into()], ..request.clone() }),
        )
        .await
        .expect_err("reject invalid carry rules");
        assert_eq!(error.code(), Code::InvalidArgument);
    }
    let table = records(&pool, &profile).await;
    assert_eq!(table.table_revision, saved.table_revision);
    assert_eq!(table.carry_rules.as_ref().unwrap().defaults, request.transfers);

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
    assert_eq!(copied.carry_rules.as_ref().unwrap().defaults, request.transfers);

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
    assert_eq!(records(&pool, &profile).await.carry_rules.unwrap().defaults, request.transfers);

    request.transfers.clear();
    request.expected_table_revision = renamed.table_revision;
    let cleared = set_carry_rules(&pool, superadmin_request(request)).await.expect("clear carry rules");
    assert_eq!(cleared.table_revision, renamed.table_revision + 1);
    assert!(records(&pool, &profile).await.carry_rules.unwrap().defaults.is_empty());
    assert_eq!(records(&pool, &copied_profile).await.carry_rules, copied.carry_rules);
}

#[tokio::test]
#[serial(db)]
async fn personal_carry_rules_override_defaults_and_track_changes() {
    let pool = setup().await;
    let profile = unique_profile_name();
    let copied_profile = unique_profile_name();
    create_table(&pool, &profile, "records", &[("Date", "date")]).await;
    create_table(
        &pool,
        &profile,
        "children",
        &[("Label", "text"), ("Record", "link(records)")],
    )
    .await;
    let user = create_user(&pool, "carry_user", rbac::GUEST).await;
    let other = create_user(&pool, "other_carry_user", rbac::GUEST).await;
    for scope in [&profile, &copied_profile] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, $3)")
            .bind(rbac::GUEST)
            .bind(rbac::table_object(scope, "records"))
            .bind(rbac::action::READ)
            .execute(&pool)
            .await
            .expect("grant read access to records");
    }
    rbac::reload(&pool).await.expect("load carry rules test grants");
    let details = |user, profile: &str| {
        user_request(user, GetProfileDetailsRequest { profile_name: profile.into() })
    };
    let initial = records_for(&pool, details(user, &profile)).await;
    let empty_override = SetMyCarryRulesRequest {
        profile_name: profile.clone(),
        table_name: "records".into(),
        transfers: Vec::new(),
        expected_table_revision: initial.table_revision,
    };
    set_my_carry_rules(&pool, user_request(user, empty_override))
        .await
        .expect("save an override with no stored rules");
    let empty = records_for(&pool, details(user, &profile)).await;
    assert_eq!(empty.table_revision, initial.table_revision);
    assert_eq!(empty.carry_rules.unwrap().mine, Some(Default::default()));

    let today = transfer(CarryDestination::This, "Date", CarryRule::Today);
    let clear = transfer(CarryDestination::This, "Date", CarryRule::Clear);
    let sticky = transfer(CarryDestination::This, "Date", CarryRule::Sticky);
    let hidden = transfer(
        CarryDestination::Child { table: "children".into(), link_column: "Record".into() },
        "Label",
        CarryRule::Clear,
    );
    let mut defaults = SetCarryRulesRequest {
        profile_name: profile.clone(),
        table_name: "records".into(),
        transfers: vec![(&today).into(), (&hidden).into()],
        expected_table_revision: initial.table_revision,
    };
    let saved = set_carry_rules(&pool, superadmin_request(defaults.clone()))
        .await
        .expect("save defaults");
    let mut mine = SetMyCarryRulesRequest {
        profile_name: profile.clone(),
        table_name: "records".into(),
        transfers: vec![(&sticky).into(), (&hidden).into()],
        expected_table_revision: saved.table_revision,
    };
    set_my_carry_rules(&pool, user_request(user, mine.clone()))
        .await
        .expect("save personal rules with read access");

    let own_table = records_for(&pool, details(user, &profile)).await;
    assert_eq!(own_table.table_revision, saved.table_revision);
    let own = CarryRules::try_from(own_table.carry_rules.unwrap()).unwrap();
    assert_eq!(own.effective(), std::slice::from_ref(&sticky));
    assert_eq!(own.mine.as_ref().unwrap().seen_defaults, [today.clone()]);
    assert!(!own.defaults_changed());
    let other_table = records_for(&pool, details(other, &profile)).await;
    assert_eq!(other_table.table_revision, saved.table_revision);
    let other_rules = CarryRules::try_from(other_table.carry_rules.unwrap()).unwrap();
    assert!(other_rules.mine.is_none());
    assert_eq!(other_rules.effective(), std::slice::from_ref(&today));

    defaults.expected_table_revision = saved.table_revision;
    defaults.transfers = vec![(&clear).into()];
    let changed = set_carry_rules(&pool, superadmin_request(defaults))
        .await
        .expect("change defaults");
    let own = records_for(&pool, details(user, &profile)).await;
    let own = CarryRules::try_from(own.carry_rules.unwrap()).unwrap();
    assert!(own.defaults_changed());
    assert_eq!(own.defaults, [clear.clone()]);
    assert_eq!(own.mine.as_ref().unwrap().seen_defaults, [today]);
    assert_eq!(own.effective(), std::slice::from_ref(&sticky));
    let stale = set_my_carry_rules(&pool, user_request(user, mine.clone()))
        .await
        .expect_err("reject personal rules saved against stale defaults");
    assert_eq!(stale.code(), Code::FailedPrecondition);

    copy_profile(
        &pool,
        CopyProfileRequest {
            source_profile_name: profile.clone(),
            target_profile_name: copied_profile.clone(),
            table_names: Vec::new(),
        },
    )
    .await
    .expect("copy profile");
    let copied = records_for(&pool, details(user, &copied_profile)).await;
    let copied = CarryRules::try_from(copied.carry_rules.unwrap()).unwrap();
    assert_eq!(copied.defaults, [clear.clone()]);
    assert!(copied.mine.is_none());

    mine.transfers.clear();
    mine.expected_table_revision = changed.table_revision;
    set_my_carry_rules(&pool, user_request(user, mine)).await.expect("save empty override");
    let own = records_for(&pool, details(user, &profile)).await;
    assert_eq!(own.table_revision, changed.table_revision);
    let own = CarryRules::try_from(own.carry_rules.unwrap()).unwrap();
    assert!(own.effective().is_empty());
    assert_eq!(own.mine.as_ref().unwrap().seen_defaults, [clear.clone()]);
    assert!(!own.defaults_changed());

    reset_my_carry_rules(
        &pool,
        user_request(user, ResetMyCarryRulesRequest { profile_name: profile.clone(), table_name: "records".into() }),
    )
    .await
    .expect("restore defaults");
    let reset = records_for(&pool, details(user, &profile)).await;
    assert_eq!(reset.table_revision, changed.table_revision);
    let reset = CarryRules::try_from(reset.carry_rules.unwrap()).unwrap();
    assert!(reset.mine.is_none());
    assert_eq!(reset.effective(), std::slice::from_ref(&clear));
}
