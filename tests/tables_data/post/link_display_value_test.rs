// tests/tables_data/post/link_display_value_test.rs
//! A link may be given as the name the target table displays its rows under,
//! not only as that row's id. These tests pin what "the name" means -- the
//! target's own `row_display_columns`, joined the way every picker joins them
//! -- and pin the two refusals that keep an unattended import honest: a name
//! nothing answers to, and a name two rows answer to.

use crate::common::{setup_isolated_db, unique_profile_name};
use common::cell_input::value_writes;
use common::proto::kompress::table_definition::{
    ColumnDefinition, PostTableDefinitionRequest, SetRowDisplayColumnsRequest,
};
use common::proto::kompress::table_structure::GetTableImportDescriptorRequest;
use common::proto::kompress::tables_data::tables_data_server::TablesData;
use common::proto::kompress::tables_data::{
    AbortTableDataImportRequest, BeginTableDataImportRequest, CommitTableDataImportRequest,
    GetTableDataRequest, ImportLinkMatch, PostTableDataRequest, StageTableDataImportRequest, TableDataImportRow,
    import_link_match::By,
};
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use server::db::DatabaseContext;
use server::table_definition::{post_table_definition, set_row_display_columns};
use server::table_structure::get_table_import_descriptor;
use server::tables_data::grpc::TablesDataService;
use server::tables_data::{get_table_data, post_table_data};
use std::collections::HashMap;
use tokio::sync::mpsc;
use tonic::Request;
use uuid::Uuid;

const LINK_ALIAS: &str = "category";
const PARENT_TABLE: &str = "categories";
const CHILD_TABLE: &str = "products";

struct LinkedTables {
    pool: DatabaseContext,
    profile_name: String,
}

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        link_conditions: Vec::new(),
        link_mode: 0,
        linked_value: None,
        row_currency: None,
        ledger_postings: Vec::new(),
        child_reference: None,
        accounting: None,
        exchange_rate: None,
        required: false,
        unique: false,
        name: name.to_string(),
        field_type: field_type.to_string(),
        rounding: 0,
        quantity_ledger: false,
        boolean_ledger: 0,
        currency: String::new(),
    }
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

async fn bump_table_definition_revision(
    pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
) {
    sqlx::query(
        r#"UPDATE table_definitions definition
           SET row_display_columns = row_display_columns
           FROM schemas profile
           WHERE profile.id = definition.schema_id
             AND profile.name = $1
             AND definition.table_name = $2"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .execute(pool)
    .await
    .expect("test must change the table definition revision");
}

/// A parent whose rows are displayed under `parent_display_columns`, and a
/// child that links to it.
async fn linked_tables(
    parent_columns: Vec<ColumnDefinition>,
    parent_display_columns: Vec<String>,
) -> LinkedTables {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            profile_name: profile_name.clone(),
            table_name: PARENT_TABLE.to_string(),
            columns: parent_columns,
            row_display_columns: parent_display_columns,
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .expect("parent table must be created");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            profile_name: profile_name.clone(),
            table_name: CHILD_TABLE.to_string(),
            columns: vec![
                column("label", "text"),
                column(LINK_ALIAS, &format!("link({PARENT_TABLE})")),
            ],
            row_display_columns: vec!["label".to_string()],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .expect("child table must be created");

    LinkedTables { pool, profile_name }
}

/// The common shape: one text display column, named `name`.
async fn tables_displayed_by_name() -> LinkedTables {
    linked_tables(vec![column("name", "text")], vec!["name".to_string()]).await
}

async fn insert_parent(context: &LinkedTables, values: &[(&str, &str)]) -> i64 {
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let data = values
        .iter()
        .map(|(column, value)| ((*column).to_string(), text(value)))
        .collect::<HashMap<_, _>>();

    post_table_data(
        &context.pool,
        PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: PARENT_TABLE.to_string(),
            data: value_writes(data),
        },
        &indexer_tx,
    )
    .await
    .expect("parent row must be insertable")
    .inserted_id
}

/// Inserts a child whose link column carries `link_value`, returning what the
/// stored row ended up holding for that link.
async fn insert_child_link(
    context: &LinkedTables,
    label: &str,
    link_value: Value,
) -> Result<String, tonic::Status> {
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let mut data = HashMap::new();
    data.insert("label".to_string(), text(label));
    data.insert(LINK_ALIAS.to_string(), link_value);

    let inserted = post_table_data(
        &context.pool,
        PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: CHILD_TABLE.to_string(),
            data: value_writes(data),
        },
        &indexer_tx,
    )
    .await?;

    let row = get_table_data(
        &context.pool,
        GetTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: CHILD_TABLE.to_string(),
            id: inserted.inserted_id,
        },
    )
    .await
    .expect("the inserted child must be readable");

    Ok(row.data[LINK_ALIAS].clone())
}

#[tokio::test]
#[parallel(db)]
async fn a_link_given_as_the_display_value_stores_that_rows_id() {
    let context = tables_displayed_by_name().await;
    let parent_id = insert_parent(&context, &[("name", "aaa")]).await;

    let stored = insert_child_link(&context, "a product", text("aaa"))
        .await
        .expect("a link given by name must be accepted");

    assert_eq!(
        stored,
        parent_id.to_string(),
        "the link must hold the id of the row displayed as 'aaa'"
    );
}

#[tokio::test]
#[parallel(db)]
async fn an_id_is_still_an_id() {
    // What an export writes is what an import must be able to read back, so a
    // numeric link value has to keep meaning the row id and nothing else.
    let context = tables_displayed_by_name().await;
    let parent_id = insert_parent(&context, &[("name", "aaa")]).await;

    let stored = insert_child_link(&context, "a product", crate::common::link_cell(parent_id))
        .await
        .expect("a link given by id must keep working");

    assert_eq!(stored, parent_id.to_string());
}

#[tokio::test]
#[parallel(db)]
async fn several_display_columns_join_with_single_spaces() {
    let context = linked_tables(
        vec![column("name", "text"), column("ico", "text")],
        vec!["name".to_string(), "ico".to_string()],
    )
    .await;
    let parent_id = insert_parent(&context, &[("name", "Acme s.r.o."), ("ico", "12313")]).await;

    let stored = insert_child_link(&context, "a product", text("Acme s.r.o. 12313"))
        .await
        .expect("the joined display value must be accepted");

    assert_eq!(stored, parent_id.to_string());
}

#[tokio::test]
#[parallel(db)]
async fn an_empty_display_column_drops_out_of_the_name() {
    // A row missing its second display column reads the same as a table that
    // never had one, which is how the label is written everywhere else.
    let context = linked_tables(
        vec![column("name", "text"), column("ico", "text")],
        vec!["name".to_string(), "ico".to_string()],
    )
    .await;
    let parent_id = insert_parent(&context, &[("name", "Acme s.r.o.")]).await;

    let stored = insert_child_link(&context, "a product", text("Acme s.r.o."))
        .await
        .expect("a row with one display value must be nameable by it");

    assert_eq!(stored, parent_id.to_string());
}

#[tokio::test]
#[parallel(db)]
async fn a_name_no_row_answers_to_is_refused() {
    let context = tables_displayed_by_name().await;
    insert_parent(&context, &[("name", "aaa")]).await;

    let error = insert_child_link(&context, "a product", text("bbb"))
        .await
        .expect_err("a name nothing answers to must be refused");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    // The caller has to be able to find the offending cell in their file, so
    // the column, the target table and the value all have to be in the message.
    for expected in [LINK_ALIAS, PARENT_TABLE, "bbb"] {
        assert!(
            error.message().contains(expected),
            "the refusal must name '{expected}', got: {}",
            error.message()
        );
    }
}

#[tokio::test]
#[parallel(db)]
async fn a_name_two_rows_answer_to_is_refused() {
    let context = tables_displayed_by_name().await;
    insert_parent(&context, &[("name", "aaa")]).await;
    insert_parent(&context, &[("name", "aaa")]).await;

    let error = insert_child_link(&context, "a product", text("aaa"))
        .await
        .expect_err("an ambiguous name must be refused rather than resolved to the first row");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error.message().contains("more than one row"),
        "the refusal must say the name is ambiguous, got: {}",
        error.message()
    );
}

#[tokio::test]
#[parallel(db)]
async fn a_target_with_no_display_columns_says_so() {
    let context = linked_tables(vec![column("name", "text")], Vec::new()).await;
    insert_parent(&context, &[("name", "aaa")]).await;

    let error = insert_child_link(&context, "a product", text("aaa"))
        .await
        .expect_err("a target that names no display columns cannot be linked to by name");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error.message().contains("row display columns"),
        "the refusal must point at the missing configuration, got: {}",
        error.message()
    );
}

#[tokio::test]
#[parallel(db)]
async fn a_deleted_row_cannot_be_linked_to_by_name() {
    let context = tables_displayed_by_name().await;
    let parent_id = insert_parent(&context, &[("name", "aaa")]).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{}\".\"{}\" SET deleted = TRUE WHERE id = $1",
        context.profile_name, PARENT_TABLE
    )))
    .bind(parent_id)
    .execute(&context.pool)
    .await
    .expect("the parent row must be markable as deleted");

    let error = insert_child_link(&context, "a product", text("aaa"))
        .await
        .expect_err("a deleted row must not answer to its name");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

fn import_request<T>(actor_id: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(server::auth::jwt::Claims {
        sub: actor_id,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
        .extensions_mut()
        .insert(server::auth::middleware::AuthenticatedUser {
            id: actor_id,
            role: server::auth::rbac::SUPERADMIN.to_string(),
        });
    request
}

#[tokio::test]
#[serial_test::serial(db)]
async fn staged_import_keeps_an_equal_script_override_but_not_an_equal_copy() {
    use crate::common::{automatic_cell, link_cell, manual_cell};
    use crate::tables_data::lifecycle_policy_test::{Fixture, projected};
    use common::proto::kompress::table_definition::LinkMode;
    use common::proto::kompress::table_script::PostTableScriptRequest;
    use common::proto::kompress::table_structure::GetTableImportDescriptorRequest;
    use common::proto::kompress::tables_data::OverrideSource;

    let f = Fixture::new().await;
    let _ = server::auth::rbac::init_rbac(&f.pool).await;
    f.define("cards", vec![column("batch", "text")]).await;
    let mut batch = projected("batch", "card", "batch", LinkMode::Copied);
    batch.linked_value.as_mut().unwrap().overridable = true;
    f.define("lines", vec![column("card", "link(cards)"), batch, column("label", "text")]).await;
    let card = f.post("cards", vec![("batch", text("A"))]).await.unwrap();
    let descriptor = || server::table_structure::get_table_import_descriptor(&f.pool, GetTableImportDescriptorRequest {
        profile_name: f.profile.clone(), table_name: "lines".into(),
    });
    server::table_script::post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id: descriptor().await.unwrap().table_id, target_column: "label".into(),
        script: r#"(steel_get_column "batch")"#.into(),
        enforcement: common::blueprint::ScriptEnforcement::Overridable.to_proto(),
        ..Default::default()
    }).await.unwrap();
    let descriptor = descriptor().await.unwrap();
    for name in ["batch", "label"] {
        let field = descriptor.fields.iter().find(|field| field.name == name).unwrap();
        assert!(field.overridable && field.writable && field.may_omit);
        assert_eq!(field.calculated, name == "label");
    }
    let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&f.pool).await.unwrap();
    let service = TablesDataService { db_pool: f.pool.clone(), indexer_tx: f.indexer.clone() };
    let import_id = service.begin_table_data_import(import_request(actor, BeginTableDataImportRequest {
        profile_name: f.profile.clone(),
    })).await.unwrap().into_inner().import_id;
    let stage = |rows| import_request(actor, StageTableDataImportRequest {
        import_id: import_id.clone(), table_name: "lines".into(), rows,
        table_id: descriptor.table_id,
        expected_import_revision: descriptor.import_revision,
    });
    let row = |fields: Vec<(&str, common::proto::kompress::common::CellWrite)>| {
        let mut data = HashMap::from([("card".to_string(), link_cell(card).into())]);
        data.extend(fields.into_iter().map(|(name, value)| (name.to_owned(), value)));
        TableDataImportRow { data, ..Default::default() }
    };
    for (name, value) in [
        ("batch", text("A").into()), ("label", text("A").into()),
        ("label", Default::default()), ("card", automatic_cell()),
    ] {
        let error = service.stage_table_data_import(stage(vec![row(vec![(name, value)])])).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    service.stage_table_data_import(stage(vec![
        row(vec![("batch", manual_cell(text("A"))), ("label", manual_cell(text("A")))]),
        row(vec![("batch", automatic_cell()), ("label", automatic_cell())]),
        row(Vec::new()),
        row(vec![("batch", manual_cell(text(""))), ("label", manual_cell(text("")))]),
    ])).await.unwrap();
    let committed = service.commit_table_data_import(import_request(actor, CommitTableDataImportRequest { import_id }))
        .await.unwrap().into_inner();
    assert_eq!(committed.inserted_rows, 4);
    let ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE NOT deleted ORDER BY id", f.relation("lines"),
    ))).fetch_all(&*f.pool).await.unwrap();
    assert_eq!(ids.len(), 4);
    for (index, id) in ids.into_iter().enumerate() {
        let saved = get_table_data(&f.pool, GetTableDataRequest {
            profile_name: f.profile.clone(), table_name: "lines".into(), id,
        }).await.unwrap();
        let expected = if index == 3 { "" } else { "A" };
        assert_eq!(saved.data["batch"], expected);
        assert_eq!(saved.data["label"], expected);
        if index == 0 || index == 3 {
            // The first row holds the batch of its card, so only its calculated label is overridden.
            let sources = [("label", OverrideSource::Script), ("batch", OverrideSource::CopiedLinkedValue)];
            let sources = if index == 0 { &sources[..1] } else { &sources[..] };
            assert_eq!(saved.value_overrides.len(), sources.len());
            for &(name, source) in sources {
                let entry = saved.value_overrides.iter().find(|entry| entry.column == name).unwrap();
                assert_eq!(entry.source(), source);
                assert_eq!(entry.overridden_by, Some(actor.to_string()));
                assert!(!entry.overridden_at.is_empty());
                assert_eq!(entry.actual_value, expected);
            }
        } else {
            assert!(saved.value_overrides.is_empty());
        }
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn resolved_table_reads_preserve_links_navigation_and_authorization() {
    use common::proto::kompress::tables_data::{
        GetAdjacentTableDataRequest, GetLastTableDataRequest, GetTableDataByPositionRequest,
        GetTableDataCountRequest, GetRecordVersionRequest, RowIdDirection, RowNavigationMode,
    };

    let context = tables_displayed_by_name().await;
    let _ = server::auth::rbac::init_rbac(&context.pool).await;
    let parent_id = insert_parent(&context, &[("name", "category name")]).await;
    let actor_id: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&context.pool)
        .await
        .unwrap();
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let inserted = post_table_data(
        &context.pool,
        PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: CHILD_TABLE.to_string(),
            data: value_writes([
                ("label".to_string(), text("product name")),
                (LINK_ALIAS.to_string(), crate::common::link_cell(parent_id)),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let service = TablesDataService {
        db_pool: context.pool.clone(),
        indexer_tx,
    };
    let read = GetTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: CHILD_TABLE.to_uppercase(),
        id: inserted.inserted_id,
    };
    crate::tables_data::lifecycle_policy_test::save_named(
        &context.pool, &context.profile_name, CHILD_TABLE, read.id, inserted.record_revision,
    ).await.unwrap();

    let expected = get_table_data(&context.pool, read.clone()).await.unwrap();
    assert_eq!(expected.resolved_links[LINK_ALIAS].id, parent_id);
    let version_id = service.list_record_versions(import_request(actor_id, read.clone()))
        .await.unwrap().into_inner().versions[0].version_id;
    for allowed in [true, false] {
        macro_rules! request {
            ($message:expr) => {{
                let mut request = import_request(actor_id, $message);
                if !allowed {
                    request
                        .extensions_mut()
                        .insert(server::auth::middleware::AuthenticatedUser {
                            id: actor_id,
                            role: format!("ungranted-{actor_id}"),
                        });
                }
                request
            }};
        }
        macro_rules! check {
            ($result:expr, $verify:expr) => {
                match ($result, allowed) {
                    (Ok(response), true) => ($verify)(response.into_inner()),
                    (Err(error), false) => assert_eq!(error.code(), tonic::Code::PermissionDenied),
                    (result, allowed) => {
                        panic!("unexpected read result {result:?}, allowed={allowed}")
                    }
                }
            };
        }
        let check_row = |mut row: common::proto::kompress::tables_data::GetTableDataResponse| {
            if let Some(navigation) = row.navigation.take() {
                assert_eq!(navigation.current, 1);
                assert_eq!(navigation.total, 1);
            }
            assert_eq!(row, expected);
        };
        check!(
            service.get_table_data(request!(read.clone())).await,
            check_row
        );
        check!(
            service
                .get_record_version(request!(GetRecordVersionRequest {
                    profile_name: read.profile_name.clone(),
                    table_name: read.table_name.clone(),
                    id: read.id,
                    version_id,
                }))
                .await,
            |graph: common::proto::kompress::tables_data::RecordVersionGraph| {
                assert_eq!(graph.members[0].row_id, read.id);
                assert_eq!(crate::tables_data::lifecycle_policy_test::field(&graph.members[0], "label"), text("product name"));
            }
        );
        check!(
            service
                .get_table_data_by_position(request!(GetTableDataByPositionRequest {
                    profile_name: read.profile_name.clone(),
                    table_name: read.table_name.clone(),
                    position: 1,
                    navigation_mode: RowNavigationMode::Position as i32,
                    ..Default::default()
                }))
                .await,
            check_row
        );
        check!(
            service
                .get_last_table_data(request!(GetLastTableDataRequest {
                    profile_name: read.profile_name.clone(),
                    table_name: read.table_name.clone(),
                    navigation_mode: RowNavigationMode::Position as i32,
                }))
                .await,
            |response: common::proto::kompress::tables_data::GetLastTableDataResponse| {
                assert_eq!(response.last_id, read.id);
                check_row(response.row.unwrap());
            }
        );
        check!(
            service
                .get_adjacent_table_data(request!(GetAdjacentTableDataRequest {
                    profile_name: read.profile_name.clone(),
                    table_name: read.table_name.clone(),
                    direction: RowIdDirection::Next as i32,
                    navigation_mode: RowNavigationMode::Position as i32,
                    ..Default::default()
                }))
                .await,
            |response: common::proto::kompress::tables_data::GetAdjacentTableDataResponse| {
                check_row(response.row.unwrap());
            }
        );
        check!(
            service
                .get_table_data_count(request!(GetTableDataCountRequest {
                    profile_name: read.profile_name.clone(),
                    table_name: read.table_name.clone(),
                }))
                .await,
            |response: common::proto::kompress::common::CountResponse| {
                assert_eq!(response.count, 1);
            }
        );
    }

    server::tables_data::put_table_data(
        &context.pool,
        common::proto::kompress::tables_data::PutTableDataRequest {
            profile_name: read.profile_name.clone(),
            table_name: read.table_name.clone(),
            id: read.id,
            data: value_writes([("label".to_string(), text("updated product"))]),
            expected_revision: inserted.record_revision,
        },
        &service.indexer_tx,
    )
    .await
    .unwrap();
    let old = service
        .get_record_version(import_request(
            actor_id,
            GetRecordVersionRequest {
                profile_name: read.profile_name.clone(),
                table_name: read.table_name.clone(),
                id: read.id,
                version_id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let saved = &old.members[0];
    assert_eq!(crate::tables_data::lifecycle_policy_test::field(saved, "label"), text("product name"));
    let target = crate::tables_data::lifecycle_policy_test::linked(&old, saved, LINK_ALIAS, false);
    assert_eq!(target.row_id, parent_id);
    assert_eq!(crate::tables_data::lifecycle_policy_test::field(target, "name"), text("category name"));
    let current = service
        .get_table_data(import_request(actor_id, read))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(current.data["label"], "updated product");
    assert!(current.data["row_revision"].parse::<i64>().unwrap() > saved.record_revision);
}

#[tokio::test]
#[parallel(db)]
async fn resolved_table_reads_find_global_tables_and_reject_missing_names() {
    use common::proto::kompress::tables_data::GetTableDataCountRequest;

    let context = tables_displayed_by_name().await;
    let _ = server::auth::rbac::init_rbac(&context.pool).await;
    let actor_id: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&context.pool)
        .await
        .unwrap();
    let table_name = format!("glob_{}", Uuid::new_v4().simple());
    post_table_definition(
        &context.pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: true,
            profile_name: context.profile_name.clone(),
            table_name: table_name.clone(),
            columns: vec![column("name", "text")],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let inserted = post_table_data(
        &context.pool,
        PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: table_name.clone(),
            data: value_writes([("name".to_string(), text("global value"))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let service = TablesDataService {
        db_pool: context.pool.clone(),
        indexer_tx,
    };
    let profile = crate::common::test_profile_name(&context.pool).await;
    assert_ne!(profile, context.profile_name);
    let read = GetTableDataRequest {
        profile_name: profile.clone(),
        table_name: table_name.to_uppercase(),
        id: inserted.inserted_id,
    };
    let expected = get_table_data(&context.pool, read.clone()).await.unwrap();
    let actual = service
        .get_table_data(import_request(actor_id, read.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(actual, expected);
    assert_eq!(actual.data["name"], "global value");
    let count = service
        .get_table_data_count(import_request(
            actor_id,
            GetTableDataCountRequest {
                profile_name: profile,
                table_name: read.table_name.clone(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(count.count, 1);

    let missing_profile = GetTableDataRequest {
        profile_name: unique_profile_name(),
        ..read.clone()
    };
    let error = service
        .get_table_data(import_request(actor_id, missing_profile))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert_eq!(error.message(), "Profile not found");
    let missing_table = GetTableDataRequest {
        table_name: "missing_table".to_string(),
        ..read
    };
    let error = service
        .get_table_data(import_request(actor_id, missing_table))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
}

#[tokio::test]
#[parallel(db)]
async fn staged_import_failure_rolls_back_and_success_consumes_the_session() {
    let context = tables_displayed_by_name().await;
    let _ = server::auth::rbac::init_rbac(&context.pool).await;
    insert_parent(&context, &[("name", "aaa")]).await;
    let numeric_parent_id = insert_parent(&context, &[("name", "12345")]).await;
    let actor_id: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&context.pool)
        .await
        .expect("test superadmin must exist");
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let service = TablesDataService {
        db_pool: context.pool.clone(),
        indexer_tx,
    };
    let row = |label: &str, link: &str| {
        let mut data = HashMap::new();
        data.insert("label".to_string(), text(label));
        data.insert(LINK_ALIAS.to_string(), text(link));
        TableDataImportRow {
            data: value_writes(data),
            reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key as i32,
            link_matches: Vec::new(),
        }
    };
    let display_row = |label: &str, link: &str| {
        let mut row = row(label, link);
        row.link_matches.push(ImportLinkMatch {
            link_column: LINK_ALIAS.to_string(),
            by: Some(By::DisplayValue(common::proto::kompress::common::Empty {})),
        });
        row
    };

    let contract =
        crate::common::import_contract(&context.pool, &context.profile_name, CHILD_TABLE).await;
    let import_id = service
        .begin_table_data_import(import_request(
            actor_id,
            BeginTableDataImportRequest {
                profile_name: context.profile_name.clone(),
            },
        ))
        .await
        .expect("import session must begin")
        .into_inner()
        .import_id;
    service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: CHILD_TABLE.to_string(),
                rows: vec![row("valid", "aaa"), row("invalid", "missing")],
                table_id: contract.table_id.get(),
                expected_import_revision: contract.revision.get(),
            },
        ))
        .await
        .expect("invalid application data may be staged");
    let payloads = sqlx::query_scalar::<_, Vec<u8>>(
        "SELECT row_payload FROM table_data_import_staged_rows WHERE import_id = $1",
    )
    .bind(Uuid::parse_str(&import_id).unwrap())
    .fetch_all(&context.pool)
    .await
    .unwrap();
    let physical_columns = sqlx::query_scalar::<_, String>(
        r#"SELECT column_meta.physical_name FROM table_definition_columns column_meta
           JOIN table_definitions owner ON owner.id = column_meta.table_definition_id
           JOIN schemas profile ON profile.id = owner.schema_id
           WHERE profile.name = $1 AND owner.table_name = $2"#,
    )
    .bind(&context.profile_name)
    .bind(CHILD_TABLE)
    .fetch_all(&context.pool)
    .await
    .unwrap();
    for payload in payloads {
        let staged = <TableDataImportRow as prost::Message>::decode(
            payload.strip_prefix(b"physical-columns-v3\0").unwrap(),
        )
        .unwrap();
        assert!(
            staged
                .data
                .keys()
                .all(|column| physical_columns.contains(column))
        );
        assert!(!staged.data.contains_key(LINK_ALIAS));
    }

    service
        .commit_table_data_import(import_request(
            actor_id,
            CommitTableDataImportRequest {
                import_id: import_id.clone(),
            },
        ))
        .await
        .expect_err("commit must fail on the invalid second row");

    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*)::BIGINT FROM \"{}\".\"{}\"",
        context.profile_name, CHILD_TABLE
    )))
    .fetch_one(&context.pool)
    .await
    .expect("child rows must be countable");
    assert_eq!(count, 0);
    service
        .abort_table_data_import(import_request(
            actor_id,
            AbortTableDataImportRequest { import_id },
        ))
        .await
        .expect("failed staged import must remain abortable");

    let import_id = service
        .begin_table_data_import(import_request(
            actor_id,
            BeginTableDataImportRequest {
                profile_name: context.profile_name.clone(),
            },
        ))
        .await
        .expect("replacement import session must begin")
        .into_inner()
        .import_id;
    service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: CHILD_TABLE.to_string(),
                rows: vec![
                    row("first", "aaa"),
                    row("second", "aaa"),
                    display_row("numeric display", "12345"),
                ],
                table_id: contract.table_id.get(),
                expected_import_revision: contract.revision.get(),
            },
        ))
        .await
        .expect("valid rows must stage");
    let committed = service
        .commit_table_data_import(import_request(
            actor_id,
            CommitTableDataImportRequest {
                import_id: import_id.clone(),
            },
        ))
        .await
        .expect("valid staged import must commit")
        .into_inner();
    assert_eq!(committed.inserted_rows, 3);
    let label_physical: String = sqlx::query_scalar(
        r#"SELECT column_meta.physical_name FROM table_definition_columns column_meta
           JOIN table_definitions definition ON definition.id = column_meta.table_definition_id
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = $2 AND column_meta.display_name = 'label'"#,
    ).bind(&context.profile_name).bind(CHILD_TABLE).fetch_one(&context.pool).await.unwrap();
    let imported_numeric_row_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM \"{}\".\"{}\" WHERE \"{}\" = 'numeric display'",
        context.profile_name,
        CHILD_TABLE,
        label_physical.replace('"', "\"\"")
    )))
    .fetch_one(&context.pool)
    .await
    .expect("numeric display value import must create its child row");
    let imported_numeric_row = get_table_data(
        &context.pool,
        GetTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: CHILD_TABLE.to_string(),
            id: imported_numeric_row_id,
        },
    )
    .await
    .expect("numeric display value import must be readable");
    assert_eq!(
        imported_numeric_row.data[LINK_ALIAS],
        numeric_parent_id.to_string()
    );
    let repeated = service
        .commit_table_data_import(import_request(
            actor_id,
            CommitTableDataImportRequest {
                import_id: import_id.clone(),
            },
        ))
        .await
        .expect("a lost commit response must be safely retryable")
        .into_inner();
    assert_eq!(repeated.inserted_rows, 3);
    assert!(
        !service
            .abort_table_data_import(import_request(
                actor_id,
                AbortTableDataImportRequest { import_id },
            ))
            .await
            .expect("post-commit abort lookup must succeed")
            .into_inner()
            .success
    );
}

#[tokio::test]
#[parallel(db)]
async fn staged_import_matches_a_link_by_a_target_column() {
    let context = linked_tables(
        vec![column("name", "text"), column("code", "text")],
        vec!["name".to_string(), "code".to_string()],
    ).await;
    let _ = server::auth::rbac::init_rbac(&context.pool).await;
    let parent_id = insert_parent(&context, &[("name", "aaa"), ("code", "A")]).await;
    insert_parent(&context, &[("name", "bbb"), ("code", "B")]).await;
    let actor_id: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&context.pool)
        .await
        .expect("test superadmin must exist");
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let service = TablesDataService {
        db_pool: context.pool.clone(),
        indexer_tx,
    };
    let contract =
        crate::common::import_contract(&context.pool, &context.profile_name, CHILD_TABLE).await;
    for (target_column, link) in [("name", "aaa"), ("name", "missing"), ("no_such_column", "aaa")] {
        let import_id = service
            .begin_table_data_import(import_request(
                actor_id,
                BeginTableDataImportRequest {
                    profile_name: context.profile_name.clone(),
                },
            ))
            .await
            .expect("import session must begin")
            .into_inner()
            .import_id;
        let staged = service
            .stage_table_data_import(import_request(
                actor_id,
                StageTableDataImportRequest {
                    import_id: import_id.clone(),
                    table_name: CHILD_TABLE.to_string(),
                    rows: vec![TableDataImportRow {
                        data: value_writes([
                            ("label".to_string(), text("target column import")),
                            (LINK_ALIAS.to_string(), text(link)),
                        ]),
                        link_matches: vec![ImportLinkMatch {
                            link_column: LINK_ALIAS.to_string(),
                            by: Some(By::TargetColumn(target_column.to_string())),
                        }],
                        reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key as i32,
                    }],
                    table_id: contract.table_id.get(),
                    expected_import_revision: contract.revision.get(),
                },
            ))
            .await;
        if target_column == "no_such_column" {
            assert_eq!(staged.unwrap_err().code(), tonic::Code::InvalidArgument);
            continue;
        }
        staged.expect("known target column must stage");
        let committed = service
            .commit_table_data_import(import_request(
                actor_id,
                CommitTableDataImportRequest { import_id },
            ))
            .await;
        if link == "missing" {
            assert_eq!(committed.unwrap_err().code(), tonic::Code::InvalidArgument);
            continue;
        }
        assert_eq!(committed.expect("matching link must commit").into_inner().inserted_rows, 1);
        let child_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM \"{}\".\"{}\"",
            context.profile_name, CHILD_TABLE
        )))
        .fetch_one(&context.pool)
        .await
        .expect("imported child must exist");
        let imported = get_table_data(
            &context.pool,
            GetTableDataRequest {
                profile_name: context.profile_name.clone(),
                table_name: CHILD_TABLE.to_string(),
                id: child_id,
            },
        )
        .await
        .expect("imported child must be readable");
        assert_eq!(imported.data[LINK_ALIAS], parent_id.to_string());
    }
}

#[tokio::test]
#[parallel(db)]
async fn import_refuses_a_changed_table_definition_at_stage_and_commit() {
    let context = tables_displayed_by_name().await;
    let _ = server::auth::rbac::init_rbac(&context.pool).await;
    insert_parent(&context, &[("name", "aaa")]).await;
    let actor_id: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&context.pool)
        .await
        .expect("test superadmin must exist");
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let service = TablesDataService {
        db_pool: context.pool.clone(),
        indexer_tx,
    };
    let row = || TableDataImportRow {
        data: value_writes([
            ("label".to_string(), text("one")),
            (LINK_ALIAS.to_string(), text("aaa")),
        ]),
        reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key as i32,
        link_matches: Vec::new(),
    };

    let stale_contract =
        crate::common::import_contract(&context.pool, &context.profile_name, CHILD_TABLE).await;
    bump_table_definition_revision(&context.pool, &context.profile_name, CHILD_TABLE).await;
    let import_id = service
        .begin_table_data_import(import_request(
            actor_id,
            BeginTableDataImportRequest {
                profile_name: context.profile_name.clone(),
            },
        ))
        .await
        .expect("import session must begin")
        .into_inner()
        .import_id;
    let missing_revision = service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: CHILD_TABLE.to_string(),
                rows: vec![row()],
                table_id: stale_contract.table_id.get(),
                expected_import_revision: 0,
            },
        ))
        .await
        .expect_err("staging must require an import-contract revision");
    assert_eq!(missing_revision.code(), tonic::Code::InvalidArgument);
    let stale = service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: CHILD_TABLE.to_string(),
                rows: vec![row()],
                table_id: stale_contract.table_id.get(),
                expected_import_revision: stale_contract.revision.get(),
            },
        ))
        .await
        .expect_err("staging must reject a stale descriptor revision");
    assert_eq!(stale.code(), tonic::Code::FailedPrecondition);
    service
        .abort_table_data_import(import_request(
            actor_id,
            AbortTableDataImportRequest { import_id },
        ))
        .await
        .expect("stale import must remain abortable");

    let current_contract =
        crate::common::import_contract(&context.pool, &context.profile_name, CHILD_TABLE).await;
    let import_id = service
        .begin_table_data_import(import_request(
            actor_id,
            BeginTableDataImportRequest {
                profile_name: context.profile_name.clone(),
            },
        ))
        .await
        .expect("replacement import session must begin")
        .into_inner()
        .import_id;
    service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: CHILD_TABLE.to_string(),
                rows: vec![row()],
                table_id: current_contract.table_id.get(),
                expected_import_revision: current_contract.revision.get(),
            },
        ))
        .await
        .expect("current descriptor revision must stage");
    bump_table_definition_revision(&context.pool, &context.profile_name, CHILD_TABLE).await;
    let changed = service
        .commit_table_data_import(import_request(
            actor_id,
            CommitTableDataImportRequest { import_id },
        ))
        .await
        .expect_err("commit must reject a definition changed after staging");
    assert_eq!(changed.code(), tonic::Code::FailedPrecondition);

    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*)::BIGINT FROM \"{}\".\"{}\"",
        context.profile_name, CHILD_TABLE
    )))
    .fetch_one(&context.pool)
    .await
    .expect("child rows must be countable");
    assert_eq!(count, 0);
}

/// Rows of a linked table are imported under the names it displays, so its
/// display columns belong to the import contract of the table linking to it.
/// They are no part of that table's own definition.
#[tokio::test]
#[parallel(db)]
async fn the_import_revision_advances_without_the_table_revision() {
    let context = linked_tables(
        vec![column("name", "text"), column("code", "text")],
        vec!["name".to_string()],
    )
    .await;
    let _ = server::auth::rbac::init_rbac(&context.pool).await;
    let actor_id: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&context.pool)
        .await
        .expect("test superadmin must exist");
    let import_revision = async || {
        get_table_import_descriptor(
            &context.pool,
            GetTableImportDescriptorRequest {
                profile_name: context.profile_name.clone(),
                table_name: CHILD_TABLE.to_string(),
            },
        )
        .await
        .expect("import descriptor must be available")
        .import_revision
    };
    let table_revision = async |table_name: &str| {
        sqlx::query_scalar::<_, i64>(
            r#"SELECT definition.row_revision
               FROM table_definitions definition
               JOIN schemas profile ON profile.id = definition.schema_id
               WHERE profile.name = $1 AND definition.table_name = $2"#,
        )
        .bind(&context.profile_name)
        .bind(table_name)
        .fetch_one(&context.pool)
        .await
        .expect("table revision must exist")
    };
    let display = async |table_name: &str, columns: &[&str], expected_table_revision: i64| {
        set_row_display_columns(
            &context.pool,
            SetRowDisplayColumnsRequest {
                profile_name: context.profile_name.clone(),
                table_name: table_name.to_string(),
                row_display_columns: columns.iter().map(|name| name.to_string()).collect(),
                expected_table_revision,
            },
        )
        .await
        .expect("display columns must change at the current table revision")
    };

    let prepared_import_revision = import_revision().await;
    let child_table_revision = table_revision(CHILD_TABLE).await;
    display(PARENT_TABLE, &["code"], table_revision(PARENT_TABLE).await).await;

    assert!(import_revision().await > prepared_import_revision);
    assert_eq!(table_revision(CHILD_TABLE).await, child_table_revision);

    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let service = TablesDataService {
        db_pool: context.pool.clone(),
        indexer_tx,
    };
    let import_id = service
        .begin_table_data_import(import_request(
            actor_id,
            BeginTableDataImportRequest {
                profile_name: context.profile_name.clone(),
            },
        ))
        .await
        .expect("import session must begin")
        .into_inner()
        .import_id;
    let stale = service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id,
                table_name: CHILD_TABLE.to_string(),
                rows: vec![TableDataImportRow {
                    data: value_writes([("label".to_string(), text("one"))]),
                    reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key
                        as i32,
                    link_matches: Vec::new(),
                }],
                table_id: crate::common::import_contract(&context.pool, &context.profile_name, CHILD_TABLE)
                    .await.table_id.get(),
                expected_import_revision: prepared_import_revision,
            },
        ))
        .await
        .expect_err("staging must reject the earlier import revision");
    assert_eq!(stale.code(), tonic::Code::FailedPrecondition);

    // A change of the child itself is still accepted at the same revision.
    display(CHILD_TABLE, &[], child_table_revision).await;
    assert!(table_revision(CHILD_TABLE).await > child_table_revision);
}

#[tokio::test]
#[parallel(db)]
async fn ownership_is_required_in_the_import_descriptor_and_at_commit() {
    use server::table_definition::{TableLifecyclePolicy, set_table_lifecycle_policy};
    let context = tables_displayed_by_name().await;
    let pool = &context.pool;
    let profile = &context.profile_name;
    let _ = server::auth::rbac::init_rbac(pool).await;
    let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(pool).await.unwrap();
    let revision: i64 = sqlx::query_scalar(
        "SELECT t.row_revision FROM table_definitions t JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = $2 AND NOT t.deleted",
    ).bind(profile).bind(CHILD_TABLE).fetch_one(pool).await.unwrap();
    set_table_lifecycle_policy(pool, profile, CHILD_TABLE, TableLifecyclePolicy {
        owner_link_column: Some(LINK_ALIAS.into()), ..Default::default()
    }, revision).await.unwrap();
    let descriptor = server::table_structure::get_table_import_descriptor(
        pool, common::proto::kompress::table_structure::GetTableImportDescriptorRequest {
            profile_name: profile.clone(), table_name: CHILD_TABLE.into(),
        },
    ).await.unwrap();
    let field = descriptor.fields.iter().find(|field| field.name == LINK_ALIAS).unwrap();
    assert!(field.required && !field.accepts_null && !field.may_omit);
    let (indexer_tx, _rx) = mpsc::channel(16);
    let service = TablesDataService { db_pool: context.pool.clone(), indexer_tx };
    let import_id = service.begin_table_data_import(import_request(actor, BeginTableDataImportRequest {
        profile_name: profile.clone(),
    })).await.unwrap().into_inner().import_id;
    service.stage_table_data_import(import_request(actor, StageTableDataImportRequest {
        import_id: import_id.clone(), table_name: CHILD_TABLE.into(),
        table_id: descriptor.table_id,
        expected_import_revision: descriptor.import_revision,
        rows: vec![TableDataImportRow {
            data: value_writes([("label".into(), text("orphan"))]),
            ..Default::default()
        }],
    })).await.unwrap();
    assert!(service.commit_table_data_import(import_request(actor, CommitTableDataImportRequest {
        import_id,
    })).await.is_err());
}

#[tokio::test]
#[parallel(db)]
async fn staged_import_accepts_unspecified_optional_links_in_both_matching_modes() {
    let context = tables_displayed_by_name().await;
    let _ = server::auth::rbac::init_rbac(&context.pool).await;
    let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&context.pool)
        .await
        .unwrap();
    let descriptor = server::table_structure::get_table_import_descriptor(
        &context.pool,
        common::proto::kompress::table_structure::GetTableImportDescriptorRequest {
            profile_name: context.profile_name.clone(),
            table_name: CHILD_TABLE.into(),
        },
    )
    .await
    .unwrap();
    let field = descriptor
        .fields
        .iter()
        .find(|field| field.name == LINK_ALIAS)
        .unwrap();
    assert!(!field.required);
    assert!(field.accepts_null);
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let service = TablesDataService {
        db_pool: context.pool.clone(),
        indexer_tx,
    };
    let import_id = service
        .begin_table_data_import(import_request(
            actor,
            BeginTableDataImportRequest {
                profile_name: context.profile_name.clone(),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .import_id;
    let mut rows = Vec::new();
    for display in [false, true] {
        for value in [
            None,
            Some(Value {
                kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})),
            }),
        ] {
            let mut data = HashMap::from([(
                "label".to_string(),
                text(&format!("optional {}", rows.len())),
            )]);
            if let Some(value) = value {
                data.insert(LINK_ALIAS.into(), value);
            }
            rows.push(TableDataImportRow {
                data: value_writes(data),
                link_matches: if display {
                    vec![ImportLinkMatch {
                        link_column: LINK_ALIAS.into(),
                        by: Some(By::DisplayValue(common::proto::kompress::common::Empty {})),
                    }]
                } else {
                    Vec::new()
                },
                reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key
                    as i32,
            });
        }
    }
    service
        .stage_table_data_import(import_request(
            actor,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: CHILD_TABLE.into(),
                rows,
                table_id: descriptor.table_id,
                expected_import_revision: descriptor.import_revision,
            },
        ))
        .await
        .unwrap();
    let committed = service
        .commit_table_data_import(import_request(
            actor,
            CommitTableDataImportRequest { import_id },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(committed.inserted_rows, 4);
}

/// A linked value that copies a link reads as the linked row's display value,
/// so an import may give that value as the display value or as the id; any
/// other text is still refused.
#[tokio::test]
#[parallel(db)]
async fn staged_import_checks_a_copied_link_by_its_display_value() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    let _ = server::auth::rbac::init_rbac(&pool).await;
    for (table, columns, display) in [
        ("companies", vec![column("name", "text")], "name"),
        ("orders", vec![column("number", "text"), column("customer", "link(companies)")], "number"),
        ("lines", vec![
            column("label", "text"),
            column("order", "link(orders)"),
            ColumnDefinition {
                linked_value: Some(common::proto::kompress::table_definition::LinkedValueDefinition {
                    link_column: "order".to_string(),
                    source_column: "customer".to_string(),
                    ..Default::default()
                }),
                ..column("customer", "")
            },
        ], "label"),
    ] {
        post_table_definition(&pool, PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: table.to_string(),
            columns,
            row_display_columns: vec![display.to_string()],
            ..Default::default()
        }).await.expect("table must be created");
    }
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let company_id = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: "companies".to_string(),
        data: value_writes([("name".to_string(), text("Firma ABC s.r.o."))]),
    }, &indexer_tx).await.expect("company must be insertable").inserted_id;
    let order_id = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: "orders".to_string(),
        data: value_writes([
            ("number".to_string(), text("1003")),
            ("customer".to_string(), Value {
                kind: Some(Kind::Link(common::proto::kompress::common::LinkValue { id: company_id })),
            }),
        ]),
    }, &indexer_tx).await.expect("order must be insertable").inserted_id;
    let actor_id: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&pool)
        .await
        .expect("test superadmin must exist");
    let service = TablesDataService { db_pool: pool.clone(), indexer_tx };
    let contract =
        crate::common::import_contract(&pool, &profile_name, "lines").await;
    for (customer, accepted) in [
        ("Firma ABC s.r.o.", true),
        (company_id.to_string().as_str(), true),
        ("Firma ABC", false),
    ] {
        let import_id = service
            .begin_table_data_import(import_request(actor_id, BeginTableDataImportRequest {
                profile_name: profile_name.clone(),
            }))
            .await
            .expect("import session must begin")
            .into_inner()
            .import_id;
        service
            .stage_table_data_import(import_request(actor_id, StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: "lines".to_string(),
                rows: vec![TableDataImportRow {
                    data: value_writes([
                        ("label".to_string(), text(customer)),
                        ("order".to_string(), text("1003")),
                        ("customer".to_string(), text(customer)),
                    ]),
                    link_matches: vec![ImportLinkMatch {
                        link_column: "order".to_string(),
                        by: Some(By::TargetColumn("number".to_string())),
                    }],
                    reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key as i32,
                }],
                table_id: contract.table_id.get(),
                expected_import_revision: contract.revision.get(),
            }))
            .await
            .expect("row must stage");
        let committed = service
            .commit_table_data_import(import_request(actor_id, CommitTableDataImportRequest { import_id }))
            .await;
        if accepted {
            assert_eq!(committed.expect("matching customer must commit").into_inner().inserted_rows, 1, "{customer}");
        } else {
            let error = committed.unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{customer}");
            let problem = common::grpc_error::import_row_problem(&error).expect("mismatch must explain the source row");
            let row = problem.database_row.expect("copied value must identify its order");
            assert_eq!(row.profile_name, profile_name);
            assert_eq!(row.table, "orders");
            assert_eq!(row.row_id, order_id);
            assert_eq!(row.label, "1003");
            assert_eq!(row.column, "customer");
            assert!(problem.script.is_empty());
            assert!(problem.script_inputs.is_empty());
        }
    }
}

#[tokio::test]
#[parallel(db)]
async fn lookup_and_copied_chain_labels_agree_across_reads_and_import_matching() {
    use common::proto::kompress::table_definition::LinkMode;
    use common::proto::kompress::tables_data::{
        GetTableDataByPositionRequest, PutTableDataConfirmedRequest, PutTableDataRequest, RowNavigationMode,
    };
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name();
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'").fetch_one(&pool).await.unwrap();
    let (indexer_tx, _indexer_rx) = mpsc::channel(100);
    for (table, columns, display) in [
        ("leaves", vec![column("name", "text")], vec!["name".into()]),
        ("middle", vec![column("leaf", "link(leaves)")], vec!["leaf".into()]),
        ("chains", vec![
            column("live", "link(middle)"),
            ColumnDefinition { link_mode: LinkMode::Copied as i32, ..column("saved", "link(middle)") },
        ], vec!["live".into(), "saved".into()]),
        ("chain_refs", vec![column("chain", "link(chains)")], vec!["chain".into()]),
    ] {
        post_table_definition(&pool, PostTableDefinitionRequest {
            profile_name: profile.clone(), table_name: table.into(), columns, row_display_columns: display,
            ..Default::default()
        }).await.unwrap();
    }
    let leaf = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "leaves".into(),
        data: value_writes([("name".into(), text("Old"))]),
    }, &indexer_tx).await.unwrap();
    let middle = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "middle".into(),
        data: value_writes([("leaf".into(), crate::common::link_cell(leaf.inserted_id))]),
    }, &indexer_tx).await.unwrap();
    let chain = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "chains".into(),
        data: value_writes([
            ("live".into(), crate::common::link_cell(middle.inserted_id)),
            ("saved".into(), crate::common::link_cell(middle.inserted_id)),
        ]),
    }, &indexer_tx).await.unwrap();
    server::tables_data::put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "leaves".into(), id: leaf.inserted_id,
        expected_revision: leaf.record_revision, data: value_writes([("name".into(), text("New"))]),
    }, &indexer_tx).await.unwrap();
    let current_middle = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "chains".into(), id: chain.inserted_id,
    }).await.unwrap();
    assert_eq!(current_middle.row_display_values, ["New", "Old"]);
    let saved = &current_middle.resolved_links["saved"];
    let live = &current_middle.resolved_links["live"];
    assert_eq!(saved.effective.as_ref().unwrap().links["leaf"].data["name"], "Old");
    assert_eq!(live.effective.as_ref().unwrap().links["leaf"].data["name"], "New");
    assert_eq!(live.accepted.as_ref().unwrap().links["leaf"].data["name"], "Old");
    let middle_table: i64 = sqlx::query_scalar(
        "SELECT t.id FROM table_definitions t JOIN schemas s ON t.schema_id = s.id
         WHERE s.name = $1 AND t.table_name = 'middle'",
    ).bind(&profile).fetch_one(&pool).await.unwrap();
    let restricted = server::tables_data::get_table_data_for_timezone_with_link_access(
        &pool, GetTableDataRequest {
            profile_name: profile.clone(), table_name: "chains".into(), id: chain.inserted_id,
        }, "UTC", Some(&std::collections::HashSet::from([middle_table])),
    ).await.unwrap();
    for link in restricted.resolved_links.values() {
        assert!(link.effective.as_ref().unwrap().links.is_empty());
        assert!(link.accepted.as_ref().unwrap().links.is_empty());
    }
    let current_leaf = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "leaves".into(), id: leaf.inserted_id,
    }).await.unwrap();
    let service = TablesDataService { db_pool: pool.clone(), indexer_tx };
    let mut refresh = PutTableDataConfirmedRequest {
        update: Some(PutTableDataRequest {
            profile_name: profile.clone(), table_name: "middle".into(), id: middle.inserted_id,
            expected_revision: middle.record_revision, data: [(
                "leaf".into(), crate::common::accept_link(leaf.inserted_id, current_leaf.data["row_revision"].parse().unwrap()),
            )].into(),
        }),
        owner_move: Some(Default::default()), ..Default::default()
    };
    let preview = service.preview_owner_move(import_request(actor, refresh.clone())).await.unwrap().into_inner();
    refresh.owner_move.as_mut().unwrap().preview_token = preview.preview_token;
    service.put_table_data_confirmed(import_request(actor, refresh)).await.unwrap();
    let record = get_table_data(&pool, GetTableDataRequest {
        profile_name: profile.clone(), table_name: "chains".into(), id: chain.inserted_id,
    }).await.unwrap();
    assert_eq!(record.row_display_values, ["New", "Old"]);
    let positioned = service.get_table_data_by_position(import_request(actor, GetTableDataByPositionRequest {
        profile_name: profile.clone(), table_name: "chains".into(), position: 1,
        navigation_mode: RowNavigationMode::Position as i32, ..Default::default()
    })).await.unwrap().into_inner();
    assert_eq!(positioned.row_display_values, record.row_display_values);
    let label = record.row_display_values.join(" ");
    let import_id = service.begin_table_data_import(import_request(actor, BeginTableDataImportRequest {
        profile_name: profile.clone(),
    })).await.unwrap().into_inner().import_id;
    let contract = crate::common::import_contract(&pool, &profile, "chain_refs").await;
    service.stage_table_data_import(import_request(actor, StageTableDataImportRequest {
        import_id: import_id.clone(), table_name: "chain_refs".into(),
        table_id: contract.table_id.get(), expected_import_revision: contract.revision.get(),
        rows: vec![TableDataImportRow {
            data: value_writes([("chain".into(), text(&label))]),
            link_matches: vec![ImportLinkMatch { link_column: "chain".into(), by: Some(By::DisplayValue(Default::default())) }],
            reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key as i32,
        }],
    })).await.unwrap();
    let result = service.commit_table_data_import(import_request(actor, CommitTableDataImportRequest { import_id })).await.unwrap().into_inner();
    assert_eq!(result.inserted_rows, 1);
    let imported = service.get_table_data_by_position(import_request(actor, GetTableDataByPositionRequest {
        profile_name: profile, table_name: "chain_refs".into(), position: 1,
        navigation_mode: RowNavigationMode::Position as i32, ..Default::default()
    })).await.unwrap().into_inner();
    assert_eq!(imported.data["chain"], chain.inserted_id.to_string());
    assert_eq!(imported.row_display_values, [label]);
    let accepted = imported.resolved_links["chain"].accepted.as_ref().unwrap();
    assert_eq!(accepted.links["live"].links["leaf"].data["name"], "New");
    assert_eq!(accepted.links["saved"].links["leaf"].data["name"], "Old");
}

#[tokio::test]
#[parallel(db)]
async fn money_and_temporal_labels_match_the_same_canonical_values_as_reads() {
    let mut total = column("total", "money");
    total.currency = "EUR".into();
    let context = linked_tables(
        vec![column("label", "text"), total, column("day", "date"), column("moment", "instant(6)")],
        vec!["label".into(), "total".into(), "day".into(), "moment".into()],
    ).await;
    let (indexer, _receiver) = mpsc::channel(32);
    let parent = post_table_data(&context.pool, PostTableDataRequest {
        profile_name: context.profile_name.clone(), table_name: PARENT_TABLE.into(),
        data: value_writes([
            ("label".into(), text("Receipt")),
            ("total".into(), crate::common::money_cell("10.5", "EUR")),
            ("day".into(), crate::common::temporal_cell("2024-02-29")),
            ("moment".into(), crate::common::temporal_cell("2026-03-29T01:30:00.123456")),
        ]),
    }, &indexer).await.unwrap();
    let record = get_table_data(&context.pool, GetTableDataRequest {
        profile_name: context.profile_name.clone(), table_name: PARENT_TABLE.into(), id: parent.inserted_id,
    }).await.unwrap();
    assert_eq!(record.row_display_values[..3], ["Receipt", "10.50", "2024-02-29"]);
    // Matching takes the canonical instant, not the zoned display form a read shows.
    let label = "Receipt 10.50 2024-02-29 2026-03-29T01:30:00.123456Z";
    assert_eq!(insert_child_link(&context, "canonical", text(label)).await.unwrap(), parent.inserted_id.to_string());
    for invalid in [label.replacen("10.50", "10.5", 1), "Receipt 10.50 29/02/2024".into()] {
        assert!(insert_child_link(&context, "invalid", text(&invalid)).await.is_err());
    }
    let _ = server::auth::rbac::init_rbac(&context.pool).await;
    let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'").fetch_one(&context.pool).await.unwrap();
    let service = TablesDataService { db_pool: context.pool.clone(), indexer_tx: indexer.clone() };
    for (column, value, accepted) in [("label", "Receipt", true), ("total", "10.50", true), ("total", "10.5", false), ("day", "2024-02-29", true), ("day", "29/02/2024", false)] {
        let import_id = service.begin_table_data_import(import_request(actor, BeginTableDataImportRequest {
            profile_name: context.profile_name.clone(),
        })).await.unwrap().into_inner().import_id;
        let contract = crate::common::import_contract(&context.pool, &context.profile_name, CHILD_TABLE).await;
        service.stage_table_data_import(import_request(actor, StageTableDataImportRequest {
            import_id: import_id.clone(), table_name: CHILD_TABLE.into(),
            table_id: contract.table_id.get(), expected_import_revision: contract.revision.get(),
            rows: vec![TableDataImportRow {
                data: value_writes([("label".into(), text("one column")), (LINK_ALIAS.into(), text(value))]),
                link_matches: vec![ImportLinkMatch { link_column: LINK_ALIAS.into(), by: Some(By::TargetColumn(column.into())) }],
                reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key as i32,
            }],
        })).await.unwrap();
        let result = service.commit_table_data_import(import_request(actor, CommitTableDataImportRequest { import_id })).await;
        assert_eq!(result.is_ok(), accepted, "{column}: {value}");
    }
    post_table_data(&context.pool, PostTableDataRequest {
        profile_name: context.profile_name.clone(), table_name: PARENT_TABLE.into(),
        data: value_writes([
            ("label".into(), text("Receipt")),
            ("total".into(), crate::common::money_cell("10.5", "EUR")),
            ("day".into(), crate::common::temporal_cell("2024-02-29")),
            ("moment".into(), crate::common::temporal_cell("2026-03-29T01:30:00.123456")),
        ]),
    }, &indexer).await.unwrap();
    assert!(insert_child_link(&context, "ambiguous", text(label)).await.unwrap_err().message().contains("more than one row"));
}
