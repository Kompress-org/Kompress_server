// tests/tables_data/put/locked_source_currency_test.rs
//! A source's currency is final once a row locked to it has taken it.

use crate::common::{setup_isolated_db, unique_profile_name};
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::common::{CellValue as Value, CellWrite, CurrencyFill, LinkValue, Money};
use common::proto::kompress::table_definition::{
    ColumnDefinition, DeleteTableRequest, PostTableDefinitionRequest,
    PutTableDefinitionRequest, RowCurrencyDefinition,
};
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use server::db::DatabaseContext;
use server::table_definition::{delete_table, post_table_definition, put_table_definition};
use server::tables_data::{
    delete_table_data, post_table_data, put_table_data, put_table_data_confirmed_for_timezone,
};
use std::collections::HashMap;
use tokio::sync::mpsc;

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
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

fn row(values: &[(&str, Kind)]) -> HashMap<String, CellWrite> {
    values
        .iter()
        .map(|(name, kind)| (name.to_string(), Value { kind: Some(kind.clone()) }.into()))
        .collect()
}

fn text(value: &str) -> Kind {
    Kind::Text(value.to_string())
}

async fn customers_and_invoices(pool: &DatabaseContext) -> String {
    let profile_name = unique_profile_name();
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "customers".to_string(),
            columns: vec![column("name", "text"), column("currency", "currency")],
            ..Default::default()
        },
    )
    .await
    .expect("customers must be created");
    let mut price = column("price", "money");
    price.row_currency = Some(RowCurrencyDefinition {
        column: "mena".to_string(),
        fill: CurrencyFill::LockedToSource as i32,
        source_link_column: "customer".to_string(),
        source_column: "currency".to_string(),
    });
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "invoices".to_string(),
            columns: vec![column("customer", "link(customers)"), price, column("note", "text")],
            ..Default::default()
        },
    )
    .await
    .expect("invoices must be created");
    profile_name
}

#[tokio::test]
async fn a_linked_amount_still_requires_its_currency_source() {
    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    let (indexer, _rx) = mpsc::channel(16);
    let error = post_table_data(&pool, PostTableDataRequest {
        profile_name,
        table_name: "invoices".into(),
        data: row(&[("price", Kind::Money(Money { amount: "12.50".into(), currency: "EUR".into() }))]),
    }, &indexer).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    crate::common::close_isolated_db_and_wait(&pool).await;
}

#[tokio::test]
async fn a_source_currency_is_final_once_a_locked_row_took_it() {
    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let customer = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "customers".to_string(),
            data: row(&[("name", text("Acme")), ("currency", text("CZK"))]),
        },
        &indexer_tx,
    )
    .await
    .expect("customer must be saved");

    // Nothing depends on it yet, so a typo can still be fixed.
    let fixed = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "customers".to_string(),
            id: customer.inserted_id,
            data: row(&[("currency", text("EUR"))]),
            expected_revision: customer.row_revision,
        },
        &indexer_tx,
    )
    .await
    .expect("an unused source can change its currency");

    let invoice = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "invoices".to_string(),
            data: row(&[
                ("customer", Kind::Link(LinkValue { id: customer.inserted_id, version: None })),
                ("price", Kind::Money(Money { amount: "12.50".into(), currency: "EUR".into() })),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("invoice must take the customer's currency");

    // Editing a row others link to needs confirming; the rule still applies then.
    let edit_customer = async |values: &[(&str, Kind)], expected_revision: i64| {
        put_table_data_confirmed_for_timezone(
            &pool,
            PutTableDataRequest {
                profile_name: profile_name.clone(),
                table_name: "customers".to_string(),
                id: customer.inserted_id,
                data: row(values),
                expected_revision,
            },
            &indexer_tx,
            "UTC",
            None,
            vec![profile_name.clone()],
        )
        .await
    };

    let refused = edit_customer(&[("currency", text("USD"))], fixed.row_revision)
        .await
        .expect_err("a used source must keep its currency");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("invoices"), "{}", refused.message());

    // Other fields of the same row stay editable.
    let renamed = edit_customer(&[("name", text("Acme s.r.o."))], fixed.row_revision)
        .await
        .expect("a used source keeps its other fields editable");

    // Deleting the row that took the currency does not reopen it.
    delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "invoices".to_string(),
            record_id: invoice.inserted_id,
            expected_revision: invoice.row_revision,
        },
        &indexer_tx,
        None,
    )
    .await
    .expect("invoice must be deleted");
    let refused = edit_customer(&[("currency", text("USD"))], renamed.row_revision)
        .await
        .expect_err("a source stays final after its rows are deleted");
    assert!(refused.message().contains("invoices"), "{}", refused.message());
}

async fn column_id(pool: &DatabaseContext, profile_name: &str, table: &str, column: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT column_definition.id FROM table_definition_columns column_definition
         JOIN table_definitions definition ON definition.id = column_definition.table_definition_id
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = $2 AND column_definition.display_name = $3",
    )
    .bind(profile_name)
    .bind(table)
    .bind(column)
    .fetch_one(pool)
    .await
    .expect("column must exist")
}

#[tokio::test]
async fn what_a_currency_depends_on_cannot_be_removed() {
    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    let remove = async |table: &str, ids: Vec<i64>| {
        put_table_definition(
            &pool,
            PutTableDefinitionRequest {
                profile_name: profile_name.clone(),
                table_name: table.to_string(),
                new_table_name: table.to_string(),
                remove_column_ids: ids,
                expected_row_version: 1,
                ..Default::default()
            },
        )
        .await
    };
    let source = column_id(&pool, &profile_name, "customers", "currency").await;
    let link = column_id(&pool, &profile_name, "invoices", "customer").await;
    let price = column_id(&pool, &profile_name, "invoices", "price").await;

    for (table, id) in [("customers", source), ("invoices", link)] {
        let refused = remove(table, vec![id]).await.expect_err("a dependency must stay");
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{table}: {}", refused.message());
        assert!(refused.message().contains("Cascade"), "{}", refused.message());
    }

    let refused = delete_table(
        &pool,
        DeleteTableRequest {
            expected_table_revision: server::table_definition::get_table_deletion_plan(
                &pool,
                common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
                    profile_name: profile_name.clone(),
                    table_name: "customers".to_string(),
                },
            ).await.expect("deletion plan should load").table_revision,
            profile_name: profile_name.clone(),
            table_name: "customers".to_string(),
        },
        false,
    )
    .await
    .expect_err("a source table must stay");
    assert!(refused.message().contains("invoices"), "{}", refused.message());

    remove("invoices", vec![link, price])
        .await
        .expect("columns removed together do not hold each other back");
    remove("customers", vec![source])
        .await
        .expect("nothing depends on the source any more");
}

#[tokio::test]
async fn scripts_ignore_unrelated_row_money_and_read_it_only_into_money() {
    use common::proto::kompress::table_script::PostTableScriptRequest;
    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile_name.clone(), table_name: "calculations".to_string(),
        columns: vec![column("result", "numeric")], ..Default::default()
    }).await.unwrap();
    let table_id: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = $1 AND definition.table_name = $2",
    ).bind(&profile_name).bind("calculations").fetch_one(&pool).await.unwrap();
    server::table_script::post_table_script(&pool, PostTableScriptRequest {
        table_definition_id: table_id, target_column: "result".to_string(),
        script: "(decimal-add 1 2)".to_string(), description: String::new(),
        enforcement: Default::default(),
        display_equation: String::new(),
    }).await.expect("unrelated per-row money must not block scripts");
    let table_id: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = $1 AND definition.table_name = $2",
    ).bind(&profile_name).bind("invoices").fetch_one(&pool).await.unwrap();
    let refused = server::table_script::post_table_script(&pool, PostTableScriptRequest {
        table_definition_id: table_id, target_column: "note".to_string(),
        script: "(steel_get_column \"price\")".to_string(), description: String::new(),
        enforcement: Default::default(),
        display_equation: String::new(),
    }).await.expect_err("per-row money cannot become text");
    assert!(refused.message().contains("money target column"), "{}", refused.message());
}

#[tokio::test]
async fn a_source_currency_is_read_only_and_has_no_column() {
    use common::proto::kompress::tables_data::GetTableDataRequest;
    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let customer = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile_name.clone(), table_name: "customers".to_string(),
        data: row(&[("currency", text("EUR"))]),
    }, &indexer_tx).await.unwrap();
    let invoice = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile_name.clone(), table_name: "invoices".to_string(),
        data: row(&[
            ("customer", Kind::Link(LinkValue { id: customer.inserted_id, version: None })),
            ("price", Kind::Money(Money { amount: "12.50".to_string(), currency: "EUR".to_string() })),
        ]),
    }, &indexer_tx).await.unwrap();
    let refused = put_table_data(&pool, PutTableDataRequest {
        profile_name: profile_name.clone(), table_name: "invoices".to_string(),
        id: invoice.inserted_id, expected_revision: invoice.row_revision,
        data: row(&[("mena", Kind::Empty(Default::default()))]),
    }, &indexer_tx).await.expect_err("a derived field is not a writable column");
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    let mappings = server::catalog::shared::column_mapping::load_table_column_mappings(
        &*pool, sqlx::query_scalar(
            "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = $1 AND definition.table_name = 'invoices'",
        ).bind(&profile_name).fetch_one(&pool).await.unwrap(), &[],
    ).await.unwrap();
    assert!(mappings.iter().all(|column| column.display_name != "mena"));
    let saved = server::tables_data::get_table_data(&pool, GetTableDataRequest {
        profile_name, table_name: "invoices".to_string(), id: invoice.inserted_id,
    }).await.unwrap();
    assert_eq!(saved.data["mena"], "EUR");
    assert_eq!(saved.data["price"], "12.50");
}

#[tokio::test]
async fn shared_currency_requires_the_same_resolved_source() {
    use common::proto::kompress::table_definition::AddTableColumnsRequest;
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile_name.clone(), table_name: "customers".to_string(),
        columns: vec![column("currency", "currency"), column("other_currency", "currency")],
        ..Default::default()
    }).await.unwrap();
    let amount = |name: &str, link: &str, source: &str| {
        let mut amount = column(name, "money");
        amount.row_currency = Some(RowCurrencyDefinition {
            column: "mena".to_string(), fill: CurrencyFill::DefaultFromSource as i32,
            source_link_column: link.to_string(), source_column: source.to_string(),
        });
        amount
    };
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile_name.clone(), table_name: "invoices".to_string(),
        columns: vec![column("customer", "link(customers)"), column("other_customer", "link(customers)"), amount("price", "customer", "currency")],
        ..Default::default()
    }).await.unwrap();
    for (name, link, source, allowed) in [
        ("same", "customer", "currency", true),
        ("different_column", "customer", "other_currency", false),
        ("different_link", "other_customer", "currency", false),
    ] {
        let result = server::table_definition::add_table_columns(&pool, AddTableColumnsRequest {
            profile_name: profile_name.clone(), table_name: "invoices".to_string(),
            columns: vec![amount(name, link, source)], ..Default::default()
        }).await;
        if allowed {
            result.expect("same resolved source must share the currency");
        } else {
            let refused = result.expect_err("different source cannot share the currency");
            assert_eq!(refused.code(), tonic::Code::InvalidArgument);
            assert_eq!(refused.message(), server::i18n::text_args(
                "server-row-currency-shared", &[("v0", "mena".to_string())],
            ));
        }
        let result = post_table_definition(&pool, PostTableDefinitionRequest {
            profile_name: profile_name.clone(), table_name: format!("new_{name}"),
            columns: vec![column("customer", "link(customers)"), column("other_customer", "link(customers)"),
                amount("price", "customer", "currency"), amount(name, link, source)],
            ..Default::default()
        }).await;
        if allowed {
            result.expect("new table may share the same currency source");
        } else {
            let refused = result.expect_err("new table cannot share conflicting sources");
            assert_eq!(refused.code(), tonic::Code::InvalidArgument);
            assert_eq!(refused.message(), server::i18n::text_args(
                "server-row-currency-shared", &[("v0", "mena".to_string())],
            ));
        }
    }
}

#[tokio::test]
async fn source_money_requires_its_link_and_rejects_a_different_currency() {
    let pool = setup_isolated_db().await;
    let profile = customers_and_invoices(&pool).await;
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let customer = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "customers".into(),
        data: row(&[("currency", text("EUR"))]),
    }, &indexer_tx).await.unwrap();
    for (link, currency, allowed) in [
        (None, "EUR", false),
        (Some(customer.inserted_id), "USD", false),
        (Some(customer.inserted_id), "EUR", true),
    ] {
        let mut data = row(&[("price", Kind::Money(Money { amount: "10.50".into(), currency: currency.into() }))]);
        if let Some(id) = link {
            data.insert("customer".into(), Value { kind: Some(Kind::Link(LinkValue { id, version: None })) }.into());
        }
        let result = post_table_data(&pool, PostTableDataRequest {
            profile_name: profile.clone(), table_name: "invoices".into(), data,
        }, &indexer_tx).await;
        if allowed {
            result.expect("an amount in the source currency is accepted");
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }
}

#[tokio::test]
async fn manual_row_currency_needs_no_account_or_source_link() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name();
    let mut amount = column("amount", "money");
    amount.row_currency = Some(RowCurrencyDefinition {
        column: "currency".into(), fill: CurrencyFill::Manual as i32, ..Default::default()
    });
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "entries".into(),
        columns: vec![amount], ..Default::default()
    }).await.unwrap();
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    for currency in ["EUR", "USD"] {
        let inserted = post_table_data(&pool, PostTableDataRequest {
            profile_name: profile.clone(), table_name: "entries".into(),
            data: row(&[
                ("currency", text(currency)),
                ("amount", Kind::Money(Money { amount: "10.50".into(), currency: currency.into() })),
            ]),
        }, &indexer_tx).await.unwrap();
        let saved = server::tables_data::get_table_data(&pool,
            common::proto::kompress::tables_data::GetTableDataRequest {
                profile_name: profile.clone(), table_name: "entries".into(), id: inserted.inserted_id,
            },
        ).await.unwrap();
        assert_eq!(saved.data["currency"], currency);
        assert_eq!(saved.data["amount"], "10.50");
    }
}

#[tokio::test]
async fn archived_amounts_keep_their_source_currency_after_the_live_link_is_cleared() {
    use common::proto::kompress::tables_data::{SaveRowVersionRequest, GetTableDataVersionRequest};
    let pool = setup_isolated_db().await;
    let profile = customers_and_invoices(&pool).await;
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let customer = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "customers".into(),
        data: row(&[("currency", text("EUR"))]),
    }, &indexer_tx).await.unwrap();
    let invoice = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "invoices".into(),
        data: row(&[
            ("customer", Kind::Link(LinkValue { id: customer.inserted_id, version: None })),
            ("price", Kind::Money(Money { amount: "12.50".into(), currency: "EUR".into() })),
        ]),
    }, &indexer_tx).await.unwrap();
    let archived = server::tables_data::save_row_version(&pool, SaveRowVersionRequest {
        profile_name: profile.clone(), table_name: "invoices".into(), id: invoice.inserted_id,
        expected_revision: invoice.row_revision,
    }, uuid::Uuid::nil()).await.unwrap();
    put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "invoices".into(), id: invoice.inserted_id,
        expected_revision: archived.row_revision,
        data: row(&[
            ("customer", Kind::Empty(Default::default())),
            ("price", Kind::Empty(Default::default())),
        ]),
    }, &indexer_tx).await.unwrap();
    let refused = put_table_data_confirmed_for_timezone(&pool, PutTableDataRequest {
        profile_name: profile.clone(), table_name: "customers".into(), id: customer.inserted_id,
        expected_revision: customer.row_revision, data: row(&[("currency", text("USD"))]),
    }, &indexer_tx, "UTC", None, vec![profile.clone()]).await
        .expect_err("an archived amount still depends on the source currency");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    let saved = server::tables_data::get_table_data_version_for_timezone(&pool, GetTableDataVersionRequest {
        profile_name: profile, table_name: "invoices".into(), id: invoice.inserted_id,
        version: archived.saved_version,
    }, "UTC").await.unwrap();
    assert_eq!(saved.data["mena"], "EUR");
    assert_eq!(saved.data["price"], "12.50");
}

#[tokio::test]
async fn one_link_can_supply_two_distinct_currencies() {
    let pool = setup_isolated_db().await;
    let profile = unique_profile_name();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "customers".into(),
        columns: vec![column("billing", "currency"), column("settlement", "currency")],
        ..Default::default()
    }).await.unwrap();
    let amount = |name: &str, field: &str, source: &str| {
        let mut amount = column(name, "money");
        amount.row_currency = Some(RowCurrencyDefinition {
            column: field.into(), fill: CurrencyFill::LockedToSource as i32,
            source_link_column: "customer".into(), source_column: source.into(),
        });
        amount
    };
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "invoices".into(),
        columns: vec![column("customer", "link(customers)"),
            amount("price", "Billing currency", "billing"), amount("paid", "Settlement currency", "settlement")],
        ..Default::default()
    }).await.unwrap();
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let customer = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "customers".into(),
        data: row(&[("billing", text("EUR")), ("settlement", text("USD"))]),
    }, &indexer_tx).await.unwrap();
    let invoice = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "invoices".into(),
        data: row(&[
            ("customer", Kind::Link(LinkValue { id: customer.inserted_id, version: None })),
            ("price", Kind::Money(Money { amount: "12.50".into(), currency: "EUR".into() })),
            ("paid", Kind::Money(Money { amount: "13.75".into(), currency: "USD".into() })),
        ]),
    }, &indexer_tx).await.unwrap();
    let saved = server::tables_data::get_table_data(&pool,
        common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: profile, table_name: "invoices".into(), id: invoice.inserted_id,
        },
    ).await.unwrap();
    assert_eq!(saved.data["Billing currency"], "EUR");
    assert_eq!(saved.data["Settlement currency"], "USD");
    assert_eq!(saved.data["price"], "12.50");
    assert_eq!(saved.data["paid"], "13.75");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn resolving_currency_requires_source_table_read_permission() {
    use common::proto::kompress::tables_data::{ResolveRowCurrencyRequest, resolve_row_currency_request};
    use common::proto::kompress::tables_data::tables_data_server::TablesData;
    use server::auth::rbac;
    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let customer = post_table_data(&pool, PostTableDataRequest {
        profile_name: profile_name.clone(), table_name: "customers".to_string(),
        data: row(&[("currency", text("EUR"))]),
    }, &indexer_tx).await.unwrap();
    let role = format!("currency-reader-{profile_name}");
    sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ($1, 'data', FALSE)")
        .bind(&role).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, 'read')")
        .bind(&role).bind(rbac::table_object(&profile_name, "invoices")).execute(&pool).await.unwrap();
    let _ = rbac::init_rbac(&pool).await;
    rbac::reload(&pool).await.unwrap();
    let service = server::tables_data::grpc::TablesDataService { db_pool: pool.clone(), indexer_tx };
    for allowed in [false, true] {
        if allowed {
            sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, 'read')")
                .bind(&role).bind(rbac::table_object(&profile_name, "customers")).execute(&pool).await.unwrap();
            rbac::reload(&pool).await.unwrap();
        }
        let mut request = crate::common::superadmin_request(ResolveRowCurrencyRequest {
            profile_name: profile_name.clone(), table_name: "invoices".to_string(),
            currency_column: "mena".to_string(),
            link: Some(resolve_row_currency_request::Link::LinkId(customer.inserted_id)),
        });
        request.extensions_mut().insert(server::auth::middleware::AuthenticatedUser {
            id: uuid::Uuid::nil(), role: role.clone(),
        });
        let result = service.resolve_row_currency(request).await;
        if allowed {
            assert_eq!(result.unwrap().into_inner().currency, "EUR");
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::PermissionDenied);
        }
    }
}

#[tokio::test]
async fn an_atomic_import_reads_currency_from_its_earlier_source_insert() {
    use common::proto::kompress::tables_data::{
        BeginTableDataImportRequest, CommitTableDataImportRequest, ImportReferenceMatch,
        StageTableDataImportRequest, TableDataImportRow,
        tables_data_server::TablesData,
    };
    use server::tables_data::grpc::TablesDataService;
    use uuid::Uuid;

    fn request<T>(actor: Uuid, value: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(value);
        request.extensions_mut().insert(server::auth::jwt::Claims {
            sub: actor,
            exp: i64::MAX,
            iat: 0,
            epoch: 0,
        });
        request.extensions_mut().insert(server::auth::middleware::AuthenticatedUser {
            id: actor,
            role: server::auth::rbac::SUPERADMIN.to_string(),
        });
        request
    }

    let pool = setup_isolated_db().await;
    let profile = customers_and_invoices(&pool).await;
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&pool).await.unwrap();
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let service = TablesDataService { db_pool: pool.clone(), indexer_tx };
    let definitions: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT definition.table_name, definition.id, definition.import_revision
         FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name IN ('customers', 'invoices')",
    )
    .bind(&profile).fetch_all(&pool).await.unwrap();
    let customer_table = definitions.iter().find(|entry| entry.0 == "customers").unwrap();
    let source = server::catalog::shared::table_source::load(&*pool, customer_table.1)
        .await.unwrap();
    // Reserve a known next id so the staged link uses an id, without needing
    // a display-name lookup outside the import transaction.
    let sequence: String = sqlx::query_scalar("SELECT pg_get_serial_sequence($1, 'id')")
        .bind(source.physical_relation()).fetch_one(&pool).await.unwrap();
    let customer_id: i64 = sqlx::query_scalar("SELECT nextval($1::regclass)")
        .bind(&sequence).fetch_one(&pool).await.unwrap();
    sqlx::query("SELECT setval($1::regclass, $2, FALSE)")
        .bind(&sequence).bind(customer_id).execute(&pool).await.unwrap();
    let import_id = service.begin_table_data_import(request(actor, BeginTableDataImportRequest {
        profile_name: profile.clone(),
    })).await.unwrap().into_inner().import_id;
    for (table, data) in [
        ("customers", row(&[("name", text("Acme")), ("currency", text("CZK"))])),
        ("invoices", row(&[
            ("customer", Kind::Link(LinkValue { id: customer_id, ..Default::default() })),
            ("price", Kind::Money(Money { amount: "10.50".into(), currency: "CZK".into() })),
        ])),
    ] {
        let revision = definitions.iter().find(|entry| entry.0 == table).unwrap().2;
        service.stage_table_data_import(request(actor, StageTableDataImportRequest {
            import_id: import_id.clone(),
            table_name: table.to_string(),
            expected_table_revision: revision,
            rows: vec![TableDataImportRow {
                data,
                reference_match: ImportReferenceMatch::Key as i32,
                link_matches: Vec::new(),
            }],
        })).await.unwrap();
    }
    let committed = service.commit_table_data_import(request(actor, CommitTableDataImportRequest {
        import_id,
    })).await.expect("the linking insert must see the uncommitted source currency").into_inner();
    assert_eq!(committed.inserted_rows, 2);
    let invoice_table = definitions.iter().find(|entry| entry.0 == "invoices").unwrap();
    let mappings = server::catalog::shared::column_mapping::load_table_column_mappings(
        &*pool, invoice_table.1, &[],
    ).await.unwrap();
    assert!(mappings.iter().all(|column| column.display_name != "mena"));
    let source = server::catalog::shared::table_source::load(&*pool, invoice_table.1)
        .await.unwrap();
    let id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE deleted = FALSE", source.physical_relation(),
    ))).fetch_one(&pool).await.unwrap();
    let saved = server::tables_data::get_table_data(&pool,
        common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: profile, table_name: "invoices".into(), id,
        },
    ).await.unwrap();
    assert_eq!(saved.data["mena"], "CZK");
    assert_eq!(saved.data["price"], "10.50");
}

#[tokio::test]
async fn a_currency_source_must_be_a_currency_column() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile_name.clone(), table_name: "customers".to_string(),
        columns: vec![column("name", "text")],
        ..Default::default()
    }).await.unwrap();
    let mut price = column("price", "money");
    price.row_currency = Some(RowCurrencyDefinition {
        column: "mena".to_string(), fill: CurrencyFill::LockedToSource as i32,
        source_link_column: "customer".to_string(), source_column: "name".to_string(),
    });
    let refused = post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile_name.clone(), table_name: "invoices".to_string(),
        columns: vec![column("customer", "link(customers)"), price],
        ..Default::default()
    }).await.expect_err("a text column cannot give a row its currency");
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert_eq!(refused.message(), server::i18n::text_args(
        "server-row-currency-source", &[("v0", "name".to_string())],
    ));
}

#[tokio::test]
async fn a_currency_column_holds_only_iso_codes() {
    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let customer = |currency: &str| PostTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: "customers".to_string(),
        data: row(&[("name", text("Acme")), ("currency", text(currency))]),
    };

    for wrong in ["Euro", "eur", "Acme"] {
        post_table_data(&pool, customer(wrong), &indexer_tx)
            .await
            .expect_err("a new row cannot hold something that is no ISO code");
    }
    let saved = post_table_data(&pool, customer("EUR"), &indexer_tx)
        .await
        .expect("an ISO code is a currency");
    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "customers".to_string(),
            id: saved.inserted_id,
            data: row(&[("currency", text("Euro"))]),
            expected_revision: saved.row_revision,
        },
        &indexer_tx,
    )
    .await
    .expect_err("an edit cannot hold something that is no currency");

    // The locked row takes that currency, so an amount in it fits.
    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "invoices".to_string(),
            data: row(&[
                ("customer", Kind::Link(LinkValue { id: saved.inserted_id, version: None })),
                ("price", Kind::Money(common::proto::kompress::common::Money {
                    amount: "100.00".to_string(),
                    currency: "EUR".to_string(),
                })),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("the amount is in the customer's currency");
}

#[tokio::test]
async fn adding_a_currency_column_that_exists_is_refused() {
    use common::proto::kompress::table_definition::AddTableColumnsRequest;
    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    let refused = server::table_definition::add_table_columns(&pool, AddTableColumnsRequest {
        profile_name, table_name: "customers".to_string(),
        columns: vec![column("currency", "currency")], ..Default::default()
    }).await.expect_err("nothing would be added");
    assert_eq!(refused.code(), tonic::Code::AlreadyExists);
}

#[tokio::test]
async fn a_blueprint_cannot_bring_a_bad_currency_setup() {
    use common::proto::kompress::table_definition::{
        ExportProfileBlueprintRequest, ImportProfileBlueprintRequest,
        PlanProfileBlueprintImportRequest,
    };
    use serde_json::{Value as Json, json};
    use server::table_definition::{
        export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import,
    };

    fn column_named<'a>(blueprint: &'a mut Json, table: &str, name: &str) -> &'a mut Json {
        blueprint["tables"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|candidate| candidate["name"] == table)
            .unwrap()["columns"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|candidate| candidate["name"] == name)
            .unwrap()
    }

    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let exported: Json = serde_json::from_str(
        &export_profile_blueprint(&pool, ExportProfileBlueprintRequest {
            profile_name,
            table_names: vec!["customers".to_string(), "invoices".to_string()],
        })
        .await
        .unwrap()
        .blueprint_json,
    )
    .unwrap();
    let tampered: [(&str, Box<dyn Fn(&mut Json)>); 3] = [
        ("a text source", Box::new(|blueprint| {
            column_named(blueprint, "invoices", "price")["row_currency"]["fill"]["source"]
                ["source_column"] = "name".into();
        })),
        ("a source read through a column that is no link", Box::new(|blueprint| {
            column_named(blueprint, "invoices", "price")["row_currency"]["fill"]["source"]
                ["link_column"] = "note".into();
        })),
        ("a currency column named like another column", Box::new(|blueprint| {
            column_named(blueprint, "invoices", "price")["row_currency"]["column"] = "customer".into();
        })),
    ];

    let import = |blueprint: Json| {
        let pool = &pool;
        async move {
            let target = unique_profile_name();
            crate::common::enable_profile_modules(pool, &target, &[]).await;
            let blueprint_json = blueprint.to_string();
            let plan = plan_profile_blueprint_import(pool, PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
                target_profile_name: target.clone(),
                blueprint_json: blueprint_json.clone(),
            })
            .await?;
            import_profile_blueprint(pool, ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
                target_profile_name: target,
                blueprint_json,
                expected_plan_sha256: plan.plan_sha256,
            }, actor)
            .await
            .map(|_| ())
        }
    };

    for (what, tamper) in tampered {
        let mut blueprint = exported.clone();
        tamper(&mut blueprint);
        assert!(import(blueprint).await.is_err(), "{what} must be refused");
    }
    import(exported).await.expect("the untouched blueprint must import");
}

#[tokio::test]
async fn renaming_columns_cannot_shadow_a_source_currency_field() {
    use common::proto::kompress::table_definition::{
        ColumnPresentation, SetColumnPresentationRequest,
    };
    use server::table_definition::set_column_presentation;

    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "payments".to_string(),
            columns: vec![column("invoice", "link(invoices)")],
            ..Default::default()
        },
    )
    .await
    .expect("payments child table must be created");

    let (table_id, row_revision): (i64, i64) = sqlx::query_as(
        r#"SELECT td.id, td.row_revision
           FROM table_definitions td
           JOIN schemas s ON td.schema_id = s.id
           WHERE s.name = $1 AND td.table_name = 'invoices' AND td.deleted = FALSE"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();

    let columns: Vec<(i64, String, bool)> = sqlx::query_as(
        r#"SELECT id, display_name, child_link_column_id IS NOT NULL
           FROM table_definition_columns
           WHERE table_definition_id = $1
           ORDER BY ordinal"#,
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(
        columns.iter().any(|(_, name, child)| name == "payments" && *child),
        "invoices should have a child reference column for payments"
    );

    let rename_one = |target: &str, new_alias: &str| {
        columns
            .iter()
            .map(|(id, name, _)| ColumnPresentation {
                column_id: *id,
                alias: if name == target {
                    new_alias.to_string()
                } else {
                    name.clone()
                },
            })
            .collect::<Vec<_>>()
    };

    for (target, colliding_alias, reason) in [
        ("note", "MENA", "a regular column cannot shadow a source currency field"),
        ("payments", "mena", "a child reference column cannot shadow a source currency field"),
    ] {
        let error = set_column_presentation(
            &pool,
            SetColumnPresentationRequest {
                profile_name: profile_name.clone(),
                table_name: "invoices".to_string(),
                columns: rename_one(target, colliding_alias),
                expected_row_version: row_revision,
            },
        )
        .await
        .expect_err(reason);
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            error.message(),
            server::i18n::text_args("server-row-currency-shared", &[("v0", "mena".to_string())])
        );
    }

    let renamed: Vec<ColumnPresentation> = columns
        .iter()
        .map(|(id, name, _)| ColumnPresentation {
            column_id: *id,
            alias: match name.as_str() {
                "note" => "memo".to_string(),
                "payments" => "settlements".to_string(),
                _ => name.clone(),
            },
        })
        .collect();
    let response = set_column_presentation(
        &pool,
        SetColumnPresentationRequest {
            profile_name,
            table_name: "invoices".to_string(),
            columns: renamed.clone(),
            expected_row_version: row_revision,
        },
    )
    .await
    .expect("non-colliding renames must succeed");
    assert!(response.success);
    assert_eq!(response.columns, renamed);
}
