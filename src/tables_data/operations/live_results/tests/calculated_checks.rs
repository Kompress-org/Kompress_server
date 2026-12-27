use super::*;
use crate::auth::rbac;
use crate::catalog::shared::{cell::Cell, row_data::PhysicalRow};
use crate::table_validation::{config, repo};
use common::grpc_error::{IMPORT_FAILED_ROW_INDEX_METADATA_KEY, import_row_problem};
use common::proto::kompress::table_validation::AllowedValues;

const DESCRIPTION: &str =
    "Fakturovať sa dá až po vyplnení dátumov dodania, vystavenia a splatnosti na zákazke";

async fn allow_only(f: &Fixture, table_name: &str, name: &str, value: &str) {
    let table = f.ids(table_name).await.1;
    let physical = f.physical(table_name, name).await;
    let mut rule = config::empty_field_validation(name.into());
    rule.allowed_values = Some(AllowedValues {
        values: vec![value.into()],
        allow_empty: false,
        case_insensitive: false,
    });
    let mut tx = f.pool.begin().await.unwrap();
    repo::store_field_validation(
        &mut tx,
        table,
        &physical,
        rule,
        repo::RequiredSettingSource::User,
        None,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

async fn reader(f: &Fixture, grant: String) {
    sqlx::query("INSERT INTO users (id, username, role, phone_country) VALUES ($1, 'editor', 'accountant', 'SK')")
        .bind(Uuid::nil()).execute(f.pool.pool()).await.unwrap();
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')",
    )
    .bind(grant)
    .execute(f.pool.pool())
    .await
    .unwrap();
    if rbac::init_rbac(&f.pool).await.is_err() {
        rbac::reload(&f.pool).await.unwrap();
    }
}

async fn invoices(pool: sqlx::PgPool, description: &str, read_orders: bool) -> (Fixture, i64, i64) {
    let f = Fixture::new(pool).await;
    f.define(
        "Zakazka",
        vec![
            column("Datum_dodania", "date"),
            column("Datum_vystavenia", "date"),
            column("Datum_splatnosti", "date"),
        ],
    )
    .await;
    f.define(
        "Fakturacia",
        vec![
            column("Order", "link(Zakazka)"),
            column("Stav", "text"),
            linked_value("Delivery", "Order", "Datum_dodania"),
            linked_value("Issue", "Order", "Datum_vystavenia"),
            linked_value("Due", "Order", "Datum_splatnosti"),
            column("Date check", "text"),
        ],
    )
    .await;
    let table = f.ids("Fakturacia").await.1;
    post_table_script(
        &f.pool,
        PostTableScriptRequest {
            table_definition_id: table,
            target_column: "Date check".into(),
            description: description.into(),
            script: r#"(if (member (steel_get_column "Stav") (list "k" "f"))
                    (if (and (has-var? "Delivery") (has-var? "Issue") (has-var? "Due")) "ano" "nie")
                    "ano")"#
                .into(),
            enforcement: ScriptEnforcement::Strict.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE table_definition_id = $1 AND display_name = 'Date check'")
        .bind(table).execute(f.pool.pool()).await.unwrap();
    allow_only(&f, "Fakturacia", "Date check", "ano").await;

    let grant = if read_orders {
        rbac::profile_object(PROFILE)
    } else {
        rbac::table_object(PROFILE, "Fakturacia")
    };
    reader(&f, grant).await;
    let order = f
        .insert(
            "Zakazka",
            vec![(
                "Datum_vystavenia",
                cell(Kind::Temporal("2026-01-10".into())),
            )],
        )
        .await;
    let invoice = f
        .insert(
            "Fakturacia",
            vec![("Order", link(order)), ("Stav", text("draft"))],
        )
        .await;
    (f, order, invoice)
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn hidden_check_explains_empty_linked_dates(pool: sqlx::PgPool) {
    let (f, order, invoice) = invoices(pool, DESCRIPTION, true).await;
    let edit = f
        .try_update("Fakturacia", invoice, vec![("Stav", text("k"))])
        .await
        .unwrap_err();
    let row = import_row([("Stav", text("k")), ("Order", link(order))]);
    let import = f.import(vec![("Fakturacia", vec![row])]).await.unwrap_err();
    assert_eq!(
        import
            .metadata()
            .get(IMPORT_FAILED_ROW_INDEX_METADATA_KEY)
            .unwrap(),
        "0"
    );
    let inputs = PhysicalRow::from_storage(
        [
            (
                f.physical("Fakturacia", "Order").await,
                Cell::Link {
                    id: order,
                    version: None,
                },
            ),
            (
                f.physical("Fakturacia", "Stav").await,
                Cell::Text("k".into()),
            ),
        ]
        .into(),
    );
    let mapped = f
        .batch()
        .await
        .insert(TransactionalInsert {
            profile_name: PROFILE.into(),
            table_name: "Fakturacia".into(),
            actor: Uuid::nil(),
            row: IncomingRow::MappedInputs(inputs),
            user_timezone: "UTC".into(),
            phone_country: None,
        })
        .await
        .unwrap_err();
    for error in [edit, import, mapped] {
        assert_eq!(error.code(), Code::InvalidArgument);
        assert!(crate::table_validation::calculated::is_failure(&error));
        assert_eq!(
            error.message(),
            format!("{DESCRIPTION}. Empty now in Zakazka: Datum_dodania, Datum_splatnosti.")
        );
        let problem = import_row_problem(&error).unwrap();
        assert_eq!(problem.title, error.message());
        assert!(
            problem.column.is_empty() && problem.received.is_none() && problem.database.is_empty()
        );
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn undescribed_check_names_the_check_and_empty_inputs(pool: sqlx::PgPool) {
    let (f, _, invoice) = invoices(pool, "  ", true).await;
    let error = f
        .try_update("Fakturacia", invoice, vec![("Stav", text("k"))])
        .await
        .unwrap_err();
    assert_eq!(
        error.message(),
        "The calculated check “Date check” did not pass. Empty now in Zakazka: Datum_dodania, Datum_splatnosti."
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn unreadable_source_is_omitted_from_check_and_import(pool: sqlx::PgPool) {
    let (f, _, invoice) = invoices(pool, "Check Datum_dodania in Zakazka", false).await;
    let error = f
        .try_update("Fakturacia", invoice, vec![("Stav", text("k"))])
        .await
        .unwrap_err();
    assert_eq!(
        error.message(),
        "The calculated check “Date check” did not pass."
    );
    let problem = import_row_problem(&error).unwrap();
    assert_eq!(problem.title, error.message());
    assert!(problem.column.is_empty());
    let args = error
        .metadata()
        .get_bin("kompress-message-args-bin")
        .unwrap()
        .to_bytes()
        .unwrap();
    let args = std::str::from_utf8(&args).unwrap();
    assert!(!args.contains("Zakazka") && !args.contains("Datum_") && !args.contains("Delivery"));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn same_row_check_lists_only_empty_local_inputs(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define(
        "notes",
        vec![
            column("Label", "text"),
            column("Comment", "text"),
            column("Review", "text"),
        ],
    )
    .await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    f.formula(
        "notes",
        "Review",
        r#"(if (has-var? "Comment") "ano" "nie")"#,
    )
    .await;
    allow_only(&f, "notes", "Review", "ano").await;
    let table = f.ids("notes").await.1;
    let revision = crate::catalog::repo::tables::row_revision_by_id(f.pool.pool(), table)
        .await
        .unwrap()
        .unwrap();
    let columns: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id, display_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    ).bind(table).fetch_all(f.pool.pool()).await.unwrap();
    use common::proto::kompress::table_definition::{
        ColumnPresentation, SetColumnPresentationRequest,
    };
    crate::table_definition::set_column_presentation(
        &f.pool,
        SetColumnPresentationRequest {
            profile_name: PROFILE.into(),
            table_name: "notes".into(),
            expected_row_version: revision,
            columns: columns
                .into_iter()
                .map(|(column_id, alias)| ColumnPresentation {
                    column_id,
                    alias: if alias == "Comment" {
                        "Review note".into()
                    } else {
                        alias
                    },
                })
                .collect(),
        },
    )
    .await
    .unwrap();
    let error = f
        .import(vec![(
            "notes",
            vec![import_row([("Label", text("saved"))])],
        )])
        .await
        .unwrap_err();
    assert_eq!(
        error.message(),
        "The calculated check “Review” did not pass. Empty now: Review note."
    );
}

#[sqlx::test(migrations = false)]
async fn typed_column_keeps_its_validation_error(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("Fakturacia", vec![column("Stav", "text")]).await;
    let invoice = f.insert("Fakturacia", vec![("Stav", text("draft"))]).await;
    allow_only(&f, "Fakturacia", "Stav", "draft").await;
    let error = f
        .try_update("Fakturacia", invoice, vec![("Stav", text("other"))])
        .await
        .unwrap_err();
    assert_eq!(
        error.message(),
        "Validation failed for column 'Stav': value is not one of the allowed options"
    );
    let problem = import_row_problem(&error).unwrap();
    assert_eq!(problem.column, "Stav");
    assert_eq!(problem.received.as_deref(), Some("other"));
    assert!(!crate::table_validation::calculated::is_failure(&error));
}
