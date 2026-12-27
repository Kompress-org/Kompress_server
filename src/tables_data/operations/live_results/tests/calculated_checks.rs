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
async fn hidden_check_without_description_omits_its_name(pool: sqlx::PgPool) {
    let (f, _, invoice) = invoices(pool, "  ", true).await;
    let error = f
        .try_update("Fakturacia", invoice, vec![("Stav", text("k"))])
        .await
        .unwrap_err();
    assert_eq!(
        error.message(),
        "A calculated check did not pass. Empty now in Zakazka: Datum_dodania, Datum_splatnosti."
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
    assert_eq!(error.message(), "A calculated check did not pass.");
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
    assert!(!args.contains("Date check"));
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

async fn review(f: &Fixture, table: &str, script: &str, description: &str) {
    post_table_script(
        &f.pool,
        PostTableScriptRequest {
            table_definition_id: f.ids(table).await.1,
            target_column: "Review".into(),
            script: script.into(),
            description: description.into(),
            enforcement: ScriptEnforcement::Strict.into(),
            ..Default::default()
        },
    ).await.unwrap();
    allow_only(f, table, "Review", "ok").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn indirect_source_hides_description_and_check_name(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("orders", vec![column("Secret", "text")]).await;
    f.define("notes", vec![
        column("Order", "link(orders)"),
        linked_value("Value", "Order", "Secret"),
        column("Middle", "text"),
        column("Comment", "text"),
        column("Review", "text"),
    ]).await;
    f.formula("notes", "Middle", r#"(if (has-var? "Value") "yes" "no")"#).await;
    review(&f, "notes", r#"(if (and (has-var? "Middle") (has-var? "Comment")) "ok" "bad")"#,
        "Check Secret in orders").await;
    reader(&f, rbac::table_object(PROFILE, "notes")).await;
    let order = f.insert("orders", vec![("Secret", text("filled"))]).await;
    let error = f.import(vec![("notes", vec![import_row([("Order", link(order))])])]).await.unwrap_err();
    assert_eq!(error.message(), "A calculated check did not pass. Empty now: Comment.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn related_count_checks_the_middle_table(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("headers", vec![column("Label", "text"), column("Review", "text")]).await;
    f.define("groups", vec![column("Header", "link(headers)")]).await;
    f.define("lines", vec![column("Group", "link(groups)")]).await;
    review(&f, "headers",
        r#"(if (decimal-eq (steel_related_count_rows "lines" "groups") 0) "bad" "ok")"#,
        "Add lines to groups").await;
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')")
        .bind(rbac::table_object(PROFILE, "lines")).execute(f.pool.pool()).await.unwrap();
    reader(&f, rbac::table_object(PROFILE, "headers")).await;
    let rows = || vec![("headers", vec![import_row([("Label", text("A"))])])];
    let error = f.import(rows()).await.unwrap_err();
    assert_eq!(error.message(), "A calculated check did not pass.");

    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')")
        .bind(rbac::table_object(PROFILE, "groups")).execute(f.pool.pool()).await.unwrap();
    rbac::reload(&f.pool).await.unwrap();
    assert_eq!(f.import(rows()).await.unwrap_err().message(), "Add lines to groups.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn required_formula_reports_the_editable_input(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("notes", vec![
        column("X", "text"),
        column("A", "text"),
        ColumnDefinition { required: true, ..column("B", "text") },
    ]).await;
    f.formula("notes", "A", r#"(steel_get_column "X")"#).await;
    f.formula("notes", "B", r#"(steel_get_column "A")"#).await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let id = f.insert("notes", vec![("X", text("filled"))]).await;
    let error = f.try_update("notes", id, vec![("X", text(""))]).await.unwrap_err();
    assert_eq!(error.message(), "The calculated check “B” did not pass. Empty now: X.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn copies_and_overrides_are_local_inputs(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("orders", vec![column("Label", "text"), column("First", "text"), column("Second", "text")]).await;
    let mut copy = linked_value("Copy", "Order", "First");
    let mut manual = linked_value("Manual", "Order", "Second");
    for field in [&mut copy, &mut manual] {
        field.linked_value.as_mut().unwrap().mode = LinkMode::Copied.into();
    }
    manual.linked_value.as_mut().unwrap().overridable = true;
    f.define("notes", vec![
        column("Order", "link(orders)"), copy, manual, column("State", "text"), column("Review", "text"),
    ]).await;
    review(&f, "notes", r#"(if (member (steel_get_column "State") (list "k"))
        (if (and (has-var? "Copy") (has-var? "Manual")) "ok" "bad") "ok")"#, "Fill both values").await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let order = f.insert("orders", vec![("Label", text("A"))]).await;
    let note = f.insert("notes", vec![("Order", link(order)), ("State", text("draft"))]).await;
    f.update("orders", order, vec![("First", text("new")), ("Second", text("new"))]).await;
    let error = f.try_update("notes", note, vec![("State", text("k"))]).await.unwrap_err();
    assert_eq!(error.message(), "Fill both values. Empty now: Copy, Manual.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn dependent_check_identifies_the_table_to_edit(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("orders", vec![column("State", "text")]).await;
    f.define("notes", vec![
        column("Order", "link(orders)"), column("Comment", "text"), column("Review", "text"),
    ]).await;
    review(&f, "notes", r#"(if (member (steel_get_column "Order" "State") (list "k"))
        (if (has-var? "Comment") "ok" "bad") "ok")"#, "Explain the change").await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let order = f.insert("orders", vec![("State", text("draft"))]).await;
    f.insert("notes", vec![("Order", link(order))]).await;
    let error = f.try_update("orders", order, vec![("State", text("k"))]).await.unwrap_err();
    assert_eq!(error.message(), "Explain the change. Empty now in notes: Comment.");

    sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE table_definition_id = $1 AND display_name = 'Comment'")
        .bind(f.ids("notes").await.1).execute(f.pool.pool()).await.unwrap();
    let error = f.try_update("orders", order, vec![("State", text("k"))]).await.unwrap_err();
    assert_eq!(error.message(), "notes: A calculated check did not pass.");

    sqlx::query("UPDATE role_permissions SET object = $1 WHERE role = 'accountant' AND object = $2")
        .bind(rbac::table_object(PROFILE, "orders")).bind(rbac::profile_object(PROFILE))
        .execute(f.pool.pool()).await.unwrap();
    rbac::reload(&f.pool).await.unwrap();
    let error = f.try_update("orders", order, vec![("State", text("k"))]).await.unwrap_err();
    assert_eq!(error.message(), "A calculated check did not pass.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn disabled_columns_are_not_named(pool: sqlx::PgPool) {
    use common::field_type::{AccountingField, FieldType};
    use crate::table_script::derived::DerivedModel;
    use crate::table_validation::calculated::{CheckSite, reject};

    let f = Fixture::new(pool).await;
    f.define("notes", vec![column("Currency", "text"), column("Comment", "text"), column("Review", "text")]).await;
    review(&f, "notes", r#"(if (and (has-var? "Currency") (has-var? "Comment")) "ok" "bad")"#,
        "Enter the Currency").await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let table = f.ids("notes").await.1;
    let output = f.physical("notes", "Review").await;
    let mut tx = f.pool.begin().await.unwrap();
    // Account currency is invisible when currency conversion is off.
    sqlx::query("UPDATE table_definition_columns SET field_type = $1 WHERE table_definition_id = $2 AND display_name = 'Currency'")
        .bind(FieldType::Accounting(AccountingField::AccountCurrency).to_string())
        .bind(table).execute(&mut *tx).await.unwrap();
    let model = DerivedModel::load(&mut tx, table).await.unwrap();
    let error = reject(
        &mut tx, Some(Uuid::nil()), table, CheckSite::Current, &model, model.script(&output).unwrap(),
        &PhysicalRow::from_storage(Default::default()), &mut Default::default(),
    ).await.unwrap_err();
    assert_eq!(error.message(), "A calculated check did not pass. Empty now: Comment.");
}
