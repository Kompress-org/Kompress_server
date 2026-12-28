use super::*;
use crate::auth::rbac;
use crate::catalog::shared::{cell::Cell, row_data::PhysicalRow};
use crate::table_validation::{config, repo};
use crate::tables_data::operations::row_batch::MappedRow;
use common::grpc_error::{IMPORT_FAILED_ROW_INDEX_METADATA_KEY, import_row_problem};
use common::proto::kompress::table_validation::{AllowedValues, CharacterLimits, CountMode};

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

pub(super) async fn reader(f: &Fixture, grant: String) {
    sqlx::query("INSERT INTO users (id, username, role, phone_country) VALUES ($1, 'editor', 'accountant', 'SK') ON CONFLICT (id) DO UPDATE SET role = EXCLUDED.role")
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
            column("Zakazka", "link(Zakazka)"),
            column("Stav", "text"),
            linked_value("Delivery", "Zakazka", "Datum_dodania"),
            linked_value("Issue", "Zakazka", "Datum_vystavenia"),
            linked_value("Due", "Zakazka", "Datum_splatnosti"),
            column("Datumy_zakazky", "text"),
        ],
    )
    .await;
    let table = f.ids("Fakturacia").await.1;
    post_table_script(
        &f.pool,
        PostTableScriptRequest {
            table_definition_id: table,
            target_column: "Datumy_zakazky".into(),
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
    sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE table_definition_id = $1 AND display_name = 'Datumy_zakazky'")
        .bind(table).execute(f.pool.pool()).await.unwrap();
    allow_only(&f, "Fakturacia", "Datumy_zakazky", "ano").await;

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
            vec![("Zakazka", link(order)), ("Stav", text("draft"))],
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
    let row = import_row([("Stav", text("k")), ("Zakazka", link(order))]);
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
                f.physical("Fakturacia", "Zakazka").await,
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
            format!("{DESCRIPTION}.\nNot filled in on Zakazka: Datum_dodania, Datum_splatnosti.")
        );
        let problem = import_row_problem(&error).unwrap();
        assert_eq!(problem.title, error.message());
        assert!(problem.column.is_empty() && problem.received.is_none() && problem.database.is_empty());
    }
    f.update("Zakazka", order, vec![("Datum_vystavenia", cell(Kind::Empty(Default::default())))]).await;
    let error = f.try_update("Fakturacia", invoice, vec![("Stav", text("k"))]).await.unwrap_err();
    assert_eq!(error.message(), format!("{DESCRIPTION}.\nNot filled in on Zakazka: Datum_dodania, Datum_vystavenia, Datum_splatnosti."));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn hidden_check_without_description_keeps_the_reason_without_its_name(pool: sqlx::PgPool) {
    let (f, _, invoice) = invoices(pool, "  ", true).await;
    let error = f
        .try_update("Fakturacia", invoice, vec![("Stav", text("k"))])
        .await
        .unwrap_err();
    let expected = "A calculated value in Fakturacia is not one of the allowed options.\nNot filled in on Zakazka: Datum_dodania, Datum_splatnosti.";
    assert_eq!(error.message(), expected);
    assert!(import_row_problem(&error).unwrap().column.is_empty());

    sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE table_definition_id = $1")
        .bind(f.ids("Zakazka").await.1).execute(f.pool.pool()).await.unwrap();
    let error = f.try_update("Fakturacia", invoice, vec![("Stav", text("k"))]).await.unwrap_err();
    assert_eq!(error.message(), format!("{expected}\nThis column is not on the form. Contact an administrator."));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn unreadable_source_is_omitted_from_check_and_import(pool: sqlx::PgPool) {
    let (f, _, invoice) = invoices(pool, "Check Datum_dodania in Zakazka", false).await;
    let error = f
        .try_update("Fakturacia", invoice, vec![("Stav", text("k"))])
        .await
        .unwrap_err();
    assert_eq!(error.message(), "A calculated value in Fakturacia is not one of the allowed options.\nThis column is not on the form. Contact an administrator.");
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
    assert!(!args.contains("Datumy_zakazky"));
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
        "Review in notes is not one of the allowed options.\nNot filled in: Review note."
    );
    let args = error.metadata().get_bin("kompress-message-args-bin").unwrap().to_bytes().unwrap();
    let args: serde_json::Value = serde_json::from_slice(&args).unwrap();
    assert_eq!(args["inputs"], r#"["Review note"]"#);
    let problem = import_row_problem(&error).unwrap();
    assert_eq!(problem.column, "Review");
    assert_eq!(problem.received.as_deref(), Some("nie"));
    assert_eq!(problem.database, "Review allows: ano");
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
    assert_eq!(error.message(), "A calculated value in notes is not one of the allowed options.\nNot filled in: Comment.");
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
    assert_eq!(error.message(), "A calculated value in headers is not one of the allowed options.\nContact an administrator.");

    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')")
        .bind(rbac::table_object(PROFILE, "groups")).execute(f.pool.pool()).await.unwrap();
    rbac::reload(&f.pool).await.unwrap();
    assert_eq!(f.import(rows()).await.unwrap_err().message(), "Review in headers is not one of the allowed options.\nAdd lines to groups.");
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
    assert_eq!(error.message(), "In table notes: X is required because B needs it\nNot filled in: X.");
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
    assert_eq!(error.message(), "Review in notes is not one of the allowed options.\nFill both values.\nNot filled in: Copy, Manual.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn dependent_check_identifies_the_table_to_edit(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("orders", vec![column("State", "text")]).await;
    post_table_definition(&f.pool, PostTableDefinitionRequest {
        profile_name: PROFILE.into(),
        table_name: "Invoices".into(),
        columns: vec![
            column("Order", "link(orders)"), column("Number", "text"),
            column("Comment", "text"), column("Review", "text"),
        ],
        row_display_columns: vec!["Number".into()],
        ..Default::default()
    }).await.unwrap();
    review(&f, "Invoices", r#"(if (member (steel_get_column "Order" "State") (list "k"))
        (if (has-var? "Comment") "ok" "bad") "ok")"#, "Explain the change").await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let order = f.insert("orders", vec![("State", text("draft"))]).await;
    let mut affected = None;
    for number in 1..=5 {
        let mut data = vec![("Order", link(order)), ("Number", text(&format!("INV 2026/{number:02}")))];
        if number != 4 { data.push(("Comment", text("Checked"))); }
        let id = f.insert("Invoices", data).await;
        if number == 4 { affected = Some(id); }
    }
    let id = affected.unwrap();
    let error = f.try_update("orders", order, vec![("State", text("k"))]).await.unwrap_err();
    let prefix = format!("The change cannot be saved because of record “INV 2026/04” (no. {id}) in Invoices.");
    assert_eq!(error.message(), format!("{prefix}\nReview in Invoices is not one of the allowed options.\nExplain the change.\nNot filled in: Comment."));
    assert_eq!(import_row_problem(&error).unwrap().title, error.message());

    sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE table_definition_id = $1 AND display_name = 'Comment'")
        .bind(f.ids("Invoices").await.1).execute(f.pool.pool()).await.unwrap();
    let error = f.try_update("orders", order, vec![("State", text("k"))]).await.unwrap_err();
    assert_eq!(error.message(), format!("{prefix}\nReview in Invoices is not one of the allowed options.\nExplain the change.\nNot filled in: Comment.\nThe input Comment is not on the form. Contact an administrator."));

    sqlx::query("UPDATE role_permissions SET object = $1 WHERE role = 'accountant' AND object = $2")
        .bind(rbac::table_object(PROFILE, "orders")).bind(rbac::profile_object(PROFILE))
        .execute(f.pool.pool()).await.unwrap();
    rbac::reload(&f.pool).await.unwrap();
    let error = f.try_update("orders", order, vec![("State", text("k"))]).await.unwrap_err();
    assert_eq!(error.message(), "The change would violate a rule in a table you cannot access. Contact an administrator.");
    assert!(error.metadata().get_bin("kompress-message-args-bin").is_none());
    let problem = import_row_problem(&error).unwrap();
    assert!(problem.column.is_empty() && problem.received.is_none() && problem.database_row.is_none());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn disabled_columns_are_not_named(pool: sqlx::PgPool) {
    use common::field_type::{AccountingField, FieldType};
    use crate::table_script::derived::DerivedModel;
    use crate::table_validation::calculated::{CheckSite, Reason, reject};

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
    let error = reject::<()>(
        &mut tx, Some(Uuid::nil()), table, CheckSite::Current, Reason::Allowed,
        Status::invalid_argument("not allowed"), &model, model.script(&output).unwrap(),
        &PhysicalRow::from_storage(Default::default()), &mut Default::default(),
    ).await.unwrap_err();
    assert_eq!(error.message(), "A calculated value in notes is not one of the allowed options.\nNot filled in: Comment.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn calculated_rules_keep_reason_and_description(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("Customers", vec![column("Name", "text"), column("Meno", "text")]).await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let table = f.ids("Customers").await.1;
    let key = f.physical("Customers", "Meno").await;
    let mut rule = config::empty_field_validation("Meno".into());
    rule.limits = Some(CharacterLimits { max: 10, count_mode: CountMode::Chars.into(), ..Default::default() });
    rule.allowed_values = Some(AllowedValues { values: vec!["Alice".into()], ..Default::default() });
    let mut tx = f.pool.begin().await.unwrap();
    repo::store_field_validation(&mut tx, table, &key, rule, repo::RequiredSettingSource::User, None).await.unwrap();
    tx.commit().await.unwrap();

    let option = "Meno in Customers is not one of the allowed options.";
    let length = "Meno in Customers is too long. Maximum length: 10 characters.";
    for description in ["", "Customer full name"] {
        post_table_script(&f.pool, PostTableScriptRequest {
            table_definition_id: table,
            target_column: "Meno".into(),
            script: r#"(steel_get_column "Name")"#.into(),
            description: description.into(),
            enforcement: ScriptEnforcement::Strict.into(),
            ..Default::default()
        }).await.unwrap();
        let explanation = if description.is_empty() { "" } else { "\nCustomer full name." };
        for hidden in [false, true] {
            sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = $1 WHERE table_definition_id = $2 AND physical_name = $3")
                .bind(hidden).bind(table).bind(&key).execute(f.pool.pool()).await.unwrap();
            let notice = if hidden { "\nThis column is not on the form. Contact an administrator." } else { "" };
            let option_message = match (hidden, description.is_empty()) {
                (true, false) => "Customer full name.".to_owned(),
                (true, true) => format!("A calculated value in Customers is not one of the allowed options.{notice}"),
                _ => format!("{option}{explanation}"),
            };
            for (name, expected, rule) in [
                ("Bob", option_message, "Meno allows: Alice"),
                ("Alexandra Green", format!("{length}{explanation}{notice}"), "Meno allows at most 10 characters"),
            ] {
                let error = f.import(vec![("Customers", vec![import_row([("Name", text(name))])])]).await.unwrap_err();
                assert_eq!(error.message(), expected);
                let problem = import_row_problem(&error).unwrap();
                assert_eq!(problem.title, expected);
                let lines = (problem.column.as_str(), problem.received.as_deref(), problem.database.as_str());
                assert_eq!(lines, if hidden { ("", None, "") } else { ("Meno", Some(name), rule) });
            }
        }
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn calculated_unique_value_names_the_column(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("Customers", vec![
        column("Name", "text"), ColumnDefinition { unique: true, ..column("Meno", "text") },
    ]).await;
    f.formula("Customers", "Meno", r#"(steel_get_column "Name")"#).await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    f.insert("Customers", vec![("Name", text("Alice"))]).await;
    let error = f.import(vec![("Customers", vec![import_row([("Name", text("Alice"))])])]).await.unwrap_err();
    assert_eq!(error.code(), Code::AlreadyExists);
    assert_eq!(error.message(), "Another record in Customers already has this value for Meno.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn calculation_type_range_and_execution_failures_are_distinct(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("Totals", vec![column("Input", "int"), column("Result", "int")]).await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    for (script, reason, detail) in [
        (r#"(decimal-div (steel_get_column "Input") 2)"#, "The result for Result in Totals has the wrong type.",
            Some("does not fit a int column")),
        (r#"(decimal-add (steel_get_column "Input") 2147483647)"#, "Result in Totals is outside the allowed range.",
            Some("number too large to fit in target type")),
        (r#"(decimal-div (steel_get_column "Input") 0)"#, "In table Totals: Script execution failed for 'Result':", None),
    ] {
        f.formula("Totals", "Result", script).await;
        let error = f.import(vec![("Totals", vec![import_row([("Input", int(1))])])]).await.unwrap_err();
        assert!(error.message().starts_with(reason), "{error}");
        if let Some(detail) = detail {
            assert!(error.message().ends_with(detail), "{error}");
        }
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn required_copied_link_keeps_the_record_and_description(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("Cenniky", vec![column("Label", "text"), column("Cena", "int")]).await;
    f.define("Polozky", vec![
        copied("Cennik", "link(Cenniky)"), ColumnDefinition { required: true, ..column("Suma", "int") },
    ]).await;
    post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id: f.ids("Polozky").await.1,
        target_column: "Suma".into(),
        script: r#"(steel_get_column "Cennik" "Cena")"#.into(),
        description: "Doplňte cenu".into(),
        enforcement: ScriptEnforcement::Strict.into(),
        ..Default::default()
    }).await.unwrap();
    reader(&f, rbac::profile_object(PROFILE)).await;
    let id = f.insert("Cenniky", vec![("Label", text("A"))]).await;
    let error = f.import(vec![("Polozky", vec![import_row([("Cennik", link(id))])])]).await.unwrap_err();
    assert_eq!(error.message(), format!("In table Polozky: Cennik → Cenniky:{id} has no Cena, and Suma needs it\nDoplňte cenu.\nNot filled in on Cennik → Cenniky: Cena."));
    let problem = import_row_problem(&error).unwrap();
    assert_eq!(problem.column, "Cennik");
    assert_eq!(problem.received, None);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn links_to_the_same_table_keep_their_names(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("adresar", vec![column("Name", "text"), column("ICO", "text")]).await;
    f.define("Orders", vec![
        column("Odberatel", "link(adresar)"), column("Dodavatel", "link(adresar)"),
        linked_value("Vendor", "Dodavatel", "ICO"), linked_value("Buyer", "Odberatel", "ICO"),
        column("Review", "text"),
    ]).await;
    review(&f, "Orders", r#"(if (and (has-var? "Vendor") (has-var? "Buyer")) "ok" "bad")"#, "").await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let a = f.insert("adresar", vec![("Name", text("A"))]).await;
    let b = f.insert("adresar", vec![("Name", text("B"))]).await;
    let row = import_row([("Dodavatel", link(a)), ("Odberatel", link(b))]);
    let error = f.import(vec![("Orders", vec![row])]).await.unwrap_err();
    assert_eq!(error.message(), "Review in Orders is not one of the allowed options.\nNot filled in on Odberatel → adresar: ICO.\nNot filled in on Dodavatel → adresar: ICO.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn system_and_write_only_saves_explain_hidden_rules(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("notes", vec![column("Label", "text"), column("Comment", "text"), column("Review", "text")]).await;
    review(&f, "notes", r#"(if (has-var? "Comment") "ok" "bad")"#, "Doplňte poznámku").await;
    sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE table_definition_id = $1 AND display_name = 'Review'")
        .bind(f.ids("notes").await.1).execute(f.pool.pool()).await.unwrap();
    let rows = || vec![("notes", vec![import_row([("Label", text("A"))])])];
    let expected = "Doplňte poznámku.\nNot filled in: Comment.";
    assert_eq!(f.import(rows()).await.unwrap_err().message(), expected);
    reader(&f, rbac::table_object(PROFILE, "notes")).await;
    for action in [rbac::action::IMPORT, rbac::action::INSERT, rbac::action::UPDATE] {
        sqlx::query("UPDATE role_permissions SET action = $1 WHERE role = 'accountant' AND object = $2")
            .bind(action).bind(rbac::table_object(PROFILE, "notes")).execute(f.pool.pool()).await.unwrap();
        rbac::reload(&f.pool).await.unwrap();
        assert_eq!(f.import(rows()).await.unwrap_err().message(), expected);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn new_dependent_record_has_no_temporary_number(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("orders", vec![column("Label", "text"), column("Review", "text")]).await;
    f.define("lines", vec![column("Order", "link(orders)")]).await;
    review(&f, "orders", r#"(if (decimal-eq (steel_related_count_rows "lines" "lines") 0) "ok" "bad")"#, "").await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let error = f.import(vec![
        ("orders", vec![import_row([("Label", text("A"))])]),
        ("lines", vec![import_row([("Order", link(1))])]),
    ]).await.unwrap_err();
    assert_eq!(error.message(), "The change cannot be saved because of a new record in orders.\nReview in orders is not one of the allowed options.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn changing_a_formula_identifies_the_existing_record(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("notes", vec![column("Label", "text"), column("Review", "text")]).await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let id = f.insert("notes", vec![("Label", text("bad"))]).await;
    allow_only(&f, "notes", "Review", "ok").await;
    let error = crate::table_script::operations::post::post_table_script_for_actor(
        &f.pool, PostTableScriptRequest {
            table_definition_id: f.ids("notes").await.1,
            target_column: "Review".into(),
            script: r#"(steel_get_column "Label")"#.into(),
            enforcement: ScriptEnforcement::Strict.into(),
            ..Default::default()
        }, Some(Uuid::nil()),
    ).await.unwrap_err();
    assert_eq!(error.message(), format!("The change cannot be saved because of record no. {id} in notes.\nReview in notes is not one of the allowed options."));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn calculated_text_rules_keep_details_without_optional_inputs(pool: sqlx::PgPool) {
    use common::proto::kompress::table_validation::{
        CharacterConstraint, CharacterConstraintKind, DisplayMask, PatternPosition, PatternPositionKind,
        PatternRule, PatternRules,
    };
    let f = Fixture::new(pool).await;
    f.define("notes", vec![column("Label", "text"), column("Optional", "text"), column("Review", "text")]).await;
    review(&f, "notes", r#"(if (has-var? "Optional") "ok" (steel_get_column "Label"))"#, "Review label").await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let table = f.ids("notes").await.1;
    let key = f.physical("notes", "Review").await;
    let mut rule = config::empty_field_validation("Review".into());
    rule.limits = Some(CharacterLimits { min: 2, max: 5, count_mode: CountMode::Chars.into(), ..Default::default() });
    rule.mask = Some(DisplayMask { pattern: "######".into(), input_char: "#".into(), ..Default::default() });
    rule.pattern = Some(PatternRules {
        rules: vec![PatternRule {
            position: Some(PatternPosition { kind: PatternPositionKind::PatternPositionSingle.into(), single: 1, ..Default::default() }),
            constraint: Some(CharacterConstraint { kind: CharacterConstraintKind::CharacterConstraintNumeric.into(), ..Default::default() }),
        }],
        ..Default::default()
    });
    let mut tx = f.pool.begin().await.unwrap();
    repo::store_field_validation(&mut tx, table, &key, rule, repo::RequiredSettingSource::User, None).await.unwrap();
    tx.commit().await.unwrap();
    for (name, expected) in [
        ("A", "Review in notes is too short. Minimum length: 2 characters."),
        ("A23456", "Review in notes is too long. Maximum length: 5 characters."),
        ("Az", "In table notes: Validation failed for column 'Review': character 'z' at raw position 1 does not satisfy the configured constraint"),
        ("A234567", "In table notes: Validation failed for column 'Review': value exceeds mask capacity of 6 raw characters"),
    ] {
        for hidden in [false, true] {
            sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = $1 WHERE table_definition_id = $2 AND physical_name = $3")
                .bind(hidden).bind(table).bind(&key).execute(f.pool.pool()).await.unwrap();
            let row = import_row([("Label", text(name))]);
            let error = f.import(vec![("notes", vec![row])]).await.unwrap_err();
            let notice = if hidden { "\nThis column is not on the form. Contact an administrator." } else { "" };
            assert_eq!(error.message(), format!("{expected}\nReview label.{notice}"));
        }
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn calculated_empty_and_required_keep_distinct_reasons(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("notes", vec![column("Label", "text"), column("Comment", "text"), column("Review", "text")]).await;
    f.formula("notes", "Review", r#"(if (has-var? "Comment") "ok" "")"#).await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let table = f.ids("notes").await.1;
    let key = f.physical("notes", "Review").await;
    for (required, expected) in [(false, "cannot be empty"), (true, "is required")] {
        let mut rule = config::empty_field_validation("Review".into());
        rule.required = required;
        rule.allowed_values = Some(AllowedValues { values: vec!["ok".into()], allow_empty: false, ..Default::default() });
        let mut tx = f.pool.begin().await.unwrap();
        repo::store_field_validation(&mut tx, table, &key, rule, repo::RequiredSettingSource::User, None).await.unwrap();
        tx.commit().await.unwrap();
        let row = import_row([("Label", text("A"))]);
        let error = f.import(vec![("notes", vec![row])]).await.unwrap_err();
        assert_eq!(error.message(), format!("Review in notes {expected}.\nNot filled in: Comment."));
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn hidden_empty_option_lists_inputs_in_table_order(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("notes", vec![
        column("Label", "text"), column("Zulu", "text"), column("Alpha", "text"), column("Review", "text"),
    ]).await;
    review(&f, "notes", r#"(if (and (has-var? "Alpha") (has-var? "Zulu")) "ok" "")"#, "Doplňte údaje.").await;
    sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE table_definition_id = $1 AND display_name = 'Review'")
        .bind(f.ids("notes").await.1).execute(f.pool.pool()).await.unwrap();
    reader(&f, rbac::profile_object(PROFILE)).await;
    let row = import_row([("Label", text("A"))]);
    let error = f.import(vec![("notes", vec![row])]).await.unwrap_err();
    assert_eq!(error.message(), "Doplňte údaje.\nNot filled in: Zulu, Alpha.");
    let args = error.metadata().get_bin("kompress-message-args-bin").unwrap().to_bytes().unwrap();
    let args: serde_json::Value = serde_json::from_slice(&args).unwrap();
    assert_eq!(args["inputs"], r#"["Zulu","Alpha"]"#);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn empty_linked_calculation_points_to_its_input(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("contacts", vec![column("Label", "text"), column("Name", "text"), column("Display", "text")]).await;
    f.formula("contacts", "Display", r#"(steel_get_column "Name")"#).await;
    f.define("notes", vec![
        column("Buyer", "link(contacts)"), linked_value("Shown", "Buyer", "Display"), column("Review", "text"),
    ]).await;
    review(&f, "notes", r#"(if (has-var? "Shown") "ok" "bad")"#, "").await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let contact = f.insert("contacts", vec![("Label", text("A"))]).await;
    let row = import_row([("Buyer", link(contact))]);
    let error = f.import(vec![("notes", vec![row])]).await.unwrap_err();
    assert_eq!(error.message(), "Review in notes is not one of the allowed options.\nNot filled in on Buyer → contacts: Name.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn empty_lookup_through_a_linked_formula_names_the_editable_source(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("contacts", vec![column("Label", "text"), column("Name", "text")]).await;
    f.define("orders", vec![
        column("Buyer", "link(contacts)"), linked_value("Shown", "Buyer", "Name"), column("Display", "text"),
    ]).await;
    f.formula("orders", "Display", r#"(steel_get_column "Shown")"#).await;
    f.define("notes", vec![
        column("Order", "link(orders)"), linked_value("Customer", "Order", "Display"), column("Review", "text"),
    ]).await;
    review(&f, "notes", r#"(if (has-var? "Customer") "ok" "bad")"#, "Doplňte meno").await;
    sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE table_definition_id = $1 AND display_name = 'Review'")
        .bind(f.ids("notes").await.1).execute(f.pool.pool()).await.unwrap();
    let contact = f.insert("contacts", vec![("Label", text("A"))]).await;
    let order = f.insert("orders", vec![("Buyer", link(contact))]).await;
    let rows = || vec![("notes", vec![import_row([("Order", link(order))])])];
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')")
        .bind(rbac::table_object(PROFILE, "orders")).execute(f.pool.pool()).await.unwrap();
    reader(&f, rbac::table_object(PROFILE, "notes")).await;
    let error = f.import(rows()).await.unwrap_err();
    assert_eq!(error.message(), "A calculated value in notes is not one of the allowed options.\nThis column is not on the form. Contact an administrator.");

    reader(&f, rbac::table_object(PROFILE, "contacts")).await;
    let error = f.import(rows()).await.unwrap_err();
    assert_eq!(error.message(), "Doplňte meno.\nNot filled in on Order → orders → Buyer → contacts: Name.");
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn connected_and_restored_inserts_name_the_new_record(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("Dodavky", vec![column("Number", "text"), column("Termin", "text"), column("Review", "text")]).await;
    review(&f, "Dodavky", r#"(if (has-var? "Termin") "ok" "bad")"#, "Doplňte termín").await;
    sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE table_definition_id = $1 AND display_name = 'Review'")
        .bind(f.ids("Dodavky").await.1).execute(f.pool.pool()).await.unwrap();
    reader(&f, rbac::profile_object(PROFILE)).await;
    let number = f.physical("Dodavky", "Number").await;
    let date = f.physical("Dodavky", "Termin").await;
    let terms = crate::tables_data::operations::copied_fields::Plan::default();
    let mut batch = f.batch().await;
    let insert = |row| TransactionalInsert {
        profile_name: PROFILE.into(), table_name: "Dodavky".into(), actor: Uuid::nil(),
        row, user_timezone: "UTC".into(), phone_country: None,
    };
    for id in 1..=3 {
        let data = PhysicalRow::from_storage([
            (number.clone(), Cell::Text(id.to_string())), (date.clone(), Cell::Text("Friday".into())),
        ].into());
        batch.insert(insert(IncomingRow::Connected(MappedRow { data, sources: &[] }))).await.unwrap();
    }
    let missing = PhysicalRow::from_storage([(number, Cell::Text("4".into()))].into());
    let expected = "The change cannot be saved because of a new record in Dodavky.\nDoplňte termín.\nNot filled in: Termin.";
    let error = batch.insert(insert(IncomingRow::Connected(MappedRow { data: missing.clone(), sources: &[] }))).await.unwrap_err();
    assert_eq!(error.message(), expected);
    drop(batch);
    let restored = IncomingRow::Restore { data: missing, modes: Default::default(), terms: &terms };
    let error = f.batch().await.insert(insert(restored)).await.unwrap_err();
    assert_eq!(error.message(), expected);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn mapped_restore_and_ledger_edits_identify_only_other_records(pool: sqlx::PgPool) {
    use crate::tables_data::operations::put_table_data::{UpdatePurpose, put_table_data_attempt_with_transaction};
    use crate::tables_data::operations::row_batch::MappedLinks;

    let f = Fixture::new(pool).await;
    post_table_definition(&f.pool, PostTableDefinitionRequest {
        profile_name: PROFILE.into(), table_name: "Dodavky".into(),
        columns: vec![column("Number", "text"), column("Termin", "text"), column("Review", "text")],
        row_display_columns: vec!["Number".into()],
        ..Default::default()
    }).await.unwrap();
    review(&f, "Dodavky", r#"(if (has-var? "Termin") "ok" "bad")"#, "Doplňte termín").await;
    let table = f.ids("Dodavky").await.1;
    sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE table_definition_id = $1 AND display_name = 'Review'")
        .bind(table).execute(f.pool.pool()).await.unwrap();
    reader(&f, rbac::profile_object(PROFILE)).await;
    let open = f.insert("Dodavky", vec![("Number", text("A")), ("Termin", text("Friday"))]).await;
    let id = f.insert("Dodavky", vec![("Number", text("D4")), ("Termin", text("Friday"))]).await;
    let request = PutTableDataRequest {
        profile_name: PROFILE.into(), table_name: "Dodavky".into(), id,
        expected_revision: f.revision("Dodavky", id).await,
        data: [("Termin".to_owned(), cell(Kind::Empty(Default::default())))].into(),
    };
    let mapped = MappedRow {
        data: PhysicalRow::from_storage([(f.physical("Dodavky", "Termin").await, Cell::Empty)].into()),
        sources: &[],
    };
    let copies = crate::tables_data::operations::copied_fields::Plan::default();
    let restore = |root| UpdatePurpose::Restore {
        open: (table, root), version: 1, already_preserved: false, copies: &copies, owner_review: None,
    };
    let reason = "Doplňte termín.\nNot filled in: Termin.";
    let other = format!("The change cannot be saved because of record “D4” (no. {id}) in Dodavky.\n{reason}");
    for (purpose, expected) in [
        (UpdatePurpose::Mapped(&mapped, MappedLinks::RequireReview), other.as_str()),
        (restore(open), other.as_str()),
        (UpdatePurpose::CorrectLedgers([(table, open), (table, id)]), other.as_str()),
        (restore(id), reason),
        (UpdatePurpose::Edit, reason),
    ] {
        let error = put_table_data_attempt_with_transaction(
            f.pool.pool(), request.clone(), &f.indexer, "UTC", None, false, &[], None,
            Some(Uuid::nil()), None, purpose, None, None,
        ).await.unwrap_err();
        assert_eq!(error.message(), expected);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn ordinary_and_unique_rules_identify_other_records(pool: sqlx::PgPool) {
    use crate::tables_data::operations::put_table_data::{UpdatePurpose, put_table_data_attempt_with_transaction};
    use crate::tables_data::operations::row_batch::MappedLinks;

    let f = Fixture::new(pool).await;
    post_table_definition(&f.pool, PostTableDefinitionRequest {
        profile_name: PROFILE.into(), table_name: "Karty".into(),
        columns: vec![ColumnDefinition { unique: true, ..column("Number", "text") }, column("State", "text")],
        row_display_columns: vec!["Number".into()],
        ..Default::default()
    }).await.unwrap();
    allow_only(&f, "Karty", "State", "ok").await;
    reader(&f, rbac::profile_object(PROFILE)).await;
    let table = f.ids("Karty").await.1;
    let open = f.insert("Karty", vec![("Number", text("K1")), ("State", text("ok"))]).await;
    let id = f.insert("Karty", vec![("Number", text("K2")), ("State", text("ok"))]).await;
    let (number, state) = (f.physical("Karty", "Number").await, f.physical("Karty", "State").await);
    let copies = crate::tables_data::operations::copied_fields::Plan::default();
    let new = "The change cannot be saved because of a new record in Karty.";
    let other = format!("The change cannot be saved because of record “K2” (no. {id}) in Karty.");
    let option = "Validation failed for column 'State': value is not one of the allowed options";
    let unique = "Column 'Number' must be unique, and another row already has this value.";
    let revision = f.revision("Karty", id).await;

    let insert = async |restored: bool, data: PhysicalRow<Cell>| {
        let row = if restored {
            IncomingRow::Restore { data, modes: Default::default(), terms: &copies }
        } else {
            IncomingRow::Connected(MappedRow { data, sources: &[] })
        };
        f.batch().await.insert(TransactionalInsert {
            profile_name: PROFILE.into(), table_name: "Karty".into(), actor: Uuid::nil(),
            row, user_timezone: "UTC".into(), phone_country: None,
        }).await.unwrap_err()
    };
    let update = async |purpose: UpdatePurpose<'_>, name: &str, value: &str| {
        put_table_data_attempt_with_transaction(
            f.pool.pool(), PutTableDataRequest {
                profile_name: PROFILE.into(), table_name: "Karty".into(), id, expected_revision: revision,
                data: [(name.to_owned(), text(value))].into(),
            }, &f.indexer, "UTC", None, false, &[], None, Some(Uuid::nil()), None, purpose, None, None,
        ).await.unwrap_err()
    };
    let row = |number_value: &str, state_value: &str| PhysicalRow::from_storage([
        (number.clone(), Cell::Text(number_value.into())), (state.clone(), Cell::Text(state_value.into())),
    ].into());
    for restored in [false, true] {
        assert_eq!(insert(restored, row("K3", "bad")).await.message(), format!("{new}\n{option}"));
        let error = insert(restored, row("K1", "ok")).await;
        assert_eq!(error.code(), Code::AlreadyExists);
        assert_eq!(error.message(), format!("{new}\n{unique}"));
    }
    for (name, value, reason) in [("State", "bad", option), ("Number", "K1", unique)] {
        let physical = f.physical("Karty", name).await;
        let mapped = MappedRow {
            data: PhysicalRow::from_storage([(physical, Cell::Text(value.into()))].into()), sources: &[],
        };
        let error = update(UpdatePurpose::Mapped(&mapped, MappedLinks::RequireReview), name, value).await;
        assert_eq!(error.message(), format!("{other}\n{reason}"));
        let error = update(UpdatePurpose::CorrectLedgers([(table, open), (table, id)]), name, value).await;
        assert_eq!(error.message(), format!("{other}\n{reason}"));
        assert_eq!(update(UpdatePurpose::Edit, name, value).await.message(), reason);
    }
    let restore = |root| UpdatePurpose::Restore {
        open: (table, root), version: 1, already_preserved: false, copies: &copies, owner_review: None,
    };
    assert_eq!(update(restore(open), "State", "bad").await.message(), format!("{other}\n{option}"));
    assert_eq!(update(restore(id), "State", "bad").await.message(), option);

    sqlx::query("UPDATE role_permissions SET object = $1 WHERE role = 'accountant' AND object = $2")
        .bind(rbac::table_object(PROFILE, "other")).bind(rbac::profile_object(PROFILE))
        .execute(f.pool.pool()).await.unwrap();
    rbac::reload(&f.pool).await.unwrap();
    for data in [row("K3", "bad"), row("K1", "ok")] {
        let error = insert(false, data).await;
        assert_eq!(error.message(), "The change would violate a rule in a table you cannot access. Contact an administrator.");
        assert!(error.metadata().get_bin("kompress-message-args-bin").is_none());
        assert!(import_row_problem(&error).unwrap().column.is_empty());
    }
}
