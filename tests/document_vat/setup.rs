//! Switching VAT on and off, and moving its settings between profiles.
use super::*;
use super::settlement::{column, key, quotes};
use common::proto::kompress::table_definition::{
    CopyProfileRequest, DeleteProfileRequest, DeleteTableRequest, ExportProfileBlueprintRequest,
    GetTableDeletionPlanRequest, ImportProfileBlueprintRequest, PlanProfileBlueprintImportRequest,
    PlanProfileBlueprintImportResponse, SetColumnRequiredRequest,
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use server::table_definition::{
    copy_profile, delete_profile, delete_table, export_profile_blueprint, get_table_deletion_plan,
    import_profile_blueprint, plan_profile_blueprint_import, set_column_required,
};

const LINES: [(&str, &str); 4] =
    [("Owner", "link(quotes)"), ("Net", "numeric"), ("Rate", "numeric"), ("Category", "text")];

fn text(value: &str) -> Kind {
    Text(value.into())
}
fn decimal(value: &str) -> Kind {
    Decimal(value.into())
}

impl Fixture {
    async fn setup(&self) -> vat::Setup {
        let input = vat::Profile { profile_name: self.profile.clone() };
        self.service.get_vat_setup(superadmin_request(input)).await.unwrap().into_inner()
    }
    async fn disable(&self) {
        let input = vat::DisableRequest { profile_name: self.profile.clone(), header: "quotes".into() };
        self.service.disable_vat(superadmin_request(input)).await.unwrap();
    }
    async fn delete_table(&self, table: &str) -> Result<(), Status> {
        let plan = GetTableDeletionPlanRequest { profile_name: self.profile.clone(), table_name: table.into() };
        let input = DeleteTableRequest {
            expected_table_revision: get_table_deletion_plan(&self.db, plan).await?.table_revision,
            profile_name: self.profile.clone(),
            table_name: table.into(),
        };
        delete_table(&self.db, input, false).await.map(|_| ())
    }
    async fn require_total(&self, required: bool) -> Result<(), Status> {
        let (column_id, expected_row_version) = sqlx::query_as(
            "SELECT c.id, t.row_revision FROM table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id
             WHERE t.id = $1 AND c.display_name = 'Total'",
        )
        .bind(self.table_info("quotes").await.0)
        .fetch_one(&self.db)
        .await
        .unwrap();
        let input = SetColumnRequiredRequest {
            profile_name: self.profile.clone(),
            table_name: "quotes".into(),
            column_id,
            required,
            expected_row_version,
        };
        set_column_required(&self.db, input).await.map(|_| ())
    }
    /// The whole profile as a blueprint, with these VAT settings instead of its own.
    async fn blueprint(&self, documents: &Value) -> Value {
        let input = ExportProfileBlueprintRequest { profile_name: self.profile.clone(), table_names: vec![] };
        let exported = export_profile_blueprint(&self.db, input).await.unwrap().blueprint_json;
        let mut blueprint: Value = serde_json::from_str(&exported).unwrap();
        blueprint["profile"]["vat_documents"] = documents.clone();
        blueprint
    }
    async fn plan(&self, profile: &str, blueprint: &Value) -> PlanProfileBlueprintImportResponse {
        let input = PlanProfileBlueprintImportRequest {
            target_profile_name: profile.into(),
            keep_existing_tables: vec![],
            blueprint_json: blueprint.to_string(),
        };
        plan_profile_blueprint_import(&self.db, input).await.unwrap()
    }
    async fn import_blueprint(&self, profile: &str, blueprint: &Value) {
        let plan = self.plan(profile, blueprint).await;
        assert!(plan.can_import, "{:?}", plan.actions);
        let admin = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'").fetch_one(&self.db).await.unwrap();
        let input = ImportProfileBlueprintRequest {
            target_profile_name: profile.into(),
            keep_existing_tables: vec![],
            blueprint_json: blueprint.to_string(),
            expected_plan_sha256: plan.plan_sha256,
        };
        import_profile_blueprint(&self.db, input, admin).await.unwrap();
    }
    fn other(&self, profile: &str) -> Self {
        Self { service: VatService { db_pool: self.db.clone() }, db: self.db.clone(), profile: profile.into() }
    }
}
/// What the plan says about the VAT of the quotes, with its detail.
fn planned(plan: &PlanProfileBlueprintImportResponse) -> (&str, &str) {
    let action = plan.actions.iter().find(|action| action.resource == "vat/quotes").unwrap();
    (&action.action, &action.detail)
}

#[tokio::test]
#[serial_test::serial]
async fn existing_totals_are_replaced_only_after_a_confirmation() {
    let f = Fixture::new().await;
    let header = PostTableDefinitionRequest {
        profile_name: f.profile.clone(),
        table_name: "quotes".into(),
        columns: vec![column("Name", "text"), column("Date", "date"), column("Total", "numeric")],
        row_display_columns: vec!["Name".into()],
        ..Default::default()
    };
    post_table_definition(&f.db, header).await.unwrap();
    f.table("quotes_lines", &LINES).await;
    let mut ids = Vec::new();
    for (name, total, rate) in [
        ("Manual", "500", "23"),
        ("Wrong rate", "7", "99"),
        ("Empty", "", "23"),
        ("Locked", "55", "23"),
        ("Equal", "123", "23"),
    ] {
        let mut row = vec![("Name", text(name)), ("Date", Temporal("2025-01-01".into()))];
        if !total.is_empty() {
            row.push(("Total", decimal(total)));
        }
        let id = f.post("quotes", row).await.unwrap();
        ids.push((id, f.line(id, "100", rate).await.unwrap()));
    }
    let actor = support::data_writer(&f.db, &f.profile).await;
    let locked = ids[3].0;
    let revision = f.get("quotes", locked).await.data["row_revision"].parse().unwrap();
    server::tables_data::freeze_row(&f.db, &f.profile, "quotes", locked, revision, Some(actor), "review").await.unwrap();
    let total = async |id: i64| f.get("quotes", id).await.data.get("Total").cloned().unwrap_or_default();

    let document = quotes(&[(Gross, "Total")]);
    let asked = f.try_enable(document.clone(), false).await.unwrap();
    assert!(!asked.applied);
    let replaced = asked.replaced.unwrap();
    assert_eq!(replaced.count, 2);
    assert_eq!(replaced.documents.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(), ["Manual", "Wrong rate"]);
    let uncalculable = asked.uncalculable.unwrap();
    assert_eq!(uncalculable.count, 1);
    assert_eq!(uncalculable.documents[0].message_key, "server-vat-invalid-rate");
    assert_eq!(uncalculable.documents[0].message_args["document"], "Wrong rate");
    assert_eq!(asked.locked, 1);
    assert_eq!(total(ids[0].0).await, "500");
    assert!(f.setup().await.documents.is_empty());

    assert!(f.try_enable(document, true).await.unwrap().applied);
    for (index, expected) in [(0, "123"), (1, ""), (2, "123"), (3, "55"), (4, "123")] {
        let stored = total(ids[index].0).await;
        assert_eq!(stored.trim_end_matches('0').trim_end_matches('.'), expected, "document {index}");
    }
    // What could not be calculated can be corrected one value at a time.
    f.edit("quotes_lines", ids[1].1, "Net", decimal("10")).await.unwrap();
    f.edit("quotes_lines", ids[1].1, "Rate", decimal("5")).await.unwrap();
    assert_eq!(total(ids[1].0).await.parse::<rust_decimal::Decimal>().unwrap(), dec!(10.5));
}

#[tokio::test]
async fn existing_summary_rows_are_not_removed_silently() {
    let f = Fixture::new().await;
    f.table("quotes", &[("Date", "date")]).await;
    f.table("quotes_lines", &LINES).await;
    let summary = [("Quote", "link(quotes)"), ("Kind", "text"), ("Percent", "numeric"), ("Base", "numeric"), ("Tax", "numeric")];
    f.table("taxes", &summary).await;
    let quote = f.quote("2025-01-01").await;
    f.line(quote, "100", "23").await.unwrap();
    let manual = f.post("taxes", vec![("Quote", link(quote)), ("Kind", text("S")), ("Base", decimal("1"))]).await.unwrap();
    let document = vat::Document {
        summary: "taxes".into(),
        ..quotes(&[
            (SummaryOwner, "Quote"),
            (SummaryCategory, "Kind"),
            (SummaryRate, "Percent"),
            (Base, "Base"),
            (vat::Role::Vat, "Tax"),
        ])
    };
    let asked = f.try_enable(document.clone(), false).await.unwrap();
    assert!(!asked.applied);
    assert_eq!(asked.replaced.unwrap().count, 1);
    assert_eq!(f.get("taxes", manual).await.data["Base"], "1");
    assert!(f.try_enable(document, true).await.unwrap().applied);
    let rows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(r#"SELECT id FROM "{}".taxes WHERE NOT deleted"#, f.profile)))
        .fetch_all(&f.db)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_ne!(rows[0], manual);
    assert_eq!(f.gross(quote).await, Some(dec!(123)));
}

#[tokio::test]
async fn a_total_cannot_be_required() {
    let f = Fixture::new().await;
    f.define("quotes", vec![column("Date", "date"), ColumnDefinition { required: true, ..column("Total", "numeric") }]).await;
    f.table("quotes_lines", &LINES).await;
    let error = f.try_enable(quotes(&[(Gross, "Total")]), false).await.unwrap_err();
    assert_eq!(key(&error), "server-vat-required-column");
    f.require_total(false).await.unwrap();
    f.enable(quotes(&[(Gross, "Total")])).await;
    assert_eq!(key(&f.require_total(true).await.unwrap_err()), "server-vat-required-column");
    f.quote("2025-01-01").await;
}

#[tokio::test]
async fn untouched_prefilled_rates_do_not_keep_a_table_or_a_profile() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    assert!(f.delete_table("sadzby_dph").await.is_err());
    f.disable().await;
    let input = || DeleteProfileRequest { profile_name: f.profile.clone() };
    f.edit("sadzby_dph", 1, "Name", text("Basic rate")).await.unwrap();
    assert!(f.delete_table("sadzby_dph").await.is_err());
    assert!(delete_profile(&f.db, input()).await.unwrap_err().message().contains("sadzby_dph"));

    let other = f.other(&support::unique_profile_name());
    enable_profile_modules(&other.db, &other.profile, &["vat"]).await;
    other.enable(other.family("quotes").await).await;
    other.disable().await;
    other.delete_table("sadzby_dph").await.unwrap();

    let third = f.other(&support::unique_profile_name());
    enable_profile_modules(&third.db, &third.profile, &["vat"]).await;
    third.enable(third.family("quotes").await).await;
    third.disable().await;
    delete_profile(&f.db, DeleteProfileRequest { profile_name: third.profile.clone() }).await.unwrap();
}

#[tokio::test]
async fn the_second_date_counts_only_while_the_first_is_empty() {
    let f = Fixture::new().await;
    f.table("quotes", &[("Delivery date", "date"), ("Issue date", "date"), ("Note", "text")]).await;
    f.table("quotes_lines", &LINES).await;
    f.enable(quotes(&[(Date, "Delivery date"), (DateFallback, "Issue date")])).await;
    let quote = f.post("quotes", vec![("Issue date", Temporal("2025-01-02".into()))]).await.unwrap();
    let line = f.line(quote, "100", "23").await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(123)));
    f.edit("quotes", quote, "Delivery date", Temporal("2024-12-31".into())).await.unwrap();
    assert_eq!(f.gross(quote).await, None);
    assert_eq!(f.breakdown(quote).await.problem.unwrap().message_key, "server-vat-invalid-rate");
    f.edit("quotes_lines", line, "Rate", decimal("5")).await.unwrap();
    f.edit("quotes", quote, "Delivery date", Temporal("2024-12-31".into())).await.unwrap();
    assert_eq!(f.gross(quote).await, Some(dec!(105)));
    let undated = f.post("quotes", vec![("Note", text("Draft"))]).await.unwrap();
    f.line(undated, "100", "23").await.unwrap();
    assert_eq!(f.gross(undated).await, None);
}

#[tokio::test]
async fn created_columns_get_free_names_and_offer_the_known_categories() {
    let f = Fixture::new().await;
    f.table("quotes", &[("Date", "date"), ("Net", "numeric"), ("Gross", "text")]).await;
    f.table("quotes_lines", &[("Owner", "link(quotes)"), ("Net", "numeric")]).await;
    let mut document = quotes(&[]);
    document.columns.retain(|binding| ![Rate as i32, Category as i32].contains(&binding.role));
    f.enable(document).await;
    let setup = f.setup().await;
    let name = |role: vat::Role| {
        setup.documents[0].columns.iter().find(|binding| binding.role == role as i32).unwrap().name.clone()
    };
    assert_eq!((name(Net), name(Tax), name(Gross)), ("Net 2".into(), "VAT".into(), "Gross 2".into()));
    let (rate, category) = (name(Rate), name(Category));
    let quote = f.quote("2025-01-01").await;
    let line = |code: &str| {
        vec![("Owner", link(quote)), ("Net", decimal("10")), (rate.as_str(), decimal("23")), (category.as_str(), text(code))]
    };
    assert!(f.post("quotes_lines", line("X")).await.is_err());
    f.post("quotes_lines", line("S")).await.unwrap();
    let total = &f.get("quotes", quote).await.data["Gross 2"];
    assert_eq!(total.parse::<rust_decimal::Decimal>().unwrap(), dec!(12.3));
}

/// The example of the module's README, which people copy. A change of either needs the other.
fn readme_example() -> Value {
    json!([{
        "header": "quotes",
        "lines": "quote_items",
        "fixed_currency": "EUR",
        "columns": {
            "Date": "Delivery date",
            "DateFallback": "Issue date",
            "Net": "Net",
            "Tax": "VAT",
            "Gross": "Total",
            "Amount": "Amount",
            "Rate": "VAT rate",
            "Category": "VAT category"
        }
    }])
}

#[tokio::test]
async fn the_readme_example_can_be_imported_and_repeated() {
    let f = Fixture::new().await;
    let header = [("Delivery date", "date"), ("Issue date", "date"), ("Net", "numeric"), ("VAT", "numeric"), ("Total", "numeric")];
    f.table("quotes", &header).await;
    let lines = [("Quote", "link(quotes)"), ("Amount", "numeric"), ("VAT rate", "numeric"), ("VAT category", "text")];
    f.table("quote_items", &lines).await;
    let blueprint = f.blueprint(&readme_example()).await;
    let target = f.other(&support::unique_profile_name());
    let plan = f.plan(&target.profile, &blueprint).await;
    let (action, detail) = planned(&plan);
    assert_eq!(action, "create");
    assert!(detail.contains("quotes_vat") && detail.contains("sadzby_dph"), "{detail}");
    f.import_blueprint(&target.profile, &blueprint).await;
    assert_eq!(target.setup().await.documents.len(), 1);

    let plan = f.plan(&target.profile, &blueprint).await;
    assert!(plan.can_import, "{:?}", plan.actions);
    assert_eq!(planned(&plan).0, "reuse");
    f.import_blueprint(&target.profile, &blueprint).await;

    let mut changed = blueprint.clone();
    changed["profile"]["vat_documents"][0]["fixed_currency"] = json!("CZK");
    let plan = f.plan(&target.profile, &changed).await;
    assert!(!plan.can_import);
    assert_eq!(planned(&plan).0, "conflict");
}

#[tokio::test]
async fn a_plan_names_what_an_import_would_fail_on() {
    let f = Fixture::new().await;
    f.table("quotes", &[("Date", "date"), ("Net", "numeric"), ("VAT", "numeric"), ("Gross", "numeric")]).await;
    f.table("quotes_lines", &LINES).await;
    let settings = json!([{
        "header": "quotes", "lines": "quotes_lines", "fixed_currency": "EUR",
        "columns": {
            "Date": "Date", "Amount": "Net", "Rate": "Rate", "Category": "Category",
            "Net": "Net", "Tax": "VAT", "Gross": "Gross"
        }
    }]);
    let blueprint = f.blueprint(&settings).await;

    let target = f.other(&support::unique_profile_name());
    enable_profile_modules(&target.db, &target.profile, &["vat"]).await;
    target.table("sadzby_dph", &[("Name", "text"), ("Rate", "text")]).await;
    let plan = f.plan(&target.profile, &blueprint).await;
    assert!(!plan.can_import);
    let (action, detail) = planned(&plan);
    assert_eq!(action, "conflict");
    assert!(detail.contains("sadzby_dph") && detail.contains("Rate"), "{detail}");

    // Documents that exist already keep their totals unless a person confirms it in the settings.
    let quote = f.post("quotes", vec![("Date", Temporal("2025-01-01".into())), ("Gross", decimal("500"))]).await.unwrap();
    f.line(quote, "100", "23").await.unwrap();
    let plan = f.plan(&f.profile, &blueprint).await;
    assert!(!plan.can_import);
    assert_eq!(planned(&plan).0, "conflict");
    assert_eq!(f.get("quotes", quote).await.data["Gross"], "500");

    let mut missing = blueprint.clone();
    missing["profile"]["vat_documents"][0]["columns"]["Gross"] = json!("Sum");
    let input = PlanProfileBlueprintImportRequest {
        target_profile_name: support::unique_profile_name(),
        keep_existing_tables: vec![],
        blueprint_json: missing.to_string(),
    };
    let error = plan_profile_blueprint_import(&f.db, input).await.unwrap_err();
    assert!(error.message().contains("Sum"), "{error}");
}

#[tokio::test]
async fn a_partial_copy_leaves_vat_out_and_says_so() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let target = f.other(&support::unique_profile_name());
    let input = CopyProfileRequest {
        source_profile_name: f.profile.clone(),
        target_profile_name: target.profile.clone(),
        table_names: vec!["quotes".into(), "quotes_lines".into()],
    };
    let copied = copy_profile(&f.db, input).await.unwrap();
    assert!(copied.success);
    assert!(copied.message.contains("quotes") && copied.message.contains("VAT"), "{}", copied.message);
    assert!(target.setup().await.documents.is_empty());
    let quote = target.quote("2025-01-01").await;
    target.line(quote, "100", "99").await.unwrap();
}

#[tokio::test]
async fn bundled_slovak_setup_can_be_planned_again() {
    let f = Fixture::new().await;
    let profile = support::unique_profile_name();
    server::db::migrate(f.db.pool()).await.unwrap();
    let setup = serde_json::from_str(include_str!("../../src/modules/einvoicing/presets/sk_efaktura_peppol_bis3.json")).unwrap();
    f.import_blueprint(&profile, &setup).await;
    let plan = f.plan(&profile, &setup).await;
    assert!(plan.can_import, "{:?}", plan.actions);
    assert!(plan.actions.iter().any(|action| action.resource == "vat/einvoices" && action.action == "reuse"));

    // Trying a new binding on the existing tables must also leave the profile alone.
    f.service.disable_vat(superadmin_request(vat::DisableRequest {
        profile_name: profile.clone(), header: "einvoices".into(),
    })).await.unwrap();
    let plan = f.plan(&profile, &setup).await;
    assert!(plan.can_import, "{:?}", plan.actions);
    assert!(plan.actions.iter().any(|action| action.resource == "vat/einvoices" && action.action == "create"));
    assert!(f.other(&profile).setup().await.documents.is_empty());
}

#[test]
fn the_collection_route_replaces_the_owner_binding() {
    assert!(vat::Role::try_from(3).is_err());
}
