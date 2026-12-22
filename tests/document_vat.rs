#[path = "common/mod.rs"]
mod support;
#[path = "document_vat/settlement.rs"]
mod settlement;
#[path = "document_vat/setup.rs"]
mod setup;
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::{
    common::{CellValue, LinkValue, cell_value::Kind::*},
    table_definition::{ColumnDefinition, PostTableDefinitionRequest},
    tables_data::*,
    vat::{self, Role::*, vat_server::Vat},
};
use server::{
    db::DatabaseContext,
    modules::vat::grpc::VatService,
    table_definition::post_table_definition,
    tables_data::{get_table_data, post_table_data, put_table_data},
};
use support::{enable_profile_modules, setup_isolated_db, superadmin_request, test_profile_name};
use tonic::Status;

struct Fixture {
    db: DatabaseContext,
    profile: String,
    service: VatService,
}
impl Fixture {
    async fn new() -> Self {
        let db = setup_isolated_db().await;
        let profile = test_profile_name(&db).await;
        enable_profile_modules(&db, &profile, &["vat"]).await;
        Self {
            service: VatService {
                db_pool: db.clone(),
            },
            db,
            profile,
        }
    }
    async fn table(&self, name: &str, fields: &[(&str, &str)]) {
        post_table_definition(
            &self.db,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: name.into(),
                columns: fields
                    .iter()
                    .map(|(n, t)| ColumnDefinition {
                        name: n.to_string(),
                        field_type: t.to_string(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    async fn family(&self, name: &str) -> vat::Document {
        self.table(name, &[("Date", "date"), ("Note", "text")])
            .await;
        let lines = format!("{name}_lines");
        self.table(
            &lines,
            &[
                ("Owner", &format!("link({name})")),
                ("Net", "numeric"),
                ("Rate", "numeric"),
                ("Category", "text"),
            ],
        )
        .await;
        vat::Document {
            header: name.into(),
            lines,
            fixed_currency: "EUR".into(),
            columns: [
                (Date, "Date"),
                (Owner, "Owner"),
                (Amount, "Net"),
                (Rate, "Rate"),
                (Category, "Category"),
            ]
            .into_iter()
            .map(|(role, name)| vat::Binding {
                role: role as i32,
                name: name.into(),
            })
            .collect(),
            ..Default::default()
        }
    }
    async fn enable(&self, document: vat::Document) {
        assert!(self.try_enable(document, false).await.unwrap().applied);
    }
    async fn try_enable(&self, document: vat::Document, overwrite: bool) -> Result<vat::Result, Status> {
        self.service
            .enable_vat(superadmin_request(vat::EnableRequest {
                profile_name: self.profile.clone(),
                document: Some(document),
                overwrite,
            }))
            .await
            .map(tonic::Response::into_inner)
    }
    async fn post(&self, name: &str, data: Vec<(&str, Kind)>) -> Result<i64, Status> {
        let (sender, _) = tokio::sync::mpsc::channel(10);
        Ok(post_table_data(
            &self.db,
            PostTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: name.into(),
                data: common::cell_input::value_writes(
                    data.into_iter()
                        .map(|(k, v)| (k.to_owned(), CellValue { kind: Some(v) })),
                ),
                ..Default::default()
            },
            &sender,
        )
        .await?
        .inserted_id)
    }
    async fn get(&self, table: &str, id: i64) -> GetTableDataResponse {
        get_table_data(
            &self.db,
            GetTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.into(),
                id,
            },
        )
        .await
        .unwrap()
    }
    async fn edit(&self, table: &str, id: i64, column: &str, value: Kind) -> Result<(), Status> {
        self.change(table, id, vec![(column, value)]).await
    }
    async fn change(&self, table: &str, id: i64, data: Vec<(&str, Kind)>) -> Result<(), Status> {
        let (sender, _) = tokio::sync::mpsc::channel(10);
        let revision = self.get(table, id).await.data["row_revision"]
            .parse()
            .unwrap();
        put_table_data(
            &self.db,
            PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.into(),
                id,
                expected_revision: revision,
                data: common::cell_input::value_writes(
                    data.into_iter()
                        .map(|(k, v)| (k.to_owned(), CellValue { kind: Some(v) })),
                ),
            },
            &sender,
        )
        .await?;
        Ok(())
    }
    async fn line(&self, owner: i64, amount: &str, rate: &str) -> Result<i64, Status> {
        self.post(
            "quotes_lines",
            vec![
                ("Owner", link(owner)),
                ("Net", Decimal(amount.into())),
                ("Rate", Decimal(rate.into())),
                ("Category", Text("S".into())),
            ],
        )
        .await
    }
}
fn link(id: i64) -> Kind {
    Link(LinkValue { id, version: None })
}

#[tokio::test]
async fn vat_writes_are_atomic_and_serialize_per_header() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let id = f
        .post("quotes", vec![("Date", Temporal("2025-01-01".into()))])
        .await
        .unwrap();
    let (a, b) = tokio::join!(f.line(id, "0.02", "23"), f.line(id, "0.02", "23.00"));
    let first = a.unwrap();
    b.unwrap();
    let header = f.get("quotes", id).await;
    assert_eq!(header.data["Gross"], "0.05");
    assert_eq!(header.data["VAT"], "0.01");
    assert_eq!(f.get("quotes_vat", 1).await.data["Base"], "0.04");
    f.edit("quotes_lines", first, "Rate", Decimal("23.0".into()))
        .await
        .unwrap();
    assert_eq!(
        f.get("quotes", id).await.data["row_revision"],
        header.data["row_revision"]
    );
    assert!(
        f.line(id, "1", "20")
            .await
            .unwrap_err()
            .message()
            .contains("2025-01-01")
    );
    assert!(
        f.edit("quotes", id, "Date", Temporal("2024-12-31".into()))
            .await
            .is_err()
    );
    assert!(
        f.edit("quotes_vat", 1, "Category", Text("E".into()))
            .await
            .is_err()
    );
    assert!(
        f.edit(
            "quotes",
            id,
            "Gross",
            Money(common::iso_money::money_to_proto(
                &common::iso_money::money_from_strings("EUR", "1").unwrap()
            ))
        )
        .await
        .is_err()
    );
    assert!(
        f.post("quotes_vat", vec![("Document", link(id))])
            .await
            .is_err()
    );
    let other = f
        .post("quotes", vec![("Date", Temporal("2025-01-02".into()))])
        .await
        .unwrap();
    f.edit("quotes_lines", first, "Owner", link(other))
        .await
        .unwrap();
    for doc in [id, other] {
        assert_eq!(f.get("quotes", doc).await.data["Gross"], "0.02");
    }
    let incomplete = f
        .post("quotes_lines", vec![("Owner", link(other))])
        .await
        .unwrap();
    assert!(
        f.get("quotes", other)
            .await
            .data
            .get("Gross")
            .is_none_or(String::is_empty)
    );
    f.edit("quotes_lines", incomplete, "Category", Text("E".into()))
        .await
        .unwrap();
    f.edit("quotes_lines", incomplete, "Rate", Decimal("0".into()))
        .await
        .unwrap();
    f.edit("quotes_lines", incomplete, "Net", Decimal("-1".into()))
        .await
        .unwrap();
    assert_eq!(f.get("quotes", other).await.data["Gross"], "-0.98");
    f.enable(f.family("invoices").await).await;
    let invoice = f
        .post("invoices", vec![("Date", Temporal("2024-12-31".into()))])
        .await
        .unwrap();
    f.post(
        "invoices_lines",
        vec![
            ("Owner", link(invoice)),
            ("Net", Decimal("100".into())),
            ("Rate", Decimal("20".into())),
            ("Category", Text("S".into())),
        ],
    )
    .await
    .unwrap();
    assert_eq!(f.get("invoices", invoice).await.data["Gross"], "120.00");
    assert_eq!(f.get("quotes", other).await.data["Gross"], "-0.98");
    let setup = f
        .service
        .get_vat_setup(superadmin_request(vat::Profile {
            profile_name: f.profile.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(setup.documents.len(), 2);
    assert_eq!(setup.rates, "sadzby_dph");
    f.service
        .disable_vat(superadmin_request(vat::DisableRequest {
            profile_name: f.profile.clone(),
            header: "quotes".into(),
        }))
        .await
        .unwrap();
    f.edit(
        "quotes",
        id,
        "Gross",
        Money(common::iso_money::money_to_proto(
            &common::iso_money::money_from_strings("EUR", "1").unwrap(),
        )),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn vat_preserves_ordinary_profiles_and_existing_rates() {
    let db = setup_isolated_db().await;
    let profile = test_profile_name(&db).await;
    let f = Fixture {
        service: VatService {
            db_pool: db.clone(),
        },
        db,
        profile,
    };
    let spec = f.family("quotes").await;
    let owner = f
        .post("quotes", vec![("Date", Temporal("2024-12-31".into()))])
        .await
        .unwrap();
    let line = f.line(owner, "100", "20").await.unwrap();
    assert!(!f.get("quotes", owner).await.data.contains_key("Gross"));
    enable_profile_modules(&f.db, &f.profile, &["vat"]).await;
    f.table(
        "sadzby_dph",
        &[
            ("Name", "text"),
            ("Category", "text"),
            ("Rate", "numeric"),
            ("Valid from", "date"),
            ("Valid to", "date"),
            ("Exemption reason", "text"),
        ],
    )
    .await;
    let custom = f
        .post(
            "sadzby_dph",
            vec![
                ("Name", Text("Local".into())),
                ("Category", Text("S".into())),
                ("Rate", Decimal("20".into())),
                ("Valid from", Temporal("2024-12-31".into())),
                ("Valid to", Temporal("2024-12-31".into())),
            ],
        )
        .await
        .unwrap();
    f.enable(spec).await;
    assert_eq!(f.get("quotes", owner).await.data["Gross"], "120.00");
    assert_eq!(f.get("sadzby_dph", custom).await.data["Name"], "Local");
    assert!(f.line(owner, "100", "10").await.is_err());
    f.edit("sadzby_dph", custom, "Rate", Decimal("15".into()))
        .await
        .unwrap();
    f.edit("quotes", owner, "Note", Text("Changed".into()))
        .await
        .unwrap();
    assert_eq!(f.get("quotes_lines", line).await.data["Rate"], "20");
    assert_eq!(f.get("quotes", owner).await.data["Gross"], "120.00");
    assert!(
        f.edit("quotes", owner, "Date", Temporal("2025-01-01".into()))
            .await
            .is_err()
    );
    let (sender, _) = tokio::sync::mpsc::channel(10);
    server::tables_data::delete_table_data(
        &f.db,
        DeleteTableDataRequest {
            profile_name: f.profile.clone(),
            table_name: "quotes_lines".into(),
            record_id: line,
            expected_revision: f.get("quotes_lines", line).await.data["row_revision"]
                .parse()
                .unwrap(),
        },
        &sender,
        None,
    )
    .await
    .unwrap();
    assert_eq!(f.get("quotes", owner).await.data["Gross"], "0.00");
}

fn preset_binding(header: &str, lines: &str, summary: &str) -> vat::Document {
    vat::Document {
        header: header.into(),
        lines: lines.into(),
        summary: summary.into(),
        columns: [
            (Date, "Issue date"),
            (Currency, "Currency code"),
            (LineTotal, "Line total"),
            (Net, "Tax exclusive total"),
            (Tax, "Tax total"),
            (Gross, "Tax inclusive total"),
            (Payable, "Payable amount"),
            (Owner, "Invoice"),
            (Amount, "Line amount"),
            (Rate, "VAT rate"),
            (Category, "VAT category"),
            (SummaryOwner, "Invoice"),
            (SummaryCategory, "VAT category"),
            (SummaryRate, "VAT rate"),
            (Base, "Taxable amount"),
            (vat::Role::Vat, "Tax amount"),
        ]
        .into_iter()
        .map(|(role, name)| vat::Binding {
            role: role as i32,
            name: name.into(),
        })
        .collect(),
        ..Default::default()
    }
}

#[tokio::test]
async fn vat_adopts_preset_fields_and_uses_the_header_currency() {
    let f = Fixture::new().await;
    f.table(
        "einvoices",
        &[
            ("Issue date", "date"),
            ("Currency code", "text"),
            ("Line total", "numeric"),
            ("Tax exclusive total", "numeric"),
            ("Tax total", "numeric"),
            ("Tax inclusive total", "numeric"),
            ("Payable amount", "numeric"),
        ],
    )
    .await;
    f.table(
        "einvoice_lines",
        &[
            ("Invoice", "link(einvoices)"),
            ("Line amount", "numeric"),
            ("VAT category", "text"),
            ("VAT rate", "numeric"),
        ],
    )
    .await;
    f.table(
        "einvoice_vat",
        &[
            ("Invoice", "link(einvoices)"),
            ("Taxable amount", "numeric"),
            ("Tax amount", "numeric"),
            ("VAT category", "text"),
            ("VAT rate", "numeric"),
        ],
    )
    .await;
    let doc = preset_binding("einvoices", "einvoice_lines", "einvoice_vat");
    let mut bad = doc.clone();
    bad.columns[0].name = "Line total".into();
    let error = f.try_enable(bad, false).await.unwrap_err();
    assert!(error.message().contains("Line total"));
    f.enable(doc).await;
    let id = f
        .post(
            "einvoices",
            vec![
                ("Issue date", Temporal("2025-01-01".into())),
                ("Currency code", Text("EUR".into())),
            ],
        )
        .await
        .unwrap();
    f.post(
        "einvoice_lines",
        vec![
            ("Invoice", link(id)),
            ("Line amount", Decimal("10".into())),
            ("VAT rate", Decimal("23".into())),
            ("VAT category", Text("S".into())),
        ],
    )
    .await
    .unwrap();
    let header = f.get("einvoices", id).await;
    assert_eq!(
        header.data["Line total"],
        header.data["Tax exclusive total"]
    );
    assert_eq!(
        header.data["Tax inclusive total"],
        header.data["Payable amount"]
    );
    assert_eq!(
        header.data["Tax total"]
            .parse::<rust_decimal::Decimal>()
            .unwrap(),
        rust_decimal_macros::dec!(2.3)
    );
    f.edit("einvoices", id, "Currency code", Text("JPY".into()))
        .await
        .unwrap();
    assert_eq!(f.get("einvoices", id).await.data["Payable amount"], "12");
    assert_eq!(f.get("einvoice_vat", 1).await.data["Tax amount"], "2");
}

#[tokio::test]
async fn vat_blueprint_and_copy_rebind_to_destination_columns() {
    use common::proto::kompress::table_definition::{
        CopyProfileRequest, ExportProfileBlueprintRequest, ImportProfileBlueprintRequest,
        PlanProfileBlueprintImportRequest,
    };
    use server::table_definition::{
        copy_profile, export_profile_blueprint, import_profile_blueprint,
        plan_profile_blueprint_import,
    };
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let copied = support::unique_profile_name();
    copy_profile(
        &f.db,
        CopyProfileRequest {
            source_profile_name: f.profile.clone(),
            target_profile_name: copied.clone(),
            table_names: vec![],
        },
    )
    .await
    .unwrap();
    let export = async |profile: &str| {
        export_profile_blueprint(
            &f.db,
            ExportProfileBlueprintRequest {
                profile_name: profile.into(),
                table_names: vec![],
            },
        )
        .await
        .unwrap()
        .blueprint_json
    };
    let blueprint = export(&f.profile).await;
    let imported = support::unique_profile_name();
    let plan = plan_profile_blueprint_import(
        &f.db,
        PlanProfileBlueprintImportRequest {
            target_profile_name: imported.clone(),
            keep_existing_tables: vec![],
            blueprint_json: blueprint.clone(),
        },
    )
    .await
    .unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    let admin = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&f.db)
        .await
        .unwrap();
    import_profile_blueprint(
        &f.db,
        ImportProfileBlueprintRequest {
            target_profile_name: imported.clone(),
            keep_existing_tables: vec![],
            blueprint_json: blueprint.clone(),
            expected_plan_sha256: plan.plan_sha256,
        },
        admin,
    )
    .await
    .unwrap();
    let settings = |json: &str| {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["profile"]["vat_documents"].clone()
    };
    assert_eq!(settings(&blueprint)[0]["columns"]["Amount"], "Net");
    for profile in [copied, imported] {
        assert_eq!(settings(&export(&profile).await), settings(&blueprint));
        let target = Fixture {
            service: VatService {
                db_pool: f.db.clone(),
            },
            db: f.db.clone(),
            profile,
        };
        let owner = target
            .post("quotes", vec![("Date", Temporal("2025-01-01".into()))])
            .await
            .unwrap();
        target.line(owner, "100", "19").await.unwrap();
        assert_eq!(target.get("quotes", owner).await.data["Gross"], "119.00");
    }
}

#[tokio::test]
async fn vat_exemptions_keep_absent_rates_distinct_and_refuse_conflicts() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let owner = f
        .post("quotes", vec![("Date", Temporal("2025-01-01".into()))])
        .await
        .unwrap();
    let outside = f
        .post(
            "quotes_lines",
            vec![
                ("Owner", link(owner)),
                ("Net", Decimal("7".into())),
                ("Category", Text("O".into())),
            ],
        )
        .await
        .unwrap();
    assert_eq!(f.get("quotes", owner).await.data["Gross"], "7.00");
    let summary = f.get("quotes_vat", 1).await;
    assert_eq!(summary.data["Exemption reason code"], "VATEX-EU-O");
    assert!(summary.data.get("Rate").is_none_or(String::is_empty));
    assert!(
        f.edit("quotes_lines", outside, "Rate", Decimal("0".into()))
            .await
            .is_err()
    );
    let reverse = f
        .post(
            "quotes_lines",
            vec![
                ("Owner", link(owner)),
                ("Net", Decimal("5".into())),
                ("Category", Text("AE".into())),
                ("Rate", Decimal("0".into())),
            ],
        )
        .await
        .unwrap();
    let summary = f.get("quotes_vat", 2).await;
    assert_eq!(summary.data["Exemption reason code"], "VATEX-EU-AE");
    assert_eq!(
        summary.data["Exemption reason"],
        "prenesenie daňovej povinnosti"
    );
    f.post(
        "sadzby_dph",
        vec![
            ("Name", Text("Alternative".into())),
            ("Rate", Decimal("0".into())),
            ("Category", Text("AE".into())),
            ("Exemption reason", Text("Other".into())),
        ],
    )
    .await
    .unwrap();
    let error = f
        .edit("quotes_lines", reverse, "Net", Decimal("6".into()))
        .await
        .unwrap_err();
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        "server-vat-ambiguous-rate"
    );
    assert_eq!(f.get("quotes", owner).await.data["Gross"], "12.00");
}

/// Creates quotes with items and VAT rows from a template, each with a document draft.
async fn install_template(
    f: &Fixture,
    name: &str,
    format: server::documents::DocumentFormat,
    source: &str,
    renderer: &str,
) -> i64 {
    use common::proto::kompress::table_definition::{
        ApplyInvoiceTemplateTableRequest, InvoiceTemplateFieldBinding, InvoiceTemplateTableDefinition,
    };
    use server::{
        documents::{DocumentTemplateVersionInput, register_document_template_version},
        table_definition::apply_invoice_template_table,
    };
    let version = register_document_template_version(
        &f.db,
        DocumentTemplateVersionInput {
            template_name: name.into(),
            input_table_name: "quotes".into(),
            format,
            source_code: source.into(),
            renderer_version: renderer.into(),
            pdf_layout: None,
            created_by: None,
        },
    )
    .await
    .unwrap();
    let table =
        |scope: &str, name: &str, columns: &[(&str, &str)]| InvoiceTemplateTableDefinition {
            collection_path: scope.into(),
            definition: Some(PostTableDefinitionRequest {
                profile_name: f.profile.clone(),
                table_name: name.into(),
                row_display_columns: vec![columns[0].0.into()],
                columns: columns
                    .iter()
                    .map(|&(name, ty)| ColumnDefinition {
                        name: name.into(),
                        field_type: ty.into(),
                        required: name == "Invoice",
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }),
        };
    let binding = |path: &str, scope: &str, column: &str| InvoiceTemplateFieldBinding {
        field_path: path.into(),
        collection_path: scope.into(),
        column_name: column.into(),
        ..Default::default()
    };
    apply_invoice_template_table(
        &f.db,
        ApplyInvoiceTemplateTableRequest {
            profile_name: f.profile.clone(),
            template_name: name.into(),
            template_version_id: version.id,
            tables: vec![
                table(
                    "",
                    "quotes",
                    &[
                        ("Issue date", "date"),
                        ("Note", "text"),
                        ("Currency code", "text"),
                        ("Line total", "numeric"),
                        ("Tax exclusive total", "numeric"),
                        ("Tax total", "numeric"),
                        ("Tax inclusive total", "numeric"),
                        ("Payable amount", "numeric"),
                    ],
                ),
                table(
                    "lines[]",
                    "items",
                    &[
                        ("Line amount", "numeric"),
                        ("Invoice", "link(quotes)"),
                        ("VAT category", "text"),
                        ("VAT rate", "numeric"),
                    ],
                ),
                table(
                    "taxes[]",
                    "taxes",
                    &[
                        ("VAT category", "text"),
                        ("Invoice", "link(quotes)"),
                        ("VAT rate", "numeric"),
                        ("Taxable amount", "numeric"),
                        ("Tax amount", "numeric"),
                    ],
                ),
            ],
            field_bindings: vec![
                binding("gross", "", "Tax inclusive total"),
                binding("lines[].amount", "lines[]", "Line amount"),
                binding("taxes[].category", "taxes[]", "VAT category"),
                binding("taxes[].vat", "taxes[]", "Tax amount"),
            ],
        },
    )
    .await
    .unwrap();
    version.id
}

#[tokio::test]
async fn vat_summary_is_an_ordinary_collection_for_both_renderers_and_xml() {
    use common::proto::kompress::xml::{
        ExportXmlRequest, PutXmlMappingRequest, XmlMapping, XmlMappingNode, xml_server::Xml,
    };
    use server::{
        documents::{DocumentFormat, FinalizeDocumentInput, finalize_document, list_documents},
        modules::xml::grpc::XmlService,
    };
    let db = setup_isolated_db().await;
    let admin = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&db)
        .await
        .unwrap();
    for format in [DocumentFormat::PlainText, DocumentFormat::Typst] {
        let profile = support::unique_profile_name();
        enable_profile_modules(&db, &profile, &[format.module_id(), "xml", "vat"]).await;
        let f = Fixture {
            service: VatService {
                db_pool: db.clone(),
            },
            db: db.clone(),
            profile: profile.clone(),
        };
        let name = format!("quote_{}", uuid::Uuid::new_v4().simple());
        let (source, renderer) = match format {
            DocumentFormat::PlainText => (
                "{{gross}} {{#taxes}}{{category}} {{vat}} {{/taxes}}",
                common::text_template::VERSION,
            ),
            DocumentFormat::Typst => (
                r#"#let kompress_fields = ("gross", "taxes[].category", "taxes[].vat")"#,
                "typst 0.13.1",
            ),
        };
        let version = install_template(&f, &name, format, source, renderer).await;
        f.enable(preset_binding("quotes", "items", "taxes")).await;
        let owner = f
            .post(
                "quotes",
                vec![
                    ("Issue date", Temporal("2025-01-01".into())),
                    ("Currency code", Text("EUR".into())),
                ],
            )
            .await
            .unwrap();
        let line = f
            .post(
                "items",
                vec![
                    ("Invoice", link(owner)),
                    ("Line amount", Decimal("11".into())),
                    ("VAT category", Text("S".into())),
                ],
            )
            .await
            .unwrap();
        let latest = async || {
            list_documents(&db, &profile, Some(&name), None, None, Some(owner), 1)
                .await
                .unwrap()
                .remove(0)
        };
        let draft = latest().await;
        let issue = |revision| FinalizeDocumentInput {
            profile_name: profile.clone(),
            document_run_id: draft.document_run_id,
            expected_version_number: revision,
        };
        let rejected = finalize_document(&db, issue(draft.version_number), admin, None)
            .await
            .unwrap_err();
        assert!(rejected.to_string().contains("VAT rate"), "{rejected}");
        assert!(rejected.to_string().contains(&line.to_string()));
        f.edit("items", line, "VAT rate", Decimal("23".into()))
            .await
            .unwrap();
        f.post(
            "items",
            vec![
                ("Invoice", link(owner)),
                ("Line amount", Decimal("1".into())),
                ("VAT category", Text("S".into())),
                ("VAT rate", Decimal("5".into())),
            ],
        )
        .await
        .unwrap();
        let ready = latest().await;
        assert_eq!(ready.data["gross"], "14.58");
        let taxes = ready.data["taxes"].as_array().unwrap();
        assert_eq!(taxes.len(), 2);
        for amount in ["2.53", "0.05"] {
            assert!(
                taxes
                    .iter()
                    .any(|r| r["category"] == "S" && r["vat"] == amount)
            )
        }
        let (indexer_tx, _) = tokio::sync::mpsc::channel(8);
        let xml = XmlService {
            db_pool: db.clone(),
            indexer_tx,
        };
        let node = |path: &str, column: &str| XmlMappingNode {
            path: path.into(),
            column: column.into(),
            ..Default::default()
        };
        xml.put_xml_mapping(superadmin_request(PutXmlMappingRequest {
            mapping: Some(XmlMapping {
                profile_name: profile.clone(),
                name: "Quote".into(),
                table_name: "quotes".into(),
                root_element: "Quote".into(),
                nodes: vec![
                    node("Total", "Tax inclusive total"),
                    XmlMappingNode {
                        repeat_table: "taxes".into(),
                        ..node("Group", "Invoice")
                    },
                    node("Group/Tax", "Tax amount"),
                ],
                ..Default::default()
            }),
        }))
        .await
        .unwrap();
        let output = xml
            .export_xml(superadmin_request(ExportXmlRequest {
                profile_name: profile.clone(),
                mapping_name: "Quote".into(),
                record_id: owner,
            }))
            .await
            .unwrap()
            .into_inner()
            .xml;
        assert!(output.contains("<Total>14.58</Total>"));
        assert_eq!(output.matches("<Group>").count(), 2);
        assert!(output.contains("<Tax>2.53</Tax>") && output.contains("<Tax>0.05</Tax>"));
        let pdf = (format == DocumentFormat::Typst).then(|| {
            common::typst_contract::RenderInput {
                snapshot_id: ready.id,
                template_version_id: version,
                template_source: source,
                data_json: &ready.data.to_string(),
            }
            .rendered_pdf(b"%PDF-1.7\n%%EOF\n".to_vec(), renderer.into())
        });
        finalize_document(&db, issue(ready.version_number), admin, pdf)
            .await
            .unwrap();
        if format == DocumentFormat::PlainText {
            let text = common::text_template::render(source, &ready.data).unwrap();
            assert!(text.contains("S 2.53") && text.contains("S 0.05"));
        }
        f.edit("items", line, "Line amount", Decimal("12".into()))
            .await
            .unwrap();
        let frozen =
            server::documents::get_latest_snapshot_for_run(&db, &profile, ready.document_run_id)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(frozen.data, ready.data);
    }
}

fn request<T>(actor: uuid::Uuid, input: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(input);
    request.extensions_mut().insert(server::auth::jwt::Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

impl Fixture {
    async fn table_info(&self, name: &str) -> (i64, i64) {
        sqlx::query_as(
            "SELECT d.id, d.import_revision FROM table_definitions d JOIN schemas s ON s.id = d.schema_id
             WHERE s.name = $1 AND d.table_name = $2 AND NOT d.deleted")
            .bind(&self.profile).bind(name).fetch_one(&self.db).await.unwrap()
    }
    fn rows(&self) -> server::tables_data::grpc::TablesDataService {
        let (indexer_tx, _) = tokio::sync::mpsc::channel(16);
        server::tables_data::grpc::TablesDataService {
            db_pool: self.db.clone(),
            indexer_tx,
        }
    }
    async fn import(&self, table: &str, rows: Vec<TableDataImportRow>) -> Result<i64, Status> {
        use tables_data_server::TablesData;
        let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&self.db)
            .await
            .unwrap();
        let service = self.rows();
        let import_id = service
            .begin_table_data_import(request(
                actor,
                BeginTableDataImportRequest {
                    profile_name: self.profile.clone(),
                },
            ))
            .await?
            .into_inner()
            .import_id;
        service
            .stage_table_data_import(request(
                actor,
                StageTableDataImportRequest {
                    import_id: import_id.clone(),
                    table_name: table.into(),
                    expected_table_revision: self.table_info(table).await.1,
                    rows,
                },
            ))
            .await?;
        Ok(service
            .commit_table_data_import(request(actor, CommitTableDataImportRequest { import_id }))
            .await?
            .into_inner()
            .inserted_rows)
    }
}

#[tokio::test]
async fn vat_import_batch_restore_rename_and_locked_header() {
    use tables_data_server::TablesData;
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let id = f
        .post("quotes", vec![("Date", Temporal("2025-01-01".into()))])
        .await
        .unwrap();
    let row = |net: &str, rate: &str| TableDataImportRow {
        data: common::cell_input::value_writes([
            ("Owner".into(), support::link_cell(id)),
            ("Net".into(), support::decimal_cell(net)),
            ("Rate".into(), support::decimal_cell(rate)),
            (
                "Category".into(),
                CellValue {
                    kind: Some(Text("S".into())),
                },
            ),
        ]),
        ..Default::default()
    };
    assert_eq!(
        f.import("quotes_lines", vec![row("10", "23"), row("20", "5")])
            .await
            .unwrap(),
        2
    );
    assert_eq!(f.get("quotes", id).await.data["Gross"], "33.30");
    assert!(
        f.import("quotes_lines", vec![row("20", "23"), row("10", "10")])
            .await
            .is_err()
    );
    assert_eq!(f.get("quotes", id).await.data["Gross"], "33.30");
    assert!(
        f.import(
            "quotes_vat",
            vec![TableDataImportRow {
                data: common::cell_input::value_writes([(
                    "Document".into(),
                    support::link_cell(id)
                )]),
                ..Default::default()
            }]
        )
        .await
        .is_err()
    );
    let actor = support::data_writer(&f.db, &f.profile).await;
    let table = "quotes_lines";
    let revision = f.get(table, 1).await.data["row_revision"].parse().unwrap();
    let saved = server::tables_data::save_row_version(
        &f.db,
        SaveRowVersionRequest {
            profile_name: f.profile.clone(),
            table_name: table.into(),
            id: 1,
            expected_revision: revision,
        },
        actor,
    )
    .await
    .unwrap();
    f.edit(table, 1, "Net", Decimal("11".into())).await.unwrap();
    assert_eq!(f.get("quotes", id).await.data["Gross"], "34.53");
    let mut restore = RowRestoreRequest {
        profile_name: f.profile.clone(),
        table_name: table.into(),
        id: 1,
        version: saved.saved_version,
        ..Default::default()
    };
    restore.preview_token = f
        .rows()
        .preview_row_restore(request(actor, restore.clone()))
        .await
        .unwrap()
        .into_inner()
        .preview_token;
    f.rows()
        .restore_row_version(request(actor, restore))
        .await
        .unwrap();
    assert_eq!(f.get("quotes", id).await.data["Gross"], "33.30");
    support::set_single_column_alias(
        &f.db,
        support::SingleColumnAliasChange {
            profile_name: f.profile.clone(),
            table_name: table.into(),
            old_column_name: "Net".into(),
            new_column_name: "Amount before VAT".into(),
        },
    )
    .await
    .unwrap();
    f.edit(table, 1, "Amount before VAT", Decimal("12".into()))
        .await
        .unwrap();
    let header = f.get("quotes", id).await;
    assert_eq!(header.data["Gross"], "35.76");
    server::tables_data::freeze_row(
        &f.db,
        &f.profile,
        "quotes",
        id,
        header.data["row_revision"].parse().unwrap(),
        Some(actor),
        "review",
    )
    .await
    .unwrap();
    assert!(
        f.edit(table, 1, "Amount before VAT", Decimal("13".into()))
            .await
            .is_err()
    );
    assert_eq!(f.get("quotes", id).await.data["Gross"], "35.76");
}

#[tokio::test]
async fn vat_uses_live_erp_rates_and_keeps_copied_values() {
    use common::proto::kompress::{
        table_definition::{LinkMode, LinkedValueDefinition},
        table_script::PostTableScriptRequest,
    };
    let f = Fixture::new().await;
    f.table(
        "goods",
        &[("Name", "text"), ("Rate", "numeric"), ("Category", "text")],
    )
    .await;
    f.table(
        "quotes",
        &[
            ("Date", "date"),
            ("Total", "numeric"),
            ("Reporting", "numeric"),
        ],
    )
    .await;
    let link_field = |name: &str, target: &str| ColumnDefinition {
        name: name.into(),
        field_type: format!("link({target})"),
        link_mode: LinkMode::Lookup as i32,
        ..Default::default()
    };
    let projection = |column: &str, mode: LinkMode| ColumnDefinition {
        name: column.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: "Product".into(),
            source_column: column.into(),
            mode: mode as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    post_table_definition(
        &f.db,
        PostTableDefinitionRequest {
            profile_name: f.profile.clone(),
            table_name: "quotes_lines".into(),
            columns: vec![
                link_field("Owner", "quotes"),
                link_field("Product", "goods"),
                projection("Rate", LinkMode::Lookup),
                projection("Category", LinkMode::Copied),
                ColumnDefinition {
                    name: "Value".into(),
                    field_type: "numeric".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "Net".into(),
                    field_type: "numeric".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let script = async |table: &str, target: &str, body: &str| {
        server::table_script::post_table_script(
            &f.db,
            PostTableScriptRequest {
                table_definition_id: f.table_info(table).await.0,
                target_column: target.into(),
                script: body.into(),
                enforcement: common::blueprint::ScriptEnforcement::Overridable.to_proto(),
                ..Default::default()
            },
        )
        .await
    };
    script("quotes", "Reporting", r#"(steel_get_column "Total")"#)
        .await
        .unwrap();
    script("quotes_lines", "Net", r#"(steel_get_column "Value")"#)
        .await
        .unwrap();
    f.enable(vat::Document {
        header: "quotes".into(),
        lines: "quotes_lines".into(),
        fixed_currency: "EUR".into(),
        columns: [
            (Date, "Date"),
            (Gross, "Total"),
            (Owner, "Owner"),
            (Amount, "Net"),
            (Rate, "Rate"),
            (Category, "Category"),
        ]
        .into_iter()
        .map(|(role, name)| vat::Binding {
            role: role as i32,
            name: name.into(),
        })
        .collect(),
        ..Default::default()
    })
    .await;
    assert!(
        script("quotes", "Total", "(decimal-add 1 2)")
            .await
            .is_err()
    );
    let id = f
        .post("quotes", vec![("Date", Temporal("2025-01-01".into()))])
        .await
        .unwrap();
    let product = f
        .post(
            "goods",
            vec![
                ("Name", Text("Item".into())),
                ("Rate", Decimal("23".into())),
                ("Category", Text("S".into())),
            ],
        )
        .await
        .unwrap();
    let line = f
        .post(
            "quotes_lines",
            vec![
                ("Owner", link(id)),
                ("Product", link(product)),
                ("Value", Decimal("10".into())),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        f.get("quotes", id).await.data["Reporting"]
            .parse::<rust_decimal::Decimal>()
            .unwrap(),
        rust_decimal_macros::dec!(12.30)
    );
    f.edit("quotes_lines", line, "Value", Decimal("20".into()))
        .await
        .unwrap();
    assert_eq!(
        f.get("quotes", id).await.data["Total"]
            .parse::<rust_decimal::Decimal>()
            .unwrap(),
        rust_decimal_macros::dec!(24.60)
    );
    f.edit("goods", product, "Rate", Decimal("19".into()))
        .await
        .unwrap();
    assert_eq!(
        f.get("quotes", id).await.data["Reporting"]
            .parse::<rust_decimal::Decimal>()
            .unwrap(),
        rust_decimal_macros::dec!(23.80)
    );
    f.edit("goods", product, "Category", Text("E".into()))
        .await
        .unwrap();
    assert_eq!(f.get("quotes_lines", line).await.data["Category"], "S");
    assert_eq!(
        f.get("quotes", id).await.data["Reporting"]
            .parse::<rust_decimal::Decimal>()
            .unwrap(),
        rust_decimal_macros::dec!(23.80)
    );
}
