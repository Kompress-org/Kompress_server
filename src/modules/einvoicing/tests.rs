use common::proto::kompress::einvoicing as api;
use jiff::civil::date;

use super::format::{Format, Severity};
use crate::modules::xml::parse;

fn rule(path: &str, required: bool, allowed: &[&str], severity: api::Severity) -> api::Rule {
    api::Rule {
        path: path.into(),
        required,
        allowed_values: allowed.iter().map(|value| value.to_string()).collect(),
        severity: severity as i32,
        message: String::new(),
    }
}

#[test]
fn postman_advice_keeps_the_diagnostic_and_its_translation() {
    use digital_postman::{Failure, FailureKind, Kind};
    let failure = |http_status, message: &str| Failure {
        kind: FailureKind::Http,
        http_status,
        message: message.to_owned(),
        retryable: false,
        retry_after_seconds: None,
    };
    let status = super::provider_failed(failure(404, "HTTP 404"));
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert_eq!(status.metadata().get("kompress-message-key").unwrap(), "server-template-7d4b1e8a3c62");
    assert!(status.message().contains("HTTP 404") && status.message().contains("could not find"));
    let error = failure(404, "HTTP 404: SAPI-PROC-002");
    assert_eq!(super::postman::routing::receive_error(Kind::SapiSk, error), "HTTP 404: SAPI-PROC-002");
}

fn small_format() -> api::Format {
    api::Format {
        name: "Small".into(),
        description: String::new(),
        root_element: "Invoice".into(),
        namespaces: vec![
            api::Namespace {
                prefix: String::new(),
                uri: "urn:inv".into(),
            },
            api::Namespace {
                prefix: "cbc".into(),
                uri: "urn:cbc".into(),
            },
        ],
        rules: vec![
            rule("cbc:ID", true, &[], api::Severity::Error),
            rule("Line", true, &[], api::Severity::Error),
            rule("Line/cbc:Name", true, &[], api::Severity::Error),
            rule("Line/cbc:Tax", false, &["S", "Z"], api::Severity::Error),
            rule("cbc:Reference", true, &[], api::Severity::Warning),
        ],
        deadline_path: "cbc:Delivered".into(),
        deadline_days: 15,
    }
}

const DOCUMENT: &str = r#"<Invoice xmlns="urn:inv" xmlns:cbc="urn:cbc">
  <cbc:ID>1</cbc:ID>
  <cbc:Delivered>2027-01-05</cbc:Delivered>
  <Line><cbc:Name>A</cbc:Name><cbc:Tax>S</cbc:Tax></Line>
  <Line><cbc:Tax>X</cbc:Tax></Line>
</Invoice>"#;

fn issues(format: &Format, xml: &str, today: jiff::civil::Date) -> Vec<(Severity, String)> {
    format
        .check(&parse(xml).unwrap(), today)
        .issues
        .into_iter()
        .map(|issue| (issue.severity, issue.path))
        .collect()
}

#[test]
fn rules_check_every_occurrence_and_the_deadline() {
    let format = Format::from_proto(&small_format()).unwrap();
    let checked = format.check(&parse(DOCUMENT).unwrap(), date(2027, 1, 20));
    assert_eq!(checked.due_date, Some(date(2027, 1, 20)));
    assert!(!checked.can_send());
    assert_eq!(
        issues(&format, DOCUMENT, date(2027, 1, 20)),
        [
            (Severity::Error, "Line/cbc:Name".to_string()),
            (Severity::Error, "Line/cbc:Tax".to_string()),
            (Severity::Warning, "cbc:Reference".to_string()),
        ]
    );
    let late = issues(&format, DOCUMENT, date(2027, 1, 21));
    assert_eq!(
        late.last().unwrap(),
        &(Severity::Warning, "cbc:Delivered".to_string())
    );

    let empty = r#"<Invoice xmlns="urn:inv"/>"#;
    assert_eq!(
        issues(&format, empty, date(2027, 1, 1)),
        [
            (Severity::Error, "cbc:ID".to_string()),
            (Severity::Error, "Line".to_string()),
            (Severity::Warning, "cbc:Reference".to_string()),
        ]
    );
    let other = r#"<CreditNote xmlns="urn:inv"/>"#;
    assert_eq!(issues(&format, other, date(2027, 1, 1)).len(), 1);
}

#[test]
fn formats_that_cannot_check_anything_are_rejected() {
    let mut useless = small_format();
    useless
        .rules
        .push(rule("cbc:Note", false, &[], api::Severity::Error));
    let mut no_severity = small_format();
    no_severity
        .rules
        .push(rule("cbc:Note", true, &[], api::Severity::Unspecified));
    let mut undeclared = small_format();
    undeclared
        .rules
        .push(rule("x:Note", true, &[], api::Severity::Error));
    let mut negative = small_format();
    negative.deadline_days = -1;
    for format in [useless, no_severity, undeclared, negative] {
        assert!(Format::from_proto(&format).is_err());
    }
    let format = Format::from_proto(&small_format()).unwrap();
    assert_eq!(format.to_proto(), small_format());
}

pub(super) mod database {
    mod details;
    mod document_types;
    pub(in crate::modules::einvoicing) mod ipostar;
    mod local_gate;
    mod self_billing;

    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use common::proto::kompress::einvoicing as api;
    use common::proto::kompress::table_definition as td;
    use common::proto::kompress::tables_data::{PostTableDataRequest, RecordDelivery, RowFreezeState};
    use common::proto::kompress::xml as xml_api;
    use jiff::civil::date;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::mpsc;

    use crate::db::DatabaseContext;
    use crate::modules::einvoicing::{archive, presets, service, storage};
    use crate::modules::xml::tests::database::{PROFILE, setup};

    const UBL: &str = "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2";
    const UBL_CREDIT_NOTE: &str = "urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2";
    const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
    const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";
    const FORMAT: &str = "Peppol BIS Billing 3.0 (SK eFaktúra 2027)";
    const MAPPING: &str = "Peppol invoice";
    pub(in crate::modules::einvoicing) const CHANNEL: &str = "eFaktúra";
    const CREDIT_NOTE_FORMAT: &str = "Peppol BIS Billing 3.0 credit note (SK eFaktúra 2027)";
    const CREDIT_NOTE_MAPPING: &str = "Peppol credit note";


    pub(in crate::modules::einvoicing) fn peppol_format() -> api::Format {
        use api::Severity::{Error, Warning};
        let mut rules = vec![super::rule(
            "cbc:CustomizationID",
            true,
            &["urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0"],
            Error,
        )];
        for party in ["AccountingSupplierParty", "AccountingCustomerParty"] {
            rules.push(api::Rule {
                message: "Slovak participants are addressed by DIČ under scheme 0245".into(),
                ..super::rule(
                    &format!("cac:{party}/cac:Party[cac:PostalAddress/cac:Country/cbc:IdentificationCode='SK']/cbc:EndpointID/@schemeID"),
                    false,
                    &["0245"],
                    Warning,
                )
            });
        }
        api::Format {
            name: FORMAT.into(),
            description: "Peppol BIS Billing 3.0 invoice for Slovak eFaktúra.".into(),
            root_element: "Invoice".into(),
            namespaces: [("", UBL), ("cac", CAC), ("cbc", CBC)]
                .into_iter()
                .map(|(prefix, uri)| api::Namespace {
                    prefix: prefix.into(),
                    uri: uri.into(),
                })
                .collect(),
            rules,
            // § 85o(6): issue and send within 15 days of the supply.
            deadline_path: "cac:Delivery/cbc:ActualDeliveryDate".into(),
            deadline_days: 15,
        }
    }

    fn credit_note_format() -> api::Format {
        let mut format = peppol_format();
        format.name = CREDIT_NOTE_FORMAT.into();
        format.description = format.description.replace("3.0 invoice", "3.0 credit note");
        format.root_element = "CreditNote".into();
        format.namespaces[0].uri = UBL_CREDIT_NOTE.into();
        format.rules.push(api::Rule {
            message: "A credit note must name the original invoice (§ 71(2) of the VAT Act)".into(),
            ..super::rule("cac:BillingReference", true, &[], api::Severity::Error)
        });
        // § 85o(6)(c): due 15 days after the end of the month in which the
        // reason arose, and the document does not say when that was.
        format.deadline_path = String::new();
        format.deadline_days = 0;
        format
    }

    const RECEIVED: &str = "received_invoices";
    const RECEIVED_INVOICE: &str = "Peppol invoice (received)";
    const RECEIVED_CREDIT_NOTE: &str = "Peppol credit note (received)";

    // Exercise the shipped preset itself. Tests using private profiles need
    // isolated tables rather than the shared ones used by the desktop.
    fn local_setup() -> String {
        let mut preset: serde_json::Value = serde_json::from_str(presets::SK_EFAKTURA).unwrap();
        for table in preset["tables"].as_array_mut().unwrap() {
            table["global"] = false.into();
        }
        preset.to_string()
    }

    pub(in crate::modules::einvoicing) async fn build_preset(db: &DatabaseContext) {
        let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'xml-test'")
            .fetch_one(&**db).await.unwrap();
        import_blueprint(db, PROFILE, &local_setup(), actor).await;
    }

    async fn export_blueprint(db: &DatabaseContext, profile: &str) -> String {
        crate::table_definition::export_profile_blueprint(
            db,
            td::ExportProfileBlueprintRequest {
                profile_name: profile.into(),
                table_names: vec![],
            },
        )
        .await
        .unwrap()
        .blueprint_json
    }

    async fn import_blueprint(db: &DatabaseContext, profile: &str, json: &str, actor: uuid::Uuid) {
        let plan = crate::table_definition::plan_profile_blueprint_import(
            db,
            td::PlanProfileBlueprintImportRequest {
                keep_existing_tables: vec![],
                target_profile_name: profile.into(),
                blueprint_json: json.into(),
            },
        )
        .await
        .unwrap();
        assert!(plan.can_import, "{:?}", plan.actions);
        crate::table_definition::import_profile_blueprint(
            db,
            td::ImportProfileBlueprintRequest {
                keep_existing_tables: vec![],
                target_profile_name: profile.into(),
                blueprint_json: json.into(),
                expected_plan_sha256: plan.plan_sha256,
            },
            actor,
        )
        .await
        .unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn preset_installs_once_in_global(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &[]).await;
        import_blueprint(&db, "global", presets::SK_EFAKTURA, writer.actor).await;
        let channels = service::list_channels(&db, "global").await.unwrap();
        assert_eq!(channels.len(), 1);
        assert!(channels[0].disabled);
        assert_eq!(channels[0].layouts.len(), 3);
        let scripts: Vec<String> = sqlx::query_scalar(
            "SELECT t.table_name FROM table_scripts s JOIN table_definitions t ON t.id = s.table_definitions_id
             WHERE t.is_global AND starts_with(t.table_name, 'einvoice')",
        ).fetch_all(&pool).await.unwrap();
        assert!(scripts.is_empty(), "Outgoing tables with scripts: {scripts:?}");
        for table in ["einvoices", RECEIVED] {
            let header = crate::catalog::shared::table_resolution::resolve_visible_table(&db, "global", table)
                .await.unwrap();
            assert!(header.is_global);
            assert_eq!(header.schema_name, "global");
            let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
                &db, header.table_definition_id, &[],
            ).await.unwrap();
            assert!(!columns.iter().any(|c| c.display_name == "Counted amount"), "{table}");
        }
        let (names, allowed): (i64, Option<serde_json::Value>) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM column_option_value_aliases a WHERE a.column_id = c.id),
                    v.config->'allowed_values'
             FROM table_definitions t
             JOIN table_definition_columns c ON c.table_definition_id = t.id
             LEFT JOIN table_validation_rules v ON v.table_def_id = t.id AND v.data_key = c.physical_name
             WHERE t.is_global AND t.table_name = 'einvoice_adresar' AND c.display_name = 'Firma source'",
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(names, 0);
        assert!(allowed.is_none_or(|value| value.is_null()));
    }

    #[test]
    fn warehouse_reuses_the_routes_and_has_no_receipt_party_lookup() {
        let options = presets::all();
        assert_eq!(options.len(), 2);
        assert_eq!(options[0].blueprint_json, presets::SK_EFAKTURA);
        assert_eq!(options[1].name, "sk-efaktura-peppol-bis3-sklad-a-predaj");
        let standalone = common::blueprint::parse(&options[0].blueprint_json).unwrap();
        let warehouse = common::blueprint::parse(&options[1].blueprint_json).unwrap();
        assert_eq!(warehouse.profile.settings["einvoicing"], standalone.profile.settings["einvoicing"]);
        assert_eq!(warehouse.modules, standalone.modules);
        assert!(!options[1].blueprint_json.contains("einvoice_adresar"));
        let book = warehouse.tables.iter().find(|t| t.name == "adresar").unwrap();
        assert_eq!(book.scripts.len(), 3);
        assert!(!book.columns.iter().any(|c| c.name == "Legal information"));
        let outgoing = warehouse.tables.iter().find(|t| t.name == "einvoices").unwrap();
        let original = standalone.tables.iter().find(|t| t.name == "einvoices").unwrap();
        let mut expected = original.clone();
        for column in &mut expected.columns {
            if matches!(column.name.as_str(), "Seller" | "Buyer") {
                column.field_type = Some(common::field_type::FieldType::Link("adresar".into()));
            }
        }
        assert_eq!(outgoing, &expected);
        let received = warehouse.tables.iter().find(|t| t.name == RECEIVED).unwrap();
        assert!(!received.columns.iter().any(|c| matches!(c.name.as_str(), "Seller" | "Buyer")));
        let mappings = |preset: &common::blueprint::Blueprint| preset.profile.settings["xml_mappings"].as_array().unwrap().clone();
        let mut expected = mappings(&standalone);
        for mapping in &mut expected {
            if let Some(rules) = mapping.get_mut("link_rules").and_then(|v| v.as_array_mut()) {
                rules.retain(|rule| rule["link_column"] == "Original");
            }
        }
        assert_eq!(mappings(&warehouse), expected);
    }

    #[sqlx::test(migrations = false)]
    async fn warehouse_uses_the_selected_contacts_and_the_original_invoice_fields(pool: sqlx::PgPool) {
        use crate::modules::xml::service as xml;
        let (db, writer) = setup(&pool, &[]).await;
        import_blueprint(&db, "global", presets::warehouse_preset(), writer.actor).await;
        let preview = async |json: &str| {
            crate::table_definition::plan_profile_blueprint_import(&db, td::PlanProfileBlueprintImportRequest {
                target_profile_name: "global".into(), blueprint_json: json.into(), ..Default::default()
            }).await.unwrap()
        };
        let same = preview(presets::warehouse_preset()).await;
        assert!(same.can_import, "{:?}", same.actions);
        assert!(same.actions.iter().any(|a| a.resource == "global/adresar" && a.action == "reuse"));
        let wrong = preview(presets::SK_EFAKTURA).await;
        assert!(!wrong.can_import);
        assert!(wrong.actions.iter().any(|a| a.resource == "global/einvoices" && a.action == "conflict"));

        let company = async |name: &str, country: &str, number: &str, tax: &str| {
            sqlx::query_scalar::<_, i64>(
                "INSERT INTO company_directory (schema_id, name, country_code, registration_number, tax_id, legal_form)
                 SELECT id, $1, $2, $3, $4, 's.r.o.' FROM schemas WHERE name = 'global' RETURNING id",
            ).bind(name).bind(country).bind(number).bind(tax).fetch_one(&pool).await.unwrap().to_string()
        };
        let seller = company("Warehouse", "SK", "01234567", "2020123456").await;
        let buyer = company("Customer", "CZ", "00088888", "123456789").await;
        let issuer = insert(&db, "global", "adresar", &[
            ("Firma", &seller), ("Register entry", "OR 123/B"),
            ("Email", "a@example.org"), ("Currency code", "EUR"),
        ]).await;
        let customer = insert(&db, "global", "adresar", &[("Firma", &buyer), ("Kontakt", "Peter")]).await;
        assert_eq!(values(&db, "global", "adresar", customer, &[
            "Electronic address", "Electronic address scheme", "Registration ID scheme",
        ]).await, ["", "", ""]);
        let draft = async |number: &str| {
            insert(&db, "global", "einvoices", &[
                ("Number", number), ("Seller", &issuer.to_string()), ("Buyer", &customer.to_string()),
                ("Currency code", "EUR"), ("Issue date", "2027-01-03"),
            ]).await
        };
        let invoice = draft("100").await;
        let other = draft("101").await;
        assert!(try_type_over(&db, "global", "einvoices", other, &[("Number", "100")]).await.is_err());
        try_type_over(&db, "global", "adresar", issuer, &[("Email", "b@example.org")]).await.unwrap();
        let template = xml::template(&db, "global", MAPPING).await.unwrap();
        let document = xml::export(&db, "global", &template, invoice).await.unwrap();
        assert!(document.contains(r#"schemeID="0245">2020123456</cbc:EndpointID>"#));
        assert!(document.contains(r#"schemeID="0158">01234567</cbc:CompanyID>"#));
        assert!(document.contains(">OR 123/B</cbc:CompanyLegalForm>"));
        assert!(document.contains(">Peter</cbc:Name>"));
        assert!(document.contains("a@example.org"));

        try_type_over(&db, "global", "einvoices", invoice, &[("Seller electronic address", "")]).await.unwrap();
        let mut tx = db.begin().await.unwrap();
        let schema = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'global'")
            .fetch_one(&mut *tx).await.unwrap();
        let (review, books) = crate::modules::einvoicing::prepared::export_for_review(
            &mut tx, schema, &template, invoice, None,
        ).await.unwrap();
        let seller_book = &books["AccountingSupplierParty"];
        assert_eq!(seller_book.name, "adresar");
        assert!(!seller_book.tax_id_overridable);
        assert_eq!(seller_book.draft_address, "Seller electronic address");
        assert_eq!(seller_book.draft_scheme, "Seller electronic address scheme");
        assert!(review.xml.contains(r#"schemeID="0245">2020123456</cbc:EndpointID>"#));
        tx.rollback().await.unwrap();

        let buyer_book = &books["AccountingCustomerParty"];
        try_type_over(&db, "global", "einvoices", invoice, &[
            (&buyer_book.draft_address, "9501101530003"), (&buyer_book.draft_scheme, "0088"),
        ]).await.unwrap();
        let corrected = xml::export(&db, "global", &template, invoice).await.unwrap();
        assert!(corrected.contains(r#"schemeID="0088">9501101530003</cbc:EndpointID>"#));
        assert_eq!(values(&db, "global", "adresar", customer, &[
            "Electronic address", "Electronic address scheme",
        ]).await, ["", ""]);
    }

    #[sqlx::test(migrations = false)]
    async fn vat_currency_is_validated_and_missing_tax_stays_empty(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &[]).await;
        build_preset(&db).await;
        let invoice = insert(&db, PROFILE, "einvoices", &[("Number", "VAT-O"), ("Currency code", "EUR")]).await;
        assert!(try_type_over(&db, PROFILE, "einvoices", invoice, &[("VAT currency code", "CZK")]).await.is_err());
        for category in ["O", "S"] {
            let vat = insert(&db, PROFILE, "einvoice_vat", &[
                ("Invoice", &invoice.to_string()), ("VAT category", category), ("Taxable amount", "20"),
            ]).await;
            assert_eq!(values(&db, PROFILE, "einvoice_vat", vat, &["Tax amount"]).await, [""]);
        }
    }

    #[sqlx::test(migrations = false)]
    async fn yearly_lookup_reads_global_invoice_status(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &[]).await;
        import_blueprint(&db, "global", presets::SK_EFAKTURA, writer.actor).await;
        let invoice = fill_invoice(&db, "global", "2020123456").await;
        crate::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
            profile_name: PROFILE.into(),
            table_name: "invoices_for_year".into(),
            columns: vec![
                td::ColumnDefinition { name: "Bill".into(), field_type: "link(einvoices)".into(), ..Default::default() },
                td::ColumnDefinition {
                    name: "Current status".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Bill".into(), source_column: "Status".into(),
                        mode: td::LinkMode::Lookup.into(), ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }).await.unwrap();
        let blueprint = export_blueprint(&db, PROFILE).await;
        import_blueprint(&db, "next_year", &blueprint, writer.actor).await;
        let other = insert(&db, "next_year", "invoices_for_year", &[("Bill", &invoice.to_string())]).await;
        let link = insert(&db, PROFILE, "invoices_for_year", &[("Bill", &invoice.to_string())]).await;
        crate::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
            profile_name: PROFILE.into(), table_name: "payments".into(),
            columns: vec![
                td::ColumnDefinition { name: "Bill".into(), field_type: "link(invoices_for_year)".into(), ..Default::default() },
                td::ColumnDefinition {
                    name: "Status".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Bill".into(), source_column: "Current status".into(),
                        mode: td::LinkMode::Lookup.into(), ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }).await.unwrap();
        let payment = insert(&db, PROFILE, "payments", &[("Bill", &link.to_string())]).await;
        let status = async || values(&db, PROFILE, "invoices_for_year", link, &["Current status"]).await;
        assert_eq!(status().await, ["draft"]);
        let mut tx = db.begin().await.unwrap();
        crate::tables_data::operations::row_lifecycle::freeze_for_check(
            &mut tx, "global", "einvoices", invoice, Some(writer.actor),
        ).await.unwrap();
        tx.commit().await.unwrap();
        assert_eq!(status().await, ["locked"]);
        assert_eq!(values(&db, PROFILE, "payments", payment, &["Status"]).await, ["locked"]);
        assert_eq!(values(&db, "next_year", "invoices_for_year", other, &["Current status"]).await, ["locked"]);
    }

    #[sqlx::test(migrations = false)]
    async fn one_account_routes_each_document_type_to_its_own_layout(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &[]).await;
        build_preset(&db).await;
        let record = fill_invoice(&db, PROFILE, "2020123456").await;
        for (code, expected) in [
            ("380", MAPPING), ("388", MAPPING), ("383", MAPPING), ("384", MAPPING),
            ("393", MAPPING), ("381", CREDIT_NOTE_MAPPING), ("396", CREDIT_NOTE_MAPPING),
            ("389", self_billing::INVOICE.2), ("527", self_billing::INVOICE.2),
            ("261", self_billing::CREDIT.2),
        ] {
            type_over(&db, "einvoices", record, &[("Type code", code)]).await;
            let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
            let template = crate::modules::xml::service::template(&db, PROFILE, &channel.mapping).await.unwrap();
            let mut connection = db.acquire().await.unwrap();
            let (layout, _) = service::select_layout(&mut connection, schema, &channel, record, template).await.unwrap();
            assert_eq!(layout.mapping, expected, "{code}");
        }
        let mut channel = service::list_channels(&db, PROFILE).await.unwrap().remove(0);
        channel.layouts[0].type_codes.push("261".into());
        assert!(service::put_channel(&db, channel).await.is_err());
        assert_eq!(service::list_channels(&db, PROFILE).await.unwrap()[0].layouts, layouts());
    }

    async fn matching_ids(db: &DatabaseContext, table: &str, alias: &str, value: &str) -> Vec<i64> {
        use crate::catalog::shared::{column_mapping, schema_qualifier::quote_identifier, table_resolution, table_source};
        let id = table_resolution::resolve_visible_table(db, PROFILE, table).await.unwrap().table_definition_id;
        let columns = column_mapping::load_table_column_mappings(db, id, &[]).await.unwrap();
        let column = columns.iter().find(|column| column.display_name == alias).unwrap();
        let source = table_source::load(&**db, id).await.unwrap();
        let field = quote_identifier(&column.physical_name);
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE NOT deleted AND {field}::text = $1 ORDER BY id", source.read_sql()
        ))).bind(value).fetch_all(&**db).await.unwrap()
    }

    async fn child_ids(db: &DatabaseContext, table: &str, link: &str, parent: i64) -> Vec<i64> {
        matching_ids(db, table, link, &parent.to_string()).await
    }

    async fn values(db: &DatabaseContext, profile: &str, table: &str, id: i64, names: &[&str]) -> Vec<String> {
        let row = crate::tables_data::operations::get_table_data(
            db,
            common::proto::kompress::tables_data::GetTableDataRequest {
                profile_name: profile.into(),
                table_name: table.into(),
                id,
            },
        )
        .await
        .unwrap();
        names.iter().map(|name| row.data[*name].clone()).collect()
    }

    const TOTALS: [&str; 3] = ["Tax exclusive total", "Tax total", "Tax inclusive total"];

    #[sqlx::test(migrations = false)]
    async fn the_bundled_preset_preserves_supplied_invoice_amounts(pool: sqlx::PgPool) {
        use crate::modules::xml::service as xml;

        let (db, writer) = setup(&pool, &[]).await;
        let profile = "vat_invoice";
        import_blueprint(&db, profile, &local_setup(), writer.actor).await;
        let invoice = insert(&db, profile, "einvoices", &[("Number", "VAT-1"), ("Currency code", "EUR")]).await;
        assert_eq!(values(&db, profile, "einvoices", invoice, &TOTALS).await, [""; 3]);
        try_type_over(&db, profile, "einvoices", invoice, &[
            ("Line total", "36.78"), ("Tax exclusive total", "36.78"), ("Tax total", "4.97"),
            ("Tax inclusive total", "41.75"), ("Payable amount", "41.75"),
        ]).await.unwrap();
        let id = invoice.to_string();
        let mut vat_rows = Vec::new();
        for (category, rate, base, tax, code, reason) in [
            ("S", "23", "20.78", "4.78", "", ""), ("S", "19", "1.00", "0.19", "", ""),
            ("AE", "0", "15.00", "0.00", "VATEX-EU-AE", "Prenesenie daňovej povinnosti"),
        ] {
            vat_rows.push(insert(&db, profile, "einvoice_vat", &[
                ("Invoice", &id), ("VAT category", category), ("VAT rate", rate),
                ("Taxable amount", base), ("Tax amount", tax),
                ("Exemption reason code", code), ("Exemption reason", reason),
            ]).await);
        }
        let mut lines = Vec::new();
        for (number, vat, quantity, price, amount) in [
            ("1", 0, "2", "10.004", "20.01"), ("2", 0, "1", "0.77", "0.77"),
            ("3", 1, "1", "1.00", "1.00"), ("4", 2, "3", "5.00", "15.00"),
        ] {
            lines.push(insert(&db, profile, "einvoice_lines", &[
                ("Invoice", &id), ("VAT row", &vat_rows[vat].to_string()), ("Line ID", number),
                ("Item", "Stolička"), ("Quantity", quantity), ("Unit price", price), ("Line amount", amount),
            ]).await);
        }
        for (line, expected) in lines.iter().zip([
            ["10.004", "20.01", "S", "23"],
            ["0.77", "0.77", "S", "23"],
            ["1.00", "1.00", "S", "19"],
            ["5.00", "15.00", "AE", "0"],
        ]) {
            let names = ["Unit price", "Line amount", "VAT category", "VAT rate"];
            assert_eq!(values(&db, profile, "einvoice_lines", *line, &names).await, expected);
        }
        for (vat, expected) in vat_rows.iter().zip([["20.78", "4.78"], ["1.00", "0.19"], ["15.00", "0.00"]]) {
            assert_eq!(values(&db, profile, "einvoice_vat", *vat, &["Taxable amount", "Tax amount"]).await, expected);
        }
        assert_eq!(
            values(&db, profile, "einvoices", invoice, &TOTALS).await,
            ["36.78", "4.97", "41.75"]
        );

        let template = xml::template(&db, profile, MAPPING).await.unwrap();
        let document = xml::export(&db, profile, &template, invoice).await.unwrap();
        for part in [
            r#"<cbc:TaxAmount currencyID="EUR">4.97</cbc:TaxAmount>"#,
            r#"<cbc:PayableAmount currencyID="EUR">41.75</cbc:PayableAmount>"#,
            r#"<cbc:PriceAmount currencyID="EUR">10.004</cbc:PriceAmount>"#,
        ] {
            assert!(document.contains(part), "{part} is missing in {document}");
        }
        // Only the reverse charge has a reason, the other rows leave it out.
        let code = "<cbc:TaxExemptionReasonCode>VATEX-EU-AE</cbc:TaxExemptionReasonCode>";
        let reason = "<cbc:TaxExemptionReason>Prenesenie daňovej povinnosti</cbc:TaxExemptionReason>";
        assert_eq!(document.matches("<cbc:TaxExemptionReasonCode>").count(), 1);
        assert_eq!(document.matches("<cbc:TaxExemptionReason>").count(), 1);
        assert!(document.find(code).unwrap() < document.find(reason).unwrap());
        assert!(!document.contains(r#"currencyID="EUR"/>"#));

        // A draft edit alone must not replace amounts supplied by the sales profile.
        try_type_over(&db, profile, "einvoice_lines", lines[0], &[("Quantity", "3")]).await.unwrap();
        assert_eq!(values(&db, profile, "einvoice_lines", lines[0], &["Line amount"]).await, ["20.01"]);
        assert_eq!(values(&db, profile, "einvoice_vat", vat_rows[0], &["Taxable amount", "Tax amount"]).await, ["20.78", "4.78"]);
        assert_eq!(values(&db, profile, "einvoices", invoice, &TOTALS).await, ["36.78", "4.97", "41.75"]);

        // The supplier rounded differently, and those amounts stay.
        let supplier = document.replace("4.97", "4.98").replace("41.75", "41.76").replace("20.01", "20.00");
        let (indexer, _receiver) = mpsc::channel(64);
        let imported = xml::import(&db, &indexer, &writer, profile, &template, &supplier).await.unwrap();
        let record = imported.record.expect("supplier invoice");
        assert_eq!(
            values(&db, profile, "einvoices", record.record_id, &TOTALS).await,
            ["36.78", "4.98", "41.76"]
        );
        let lines = record.tables.iter().find(|table| table.table_name == "einvoice_lines").unwrap();
        assert_eq!(values(&db, profile, "einvoice_lines", lines.inserted_ids[0], &["Line amount"]).await, ["20.00"]);

        let mixed = document.replace(r#"PriceAmount currencyID="EUR""#, r#"PriceAmount currencyID="USD""#);
        let refused = xml::import(&db, &indexer, &writer, profile, &template, &mixed).await.unwrap();
        assert!(refused.record.is_none());

        let foreign = document.replace("EUR", "USD");
        let imported = xml::import(&db, &indexer, &writer, profile, &template, &foreign).await.unwrap();
        let invoice = imported.record.unwrap().record_id;
        assert_eq!(values(&db, profile, "einvoices", invoice, &["Currency code"]).await, ["USD"]);
    }

    /// An amount without its inputs is left out, because Peppol refuses an
    /// empty element even when it has a currency.
    #[sqlx::test(migrations = false)]
    async fn the_bundled_preset_never_writes_an_empty_amount(pool: sqlx::PgPool) {
        use crate::modules::xml::service as xml;

        let (db, writer) = setup(&pool, &[]).await;
        let profile = "empty_amounts";
        import_blueprint(&db, profile, &local_setup(), writer.actor).await;
        let invoice = insert(&db, profile, "einvoices", &[("Number", "VAT-2"), ("Currency code", "EUR")]).await;
        insert(&db, profile, "einvoice_lines", &[
            ("Invoice", &invoice.to_string()), ("Line ID", "1"), ("Item", "Stolička"),
        ]).await;
        let template = xml::template(&db, profile, MAPPING).await.unwrap();
        let document = xml::export(&db, profile, &template, invoice).await.unwrap();
        assert!(!document.contains("PriceAmount"));
        // An incomplete line cannot contribute a document line total either.
        assert!(!document.contains("LineExtensionAmount"));
    }

    async fn insert(
        db: &DatabaseContext,
        profile: &str,
        table: &str,
        values: &[(&str, &str)],
    ) -> i64 {
        insert_in(db, profile, table, values, "EUR").await
    }

    async fn insert_in(
        db: &DatabaseContext, profile: &str, table: &str, values: &[(&str, &str)], currency: &str,
    ) -> i64 {
        let table_id = crate::catalog::shared::table_resolution::resolve_visible_table(db, profile, table)
            .await.unwrap().table_definition_id;
        let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(db, table_id, &[])
            .await.unwrap();
        let (indexer, _receiver) = mpsc::channel(64);
        let mut values = values.to_vec();
        if table == "einvoices" && !values.iter().any(|(name, _)| *name == "Type code") {
            values.push(("Type code", "380"));
        }
        let filled = crate::tables_data::operations::value_overrides::targets(&**db, table_id).await.unwrap();
        crate::tables_data::post_table_data(
            db,
            PostTableDataRequest {
                profile_name: profile.into(),
                table_name: table.into(),
                data: values
                    .iter()
                    .filter(|(_, value)| !value.is_empty())
                    .map(|(name, value)| {
                        (
                            name.to_string(),
                            {
                                let column = columns.iter().find(|column| column.display_name == *name).unwrap();
                                let cell = crate::catalog::shared::cell::Cell::parse(value, &column.field_type, column.currency.as_deref().or(Some(currency)), name).unwrap().to_proto();
                                if filled.contains_key(&column.physical_name) {
                                    common::proto::kompress::common::CellWrite::manual(cell)
                                } else {
                                    cell.into()
                                }
                            },
                        )
                    })
                    .collect(),
            },
            &indexer,
        )
        .await
        .unwrap()
        .inserted_id
    }

    /// Types over values that a formula or an original filled in. Empty clears.
    async fn type_over(db: &DatabaseContext, table: &str, id: i64, typed: &[(&str, &str)]) {
        try_type_over(db, PROFILE, table, id, typed).await.unwrap();
    }

    async fn try_type_over(
        db: &DatabaseContext, profile: &str, table: &str, id: i64, typed: &[(&str, &str)],
    ) -> Result<(), tonic::Status> {
        use crate::catalog::shared::{cell::Cell, column_mapping, table_resolution};
        use common::proto::kompress::{common::CellWrite, tables_data as data};

        let table_id = table_resolution::resolve_visible_table(db, profile, table).await.unwrap().table_definition_id;
        let columns = column_mapping::load_table_column_mappings(db, table_id, &[]).await.unwrap();
        let filled = crate::tables_data::operations::value_overrides::targets(&**db, table_id).await.unwrap();
        let expected_revision = values(db, profile, table, id, &["row_revision"]).await[0].parse().unwrap();
        let data = typed.iter().map(|(name, value)| {
            let column = columns.iter().find(|column| column.display_name == *name).unwrap();
            let cell = Cell::parse(value, &column.field_type, column.currency.as_deref().or(Some("EUR")), name).unwrap().to_proto();
            let manual = filled.contains_key(&column.physical_name);
            (name.to_string(), if manual { CellWrite::manual(cell) } else { cell.into() })
        }).collect();
        let (indexer, _receiver) = mpsc::channel(64);
        crate::tables_data::operations::put_table_data(db, data::PutTableDataRequest {
            profile_name: profile.into(), table_name: table.into(), id, expected_revision, data,
        }, &indexer).await?;
        Ok(())
    }

    async fn insert_party(db: &DatabaseContext, profile: &str, values: [&str; 9]) -> i64 {
        let names = [
            "Nazov", "ICO", "DIC", "IC DPH", "Ulica", "Mesto", "PSC", "Stat", "Electronic address",
        ];
        let mut pairs = names.into_iter().zip(values).collect::<Vec<_>>();
        pairs.extend([("Currency code", "EUR"), ("Electronic address scheme", "0245"), ("Registration ID scheme", "0158")]);
        insert(db, profile, "einvoice_adresar", &pairs).await
    }

    pub(in crate::modules::einvoicing) const EXPECTED: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<Invoice xmlns="urn:oasis:names:specification:ubl:schema:xsd:Invoice-2" xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2" xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2">
  <cbc:CustomizationID>urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0</cbc:CustomizationID>
  <cbc:ProfileID>urn:fdc:peppol.eu:2017:poacc:billing:01:1.0</cbc:ProfileID>
  <cbc:ID>FA-2027-0001</cbc:ID>
  <cbc:IssueDate>2027-01-05</cbc:IssueDate>
  <cbc:DueDate>2027-01-19</cbc:DueDate>
  <cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode>
  <cbc:DocumentCurrencyCode>EUR</cbc:DocumentCurrencyCode>
  <cbc:BuyerReference>PO-77</cbc:BuyerReference>
  <cac:AccountingSupplierParty>
    <cac:Party>
      <cbc:EndpointID schemeID="0245">2020123456</cbc:EndpointID>
      <cac:PostalAddress>
        <cbc:StreetName>Hlavná 1</cbc:StreetName>
        <cbc:CityName>Bratislava</cbc:CityName>
        <cbc:PostalZone>81101</cbc:PostalZone>
        <cac:Country>
          <cbc:IdentificationCode>SK</cbc:IdentificationCode>
        </cac:Country>
      </cac:PostalAddress>
      <cac:PartyTaxScheme>
        <cbc:CompanyID>SK2020123456</cbc:CompanyID>
        <cac:TaxScheme>
          <cbc:ID>VAT</cbc:ID>
        </cac:TaxScheme>
      </cac:PartyTaxScheme>
      <cac:PartyLegalEntity>
        <cbc:RegistrationName>Dodávateľ s.r.o.</cbc:RegistrationName>
        <cbc:CompanyID schemeID="0158">12345678</cbc:CompanyID>
      </cac:PartyLegalEntity>
    </cac:Party>
  </cac:AccountingSupplierParty>
  <cac:AccountingCustomerParty>
    <cac:Party>
      <cbc:EndpointID schemeID="0245">2020654321</cbc:EndpointID>
      <cac:PostalAddress>
        <cbc:StreetName>Dlhá 2</cbc:StreetName>
        <cbc:CityName>Košice</cbc:CityName>
        <cbc:PostalZone>04001</cbc:PostalZone>
        <cac:Country>
          <cbc:IdentificationCode>SK</cbc:IdentificationCode>
        </cac:Country>
      </cac:PostalAddress>
      <cac:PartyLegalEntity>
        <cbc:RegistrationName>Odberateľ a.s.</cbc:RegistrationName>
        <cbc:CompanyID schemeID="0158">87654321</cbc:CompanyID>
      </cac:PartyLegalEntity>
    </cac:Party>
  </cac:AccountingCustomerParty>
  <cac:Delivery>
    <cbc:ActualDeliveryDate>2027-01-05</cbc:ActualDeliveryDate>
  </cac:Delivery>
  <cac:PaymentMeans>
    <cbc:PaymentMeansCode>30</cbc:PaymentMeansCode>
    <cbc:PaymentID>20270001</cbc:PaymentID>
    <cac:PayeeFinancialAccount>
      <cbc:ID>SK3112000000198742637541</cbc:ID>
    </cac:PayeeFinancialAccount>
  </cac:PaymentMeans>
  <cac:TaxTotal>
    <cbc:TaxAmount currencyID="EUR">34.50</cbc:TaxAmount>
    <cac:TaxSubtotal>
      <cbc:TaxableAmount currencyID="EUR">150.00</cbc:TaxableAmount>
      <cbc:TaxAmount currencyID="EUR">34.50</cbc:TaxAmount>
      <cac:TaxCategory>
        <cbc:ID>S</cbc:ID>
        <cbc:Percent>23</cbc:Percent>
        <cac:TaxScheme>
          <cbc:ID>VAT</cbc:ID>
        </cac:TaxScheme>
      </cac:TaxCategory>
    </cac:TaxSubtotal>
  </cac:TaxTotal>
  <cac:LegalMonetaryTotal>
    <cbc:LineExtensionAmount currencyID="EUR">150.00</cbc:LineExtensionAmount>
    <cbc:TaxExclusiveAmount currencyID="EUR">150.00</cbc:TaxExclusiveAmount>
    <cbc:TaxInclusiveAmount currencyID="EUR">184.50</cbc:TaxInclusiveAmount>
    <cbc:AllowanceTotalAmount currencyID="EUR">0.00</cbc:AllowanceTotalAmount>
    <cbc:ChargeTotalAmount currencyID="EUR">0.00</cbc:ChargeTotalAmount>
    <cbc:PrepaidAmount currencyID="EUR">0.00</cbc:PrepaidAmount>
    <cbc:PayableRoundingAmount currencyID="EUR">0.00</cbc:PayableRoundingAmount>
    <cbc:PayableAmount currencyID="EUR">184.50</cbc:PayableAmount>
  </cac:LegalMonetaryTotal>
  <cac:InvoiceLine>
    <cbc:ID>1</cbc:ID>
    <cbc:InvoicedQuantity unitCode="HUR">10</cbc:InvoicedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">120.00</cbc:LineExtensionAmount>
    <cac:Item>
      <cbc:Name>Consulting</cbc:Name>
      <cac:ClassifiedTaxCategory>
        <cbc:ID>S</cbc:ID>
        <cbc:Percent>23</cbc:Percent>
        <cac:TaxScheme>
          <cbc:ID>VAT</cbc:ID>
        </cac:TaxScheme>
      </cac:ClassifiedTaxCategory>
    </cac:Item>
    <cac:Price>
      <cbc:PriceAmount currencyID="EUR">12.00</cbc:PriceAmount>
      <cbc:BaseQuantity unitCode="HUR">1</cbc:BaseQuantity>
    </cac:Price>
  </cac:InvoiceLine>
  <cac:InvoiceLine>
    <cbc:ID>2</cbc:ID>
    <cbc:InvoicedQuantity unitCode="C62">1</cbc:InvoicedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">30.00</cbc:LineExtensionAmount>
    <cac:Item>
      <cbc:Name>Travel</cbc:Name>
      <cac:ClassifiedTaxCategory>
        <cbc:ID>S</cbc:ID>
        <cbc:Percent>23</cbc:Percent>
        <cac:TaxScheme>
          <cbc:ID>VAT</cbc:ID>
        </cac:TaxScheme>
      </cac:ClassifiedTaxCategory>
    </cac:Item>
    <cac:Price>
      <cbc:PriceAmount currencyID="EUR">30.00</cbc:PriceAmount>
      <cbc:BaseQuantity unitCode="C62">1</cbc:BaseQuantity>
    </cac:Price>
  </cac:InvoiceLine>
</Invoice>"#;

    #[test]
    fn advance_invoices_count_from_payment_or_the_same_day_issue_date() {
        let format = super::Format::from_proto(&peppol_format()).unwrap();
        let check = |xml: &str| format.check(&super::parse(xml).unwrap(), date(2027, 1, 21));
        let change_kind = |code: &str| EXPECTED.replace(">380<", &format!(">{code}<"));
        let advance = change_kind("388");
        let same_day = check(&advance);
        assert!(same_day.can_send());
        assert_eq!(same_day.due_date, Some(date(2027, 1, 20)));
        assert!(same_day.issues.iter().any(|issue| issue.path == "cbc:IssueDate"
            && issue.severity == super::Severity::Warning));
        let with_payment = |date: &str| advance.replace(
            "<cbc:DocumentCurrencyCode>",
            &format!("<cbc:TaxPointDate>{date}</cbc:TaxPointDate><cbc:DocumentCurrencyCode>"),
        );
        assert_eq!(check(&with_payment("2027-01-05")).due_date, same_day.due_date);
        let result = check(&with_payment("2027-01-03"));
        assert!(result.can_send());
        assert_eq!(result.due_date, Some(date(2027, 1, 18)));
        assert!(result.issues.iter().any(|issue| issue.path == "cbc:TaxPointDate"
            && issue.severity == super::Severity::Warning));
    }

    #[test]
    fn corrections_follow_the_vat_country_before_the_postal_address() {
        let offers = |xml: &str| service::draft::choices(&super::parse(xml).unwrap())
            .iter().any(|(kind, _)| *kind == api::DraftKind::Correction);
        assert!(offers(EXPECTED));
        assert!(!offers(&EXPECTED.replace("SK2020123456", "CZ2020123456")));
        assert!(offers(&EXPECTED.replacen(">SK</cbc:IdentificationCode>", ">AT</cbc:IdentificationCode>", 1)));
        assert!(!offers(&EXPECTED.replace(">SK</cbc:IdentificationCode>", ">AT</cbc:IdentificationCode>")));
    }

    #[test]
    fn peppol_checks_are_delegated_but_explicit_profile_rules_still_apply() {
        let today = date(2027, 1, 10);
        let mut preset = peppol_format();
        let format = super::Format::from_proto(&preset).unwrap();
        let missing = EXPECTED.replace("<cbc:BuyerReference>PO-77</cbc:BuyerReference>", "");
        for xml in [
            missing.clone(),
            EXPECTED.replace("<cbc:RegistrationName>Odberateľ a.s.</cbc:RegistrationName>", ""),
            EXPECTED.replace(">S<", ">OTHER<"),
        ] {
            assert_ne!(xml, EXPECTED);
            assert!(format.check(&super::parse(&xml).unwrap(), today).issues.is_empty());
        }
        preset.rules.push(super::rule("cbc:BuyerReference", true, &[], api::Severity::Error));
        let customer = super::Format::from_proto(&preset).unwrap();
        assert_eq!(customer.to_proto(), preset);
        assert_eq!(super::issues(&customer, &missing, today), [
            (super::Severity::Error, "cbc:BuyerReference".to_string()),
        ]);
    }

    /// One chair returned from the invoice `EXPECTED` renders, in the order of
    /// https://docs.peppol.eu/poacc/billing/3.0/syntax/ubl-creditnote/tree/
    fn expected_credit_note() -> String {
        let parties = EXPECTED.find("  <cac:AccountingSupplierParty>").unwrap()..EXPECTED.find("  <cac:Delivery>").unwrap();
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<CreditNote xmlns="{UBL_CREDIT_NOTE}" xmlns:cac="{CAC}" xmlns:cbc="{CBC}">
  <cbc:CustomizationID>urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0</cbc:CustomizationID>
  <cbc:ProfileID>urn:fdc:peppol.eu:2017:poacc:billing:01:1.0</cbc:ProfileID>
  <cbc:ID>DB-2027-0001</cbc:ID>
  <cbc:IssueDate>2027-02-03</cbc:IssueDate>
  <cbc:CreditNoteTypeCode>381</cbc:CreditNoteTypeCode>
  <cbc:DocumentCurrencyCode>EUR</cbc:DocumentCurrencyCode>
  <cbc:BuyerReference>PO-77</cbc:BuyerReference>
  <cac:BillingReference>
    <cac:InvoiceDocumentReference>
      <cbc:ID>FA-2027-0001</cbc:ID>
      <cbc:IssueDate>2027-01-05</cbc:IssueDate>
    </cac:InvoiceDocumentReference>
  </cac:BillingReference>
{parties}  <cac:TaxTotal>
    <cbc:TaxAmount currencyID="EUR">4.60</cbc:TaxAmount>
    <cac:TaxSubtotal>
      <cbc:TaxableAmount currencyID="EUR">20.00</cbc:TaxableAmount>
      <cbc:TaxAmount currencyID="EUR">4.60</cbc:TaxAmount>
      <cac:TaxCategory>
        <cbc:ID>S</cbc:ID>
        <cbc:Percent>23</cbc:Percent>
        <cac:TaxScheme>
          <cbc:ID>VAT</cbc:ID>
        </cac:TaxScheme>
      </cac:TaxCategory>
    </cac:TaxSubtotal>
  </cac:TaxTotal>
  <cac:LegalMonetaryTotal>
    <cbc:LineExtensionAmount currencyID="EUR">20.00</cbc:LineExtensionAmount>
    <cbc:TaxExclusiveAmount currencyID="EUR">20.00</cbc:TaxExclusiveAmount>
    <cbc:TaxInclusiveAmount currencyID="EUR">24.60</cbc:TaxInclusiveAmount>
    <cbc:AllowanceTotalAmount currencyID="EUR">0.00</cbc:AllowanceTotalAmount>
    <cbc:ChargeTotalAmount currencyID="EUR">0.00</cbc:ChargeTotalAmount>
    <cbc:PrepaidAmount currencyID="EUR">0.00</cbc:PrepaidAmount>
    <cbc:PayableRoundingAmount currencyID="EUR">0.00</cbc:PayableRoundingAmount>
    <cbc:PayableAmount currencyID="EUR">24.60</cbc:PayableAmount>
  </cac:LegalMonetaryTotal>
  <cac:CreditNoteLine>
    <cbc:ID>3</cbc:ID>
    <cbc:CreditedQuantity unitCode="H87">1</cbc:CreditedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">20.00</cbc:LineExtensionAmount>
    <cac:Item>
      <cbc:Name>Stolička</cbc:Name>
      <cac:ClassifiedTaxCategory>
        <cbc:ID>S</cbc:ID>
        <cbc:Percent>23</cbc:Percent>
        <cac:TaxScheme>
          <cbc:ID>VAT</cbc:ID>
        </cac:TaxScheme>
      </cac:ClassifiedTaxCategory>
    </cac:Item>
    <cac:Price>
      <cbc:PriceAmount currencyID="EUR">20.00</cbc:PriceAmount>
      <cbc:BaseQuantity unitCode="H87">1</cbc:BaseQuantity>
    </cac:Price>
  </cac:CreditNoteLine>
</CreditNote>"#,
            parties = &EXPECTED[parties],
        )
    }

    /// Two chairs at 20.00 are added to the invoice and one of them comes back.
    /// Returns the invoice, its chairs, the credit note and the returned chair.
    async fn fill_credit_note(db: &DatabaseContext) -> [i64; 4] {
        // The invoice's VAT row is the first one in its table.
        const VAT_ROW: &str = "1";
        let invoice = fill_invoice(db, PROFILE, "2020123456").await;
        let chairs = insert(db, PROFILE, "einvoice_lines", &[
            ("Invoice", &invoice.to_string()), ("VAT row", VAT_ROW), ("Line ID", "3"), ("Item", "Stolička"),
            ("Quantity", "2"), ("Unit", "H87"), ("Unit price", "20.00"), ("Line amount", "40.00"),
        ]).await;
        type_over(db, "einvoice_vat", 1, &[("Taxable amount", "190.00"), ("Tax amount", "43.70")]).await;
        type_over(db, "einvoices", invoice, &[
            ("Line total", "190.00"), ("Tax exclusive total", "190.00"), ("Tax total", "43.70"),
            ("Tax inclusive total", "233.70"), ("Payable amount", "233.70"),
        ]).await;
        let note = insert(db, PROFILE, "einvoices", &[
            ("Number", "DB-2027-0001"), ("Issue date", "2027-02-03"), ("Type code", "381"),
            ("Seller", "1"), ("Buyer", "2"), ("Buyer reference", "PO-77"),
            ("Line total", "20.00"), ("Tax exclusive total", "20.00"), ("Tax total", "4.60"),
            ("Tax inclusive total", "24.60"), ("Payable amount", "24.60"),
            ("Discount total", "0.00"), ("Charge total", "0.00"), ("Prepaid amount", "0.00"), ("Rounding amount", "0.00"),
        ]).await;
        insert(db, PROFILE, "einvoice_references", &[
            ("Invoice", &note.to_string()), ("Original invoice", &invoice.to_string()), ("Purpose", "change"),
        ]).await;
        let vat = insert(db, PROFILE, "einvoice_vat", &[
            ("Invoice", &note.to_string()), ("VAT category", "S"), ("VAT rate", "23"),
            ("Taxable amount", "20.00"), ("Tax amount", "4.60"),
        ]).await;
        let line = insert(db, PROFILE, "einvoice_lines", &[
            ("Invoice", &note.to_string()), ("Line ID", "3"), ("Item", "Stolička"),
            ("VAT row", &vat.to_string()), ("Quantity", "1"), ("Unit", "H87"), ("Unit price", "20.00"),
            ("Price base quantity", "1"), ("Line amount", "20.00"),
        ]).await;
        [invoice, chairs, note, line]
    }

    /// Sends the record as it is now, as a user who has just checked it does.
    async fn send_current(
        db: &DatabaseContext,
        request: &api::SendDocumentRequest,
        actor: Option<uuid::Uuid>,
        today: jiff::civil::Date,
    ) -> Result<api::SendDocumentResponse, tonic::Status> {
        let (schema, channel) = service::load_channel(db, &request.profile_name, &request.channel).await?;
        let template = crate::modules::xml::service::template(db, &request.profile_name, &channel.mapping).await?;
        let (_, template) = service::select_layout(
            &mut *db.acquire().await.unwrap(), schema, &channel, request.record_id, template,
        ).await?;
        let xml = crate::modules::xml::service::export(db, &request.profile_name, &template, request.record_id).await?;
        let xml_sha256 = crate::digest::sha256_hex(xml.as_bytes());
        service::send_document(db, &api::SendDocumentRequest { xml_sha256, ..request.clone() }, actor, today).await
    }

    async fn check_for_send(db: &DatabaseContext, channel: &str, record_id: i64) {
        let check = local_gate::fixture_check(db, &api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: channel.into(), record_id,
        }, None, date(2027, 1, 10)).await.unwrap();
        assert_eq!(check.freeze_state(), RowFreezeState::Frozen, "{:?}", check.issues);
        assert!(check.can_send);
    }

    async fn locked_invoice(db: &DatabaseContext) -> i64 {
        let id = fill_invoice(db, PROFILE, "2020123456").await;
        let revision = values(db, PROFILE, "einvoices", id, &["row_revision"]).await[0].parse().unwrap();
        crate::tables_data::operations::freeze_row(db, PROFILE, "einvoices", id, revision, None, "").await.unwrap();
        id
    }

    #[sqlx::test(migrations = false)]
    async fn a_credit_note_needs_a_preceding_invoice_reference_before_send(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let (endpoint, seen) = sapi_stub(Box::new(access_point)).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        let [.., note, _] = fill_credit_note(&db).await;
        let send = api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: note, ..Default::default()
        };
        let today = date(2027, 2, 28);
        type_over(&db, "einvoice_references", 1, &[
            ("Original invoice number", ""), ("Original issue date", ""),
        ]).await;
        let refused = local_gate::fixture_check(&db, &api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: note,
        }, None, today).await.unwrap();
        assert_eq!(refused.freeze_state(), RowFreezeState::Open);
        assert_eq!(refused.issues.iter().map(|issue| issue.path.as_str()).collect::<Vec<_>>(), ["cac:BillingReference"]);
        type_over(&db, "einvoice_references", 1, &[
            ("Original invoice number", "FA-2027-0001"), ("Original issue date", "2027-01-05"),
        ]).await;
        check_for_send(&db, CHANNEL, note).await;
        let sent = send_current(&db, &send, None, today).await.unwrap();
        assert!(sent.check.unwrap().issues.is_empty());
        assert_eq!(sent.delivery.unwrap().status(), api::DeliveryStatus::Accepted);
        let request = seen.lock().unwrap().last().cloned().unwrap();
        let body: serde_json::Value = serde_json::from_str(&request.body).unwrap();
        assert_eq!(request.path, "/sapi/document/send");
        assert_eq!(body["payload"], expected_credit_note());
        assert_eq!(body["metadata"]["documentTypeId"], format!(
            "{UBL_CREDIT_NOTE}::CreditNote##urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0::2.1"
        ));
    }

    /// The invoice `EXPECTED` renders, in `profile`'s preset tables, sent by
    /// `seller` (its electronic address).
    async fn fill_invoice(db: &DatabaseContext, profile: &str, seller: &str) -> i64 {
        fill_document_in(db, profile, seller, "EUR").await
    }

    async fn fill_document_in(
        db: &DatabaseContext, profile: &str, seller: &str, currency: &str,
    ) -> i64 {
        let seller = insert_party(
            db,
            profile,
            [
                "Dodávateľ s.r.o.",
                "12345678",
                "2020123456",
                "SK2020123456",
                "Hlavná 1",
                "Bratislava",
                "81101",
                "SK",
                seller,
            ],
        )
        .await;
        let buyer = insert_party(
            db,
            profile,
            [
                "Odberateľ a.s.",
                "87654321",
                "2020654321",
                "",
                "Dlhá 2",
                "Košice",
                "04001",
                "SK",
                "2020654321",
            ],
        )
        .await;
        let (tax, gross) = if currency == "JPY" { ("35", "185") } else { ("34.50", "184.50") };
        let invoice = insert_in(
            db,
            profile,
            "einvoices",
            &[
                ("Number", "FA-2027-0001"),
                ("Currency code", if currency == "EUR" { "" } else { currency }),
                ("Issue date", "2027-01-05"),
                ("Due date", "2027-01-19"),
                ("Delivery date", "2027-01-05"),
                ("Buyer reference", "PO-77"),
                ("Seller", &seller.to_string()),
                ("Buyer", &buyer.to_string()),
                ("Line total", "150"), ("Tax exclusive total", "150"), ("Tax total", tax),
                ("Tax inclusive total", gross), ("Payable amount", gross),
                ("Discount total", "0"), ("Charge total", "0"), ("Prepaid amount", "0"), ("Rounding amount", "0"),
            ],
            currency,
        )
        .await;
        let invoice_id = invoice.to_string();
        insert(db, profile, "einvoice_accounts", &[
            ("Invoice", &invoice_id), ("Payment means", "30"), ("IBAN", "SK3112000000198742637541"),
            ("Payment ID", "20270001"),
        ]).await;
        let vat = insert_in(
            db,
            profile,
            "einvoice_vat",
            &[
                ("Invoice", &invoice_id),
                ("VAT category", "S"),
                ("VAT rate", "23"),
                ("Taxable amount", "150"), ("Tax amount", tax),
            ],
            currency,
        )
        .await;
        for line in [
            ["1", "Consulting", "10", "HUR", "12.00", "120"],
            ["2", "Travel", "1", "", "30.00", "30"],
        ] {
            insert_in(
                db,
                profile,
                "einvoice_lines",
                &[
                    ("Invoice", &invoice_id),
                    ("Line ID", line[0]),
                    ("Item", line[1]),
                    ("Quantity", line[2]),
                    ("Unit", line[3]),
                    ("Unit price", line[4]),
                    ("Price base quantity", "1"),
                    ("Line amount", line[5]),
                    ("VAT row", &vat.to_string()),
                ],
                currency,
            )
            .await;
        }
        invoice
    }

    #[sqlx::test(migrations = false)]
    async fn invoice_pickers_show_the_party_and_identify_the_invoice_on_lines_and_vat(pool: sqlx::PgPool) {
        async fn display(db: &DatabaseContext, table: &str, id: i64) -> Vec<String> {
            crate::tables_data::operations::get_table_data(
                db,
                common::proto::kompress::tables_data::GetTableDataRequest {
                    profile_name: PROFILE.into(),
                    table_name: table.into(),
                    id,
                },
            ).await.unwrap().row_display_values
        }

        let (db, _) = setup(&pool, &[]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        let buyer = values(&db, PROFILE, "einvoices", invoice, &["Buyer"]).await[0].parse().unwrap();
        assert_eq!(display(&db, "einvoice_adresar", buyer).await, ["Odberateľ a.s.", "87654321", "Košice"]);

        let line = child_ids(&db, "einvoice_lines", "Invoice", invoice).await[0];
        let vat = child_ids(&db, "einvoice_vat", "Invoice", invoice).await[0];
        let label = "FA-2027-0001 Odberateľ a.s. 2027-01-05 184.50";
        assert_eq!(display(&db, "einvoice_lines", line).await, ["Consulting", "10", "HUR", "120.00", label]);
        assert_eq!(display(&db, "einvoice_vat", vat).await, ["S", "23", "150.00", "34.50", label]);
    }

    #[sqlx::test(migrations = false)]
    async fn an_issued_party_is_a_snapshot_with_an_editable_address(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &[]).await;
        build_preset(&db).await;
        let id = fill_invoice(&db, PROFILE, "2020123456").await;
        let buyer = values(&db, PROFILE, "einvoices", id, &["Buyer"]).await[0].parse().unwrap();
        type_over(&db, "einvoice_adresar", buyer, &[("Ulica", "Nová 8")]).await;
        assert_eq!(values(&db, PROFILE, "einvoices", id, &["Buyer street"]).await, ["Dlhá 2"]);
        type_over(&db, "einvoices", id, &[("Buyer street", "Nová 8")]).await;
        assert_eq!(values(&db, PROFILE, "einvoices", id, &["Buyer street"]).await, ["Nová 8"]);
    }

    #[sqlx::test(migrations = false)]
    async fn row_currency_invoices_export_supplied_amounts_in_the_chosen_currency(pool: sqlx::PgPool) {
        use crate::modules::einvoicing::local_validation::LocalValidators;
        use crate::modules::xml::service as xml;

        let (db, writer) = setup(&pool, &[]).await;
        let profile = "chosen_currency";
        import_blueprint(&db, profile, &local_setup(), writer.actor).await;
        let template = xml::template(&db, profile, MAPPING).await.unwrap();
        for (code, totals) in [
            ("EUR", ["150.00", "34.50", "184.50"]),
            ("CZK", ["150.00", "34.50", "184.50"]),
            ("JPY", ["150", "35", "185"]),
        ] {
            let invoice = fill_document_in(&db, profile, "2020123456", code).await;
            assert_eq!(values(&db, profile, "einvoices", invoice, &TOTALS).await, totals);
            if code != "EUR" {
                let xml = xml::export(&db, profile, &template, invoice).await.unwrap();
                let format = super::Format::from_proto(&peppol_format()).unwrap();
                assert!(format.check(&super::parse(&xml).unwrap(), date(2027, 1, 5)).can_send());
                try_type_over(&db, profile, "einvoices", invoice, &[
                    ("VAT currency code", "EUR"), ("VAT in EUR", "1.25"),
                ]).await.unwrap();
            }
            let document = xml::export(&db, profile, &template, invoice).await.unwrap();
            if code == "EUR" {
                assert_eq!(document, EXPECTED);
            } else {
                assert!(document.contains("<cbc:TaxCurrencyCode>EUR</cbc:TaxCurrencyCode>"));
                assert!(document.contains(r#"<cbc:TaxAmount currencyID="EUR">1.25</cbc:TaxAmount>"#));
                assert_eq!(document.matches("<cac:TaxTotal>").count(), 2);
                let format = super::Format::from_proto(&peppol_format()).unwrap();
                assert!(format.check(&super::parse(&document).unwrap(), date(2027, 1, 5)).can_send());
            }
            assert!(document.contains(&format!("<cbc:DocumentCurrencyCode>{code}</cbc:DocumentCurrencyCode>")));
            assert_eq!(document.matches(&format!(r#"currencyID="{code}""#)).count(), EXPECTED.matches("currencyID=").count());
            assert_eq!(document.matches("currencyID=").count(), EXPECTED.matches("currencyID=").count() + usize::from(code != "EUR"));
            if std::env::var_os("KOMPRESS_PEPPOL_VALIDATORS").is_some() {
                let report = LocalValidators::load(&pool).await.validate(&document).await.expect("offline validation").to_proto();
                assert!(!report.issues.iter().any(|issue| issue.severity() == api::Severity::Error), "{code}: {report:?}");
            }
        }
    }

    #[sqlx::test(migrations = false)]
    async fn legal_information_is_exported_once_for_the_seller(pool: sqlx::PgPool) {
        use crate::modules::xml::service as xml;
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        type_over(&db, "einvoices", invoice, &[
            ("Seller legal information", "s.r.o., OR Bratislava III, oddiel Sro, vložka 123/B"),
        ]).await;
        let template = xml::template(&db, PROFILE, MAPPING).await.unwrap();
        let document = xml::export(&db, PROFILE, &template, invoice).await.unwrap();
        assert_eq!(document.matches("<cbc:CompanyLegalForm>").count(), 1);
        assert!(document.contains("oddiel Sro, vložka 123/B</cbc:CompanyLegalForm>"));
    }

    #[sqlx::test(migrations = false)]
    async fn references_repeat_and_the_supplied_prepayment_and_payable_amount_are_exported(pool: sqlx::PgPool) {
        use crate::modules::xml::service as xml;
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        type_over(&db, "einvoices", invoice, &[
            ("Prepaid amount", "24.50"), ("Payable amount", "160.00"),
        ]).await;
        for number in ["ADV-1", "ADV-2", "ADV-3"] {
            insert(&db, PROFILE, "einvoice_references", &[
                ("Invoice", &invoice.to_string()), ("Original invoice number", number), ("Purpose", "advance"),
            ]).await;
        }
        let template = xml::template(&db, PROFILE, MAPPING).await.unwrap();
        let document = xml::export(&db, PROFILE, &template, invoice).await.unwrap();
        assert_eq!(document.matches("<cac:BillingReference>").count(), 3);
        assert!(document.contains(r#"<cbc:PrepaidAmount currencyID="EUR">24.50</cbc:PrepaidAmount>"#));
        assert!(document.contains(r#"<cbc:PayableAmount currencyID="EUR">160.00</cbc:PayableAmount>"#));
        assert_eq!(values(&db, PROFILE, "einvoices", invoice, &TOTALS).await, ["150.00", "34.50", "184.50"]);
    }

    /// The document and the archive entry a delivery keeps.
    async fn kept_delivery(pool: &sqlx::PgPool, id: i64) -> (String, Option<i64>) {
        sqlx::query_as("SELECT xml, archive_id FROM einvoicing_deliveries WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    fn not_accepted(profile: &str, delivery: &api::Delivery) -> api::ReconcileDeliveryRequest {
        api::ReconcileDeliveryRequest {
            profile_name: profile.into(),
            delivery_id: delivery.id,
            document_sha256: delivery.document_sha256.clone(),
            expected_status: delivery.status,
            resolution: api::DeliveryResolution::NotAccepted.into(),
            evidence: "Provider support confirmed no submission, ticket 87".into(),
            provider_document_id: delivery.provider_document_id.clone(),
        }
    }

    /// A request the SAPI-SK stub got.
    #[derive(Clone, Debug)]
    struct Seen {
        method: String,
        path: String,
        query: String,
        headers: HashMap<String, String>,
        body: String,
    }

    async fn read_request(socket: &mut tokio::net::TcpStream) -> Option<Seen> {
        let mut request = Vec::new();
        let mut buffer = [0u8; 8192];
        let (head, body_start, length) = loop {
            let read = socket.read(&mut buffer).await.ok()?;
            if read == 0 {
                return None;
            }
            request.extend_from_slice(&buffer[..read]);
            let text = String::from_utf8_lossy(&request).to_string();
            if let Some(end) = text.find("\r\n\r\n") {
                let length = text[..end]
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .map(|value| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                break (text[..end].to_string(), end + 4, length);
            }
        };
        while request.len() < body_start + length {
            let read = socket.read(&mut buffer).await.ok()?;
            if read == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..read]);
        }
        let mut lines = head.lines();
        let mut first = lines.next()?.split(' ');
        let method = first.next()?.to_string();
        let target = first.next()?;
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        Some(Seen {
            method,
            path: path.to_string(),
            query: query.to_string(),
            headers: lines
                .filter_map(|line| line.split_once(':'))
                .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
                .collect(),
            body: String::from_utf8_lossy(&request[body_start..]).to_string(),
        })
    }

    type Answer = dyn Fn(&Seen, &[Seen]) -> (u16, String) + Send + Sync;

    /// An access point that answers every request with `answer`, given the
    /// request and those before it. Returns its base URL and what it got.
    async fn sapi_stub(answer: Box<Answer>) -> (String, Arc<Mutex<Vec<Seen>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        let answer: Arc<Answer> = Arc::from(answer);
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let log = log.clone();
                let answer = answer.clone();
                tokio::spawn(async move {
                    let Some(request) = read_request(&mut socket).await else {
                        return;
                    };
                    let (status, body) = {
                        let mut log = log.lock().unwrap();
                        let reply = answer(&request, &log);
                        log.push(request);
                        reply
                    };
                    let response = format!(
                        "HTTP/1.1 {status} Stub\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        (format!("http://{address}/sapi/"), seen)
    }

    fn sapi_error(status: u16, category: &str, code: &str, retryable: bool) -> (u16, String) {
        let body = serde_json::json!({"error": {
            "category": category,
            "code": code,
            "message": format!("{code} from the stub"),
            "retryable": retryable,
            "correlation_id": "stub",
        }});
        (status, body.to_string())
    }

    pub(in crate::modules::einvoicing) fn listed(id: &str) -> serde_json::Value {
        serde_json::json!({
            "documentId": id,
            "documentTypeId": "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2::Invoice##urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0::2.1",
            "processId": "urn:fdc:peppol.eu:2017:poacc:billing:01:1.0",
            "senderParticipantId": "0245:2020123456",
            "receiverParticipantId": "0245:2020654321",
            "creationDateTime": "2027-01-10T10:00:00Z",
        })
    }

    /// Plays a SAPI-SK access point: the sign-in checks the secret, the first
    /// inbox read refuses the token, sends answer accepted, invalid, busy,
    /// then three successes that confirm nothing; the inbox lists four
    /// documents over two pages: an invoice, a credit note, one that cannot
    /// be fetched and one addressed to another company.
    fn access_point(request: &Seen, before: &[Seen]) -> (u16, String) {
        let earlier = before
            .iter()
            .filter(|seen| seen.method == request.method && seen.path == request.path)
            .count();
        match (request.method.as_str(), request.path.as_str()) {
            ("POST", "/sapi/auth/token") => {
                let body: serde_json::Value = serde_json::from_str(&request.body).unwrap();
                assert_eq!(body["grant_type"], "client_credentials");
                if body["client_id"] != "erp" || body["client_secret"] != "secret" {
                    return sapi_error(401, "AUTH", "SAPI-AUTH-001", false);
                }
                let token = format!("token-{}", earlier + 1);
                let body = serde_json::json!({"access_token": token, "token_type": "Bearer", "expires_in": 900});
                (200, body.to_string())
            }
            ("POST", "/sapi/document/validate") => {
                (200, r#"{"valid":true,"errors":null,"warnings":[]}"#.into())
            }
            ("POST", "/sapi/document/send") => match earlier {
                0 => (
                    202,
                    r#"{"providerDocumentId":"doc_1","status":"ACCEPTED","receivedAt":"2027-01-10T10:00:00Z","timestamp":"2027-01-10T10:00:00Z"}"#.into(),
                ),
                1 => sapi_error(400, "VALIDATION", "SAPI-VAL-001", false),
                2 => sapi_error(429, "TEMPORARY", "SAPI-TMP-001", true),
                3 => (202, "taken".into()),
                4 => (202, r#"{"providerDocumentId":"doc_q","status":"QUEUED"}"#.into()),
                _ => (202, r#"{"status":"ACCEPTED"}"#.into()),
            },
            ("GET", "/sapi/document/receive") if earlier == 0 => {
                sapi_error(401, "AUTH", "SAPI-AUTH-001", false)
            }
            ("GET", "/sapi/document/receive") => {
                let page = if request.query.contains("pageToken=next") {
                    serde_json::json!({"documents": [listed("in-2"), listed("gone"), listed("in-3")]})
                } else {
                    serde_json::json!({"documents": [listed("in-1")], "nextPageToken": "next"})
                };
                (200, page.to_string())
            }
            ("GET", "/sapi/document/receive/in-1") => {
                let body = serde_json::json!({"metadata": listed("in-1"), "payload": EXPECTED, "payloadFormat": "XML"});
                (200, body.to_string())
            }
            ("GET", "/sapi/document/receive/in-2") => {
                let body = serde_json::json!({"metadata": listed("in-2"), "payload": FULL_CREDIT_NOTE, "payloadFormat": "XML"});
                (200, body.to_string())
            }
            ("GET", "/sapi/document/receive/in-3") => {
                let payload = EXPECTED.replace("2020654321", "1111111111");
                let body = serde_json::json!({"metadata": listed("in-3"), "payload": payload, "payloadFormat": "XML"});
                (200, body.to_string())
            }
            ("POST", path) if path.ends_with("/acknowledge") => {
                let id = path.split('/').rev().nth(1).unwrap();
                let body = serde_json::json!({"documentId": id, "status": "ACKNOWLEDGED", "acknowledgedDateTime": "2027-01-10T10:00:00Z"});
                (200, body.to_string())
            }
            _ => sapi_error(404, "VALIDATION", "SAPI-PROC-002", false),
        }
    }

    #[sqlx::test(migrations = false)]
    async fn channel_reports_saved_credentials_and_preserves_participant_spelling(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let mut channel = service::list_channels(&db, PROFILE).await.unwrap().remove(0);
        assert!(channel.credentials.is_empty());
        channel.endpoint = "https://sender.invalid/sapi".into();
        channel.participant_id = "9925:BE0123456789".into();
        channel.headers.insert("authorization".into(), String::new());
        channel.credentials.insert("client_id".into(), "fixture".into());
        let mut saved = service::put_channel(&db, channel).await.unwrap();
        assert_eq!(saved.headers["authorization"], "");
        assert_eq!(saved.credentials, HashMap::from([("client_id".into(), String::new())]));
        saved.participant_id.make_ascii_lowercase();
        saved.credentials.insert("client_secret".into(), "rotated".into());
        let masked = service::put_channel(&db, saved).await.unwrap();
        assert_eq!(masked.participant_id, "9925:BE0123456789");
        assert_eq!(masked.credentials.len(), 2);
        assert!(masked.credentials.values().all(String::is_empty));
        let mut connection = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let stored = storage::load_channel(&mut connection, schema, CHANNEL).await.unwrap();
        assert_eq!(stored.credentials["client_id"], "fixture");
        assert_eq!(stored.credentials["client_secret"], "rotated");
    }

    #[sqlx::test(migrations = false)]
    async fn standalone_readiness_allows_only_an_exact_native_retry(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let record_id = fill_invoice(&db, PROFILE, "2020123456").await;
        service::put_channel(&db, api::Channel {
            profile_name: PROFILE.into(), name: CHANNEL.into(), format: FORMAT.into(), mapping: MAPPING.into(),
            protocol: api::Protocol::Ipostar.into(), participant_id: "0245:2020123456".into(),
            credentials: HashMap::from([("api_key".into(), "ipk_test_fixture".into())]),
            ..Default::default()
        }).await.unwrap();
        let request = api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id, ..Default::default()
        };
        let preview = || local_gate::fixture_check(&db, &request, None, date(2027, 1, 10));
        let ready = preview().await.unwrap();
        assert!(ready.can_send && !ready.already_sent);
        assert_eq!(ready.xml, EXPECTED);
        let mut connection = db.acquire().await.unwrap();
        let schema_id = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut connection, schema_id, CHANNEL).await.unwrap();
        let digest = crate::digest::sha256_hex(ready.xml.as_bytes());
        let sources = [channel.table_id];
        let attempt = || storage::BeginDelivery {
            follows: false,
            sandbox: false,
            number: "",
            channel: &channel, layout: channel.primary_layout(), schema_id, table_id: channel.table_id, source_table_ids: &sources,
            record_id, xml: &ready.xml, document_sha256: &digest, request_sha256: &digest,
        };
        let first = storage::begin_delivery(&mut connection, attempt()).await.unwrap().unwrap();
        let pending = preview().await.unwrap();
        assert!(!pending.can_send && pending.already_sent);
        assert!(pending.issues.iter().any(|issue| issue.path == CHANNEL
            && issue.message == crate::i18n::text("server-delivery-unresolved")));
        let failed = |id| storage::FinishDelivery {
            billing: None,
            submission: None,
            id, status: storage::DeliveryStatus::Failed, http_status: 0, response: "", provider_document_id: "",
        };
        storage::finish_delivery(&db, PROFILE, None, failed(first.id)).await.unwrap();
        let retry = preview().await.unwrap();
        assert!(retry.can_send && !retry.already_sent);
        assert_eq!(
            storage::standalone_dispatch(&mut connection, schema_id, &channel, record_id, "", "changed").await.unwrap(),
            storage::StandaloneDispatch::Unresolved
        );
        let mut other = channel.clone();
        other.participant_id = "0245:1111111111".into();
        assert_eq!(
            storage::standalone_dispatch(&mut connection, schema_id, &other, record_id, "", &ready.xml).await.unwrap(),
            storage::StandaloneDispatch::Unresolved
        );
        let second = storage::begin_delivery(&mut connection, attempt()).await.unwrap().unwrap();
        assert!(second.retry);
        assert_eq!(second.key, first.key);
        storage::finish_delivery(&db, PROFILE, None, failed(second.id)).await.unwrap();
        sqlx::query("UPDATE einvoicing_deliveries SET retry_until = CURRENT_TIMESTAMP WHERE id = $1")
            .bind(second.id).execute(&mut *connection).await.unwrap();
        let expired = preview().await.unwrap();
        assert!(expired.already_sent && !expired.can_send);
        assert!(storage::begin_delivery(&mut connection, attempt()).await.unwrap().is_none());
    }

    #[sqlx::test(migrations = false)]
    async fn saved_key_follows_the_provider_until_the_route_is_used(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let mut channel = service::list_channels(&db, PROFILE).await.unwrap().remove(0);
        channel.protocol = api::Protocol::Ipostar.into();
        channel.disabled = true;
        channel.credentials.insert("api_key".into(), "ipk_test_fixture".into());
        channel = service::put_channel(&db, channel).await.unwrap();
        for (id, disabled) in [("0245:1111111111", true), ("0245:2222222222", true),
            ("0245:2222222222", false), ("0245:2222222222", true)] {
            channel.participant_id = id.into();
            channel.disabled = disabled;
            service::put_channel(&db, channel).await.unwrap();
            channel = service::list_channels(&db, PROFILE).await.unwrap().remove(0);
            assert_eq!(channel.credentials["api_key"], "");
            let (_, stored) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
            assert_eq!(stored.credentials["api_key"], "ipk_test_fixture");
        }
        channel.protocol = api::Protocol::SapiSk.into();
        channel.credentials.clear();
        channel = service::put_channel(&db, channel).await.unwrap();
        assert!(channel.credentials.is_empty());
        channel.credentials.insert("client_secret".into(), "fixture".into());
        channel = service::put_channel(&db, channel).await.unwrap();
        channel.endpoint = "https://other.invalid".into();
        channel = service::put_channel(&db, channel).await.unwrap();
        assert!(channel.credentials.is_empty());

        channel.protocol = api::Protocol::Ipostar.into();
        channel.endpoint.clear();
        service::put_channel(&db, channel.clone()).await.unwrap();
        let (schema, stored) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
        assert!(stored.credentials["api_key"].is_empty());
        sqlx::query("UPDATE einvoicing_channels SET sandbox = TRUE WHERE schema_id = $1 AND id = $2")
            .bind(schema).bind(stored.id).execute(&pool).await.unwrap();
        channel.participant_id = "0245:3333333333".into();
        assert!(service::put_channel(&db, channel).await.is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn native_setup_keeps_secrets_local_and_preserves_history_when_disabled(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let mut channel = service::put_channel(&db, api::Channel {
            profile_name: PROFILE.into(), name: CHANNEL.into(), format: FORMAT.into(), mapping: MAPPING.into(),
            protocol: api::Protocol::Ipostar.into(), disabled: true,
            credentials: HashMap::from([("api_key".into(), "ipk_test_fixture".into())]),
            ..Default::default()
        }).await.unwrap();
        assert_eq!(channel.endpoint, digital_postman::IPOSTAR_ENDPOINT);
        assert_eq!(channel.credentials["api_key"], "");
        assert!(!export_blueprint(&db, PROFILE).await.contains("ipk_test_fixture"));
        channel.disabled = false;
        assert!(service::put_channel(&db, channel.clone()).await.is_err());
        channel.participant_id = "0245:2020123456".into();
        service::put_channel(&db, channel.clone()).await.unwrap();
        let record_id = locked_invoice(&db).await;
        let mut connection = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let saved = storage::load_channel(&mut connection, schema, CHANNEL).await.unwrap();
        assert_eq!(saved.credentials["api_key"], "ipk_test_fixture");
        let digest = crate::digest::sha256_hex(EXPECTED.as_bytes());
        let sources = [saved.table_id];
        let attempt = || storage::BeginDelivery {
            follows: false,
            sandbox: false,
            number: "",
            channel: &saved, layout: saved.primary_layout(), schema_id: schema, table_id: saved.table_id, source_table_ids: &sources,
            record_id, xml: EXPECTED, document_sha256: &digest, request_sha256: &digest,
        };
        let first = storage::begin_delivery(&mut connection, attempt()).await.unwrap().unwrap();
        storage::finish_delivery(&db, PROFILE, Some(writer.actor), storage::FinishDelivery {
            billing: None,
            submission: None,
            id: first.id, status: storage::DeliveryStatus::Failed,
            http_status: 0, response: "", provider_document_id: "",
        }).await.unwrap();
        assert!(storage::begin_delivery(&mut connection, storage::BeginDelivery {
            request_sha256: "different", ..attempt()
        }).await.unwrap().is_none());
        let retry = storage::begin_delivery(&mut connection, attempt()).await.unwrap().unwrap();
        assert!(retry.retry);
        assert_eq!(first.key, retry.key);
        storage::finish_delivery(&db, PROFILE, Some(writer.actor), storage::FinishDelivery {
            billing: None,
            submission: None,
            id: retry.id, status: storage::DeliveryStatus::Submitted,
            http_status: 202, response: "", provider_document_id: "27",
        }).await.unwrap();
        drop(connection);
        channel.disabled = true;
        service::put_channel(&db, channel.clone()).await.unwrap();
        let (_, previous) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
        use crate::modules::einvoicing::postman;
        let settled = postman::apply_test_transfer(&db, PROFILE, schema, &previous, retry.id,
            digital_postman::TransferStatus::Sent, false, None, true).await.unwrap();
        assert_eq!(settled, storage::DeliveryStatus::Accepted);
        storage::settle_submission(&db, PROFILE, Some(writer.actor), retry.id, settled).await;
        let evidence = postman::evidence(&db, &api::GetDeliveryEvidenceRequest {
            profile_name: PROFILE.into(), delivery_id: retry.id,
        }).await.unwrap();
        assert!(!evidence.receipt_xml.is_empty() && !evidence.evidence_json.is_empty());
        assert_eq!(service::delivery_xml(&db, &api::GetDeliveryXmlRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), delivery_id: retry.id,
        }).await.unwrap(), EXPECTED);
        let mut connection = db.acquire().await.unwrap();
        for history in [false, true] {
            let (_, account) = storage::accounts(&mut connection, schema, history).await.unwrap().into_iter()
                .find(|(channel, _)| channel.id == previous.id).unwrap();
            assert_eq!(account.sent, history.then_some(1));
            assert_eq!(account.received, history.then_some(0));
            assert_eq!(!account.first_document.is_empty(), history);
        }
        drop(connection);
        let history = service::list_deliveries(&db, PROFILE, "", record_id).await.unwrap();
        assert_eq!(history.len(), 2);
        let newest = service::delivery_page(&db, PROFILE, "", 0, None, 1).await.unwrap();
        assert_eq!(newest, &history[..1]);
        let older = service::delivery_page(&db, PROFILE, CHANNEL, 0, Some(newest[0].id), 1).await.unwrap();
        assert_eq!(older, &history[1..]);
        assert!(service::delivery_page(&db, PROFILE, "", 0, Some(older[0].id), 1).await.unwrap().is_empty());
        assert_eq!(history[0].provider_document_id, "27");
        assert!(history[0].archive_id.is_some());
        assert!(history[1].retried && history[1].archive_id.is_none());
        let error = receive_documents(&db, writer.actor, &api::ReceiveDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(),
        }).await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-postman-disabled");
        let error = service::send_document(&db, &api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id, xml_sha256: digest.clone(),
            ..Default::default()
        }, Some(writer.actor), date(2027, 1, 10)).await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-postman-disabled");
        channel.participant_id = "0245:1111111111".into();
        assert!(service::put_channel(&db, channel).await.is_err());
        assert!(service::delete_channel(&db, PROFILE, CHANNEL).await.is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn native_inbox_checkpoints_only_settled_pages_and_keeps_provider_approval(pool: sqlx::PgPool) {
        use crate::modules::einvoicing::postman::inbox::checkpoint;
        use digital_postman::{Approval, InboxItem, Page};
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        service::put_channel(&db, api::Channel {
            profile_name: PROFILE.into(), name: CHANNEL.into(), format: FORMAT.into(), mapping: MAPPING.into(),
            protocol: api::Protocol::Ipostar.into(), participant_id: "0245:2020654321".into(),
            credentials: HashMap::from([("api_key".into(), "ipk_test_fixture".into())]),
            ..Default::default()
        }).await.unwrap();
        let mut connection = db.acquire().await.unwrap();
        let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut connection, schema, CHANNEL).await.unwrap();
        storage::keep_received(&mut connection, storage::NewReceived {
            schema_id: schema, channel_id: channel.id, actor: writer.actor, receiver: &channel.participant_id,
            provider_document_id: "73", metadata: &serde_json::json!({}), xml: EXPECTED,
        }).await.unwrap();
        drop(connection);
        let mut page = Page {
            items: vec![InboxItem {
                download_state: Default::default(),
                warnings: Some(vec![digital_postman::InvoiceWarning {
                    code: digital_postman::WarningCode::IbanChanged, message: "Verify …5671".into(),
                }]),
                received_at: Some("2026-11-27T18:00:00Z".parse().unwrap()),
                id: "73".into(), approval: Some(Some(Approval::Approved)), approval_at: None, updated_at: Some(jiff::Timestamp::now()),
            }],
            next_cursor: Some("first".into()), has_more: false,
        };
        let mut result = api::ReceiveDocumentsResponse::default();
        checkpoint(&db, schema, &channel, None, &page, None, &mut result).await.unwrap();
        assert!(result.has_more);
        sqlx::query("UPDATE e_inbox SET settled_at = CURRENT_TIMESTAMP WHERE schema_id = $1 AND channel_id = $2")
            .bind(schema).bind(channel.id).execute(&pool).await.unwrap();
        checkpoint(&db, schema, &channel, None, &page, None, &mut result).await.unwrap();
        assert!(!result.has_more);
        assert!(checkpoint(&db, schema, &channel, None, &page, None, &mut result).await.is_err());
        page.next_cursor = Some("second".into());
        page.items[0].updated_at = Some(jiff::Timestamp::UNIX_EPOCH);
        page.items[0].approval = Some(Some(Approval::Pending));
        page.items[0].warnings = Some(vec![]);
        page.items[0].received_at = None;
        checkpoint(&db, schema, &channel, Some("first"), &page, None, &mut result).await.unwrap();
        // A newer listing that leaves the approval out does not take it back.
        page.next_cursor = Some("third".into());
        page.items[0].updated_at = Some(jiff::Timestamp::now());
        page.items[0].approval = None;
        checkpoint(&db, schema, &channel, Some("second"), &page, None, &mut result).await.unwrap();
        let received = service::list_received(&db, &api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
        }).await.unwrap();
        assert_eq!(received.documents.len(), 1);
        let document = &received.documents[0];
        assert_eq!(document.received_at, "2026-11-27T18:00:00Z");
        assert_eq!(document.answer_summary.as_ref().unwrap().answer_by, "2026-12-02");
        assert_eq!(document.provider_approval(), api::ProviderApproval::Approved);
        use common::proto::kompress::common::{record_warning::Kind, provider_warning::Code};
        let Some(Kind::ProviderWarning(warning)) = &document.warnings[0].kind else { panic!() };
        assert_eq!(warning.code(), Code::IbanChanged);
        assert_eq!(warning.message, "Verify …5671");
        assert_eq!(document.record_id, None);
        assert_eq!(document.xml_sha256, crate::digest::sha256_hex(EXPECTED.as_bytes()));
    }

    fn layouts() -> Vec<api::ChannelLayout> {
        let preset: serde_json::Value = serde_json::from_str(presets::SK_EFAKTURA).unwrap();
        serde_json::from_value(preset["profile"]["einvoicing"]["channels"][0]["layouts"].clone()).unwrap()
    }

    fn outgoing_sapi_channel(endpoint: String) -> api::Channel {
        api::Channel {
            profile_name: PROFILE.into(), name: CHANNEL.into(), format: FORMAT.into(), mapping: MAPPING.into(),
            layouts: layouts(), endpoint, protocol: api::Protocol::SapiSk.into(), participant_id: "0245:2020123456".into(),
            credentials: HashMap::from([
                ("client_id".to_string(), "erp".to_string()), ("client_secret".to_string(), "secret".to_string()),
            ]),
            ..Default::default()
        }
    }

    #[sqlx::test(migrations = false)]
    async fn ambiguous_postman_check_leaves_the_invoice_open(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let record_id = fill_invoice(&db, PROFILE, "2020123456").await;
        let channel = outgoing_sapi_channel("https://sender.invalid/sapi".into());
        service::put_channel(&db, channel.clone()).await.unwrap();
        service::put_channel(&db, api::Channel { name: "Other".into(), disabled: true, ..channel }).await.unwrap();
        let (schema, saved) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
        sqlx::query("UPDATE einvoicing_channels SET disabled = FALSE WHERE schema_id = $1")
            .bind(schema).execute(&pool).await.unwrap();
        let request = api::CheckDocumentRequest { profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id };
        let check = || local_gate::fixture_check(&db, &request, Some(writer.actor), date(2027, 1, 10));
        let blocked = check().await.unwrap();
        assert!(!blocked.can_send);
        assert_eq!(blocked.freeze_state(), RowFreezeState::Open);
        assert!(blocked.issues.iter().any(|issue| issue.message == crate::i18n::text("server-postman-choose")));
        assert!(!sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM table_row_locks WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3)",
        ).bind(schema).bind(saved.table_id).bind(record_id).fetch_one(&pool).await.unwrap());
        sqlx::query("UPDATE einvoicing_channels SET disabled = TRUE WHERE schema_id = $1 AND id <> $2")
            .bind(schema).bind(saved.id).execute(&pool).await.unwrap();
        let ready = check().await.unwrap();
        assert!(ready.can_send);
        assert_eq!(ready.freeze_state(), RowFreezeState::Frozen);
    }

    #[sqlx::test(migrations = false)]
    async fn send_reserves_while_unlock_waits_for_the_source(pool: sqlx::PgPool) {
        use std::time::Duration;

        async fn waiter(pool: &sqlx::PgPool, blocker: i32) -> i32 {
            loop {
                if let Some(pid) = sqlx::query_scalar(
                    "SELECT pid FROM pg_stat_activity
                     WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))",
                ).bind(blocker).fetch_optional(pool).await.unwrap() {
                    return pid;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let (endpoint, seen) = sapi_stub(Box::new(|request, earlier| {
            if request.path == "/sapi/document/send" {
                sapi_error(422, "PROCESSING", "SAPI-PROC-005", false)
            } else {
                access_point(request, earlier)
            }
        })).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        let record_id = locked_invoice(&db).await;
        let revision = values(&db, PROFILE, "einvoices", record_id, &["row_revision"]).await[0].parse().unwrap();
        let request = api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id, ..Default::default()
        };
        // Stop Send at INSERT, after it has locked the source. Let Unlock take its snapshot.
        let mut gate = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE einvoicing_deliveries IN SHARE MODE").execute(&mut *gate).await.unwrap();
        let blocker = sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *gate).await.unwrap();
        let send = send_current(&db, &request, None, date(2027, 1, 10));
        let unlock = async {
            let sender = waiter(&pool, blocker).await;
            let release = async {
                waiter(&pool, sender).await;
                gate.commit().await.unwrap();
            };
            let unlock = crate::tables_data::unfreeze_row(&db, PROFILE, "einvoices", record_id, revision, None, "");
            tokio::join!(unlock, release).0
        };
        let (sent, unlocked) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(send, unlock)
        }).await.unwrap();
        assert_eq!(sent.unwrap().delivery.unwrap().status(), api::DeliveryStatus::Unconfirmed);
        assert_eq!(unlocked.unwrap_err().metadata().get("kompress-message-key").unwrap(), "server-invoice-waiting");
        assert_eq!(seen.lock().unwrap().iter().filter(|r| r.path == "/sapi/document/send").count(), 1);
        assert!(try_type_over(&db, PROFILE, "einvoices", record_id, &[("Note", "changed")]).await.is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn invoice_locks_follow_check_refusal_and_acceptance(pool: sqlx::PgPool) {
        use crate::tables_data::operations::row_lifecycle::unlock;

        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let (endpoint, seen) = sapi_stub(Box::new(access_point)).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        let record_id = fill_invoice(&db, PROFILE, "2020123456").await;
        let input = api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id,
        };
        let request = api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id, ..Default::default()
        };
        let actor = Some(writer.actor);
        let today = date(2027, 1, 10);
        let check = || local_gate::fixture_check(&db, &input, actor, today);
        let send = || send_current(&db, &request, actor, today);
        assert_eq!(send().await.unwrap_err().code(), tonic::Code::FailedPrecondition);
        let revision = async || values(&db, PROFILE, "einvoices", record_id, &["row_revision"]).await[0].parse().unwrap();
        let (indexer, _rx) = mpsc::channel(8);
        let retired = crate::tables_data::retire_row(
            &db, PROFILE, "einvoices", record_id, revision().await, actor, "", &indexer,
        ).await.unwrap();
        for error in [check().await.unwrap_err(), send().await.unwrap_err()] {
            assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-invoice-retired");
        }
        crate::tables_data::unretire_row(
            &db, PROFILE, "einvoices", record_id, retired.row_revision, actor, "", &indexer,
        ).await.unwrap();
        assert!(seen.lock().unwrap().is_empty());
        let (first, second) = tokio::join!(check(), check());
        for result in [first, second] {
            let checked = result.unwrap();
            assert_eq!(checked.freeze_state(), RowFreezeState::Frozen);
            assert_eq!(checked.xml, EXPECTED);
        }
        assert!(try_type_over(&db, PROFILE, "einvoice_lines", 1, &[("Item", "changed")]).await.is_err());
        assert!(try_type_over(&db, PROFILE, "einvoice_vat", 1, &[("VAT rate", "0")]).await.is_err());
        let mut connection = db.acquire().await.unwrap();
        let schema_id = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut connection, schema_id, CHANNEL).await.unwrap();
        let hash = crate::digest::sha256_hex(EXPECTED.as_bytes());
        let reservation = storage::begin_delivery(&mut connection, storage::BeginDelivery {
            follows: false,
            sandbox: false,
            number: "",
            channel: &channel, layout: channel.primary_layout(), schema_id, table_id: channel.table_id, record_id,
            xml: EXPECTED, document_sha256: &hash,
            source_table_ids: &[channel.table_id], request_sha256: "test",
        }).await.unwrap().unwrap();
        drop(connection);
        assert_eq!(check().await.unwrap().delivery_state(), RecordDelivery::Waiting);
        for apply in [false, true] {
            let error = unlock(&db, PROFILE, "einvoices", record_id, revision().await, actor, "", None, "", apply)
                .await.err().unwrap();
            assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-invoice-waiting");
        }
        storage::finish_delivery(&db, PROFILE, Some(writer.actor), storage::FinishDelivery {
            billing: None,
            submission: None,
            id: reservation.id, status: storage::DeliveryStatus::Rejected, http_status: 400,
            response: "Refused", provider_document_id: "",
        }).await.unwrap();
        assert!(try_type_over(&db, PROFILE, "einvoices", record_id, &[("Note", "fix")]).await.is_err());
        unlock(&db, PROFILE, "einvoices", record_id, revision().await, actor, "", None, "", true).await.unwrap();
        type_over(&db, "einvoices", record_id, &[("Note", "fix")]).await;
        // The only lock before Send belongs to a closed period.
        use crate::tables_data::row_locks::{self, RowLockLevel, RowLockSpec};
        let mut tx = db.begin().await.unwrap();
        row_locks::acquire_row_locks_batch_in_tx(&mut tx, schema_id, channel.table_id, &[record_id], &RowLockSpec {
            owner_module: "accounting".into(), owner_ref: "period".into(), lock_level: RowLockLevel::Frozen,
            locked_columns: Vec::new(), locked_by: actor, reason: String::new(),
        }).await.unwrap();
        tx.commit().await.unwrap();
        let reviewed = check().await.unwrap();
        assert!(reviewed.can_send);
        assert_eq!(reviewed.delivery_state(), RecordDelivery::None);
        assert!(reviewed.delivery_reason.is_empty());
        // The server stopped after saving a refusal, before releasing its lock.
        let mut connection = db.acquire().await.unwrap();
        let reservation = storage::begin_delivery(&mut connection, storage::BeginDelivery {
            follows: false,
            sandbox: false,
            number: "",
            channel: &channel, layout: channel.primary_layout(), schema_id, table_id: channel.table_id, record_id,
            xml: &reviewed.xml, document_sha256: &reviewed.xml_sha256,
            source_table_ids: &[channel.table_id], request_sha256: "test",
        }).await.unwrap().unwrap();
        let mut tx = crate::tables_data::write_transaction::begin(&db).await.unwrap();
        row_locks::release_locks_by_owner_in_tx(&mut tx, schema_id, "accounting", "period", actor).await.unwrap();
        crate::tables_data::write_transaction::commit(tx, actor).await.unwrap();
        sqlx::query("UPDATE einvoicing_deliveries SET status = 'rejected' WHERE id = $1")
            .bind(reservation.id).execute(&mut *connection).await.unwrap();
        drop(connection);
        assert_eq!(check().await.unwrap().delivery_state(), RecordDelivery::Refused);
        let status = async || values(&db, PROFILE, "einvoices", record_id, &["Status"]).await;
        assert_eq!(status().await, ["refused"]);
        unlock(&db, PROFILE, "einvoices", record_id, revision().await, actor, "", None, "", true).await.unwrap();
        assert_eq!(status().await, ["draft"]);
        type_over(&db, "einvoices", record_id, &[("Note", "fixed again")]).await;
        let checked = check().await.unwrap();
        assert_eq!(status().await, ["locked"]);
        assert!(checked.can_send);
        assert_eq!(checked.delivery_state(), RecordDelivery::None);
        // Someone changed and locked the record again after the earlier review.
        let calls = seen.lock().unwrap().len();
        let error = service::send_document(&db, &api::SendDocumentRequest {
            xml_sha256: reviewed.xml_sha256, ..request.clone()
        }, actor, today).await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-invoice-provider-changed");
        assert_eq!(seen.lock().unwrap().len(), calls);
        // The provider accepted, but the server stopped before sealing.
        let mut connection = db.acquire().await.unwrap();
        let xml = checked.xml;
        let reservation = storage::begin_delivery(&mut connection, storage::BeginDelivery {
            follows: false,
            sandbox: false,
            number: "",
            channel: &channel, layout: channel.primary_layout(), schema_id, table_id: channel.table_id, record_id,
            xml: &xml, document_sha256: &crate::digest::sha256_hex(xml.as_bytes()),
            source_table_ids: &[channel.table_id], request_sha256: "test",
        }).await.unwrap().unwrap();
        sqlx::query("UPDATE einvoicing_deliveries SET status = 'accepted' WHERE id = $1")
            .bind(reservation.id).execute(&mut *connection).await.unwrap();
        drop(connection);
        assert!(unlock(&db, PROFILE, "einvoices", record_id, revision().await, actor, "", None, "", true).await.is_err());
        let sealed = check().await.unwrap();
        assert_eq!(sealed.delivery_state(), RecordDelivery::Accepted);
        let archived: Option<i64> = sqlx::query_scalar("SELECT archive_id FROM einvoicing_deliveries WHERE id = $1")
            .bind(reservation.id).fetch_one(&pool).await.unwrap();
        assert!(archived.is_some());
        assert_eq!(sealed.freeze_state(), RowFreezeState::Sealed);
        assert!(sealed.already_sent && !sealed.can_send);
        assert!(send().await.unwrap().delivery.is_none());
        let mut connection = db.acquire().await.unwrap();
        let events = crate::tables_data::audit_events::list_row_audit_events(
            &mut connection, schema_id, channel.table_id, record_id,
        ).await.unwrap();
        drop(connection);
        assert_eq!(events.iter().filter(|e| e.event.event_kind == crate::tables_data::audit_events::RowAuditEventKind::RowSealed).count(), 1);

        let other = fill_invoice(&db, PROFILE, "2020123456").await;
        let mut tx = db.begin().await.unwrap();
        crate::tables_data::row_locks::seal_all_live_rows_in_table(
            &mut tx, schema_id, channel.table_id, "accounting", "approval", actor, "",
        ).await.unwrap();
        tx.commit().await.unwrap();
        let input = api::CheckDocumentRequest { record_id: other, ..input };
        let unavailable = service::check_with_validator(&db, &input, actor, today, None,
            async |_| crate::modules::einvoicing::local_validation::LocalCheck::Attempted(None)).await.unwrap();
        assert_eq!(unavailable.freeze_state(), RowFreezeState::Sealed);
        assert!(unavailable.can_send);
        let sealed = local_gate::fixture_check(&db, &input, actor, today).await.unwrap();
        assert_eq!(sealed.freeze_state(), RowFreezeState::Sealed);
        assert!(sealed.can_send);
        let request = api::SendDocumentRequest { record_id: other, ..request };
        let sent = send_current(&db, &request, actor, today).await.unwrap();
        assert_eq!(sent.delivery.unwrap().status(), api::DeliveryStatus::Accepted);
        assert!(send_current(&db, &request, actor, today).await.unwrap().delivery.is_none());
    }

    #[sqlx::test(migrations = false)]
    async fn the_provider_can_reject_a_missing_buyer_reference_before_dispatch(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        type_over(&db, "einvoices", invoice, &[("Buyer reference", "")]).await;
        let (endpoint, seen) = sapi_stub(Box::new(|request, earlier| {
            if request.path == "/sapi/document/validate" {
                (200, r#"{"valid":false,"errors":[{"severity":"ERROR","ruleId":"PEPPOL-EN16931-R003","message":"Missing reference"}]}"#.into())
            } else {
                access_point(request, earlier)
            }
        })).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        check_for_send(&db, CHANNEL, invoice).await;
        let result = send_current(&db, &api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: invoice,
            ..Default::default()
        }, None, date(2027, 1, 10)).await.unwrap();
        assert!(result.delivery.is_none());
        let check = result.check.unwrap();
        assert!(!check.can_send);
        assert!(check.issues.iter().any(|issue| issue.path == "SAPI PEPPOL-EN16931-R003"));
        let log = seen.lock().unwrap();
        let request = log.last().unwrap();
        assert_eq!(request.path, "/sapi/document/validate");
        assert_eq!(request.body, check.xml);
        assert!(!request.body.contains("BuyerReference") && !request.body.contains("OrderReference"));
        assert!(log.iter().all(|request| request.path != "/sapi/document/send"));
    }

    #[sqlx::test(migrations = false)]
    async fn only_provider_validation_of_the_payload_can_authorize_sapi_dispatch(pool: sqlx::PgPool) {
        const ID: &str = "7f6527e8-47d7-41db-89ba-96819284aac2";
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        let (endpoint, seen) = sapi_stub(Box::new(|request, earlier| {
            match request.path.as_str() {
                "/sapi/document/validate" => {
                    let attempt = earlier.iter().filter(|old| old.path == request.path).count();
                    match attempt {
                        0 => (200, r#"{"valid":false,"errors":[{"severity":"ERROR","ruleId":"BR-01","message":"Missing ID","location":"/Invoice"}]}"#.into()),
                        2 => (503, r#"{"valid":true}"#.into()),
                        3 => (200, r#"{"valid":null}"#.into()),
                        4 => (200, "not a report".into()),
                        5 => (200, r#"{"valid":true,"error":{"code":"SAPI-VAL-001"}}"#.into()),
                        6 => (200, serde_json::json!({"valid":true, "requestId":"x".repeat(1024 * 1024)}).to_string()),
                        _ => {
                            let warning = serde_json::json!({"severity":"WARNING","ruleId":"SK-02","message":"Review address"});
                            let mut warnings = vec![warning; 103];
                            if attempt == 1 {
                                warnings.push(serde_json::json!({"severity":"ERROR","ruleId":"SK-04","message":"Missing VAT ID"}));
                            }
                            (200, serde_json::json!({"valid":true,"requestId":"stub","warnings":warnings}).to_string())
                        }
                    }
                }
                "/sapi/document/send" => (202, serde_json::json!({"documentId": ID, "status": "ACCEPTED"}).to_string()),
                _ => access_point(request, earlier),
            }
        })).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        let send = api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: invoice,
            ..Default::default()
        };
        let today = date(2027, 1, 10);
        let preview = local_gate::fixture_check(&db, &api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: invoice,
            ..Default::default()
        }, None, today).await.unwrap();
        assert!(preview.requires_provider_validation);
        assert_eq!(preview.provider_findings_omitted, 0);
        assert!(seen.lock().unwrap().is_empty());
        for (path, omitted) in [("SAPI BR-01 /Invoice", 0), ("SAPI SK-04", 4)] {
            let result = send_current(&db, &send, None, today).await.unwrap();
            assert!(result.delivery.is_none());
            let check = result.check.unwrap();
            assert!(!check.can_send);
            assert!(check.requires_provider_validation);
            assert_eq!(check.provider_findings_omitted, omitted);
            assert!(check.issues.iter().any(|issue| issue.path == path && issue.severity() == api::Severity::Error));
        }
        for expected in [
            "server-invoice-provider-unavailable",
            "server-invoice-provider-invalid-report",
            "server-invoice-provider-invalid-report",
            "server-invoice-provider-invalid-report",
            "server-invoice-provider-unavailable",
        ] {
            let error = send_current(&db, &send, None, today).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert_eq!(error.metadata().get("kompress-message-key").unwrap(), expected);
        }
        assert!(service::list_deliveries(&db, PROFILE, CHANNEL, invoice).await.unwrap().is_empty());
        assert!(seen.lock().unwrap().iter().all(|request| request.path != "/sapi/document/send"));
        let sent = send_current(&db, &send, None, today).await.unwrap();
        assert_eq!(sent.delivery.unwrap().provider_document_id, ID);
        let check = sent.check.unwrap();
        assert!(check.can_send);
        assert!(check.requires_provider_validation);
        assert_eq!(check.provider_findings_omitted, 3);
        assert_eq!(check.issues.iter().filter(|issue| {
            issue.path == "SAPI SK-02" && issue.severity() == api::Severity::Warning
        }).count(), 100);
        let log = seen.lock().unwrap();
        let submitted: serde_json::Value = serde_json::from_str(&log.last().unwrap().body).unwrap();
        assert_eq!(log.last().unwrap().path, "/sapi/document/send");
        assert_eq!(log[log.len() - 2].path, "/sapi/document/validate");
        assert_eq!(submitted["payload"], log[log.len() - 2].body);
    }

    #[sqlx::test(migrations = false)]
    async fn changed_channel_during_validation_requires_a_fresh_send(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut channel = outgoing_sapi_channel(format!("http://{}/sapi", listener.local_addr().unwrap()));
        service::put_channel(&db, channel.clone()).await.unwrap();
        let provider = async {
            let (mut auth, _) = listener.accept().await.unwrap();
            assert_eq!(read_request(&mut auth).await.unwrap().path, "/sapi/auth/token");
            let token = r#"{"access_token":"secret","expires_in":900}"#;
            auth.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{token}", token.len()).as_bytes()).await.unwrap();
            let (mut validate, _) = listener.accept().await.unwrap();
            assert_eq!(read_request(&mut validate).await.unwrap().path, "/sapi/document/validate");
            channel.credentials.insert("client_secret".into(), "rotated".into());
            service::put_channel(&db, channel).await.unwrap();
            validate.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 14\r\nConnection: close\r\n\r\n{\"valid\":true}").await.unwrap();
        };
        let request = api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: invoice,
            ..Default::default()
        };
        check_for_send(&db, CHANNEL, invoice).await;
        let send = send_current(&db, &request, None, date(2027, 1, 10));
        let (result, _) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(send, provider)
        }).await.unwrap();
        assert_eq!(result.unwrap_err().code(), tonic::Code::Aborted);
        assert!(service::list_deliveries(&db, PROFILE, CHANNEL, invoice).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn sapi_unverified_submission_is_unconfirmed() {
        use crate::modules::einvoicing::postman::routing::Metadata;
        let (url, _) = sapi_stub(Box::new(|request, earlier| {
            if request.path == "/sapi/document/send" {
                sapi_error(422, "PROCESSING", "SAPI-PROC-005", false)
            } else {
                access_point(request, earlier)
            }
        })).await;
        let credentials = std::collections::BTreeMap::from([
            ("client_id".to_owned(), "erp".to_owned()),
            ("client_secret".to_owned(), "secret".to_owned()),
        ]);
        let metadata = Metadata::of(&super::parse(EXPECTED).unwrap(), jiff::Timestamp::now()).unwrap();
        let result = digital_postman::Provider::sapi(&url, &credentials, &Default::default())
            .send(&metadata, &metadata.submission(EXPECTED), uuid::Uuid::new_v4(),
                tokio::time::Instant::now() + std::time::Duration::from_secs(30)).await;
        assert_eq!(result.status, digital_postman::DeliveryStatus::Unconfirmed);
        assert_eq!(result.http_status, 422);
    }

    #[sqlx::test(migrations = false)]
    async fn an_interrupted_sapi_send_requires_staleness_and_verified_provider_evidence(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        service::put_channel(&db, outgoing_sapi_channel("https://sender.invalid/sapi".into())).await.unwrap();
        let record_id = locked_invoice(&db).await;
        let mut connection = db.acquire().await.unwrap();
        let schema_id = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let channel = storage::load_channel(&mut connection, schema_id, CHANNEL).await.unwrap();
        let hash = crate::digest::sha256_hex(EXPECTED.as_bytes());
        let reservation = storage::begin_delivery(&mut connection, storage::BeginDelivery {
            follows: false,
            sandbox: false,
            number: "",
            channel: &channel, layout: channel.primary_layout(), schema_id, table_id: channel.table_id, record_id,
            xml: EXPECTED, document_sha256: &hash,
            source_table_ids: &[channel.table_id], request_sha256: "test",
        }).await.unwrap().unwrap();
        drop(connection);
        let pending = service::list_deliveries(&db, PROFILE, CHANNEL, record_id).await.unwrap().remove(0);
        assert!(!pending.can_reconcile);
        let mut decision = not_accepted(PROFILE, &pending);
        assert!(service::reconcile_delivery(&db, &decision, writer.actor).await.is_err());
        sqlx::query("UPDATE einvoicing_deliveries SET created_at = CURRENT_TIMESTAMP - INTERVAL '16 minutes' WHERE id = $1")
            .bind(reservation.id).execute(&pool).await.unwrap();
        decision.resolution = api::DeliveryResolution::Accepted.into();
        decision.evidence = "Provider portal, case 45".into();
        assert!(service::reconcile_delivery(&db, &decision, writer.actor).await.is_err());
        decision.provider_document_id = "provider-45".into();
        for invalid in [
            api::ReconcileDeliveryRequest { evidence: " ".into(), ..decision.clone() },
            api::ReconcileDeliveryRequest { document_sha256: "stale".into(), ..decision.clone() },
            api::ReconcileDeliveryRequest { expected_status: api::DeliveryStatus::Failed.into(), ..decision.clone() },
            api::ReconcileDeliveryRequest { resolution: i32::MAX, ..decision.clone() },
        ] {
            assert!(service::reconcile_delivery(&db, &invalid, writer.actor).await.is_err());
        }
        let (first, second) = tokio::join!(
            service::reconcile_delivery(&db, &decision, writer.actor),
            service::reconcile_delivery(&db, &decision, writer.actor),
        );
        let accepted = first.ok().xor(second.ok()).expect("one decision");
        assert_eq!(accepted.status(), api::DeliveryStatus::Accepted);
        let checked = service::check_document(&db, &api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id,
        }, Some(writer.actor), date(2027, 1, 10)).await.unwrap();
        assert_eq!(checked.freeze_state(), RowFreezeState::Sealed);
        assert_eq!(accepted.provider_document_id, "provider-45");
        let archived = crate::modules::legal_archive::service::get_entry(
            &db, PROFILE, accepted.archive_id.unwrap(),
        ).await.unwrap();
        assert_eq!(archived.content, EXPECTED.as_bytes());
        assert_eq!(archived.archived_by, writer.actor.to_string());
        let audit = accepted.reconciliation.unwrap();
        assert_eq!(audit.previous_status(), api::DeliveryStatus::Pending);
        assert_eq!(audit.evidence, decision.evidence);
        assert_eq!(audit.decided_by, writer.actor.to_string());
        assert!(!audit.decided_at.is_empty());
        assert!(service::delete_channel(&db, PROFILE, CHANNEL).await.is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn malformed_sapi_envelopes_are_neither_stored_nor_acknowledged(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let (endpoint, seen) = sapi_stub(Box::new(|request, before| {
            let body = match request.path.as_str() {
                "/sapi/document/receive/in-1" => serde_json::json!({
                    "metadata": listed("in-1"), "payload": EXPECTED, "payloadFormat": "XML", "checksum": "bad",
                }),
                "/sapi/document/receive/in-2" => serde_json::json!({
                    "metadata": listed("in-2"), "payload": EXPECTED, "payloadFormat": "PDF",
                }),
                "/sapi/document/receive/in-3" => serde_json::json!({
                    "metadata": listed("in-3"), "payload": "<Invoice>\0</Invoice>", "payloadFormat": "XML",
                }),
                _ => return access_point(request, before),
            };
            (200, body.to_string())
        })).await;
        service::put_channel(&db, api::Channel {
            profile_name: PROFILE.into(),
            name: CHANNEL.into(),
            format: FORMAT.into(),
            mapping: MAPPING.into(),
            endpoint,
            protocol: api::Protocol::SapiSk.into(),
            credentials: HashMap::from([
                ("client_id".to_string(), "erp".to_string()),
                ("client_secret".to_string(), "secret".to_string()),
            ]),
            participant_id: "0245:2020654321".into(),
            ..Default::default()
        }).await.unwrap();
        let received = receive_documents(&db, writer.actor, &api::ReceiveDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(),
        }).await.unwrap();
        assert!(received.documents.is_empty());
        assert_eq!(received.failures.iter().map(|failure| failure.provider_document_id.as_str())
            .collect::<Vec<_>>(), ["in-1", "in-2", "gone", "in-3"]);
        assert!(seen.lock().unwrap().iter().all(|request| !request.path.ends_with("/acknowledge")));
        let page = service::list_received(&db, &api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), ..Default::default()
        }).await.unwrap();
        assert!(page.documents.is_empty());
    }

    #[sqlx::test(migrations = false)]
    async fn sapi_refresh_and_switch_collect_every_batch(pool: sqlx::PgPool) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static LISTED: AtomicUsize = AtomicUsize::new(2);
        use api::{ChannelChange as Change, WaitingPolicy as Waiting};
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let (endpoint, seen) = sapi_stub(Box::new(|request, before| {
            if request.path != "/sapi/document/receive" {
                return access_point(request, before);
            }
            if request.query.split('&').any(|pair| pair == "limit=1") {
                return (200, r#"{"documents":[]}"#.into());
            }
            let acknowledged = before.iter().filter(|item| item.path.ends_with("/acknowledge")).count();
            let page = request.query.split('&').find_map(|pair| pair.strip_prefix("pageToken="))
                .map(|value| value.parse::<usize>().unwrap()).unwrap_or(0);
            let listing = LISTED.load(Ordering::SeqCst);
            let mut body = serde_json::json!({"documents": []});
            if page == 0 && acknowledged < listing {
                body["documents"] = serde_json::json!([listed(&format!("in-{}", acknowledged + 1))]);
            }
            // A batch can end on a nonempty continuation. After acknowledging
            // it only a fresh listing can find the next invoice.
            if acknowledged + 1 < listing {
                body["nextPageToken"] = (page + 1).to_string().into();
            }
            (200, body.to_string())
        })).await;
        let mut receiver = outgoing_sapi_channel(endpoint.clone());
        receiver.participant_id = "0245:2020654321".into();
        service::put_channel(&db, receiver).await.unwrap();
        let (schema, old) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
        let request = api::ReceiveDocumentsRequest { profile_name: PROFILE.into(), channel: CHANNEL.into() };
        let first = receive_documents(&db, writer.actor, &request).await.unwrap();
        assert!(!first.has_more && first.failures.is_empty());
        assert_eq!((first.documents.len(), first.received_count), (2, 2));
        LISTED.store(3, Ordering::SeqCst);
        let mut next = outgoing_sapi_channel(endpoint);
        next.name = "Next".into();
        let selection = service::Selection {
            change: Change::Connect, target: 0, expected: vec![old.id], waiting: Waiting::Fetch,
        };
        let (indexer, _rx) = mpsc::channel(64);
        service::connect_channel(&db, next, selection, async { Ok((&indexer, writer)) }).await.unwrap();
        let kept = sqlx::query_scalar::<_, String>(
            "SELECT provider_document_id FROM e_inbox WHERE schema_id = $1 AND channel_id = $2 AND settled_at IS NOT NULL ORDER BY id",
        ).bind(schema).bind(old.id).fetch_all(&pool).await.unwrap();
        assert_eq!(kept, ["in-1", "in-2", "in-3"]);
        assert_eq!(seen.lock().unwrap().iter().filter(|item| item.path.ends_with("/acknowledge")).count(), 3);
        assert_eq!(seen.lock().unwrap().last().unwrap().path, "/sapi/document/receive");
        assert!(service::load_channel(&db, PROFILE, CHANNEL).await.unwrap().1.disabled);
    }

    #[sqlx::test(migrations = false)]
    async fn stalled_sapi_listing_keeps_the_old_postman_until_confirmed(pool: sqlx::PgPool) {
        use api::{ChannelChange as Change, WaitingPolicy as Waiting};
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let (endpoint, _) = sapi_stub(Box::new(|request, before| {
            if request.path != "/sapi/document/receive" {
                return access_point(request, before);
            }
            let token = before.len().to_string();
            (200, serde_json::json!({"documents": [], "nextPageToken": token}).to_string())
        })).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint.clone())).await.unwrap();
        let (_, old) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
        let mut next = outgoing_sapi_channel(endpoint);
        next.name = "Next".into();
        let switch = |waiting| service::Selection {
            change: Change::Connect, target: 0, expected: vec![old.id], waiting,
        };
        let (indexer, _rx) = mpsc::channel(64);
        let outcome = service::connect_channel(&db, next.clone(), switch(Waiting::Fetch), async {
            Ok((&indexer, writer))
        }).await.unwrap();
        assert!(matches!(outcome, api::put_channel_response::Outcome::InboxPending(_)));
        assert!(service::load_channel(&db, PROFILE, CHANNEL).await.unwrap().1 == old);
        let confirmed = service::connect_channel(&db, next, switch(Waiting::SwitchAnyway), async {
            panic!("Confirmed switch must not fetch again")
        }).await.unwrap();
        assert!(matches!(confirmed, api::put_channel_response::Outcome::Saved(_)));
        assert!(service::load_channel(&db, PROFILE, CHANNEL).await.unwrap().1.disabled);
    }

    /// The bundled preset speaks SAPI-SK: pick an access point, fill in its
    /// credentials and the profile's participant id, and the channel sends
    /// and receives.
    #[sqlx::test(migrations = false)]
    async fn a_sapi_sk_channel_sends_and_receives(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        let (base, seen) = sapi_stub(Box::new(|request, before| {
            if request.path == "/sapi/document/receive" && request.query.contains("pageToken=next") {
                return (200, serde_json::json!({"documents": [listed("in-2"), listed("gone"), listed("in-3"), listed("in-4")]}).to_string());
            }
            if request.path == "/sapi/document/receive/in-4" {
                let payload = EXPECTED.replace("2027-01-05", "invalid-date");
                return (200, serde_json::json!({"metadata": listed("in-4"), "payload": payload, "payloadFormat": "XML"}).to_string());
            }
            access_point(request, before)
        })).await;
        let configure = |secret: &str, participant: &str| api::Channel {
            profile_name: PROFILE.into(),
            name: CHANNEL.into(),
            format: FORMAT.into(),
            mapping: MAPPING.into(),
            endpoint: base.clone(),
            protocol: api::Protocol::SapiSk as i32,
            credentials: HashMap::from([
                ("client_id".to_string(), "erp".to_string()),
                ("client_secret".to_string(), secret.to_string()),
            ]),
            participant_id: participant.into(),
            ..Default::default()
        };

        // The preset has no saved credentials.
        let channels = service::list_channels(&db, PROFILE).await.unwrap();
        assert_eq!(channels[0].protocol, api::Protocol::SapiSk as i32);
        assert!(channels[0].credentials.is_empty());
        let error = service::test_channel(&db, PROFILE, CHANNEL)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);

        // A wrong secret is what the access point says it is.
        service::put_channel(&db, configure("wrong", "0245:2020123456"))
            .await
            .unwrap();
        let error = service::test_channel(&db, PROFILE, CHANNEL)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(
            error.message().contains("SAPI-AUTH-001"),
            "{}",
            error.message()
        );
        for bad in [
            api::Channel {
                participant_id: "SK2020123456".into(),
                ..configure("secret", "")
            },
            api::Channel {
                credentials: HashMap::from([("api_key".to_string(), "x".to_string())]),
                ..configure("secret", "")
            },
            api::Channel {
                protocol: api::Protocol::Unspecified as i32,
                ..configure("secret", "")
            },
        ] {
            let error = service::put_channel(&db, bad).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }

        // The right one signs in; the refused token is renewed once.
        let saved = service::put_channel(&db, configure("secret", "0245:2020123456"))
            .await
            .unwrap();
        assert_eq!(saved.credentials["client_secret"], "");
        let tested = service::test_channel(&db, PROFILE, CHANNEL).await.unwrap();
        assert_eq!(tested.token_seconds, 900);
        assert!(tested.inbox_readable);

        // Sending wraps the UBL with the routing read out of it.
        let send = api::SendDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            record_id: invoice,
            ..Default::default()
        };
        check_for_send(&db, CHANNEL, invoice).await;
        let delivery = send_current(&db, &send, None, date(2027, 1, 10))
            .await
            .unwrap()
            .delivery
            .unwrap();
        assert_eq!(delivery.status, api::DeliveryStatus::Accepted as i32);
        assert_eq!(delivery.http_status, 202);
        assert_eq!(delivery.provider_document_id, "doc_1");
        let validated = seen.lock().unwrap().iter()
            .find(|seen| seen.path == "/sapi/document/validate").cloned().unwrap();
        assert_eq!(validated.headers["authorization"], "Bearer token-3");
        assert_eq!(validated.headers["x-peppol-participant-id"], "0245:2020123456");
        assert_eq!(validated.headers["content-type"], "application/xml");
        assert!(!validated.headers.contains_key("idempotency-key"));
        assert_eq!(validated.body, EXPECTED);
        let sent = seen
            .lock()
            .unwrap()
            .iter()
            .find(|seen| seen.path == "/sapi/document/send")
            .cloned()
            .unwrap();
        assert_eq!(sent.headers["authorization"], "Bearer token-3");
        assert_eq!(sent.headers["x-peppol-participant-id"], "0245:2020123456");
        assert!(uuid::Uuid::parse_str(&sent.headers["idempotency-key"]).is_ok());
        let body: serde_json::Value = serde_json::from_str(&sent.body).unwrap();
        assert_eq!(body["payload"], validated.body);
        assert_eq!(body["payloadFormat"], "XML");
        assert_eq!(
            body["checksum"],
            crate::digest::sha256_hex(EXPECTED.as_bytes())
        );
        let metadata = &body["metadata"];
        assert_eq!(metadata["documentId"], "FA-2027-0001");
        assert_eq!(
            metadata["documentTypeId"],
            "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2::Invoice##urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0::2.1"
        );
        assert_eq!(
            metadata["processId"],
            "urn:fdc:peppol.eu:2017:poacc:billing:01:1.0"
        );
        assert_eq!(metadata["senderParticipantId"], "0245:2020123456");
        assert_eq!(metadata["receiverParticipantId"], "0245:2020654321");
        assert!(
            metadata["creationDateTime"]
                .as_str()
                .unwrap()
                .parse::<jiff::Timestamp>()
                .is_ok()
        );

        // Refusals: invalid is rejected, busy is worth another try.
        assert!(send_current(&db, &send, None, date(2027, 1, 10)).await.unwrap().delivery.is_none());
        let another = api::SendDocumentRequest {
            record_id: fill_invoice(&db, PROFILE, "2020123456").await,
            ..send.clone()
        };
        check_for_send(&db, CHANNEL, another.record_id).await;
        for (status, code) in [
            (api::DeliveryStatus::Rejected, "SAPI-VAL-001"),
            (api::DeliveryStatus::Failed, "SAPI-TMP-001"),
        ] {
            let delivery = send_current(&db, &another, None, date(2027, 1, 10))
                .await
                .unwrap()
                .delivery
                .unwrap();
            assert_eq!(delivery.status, status as i32, "{code}");
            assert!(delivery.response.contains(code), "{}", delivery.response);
            assert!(delivery.provider_document_id.is_empty());
            if status == api::DeliveryStatus::Failed {
                service::reconcile_delivery(&db, &not_accepted(PROFILE, &delivery), writer.actor).await.unwrap();
            }
        }

        // A success that does not say the document was taken may still have
        // taken it: unconfirmed, keeping whatever id came with it.
        for provider_document_id in ["", "doc_q", ""] {
            let delivery = send_current(&db, &another, None, date(2027, 1, 10))
                .await
                .unwrap()
                .delivery
                .unwrap();
            assert_eq!(delivery.status, api::DeliveryStatus::Unconfirmed as i32);
            assert_eq!(delivery.http_status, 202);
            assert_eq!(delivery.provider_document_id, provider_document_id);
            let before = seen.lock().unwrap().len();
            let blocked = send_current(&db, &another, None, date(2027, 1, 10)).await.unwrap();
            assert!(blocked.delivery.is_none());
            let blocked = blocked.check.unwrap();
            assert!(blocked.already_sent && !blocked.can_send);
            assert_eq!(seen.lock().unwrap().len(), before);
            service::reconcile_delivery(&db, &not_accepted(PROFILE, &delivery), writer.actor).await.unwrap();
        }

        // A document of another company is not sent for this one.
        service::put_channel(&db, configure("", "0245:1111111111"))
            .await
            .unwrap();
        let blocked = send_current(&db, &another, None, date(2027, 1, 10))
            .await
            .unwrap();
        assert!(blocked.delivery.is_none());
        let blocked = blocked.check.unwrap();
        assert!(!blocked.can_send);
        assert!(blocked.issues.iter().any(|issue| issue.path == CHANNEL
            && issue.message.contains("0245:2020123456") && issue.message.contains("0245:1111111111")));
        // From here on the channel receives for the buyer.
        service::put_channel(&db, configure("", "0245:2020654321"))
            .await
            .unwrap();

        // An earlier receive kept in-1 and stopped
        // before preparing it for review. Another receive is finishing it right now.
        let schema_id = {
            let mut connection = db.acquire().await.unwrap();
            service::require_enabled(&mut connection, PROFILE)
                .await
                .unwrap()
        };
        let channel = {
            let mut connection = db.acquire().await.unwrap();
            storage::load_channel(&mut connection, schema_id, CHANNEL)
                .await
                .unwrap()
        };
        let kept_in_1 = {
            let mut connection = db.acquire().await.unwrap();
            storage::keep_received(
                &mut connection,
                storage::NewReceived {
                    schema_id,
                    channel_id: channel.id,
                    actor: writer.actor,
                    receiver: &channel.participant_id,
                    provider_document_id: "in-1",
                    metadata: &listed("in-1"),
                    xml: EXPECTED,
                },
            )
            .await
            .unwrap();
            match storage::received_progress(&mut connection, channel.id, "in-1")
                .await
                .unwrap()
            {
                storage::Progress::Kept(id) => id,
                other => panic!("{other:?}"),
            }
        };
        let mut other_receive = db.begin().await.unwrap();
        assert!(
            storage::claim_received(&mut other_receive, schema_id, channel.id, kept_in_1)
                .await
                .unwrap()
                .is_some()
        );

        // Acknowledge durable receipts, including a misdirected invoice.
        // Leave the concurrent claim and failed download for the next poll.
        let receive = api::ReceiveDocumentsRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
        };
        let received = receive_documents(
            &db,
            writer.actor,
            &receive,
        )
        .await
        .unwrap();
        let ids = |documents: &[api::ReceivedDocument]| {
            documents
                .iter()
                .map(|document| document.provider_document_id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&received.documents), ["in-2", "in-3", "in-4"]);
        assert_eq!(received.failures.len(), 1);
        assert_eq!(received.failures[0].provider_document_id, "gone");
        assert!(received.failures[0].error.contains("SAPI-PROC-002"));
        let credit_note = &received.documents[0];
        assert!(credit_note.settled);
        assert!(credit_note.import_error.is_empty(), "{}", credit_note.import_error);
        assert!(credit_note.record_id.is_some());
        assert!(received.documents.iter().all(|document| document.archive_id.is_some()));
        let credit = service::get_received(
            &db,
            &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                id: credit_note.id,
            },
        )
        .await
        .unwrap();
        assert_eq!(credit.xml, FULL_CREDIT_NOTE);
        assert_eq!(credit.document.as_ref(), Some(credit_note));
        let misdirected = &received.documents[1];
        assert!(misdirected.settled);
        assert!(misdirected.record_id.is_none());
        let error = &misdirected.import_error;
        assert!(error.contains("0245:1111111111"), "{error}");
        let rejected = &received.documents[2];
        assert!(rejected.settled && rejected.record_id.is_none());
        assert!(!rejected.import_error.is_empty());
        let failed_import = crate::modules::legal_archive::service::get_entry(
            &db, PROFILE, rejected.archive_id.unwrap(),
        ).await.unwrap();
        assert_eq!(failed_import.content, EXPECTED.replace("2027-01-05", "invalid-date").as_bytes());
        let acknowledged = |seen: &[Seen]| {
            seen.iter()
                .filter(|seen| seen.path.ends_with("/acknowledge"))
                .map(|seen| seen.path.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            acknowledged(&seen.lock().unwrap()),
            [
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge",
                "/sapi/document/receive/in-4/acknowledge",
            ]
        );

        // A storage failure must leave the receipt unsettled and unacknowledged.
        other_receive.rollback().await.unwrap();
        sqlx::query("ALTER TABLE legal_archive ADD CONSTRAINT archive_unavailable CHECK (FALSE) NOT VALID")
            .execute(&pool).await.unwrap();
        let refused = receive_documents(
            &db,
            writer.actor,
            &receive,
        )
        .await
        .unwrap();
        assert!(refused.documents.is_empty());
        assert_eq!(refused.failures.len(), 2);
        assert_eq!(refused.failures[0].provider_document_id, "in-1");
        assert_eq!(refused.failures[1].provider_document_id, "gone");
        {
            let mut connection = db.acquire().await.unwrap();
            match storage::received_progress(&mut connection, channel.id, "in-1")
                .await
                .unwrap()
            {
                storage::Progress::Kept(id) => assert_eq!(id, kept_in_1),
                other => panic!("{other:?}"),
            }
            let archive_id: Option<i64> = sqlx::query_scalar("SELECT archive_id FROM e_inbox WHERE id = $1")
                .bind(kept_in_1).fetch_one(&mut *connection).await.unwrap();
            assert!(archive_id.is_none());
        }
        assert_eq!(
            acknowledged(&seen.lock().unwrap()),
            [
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge",
                "/sapi/document/receive/in-4/acknowledge",
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge",
                "/sapi/document/receive/in-4/acknowledge",
            ]
        );

        // The next receive archives the original without fetching it again.
        sqlx::query("ALTER TABLE legal_archive DROP CONSTRAINT archive_unavailable").execute(&pool).await.unwrap();
        let resumed = receive_documents(
            &db,
            writer.actor,
            &receive,
        )
        .await
        .unwrap();
        assert_eq!(ids(&resumed.documents), ["in-1"]);
        assert_eq!(resumed.failures.len(), 1);
        let invoice_in = &resumed.documents[0];
        assert!(invoice_in.settled);
        assert_eq!(invoice_in.document_id, "FA-2027-0001");
        assert_eq!(invoice_in.sender_participant_id, "0245:2020123456");
        assert_eq!(
            invoice_in.xml_sha256,
            crate::digest::sha256_hex(EXPECTED.as_bytes())
        );
        assert_eq!(invoice_in.xml_bytes, EXPECTED.len() as i64);
        assert!(invoice_in.import_error.is_empty(), "{}", invoice_in.import_error);
        assert!(invoice_in.record_id.is_some());
        // The invoice and the credit note are rows in the received tables. The
        // misdirected document is only kept.
        let rows: Vec<(String, i64, String)> = sqlx::query_as(
            "SELECT e.provider_document_id, k.record_id, k.error
             FROM e_inbox e JOIN xml_imports k ON k.id = e.import_id
             WHERE e.schema_id = $1 AND k.record_id IS NOT NULL ORDER BY e.provider_document_id",
        ).bind(schema_id).fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2);
        for ((provider_id, id, error), (expected, number, lines)) in rows.into_iter().zip([
            ("in-1", "FA-2027-0001", 2), ("in-2", "CN-7", 1),
        ]) {
            assert_eq!(provider_id, expected);
            assert!(error.is_empty());
            assert_eq!(values(&db, PROFILE, RECEIVED, id, &["Number"]).await, [number]);
            assert_eq!(child_ids(&db, "received_lines", "Invoice", id).await.len(), lines);
        }
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM xml_imports").fetch_one(&pool).await.unwrap();
        assert_eq!(count, 3);
        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|seen| seen.path == "/sapi/document/receive/in-1")
        );
        let archived = crate::modules::legal_archive::service::get_entry(
            &db,
            PROFILE,
            invoice_in.archive_id.unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(archived.content, EXPECTED.as_bytes());
        assert_eq!(archived.archived_by, writer.actor.to_string());
        assert_eq!(archived.retain_until, "2037-12-31");
        let source = archived.source.unwrap();
        assert_eq!(source.table_name, "e_inbox");
        assert_eq!(source.record_id, invoice_in.id);
        assert_eq!(
            acknowledged(&seen.lock().unwrap()),
            [
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge",
                "/sapi/document/receive/in-4/acknowledge",
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge",
                "/sapi/document/receive/in-4/acknowledge",
                "/sapi/document/receive/in-1/acknowledge",
                "/sapi/document/receive/in-2/acknowledge",
                "/sapi/document/receive/in-3/acknowledge",
                "/sapi/document/receive/in-4/acknowledge",
            ]
        );

        // Listed again (an acknowledgement lost on the way), nothing is kept
        // twice. It is only acknowledged again.
        let again = receive_documents(
            &db,
            writer.actor,
            &receive,
        )
        .await
        .unwrap();
        assert!(again.documents.is_empty());
        assert_eq!(again.failures.len(), 1);
        assert_eq!(acknowledged(&seen.lock().unwrap()).len(), 14);

        // The inbox comes a page at a time without the XML; one document
        // comes with it.
        let page = |page_size: i32, before_id: i64| api::ListReceivedDocumentsRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            page_size,
            before_id,
            ..Default::default()
        };
        let first = service::list_received(&db, &page(2, 0)).await.unwrap();
        assert_eq!(ids(&first.documents), ["in-4", "in-3"]);
        assert_ne!(first.next_before_id, 0);
        let second = service::list_received(&db, &page(2, first.next_before_id))
            .await
            .unwrap();
        assert_eq!(ids(&second.documents), ["in-2", "in-1"]);
        assert_eq!(second.next_before_id, 0);
        let all = service::list_received(&db, &page(0, 0)).await.unwrap();
        assert_eq!(ids(&all.documents), ["in-4", "in-3", "in-2", "in-1"]);
        assert_eq!(all.documents, [rejected.clone(), misdirected.clone(), credit_note.clone(), invoice_in.clone()]);
        assert_eq!(all.next_before_id, 0);
        let opened = service::get_received(
            &db,
            &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                id: kept_in_1,
            },
        )
        .await
        .unwrap();
        assert_eq!(opened.xml, EXPECTED);
        assert_eq!(opened.document.unwrap().provider_document_id, "in-1");
        assert!(service::delete_channel(&db, PROFILE, CHANNEL).await.is_err());
        assert!(service::put_channel(&db, configure("", "0245:1111111111")).await.is_err());
        let missing = service::get_received(
            &db,
            &api::GetReceivedDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                id: kept_in_1 + 100,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(missing.code(), tonic::Code::NotFound);

        // One token served everything after the renewal.
        let seen = seen.lock().unwrap();
        let tokens = seen
            .iter()
            .filter(|seen| seen.path == "/sapi/auth/token")
            .count();
        assert_eq!(tokens, 3);
        assert!(
            seen.iter()
                .filter(|seen| seen.path != "/sapi/auth/token")
                .skip(2)
                .all(|seen| seen.headers["authorization"] == "Bearer token-3")
        );
    }

    #[test]
    fn blueprint_channels_require_an_explicit_protocol() {
        assert!(serde_json::from_str::<crate::modules::einvoicing::blueprint::PortableChannel>(
            r#"{"name": "eFaktúra", "format": "F", "mapping": "M", "endpoint": "", "headers": ["authorization"]}"#,
        ).is_err());
        let channel: crate::modules::einvoicing::blueprint::PortableChannel =
            serde_json::from_str(
                r#"{"name": "eFaktúra", "format": "F", "mapping": "M", "endpoint": "", "headers": ["authorization"], "protocol": "sapi_sk"}"#,
            )
            .unwrap();
        assert_eq!(
            channel.protocol,
            crate::modules::einvoicing::protocol::Protocol::SapiSk
        );
        assert!(channel.participant_id.is_empty());
    }

    pub(in crate::modules::einvoicing) async fn setup_accounts(db: &DatabaseContext, currency: &str) {
        use common::proto::kompress::accounting as ledger;
        use crate::catalog::shared::cell::Cell;
        use crate::modules::accounting;

        let mut tx = db.begin().await.unwrap();
        let schema_id = crate::catalog::repo::profiles::id_by_name(&mut *tx, PROFILE).await.unwrap().unwrap();
        // The XML fixture already created this profile. A table default cannot initialize its books.
        crate::capabilities::runtime::configuration::set_accounting_currency(&mut tx, schema_id, "EUR")
            .await.unwrap();
        crate::ledgers::numeric::provision_quantity_ledger_system_table(&mut tx, schema_id, PROFILE)
            .await.unwrap();
        if currency != "EUR" {
            sqlx::query("INSERT INTO rate_sources (schema_id, foreign_currency, source_id, is_default) VALUES ($1, $2, 'ecb', TRUE)")
                .bind(schema_id).bind(currency).execute(&mut *tx).await.unwrap();
            sqlx::query(
                "INSERT INTO exchange_rate_coverage (
                    source_id, accounting_currency, foreign_currency, status,
                    verified_from_date, verified_through_date, completed_at
                 ) VALUES ('ecb', 'EUR', $1, 'complete', DATE '2027-01-01', DATE '2027-12-31', CURRENT_TIMESTAMP)",
            ).bind(currency).execute(&mut *tx).await.unwrap();
        }
        tx.commit().await.unwrap();
        crate::table_definition::post_table_definition(
            db,
            td::PostTableDefinitionRequest {
                profile_name: PROFILE.into(),
                table_name: "accounts".into(),
                columns: vec![td::ColumnDefinition {
                    name: "code".into(),
                    field_type: "account".into(),
                    ..Default::default()
                }],
                row_display_columns: vec!["code".into()],
                ..Default::default()
            },
        ).await.unwrap();
        let (indexer, _rx) = mpsc::channel(64);
        for code in ["321", "518", "343", "548"] {
            // The account catalog resolves an external text code to its stored integer id.
            let mut data = HashMap::from([("code".into(), Cell::Text(code.into()).to_proto())]);
            if code != "548" && currency != "EUR" {
                data.insert("Account currency".into(), Cell::Text(currency.into()).to_proto());
            }
            crate::tables_data::post_table_data(
                db,
                PostTableDataRequest {
                    profile_name: PROFILE.into(),
                    table_name: "accounts".into(),
                    data: common::cell_input::value_writes(data),
                },
                &indexer,
            ).await.unwrap();
        }
        accounting::configure_accounting_period(
            db.pool(),
            ledger::ConfigureAccountingPeriodRequest {
                profile_name: PROFILE.into(),
                period_start: "2027-01-01".into(),
                period_type: ledger::AccountingPeriodType::Year.into(),
                ..Default::default()
            },
        ).await.unwrap();
    }

    pub(in crate::modules::einvoicing) async fn receive_documents(
        db: &DatabaseContext, actor: uuid::Uuid, request: &api::ReceiveDocumentsRequest,
    ) -> Result<api::ReceiveDocumentsResponse, tonic::Status> {
        let (indexer, _receiver) = mpsc::channel(64);
        let writer = crate::modules::xml::Writer { actor, timezone: "Europe/Bratislava".into() };
        service::receive_documents(db, &indexer, &writer, request).await
    }

    /// An invoice with every element Peppol BIS Billing 3.0 allows, each
    /// repeating part twice.
    pub(in crate::modules::einvoicing) const FULL_INVOICE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<Invoice xmlns="urn:oasis:names:specification:ubl:schema:xsd:Invoice-2" xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2" xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2">
  <cbc:CustomizationID>urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0</cbc:CustomizationID>
  <cbc:ProfileID>urn:fdc:peppol.eu:2017:poacc:billing:01:1.0</cbc:ProfileID>
  <cbc:ID>INV-7</cbc:ID>
  <cbc:IssueDate>2027-01-10</cbc:IssueDate>
  <cbc:DueDate>2027-02-10</cbc:DueDate>
  <cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode>
  <cbc:Note>Thank you</cbc:Note>
  <cbc:TaxPointDate>2027-01-09</cbc:TaxPointDate>
  <cbc:DocumentCurrencyCode>EUR</cbc:DocumentCurrencyCode>
  <cbc:TaxCurrencyCode>CZK</cbc:TaxCurrencyCode>
  <cbc:AccountingCost>4020</cbc:AccountingCost>
  <cbc:BuyerReference>REF-1</cbc:BuyerReference>
  <cac:InvoicePeriod><cbc:StartDate>2026-12-01</cbc:StartDate><cbc:EndDate>2026-12-31</cbc:EndDate><cbc:DescriptionCode>35</cbc:DescriptionCode></cac:InvoicePeriod>
  <cac:OrderReference><cbc:ID>PO-1</cbc:ID><cbc:SalesOrderID>SO-1</cbc:SalesOrderID></cac:OrderReference>
  <cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>INV-5</cbc:ID><cbc:IssueDate>2026-11-10</cbc:IssueDate></cac:InvoiceDocumentReference></cac:BillingReference>
  <cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>INV-6</cbc:ID></cac:InvoiceDocumentReference></cac:BillingReference>
  <cac:DespatchDocumentReference><cbc:ID>DA-1</cbc:ID></cac:DespatchDocumentReference>
  <cac:ReceiptDocumentReference><cbc:ID>RA-1</cbc:ID></cac:ReceiptDocumentReference>
  <cac:OriginatorDocumentReference><cbc:ID>LOT-1</cbc:ID></cac:OriginatorDocumentReference>
  <cac:ContractDocumentReference><cbc:ID>C-1</cbc:ID></cac:ContractDocumentReference>
  <cac:AdditionalDocumentReference>
    <cbc:ID schemeID="ABZ">OBJ-1</cbc:ID>
    <cbc:DocumentTypeCode>130</cbc:DocumentTypeCode>
  </cac:AdditionalDocumentReference>
  <cac:AdditionalDocumentReference>
    <cbc:ID>TS-1</cbc:ID>
    <cbc:DocumentDescription>Timesheet</cbc:DocumentDescription>
    <cac:Attachment>
      <cbc:EmbeddedDocumentBinaryObject mimeCode="text/csv" filename="hours.csv">aG91cnMsOAo=</cbc:EmbeddedDocumentBinaryObject>
      <cac:ExternalReference><cbc:URI>https://example.com/hours.csv</cbc:URI></cac:ExternalReference>
    </cac:Attachment>
  </cac:AdditionalDocumentReference>
  <cac:ProjectReference><cbc:ID>PR-1</cbc:ID></cac:ProjectReference>
  <cac:AccountingSupplierParty>
    <cac:Party>
      <cbc:EndpointID schemeID="0245">2020123456</cbc:EndpointID>
      <cac:PartyIdentification><cbc:ID schemeID="0158">12345678</cbc:ID></cac:PartyIdentification>
      <cac:PartyIdentification><cbc:ID schemeID="SEPA">SK00ZZZ1</cbc:ID></cac:PartyIdentification>
      <cac:PartyName><cbc:Name>Seller Shop</cbc:Name></cac:PartyName>
      <cac:PostalAddress>
        <cbc:StreetName>Main 1</cbc:StreetName>
        <cbc:AdditionalStreetName>Floor 2</cbc:AdditionalStreetName>
        <cbc:CityName>Bratislava</cbc:CityName>
        <cbc:PostalZone>81101</cbc:PostalZone>
        <cbc:CountrySubentity>BA</cbc:CountrySubentity>
        <cac:AddressLine><cbc:Line>Gate B</cbc:Line></cac:AddressLine>
        <cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country>
      </cac:PostalAddress>
      <cac:PartyTaxScheme><cbc:CompanyID>SK2020123456</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
      <cac:PartyTaxScheme><cbc:CompanyID>2020123456</cbc:CompanyID><cac:TaxScheme><cbc:ID>TAX</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
      <cac:PartyLegalEntity>
        <cbc:RegistrationName>Seller s.r.o.</cbc:RegistrationName>
        <cbc:CompanyID schemeID="0158">12345678</cbc:CompanyID>
        <cbc:CompanyLegalForm>Registered in Bratislava</cbc:CompanyLegalForm>
      </cac:PartyLegalEntity>
      <cac:Contact><cbc:Name>Eva</cbc:Name><cbc:Telephone>+421900000000</cbc:Telephone><cbc:ElectronicMail>eva@seller.sk</cbc:ElectronicMail></cac:Contact>
    </cac:Party>
  </cac:AccountingSupplierParty>
  <cac:AccountingCustomerParty>
    <cac:Party>
      <cbc:EndpointID schemeID="0245">2020654321</cbc:EndpointID>
      <cac:PartyIdentification><cbc:ID schemeID="0158">87654321</cbc:ID></cac:PartyIdentification>
      <cac:PartyName><cbc:Name>Buyer Shop</cbc:Name></cac:PartyName>
      <cac:PostalAddress>
        <cbc:StreetName>Side 2</cbc:StreetName>
        <cbc:AdditionalStreetName>Hall</cbc:AdditionalStreetName>
        <cbc:CityName>Košice</cbc:CityName>
        <cbc:PostalZone>04001</cbc:PostalZone>
        <cbc:CountrySubentity>KE</cbc:CountrySubentity>
        <cac:AddressLine><cbc:Line>Dock 3</cbc:Line></cac:AddressLine>
        <cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country>
      </cac:PostalAddress>
      <cac:PartyTaxScheme><cbc:CompanyID>SK2020654321</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
      <cac:PartyLegalEntity><cbc:RegistrationName>Buyer a.s.</cbc:RegistrationName><cbc:CompanyID schemeID="0158">87654321</cbc:CompanyID></cac:PartyLegalEntity>
      <cac:Contact><cbc:Name>Jan</cbc:Name><cbc:Telephone>+421911111111</cbc:Telephone><cbc:ElectronicMail>jan@buyer.sk</cbc:ElectronicMail></cac:Contact>
    </cac:Party>
  </cac:AccountingCustomerParty>
  <cac:PayeeParty>
    <cac:PartyIdentification><cbc:ID schemeID="SEPA">SK00ZZZ2</cbc:ID></cac:PartyIdentification>
    <cac:PartyName><cbc:Name>Factor</cbc:Name></cac:PartyName>
    <cac:PartyLegalEntity><cbc:CompanyID schemeID="0158">11111111</cbc:CompanyID></cac:PartyLegalEntity>
  </cac:PayeeParty>
  <cac:TaxRepresentativeParty>
    <cac:PartyName><cbc:Name>Representative</cbc:Name></cac:PartyName>
    <cac:PostalAddress>
      <cbc:StreetName>Rep 3</cbc:StreetName>
      <cbc:AdditionalStreetName>Rear</cbc:AdditionalStreetName>
      <cbc:CityName>Žilina</cbc:CityName>
      <cbc:PostalZone>01001</cbc:PostalZone>
      <cbc:CountrySubentity>ZA</cbc:CountrySubentity>
      <cac:AddressLine><cbc:Line>Box 4</cbc:Line></cac:AddressLine>
      <cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country>
    </cac:PostalAddress>
    <cac:PartyTaxScheme><cbc:CompanyID>SK2022222222</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
  </cac:TaxRepresentativeParty>
  <cac:Delivery>
    <cbc:ActualDeliveryDate>2027-01-05</cbc:ActualDeliveryDate>
    <cac:DeliveryLocation>
      <cbc:ID schemeID="0088">5790000435975</cbc:ID>
      <cac:Address>
        <cbc:StreetName>Store 5</cbc:StreetName>
        <cbc:AdditionalStreetName>Ramp</cbc:AdditionalStreetName>
        <cbc:CityName>Nitra</cbc:CityName>
        <cbc:PostalZone>94901</cbc:PostalZone>
        <cbc:CountrySubentity>NR</cbc:CountrySubentity>
        <cac:AddressLine><cbc:Line>Door 6</cbc:Line></cac:AddressLine>
        <cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country>
      </cac:Address>
    </cac:DeliveryLocation>
    <cac:DeliveryParty><cac:PartyName><cbc:Name>Warehouse</cbc:Name></cac:PartyName></cac:DeliveryParty>
  </cac:Delivery>
  <cac:PaymentMeans>
    <cbc:PaymentMeansCode name="Credit transfer">30</cbc:PaymentMeansCode>
    <cbc:PaymentID>VS7</cbc:PaymentID>
    <cac:PayeeFinancialAccount>
      <cbc:ID>SK3112000000198742637541</cbc:ID>
      <cbc:Name>Seller account</cbc:Name>
      <cac:FinancialInstitutionBranch><cbc:ID>SUBASKBX</cbc:ID></cac:FinancialInstitutionBranch>
    </cac:PayeeFinancialAccount>
  </cac:PaymentMeans>
  <cac:PaymentMeans>
    <cbc:PaymentMeansCode>48</cbc:PaymentMeansCode>
    <cac:CardAccount><cbc:PrimaryAccountNumberID>1234</cbc:PrimaryAccountNumberID><cbc:NetworkID>VISA</cbc:NetworkID><cbc:HolderName>Jan</cbc:HolderName></cac:CardAccount>
    <cac:PaymentMandate><cbc:ID>M-1</cbc:ID><cac:PayerFinancialAccount><cbc:ID>SK0000000000000000000001</cbc:ID></cac:PayerFinancialAccount></cac:PaymentMandate>
  </cac:PaymentMeans>
  <cac:PaymentTerms><cbc:Note>30 days</cbc:Note></cac:PaymentTerms>
  <cac:AllowanceCharge>
    <cbc:ChargeIndicator>false</cbc:ChargeIndicator>
    <cbc:AllowanceChargeReasonCode>95</cbc:AllowanceChargeReasonCode>
    <cbc:AllowanceChargeReason>Discount</cbc:AllowanceChargeReason>
    <cbc:MultiplierFactorNumeric>10</cbc:MultiplierFactorNumeric>
    <cbc:Amount currencyID="EUR">10.00</cbc:Amount>
    <cbc:BaseAmount currencyID="EUR">100.00</cbc:BaseAmount>
    <cac:TaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory>
  </cac:AllowanceCharge>
  <cac:AllowanceCharge>
    <cbc:ChargeIndicator>true</cbc:ChargeIndicator>
    <cbc:AllowanceChargeReason>Freight</cbc:AllowanceChargeReason>
    <cbc:Amount currencyID="EUR">10.00</cbc:Amount>
    <cac:TaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory>
  </cac:AllowanceCharge>
  <cac:TaxTotal>
    <cbc:TaxAmount currencyID="EUR">25.30</cbc:TaxAmount>
    <cac:TaxSubtotal>
      <cbc:TaxableAmount currencyID="EUR">110.00</cbc:TaxableAmount>
      <cbc:TaxAmount currencyID="EUR">25.30</cbc:TaxAmount>
      <cac:TaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory>
    </cac:TaxSubtotal>
    <cac:TaxSubtotal>
      <cbc:TaxableAmount currencyID="EUR">0.00</cbc:TaxableAmount>
      <cbc:TaxAmount currencyID="EUR">0.00</cbc:TaxAmount>
      <cac:TaxCategory><cbc:ID>E</cbc:ID><cbc:Percent>0</cbc:Percent><cbc:TaxExemptionReasonCode>VATEX-EU-132</cbc:TaxExemptionReasonCode><cbc:TaxExemptionReason>Exempt</cbc:TaxExemptionReason><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory>
    </cac:TaxSubtotal>
  </cac:TaxTotal>
  <cac:TaxTotal><cbc:TaxAmount currencyID="CZK">632.50</cbc:TaxAmount></cac:TaxTotal>
  <cac:LegalMonetaryTotal>
    <cbc:LineExtensionAmount currencyID="EUR">110.00</cbc:LineExtensionAmount>
    <cbc:TaxExclusiveAmount currencyID="EUR">110.00</cbc:TaxExclusiveAmount>
    <cbc:TaxInclusiveAmount currencyID="EUR">135.30</cbc:TaxInclusiveAmount>
    <cbc:AllowanceTotalAmount currencyID="EUR">10.00</cbc:AllowanceTotalAmount>
    <cbc:ChargeTotalAmount currencyID="EUR">10.00</cbc:ChargeTotalAmount>
    <cbc:PrepaidAmount currencyID="EUR">5.00</cbc:PrepaidAmount>
    <cbc:PayableRoundingAmount currencyID="EUR">0.70</cbc:PayableRoundingAmount>
    <cbc:PayableAmount currencyID="EUR">131.00</cbc:PayableAmount>
  </cac:LegalMonetaryTotal>
  <cac:InvoiceLine>
    <cbc:ID>1</cbc:ID>
    <cbc:Note>First</cbc:Note>
    <cbc:InvoicedQuantity unitCode="H87">2</cbc:InvoicedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">100.00</cbc:LineExtensionAmount>
    <cbc:AccountingCost>4021</cbc:AccountingCost>
    <cac:InvoicePeriod><cbc:StartDate>2026-12-01</cbc:StartDate><cbc:EndDate>2026-12-15</cbc:EndDate></cac:InvoicePeriod>
    <cac:OrderLineReference><cbc:LineID>10</cbc:LineID></cac:OrderLineReference>
    <cac:DocumentReference><cbc:ID schemeID="ABZ">OBJ-2</cbc:ID><cbc:DocumentTypeCode>130</cbc:DocumentTypeCode></cac:DocumentReference>
    <cac:AllowanceCharge>
      <cbc:ChargeIndicator>false</cbc:ChargeIndicator>
      <cbc:AllowanceChargeReasonCode>95</cbc:AllowanceChargeReasonCode>
      <cbc:AllowanceChargeReason>Discount</cbc:AllowanceChargeReason>
      <cbc:MultiplierFactorNumeric>5</cbc:MultiplierFactorNumeric>
      <cbc:Amount currencyID="EUR">5.00</cbc:Amount>
      <cbc:BaseAmount currencyID="EUR">100.00</cbc:BaseAmount>
    </cac:AllowanceCharge>
    <cac:AllowanceCharge>
      <cbc:ChargeIndicator>true</cbc:ChargeIndicator>
      <cbc:AllowanceChargeReason>Packing</cbc:AllowanceChargeReason>
      <cbc:Amount currencyID="EUR">5.00</cbc:Amount>
    </cac:AllowanceCharge>
    <cac:Item>
      <cbc:Description>Blue chairs</cbc:Description>
      <cbc:Name>Chair</cbc:Name>
      <cac:BuyersItemIdentification><cbc:ID>B-1</cbc:ID></cac:BuyersItemIdentification>
      <cac:SellersItemIdentification><cbc:ID>S-1</cbc:ID></cac:SellersItemIdentification>
      <cac:StandardItemIdentification><cbc:ID schemeID="0160">05012345678900</cbc:ID></cac:StandardItemIdentification>
      <cac:OriginCountry><cbc:IdentificationCode>CZ</cbc:IdentificationCode></cac:OriginCountry>
      <cac:CommodityClassification><cbc:ItemClassificationCode listID="STI" listVersionID="2">9873242</cbc:ItemClassificationCode></cac:CommodityClassification>
      <cac:CommodityClassification><cbc:ItemClassificationCode listID="CV">44000000</cbc:ItemClassificationCode></cac:CommodityClassification>
      <cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:ClassifiedTaxCategory>
      <cac:AdditionalItemProperty><cbc:Name>Colour</cbc:Name><cbc:Value>Blue</cbc:Value></cac:AdditionalItemProperty>
      <cac:AdditionalItemProperty><cbc:Name>Size</cbc:Name><cbc:Value>L</cbc:Value></cac:AdditionalItemProperty>
    </cac:Item>
    <cac:Price>
      <cbc:PriceAmount currencyID="EUR">50.00</cbc:PriceAmount>
      <cbc:BaseQuantity unitCode="H87">1</cbc:BaseQuantity>
      <cac:AllowanceCharge>
        <cbc:ChargeIndicator>false</cbc:ChargeIndicator>
        <cbc:Amount currencyID="EUR">10.00</cbc:Amount>
        <cbc:BaseAmount currencyID="EUR">60.00</cbc:BaseAmount>
      </cac:AllowanceCharge>
    </cac:Price>
  </cac:InvoiceLine>
  <cac:InvoiceLine>
    <cbc:ID>2</cbc:ID>
    <cbc:InvoicedQuantity unitCode="C62">1</cbc:InvoicedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">10.00</cbc:LineExtensionAmount>
    <cac:Item>
      <cbc:Name>Delivery note</cbc:Name>
      <cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:ClassifiedTaxCategory>
    </cac:Item>
    <cac:Price><cbc:PriceAmount currencyID="EUR">10.00</cbc:PriceAmount></cac:Price>
  </cac:InvoiceLine>
</Invoice>"#;

    /// A credit note: its own element names, and the due date inside the
    /// payment instructions.
    pub(in crate::modules::einvoicing) const FULL_CREDIT_NOTE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<CreditNote xmlns="urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2" xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2" xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2">
  <cbc:CustomizationID>urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0</cbc:CustomizationID>
  <cbc:ProfileID>urn:fdc:peppol.eu:2017:poacc:billing:01:1.0</cbc:ProfileID>
  <cbc:ID>CN-7</cbc:ID>
  <cbc:IssueDate>2027-01-20</cbc:IssueDate>
  <cbc:CreditNoteTypeCode>381</cbc:CreditNoteTypeCode>
  <cbc:DocumentCurrencyCode>EUR</cbc:DocumentCurrencyCode>
  <cbc:BuyerReference>REF-1</cbc:BuyerReference>
  <cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>INV-7</cbc:ID><cbc:IssueDate>2027-01-10</cbc:IssueDate></cac:InvoiceDocumentReference></cac:BillingReference>
  <cac:AccountingSupplierParty><cac:Party>
    <cbc:EndpointID schemeID="0245">2020123456</cbc:EndpointID>
    <cac:PostalAddress><cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country></cac:PostalAddress>
    <cac:PartyLegalEntity><cbc:RegistrationName>Seller s.r.o.</cbc:RegistrationName></cac:PartyLegalEntity>
  </cac:Party></cac:AccountingSupplierParty>
  <cac:AccountingCustomerParty><cac:Party>
    <cbc:EndpointID schemeID="0245">2020654321</cbc:EndpointID>
    <cac:PostalAddress><cac:Country><cbc:IdentificationCode>SK</cbc:IdentificationCode></cac:Country></cac:PostalAddress>
    <cac:PartyLegalEntity><cbc:RegistrationName>Buyer a.s.</cbc:RegistrationName></cac:PartyLegalEntity>
  </cac:Party></cac:AccountingCustomerParty>
  <cac:PaymentMeans>
    <cbc:PaymentMeansCode>30</cbc:PaymentMeansCode>
    <cbc:PaymentDueDate>2027-02-20</cbc:PaymentDueDate>
    <cac:PayeeFinancialAccount><cbc:ID>SK3112000000198742637541</cbc:ID></cac:PayeeFinancialAccount>
  </cac:PaymentMeans>
  <cac:TaxTotal>
    <cbc:TaxAmount currencyID="EUR">2.30</cbc:TaxAmount>
    <cac:TaxSubtotal>
      <cbc:TaxableAmount currencyID="EUR">10.00</cbc:TaxableAmount>
      <cbc:TaxAmount currencyID="EUR">2.30</cbc:TaxAmount>
      <cac:TaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory>
    </cac:TaxSubtotal>
  </cac:TaxTotal>
  <cac:LegalMonetaryTotal>
    <cbc:LineExtensionAmount currencyID="EUR">10.00</cbc:LineExtensionAmount>
    <cbc:TaxExclusiveAmount currencyID="EUR">10.00</cbc:TaxExclusiveAmount>
    <cbc:TaxInclusiveAmount currencyID="EUR">12.30</cbc:TaxInclusiveAmount>
    <cbc:PayableAmount currencyID="EUR">12.30</cbc:PayableAmount>
  </cac:LegalMonetaryTotal>
  <cac:CreditNoteLine>
    <cbc:ID>1</cbc:ID>
    <cbc:CreditedQuantity unitCode="H87">1</cbc:CreditedQuantity>
    <cbc:LineExtensionAmount currencyID="EUR">10.00</cbc:LineExtensionAmount>
    <cac:Item>
      <cbc:Name>Returned chair</cbc:Name>
      <cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>23</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:ClassifiedTaxCategory>
    </cac:Item>
    <cac:Price><cbc:PriceAmount currencyID="EUR">10.00</cbc:PriceAmount></cac:Price>
  </cac:CreditNoteLine>
</CreditNote>"#;

    #[sqlx::test(migrations = false)]
    async fn enabling_the_module_only_exposes_inbox_metadata(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT definition.table_name FROM active_table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
             WHERE profile.name = $1 AND binding.owner_module = 'einvoicing'",
        ).bind(PROFILE).fetch_all(&pool).await.unwrap();
        assert_eq!(tables, ["e_inbox"]);
        assert!(crate::modules::xml::service::template(&db, PROFILE, RECEIVED_INVOICE).await.is_err());
        build_preset(&db).await;
        let template = crate::modules::xml::service::template(&db, PROFILE, RECEIVED_INVOICE).await.unwrap();
        assert_eq!(template.scopes[0].table_name, RECEIVED);
    }

    #[sqlx::test(migrations = false)]
    async fn issued_invoice_drafts_relink_vat_and_never_repeat_an_operation(pool: sqlx::PgPool) {
        use crate::auth::rbac;
        use crate::modules::xml::service as xml;
        let (db, writer) = setup(&pool, &[]).await;
        let mut preset: serde_json::Value = serde_json::from_str(&local_setup()).unwrap();
        let references = preset["tables"].as_array_mut().unwrap().iter_mut()
            .find(|table| table["name"] == "einvoice_references").unwrap();
        references["scripts"] = serde_json::json!([{
            "column": "Purpose", "enforcement": "overridable", "description": "", "script": r#"(begin "advance")"#,
        }]);
        let header = preset["tables"].as_array_mut().unwrap().iter_mut()
            .find(|table| table["name"] == "einvoices").unwrap();
        header["scripts"] = serde_json::json!([{
            "column": "Number", "enforcement": "overridable", "description": "", "script": r#"(begin "AUTO")"#,
        }]);
        import_blueprint(&db, PROFILE, &preset.to_string(), writer.actor).await;
        let attachments = crate::catalog::shared::table_resolution::resolve_visible_table(
            &pool, PROFILE, "einvoice_attachments",
        ).await.unwrap().table_definition_id;
        crate::table_definition::put_table_definition(&db, td::PutTableDefinitionRequest {
            profile_name: PROFILE.into(),
            table_name: "einvoice_attachments".into(),
            new_table_name: "issued_files".into(),
            expected_row_version: crate::catalog::repo::tables::row_revision_by_id(&pool, attachments).await.unwrap().unwrap(),
            ..Default::default()
        }).await.unwrap();
        if rbac::init_rbac(&pool).await.is_err() {
            rbac::reload(&pool).await.unwrap();
        }
        let (indexer, _rx) = mpsc::channel(64);
        let preferences = crate::tables_data::grpc::load_user_table_preferences(&db, writer.actor).await.unwrap();
        service::put_channel(&db, outgoing_sapi_channel("http://127.0.0.1:8080".into())).await.unwrap();
        let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
        let record = fill_invoice(&db, PROFILE, "2020123456").await;
        let root = record.to_string();
        let vat = insert(&db, PROFILE, "einvoice_vat", &[
            ("Invoice", &root), ("VAT category", "S"), ("VAT rate", "5"),
            ("Taxable amount", "10.00"), ("Tax amount", "0.50"),
        ]).await;
        insert(&db, PROFILE, "einvoice_lines", &[
            ("Invoice", &root), ("Line ID", "3"), ("Item", "Book"), ("Quantity", "1"),
            ("Unit price", "10.00"), ("VAT row", &vat.to_string()), ("Line amount", "10.00"),
        ]).await;
        type_over(&db, "einvoices", record, &[
            ("Line total", "160.00"), ("Tax exclusive total", "160.00"), ("Tax total", "35.00"),
            ("Tax inclusive total", "195.00"), ("Payable amount", "195.00"),
        ]).await;
        insert(&db, PROFILE, "einvoice_references", &[
            ("Invoice", &root), ("Original invoice number", "ADV-1"), ("Purpose", "advance"),
        ]).await;
        insert(&db, PROFILE, "issued_files", &[
            ("Invoice", &root), ("Document ID", "PDF"), ("File name", "info.pdf"),
            ("MIME type", "application/pdf"), ("Content", "YWJj"),
        ]).await;
        let mut tx = db.begin().await.unwrap();
        crate::tables_data::operations::row_lifecycle::freeze_for_check(
            &mut tx, PROFILE, "einvoices", record, Some(writer.actor),
        ).await.unwrap();
        let (_, template) = xml::mapping_on(&mut tx, schema, MAPPING).await.unwrap();
        let original = xml::export_template_on(&mut tx, schema, &template, record).await.unwrap().xml;
        let hash = crate::digest::sha256_hex(original.as_bytes());
        let delivery = storage::begin_delivery(&mut tx, storage::BeginDelivery {
            follows: false,
            sandbox: false,
            number: "",
            schema_id: schema, channel: &channel, layout: channel.primary_layout(), table_id: channel.table_id, record_id: record,
            xml: &original, document_sha256: &hash, source_table_ids: &[channel.table_id], request_sha256: &hash,
        }).await.unwrap().unwrap();
        tx.commit().await.unwrap();
        let request = |kind: api::DraftKind| api::CreateInvoiceDraftRequest {
            profile_name: PROFILE.into(), delivery_id: delivery.id, kind: kind.into(),
            operation_id: uuid::Uuid::new_v4().to_string(),
            ..Default::default()
        };
        let create = async |input: &api::CreateInvoiceDraftRequest| {
            service::draft::create(&db, input, writer.actor, rbac::SUPERADMIN, &preferences, &indexer).await
        };
        let credit = request(api::DraftKind::CreditNote);
        assert!(create(&credit).await.is_err());
        storage::finish_delivery(&db, PROFILE, Some(writer.actor), storage::FinishDelivery {
            billing: None,
            submission: None,
            id: delivery.id, status: storage::DeliveryStatus::Accepted, http_status: 200,
            response: "OK", provider_document_id: "issued",
        }).await.unwrap();
        let actions = service::list_deliveries(&db, PROFILE, CHANNEL, record).await.unwrap();
        assert_eq!(actions[0].draft_kinds.len(), 2);
        let first = create(&credit).await.unwrap();
        assert_eq!(create(&credit).await.unwrap(), first);
        let corrected = create(&request(api::DraftKind::Correction)).await.unwrap();
        for (draft, code, retained) in [(first.record_id, "381", 0), (corrected.record_id, "384", 1)] {
            let id = draft.to_string();
            assert_eq!(values(&db, PROFILE, "einvoices", draft, &["Status", "Type code", "Number", "Issue date"]).await,
                ["draft", code, "", ""]);
            assert_eq!(values(&db, PROFILE, "einvoices", draft, &TOTALS).await, ["160.00", "35.00", "195.00"]);
            let vats = matching_ids(&db, "einvoice_vat", "Invoice", &id).await;
            let lines = matching_ids(&db, "einvoice_lines", "Invoice", &id).await;
            assert_eq!((vats.len(), lines.len()), (2, 3));
            for line in lines {
                let target = values(&db, PROFILE, "einvoice_lines", line, &["VAT row"]).await;
                assert!(vats.contains(&target[0].parse().unwrap()));
            }
            for table in ["einvoice_accounts", "issued_files"] {
                assert_eq!(matching_ids(&db, table, "Invoice", &id).await.len(), retained);
            }
            let refs = matching_ids(&db, "einvoice_references", "Invoice", &id).await;
            assert_eq!(refs.len(), retained + 1);
            let change = values(&db, PROFILE, "einvoice_references", *refs.last().unwrap(),
                &["Purpose", "Original invoice", "Original invoice number", "Original issue date"]).await;
            assert_eq!(change, ["change", root.as_str(), "FA-2027-0001", "2027-01-05"]);
            if retained == 1 {
                assert_eq!(values(&db, PROFILE, "einvoice_references", refs[0], &["Purpose"]).await, ["advance"]);
            }
        }
    }

    #[sqlx::test(migrations = false)]
    #[serial_test::serial]
    async fn distinct_deliveries_warn_on_both_live_records_and_leave_ambiguous_originals_empty(pool: sqlx::PgPool) {
        use common::proto::kompress::common::record_warning::Kind;
        use common::proto::kompress::tables_data::DeleteTableDataRequest;
        use crate::auth::rbac;
        use crate::tables_data::{operations::row_batch::RowBatch, read_source_record, row_locks};
        use serde_json::json;

        let (db, writer) = setup(&pool, &[]).await;
        build_preset(&db).await;
        if rbac::init_rbac(&pool).await.is_err() {
            rbac::reload(&pool).await.unwrap();
        }
        let (endpoint, seen) = sapi_stub(Box::new(|request, before| {
            let payload = match request.path.as_str() {
                "/sapi/document/receive" => return (200, json!({"documents": [
                    listed("a"), listed("b"), listed("other"), listed("credit"), listed("credit2"), listed("correction")
                ]}).to_string()),
                "/sapi/document/receive/a" | "/sapi/document/receive/b" => FULL_INVOICE.to_owned(),
                "/sapi/document/receive/other" => FULL_INVOICE.replace("2020123456", "2020111111"),
                "/sapi/document/receive/credit" => FULL_CREDIT_NOTE.to_owned(),
                "/sapi/document/receive/credit2" => FULL_CREDIT_NOTE.replace("CN-7", " cn-7 ").replace("2027-01-20", "2027-02-01"),
                "/sapi/document/receive/correction" => FULL_INVOICE.replace("INV-7", "FIX-7").replace("INV-5", "INV-7")
                    .replace("<cbc:InvoiceTypeCode>380", "<cbc:InvoiceTypeCode>384"),
                _ => return access_point(request, before),
            };
            let id = request.path.rsplit('/').next().unwrap();
            let mut metadata = listed(id);
            if id == "other" {
                metadata["senderParticipantId"] = "0245:2020111111".into();
            }
            (200, json!({"metadata": metadata, "payload": payload, "payloadFormat": "XML"}).to_string())
        })).await;
        service::put_channel(&db, api::Channel {
            participant_id: "0245:2020654321".into(), ..outgoing_sapi_channel(endpoint)
        }).await.unwrap();
        let request = api::ReceiveDocumentsRequest { profile_name: PROFILE.into(), channel: CHANNEL.into() };
        let first = receive_documents(&db, writer.actor, &request).await.unwrap();
        assert!(first.failures.is_empty(), "{:?}", first.failures);
        assert_eq!(first.documents.len(), 6);
        let again = receive_documents(&db, writer.actor, &request).await.unwrap();
        assert!(again.documents.is_empty() && again.failures.is_empty());
        assert_eq!(seen.lock().unwrap().iter().filter(|r| r.path.ends_with("/acknowledge")).count(), 12);
        let page = async |size| {
            let mut result = service::list_received(&db, &api::ListReceivedDocumentsRequest {
                profile_name: PROFILE.into(), channel: CHANNEL.into(), page_size: size, ..Default::default()
            }).await.unwrap();
            storage::report_links(&db, rbac::SUPERADMIN, &mut result.documents).await.unwrap();
            result.documents.reverse();
            result.documents
        };
        let docs = page(0).await;
        assert_eq!(docs.len(), 6);
        for doc in &docs {
            assert!(doc.settled && doc.import_error.is_empty(), "{doc:?}");
            assert!(doc.record_id.is_some() && doc.archive_id.is_some());
        }
        assert_eq!(docs[0].xml_sha256, docs[1].xml_sha256);
        assert_ne!(docs[3].xml_sha256, docs[4].xml_sha256);
        for (a, b) in [(0, 1), (1, 0), (3, 4), (4, 3)] {
            let (doc, other) = (&docs[a], &docs[b]);
            assert_ne!(doc.record_id, other.record_id);
            assert_ne!(doc.archive_id, other.archive_id);
            assert_eq!(doc.warnings.len(), 1);
            let Kind::SimilarDocument(warning) = doc.warnings[0].kind.as_ref().unwrap() else { panic!() };
            assert_eq!(Some(warning.record_id), other.record_id);
            assert_eq!(warning.table_name, RECEIVED);
            assert_eq!(warning.received_at.as_ref(), Some(&other.received_at));
            let total = warning.total.as_ref().unwrap();
            assert_eq!(total.currency, "EUR");
            assert_eq!(total.amount, if a < 2 { "135.30" } else { "12.30" });
        }
        assert!(docs[2].warnings.is_empty() && docs[5].warnings.is_empty());
        // The other credit note is outside the visible page.
        assert_eq!(page(2).await[0].warnings, docs[4].warnings);
        for doc in &docs[3..] {
            let miss = doc.unfilled_links.iter().find(|link| {
                link.link_column == "Original" && link.reason() == xml_api::XmlLinkMiss::Several
            }).unwrap();
            assert_eq!(values(&db, PROFILE, "received_references", miss.row_id, &["Original"]).await, [""]);
        }
        // The invoice owns its details. Delete descendants before their owners.
        let (indexer, _receiver) = mpsc::channel(64);
        let options = crate::capabilities::RowOptions::new(Default::default(), vec![]);
        let mut batch = RowBatch::begin(&pool, &indexer, options).await.unwrap();
        let invoice = crate::catalog::shared::table_resolution::resolve_visible_table(
            batch.connection(), PROFILE, RECEIVED,
        ).await.unwrap();
        let mut pending = vec![(invoice.table_definition_id, vec![docs[1].record_id.unwrap()])];
        let mut groups = Vec::new();
        while let Some((table, ids)) = pending.pop() {
            pending.extend(row_locks::lock_owned_children(batch.connection(), invoice.schema_id, table, &ids).await.unwrap());
            groups.push((table, ids));
        }
        for (table, ids) in groups.into_iter().rev() {
            let name = crate::catalog::repo::tables::name_by_id(batch.connection(), table).await.unwrap().unwrap();
            for record_id in ids {
                let row = read_source_record(batch.connection(), table, record_id, &[]).await.unwrap();
                batch.delete(DeleteTableDataRequest {
                    profile_name: PROFILE.into(), table_name: name.clone(), record_id, expected_revision: row.revision,
                }, writer.actor).await.unwrap();
            }
        }
        batch.commit().await.unwrap();
        let after = page(0).await;
        assert!(after[0].warnings.is_empty());
        assert!(after[1].record_id.is_none() && after[1].warnings.is_empty());
        assert_eq!(after[3].warnings, docs[3].warnings);
    }

    #[sqlx::test(migrations = false)]
    async fn retry_uses_one_archive_and_matches_only_existing_parties(pool: sqlx::PgPool) {
        archived_receipt(pool, presets::SK_EFAKTURA, false).await;
    }

    #[sqlx::test(migrations = false)]
    async fn warehouse_archives_receipts_and_links_credit_notes_without_contacts(pool: sqlx::PgPool) {
        archived_receipt(pool, presets::warehouse_preset(), true).await;
    }

    async fn archived_receipt(pool: sqlx::PgPool, preset: &str, warehouse: bool) {
        use crate::modules::einvoicing::postman::inbox::import_again;
        let (db, writer) = setup(&pool, &[]).await;
        import_blueprint(&db, "global", preset, writer.actor).await;
        if crate::auth::rbac::init_rbac(&pool).await.is_err() {
            crate::auth::rbac::reload(&pool).await.unwrap();
        }
        let mut account = outgoing_sapi_channel("http://127.0.0.1:8080".into());
        account.profile_name = "global".into();
        account.participant_id = "0245:2020654321".into();
        service::put_channel(&db, account).await.unwrap();
        let (schema, channel) = service::load_channel(&db, "global", CHANNEL).await.unwrap();
        let contact = if warehouse {
            None
        } else {
            Some(insert(&db, "global", "einvoice_adresar", &[
                ("Electronic address", "2020123456"), ("Electronic address scheme", "0245"),
            ]).await)
        };
        let (indexer, _rx) = mpsc::channel(64);
        let receipt = async |provider_id: &str, xml: &str| {
            let mut tx = db.begin().await.unwrap();
            storage::keep_received(&mut tx, storage::NewReceived {
                schema_id: schema, channel_id: channel.id, provider_document_id: provider_id,
                actor: writer.actor, receiver: &channel.participant_id, metadata: &serde_json::json!({}), xml,
            }).await.unwrap();
            let storage::Progress::Kept(id) = storage::received_progress(&mut tx, channel.id, provider_id).await.unwrap()
                else { panic!("expected a new receipt") };
            let claimed = storage::claim_received(&mut tx, schema, channel.id, id).await.unwrap().unwrap();
            let archive_id = archive::store_received(&mut tx, schema, &channel, id, &claimed, Some(writer.actor)).await.unwrap();
            storage::settle_received(&mut tx, storage::Settled {
                schema_id: schema, channel_id: channel.id, id, import_id: None, import_error: "failed", archive_id,
            }).await.unwrap();
            tx.commit().await.unwrap();
            (api::GetReceivedDocumentRequest { profile_name: "global".into(), channel: CHANNEL.into(), id }, archive_id)
        };
        let (target, archive) = receipt("inv", FULL_INVOICE).await;
        let retry = || import_again(&db, &indexer, &writer, &target);
        let (first, second) = tokio::join!(retry(), retry());
        assert_ne!(first.is_ok(), second.is_ok(), "{first:?} {second:?}");
        let mut invoice = first.or(second).unwrap();
        assert_eq!(invoice.archive_id, Some(archive));
        let id = invoice.record_id.unwrap();
        storage::report_links(&db, crate::auth::rbac::SUPERADMIN, std::slice::from_mut(&mut invoice)).await.unwrap();
        if let Some(seller) = contact {
            let linked = values(&db, "global", RECEIVED, id, &["Seller", "Buyer"]).await;
            assert_eq!(linked, [seller.to_string(), String::new()]);
            assert!(invoice.unfilled_links.iter().any(|link| link.link_column == "Buyer"));
        } else {
            assert!(!invoice.unfilled_links.iter().any(|link| matches!(link.link_column.as_str(), "Seller" | "Buyer")));
            assert_eq!(values(&db, "global", RECEIVED, id, &[
                "Seller name", "Seller electronic address", "Buyer vat id", "Payee name",
            ]).await, ["Seller s.r.o.", "2020123456", "SK2020654321", "Factor"]);
            assert_eq!(child_ids(&db, "received_accounts", "Invoice", id).await.len(), 2);
        }
        let (credit, _) = receipt("credit", FULL_CREDIT_NOTE).await;
        let credit = import_again(&db, &indexer, &writer, &credit).await.unwrap().record_id.unwrap();
        let refs = matching_ids(&db, "received_references", "Invoice", &credit.to_string()).await;
        assert_eq!(refs.len(), 1);
        assert_eq!(values(&db, "global", "received_references", refs[0], &["Original"]).await, [id.to_string()]);
        if warehouse {
            assert!(!crate::catalog::shared::table_data_state::table_has_rows(&pool, "global", "adresar").await.unwrap());
            assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM company_directory WHERE schema_id = $1")
                .bind(schema).fetch_one(&pool).await.unwrap(), 0);
            return;
        }
        // Reproduce the old preset, then remove its group through table settings.
        let table = crate::catalog::repo::tables::id_in_schema(&pool, schema, RECEIVED).await.unwrap().unwrap();
        let set_groups = async |unique_groups: Vec<td::UniqueGroup>| {
            crate::table_definition::set_table_unique_groups(&db, td::SetTableUniqueGroupsRequest {
                profile_name: "global".into(), table_name: RECEIVED.into(), unique_groups,
                expected_row_version: crate::catalog::repo::tables::row_revision_by_id(&pool, table).await.unwrap().unwrap(),
            }).await.unwrap();
        };
        set_groups(vec![td::UniqueGroup {
            columns: ["Seller electronic address scheme", "Seller electronic address", "Number", "Issue date"]
                .into_iter().map(str::to_owned).collect(),
        }]).await;
        let (refused, original) = receipt("second", FULL_INVOICE).await;
        let blocked = import_again(&db, &indexer, &writer, &refused).await.unwrap();
        assert!(blocked.record_id.is_none() && !blocked.import_error.is_empty());
        set_groups(vec![]).await;
        let result = import_again(&db, &indexer, &writer, &refused).await.unwrap();
        assert!(result.import_error.is_empty());
        assert_ne!(result.record_id.unwrap(), id);
        assert_eq!(result.archive_id, Some(original));
        let error = import_again(&db, &indexer, &writer, &refused).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::AlreadyExists);
        assert_eq!(error.message(), crate::i18n::text("server-receipt-imported"));
        let (wrong, _) = receipt("wrong", &FULL_INVOICE.replace("2020654321", "1111111111")).await;
        assert!(import_again(&db, &indexer, &writer, &wrong).await.is_err());
    }

    /// Every value of a full invoice and of a credit note lands in the
    /// received tables, and a currency that disagrees is noted.
    #[sqlx::test(migrations = false)]
    async fn received_tables_take_every_peppol_value(pool: sqlx::PgPool) {
        use crate::modules::xml::service as xml_service;

        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let (indexer, _receiver) = mpsc::channel(64);
        let import = |mapping: &'static str, xml: String| {
            let (db, indexer, writer) = (&db, &indexer, &writer);
            async move {
                let template = xml_service::template(db, PROFILE, mapping).await.unwrap();
                xml_service::import(db, indexer, writer, PROFILE, &template, &xml)
                    .await
                    .unwrap()
            }
        };
        let row = |table: &'static str, id: i64| {
            let db = &db;
            async move {
                crate::tables_data::get_table_data(
                    db,
                    common::proto::kompress::tables_data::GetTableDataRequest {
                        profile_name: PROFILE.into(),
                        table_name: table.into(),
                        id,
                    },
                )
                .await
                .unwrap()
                .data
            }
        };
        let inserted = |imported: &xml_api::ImportXmlResponse| {
            imported
                .record
                .as_ref()
                .unwrap()
                .tables
                .iter()
                .map(|table| (table.table_name.clone(), table.inserted_ids.clone()))
                .collect::<HashMap<_, _>>()
        };

        let invoice = import(RECEIVED_INVOICE, FULL_INVOICE.into()).await;
        let kept = invoice.import.as_ref().unwrap();
        assert_eq!(
            kept.outcome(),
            xml_api::XmlImportOutcome::Exact,
            "{:?}",
            kept.problems
        );
        let ids = inserted(&invoice);
        for (table, rows) in [
            ("received_invoices", 1),
            ("received_references", 2),
            ("received_attachments", 2),
            ("received_seller_ids", 2),
            ("received_seller_tax_ids", 2),
            ("received_accounts", 2),
            ("received_discounts", 2),
            ("received_vat_totals", 2),
            ("received_vat", 2),
            ("received_lines", 2),
            ("received_line_discounts", 2),
            ("received_line_codes", 2),
            ("received_line_properties", 2),
        ] {
            assert_eq!(ids[table].len(), rows, "{table}");
        }
        let header = row(RECEIVED, ids[RECEIVED][0]).await;
        for (column, value) in [
            ("Number", "INV-7"),
            ("Currency code", "EUR"),
            ("Tax inclusive total", "135.30"),
            ("Payable amount", "131.00"),
            ("Seller name", "Seller s.r.o."),
            ("Seller address line 3", "Gate B"),
            ("Buyer vat id", "SK2020654321"),
            ("Payee name", "Factor"),
            ("Tax representative city", "Žilina"),
            ("Delivery country subdivision", "NR"),
            ("Payment terms", "30 days"),
        ] {
            assert_eq!(header[column], value, "{column}");
        }
        let documents = &ids["received_attachments"];
        let attachment = row("received_attachments", documents[1]).await;
        assert_eq!(attachment["MIME type"], "text/csv");
        assert_eq!(attachment["Content"], "aG91cnMsOAo=");
        let tax_totals = &ids["received_vat_totals"];
        assert_eq!(
            row("received_vat_totals", tax_totals[1]).await["Currency code"],
            "CZK"
        );
        let exempt = row("received_vat", ids["received_vat"][1]).await;
        assert_eq!(exempt["Exemption reason code"], "VATEX-EU-132");
        assert_eq!(exempt["VAT total"], tax_totals[0].to_string());
        let property = row(
            "received_line_properties",
            ids["received_line_properties"][0],
        )
        .await;
        assert_eq!(property["Value"], "Blue");
        assert_eq!(
            property["Line"],
            ids["received_lines"][0].to_string()
        );

        // A file import is an ordinary insert even when the XML is identical.
        let again = import(RECEIVED_INVOICE, FULL_INVOICE.into()).await;
        let kept = again.import.as_ref().unwrap();
        assert_eq!(kept.outcome(), xml_api::XmlImportOutcome::Exact);
        assert!(kept.error.is_empty());
        assert_ne!(again.record.unwrap().record_id, ids[RECEIVED][0]);

        let credit_note = import(RECEIVED_CREDIT_NOTE, FULL_CREDIT_NOTE.into()).await;
        let kept = credit_note.import.as_ref().unwrap();
        assert_eq!(
            kept.outcome(),
            xml_api::XmlImportOutcome::Exact,
            "{:?}",
            kept.problems
        );
        let ids = inserted(&credit_note);
        let header = row(RECEIVED, ids[RECEIVED][0]).await;
        assert_eq!(header["Type code"], "381");
        assert_eq!(header["Tax inclusive total"], "12.30");
        assert_eq!(header["Payable amount"], "12.30");
        assert_eq!(header["Due date"], "2027-02-20");
        let line = row("received_lines", ids["received_lines"][0]).await;
        assert_eq!(line["Item"], "Returned chair");
        let payment = row(
            "received_accounts",
            ids["received_accounts"][0],
        )
        .await;
        assert_eq!(payment["IBAN"], "SK3112000000198742637541");

        // Peppol wants every amount in the document currency.
        let mixed = FULL_INVOICE
            .replace("<cbc:ID>INV-7</cbc:ID>", "<cbc:ID>INV-8</cbc:ID>")
            .replace(
                r#"<cbc:PrepaidAmount currencyID="EUR">"#,
                r#"<cbc:PrepaidAmount currencyID="USD">"#,
            );
        let mixed = import(RECEIVED_INVOICE, mixed).await;
        let kept = mixed.import.as_ref().unwrap();
        assert_eq!(kept.outcome(), xml_api::XmlImportOutcome::Partial);
        assert_eq!(kept.problems.len(), 1);
        assert_eq!(
            kept.problems[0].path,
            "cac:LegalMonetaryTotal/cbc:PrepaidAmount/@currencyID"
        );
        assert_eq!(kept.problems[0].expected, "EUR");
    }

    /// Talks to the public SAPI-SK test service the way a customer would: the
    /// listed provider, nothing else configured. Run with `--ignored`.
    #[sqlx::test(migrations = false)]
    #[ignore = "reaches https://www.sapi-sk.sk"]
    async fn the_sapi_sk_test_service_answers(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let provider = crate::modules::einvoicing::providers::all()
            .into_iter()
            .find(|provider| !provider.test_credentials.is_empty())
            .unwrap();
        let seller = provider.test_participant_id.split_once(':').unwrap().1;
        let invoice = fill_invoice(&db, PROFILE, seller).await;
        service::put_channel(
            &db,
            api::Channel {
                profile_name: PROFILE.into(),
                name: CHANNEL.into(),
                format: FORMAT.into(),
                mapping: MAPPING.into(),
                endpoint: provider.endpoint.clone(),
                protocol: provider.protocol,
                credentials: provider.test_credentials.clone(),
                participant_id: provider.test_participant_id.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let tested = service::test_channel(&db, PROFILE, CHANNEL).await.unwrap();
        println!(
            "test: token {} s, inbox readable {}",
            tested.token_seconds, tested.inbox_readable
        );
        assert!(tested.inbox_readable);

        check_for_send(&db, CHANNEL, invoice).await;
        let sent = send_current(
            &db,
            &api::SendDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                record_id: invoice,
                ..Default::default()
            },
            None,
            date(2027, 1, 10),
        )
        .await
        .unwrap();
        let delivery = sent.delivery.unwrap();
        println!(
            "send: {} {} {}",
            delivery.http_status, delivery.provider_document_id, delivery.response
        );
        assert_eq!(delivery.status, api::DeliveryStatus::Accepted as i32);
        assert!(!delivery.provider_document_id.is_empty());

        let received = receive_documents(
            &db,
            writer.actor,
            &api::ReceiveDocumentsRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
            },
        )
        .await
        .unwrap();
        println!(
            "receive: {} kept, failures {:?}",
            received.documents.len(),
            received
                .failures
                .iter()
                .map(|failure| (&failure.provider_document_id, &failure.error))
                .collect::<Vec<_>>()
        );

        // The test service lists sample documents by their invoice numbers
        // but hands them over by ids its seeding helper gives out.
        let seeded = reqwest::Client::new()
            .post("https://www.sapi-sk.sk/api/seed-demo")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let seeded: serde_json::Value = serde_json::from_str(&seeded).unwrap();
        let id = seeded["documents"]["ids"][0].as_str().unwrap().to_string();
        let credentials = provider.test_credentials.clone().into_iter().collect();
        let headers = std::collections::BTreeMap::new();
        let sapi =
            digital_postman::Provider::sapi(&provider.endpoint, &credentials, &headers);
        let (metadata, xml) = sapi
            .fetch(&provider.test_participant_id, &id)
            .await
            .unwrap();
        println!(
            "fetch {id}: {} from {}",
            metadata["documentId"], metadata["senderParticipantId"]
        );
        assert!(crate::modules::xml::parse(&xml).is_ok());
        sapi.acknowledge(&provider.test_participant_id, &id)
            .await
            .unwrap();
        println!("acknowledged {id}");
    }

    #[sqlx::test(migrations = false)]
    async fn an_incomplete_invoice_is_reported_and_not_sent(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let (endpoint, _) = sapi_stub(Box::new(access_point)).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        use crate::modules::einvoicing::local_validation::{LocalCheck, Report};
        let record_id = fill_invoice(&db, PROFILE, "2020123456").await;
        type_over(&db, "einvoices", record_id, &[("Seller street", "")]).await;
        let check = service::check_with_validator(&db, &api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id, ..Default::default()
        }, None, date(2027, 1, 10), None, async |xml| {
            assert!(!xml.contains("Hlavná 1"));
            LocalCheck::Attempted(Some(Report::fixture(Some(super::Severity::Error))))
        }).await.unwrap();
        assert!(!check.can_send);
        assert_eq!(check.freeze_state(), RowFreezeState::Open);
        type_over(&db, "einvoices", record_id, &[("Number", "FIX-1")]).await;
        assert!(check.issues.iter().any(|issue| issue.severity() == api::Severity::Error));
    }

    #[sqlx::test(migrations = false)]
    async fn archive_failure_preserves_provider_acceptance_and_retry_never_sends(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        let (endpoint, seen) = sapi_stub(Box::new(access_point)).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        // Simulate an archive storage outage after the provider has received the XML.
        sqlx::query("ALTER TABLE legal_archive ADD CONSTRAINT archive_unavailable CHECK (FALSE) NOT VALID")
            .execute(&pool).await.unwrap();
        let send = api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: CHANNEL.into(), record_id: invoice,
            ..Default::default()
        };
        check_for_send(&db, CHANNEL, invoice).await;
        let response = send_current(&db, &send, Some(writer.actor), date(2027, 1, 10)).await.unwrap();
        let delivery = response.delivery.unwrap();
        assert_eq!(delivery.status(), api::DeliveryStatus::Accepted);
        assert_eq!(delivery.provider_document_id, "doc_1");
        assert!(delivery.archive_id.is_none());
        let listed = service::list_deliveries(&db, PROFILE, CHANNEL, invoice).await.unwrap();
        assert_eq!(listed, vec![delivery.clone()]);
        sqlx::query("ALTER TABLE legal_archive DROP CONSTRAINT archive_unavailable").execute(&pool).await.unwrap();
        let repeated = service::send_document(&db, &send, Some(writer.actor), date(2027, 1, 10)).await.unwrap();
        assert!(repeated.delivery.is_none());
        let archived = kept_delivery(&pool, delivery.id).await.1.unwrap();
        let again = archive::archive_delivery(&db, PROFILE, delivery.id, Some(writer.actor)).await.unwrap();
        assert_eq!(archived, again);
        assert_eq!(seen.lock().unwrap().iter().filter(|request| request.path == "/sapi/document/send").count(), 1);
    }

    /// Archive the exact accepted XML only once.
    #[sqlx::test(migrations = false)]
    async fn an_accepted_delivery_is_archived_automatically(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        let invoice = fill_invoice(&db, PROFILE, "2020123456").await;
        let (endpoint, _) = sapi_stub(Box::new(access_point)).await;
        service::put_channel(&db, outgoing_sapi_channel(endpoint)).await.unwrap();
        let send = api::SendDocumentRequest {
            profile_name: PROFILE.into(),
            channel: CHANNEL.into(),
            record_id: invoice,
            ..Default::default()
        };
        check_for_send(&db, CHANNEL, invoice).await;
        let sent = send_current(&db, &send, Some(writer.actor), date(2027, 1, 10))
            .await
            .unwrap();
        let archived = sent.archive_id.unwrap();
        let delivery = sent.delivery.unwrap();
        assert_eq!(delivery.status, api::DeliveryStatus::Accepted as i32);
        let (xml, archive_id) = kept_delivery(&pool, delivery.id).await;
        assert_eq!(archive_id, Some(archived));
        assert_eq!(delivery.archive_id, archive_id);
        let original = service::list_channels(&db, PROFILE).await.unwrap().remove(0);
        service::put_channel(&db, outgoing_sapi_channel("https://other.invalid/sapi".into())).await.unwrap();

        let entry =
            crate::modules::legal_archive::service::get_entry(&db, PROFILE, archived)
                .await
                .unwrap();
        assert_eq!(entry.content, xml.as_bytes());
        assert_eq!(entry.retain_until, "2037-12-31");
        assert_eq!(entry.media_type, "application/xml");
        assert_eq!(entry.title, format!("{CHANNEL} {invoice}"));
        assert_eq!(entry.source.unwrap().table_name, "einvoices");
        assert_eq!(entry.archived_by, writer.actor.to_string());
        let metadata: serde_json::Value = serde_json::from_str(&entry.metadata_json).unwrap();
        assert_eq!(metadata["delivery_id"], delivery.id);
        assert_eq!(metadata["http_status"], 202);
        assert_eq!(metadata["protocol"], "sapi_sk");
        assert_eq!(metadata["endpoint"], original.endpoint);
        assert_eq!(
            kept_delivery(&pool, delivery.id).await,
            (xml, Some(archived))
        );

        let again = archive::archive_delivery(&db, PROFILE, delivery.id, Some(writer.actor))
            .await
            .unwrap();
        assert_eq!(again, archived);
    }

    /// Only a document the endpoint accepted is archived afterwards.
    #[sqlx::test(migrations = false)]
    async fn only_accepted_deliveries_are_archived(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        build_preset(&db).await;
        service::put_channel(&db, outgoing_sapi_channel("https://sender.invalid/sapi".into())).await.unwrap();
        let record_id = locked_invoice(&db).await;
        let mut connection = db.acquire().await.unwrap();
        let schema_id = service::require_enabled(&mut connection, PROFILE)
            .await
            .unwrap();
        let channel = storage::load_channel(&mut connection, schema_id, CHANNEL)
            .await
            .unwrap();
        let storage::Reservation { id: pending, .. } = storage::begin_delivery(
            &mut connection,
            storage::BeginDelivery {
                follows: false,
                sandbox: false,
                number: "",
                channel: &channel, layout: channel.primary_layout(),
                schema_id,
                table_id: channel.table_id,
                source_table_ids: &[channel.table_id],
                request_sha256: "sapi",
                record_id,
                xml: EXPECTED,
                document_sha256: &crate::digest::sha256_hex(EXPECTED.as_bytes()),
            },
        )
        .await
        .unwrap()
        .unwrap();
        drop(connection);
        let error = archive::archive_delivery(&db, PROFILE, pending, Some(writer.actor))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);

        storage::finish_delivery(
            &db, PROFILE, Some(writer.actor),
            storage::FinishDelivery {
                billing: None,
                submission: None,
                id: pending,
                status: storage::DeliveryStatus::Rejected,
                http_status: 400,
                response: "400 Bad Request",
                provider_document_id: "",
            },
        )
        .await
        .unwrap();
        let error = archive::archive_delivery(&db, PROFILE, pending, Some(writer.actor))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            kept_delivery(&pool, pending).await,
            (EXPECTED.to_string(), None)
        );
        let error = archive::archive_delivery(&db, PROFILE, pending + 1, Some(writer.actor))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound);
    }

    fn plan_contains(plan: &serde_json::Value, key: &str, expected: &str) -> bool {
        if plan.get(key).and_then(serde_json::Value::as_str) == Some(expected) {
            return true;
        }
        plan.get("Plans")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|children| children.iter().any(|child| plan_contains(child, key, expected)))
    }

    async fn create_status_test_channel(pool: &sqlx::PgPool, schema_id: i64, table_id: i64) -> i64 {
        let format_id: i64 = sqlx::query_scalar(
            "INSERT INTO einvoicing_formats (name, root_element) VALUES ('Status Test Format', 'Invoice') RETURNING id",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        let mapping_id: i64 = sqlx::query_scalar(
            "INSERT INTO xml_mappings (schema_id, name, table_id, root_element) VALUES ($1, 'Status Test Mapping', $2, 'Invoice') RETURNING id",
        )
        .bind(schema_id)
        .bind(table_id)
        .fetch_one(pool)
        .await
        .unwrap();
        sqlx::query_scalar(
            "INSERT INTO einvoicing_channels (schema_id, name, format_id, mapping_id, protocol) VALUES ($1, 'Status Test Channel', $2, $3, 'sapi_sk') RETURNING id",
        )
        .bind(schema_id)
        .bind(format_id)
        .bind(mapping_id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    #[sqlx::test(migrations = false)]
    async fn live_invoice_status_covers_all_cases_and_ignores_sandbox(pool: sqlx::PgPool) {
        use crate::catalog::shared::{
            column_mapping, schema_qualifier::quote_identifier, table_resolution, table_source,
        };
        use sqlx::{Column, Row};

        let (db, _writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        crate::table_definition::post_table_definition(
            &db,
            td::PostTableDefinitionRequest {
                profile_name: PROFILE.into(),
                table_name: "status_cases".into(),
                columns: vec![
                    td::ColumnDefinition {
                        name: "Number".into(),
                        field_type: "text".into(),
                        ..Default::default()
                    },
                    td::ColumnDefinition {
                        name: "Status".into(),
                        field_type: "einvoice_status".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let resolved = table_resolution::resolve_visible_table(&db, PROFILE, "status_cases")
            .await
            .unwrap();
        let table_id = resolved.table_definition_id;
        let schema_id = resolved.schema_id;
        let source = table_source::load(&pool, table_id).await.unwrap();
        let mappings = column_mapping::load_table_column_mappings(&db, table_id, &[])
            .await
            .unwrap();
        let names = mappings
            .into_iter()
            .map(|c| (c.display_name, c.physical_name))
            .collect::<HashMap<_, _>>();
        let number_col = quote_identifier(&names["Number"]);
        let status_col = quote_identifier(&names["Status"]);
        let physical = source.physical_relation();
        let read_sql = source.read_sql();
        let channel_id = create_status_test_channel(&pool, schema_id, table_id).await;

        let insert_case = async |number: &str, freeze_state: &str| -> i64 {
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {physical} ({number_col}, freeze_state) VALUES ($1, $2) RETURNING id"
            )))
            .bind(number)
            .bind(freeze_state)
            .fetch_one(&pool)
            .await
            .unwrap()
        };
        let insert_delivery = async |record_id: i64,
                                     status: &str,
                                     delivery: RecordDelivery,
                                     sandbox: bool,
                                     retried: bool,
                                     age_minutes: i32| {
            sqlx::query(
                "INSERT INTO einvoicing_deliveries (
                     channel_id, schema_id, source_table_id, source_table_ids, record_id,
                     idempotency_key, request_sha256, route, status, record_delivery,
                     document_sha256, sandbox, retried, created_at
                 ) VALUES (
                     $1, $2, $3, ARRAY[$3], $4,
                     gen_random_uuid(), 'req', '{}'::jsonb, $5, $6,
                     'doc', $7, $8, CURRENT_TIMESTAMP - ($9 * INTERVAL '1 minute')
                 )",
            )
            .bind(channel_id)
            .bind(schema_id)
            .bind(table_id)
            .bind(record_id)
            .bind(status)
            .bind(delivery as i32)
            .bind(sandbox)
            .bind(retried)
            .bind(age_minutes)
            .execute(&pool)
            .await
            .unwrap();
        };

        // 1. open without delivery -> draft
        let id_draft = insert_case("draft", "open").await;
        // 2. open with accepted delivery -> draft
        let id_draft_with_deliv = insert_case("draft-deliv", "open").await;
        insert_delivery(id_draft_with_deliv, "accepted", RecordDelivery::Accepted, false, false, 0).await;
        // 3. frozen without delivery -> locked
        let id_locked = insert_case("locked", "frozen").await;
        // 4. frozen with only sandbox delivery -> locked (sandbox ignored)
        let id_sandbox_only = insert_case("sandbox-only", "frozen").await;
        insert_delivery(id_sandbox_only, "accepted", RecordDelivery::Accepted, true, false, 0).await;
        // 5. frozen with waiting -> sent
        let id_sent = insert_case("sent", "frozen").await;
        insert_delivery(id_sent, "pending", RecordDelivery::Waiting, false, false, 0).await;
        // 6. frozen with timed-out pending (> 15 min) -> unknown
        let id_timeout = insert_case("timeout", "frozen").await;
        insert_delivery(id_timeout, "pending", RecordDelivery::Waiting, false, false, 16).await;
        // 7. frozen with delivered -> delivered
        let id_delivered = insert_case("delivered", "frozen").await;
        insert_delivery(id_delivered, "accepted", RecordDelivery::Delivered, false, false, 0).await;
        // 8. sealed with accepted -> accepted
        let id_accepted = insert_case("accepted", "sealed").await;
        insert_delivery(id_accepted, "accepted", RecordDelivery::Accepted, false, false, 0).await;
        // 9. frozen with undelivered -> undelivered
        let id_undelivered = insert_case("undelivered", "frozen").await;
        insert_delivery(id_undelivered, "accepted", RecordDelivery::Undelivered, false, false, 0).await;
        // 10. frozen with receiver refused -> refused by buyer
        let id_buyer_refused = insert_case("buyer-refused", "frozen").await;
        insert_delivery(id_buyer_refused, "accepted", RecordDelivery::ReceiverRefused, false, false, 0).await;
        // 11. frozen with rejected + active manual freeze lock -> refused
        let id_refused = insert_case("refused", "frozen").await;
        sqlx::query(
            "INSERT INTO table_row_locks (schema_id, table_definition_id, row_id, owner_module, owner_ref, lock_level, locked_at)
             VALUES ($1, $2, $3, 'manual', 'freeze', 'frozen', CURRENT_TIMESTAMP - INTERVAL '5 minutes')",
        )
        .bind(schema_id)
        .bind(table_id)
        .bind(id_refused)
        .execute(&pool)
        .await
        .unwrap();
        insert_delivery(id_refused, "rejected", RecordDelivery::Refused, false, false, 0).await;
        // 12. frozen with rejected but no manual freeze lock -> locked (refusal forgotten on unlock)
        let id_refused_unlocked = insert_case("refused-unlocked", "frozen").await;
        insert_delivery(id_refused_unlocked, "rejected", RecordDelivery::Refused, false, false, 0).await;
        // 13. frozen with unknown -> unknown
        let id_unknown = insert_case("unknown", "frozen").await;
        insert_delivery(id_unknown, "unconfirmed", RecordDelivery::Unknown, false, false, 0).await;
        // 14. sealed without delivery -> unknown
        let id_sealed_none = insert_case("sealed-none", "sealed").await;
        // 15. older accepted + newer sandbox refused -> accepted (sandbox ignored)
        let id_newer_sandbox = insert_case("newer-sandbox", "frozen").await;
        insert_delivery(id_newer_sandbox, "accepted", RecordDelivery::Accepted, false, false, 1).await;
        insert_delivery(id_newer_sandbox, "rejected", RecordDelivery::Refused, true, false, 0).await;
        // 16. older delivered + newer retried accepted -> delivered (retried ignored)
        let id_newer_retried = insert_case("newer-retried", "frozen").await;
        insert_delivery(id_newer_retried, "accepted", RecordDelivery::Delivered, false, false, 1).await;
        insert_delivery(id_newer_retried, "accepted", RecordDelivery::Accepted, false, true, 0).await;
        // 17. frozen with tested -> locked
        let id_tested = insert_case("tested", "frozen").await;
        insert_delivery(id_tested, "accepted", RecordDelivery::Tested, false, false, 0).await;

        let expected = [
            (id_draft, "draft"),
            (id_draft_with_deliv, "draft"),
            (id_locked, "locked"),
            (id_sandbox_only, "locked"),
            (id_sent, "sent"),
            (id_timeout, "unknown"),
            (id_delivered, "delivered"),
            (id_accepted, "accepted"),
            (id_undelivered, "undelivered"),
            (id_buyer_refused, "refused by buyer"),
            (id_refused, "refused"),
            (id_refused_unlocked, "locked"),
            (id_unknown, "unknown"),
            (id_sealed_none, "unknown"),
            (id_newer_sandbox, "accepted"),
            (id_newer_retried, "delivered"),
            (id_tested, "locked"),
        ];
        for (id, want) in expected {
            let got: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT {status_col} FROM {read_sql} live WHERE id = $1"
            )))
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(got, want, "status mismatch for row id={id}");
        }

        // Column order and names must stay identical to the physical table.
        let physical_row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT * FROM {physical} WHERE id = $1"
        )))
        .bind(id_draft)
        .fetch_one(&pool)
        .await
        .unwrap();
        let live_row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT * FROM {read_sql} live WHERE id = $1"
        )))
        .bind(id_draft)
        .fetch_one(&pool)
        .await
        .unwrap();
        let physical_cols: Vec<&str> = physical_row.columns().iter().map(Column::name).collect();
        let live_cols: Vec<&str> = live_row.columns().iter().map(Column::name).collect();
        assert_eq!(live_cols, physical_cols);

        // Child row writes lock the target with FOR KEY SHARE OF ..., which
        // PostgreSQL rejects if live_source has an outer join in FROM.
        let mut tx = pool.begin().await.unwrap();
        let locked_status: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {status_col} FROM {read_sql} live WHERE live.id = $1 AND live.deleted = FALSE FOR KEY SHARE OF live"
        )))
        .bind(id_accepted)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(locked_status, "accepted");
        tx.rollback().await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn live_invoice_status_uses_indexes_and_skips_unused_delivery_lookups(pool: sqlx::PgPool) {
        use crate::catalog::shared::{
            column_mapping, schema_qualifier::quote_identifier, table_resolution, table_source,
        };

        let (db, _writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
        crate::table_definition::post_table_definition(
            &db,
            td::PostTableDefinitionRequest {
                profile_name: PROFILE.into(),
                table_name: "status_indexed".into(),
                columns: vec![
                    td::ColumnDefinition {
                        name: "Number".into(),
                        field_type: "text".into(),
                        ..Default::default()
                    },
                    td::ColumnDefinition {
                        name: "Status".into(),
                        field_type: "einvoice_status".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let resolved = table_resolution::resolve_visible_table(&db, PROFILE, "status_indexed")
            .await
            .unwrap();
        let table_id = resolved.table_definition_id;
        let schema_id = resolved.schema_id;
        let source = table_source::load(&pool, table_id).await.unwrap();
        let mappings = column_mapping::load_table_column_mappings(&db, table_id, &[])
            .await
            .unwrap();
        let names = mappings
            .into_iter()
            .map(|c| (c.display_name, c.physical_name))
            .collect::<HashMap<_, _>>();
        let number_col = quote_identifier(&names["Number"]);
        let physical = source.physical_relation();
        let read_sql = source.read_sql();
        let channel_id = create_status_test_channel(&pool, schema_id, table_id).await;

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {physical} ({number_col}, freeze_state)
             SELECT 'INV-' || g, 'frozen' FROM generate_series(1, 2000) g"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO einvoicing_deliveries (
                 channel_id, schema_id, source_table_id, source_table_ids, record_id,
                 idempotency_key, request_sha256, route, status, record_delivery, document_sha256
             )
             SELECT $1, $2, $3, ARRAY[$3], g,
                    gen_random_uuid(), 'req-' || g, '{}'::jsonb, 'accepted', 3, 'doc-' || g
             FROM generate_series(1, 2000) g",
        )
        .bind(channel_id)
        .bind(schema_id)
        .bind(table_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("ANALYZE {physical}")))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("ANALYZE einvoicing_deliveries")
            .execute(&pool)
            .await
            .unwrap();

        // One invoice by id must use indexes on both the invoice table and deliveries.
        let one_plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM {read_sql} live WHERE id = 1 AND NOT deleted"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(one_plan[0]["Plan"]["Actual Rows"], 1);
        assert!(
            !plan_contains(&one_plan[0]["Plan"], "Node Type", "Seq Scan"),
            "unexpected Seq Scan in single-row plan: {}",
            one_plan[0]["Plan"]
        );

        // COUNT(*) must not touch einvoicing_deliveries at all.
        let count_plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT COUNT(*) FROM {read_sql} live WHERE NOT deleted"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            !plan_contains(&count_plan[0]["Plan"], "Relation Name", "einvoicing_deliveries"),
            "COUNT(*) should not scan einvoicing_deliveries: {}",
            count_plan[0]["Plan"]
        );

        // A select that does not reference Status must not touch einvoicing_deliveries.
        let no_status_plan: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id, {number_col} FROM {read_sql} live WHERE NOT deleted ORDER BY id LIMIT 50"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            !plan_contains(&no_status_plan[0]["Plan"], "Relation Name", "einvoicing_deliveries"),
            "select without Status should not scan einvoicing_deliveries: {}",
            no_status_plan[0]["Plan"]
        );
    }
}
