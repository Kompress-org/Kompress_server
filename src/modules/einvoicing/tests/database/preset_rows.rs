use super::{CHANNEL, PROFILE, api, create_table, insert, sapi_stub, service, setup, td};
use crate::{documents, tables_data};
use common::proto::kompress::{
    document_data::{
        DocumentRevisionRequest, FinalizeDocumentRequest, InvoiceXmlReview,
        document_data_service_server::DocumentDataService,
    },
    tables_data::{GetTableDataRequest, PutTableDataRequest},
};

use crate::auth::{jwt::Claims, rbac};
use crate::modules::einvoicing::grpc::EinvoicingService;
use crate::table_definition::grpc::TableDefinitionService;
use api::{PresetBuyerRole as Buyer, PresetLineRole as Line, einvoicing_server::Einvoicing};
use td::table_definition_server::TableDefinition;
use tonic::Request;
use uuid::Uuid;

fn request<T>(actor: Uuid, body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.extensions_mut().insert(Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

async fn install(pool: &sqlx::PgPool, preset: &str) -> (EinvoicingService, Uuid) {
    let (db, writer) = setup(pool, &["xml", "einvoicing"]).await;
    let actor = writer.actor;
    sqlx::query("UPDATE users SET role = 'superadmin' WHERE id = $1")
        .bind(actor)
        .execute(pool)
        .await
        .unwrap();
    let _ = rbac::init_rbac(pool).await;
    rbac::reload(pool).await.unwrap();
    let buyer = [
        (Buyer::Name, "Firma"),
        (Buyer::Street, "Ulica"),
        (Buyer::City, "Mesto"),
        (Buyer::PostalCode, "PSČ"),
        (Buyer::CountryCode, "Štát"),
        (Buyer::RegistrationId, "IČO"),
        (Buyer::TaxId, "DIČ"),
        (Buyer::VatId, "IČ DPH"),
        (Buyer::ElectronicAddress, "Adresa"),
    ];
    let direct = preset == "sk-efaktura-peppol-bis3";
    if direct {
        create_table(&db, "Note", &[("Firma", "text")]).await;
    } else {
        create_table(&db, "Odberatelia", &buyer.map(|(_, name)| (name, "text"))).await;
        create_table(
            &db,
            "Zakazky",
            &[("Klient", "link(Odberatelia)"), ("Objednávka", "text")],
        )
        .await;
    }
    create_table(
        &db,
        "Tovar",
        &[
            ("Zákazka", if direct { "link(Note)" } else { "link(Zakazky)" }),
            ("Názov", "text"),
            ("Číslo", "text"),
            ("JPC", "money"),
            ("PMJ", "numeric"),
            ("MJ", "text"),
            ("PC", "money"),
            ("DPH %", "numeric"),
            ("Kategória", "text"),
        ],
    )
    .await;
    crate::table_definition::add_table_columns(
        &db,
        td::AddTableColumnsRequest {
            profile_name: PROFILE.into(),
            table_name: "Tovar".into(),
            columns: vec![td::ColumnDefinition {
                name: "USD".into(),
                field_type: "money".into(),
                currency: "USD".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let service = EinvoicingService {
        db_pool: db.clone(),
        indexer_tx: tokio::sync::mpsc::channel(64).0,
    };
    let mut choice = api::PreparePresetRequest {
        profile_name: PROFILE.into(),
        preset_name: preset.into(),
        lines_table: "Tovar".into(),
        parent_link: "Zákazka".into(),
        lines: [
            (Line::Item, "Názov"),
            (Line::LineNumber, "Číslo"),
            (Line::UnitPrice, "JPC"),
            (Line::Quantity, "PMJ"),
            (Line::Unit, "MJ"),
            (Line::LineAmount, "PC"),
            (Line::VatRate, "DPH %"),
            (Line::VatCategory, "Kategória"),
        ]
        .into_iter()
        .map(|(role, column)| api::PresetLineColumn {
            role: role.into(),
            column: column.into(),
        })
        .collect(),
        buyer: buyer
            .into_iter()
            .chain([(Buyer::OrderReference, "Objednávka")])
            .map(|(role, column)| api::PresetBuyerColumn {
                role: role.into(),
                column: column.into(),
                link_column: if direct || role == Buyer::OrderReference { "" } else { "Klient" }.into(),
            })
            .collect(),
    };
    if direct {
        choice.buyer.truncate(1);
    } else {
        let mut bad = choice.clone();
        bad.buyer[0].link_column = "Objednávka".into();
        let error = service.prepare_preset(request(actor, bad)).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("Objednávka"));
        choice.buyer[0].link_column = "KLIENT".into();
    }
    for alias in ["MJ", "USD"] {
        let mut bad = choice.clone();
        bad.lines[2].column = alias.into();
        let error = service
            .prepare_preset(request(actor, bad))
            .await
            .unwrap_err();
        assert!(
            error.message().contains("Tovar")
                && error.message().contains(alias)
                && error.message().contains("EUR"),
            "{error}"
        );
    }
    for role in [Line::Item, Line::VatCategory] {
        let mut bad = choice.clone();
        bad.lines.retain(|f| f.role() != role);
        assert_eq!(
            service
                .prepare_preset(request(actor, bad))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
    for role in [0, 999, Line::Unit as i32] {
        let mut bad = choice.clone();
        bad.lines[0].role = role;
        assert_eq!(
            service
                .prepare_preset(request(actor, bad))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
    choice.lines[0].column = "NÁZOV".into();
    if direct {
        choice.lines.push(api::PresetLineColumn {
            role: Line::UnitCode.into(),
            column: "MJ".into(),
        });
    } else {
        // The lifecycle runs on lines that have no number of their own.
        choice.lines.retain(|f| f.role() != Line::LineNumber);
    }
    let prepared = service
        .prepare_preset(request(actor, choice))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(prepared.keep_existing_tables.len(), if direct { 2 } else { 3 });
    let setup: serde_json::Value = serde_json::from_str(&prepared.blueprint_json).unwrap();
    let tables = setup["tables"].as_array().unwrap();
    let invoice = tables.iter().find(|table| table["name"] == "einvoices").unwrap();
    let columns = invoice["columns"].as_array().unwrap();
    let column = |name: &str| columns.iter().find(|c| c["name"] == name).unwrap();
    if direct {
        assert_eq!(column("Note")["field_type"], "text");
        let link = &column("Buyer name")["linked_value"]["link_column"];
        assert_eq!(column(link.as_str().unwrap())["field_type"], "link(Note)");
    } else {
        assert_eq!(column("Klient")["linked_value"]["link_column"], "Zakazky");
        assert_eq!(column("Buyer name")["linked_value"]["link_column"], "Klient");
        assert!(!prepared.blueprint_json.contains("Unit code"));
        let designs = &setup["profile"]["documents_text"]["templates"];
        for template in designs.as_array().unwrap() {
            assert_ne!(template["name"], "Slovenská faktúra");
            assert_ne!(template["name"], "Slovenský dobropis");
        }
    }
    assert!(!prepared.blueprint_json.contains("einvoice_lines"));
    let tables = TableDefinitionService::new(db);
    let plan = tables
        .plan_profile_blueprint_import(request(
            actor,
            td::PlanProfileBlueprintImportRequest {
                target_profile_name: PROFILE.into(),
                blueprint_json: prepared.blueprint_json.clone(),
                keep_existing_tables: prepared.keep_existing_tables.clone(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(plan.can_import, "{:?}", plan.actions);
    tables
        .import_profile_blueprint(request(
            actor,
            td::ImportProfileBlueprintRequest {
                target_profile_name: PROFILE.into(),
                blueprint_json: prepared.blueprint_json,
                keep_existing_tables: prepared.keep_existing_tables,
                expected_plan_sha256: plan.plan_sha256,
            },
        ))
        .await
        .unwrap();
    (service, actor)
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn existing_rows_typst(pool: sqlx::PgPool) {
    let (service, _) = install(&pool, "sk-efaktura-peppol-bis3").await;
    assert_eq!(
        crate::documents::list_enabled_document_templates(&service.db_pool, PROFILE)
            .await
            .unwrap()
            .len(),
        2
    );
}

async fn edit(service: &EinvoicingService, table: &str, id: i64, changes: &[(&str, &str)]) {
    let db = &service.db_pool;
    let row = tables_data::get_table_data(
        db,
        GetTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            id,
        },
    )
    .await
    .unwrap();
    let table_id =
        crate::catalog::shared::table_resolution::resolve_visible_table(db, PROFILE, table)
            .await
            .unwrap()
            .table_definition_id;
    let columns =
        crate::catalog::shared::column_mapping::load_table_column_mappings(db, table_id, &[])
            .await
            .unwrap();
    let data = changes
        .iter()
        .map(|(name, value)| {
            let c = columns.iter().find(|c| c.display_name == *name).unwrap();
            let cell = crate::catalog::shared::cell::Cell::parse(
                value,
                &c.field_type,
                c.currency.as_deref(),
                name,
            )
            .unwrap();
            (name.to_string(), cell.to_proto().into())
        })
        .collect();
    tables_data::put_table_data(
        db,
        PutTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            id,
            data,
            expected_revision: row.data["row_revision"].parse().unwrap(),
        },
        &service.indexer_tx,
    )
    .await
    .unwrap();
}

fn revision(doc: &documents::DocumentDataSnapshotRow) -> DocumentRevisionRequest {
    DocumentRevisionRequest {
        profile_name: PROFILE.into(),
        document_id: doc.document_run_id,
        expected_version_number: doc.version_number,
    }
}

async fn lifecycle(pool: sqlx::PgPool, official: bool) {
    let (rpc, actor) = install(&pool, "sk-efaktura-peppol-bis3-text").await;
    let db = &rpc.db_pool;
    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1")
        .bind(actor)
        .execute(&pool)
        .await
        .unwrap();
    for table in [
        "einvoices",
        "credit_notes",
        "Odberatelia",
        "Zakazky",
        "Tovar",
        "einvoice_sellers",
        crate::modules::legal_archive::TABLE,
    ] {
        let object = rbac::resolve_table_object(&pool, PROFILE, table)
            .await
            .unwrap()
            .unwrap();
        for action in [
            rbac::action::READ,
            rbac::action::UPDATE,
            rbac::action::INSERT,
        ] {
            sqlx::query(
                "INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, $2)",
            )
            .bind(&object)
            .bind(action)
            .execute(&pool)
            .await
            .unwrap();
        }
    }
    rbac::reload(&pool).await.unwrap();
    let (url, requests) = sapi_stub(Box::new(|request, earlier| {
        let body = match (request.method.as_str(), request.path.as_str()) {
            ("GET", "/sapi/account") => r#"{"peppol_id":"0245:2020123456","sandbox":true}"#,
            ("POST", "/sapi/validate") => r#"{"valid":true,"errors":0,"issues":[]}"#,
            ("POST", "/sapi/invoices") => return (202, r#"{"id":812,"invoiceRef":"FA-17","status":"QUEUED","sandbox":true}"#.into()),
            ("GET", "/sapi/invoices/812/xml") => &earlier.iter().find(|r| r.path == "/sapi/invoices").unwrap().body,
            ("GET", "/sapi/invoices/812") => r#"{"id":812,"invoice_ref":"FA-17","status":"SENT","sandbox":true}"#,
            ("GET", "/sapi/invoices/812/evidence") => r#"{"id":812,"sender_id":"0245:2020123456","receiver_id":"0245:2020654321","simulated":true}"#,
            _ => return (404, "{}".into()),
        };
        (200, body.to_owned())
    })).await;
    service::put_channel(
        db,
        api::Channel {
            protocol: api::Protocol::Ipostar.into(),
            participant_id: "0245:2020123456".into(),
            credentials: [("api_key".into(), url.trim_end_matches('/').into())].into(),
            ..service::list_channels(db, PROFILE).await.unwrap().remove(0)
        },
    )
    .await
    .unwrap();
    let seller = insert(
        db,
        PROFILE,
        "einvoice_sellers",
        &[
            ("Name", "Dodávateľ s.r.o."),
            ("Registration ID", "12345679"),
            ("Tax ID", "2020123456"),
            ("VAT ID", "SK2020123456"),
            ("VAT category", "S"),
            ("Country", "SK"),
            ("Street", "Hlavná 1"),
            ("City", "Bratislava"),
            ("Postal code", "81101"),
        ],
    )
    .await;
    let customer = insert(
        db,
        PROFILE,
        "Odberatelia",
        &[
            ("Firma", "Odberateľ a.s."),
            ("IČO", "12345679"),
            ("DIČ", "2020654321"),
            ("IČ DPH", "SK2020654321"),
            ("Adresa", "2020654321"),
            ("Štát", "SK"),
            ("Ulica", "Dlhá 2"),
            ("Mesto", "Košice"),
            ("PSČ", "04001"),
        ],
    )
    .await;
    let job = insert(
        db,
        PROFILE,
        "Zakazky",
        &[("Klient", &customer.to_string()), ("Objednávka", "PO-17")],
    )
    .await
    .to_string();
    let mut ids = Vec::new();
    for (number, name, price, quantity, amount, rate, category) in [
        ("1", "Stolička", "13.00", "3", "39.00", "23", ""),
        ("2", "Kniha", "6.50", "1", "6.50", "5", ""),
        ("3", "Zošit", "6.75", "1", "6.75", "5", ""),
        ("4", "Položka", "20.00", "1", "20.00", "0", "Z"),
    ] {
        ids.push(
            insert(
                db,
                PROFILE,
                "Tovar",
                &[
                    ("Zákazka", &job),
                    ("Číslo", number),
                    ("Názov", name),
                    ("JPC", price),
                    ("PMJ", quantity),
                    ("MJ", "ks"),
                    ("PC", amount),
                    ("DPH %", rate),
                    ("Kategória", category),
                ],
            )
            .await,
        );
    }
    let day = jiff::Timestamp::now()
        .in_tz("Europe/Bratislava")
        .unwrap()
        .date()
        .to_string();
    let invoice = insert(
        db,
        PROFILE,
        "einvoices",
        &[
            ("Number", "FA-17"),
            ("Type code", "380"),
            ("Issue date", &day),
            ("Delivery date", &day),
            ("Due date", &day),
            ("Seller", &seller.to_string()),
            ("Payment means", "10"),
            ("Zakazky", &job),
        ],
    )
    .await;
    let latest = async |table: &str, id| {
        documents::list_documents(db, PROFILE, None, None, Some(table), Some(id), 1)
            .await
            .unwrap()
            .pop()
            .unwrap()
    };
    let open = async || {
        let head = latest("einvoices", invoice).await;
        documents::refresh_document_draft(
            db,
            documents::FinalizeDocumentInput {
                profile_name: PROFILE.into(),
                document_run_id: head.document_run_id,
                // The list shows the issue, opening continues its newer draft.
                expected_version_number: head.history.iter().map(|edition| edition.last_revision).max().unwrap(),
            },
            None,
            Some(actor),
        )
        .await
        .unwrap()
    };
    let initial = open().await;
    assert_eq!(initial.data["buyer"]["name"], "Odberateľ a.s.");
    assert!(
        initial
            .source_records
            .iter()
            .any(|source| source.table_name == "Odberatelia" && source.record_id == customer)
    );
    assert_eq!(initial.data["order"], "PO-17");
    assert_eq!(initial.data["net"], "72.25");
    assert_eq!(initial.data["tax"], "9.63");
    assert_eq!(initial.data["payable"], "81.88");
    let groups = initial.data["vat"].as_array().unwrap();
    assert_eq!(groups.len(), 3);
    for (base, tax) in [("39.00", "8.97"), ("13.25", "0.66"), ("20.00", "0.00")] {
        assert!(groups.iter().any(|g| g["base"] == base && g["tax"] == tax));
    }
    let change = async |qty: &str, total: &str| {
        edit(&rpc, "Tovar", ids[0], &[("PMJ", qty), ("PC", total)]).await
    };
    edit(&rpc, "Odberatelia", customer, &[("Firma", "Zmena")]).await;
    assert_eq!(open().await.data["buyer"]["name"], "Zmena");
    edit(&rpc, "Odberatelia", customer, &[("Firma", "Odberateľ a.s.")]).await;
    change("2", "26.00").await;
    assert_eq!(open().await.data["payable"], "65.89");
    change("3", "39.00").await;
    let draft = open().await;
    let version = revision(&draft);
    let review = async |version: &DocumentRevisionRequest| {
        let result = rpc
            .check_document(request(
                actor,
                api::CheckDocumentRequest {
                    profile_name: PROFILE.into(),
                    channel: CHANNEL.into(),
                    document_revision: Some(version.clone()),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        if official {
            let report = result
                .official_validation
                .as_ref()
                .expect("KOMPRESS_PEPPOL_VALIDATORS must name the bundled helper");
            eprintln!("{}: {report:?}", version.document_id);
            assert!(
                report
                    .issues
                    .iter()
                    .all(|i| i.severity() != api::Severity::Error)
            );
        }
        assert!(
            result
                .issues
                .iter()
                .all(|i| i.severity() != api::Severity::Error),
            "{:?}",
            result.issues
        );
        result
    };
    let checked = review(&version).await;
    assert!(!checked.issues.iter().any(|issue| issue.message == crate::i18n::text("server-invoice-archive-disabled")));
    assert_eq!(
        checked.provider_check(),
        api::ProviderCheck::Passed,
        "{:?}",
        checked.issues
    );
    assert!(checked.xml.contains("unitCode=\"C62\""));
    assert!(checked.xml.contains("81.88"));
    for number in 1..=4 {
        assert!(checked.xml.contains(&format!("<cac:InvoiceLine>\n    <cbc:ID>{number}</cbc:ID>")));
    }
    let documents = documents::grpc::DocumentDataServiceImpl {
        db_pool: pool.clone(),
    };
    let issue = async |version: &DocumentRevisionRequest, checked: &api::CheckDocumentResponse| {
        documents
            .finalize_document(request(
                actor,
                FinalizeDocumentRequest {
                    revision: Some(version.clone()),
                    pdf: None,
                    invoice_xml: Some(InvoiceXmlReview {
                        channel: CHANNEL.into(),
                        review_sha256: checked.review_sha256.clone(),
                    }),
                },
            ))
            .await
            .unwrap();
    };
    issue(&version, &checked).await;
    edit(&rpc, "Odberatelia", customer, &[("Firma", "Nový názov"), ("IČO", "123")]).await;
    assert_eq!(open().await.data, draft.data);
    // Unlock makes the customer live again, not only the lines.
    let row = tables_data::get_table_data(db, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "einvoices".into(), id: invoice,
    }).await.unwrap();
    tables_data::unfreeze_row(
        db, PROFILE, "einvoices", invoice, row.data["row_revision"].parse().unwrap(), Some(actor), "edit",
    ).await.unwrap();
    let draft = open().await;
    assert_eq!(draft.state, documents::DocumentState::Draft);
    assert_eq!(draft.data["buyer"]["name"], "Nový názov");
    // The mistake is corrected on the customer, so that is what the review names.
    let wrong = rpc.check_document(request(actor, api::CheckDocumentRequest {
        profile_name: PROFILE.into(), channel: CHANNEL.into(), document_revision: Some(revision(&draft)),
    })).await.unwrap().into_inner();
    assert!(wrong.issues.iter().any(|issue| issue.severity() == api::Severity::Error
        && issue.table_name == "Odberatelia" && issue.column_name == "IČO"), "{:?}", wrong.issues);
    edit(&rpc, "Odberatelia", customer, &[("IČO", "12345679")]).await;
    let draft = open().await;
    let version = revision(&draft);
    let checked = review(&version).await;
    issue(&version, &checked).await;
    change("1", "13.00").await;
    edit(&rpc, "Odberatelia", customer, &[("Firma", "Neskorší názov")]).await;
    let issued = latest("einvoices", invoice).await;
    assert_eq!(issued.state, documents::DocumentState::Finalized);
    assert!(issued.source_records.iter().any(|source| source.table_name == "Odberatelia"
        && source.record_id == customer && source.row_version.is_some()));
    assert_eq!(issued.data, draft.data);
    assert_eq!(review(&version).await.xml, checked.xml);
    let sent = rpc
        .send_document(request(
            actor,
            api::SendDocumentRequest {
                profile_name: PROFILE.into(),
                channel: CHANNEL.into(),
                document_revision: Some(version.clone()),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let delivery = sent
        .delivery
        .unwrap_or_else(|| panic!("{:?}", sent.check.map(|check| check.issues)));
    assert_eq!(
        requests
            .lock()
            .unwrap()
            .iter()
            .find(|r| r.path == "/sapi/invoices")
            .unwrap()
            .body,
        checked.xml
    );
    let confirmed = rpc
        .sync_delivery(request(
            actor,
            api::SyncDeliveryRequest {
                profile_name: PROFILE.into(),
                delivery_id: delivery.id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        confirmed.tracking.unwrap().transfer(),
        api::TransferStatus::Sent
    );
    let archived = rpc
        .archive_delivery(request(
            actor,
            api::ArchiveDeliveryRequest {
                profile_name: PROFILE.into(),
                delivery_id: delivery.id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let entry = crate::modules::legal_archive::service::get_entry(db, PROFILE, archived.archive_id)
        .await
        .unwrap();
    assert_eq!(entry.content, checked.xml.as_bytes());
    let credit = rpc
        .create_credit_note(request(
            actor,
            api::CreateCreditNoteRequest {
                document_revision: Some(version),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(credit.table_name, "credit_notes");
    assert!(credit.not_copied.is_empty(), "{:?}", credit.not_copied);
    let note = latest(&credit.table_name, credit.record_id).await;
    assert_eq!(note.data["number"], "");
    assert_eq!(note.data["original"], "FA-17");
    assert_eq!(note.data["buyer"]["name"], "Nový názov");
    assert_eq!(note.data["payable"], "81.88");
    assert_eq!(note.data["lines"][0]["quantity"], "3");
    let own = note
        .source_records
        .iter()
        .find(|r| r.table_name == "credit_note_lines")
        .unwrap();
    edit(
        &rpc,
        "credit_note_lines",
        own.record_id,
        &[("Quantity", "2"), ("Line amount", "26.00")],
    )
    .await;
    edit(
        &rpc,
        "credit_notes",
        credit.record_id,
        &[("Number", "DN-17")],
    )
    .await;
    let partial = latest(&credit.table_name, credit.record_id).await;
    assert_eq!(partial.data["payable"], "65.89");
    let reviewed = review(&revision(&partial)).await;
    assert_eq!(
        reviewed.provider_check(),
        api::ProviderCheck::Passed,
        "{:?}",
        reviewed.issues
    );
    let xml = reviewed.xml;
    assert!(xml.contains("unitCode=\"C62\""));
    assert!(xml.contains("<CreditNote ") && xml.contains("FA-17") && xml.contains("65.89"));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn existing_rows_from_job_to_partial_credit(pool: sqlx::PgPool) {
    lifecycle(pool, false).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
#[ignore = "requires KOMPRESS_PEPPOL_VALIDATORS pointing at kompress-peppol-check"]
async fn existing_rows_official_peppol(pool: sqlx::PgPool) {
    lifecycle(pool, true).await;
}
