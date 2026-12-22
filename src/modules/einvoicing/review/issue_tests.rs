use std::time::Duration;

use common::proto::kompress::common::{CellValue, cell_value::Kind};
use common::proto::kompress::einvoicing as api;
use common::proto::kompress::table_definition as td;
use common::proto::kompress::tables_data::PostTableDataRequest;
use common::proto::kompress::xml::{XmlMapping, XmlMappingNode, XmlNamespace};
use sqlx::postgres::PgPoolOptions;
use tokio::time::{sleep, timeout};

use super::*;
mod credit;
use crate::db::DatabaseContext;
use crate::modules::einvoicing::local_validation::Report;
use crate::modules::einvoicing::received::{CAC, CBC, INVOICE};
use crate::modules::xml::tests::database::{PROFILE, setup};

// Keep the table small. Only the invoice number varies in the probe invoice.
fn sample_nodes(parent: &xml::XmlElement, prefix: &str, nodes: &mut Vec<XmlMappingNode>) {
    for element in &parent.children {
        let path = format!("{prefix}{}:{}", element.name.prefix, element.name.local);
        if element.children.is_empty() {
            let mut node = XmlMappingNode {
                path: path.clone(),
                ..Default::default()
            };
            if path == "cbc:ID" {
                node.column = "Number".into();
            } else {
                node.value = element.text.clone();
            }
            nodes.push(node);
        }
        for (attr, value) in &element.attributes {
            nodes.push(XmlMappingNode {
                path: format!("{path}/@{}", attr.local),
                value: value.clone(),
                ..Default::default()
            });
        }
        sample_nodes(element, &format!("{path}/"), nodes);
    }
}

async fn invoice_record(db: &DatabaseContext, number: &str) -> i64 {
    invoice_record_in(db, PROFILE, number).await
}

async fn invoice_record_in(db: &DatabaseContext, profile: &str, number: &str) -> i64 {
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let record = crate::tables_data::post_table_data(
        db,
        PostTableDataRequest {
            profile_name: profile.into(),
            table_name: "sales".into(),
            data: common::cell_input::value_writes([(
                "Number".into(),
                CellValue {
                    kind: Some(Kind::Text(number.into())),
                },
            )]),
        },
        &indexer,
    )
    .await
    .unwrap();
    record.inserted_id
}

pub(in crate::modules::einvoicing) async fn draft(db: &DatabaseContext) -> DocumentDataSnapshotRow {
    let template = documents::register_document_template_version(
        db,
        documents::DocumentTemplateVersionInput {
            template_name: "invoice".into(),
            input_table_name: "sales".into(),
            format: documents::DocumentFormat::PlainText,
            source_code: "{{number}}".into(),
            renderer_version: common::text_template::VERSION.into(),
            pdf_layout: None,
            created_by: None,
        },
    )
    .await
    .unwrap();
    crate::table_definition::apply_invoice_template_table(
        db,
        td::ApplyInvoiceTemplateTableRequest {
            profile_name: PROFILE.into(),
            template_name: template.template_name.clone(),
            template_version_id: template.id,
            tables: vec![td::InvoiceTemplateTableDefinition {
                collection_path: String::new(),
                definition: Some(td::PostTableDefinitionRequest {
                    profile_name: PROFILE.into(),
                    table_name: "sales".into(),
                    row_display_columns: vec!["Number".into()],
                    columns: vec![td::ColumnDefinition {
                        name: "Number".into(),
                        field_type: "text".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            }],
            field_bindings: vec![td::InvoiceTemplateFieldBinding {
                field_path: "number".into(),
                column_name: "Number".into(),
                ..Default::default()
            }],
        },
    )
    .await
    .unwrap();
    let record = invoice_record(db, "FA-17").await;
    let mut nodes = Vec::new();
    let sample = xml::parse(include_str!("../local_validation/validator_sample.xml")).unwrap();
    sample_nodes(&sample, "", &mut nodes);
    xml::service::put_mapping(
        db,
        XmlMapping {
            profile_name: PROFILE.into(),
            name: "UBL".into(),
            table_name: "sales".into(),
            root_element: "Invoice".into(),
            namespaces: [("", INVOICE), ("cac", CAC), ("cbc", CBC)]
                .into_iter()
                .map(|(prefix, uri)| XmlNamespace {
                    prefix: prefix.into(),
                    uri: uri.into(),
                })
                .collect(),
            nodes,
        },
    )
    .await
    .unwrap();
    service::put_format(
        db,
        api::Format {
            name: "BIS".into(),
            root_element: "Invoice".into(),
            namespaces: [("", INVOICE), ("cbc", CBC)]
                .map(|(prefix, uri)| api::Namespace { prefix: prefix.into(), uri: uri.into() })
                .into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    service::put_channel(
        db,
        api::Channel {
            profile_name: PROFILE.into(),
            name: "out".into(),
            format: "BIS".into(),
            mapping: "UBL".into(),
            protocol: api::Protocol::HttpPost.into(),
            endpoint: "https://sender.invalid".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    documents::list_documents(
        db,
        PROFILE,
        Some(&template.template_name),
        None,
        None,
        Some(record),
        1,
    )
    .await
    .unwrap()
    .pop()
    .unwrap()
}

#[sqlx::test(migrations = false)]
async fn issue_releases_the_connection_and_rechecks_the_route_after_local_validation(pool: PgPool) {
    let (db, _) = setup(&pool, &["documents_text", "xml", "einvoicing"]).await;
    let draft = draft(&db).await;
    let revision = DocumentRevisionRequest {
        profile_name: PROFILE.into(),
        document_id: draft.document_run_id,
        expected_version_number: draft.version_number,
    };
    let mut tx = pool.begin().await.unwrap();
    let channel = storage::load_channel(&mut tx, draft.schema_id, "out")
        .await
        .unwrap();
    let (_, format) = storage::load_format(&mut tx, &channel.format)
        .await
        .unwrap();
    let result = preview(
        &mut tx,
        &draft,
        &channel,
        &format,
        jiff::civil::date(2027, 3, 1),
        None,
    )
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    assert!(result.checked.can_send(), "{:?}", result.checked.issues);
    assert!(result.checked.requires_provider);
    let review = InvoiceXmlReview {
        channel: channel.name.clone(),
        review_sha256: result.review_sha256.clone(),
    };
    let single = PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let helper = LocalValidators::test_helper(
        dir.path(),
        r#"
while IFS= read -r line; do printf '%s\n' "$line"; done > received
printf '%s' "$line" >> received
: > waiting
while [ ! -f resume ]; do :; done
printf '{"version":"%s","issues":[]}' "$1"
"#,
    );
    let issue = InvoiceIssue::with_validators(&single, &revision, review.clone(), helper);
    let reroute = async {
        while !dir.path().join("waiting").exists() {
            sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            std::fs::read_to_string(dir.path().join("received")).unwrap(),
            result.invoice.xml
        );
        // A locked route or a retained connection would stall this update.
        sqlx::query("UPDATE einvoicing_channels SET endpoint = 'https://other.invalid' WHERE schema_id = $1 AND id = $2")
            .bind(draft.schema_id).bind(channel.id).execute(&single).await.unwrap();
        std::fs::write(dir.path().join("resume"), []).unwrap();
    };
    let (issue, rerouted) = tokio::join!(issue, timeout(Duration::from_secs(3), reroute));
    rerouted.expect("the waiting helper must not retain the database connection");
    assert!(issue.requires_reauthorization());
    assert!(issue.local.as_ref().unwrap().0.checked.official.is_some());
    let mut tx = single.begin().await.unwrap();
    let stale = issue.freeze(&mut tx, &draft).await.unwrap_err();
    assert_eq!(stale.code(), tonic::Code::Aborted);
    tx.rollback().await.unwrap();

    service::put_channel(&db, channel.to_proto(PROFILE))
        .await
        .unwrap();
    let mut second_mapping = xml::service::get_mapping(&db, PROFILE, "UBL").await.unwrap();
    second_mapping.name = "Alternate".into();
    xml::service::put_mapping(&db, second_mapping).await.unwrap();
    service::put_format(&db, api::Format { name: "Alternate".into(), ..format.to_proto() }).await.unwrap();
    for change in [
        "mapping_id = (SELECT id FROM xml_mappings WHERE name = 'Alternate')",
        "format_id = (SELECT id FROM einvoicing_formats WHERE name = 'Alternate')",
        "credit_note_format_id = format_id, credit_note_mapping_id = mapping_id",
        "disabled = TRUE", r#"headers = '{"Authorization":"changed"}'"#,
        r#"credentials = '{"client_id":"changed"}'"#,
    ] {
        let issue = InvoiceIssue::prepare(&single, &revision, review.clone()).await;
        let mut tx = single.begin().await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE einvoicing_channels SET {change} WHERE id = $1")))
            .bind(channel.id).execute(&mut *tx).await.unwrap();
        assert_eq!(issue.freeze(&mut tx, &draft).await.unwrap_err().code(), tonic::Code::Aborted, "{change}");
        tx.rollback().await.unwrap();
    }
    for (script, has_report) in [
        (
            r#"while IFS= read -r line; do :; done
printf '{"version":"%s","issues":[]}' "$1""#,
            true,
        ),
        ("exit 1", false),
    ] {
        let helper = LocalValidators::test_helper(dir.path(), script);
        let issue = InvoiceIssue::with_validators(&single, &revision, review.clone(), helper).await;
        assert!(issue.requires_reauthorization());
        let mut tx = single.begin().await.unwrap();
        let frozen = issue.freeze(&mut tx, &draft).await.unwrap();
        tx.rollback().await.unwrap();
        assert_eq!(frozen.xml, result.invoice.xml);
        let report = Report::issued(
            &frozen.xml_sha256,
            frozen.validation.as_deref(),
            frozen.validation_sha256.as_deref(),
        )
        .unwrap();
        assert_eq!(report.is_some(), has_report);
    }

    let helper = LocalValidators::test_helper(dir.path(), r#"
while IFS= read -r line; do :; done
printf '{"version":"%s","issues":[{"layer":"peppol","severity":"error","rule_id":"TEST","location":"/Invoice/cbc:ID","message":"Bad number"}]}' "$1"
"#);
    let issue = InvoiceIssue::with_validators(&single, &revision, review.clone(), helper).await;
    let mut tx = single.begin().await.unwrap();
    assert_eq!(issue.freeze(&mut tx, &draft).await.unwrap_err().code(), tonic::Code::FailedPrecondition);
    tx.rollback().await.unwrap();

    // Even matching metadata cannot authorize different helper input bytes.
    let mut different = result;
    different.invoice.xml.push(' ');
    let issue = InvoiceIssue {
        review,
        local: Some((different, channel)),
    };
    let mut tx = single.begin().await.unwrap();
    let stale = issue.freeze(&mut tx, &draft).await.unwrap_err();
    assert_eq!(stale.code(), tonic::Code::Aborted);
    tx.rollback().await.unwrap();
    single.close().await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn review_issue_and_manually_send_a_correction_and_credit_note(pool: PgPool) {
    use crate::modules::einvoicing::tests::database::{access_point, not_accepted, sapi_error, sapi_stub};
    use std::sync::{Arc, Mutex};
    use common::proto::kompress::document_data::{
        FinalizeDocumentRequest, document_data_service_server::DocumentDataService,
    };
    use crate::auth::{jwt::Claims, rbac};

    let (db, writer) = setup(&pool, &["documents_text", "xml", "einvoicing"]).await;
    let original = draft(&db).await;
    let verdict = Arc::new(Mutex::new(ProviderCheck::Passed));
    let remote = verdict.clone();
    let (endpoint, seen) = sapi_stub(Box::new(move |request, earlier| {
        match request.path.as_str() {
            "/sapi/document/validate" => match *remote.lock().unwrap() {
                ProviderCheck::Failed => (200, r#"{"valid":false,"errors":[{"severity":"ERROR","ruleId":"BR-01","message":"Bad number","location":"/Invoice[1]/cbc:ID[1]"}]}"#.into()),
                ProviderCheck::Unavailable => sapi_error(503, "TEMPORARY", "SAPI-TMP-001", true),
                _ => access_point(request, earlier),
            },
            "/sapi/document/send" => match earlier.iter().filter(|old| old.path == request.path).count() {
                0 => (202, "unknown".into()),
                1 => sapi_error(429, "TEMPORARY", "SAPI-TMP-001", true),
                _ => (202, serde_json::json!({"documentId": uuid::Uuid::new_v4(), "status": "ACCEPTED"}).to_string()),
            },
            _ => access_point(request, earlier),
        }
    })).await;
    let channel = |name: &str, format: &str, mapping: &str| api::Channel {
        profile_name: PROFILE.into(), name: name.into(), format: format.into(), mapping: mapping.into(),
        protocol: api::Protocol::SapiSk.into(), endpoint: endpoint.clone(), participant_id: "0245:2020123456".into(),
        credentials: [("client_id".into(), "erp".into()), ("client_secret".into(), "secret".into())].into(),
        ..Default::default()
    };
    service::put_channel(&db, channel("out", "BIS", "UBL")).await.unwrap();
    sqlx::query("UPDATE einvoicing_local_validators SET revision = 1, enabled = FALSE WHERE singleton")
        .execute(&pool).await.unwrap();
    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1")
        .bind(writer.actor).execute(&pool).await.unwrap();
    let object = rbac::resolve_table_object(&pool, PROFILE, "sales").await.unwrap().unwrap();
    for action in [rbac::action::READ, rbac::action::UPDATE] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, $2)")
            .bind(&object).bind(action).execute(&pool).await.unwrap();
    }
    let _ = rbac::init_rbac(&pool).await;
    rbac::reload(&pool).await.unwrap();
    let documents = documents::grpc::DocumentDataServiceImpl { db_pool: pool.clone() };
    let check = |draft: &DocumentDataSnapshotRow| api::CheckDocumentRequest {
        profile_name: PROFILE.into(),
        channel: "out".into(),
        document_revision: Some(DocumentRevisionRequest {
            profile_name: PROFILE.into(),
            document_id: draft.document_run_id,
            expected_version_number: draft.version_number,
        }),
    };
    let finalize = |request: &api::CheckDocumentRequest, review_sha256: String| {
        let mut message = tonic::Request::new(FinalizeDocumentRequest {
            revision: request.document_revision.clone(),
            pdf: None,
            invoice_xml: Some(InvoiceXmlReview { channel: request.channel.clone(), review_sha256 }),
        });
        message.extensions_mut().insert(Claims { sub: writer.actor, exp: i64::MAX, iat: 0, epoch: 0 });
        message
    };
    let today = jiff::civil::date(2027, 3, 1);
    let send = async |request: &api::CheckDocumentRequest| {
        service::send_document(&db, &api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: request.channel.clone(),
            document_revision: request.document_revision.clone(),
        }, Some(writer.actor), today).await
    };
    let request = check(&original);
    assert_eq!(send(&request).await.unwrap_err().code(), tonic::Code::FailedPrecondition);
    let missing = api::CheckDocumentRequest { document_revision: None, ..request.clone() };
    assert_eq!(send(&missing).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    assert_eq!(service::check_document(&db, &missing, today).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    let mut mapping = xml::service::get_mapping(&db, PROFILE, "UBL").await.unwrap();
    mapping.nodes.retain(|node| node.path != "cbc:DueDate");
    xml::service::put_mapping(&db, mapping.clone()).await.unwrap();
    let reviewed = service::check_document(&db, &request, today).await.unwrap();
    assert_eq!(reviewed.issues.iter().filter(|issue| issue.severity() == api::Severity::Warning
        && issue.message == crate::i18n::text("server-invoice-archive-disabled")).count(), 1);
    assert!(reviewed.correction.is_none());
    assert_eq!(reviewed.provider_check(), ProviderCheck::Passed);
    *verdict.lock().unwrap() = ProviderCheck::Failed;
    let mut message = finalize(&request, reviewed.review_sha256.clone());
    message.metadata_mut().insert("accept-language", "sk-SK".parse().unwrap());
    let expected = crate::i18n::localized(message.metadata(), async { crate::i18n::text("server-invoice-review-failed") }).await;
    let error = documents.finalize_document(message).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(error.message(), expected);
    let failed = service::check_document(&db, &request, today).await.unwrap();
    assert_eq!(failed.provider_check(), ProviderCheck::Failed);
    assert!(!failed.can_send && failed.review_sha256.is_empty());
    let problem = failed.issues.iter().find(|issue| issue.message.contains("Bad number")).unwrap();
    assert_eq!((&*problem.table_name, &*problem.column_name), ("sales", "Number"));
    *verdict.lock().unwrap() = ProviderCheck::Passed;
    assert!(reviewed.issues.iter().any(|issue| {
        issue.path == "cac:AccountingCustomerParty/cac:Party/cac:PartyLegalEntity/cbc:CompanyID"
            && issue.severity() == api::Severity::Warning
    }));
    assert!(!reviewed.review_sha256.is_empty(), "{:?}", reviewed.issues);
    let mut invalid = mapping.clone();
    invalid.nodes.iter_mut().find(|node| node.path.ends_with("/cbc:ActualDeliveryDate")).unwrap().value = "2027-02-28".into();
    xml::service::put_mapping(&db, invalid).await.unwrap();
    let blocked = service::check_document(&db, &request, today).await.unwrap();
    assert!(blocked.review_sha256.is_empty());
    assert!(blocked.issues.iter().any(|issue| issue.path == "cbc:TaxPointDate" && issue.severity() == api::Severity::Error));
    let error = documents.finalize_document(finalize(&request, reviewed.review_sha256.clone())).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Aborted);
    xml::service::put_mapping(&db, mapping.clone()).await.unwrap();
    documents.finalize_document(finalize(&request, reviewed.review_sha256)).await.unwrap();

    let node = |path: &str| mapping.nodes.iter().position(|node| node.path == path).unwrap();
    let code = node("cbc:InvoiceTypeCode");
    let buyer = node("cbc:BuyerReference");
    mapping.nodes[code].value = "384".into();
    mapping.nodes[buyer].value = "Order-43".into();
    mapping.nodes.insert(buyer + 1, XmlMappingNode {
        path: "cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID".into(),
        value: "FA-17".into(),
        ..Default::default()
    });
    xml::service::put_mapping(&db, mapping.clone()).await.unwrap();
    let record = invoice_record(&db, "COR-18").await;
    let corrected = documents::list_documents(&db, PROFILE, Some("invoice"), None, None, Some(record), 1)
        .await.unwrap().pop().unwrap();
    assert_ne!(original.document_run_id, corrected.document_run_id);
    let request = check(&corrected);
    let stale = service::check_document(&db, &request, today).await.unwrap();
    assert!(!stale.review_sha256.is_empty(), "{:?}", stale.issues);
    assert_eq!(stale.correction.unwrap().changes[0].after, "Order-43");

    mapping.nodes[buyer].value = "Order-44".into();
    xml::service::put_mapping(&db, mapping).await.unwrap();
    let error = documents.finalize_document(finalize(&request, stale.review_sha256)).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Aborted);
    *verdict.lock().unwrap() = ProviderCheck::Unavailable;
    let current = service::check_document(&db, &request, today).await.unwrap();
    assert!(!current.review_sha256.is_empty(), "{:?}", current.issues);
    assert!(current.official_validation.is_none());
    assert_eq!(current.provider_check(), ProviderCheck::Unavailable);
    assert!(current.issues.iter().any(|issue| issue.message == crate::i18n::text("server-invoice-review-unavailable")
        && issue.severity() == api::Severity::Warning));
    let comparison = current.correction.unwrap();
    assert_eq!(comparison.original_number, "FA-17");
    assert_eq!(comparison.original_xml_sha256, sha256_hex(reviewed.xml.as_bytes()));
    assert_eq!(comparison.changes.len(), 1);
    assert_eq!(comparison.changes[0].before, "Order-42");
    assert_eq!(comparison.changes[0].after, "Order-44");
    documents.finalize_document(finalize(&request, current.review_sha256)).await.unwrap();

    let issued = service::check_document(&db, &request, today).await.unwrap();
    assert!(issued.can_send && issued.review_sha256.is_empty());
    assert_eq!(issued.correction.as_ref(), Some(&comparison));
    sqlx::query("UPDATE einvoicing_channels SET endpoint = 'https://other.invalid' WHERE name = 'out'")
        .execute(&pool).await.unwrap();
    assert_eq!(send(&request).await.unwrap_err().message(), crate::i18n::text("server-invoice-channel-changed"));
    service::put_channel(&db, channel("out", "BIS", "UBL")).await.unwrap();
    let refused = send(&request).await.unwrap();
    assert!(refused.delivery.is_none());
    let refused = refused.check.unwrap();
    assert_eq!(refused.provider_check(), ProviderCheck::Unavailable);
    assert!(refused.issues.iter().any(|issue| issue.severity() == api::Severity::Error
        && issue.message.contains("HTTP 503: SAPI-TMP-001")), "{:?}", refused.issues);
    assert!(!refused.issues.iter().any(|issue| issue.message == crate::i18n::text("server-invoice-review-unavailable")));
    assert!(seen.lock().unwrap().iter().all(|call| call.path != "/sapi/document/send"));
    *verdict.lock().unwrap() = ProviderCheck::Passed;
    let failed = send(&request).await.unwrap().delivery.unwrap();
    assert_eq!(failed.status(), api::DeliveryStatus::Unconfirmed);
    assert!(send(&request).await.unwrap().delivery.is_none());
    service::reconcile_delivery(&db, &not_accepted(PROFILE, &failed), writer.actor).await.unwrap();
    assert_eq!(seen.lock().unwrap().iter().filter(|call| call.path == "/sapi/document/send").count(), 1);
    let failed = send(&request).await.unwrap().delivery.unwrap();
    assert_eq!(failed.status(), api::DeliveryStatus::Failed);
    service::reconcile_delivery(&db, &not_accepted(PROFILE, &failed), writer.actor).await.unwrap();
    assert_eq!(seen.lock().unwrap().iter().filter(|call| call.path == "/sapi/document/send").count(), 2);
    let delivered = send(&request).await.unwrap().delivery.unwrap();
    assert_eq!(delivered.status(), api::DeliveryStatus::Accepted);
    assert!(!delivered.confirmed_at.is_empty());
    assert_eq!(delivered.document_sha256, sha256_hex(current.xml.as_bytes()));
    assert!(send(&request).await.unwrap().delivery.is_none());

    let mut tx = pool.begin().await.unwrap();
    let (_, frozen) = documents::invoice_revision_on(&mut tx, request.document_revision.as_ref().unwrap())
        .await.unwrap();
    tx.rollback().await.unwrap();
    let frozen = frozen.unwrap();
    assert_eq!(frozen.xml, current.xml);
    assert!(frozen.validation.is_none() && frozen.validation_sha256.is_none());
    assert_eq!(frozen.saved_correction().unwrap().unwrap().to_proto(), comparison);

    // A credit note has a financial effect and refers to the same original,
    // without borrowing the nonfinancial 384 comparison.
    let mut mapping = xml::service::get_mapping(&db, PROFILE, "UBL").await.unwrap();
    mapping.name = "Credit".into();
    mapping.root_element = "CreditNote".into();
    let credit_ns = crate::modules::einvoicing::received::CREDIT_NOTE;
    mapping.namespaces.iter_mut().find(|ns| ns.prefix.is_empty()).unwrap().uri = credit_ns.into();
    for node in &mut mapping.nodes {
        node.path = node.path.replace("InvoiceTypeCode", "CreditNoteTypeCode")
            .replace("InvoiceLine", "CreditNoteLine").replace("InvoicedQuantity", "CreditedQuantity");
        if node.path == "cbc:CreditNoteTypeCode" {
            node.value = "381".into();
        }
    }
    let reference = "cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID";
    mapping.nodes.iter_mut().find(|node| node.path == reference).unwrap().value = "missing".into();
    xml::service::put_mapping(&db, mapping.clone()).await.unwrap();
    service::put_format(&db, api::Format {
        name: "Credit".into(),
        root_element: "CreditNote".into(),
        namespaces: [("", credit_ns), ("cbc", CBC)]
            .map(|(prefix, uri)| api::Namespace { prefix: prefix.into(), uri: uri.into() }).into(),
        ..Default::default()
    }).await.unwrap();
    service::put_channel(&db, channel("credit", "Credit", "Credit")).await.unwrap();
    let record = invoice_record(&db, "CN-19").await;
    let credit = documents::list_documents(&db, PROFILE, Some("invoice"), None, None, Some(record), 1)
        .await.unwrap().pop().unwrap();
    let mut request = check(&credit);
    request.channel = "credit".into();
    let missing = service::check_document(&db, &request, today).await.unwrap();
    assert!(missing.review_sha256.is_empty());
    assert!(missing.issues.iter().any(|issue| issue.message == crate::i18n::text("server-correction-original")));
    mapping.nodes.iter_mut().find(|node| node.path == reference).unwrap().value = "FA-17".into();
    xml::service::put_mapping(&db, mapping).await.unwrap();
    let ready = service::check_document(&db, &request, today).await.unwrap();
    assert!(!ready.review_sha256.is_empty(), "{:?}", ready.issues);
    assert!(ready.correction.is_none());
    documents.finalize_document(finalize(&request, ready.review_sha256)).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let (_, credit) = documents::invoice_revision_on(&mut tx, request.document_revision.as_ref().unwrap())
        .await.unwrap();
    let credit = credit.unwrap();
    assert_eq!(credit.corrects_xml_sha256, Some(sha256_hex(reviewed.xml.as_bytes())));
    assert!(credit.saved_correction().unwrap().is_none());
    tx.rollback().await.unwrap();
    let sent = send(&request).await.unwrap().delivery.unwrap();
    assert_eq!(sent.status(), api::DeliveryStatus::Accepted);
    assert_eq!(sent.document_sha256, credit.xml_sha256);
    let calls = seen.lock().unwrap();
    for content in [&current.xml, &credit.xml] {
        assert!(calls.iter().filter(|call| call.path == "/sapi/document/validate" && &call.body == content).count() >= 3);
        assert!(calls.iter().any(|call| call.path == "/sapi/document/send"
            && serde_json::from_str::<serde_json::Value>(&call.body).unwrap()["payload"] == *content));
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn issued_invoices_need_action_until_they_are_sent(pool: PgPool) {
    use common::proto::kompress::document_data::{
        FinalizeDocumentRequest, GetDocumentsRequest, document_data_service_server::DocumentDataService,
    };
    use crate::auth::{jwt::Claims, middleware::AuthenticatedUser, rbac};
    use api::InvoiceSendingState as State;

    let (db, writer) = setup(&pool, &["documents_text", "xml", "einvoicing"]).await;
    let first = draft(&db).await;
    let record = invoice_record(&db, "FA-18").await;
    let second = documents::list_documents(&db, PROFILE, Some("invoice"), None, None, Some(record), 1)
        .await.unwrap().pop().unwrap();
    let mut format = service::get_format(&db, "BIS").await.unwrap();
    format.deadline_path = "cbc:IssueDate".into();
    format.deadline_days = 5;
    service::put_format(&db, format.clone()).await.unwrap();
    sqlx::query("UPDATE einvoicing_local_validators SET revision = 1, enabled = FALSE WHERE singleton")
        .execute(&pool).await.unwrap();
    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1")
        .bind(writer.actor).execute(&pool).await.unwrap();
    let object = rbac::resolve_table_object(&pool, PROFILE, "sales").await.unwrap().unwrap();
    for action in [rbac::action::READ, rbac::action::UPDATE] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, $2)")
            .bind(&object).bind(action).execute(&pool).await.unwrap();
    }
    let _ = rbac::init_rbac(&pool).await;
    rbac::reload(&pool).await.unwrap();
    let mut renamed = first.source_records[0].clone();
    renamed.table_name = "previous_sales_name".into();
    assert!(documents::grpc::may_read_sources(&pool, "accountant", &[renamed.clone()]).await.unwrap());
    renamed.table_name = "sales".into();
    renamed.table_def_id = -1;
    assert!(!documents::grpc::may_read_sources(&pool, "accountant", &[renamed]).await.unwrap());
    let claims = Claims { sub: writer.actor, exp: i64::MAX, iat: 0, epoch: 0 };
    let documents = documents::grpc::DocumentDataServiceImpl { db_pool: pool.clone() };
    let revision = |draft: &DocumentDataSnapshotRow| DocumentRevisionRequest {
        profile_name: PROFILE.into(),
        document_id: draft.document_run_id,
        expected_version_number: draft.version_number,
    };
    let revisions = [revision(&first), revision(&second)];
    assert!(service::list_sendings(&db, "accountant", PROFILE, &revisions).await.unwrap().is_empty());

    let today = jiff::civil::date(2027, 3, 1);
    let mut xml = String::new();
    for revision in &revisions {
        let checked = service::check_document(&db, &api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: "out".into(), document_revision: Some(revision.clone()),
        }, today).await.unwrap();
        assert_eq!((checked.sending_state(), checked.already_sent), (State::NotSent, false));
        assert_eq!(checked.due_date, "2027-03-06");
        let mut message = tonic::Request::new(FinalizeDocumentRequest {
            revision: Some(revision.clone()),
            pdf: None,
            invoice_xml: Some(InvoiceXmlReview { channel: "out".into(), review_sha256: checked.review_sha256 }),
        });
        message.extensions_mut().insert(claims.clone());
        documents.finalize_document(message).await.unwrap();
        if xml.is_empty() {
            xml = checked.xml;
        }
    }

    // The issue keeps its deadline when the format changes later.
    format.deadline_days = 30;
    service::put_format(&db, format).await.unwrap();
    let page = |after| api::ListInvoicesNeedingActionRequest {
        profile_name: PROFILE.into(), source_table_name: Some("sales".into()), page_size: 1, after,
    };
    let listed = service::list_needing_action(&db, "accountant", &page(None)).await.unwrap();
    assert_eq!(listed.next.as_ref(), Some(&revisions[0]));
    let [invoice] = listed.invoices.as_slice() else { panic!("one invoice on the page") };
    let sending = invoice.sending.as_ref().unwrap();
    assert_eq!((sending.state(), sending.can_send, sending.due_date.as_str()), (State::NotSent, true, "2027-03-06"));
    assert_eq!(invoice.document.as_ref().unwrap().document_id, first.document_run_id);
    let rest = service::list_needing_action(&db, "accountant", &page(listed.next)).await.unwrap();
    assert!(rest.next.is_none());
    assert_eq!(rest.invoices[0].document.as_ref().unwrap().document_id, second.document_run_id);

    // The newest document comes from a table the role cannot read.
    let hidden: i64 = sqlx::query_scalar("INSERT INTO doc_runs (schema_id) VALUES ($1) RETURNING id")
        .bind(first.schema_id).fetch_one(&pool).await.unwrap();
    sqlx::query("INSERT INTO doc_draft_cycles (schema_id, document_run_id, document_version, first_revision, last_revision)
                 VALUES ($1, $2, 1, 1, 1)")
        .bind(first.schema_id).bind(hidden).execute(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO doc_snapshots (schema_id, document_run_id, template_version_id, source_records, data, data_sha256,
             change_kind, version_number, created_at)
         SELECT schema_id, $2, template_version_id, jsonb_set(source_records, '{0,table_def_id}', '0'), data, data_sha256,
                change_kind, 1, clock_timestamp()
         FROM doc_snapshots WHERE schema_id = $1 AND id = $3",
    )
    .bind(first.schema_id).bind(hidden).bind(first.id).execute(&pool).await.unwrap();
    // The document list says when its limit left documents out, and counts
    // only what the role may read in the requested profile.
    let (own, other) = (Some(first.schema_id), Some(first.schema_id + 1));
    for (role, schema_id, limit, count, has_more) in [
        ("accountant", None, 1, 1, true), ("accountant", own, 2, 2, false),
        ("accountant", other, 1, 0, false), (rbac::GUEST, None, 1, 0, false),
    ] {
        let mut message = tonic::Request::new(GetDocumentsRequest {
            profile_name: PROFILE.into(), schema_id, limit, ..Default::default()
        });
        message.extensions_mut().insert(claims.clone());
        message.extensions_mut().insert(AuthenticatedUser { id: writer.actor, role: role.into() });
        let answer = documents.get_documents(message).await.unwrap().into_inner();
        assert_eq!((answer.documents.len(), answer.has_more), (count, has_more), "{role} {schema_id:?} {limit}");
        assert!(answer.documents.iter().all(|document| document.document_id != hidden));
    }

    // A role that cannot read the source learns nothing.
    assert!(service::list_sendings(&db, rbac::GUEST, PROFILE, &revisions).await.unwrap().is_empty());
    let hidden = service::list_needing_action(&db, rbac::GUEST, &page(None)).await.unwrap();
    assert!(hidden.invoices.is_empty() && hidden.next.is_none());

    let mut connection = db.acquire().await.unwrap();
    let channel = storage::load_channel(&mut connection, first.schema_id, "out").await.unwrap();
    let digest = sha256_hex(xml.as_bytes());
    let source = &first.source_records[0];
    let id = storage::begin_delivery(&mut connection, storage::BeginDelivery {
        sent_by: None,
        channel: &channel, schema_id: first.schema_id, table_id: source.table_def_id, record_id: source.record_id,
        source_table_ids: &[source.table_def_id], revision: &revisions[0], xml: &xml, document_sha256: &digest,
        request_sha256: &digest, evidence: Default::default(),
    }).await.unwrap().unwrap().id;
    storage::finish_delivery(&mut connection, storage::FinishDelivery {
        id, status: storage::DeliveryStatus::Accepted, http_status: 200, response: "", provider_document_id: "",
    }).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    crate::modules::einvoicing::sending::locks::resolve(&mut tx, id).await.unwrap();
    tx.commit().await.unwrap();
    drop(connection);
    let sendings = service::list_sendings(&db, "accountant", PROFILE, &revisions[..1]).await.unwrap();
    assert_eq!((sendings[0].state(), sendings[0].delivery_id), (State::Sent, Some(id)));
    assert!(sendings[0].due_date.is_empty() && !sendings[0].can_send);
    let left = service::list_needing_action(&db, "accountant", &page(None)).await.unwrap();
    assert!(left.next.is_none());
    assert_eq!(left.invoices[0].document.as_ref().unwrap().document_id, second.document_run_id);

    // A name captured before a rename must not decide access to the issue.
    use api::einvoicing_server::Einvoicing;
    sqlx::query("UPDATE table_definitions SET table_name = 'renamed_sales' WHERE id = $1")
        .bind(source.table_def_id).execute(&pool).await.unwrap();
    sqlx::query("UPDATE role_permissions SET object = $2 WHERE role = 'accountant' AND object = $1")
        .bind(object).bind(rbac::table_object(PROFILE, "renamed_sales")).execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let exchange = crate::modules::einvoicing::grpc::EinvoicingService {
        db_pool: db.clone(), indexer_tx: tokio::sync::mpsc::channel(1).0,
    };
    let mut request = tonic::Request::new(api::CheckDocumentRequest {
        profile_name: PROFILE.into(), channel: "out".into(), document_revision: Some(revisions[0].clone()),
    });
    request.extensions_mut().insert(claims.clone());
    exchange.check_document(request).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn invoice_lock_allows_another_document_and_protects_the_manual_send(pool: PgPool) {
    use common::proto::kompress::document_data::{
        FinalizeDocumentRequest, document_data_service_server::DocumentDataService,
    };
    use common::proto::kompress::tables_data::{GetTableDataRequest, PutTableDataRequest};
    use crate::auth::{jwt::Claims, rbac};
    use crate::modules::einvoicing::sending::locks;
    use crate::modules::einvoicing::tests::database::{export_blueprint, import_blueprint};
    use crate::tables_data::{self, row_locks::FreezeState};
    use storage::DeliveryStatus;

    let (db, writer) = setup(&pool, &["documents_text", "xml", "einvoicing"]).await;
    draft(&db).await;
    // Install two independent designs on the same table through a profile blueprint.
    let profile = "shared_designs";
    let note = "delivery note";
    let source = "Delivery of {{number}}";
    let hash = sha256_hex(source.as_bytes());
    let mut blueprint: serde_json::Value = serde_json::from_str(&export_blueprint(&db, PROFILE).await).unwrap();
    let designs = &mut blueprint["profile"]["documents_text"];
    let mut template = designs["templates"][0].clone();
    template["name"] = note.into();
    template["source_code"] = source.into();
    template["source_sha256"] = hash.clone().into();
    designs["templates"].as_array_mut().unwrap().push(template);
    for key in ["enabled_templates", "invoice_bindings"] {
        let mut entry = designs[key][0].clone();
        entry["template_name"] = note.into();
        entry["template_source_sha256"] = hash.clone().into();
        designs[key].as_array_mut().unwrap().push(entry);
    }
    import_blueprint(&db, profile, &blueprint.to_string(), writer.actor).await;
    let id = invoice_record_in(&db, profile, "FA-20").await;
    let get = async |name: &str| documents::list_documents(&pool, profile, Some(name), None, None, Some(id), 1)
        .await.unwrap().pop().unwrap();
    let invoice = get("invoice").await;
    let delivery_note = get(note).await;
    let schema = invoice.schema_id;
    let table = invoice.source_records[0].table_def_id;
    assert_ne!(invoice.template_version_id, delivery_note.template_version_id);
    assert_ne!(invoice.document_run_id, delivery_note.document_run_id);
    assert_eq!(delivery_note.source_records, invoice.source_records);
    let row = async || tables_data::get_table_data(&db, GetTableDataRequest {
        profile_name: profile.into(), table_name: "sales".into(), id,
    }).await.unwrap().data;
    let unlock = async || tables_data::unfreeze_row(
        &pool, profile, "sales", id, row().await["row_revision"].parse().unwrap(), Some(writer.actor), "edit",
    ).await;
    sqlx::query("UPDATE einvoicing_local_validators SET revision = 1, enabled = FALSE WHERE singleton")
        .execute(&pool).await.unwrap();
    sqlx::query("UPDATE users SET role = 'accountant' WHERE id = $1")
        .bind(writer.actor).execute(&pool).await.unwrap();
    let object = rbac::resolve_table_object(&pool, profile, "sales").await.unwrap().unwrap();
    for action in [rbac::action::READ, rbac::action::UPDATE] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, $2)")
            .bind(&object).bind(action).execute(&pool).await.unwrap();
    }
    let _ = rbac::init_rbac(&pool).await;
    rbac::reload(&pool).await.unwrap();
    let grpc = documents::grpc::DocumentDataServiceImpl { db_pool: pool.clone() };
    let revision = |number| DocumentRevisionRequest {
        profile_name: profile.into(), document_id: invoice.document_run_id, expected_version_number: number,
    };
    let check = async |version: &DocumentRevisionRequest| service::check_document(&db, &api::CheckDocumentRequest {
        profile_name: profile.into(), channel: "out".into(), document_revision: Some(version.clone()),
    }, jiff::civil::date(2027, 3, 1)).await.unwrap();
    let issue = async |version: &DocumentRevisionRequest| {
        let reviewed = check(version).await;
        assert!(!reviewed.review_sha256.is_empty(), "{:?}", reviewed.issues);
        let mut message = tonic::Request::new(FinalizeDocumentRequest {
            revision: Some(version.clone()),
            pdf: None,
            invoice_xml: Some(InvoiceXmlReview { channel: "out".into(), review_sha256: reviewed.review_sha256 }),
        });
        message.extensions_mut().insert(Claims { sub: writer.actor, exp: i64::MAX, iat: 0, epoch: 0 });
        grpc.finalize_document(message).await.unwrap();
        reviewed.xml
    };
    let first = revision(invoice.version_number);
    let original = issue(&first).await;
    let protected = row().await;
    assert_eq!(grpc.require_document(rbac::GUEST, profile, delivery_note.document_run_id, delivery_note.version_number)
        .await.unwrap_err().code(), tonic::Code::PermissionDenied);
    let mut message = tonic::Request::new(FinalizeDocumentRequest {
        revision: Some(DocumentRevisionRequest {
            profile_name: profile.into(), document_id: delivery_note.document_run_id,
            expected_version_number: delivery_note.version_number,
        }),
        pdf: None, invoice_xml: None,
    });
    message.extensions_mut().insert(Claims { sub: writer.actor, exp: i64::MAX, iat: 0, epoch: 0 });
    grpc.finalize_document(message).await.unwrap();
    assert_eq!(row().await, protected);
    let output = documents::get_document_output(&pool, profile, delivery_note.document_run_id, delivery_note.version_number)
        .await.unwrap();
    assert_eq!(output.content, b"Delivery of FA-20");
    let issued_note = get(note).await;
    assert!(issued_note.invoice_xml.is_none());
    assert_eq!(issued_note.source_records[0].row_version, get("invoice").await.source_records[0].row_version);

    assert_eq!(unlock().await.unwrap().freeze_state, FreezeState::Open);
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    tables_data::put_table_data(&pool, PutTableDataRequest {
        profile_name: profile.into(), table_name: "sales".into(), id,
        expected_revision: row().await["row_revision"].parse().unwrap(),
        data: common::cell_input::value_writes([("Number".into(), CellValue {
            kind: Some(Kind::Text("FA-21".into())),
        })]),
    }, &indexer).await.unwrap();
    let outdated = check(&first).await;
    assert_eq!(outdated.xml, original);
    assert!(outdated.issues.iter().any(|issue| issue.message == crate::i18n::text("server-invoice-newer-draft")));
    assert!(!service::list_sendings(&db, "accountant", profile, &[first.clone()]).await.unwrap()[0].can_send);
    let new = revision(get("invoice").await.history.last().unwrap().last_revision);
    let xml = issue(&new).await;
    assert_ne!(xml, original);
    assert_eq!(check(&first).await.xml, original);
    let mut tx = pool.begin().await.unwrap();
    let old_number_key = documents::invoice_revision_on(&mut tx, &first).await.unwrap()
        .1.unwrap().number_key.unwrap();
    let other = Sources { schema_id: schema, table_id: table, record_id: id + 1, tables: &[table] };
    assert!(storage::original_invoice(&mut tx, &other, &old_number_key, None).await.unwrap().is_none());
    tx.rollback().await.unwrap();

    // Exercise the reservation and outcome without contacting the provider.
    let digest = sha256_hex(xml.as_bytes());
    let reserve = async || {
        let mut tx = pool.begin().await.unwrap();
        storage::lock_for_send(&mut tx, schema, "out", &new).await.unwrap();
        let channel = storage::load_channel(&mut tx, schema, "out").await.unwrap();
        let reservation = storage::begin_delivery(&mut tx, storage::BeginDelivery {
            sent_by: Some(writer.actor),
            channel: &channel, schema_id: schema, table_id: table, record_id: id,
            source_table_ids: &[table], revision: &new, xml: &xml, document_sha256: &digest,
            request_sha256: &digest, evidence: Default::default(),
        }).await.unwrap().unwrap();
        locks::reserve(&mut tx, &new, reservation.key, Some(writer.actor)).await.unwrap();
        tx.commit().await.map_err(crate::error::database).unwrap();
        reservation.id
    };
    let finish = async |id, status| {
        let mut tx = pool.begin().await.unwrap();
        storage::finish_delivery(&mut tx, storage::FinishDelivery {
            id, status, http_status: 200, response: "", provider_document_id: "",
        }).await.unwrap();
        locks::resolve(&mut tx, id).await.unwrap();
        tx.commit().await.unwrap();
    };
    finish(reserve().await, DeliveryStatus::Rejected).await;
    // A rejection leaves the manual lock in place until the user unlocks.
    assert_eq!(unlock().await.unwrap().freeze_state, FreezeState::Open);
    tables_data::freeze_row(&pool, profile, "sales", id, row().await["row_revision"].parse().unwrap(),
        Some(writer.actor), "review").await.unwrap();
    let before_send = row().await["row_revision"].parse().unwrap();
    let pending = reserve().await;
    assert!(tables_data::unfreeze_row(&pool, profile, "sales", id, before_send, Some(writer.actor), "stale")
        .await.is_err());
    let error = unlock().await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-invoice-unlock-dispatch");
    finish(pending, DeliveryStatus::Accepted).await;
    let error = unlock().await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-row-lock-sealed-permanent");
    let mut tx = pool.begin().await.unwrap();
    let locks = tables_data::row_locks::list_row_locks(&mut tx, schema, table, id).await.unwrap();
    assert!(locks.iter().any(|lock| lock.lock_level == tables_data::row_locks::RowLockLevel::Sealed));
}

#[sqlx::test(migrations = false)]
async fn duplicate_review_counts_only_the_latest_live_credit_with_confirmed_delivery(pool: PgPool) {
    use storage::{BeginDelivery, DeliveryStatus, FinishDelivery};
    let (db, _) = setup(&pool, &["documents_text", "xml", "einvoicing"]).await;
    let mut candidate = draft(&db).await;
    let schema = candidate.schema_id;
    let table = candidate.source_records[0].table_def_id;
    let mut shared = candidate.source_records[0].clone();
    shared.collection_link_column_id = Some(1);
    candidate.source_records.push(shared.clone());
    let original = invoice_record(&db, "FA-18").await;
    let credit = invoice_record(&db, "CN-1").await;
    let xml = include_str!("../local_validation/validator_sample.xml");
    let digest = sha256_hex(xml.as_bytes());
    let note = xml.replace("Invoice", "CreditNote").replace("380", "381");
    let mut connection = pool.acquire().await.unwrap();
    let channel = storage::load_channel(&mut connection, schema, "out").await.unwrap();
    let issue = async |record: i64, data: &str, corrects: Option<&str>| {
        let sources = serde_json::json!([{"table_def_id": table, "record_id": record}, shared]);
        sqlx::query_scalar::<_, i64>(
            "UPDATE doc_draft_cycles cycle SET issued_sources = $3, invoice_xml = $4, invoice_xml_sha256 = $5,
                    corrects_xml_sha256 = $6, finalized_at = clock_timestamp(), invoice_number_key = $7
             FROM doc_snapshots snapshot
             WHERE cycle.schema_id = $1 AND snapshot.schema_id = cycle.schema_id AND snapshot.document_run_id = cycle.document_run_id
               AND (snapshot.source_records->0->>'record_id')::bigint = $2 RETURNING cycle.document_run_id",
        ).bind(schema).bind(record).bind(sources).bind(data).bind(sha256_hex(data.as_bytes())).bind(corrects)
            .bind(record.to_string()).fetch_one(&pool).await.unwrap()
    };
    let original_run = issue(original, xml, None).await;
    let credit_run = issue(credit, &note, Some(&digest)).await;
    let blocked = async || {
        let mut tx = pool.begin().await.unwrap();
        already_invoiced(&mut tx, &candidate).await.unwrap()
    };
    let deliver = async |record, run, body: &str, status| {
        let revision = DocumentRevisionRequest {
            profile_name: PROFILE.into(), document_id: run, expected_version_number: 1,
        };
        let mut connection = pool.acquire().await.unwrap();
        let hash = sha256_hex(body.as_bytes());
        let id = storage::begin_delivery(&mut connection, BeginDelivery {
            sent_by: None,
            channel: &channel, schema_id: schema, table_id: table, source_table_ids: &[table],
            record_id: record, revision: &revision, xml: body, document_sha256: &hash,
            request_sha256: &hash, evidence: Default::default(),
        }).await.unwrap().unwrap().id;
        storage::finish_delivery(&mut connection, FinishDelivery {
            id, status, http_status: 0, response: "", provider_document_id: "",
        }).await.unwrap();
        id
    };
    assert!(blocked().await, "issued but unsent credit");
    let id = deliver(credit, credit_run, &note, DeliveryStatus::Accepted).await;
    assert!(blocked().await, "an accepted upload still needs confirmation");
    let mut tx = pool.begin().await.unwrap();
    crate::modules::einvoicing::sending::locks::resolve(&mut tx, id).await.unwrap();
    tx.commit().await.unwrap();
    assert!(!blocked().await, "sent in full");
    let source = crate::catalog::shared::table_source::load(&mut *connection, table).await.unwrap();
    let set_deleted = async |id: i64, deleted: bool| {
        sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {} SET deleted = $2 WHERE id = $1 AND {}",
            source.physical_relation(), source.scope_predicate())))
            .bind(id).bind(deleted).execute(&pool).await.unwrap();
    };
    set_deleted(credit, true).await;
    assert!(blocked().await, "deleted credit");
    set_deleted(credit, false).await;
    let supersede = async |run, body: Option<&str>, corrects: Option<&str>| {
        sqlx::query(
            "INSERT INTO doc_draft_cycles (schema_id, document_run_id, document_version, first_revision, last_revision,
                 issued_sources, invoice_xml, invoice_xml_sha256, corrects_xml_sha256, finalized_at)
             SELECT schema_id, document_run_id, 2, 2, 2, issued_sources, $3, $4, $5, clock_timestamp()
             FROM doc_draft_cycles WHERE schema_id = $1 AND document_run_id = $2",
        ).bind(schema).bind(run).bind(body).bind(body.map(|xml| sha256_hex(xml.as_bytes()))).bind(corrects)
            .execute(&pool).await.unwrap();
    };
    supersede(credit_run, Some(&note), Some(&digest)).await;
    assert!(blocked().await, "delivery belongs to the superseded edition");
    supersede(original_run, None, None).await;
    let sources = Sources { schema_id: schema, table_id: table, record_id: credit, tables: &[table] };
    assert_eq!(storage::original_invoice(&mut connection, &sources, &original.to_string(), None)
        .await.unwrap().as_deref(), Some(xml));
    deliver(original, original_run, xml, DeliveryStatus::Rejected).await;
    assert!(blocked().await);
    set_deleted(original, true).await;
    assert!(!blocked().await, "deleted after rejection");
    let id = deliver(original, original_run, xml, DeliveryStatus::Accepted).await;
    assert!(!blocked().await, "deleted before confirmation");
    let mut tx = pool.begin().await.unwrap();
    crate::modules::einvoicing::sending::locks::resolve(&mut tx, id).await.unwrap();
    tx.commit().await.unwrap();
    assert!(blocked().await, "confirmation of an older issue survives deletion");
    set_deleted(original, false).await;
    let mut root = candidate.source_records[0].clone();
    root.record_id = original;
    let issue = InvoiceIssue { review: Default::default(), local: None };
    let mut tx = pool.begin().await.unwrap();
    let error = issue.lock_source(&mut tx, &root, &source, uuid::Uuid::new_v4()).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-invoice-delivery-lock");
}

#[tokio::test]
async fn issued_local_validation_reports_unavailability() {
    let dir = tempfile::tempdir().unwrap();
    let mut checked = Checked::default();
    checked.validate_local("<Invoice/>", LocalValidators::test_helper(dir.path(), "exit 1")).await;
    assert_eq!(checked.provider_check, ProviderCheck::Unavailable);
}

#[sqlx::test(migrations = false)]
async fn foreign_header_errors_are_review_findings(pool: PgPool) {
    let (db, _) = setup(&pool, &["documents_text", "xml", "einvoicing"]).await;
    let draft = draft(&db).await;
    let mut mapping = xml::service::get_mapping(&db, PROFILE, "UBL").await.unwrap();
    for node in &mut mapping.nodes {
        if node.path.ends_with("/cbc:IdentificationCode") {
            node.value = "CZ".into();
        } else if node.path == "cbc:IssueDate" {
            node.value = "2027-02-31".into();
        }
    }
    let request = api::CheckDocumentRequest {
        profile_name: PROFILE.into(), channel: "out".into(),
        document_revision: Some(DocumentRevisionRequest {
            profile_name: PROFILE.into(), document_id: draft.document_run_id,
            expected_version_number: draft.version_number,
        }),
    };
    for (path, key) in [("cbc:IssueDate", "server-invoice-issue-date"), ("cbc:ID", "server-invoice-number")] {
        xml::service::put_mapping(&db, mapping.clone()).await.unwrap();
        let response = service::check_document(&db, &request, jiff::civil::date(2027, 3, 1)).await.unwrap();
        assert!(response.review_sha256.is_empty());
        assert!(response.issues.iter().any(|issue| issue.path == path && issue.severity() == api::Severity::Error
            && issue.message == crate::i18n::text(key)), "{:?}", response.issues);
        mapping.nodes.retain(|node| node.path != "cbc:ID");
        mapping.nodes.iter_mut().find(|node| node.path == "cbc:IssueDate").unwrap().value = "2027-03-01".into();
    }
}

#[sqlx::test(migrations = false)]
async fn send_preserves_account_and_validation_errors(pool: PgPool) {
    use crate::modules::einvoicing::tests::database::{EXPECTED, access_point, sapi_stub};
    let (endpoint, _) = sapi_stub(Box::new(|request, earlier| {
        if request.path == "/sapi/document/validate" {
            (200, "invalid".into())
        } else {
            access_point(request, earlier)
        }
    })).await;
    for (protocol, key) in [
        (Protocol::Ipostar, "server-postman-account"),
        (Protocol::SapiSk, "server-invoice-provider-invalid-report"),
    ] {
        let channel = Channel {
            id: 1, name: "out".into(), format: "BIS".into(), mapping: "UBL".into(), table_id: 1,
            endpoint: endpoint.clone(), headers: Default::default(), protocol, credit: None,
            credentials: [("client_id".into(), "erp".into()), ("client_secret".into(), "secret".into()), ("api_key".into(), "secret".into())].into(),
            participant_id: "0245:2020123456".into(), disabled: false,
        };
        let mut checked = Checked { requires_provider: true, ..Default::default() };
        checked.validate_external(&pool, PROFILE, 1, &channel, EXPECTED, LocalValidators::default(), ValidationPhase::Send).await;
        assert!(!checked.can_send());
        assert_eq!(checked.issues.len(), 1);
        assert_eq!(checked.issues[0].severity, Severity::Error);
        assert_eq!(checked.issues[0].message, crate::i18n::text(key));
    }
}
