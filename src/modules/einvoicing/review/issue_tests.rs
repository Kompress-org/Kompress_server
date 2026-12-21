use std::time::Duration;

use common::proto::kompress::common::{CellValue, cell_value::Kind};
use common::proto::kompress::einvoicing as api;
use common::proto::kompress::table_definition as td;
use common::proto::kompress::tables_data::PostTableDataRequest;
use common::proto::kompress::xml::{XmlMapping, XmlMappingNode, XmlNamespace};
use sqlx::postgres::PgPoolOptions;
use tokio::time::{sleep, timeout};

use super::*;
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
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let record = crate::tables_data::post_table_data(
        db,
        PostTableDataRequest {
            profile_name: PROFILE.into(),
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

async fn draft(db: &DatabaseContext) -> DocumentDataSnapshotRow {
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
            namespaces: vec![api::Namespace {
                prefix: String::new(),
                uri: INVOICE.into(),
            }],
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
    assert!(issue.local.as_ref().unwrap().checked.official.is_some());
    let mut tx = single.begin().await.unwrap();
    let stale = issue.freeze(&mut tx, &draft).await.unwrap_err();
    assert_eq!(stale.code(), tonic::Code::Aborted);
    tx.rollback().await.unwrap();

    service::put_channel(&db, channel.to_proto(PROFILE))
        .await
        .unwrap();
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

    // Even matching metadata cannot authorize different helper input bytes.
    let mut different = result;
    different.invoice.xml.push(' ');
    let issue = InvoiceIssue {
        review,
        local: Some(different),
    };
    let mut tx = single.begin().await.unwrap();
    let stale = issue.freeze(&mut tx, &draft).await.unwrap_err();
    assert_eq!(stale.code(), tonic::Code::Aborted);
    tx.rollback().await.unwrap();
    single.close().await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn issue_a_reviewed_correction_without_a_local_validator(pool: PgPool) {
    use common::proto::kompress::document_data::{
        FinalizeDocumentRequest, document_data_service_server::DocumentDataService,
    };
    use crate::auth::{jwt::Claims, rbac};

    let (db, writer) = setup(&pool, &["documents_text", "xml", "einvoicing"]).await;
    let original = draft(&db).await;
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
        record_id: 0,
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
    let request = check(&original);
    let mut mapping = xml::service::get_mapping(&db, PROFILE, "UBL").await.unwrap();
    mapping.nodes.retain(|node| node.path != "cbc:DueDate");
    xml::service::put_mapping(&db, mapping.clone()).await.unwrap();
    let reviewed = service::check_document(&db, &request, today).await.unwrap();
    assert!(reviewed.correction.is_none());
    for path in ["cbc:DueDate", "cac:AccountingCustomerParty/cac:Party"] {
        assert!(reviewed.issues.iter().any(|issue| issue.path == path && issue.severity() == api::Severity::Warning));
    }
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
    let current = service::check_document(&db, &request, today).await.unwrap();
    assert!(!current.review_sha256.is_empty(), "{:?}", current.issues);
    assert!(current.official_validation.is_none());
    assert!(!current.can_send); // Direct HTTP cannot bypass provider validation.
    let provider_required = crate::i18n::text("server-invoice-provider-required");
    assert!(current.issues.iter().any(|issue| issue.message == provider_required
        && issue.severity() == api::Severity::Warning));
    let comparison = current.correction.unwrap();
    assert_eq!(comparison.original_number, "FA-17");
    assert_eq!(comparison.original_xml_sha256, sha256_hex(reviewed.xml.as_bytes()));
    assert_eq!(comparison.changes.len(), 1);
    assert_eq!(comparison.changes[0].before, "Order-42");
    assert_eq!(comparison.changes[0].after, "Order-44");
    documents.finalize_document(finalize(&request, current.review_sha256)).await.unwrap();

    let issued = service::check_document(&db, &request, today).await.unwrap();
    assert!(!issued.can_send && issued.review_sha256.is_empty());
    assert!(issued.issues.iter().any(|issue| issue.message == provider_required
        && issue.severity() == api::Severity::Error));

    let mut tx = pool.begin().await.unwrap();
    let (_, frozen) = documents::invoice_revision_on(&mut tx, request.document_revision.as_ref().unwrap())
        .await.unwrap();
    tx.rollback().await.unwrap();
    let frozen = frozen.unwrap();
    assert_eq!(frozen.xml, current.xml);
    assert!(frozen.validation.is_none() && frozen.validation_sha256.is_none());
    assert_eq!(frozen.saved_correction().unwrap().unwrap().to_proto(), comparison);
}
