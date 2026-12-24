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
