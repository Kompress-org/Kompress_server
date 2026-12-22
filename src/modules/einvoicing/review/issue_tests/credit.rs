use super::*;
use crate::auth::{jwt::Claims, rbac};
use crate::modules::einvoicing::{
    grpc::EinvoicingService,
    received::CREDIT_NOTE,
    tests::database::{export_blueprint, import_blueprint, insert},
};
use crate::modules::xml::tests::database::create_table;
use common::proto::kompress::{
    document_data::{FinalizeDocumentRequest, document_data_service_server::DocumentDataService},
    einvoicing::einvoicing_server::Einvoicing,
    tables_data::{GetTableDataRequest, PutTableDataRequest},
};

fn request<T>(actor: uuid::Uuid, value: T) -> tonic::Request<T> {
    let mut message = tonic::Request::new(value);
    message.extensions_mut().insert(Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    message
}

async fn design(db: &DatabaseContext, name: &str, lines: &str, linked: bool) {
    let template = documents::register_document_template_version(
        db,
        documents::DocumentTemplateVersionInput {
            template_name: name.into(),
            input_table_name: name.into(),
            format: documents::DocumentFormat::PlainText,
            source_code: "{{number}} {{kind}} {{original}} {{issued}} {{date}} {{currency}} {{memo}} {{#items}}{{name}}{{/items}}"
                .into(),
            renderer_version: common::text_template::VERSION.into(),
            pdf_layout: None,
            created_by: None,
        },
    )
    .await
    .unwrap();
    let column = |name: &str, kind: &str| td::ColumnDefinition {
        name: name.into(),
        field_type: kind.into(),
        ..Default::default()
    };
    let table = |name: &str, scope: &str, columns: Vec<td::ColumnDefinition>| {
        td::InvoiceTemplateTableDefinition {
            collection_path: scope.into(),
            definition: Some(td::PostTableDefinitionRequest {
                profile_name: PROFILE.into(),
                table_name: name.into(),
                row_display_columns: columns
                    .first()
                    .map(|c| c.name.clone())
                    .into_iter()
                    .collect(),
                columns,
                ..Default::default()
            }),
        }
    };
    let mut root = vec![
        column("Number", "text"),
        column("Kind", "text"),
        column("Original", "text"),
        column("Day", "date"),
        column("Date", "date"),
        column("Currency", "text"),
        column("Memo", "text"),
    ];
    let mut detail = vec![];
    if linked {
        root.push(column("Job", "link(jobs)"));
    } else {
        detail.push(column("Product", "text"));
        detail.push(td::ColumnDefinition {
            required: true,
            ..column("Owner", &format!("link({name})"))
        });
    }
    crate::table_definition::apply_invoice_template_table(
        db,
        td::ApplyInvoiceTemplateTableRequest {
            profile_name: PROFILE.into(),
            template_name: name.into(),
            template_version_id: template.id,
            tables: vec![table(name, "", root), table(lines, "items[]", detail)],
            field_bindings: [
                ("number", "Number"),
                ("kind", "Kind"),
                ("original", "Original"),
                ("issued", "Day"),
                ("date", "Date"),
                ("currency", "Currency"),
                ("memo", "Memo"),
                ("items[].name", "Product"),
            ]
            .into_iter()
            .map(|(path, col)| td::InvoiceTemplateFieldBinding {
                field_path: path.into(),
                column_name: col.into(),
                collection_path: if path.starts_with("items") {
                    "items[]".into()
                } else {
                    String::new()
                },
                ..Default::default()
            })
            .collect(),
        },
    )
    .await
    .unwrap();
}

async fn mapping(db: &DatabaseContext, credit: bool, table: &str, lines: &str, owner: &str) {
    let mut nodes = Vec::new();
    sample_nodes(
        &xml::parse(include_str!("../../local_validation/validator_sample.xml")).unwrap(),
        "",
        &mut nodes,
    );
    let (root, uri) = if credit {
        ("CreditNote", CREDIT_NOTE)
    } else {
        ("Invoice", INVOICE)
    };
    for node in &mut nodes {
        match node.path.as_str() {
            "cbc:IssueDate" => {
                node.column = "Date".into();
                node.value.clear();
            }
            "cac:TaxTotal/cbc:TaxAmount/@currencyID" | "cac:LegalMonetaryTotal/cbc:PayableAmount/@currencyID" => {
                node.column = "Currency".into();
                node.value.clear();
            }
            "cbc:InvoiceTypeCode" => {
                node.column = "Kind".into();
                node.value.clear();
            }
            "cac:InvoiceLine/cac:Item/cbc:Name" => {
                node.column = "Product".into();
                node.value.clear();
            }
            _ => {}
        }
        if credit {
            node.path = node
                .path
                .replace("InvoiceTypeCode", "CreditNoteTypeCode")
                .replace("InvoiceLine", "CreditNoteLine")
                .replace("InvoicedQuantity", "CreditedQuantity");
        }
    }
    if credit {
        nodes.retain(|n| n.path != "cbc:DueDate");
        for (field, column) in [("ID", "Original"), ("IssueDate", "Day")] {
            nodes.push(XmlMappingNode {
                path: format!("cac:BillingReference/cac:InvoiceDocumentReference/cbc:{field}"),
                column: column.into(),
                ..Default::default()
            });
        }
    }
    nodes.insert(
        0,
        XmlMappingNode {
            path: format!("cac:{root}Line"),
            column: owner.into(),
            repeat_table: lines.into(),
            ..Default::default()
        },
    );
    xml::service::put_mapping(
        db,
        XmlMapping {
            profile_name: PROFILE.into(),
            name: root.into(),
            table_name: table.into(),
            root_element: root.into(),
            namespaces: [("", uri), ("cac", CAC), ("cbc", CBC)]
                .map(|(prefix, uri)| XmlNamespace {
                    prefix: prefix.into(),
                    uri: uri.into(),
                })
                .into(),
            nodes,
        },
    )
    .await
    .unwrap();
    service::put_format(
        db,
        api::Format {
            name: root.into(),
            root_element: root.into(),
            namespaces: vec![api::Namespace {
                prefix: String::new(),
                uri: uri.into(),
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

async fn scenario(pool: PgPool, linked: bool) {
    let (db, writer) = setup(&pool, &["documents_text", "xml", "einvoicing"]).await;
    let actor = writer.actor;
    let (target, details) = if linked {
        ("notes", "returns")
    } else {
        ("sales", "sold")
    };
    if linked {
        create_table(&db, "jobs", &[("Name", "text")]).await;
        create_table(&db, "sold", &[("Product", "text"), ("Job", "link(jobs)")]).await;
        design(&db, target, details, false).await;
    }
    design(&db, "sales", "sold", linked).await;
    mapping(
        &db,
        false,
        "sales",
        "sold",
        if linked { "Job" } else { "Owner" },
    )
    .await;
    mapping(&db, true, target, details, "Owner").await;
    let channel = service::put_channel(
        &db,
        api::Channel {
            profile_name: PROFILE.into(),
            name: "out".into(),
            format: "Invoice".into(),
            mapping: "Invoice".into(),
            credit_note_mapping: "CreditNote".into(),
            credit_note_format: "CreditNote".into(),
            protocol: api::Protocol::HttpPost.into(),
            endpoint: "https://example.invalid".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(channel.credit_note_mapping, "CreditNote");
    if !linked {
        let error = sqlx::query("UPDATE einvoicing_channels SET credit_note_format_id = NULL WHERE name = 'out'")
            .execute(&pool).await.unwrap_err();
        assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("23514"));
        let json = export_blueprint(&db, PROFILE).await;
        import_blueprint(&db, "copy", &json, actor).await;
        let mut copied = service::list_channels(&db, "copy").await.unwrap();
        assert_eq!(copied.len(), 1);
        copied[0].profile_name = PROFILE.into();
        assert_eq!(copied[0], channel);
    }
    let insert_item = async |owner: &str, id: i64| {
        insert(
            &db,
            PROFILE,
            "sold",
            &[("Product", "Original"), (owner, &id.to_string())],
        )
        .await
    };
    let (job, item) = if linked {
        let job = insert(&db, PROFILE, "jobs", &[("Name", "Order")]).await;
        (job.to_string(), Some(insert_item("Job", job).await))
    } else {
        (String::new(), None)
    };
    let sale = insert(
        &db,
        PROFILE,
        "sales",
        &[("Number", "FA-1"), ("Kind", "380"), ("Job", &job),
          ("Date", "2027-03-01"), ("Currency", "EUR"), ("Memo", "Agreed")],
    )
    .await;
    if !linked {
        insert_item("Owner", sale).await;
    }
    sqlx::query("UPDATE users SET role='accountant', timezone='Pacific/Kiritimati' WHERE id=$1")
        .bind(actor)
        .execute(&pool)
        .await
        .unwrap();
    for name in if linked {
        vec!["sales", "jobs", "sold", "notes"]
    } else {
        vec!["sales"]
    } {
        let object = rbac::resolve_table_object(&pool, PROFILE, name)
            .await
            .unwrap()
            .unwrap();
        for action in [rbac::action::READ, rbac::action::UPDATE] {
            sqlx::query(
                "INSERT INTO role_permissions (role, object, action) VALUES ('accountant',$1,$2)",
            )
            .bind(&object)
            .bind(action)
            .execute(&pool)
            .await
            .unwrap();
        }
    }
    let _ = rbac::init_rbac(&pool).await;
    rbac::reload(&pool).await.unwrap();
    let (indexer_tx, mut rx) = tokio::sync::mpsc::channel(64);
    let exchange = EinvoicingService {
        db_pool: db.clone(),
        indexer_tx: indexer_tx.clone(),
    };
    let docs = documents::grpc::DocumentDataServiceImpl {
        db_pool: pool.clone(),
    };
    let get = async |table: &str, id| {
        documents::list_documents(&db, PROFILE, None, None, Some(table), Some(id), 1)
            .await
            .unwrap()
            .pop()
            .unwrap()
    };
    let revision = |doc: &DocumentDataSnapshotRow| DocumentRevisionRequest {
        profile_name: PROFILE.into(),
        document_id: doc.document_run_id,
        expected_version_number: doc.version_number,
    };
    let issue = async |draft: &DocumentDataSnapshotRow| {
        let review = exchange
            .check_document(request(
                actor,
                api::CheckDocumentRequest {
                    profile_name: PROFILE.into(),
                    channel: "out".into(),
                    document_revision: Some(revision(draft)),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(!review.review_sha256.is_empty(), "{:?}", review.issues);
        docs.finalize_document(request(
            actor,
            FinalizeDocumentRequest {
                revision: Some(revision(draft)),
                pdf: None,
                invoice_xml: Some(InvoiceXmlReview {
                    channel: "out".into(),
                    review_sha256: review.review_sha256,
                }),
            },
        ))
        .await
        .unwrap();
        review.xml
    };
    let invoice = get("sales", sale).await;
    let xml = issue(&invoice).await;
    let create = async || {
        exchange
            .create_credit_note(request(
                actor,
                api::CreateCreditNoteRequest {
                    document_revision: Some(revision(&invoice)),
                },
            ))
            .await
    };
    assert_eq!(
        create().await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    let confirm = async |doc: &DocumentDataSnapshotRow, content: &str| {
        let mut connection = db.acquire().await.unwrap();
        let channel = storage::load_channel(&mut connection, doc.schema_id, "out")
            .await
            .unwrap();
        let digest = sha256_hex(content.as_bytes());
        let root = &doc.source_records[0];
        let id = storage::begin_delivery(
            &mut connection,
            storage::BeginDelivery {
                channel: &channel,
                schema_id: doc.schema_id,
                table_id: root.table_def_id,
                record_id: root.record_id,
                source_table_ids: &[root.table_def_id],
                revision: &revision(doc),
                xml: content,
                document_sha256: &digest,
                request_sha256: &digest,
                evidence: Default::default(),
            },
        )
        .await
        .unwrap()
        .unwrap()
        .id;
        storage::finish_delivery(
            &mut connection,
            storage::FinishDelivery {
                id,
                status: storage::DeliveryStatus::Accepted,
                http_status: 200,
                response: "",
                provider_document_id: "",
            },
        )
        .await
        .unwrap();
    };
    let can_credit = async |doc: &DocumentDataSnapshotRow| {
        service::list_sendings(&db, "accountant", PROFILE, &[revision(doc)])
            .await
            .unwrap()[0]
            .can_credit
    };
    assert!(!can_credit(&invoice).await);
    confirm(&invoice, &xml).await;
    assert!(can_credit(&invoice).await);
    assert_eq!(
        create().await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    let object = rbac::resolve_table_object(&pool, PROFILE, target)
        .await
        .unwrap()
        .unwrap();
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('accountant',$1,'insert')",
    )
    .bind(&object)
    .execute(&pool)
    .await
    .unwrap();
    rbac::reload(&pool).await.unwrap();
    let edit = async |table: &str, id, column: &str, text: &str| {
        let row = crate::tables_data::get_table_data(
            &db,
            GetTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                id,
            },
        )
        .await
        .unwrap();
        crate::tables_data::put_table_data(
            &db,
            PutTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                id,
                expected_revision: row.data["row_revision"].parse().unwrap(),
                data: common::cell_input::value_writes([(
                    column.into(),
                    CellValue {
                        kind: Some(Kind::Text(text.into())),
                    },
                )]),
            },
            &indexer_tx,
        )
        .await
        .unwrap();
    };
    if let Some(item) = item {
        edit("sold", item, "Product", "Changed").await;
        mapping(&db, true, "sales", "sold", "Job").await;
        let error = create().await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("sales"));

        create_table(
            &db,
            "memo",
            &[
                ("Number", "text"),
                ("Original", "text"),
                ("Day", "date"),
                ("Date", "date"),
                ("Currency", "text"),
                ("Kind", "text"),
            ],
        )
        .await;
        create_table(
            &db,
            "memo_rows",
            &[("Product", "text"), ("Owner", "link(memo)")],
        )
        .await;
        mapping(&db, true, "memo", "memo_rows", "Owner").await;
        for table in ["memo", "memo_rows"] {
            let object = rbac::resolve_table_object(&pool, PROFILE, table)
                .await
                .unwrap()
                .unwrap();
            sqlx::query(
                "INSERT INTO role_permissions (role, object, action) VALUES ('accountant',$1,$2)",
            )
            .bind(object)
            .bind(rbac::action::INSERT)
            .execute(&pool)
            .await
            .unwrap();
        }
        rbac::reload(&pool).await.unwrap();
        assert_eq!(create().await.unwrap_err().message(), crate::i18n::text("server-credit-design"));
        mapping(&db, true, target, details, "Owner").await;
    }
    if linked {
        let table = crate::catalog::shared::table_resolution::resolve_visible_table(&db, PROFILE, target).await.unwrap();
        crate::table_script::post_table_script(&db, common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: table.table_definition_id,
            target_column: "Memo".into(),
            script: r#"(steel_get_column "Kind")"#.into(),
            enforcement: common::blueprint::ScriptEnforcement::Overridable.to_proto(),
            ..Default::default()
        }).await.unwrap();
    } else {
        sqlx::raw_sql(
            "CREATE SEQUENCE credit_attempt;
             CREATE FUNCTION fail_first_credit() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF nextval('credit_attempt') = 1 THEN
                     RAISE EXCEPTION 'could not serialize access' USING ERRCODE = '40001';
                 END IF;
                 RETURN NEW;
             END $$;
             CREATE CONSTRAINT TRIGGER fail_first_credit AFTER INSERT ON doc_draft_cycles
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_first_credit();"
        ).execute(&pool).await.unwrap();
    }
    while rx.try_recv().is_ok() {}
    let note = create().await.unwrap().into_inner();
    assert_eq!(note.table_name, target);
    let mut indexed = Vec::new();
    while let Ok(command) = rx.try_recv() {
        if let crate::search::IndexCommand::BulkAddOrUpdate(data) = command {
            indexed.push(data.table_name);
        }
    }
    assert_eq!(indexed, [target, details]);
    let first = get(target, note.record_id).await;
    let today = jiff::Timestamp::now().in_tz("Pacific/Kiritimati").unwrap().date();
    assert_eq!((&first.data["date"], &first.data["currency"], &first.data["memo"]),
        (&serde_json::json!(today.to_string()), &serde_json::json!("EUR"), &serde_json::json!("Agreed")));
    assert_eq!(first.data["number"], "");
    assert_eq!(first.data["kind"], "381");
    assert_eq!(first.data["original"], "FA-1");
    assert_eq!(first.data["issued"], "2027-03-01");
    assert_eq!(first.data["items"][0]["name"], "Original");
    edit(target, note.record_id, "Number", "CN-1").await;
    let draft = get(target, note.record_id).await;
    if !linked {
        let mut padded = get(target, note.record_id).await;
        padded.data["kind"] = serde_json::json!(" 381 ");
        let mut conn = db.acquire().await.unwrap();
        let channel = storage::load_channel(&mut conn, padded.schema_id, "out").await.unwrap();
        assert_eq!(channel.for_document(&mut conn, &padded).await.unwrap().mapping, "CreditNote");
    }
    // Issue half the invoice. The second credit may still be reviewed in
    // full until the first is confirmed sent.
    let full = xml::service::get_mapping(&db, PROFILE, "CreditNote")
        .await
        .unwrap();
    let mut half = full.clone();
    for node in &mut half.nodes {
        match node.value.as_str() {
            "2" => node.value = "1".into(),
            "20.00" => node.value = "10.00".into(),
            "4.60" => node.value = "2.30".into(),
            "24.60" => node.value = "12.30".into(),
            _ => {}
        }
    }
    xml::service::put_mapping(&db, half.clone()).await.unwrap();
    let content = issue(&draft).await;
    xml::service::put_mapping(&db, full).await.unwrap();
    assert!(content.contains("<CreditNote "));
    let next = create().await.unwrap().into_inner();
    edit(target, next.record_id, "Number", "CN-2").await;
    let second = get(target, next.record_id).await;
    let check = async || {
        exchange
            .check_document(request(
                actor,
                api::CheckDocumentRequest {
                    profile_name: PROFILE.into(),
                    channel: "out".into(),
                    document_revision: Some(revision(&second)),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
    };
    assert!(!check().await.review_sha256.is_empty());
    confirm(&draft, &content).await;
    assert!(!can_credit(&draft).await);
    assert!(
        check()
            .await
            .issues
            .iter()
            .any(|issue| issue.message == crate::i18n::text("server-credit-limit"))
    );
    xml::service::put_mapping(&db, half).await.unwrap();
    assert!(!check().await.review_sha256.is_empty());
    if linked {
        let object = rbac::resolve_table_object(&pool, PROFILE, "sales")
            .await
            .unwrap()
            .unwrap();
        sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND object = $1 AND action = 'read'")
            .bind(object).execute(&pool).await.unwrap();
        rbac::reload(&pool).await.unwrap();
        assert!(check().await.review_sha256.is_empty());
        let target = rbac::resolve_table_object(&pool, PROFILE, target).await.unwrap().unwrap();
        sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND object = $1 AND action = 'read'")
            .bind(target).execute(&pool).await.unwrap();
        rbac::reload(&pool).await.unwrap();
        let stale = exchange.create_credit_note(request(actor, api::CreateCreditNoteRequest {
            document_revision: Some(revision(&first)),
        })).await.unwrap_err();
        assert_eq!(stale.code(), tonic::Code::PermissionDenied);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn credit_account_owned(pool: PgPool) {
    scenario(pool, false).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn credit_account_separate_linked(pool: PgPool) {
    scenario(pool, true).await;
}
