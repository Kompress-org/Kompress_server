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
    tables_data::{DeleteTableDataRequest, GetTableDataRequest, PutTableDataRequest},
};

const INVOICE_DATE: &str = "2024-03-01";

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
            source_code: "{{number}} {{kind}} {{original}} {{issued}} {{date}} {{currency}} {{memo}} {{jobs.Customer.Name}} {{#items}}{{name}} {{sku}} {{label}}{{/items}}"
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
    if name == "notes" {
        root.push(column("Customer name", "text"));
    } else {
        root.push(td::ColumnDefinition {
            link_mode: td::LinkMode::Copied.into(),
            ..column("Job", "link(jobs)")
        });
    }
    if !linked {
        detail.extend(product_columns());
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
                ("jobs.Customer.Name", if name == "notes" { "Customer name" } else { "Job" }),
                ("items[].name", "Product"),
                ("items[].sku", "Article"),
                ("items[].label", "Label"),
            ]
            .into_iter()
            .map(|(path, col)| td::InvoiceTemplateFieldBinding {
                field_path: path.into(),
                column_name: col.into(),
                source_table_name: match col {
                    "Job" => "jobs", "Article" => "products", _ => "",
                }.into(),
                source_column_name: match col {
                    "Job" => "Customer", "Article" => "Name", _ => "",
                }.into(),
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
            "cac:Delivery/cbc:ActualDeliveryDate" => {
                node.value = INVOICE_DATE.into();
            }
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
        nodes.push(XmlMappingNode {
            path: "cbc:TaxPointDate".into(),
            value: INVOICE_DATE.into(),
            ..Default::default()
        });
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

fn product_columns() -> [td::ColumnDefinition; 2] {
    [
        td::ColumnDefinition {
            name: "Article".into(),
            field_type: "link(products)".into(),
            link_mode: td::LinkMode::Copied.into(),
            ..Default::default()
        },
        td::ColumnDefinition {
            name: "Label".into(),
            linked_value: Some(td::LinkedValueDefinition {
                link_column: "Article".into(),
                source_column: "Name".into(),
                mode: td::LinkMode::Copied.into(),
                overridable: false,
            }),
            ..Default::default()
        },
    ]
}

async fn scenario(pool: PgPool, linked: bool, two_full: bool) {
    let (db, writer) = setup(&pool, &["documents_text", "xml", "einvoicing"]).await;
    let actor = writer.actor;
    let (target, details) = if linked {
        ("notes", "returns")
    } else {
        ("sales", "sold")
    };
    create_table(&db, "customers", &[("Name", "text")]).await;
    create_table(&db, "jobs", &[("Name", "text"), ("Customer", "link(customers)")]).await;
    create_table(&db, "products", &[("Name", "text")]).await;
    if linked {
        let mut columns = vec![
            td::ColumnDefinition { name: "Product".into(), field_type: "text".into(), ..Default::default() },
            td::ColumnDefinition { name: "Job".into(), field_type: "link(jobs)".into(), ..Default::default() },
        ];
        columns.extend(product_columns());
        crate::table_definition::post_table_definition(&db, td::PostTableDefinitionRequest {
            profile_name: PROFILE.into(), table_name: "sold".into(), columns, ..Default::default()
        }).await.unwrap();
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
    let product = insert(&db, PROFILE, "products", &[("Name", "Steel")]).await;
    let customer = insert(&db, PROFILE, "customers", &[("Name", "Smith")]).await;
    let job = insert(&db, PROFILE, "jobs", &[("Name", "Order"), ("Customer", &customer.to_string())]).await;
    let insert_item = async |owner: &str, id: i64| {
        insert(
            &db,
            PROFILE,
            "sold",
            &[("Product", "Original"), ("Article", &product.to_string()), (owner, &id.to_string())],
        )
        .await
    };
    let item = if linked { Some(insert_item("Job", job).await) } else { None };
    let sale = insert(
        &db,
        PROFILE,
        "sales",
        &[("Number", "FA-1"), ("Kind", "380"), ("Job", &job.to_string()),
          ("Date", INVOICE_DATE), ("Currency", "EUR"), ("Memo", "Agreed")],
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
        vec!["sales", "jobs", "sold", "notes", "customers", "products"]
    } else {
        vec!["sales", "jobs", "customers", "products"]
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
    let reserve = async |doc: &DocumentDataSnapshotRow, content: &str| {
        let mut connection = db.acquire().await.unwrap();
        let channel = storage::load_channel(&mut connection, doc.schema_id, "out")
            .await
            .unwrap();
        let digest = sha256_hex(content.as_bytes());
        let root = &doc.source_records[0];
        let id = storage::begin_delivery(
            &mut connection,
            storage::BeginDelivery {
                sent_by: Some(actor),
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
        id
    };
    let confirm = async |doc: &DocumentDataSnapshotRow, content: &str| {
        let id = reserve(doc, content).await;
        let mut connection = db.begin().await.unwrap();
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
        crate::modules::einvoicing::sending::locks::resolve(&mut connection, id).await.unwrap();
        connection.commit().await.unwrap();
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
    edit("customers", customer, "Name", "Jones").await;
    edit("jobs", job, "Name", "Other order").await;
    edit("products", product, "Name", "Tin").await;
    let current = crate::tables_data::get_table_data(&db, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "products".into(), id: product,
    }).await.unwrap();
    let expected_revision = current.data["row_revision"].parse().unwrap();
    if let Some(item) = item {
        crate::tables_data::retire_row(&db, PROFILE, "products", product,
            expected_revision, Some(actor), "Discontinued", &indexer_tx).await.unwrap();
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
        let table = crate::catalog::shared::table_resolution::resolve_visible_table(&db, PROFILE, target).await.unwrap();
        crate::table_script::post_table_script(&db, common::proto::kompress::table_script::PostTableScriptRequest {
            table_definition_id: table.table_definition_id,
            target_column: "Memo".into(),
            script: r#"(steel_get_column "Kind")"#.into(),
            enforcement: common::blueprint::ScriptEnforcement::Overridable.to_proto(),
            ..Default::default()
        }).await.unwrap();
    } else {
        crate::tables_data::delete_table_data(&db, DeleteTableDataRequest {
            profile_name: PROFILE.into(), table_name: "products".into(),
            record_id: product, expected_revision,
        }, &indexer_tx, Some(actor)).await.unwrap();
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
    assert_eq!(first.data["date"], today.to_string());
    assert_eq!(first.data["currency"], "EUR");
    assert_eq!(first.data["memo"], "Agreed");
    assert_eq!(first.data["number"], "");
    assert_eq!(first.data["kind"], "381");
    assert_eq!(first.data["original"], "FA-1");
    assert_eq!(first.data["issued"], INVOICE_DATE);
    assert_eq!(first.data["items"][0]["name"], "Original");
    assert_eq!(first.data["jobs"]["Customer"]["Name"], "Smith");
    assert_eq!(first.data["items"][0]["sku"], "Steel");
    assert_eq!(first.data["items"][0]["label"], "Steel");
    edit(target, note.record_id, "Number", "CN-1").await;
    let draft = get(target, note.record_id).await;
    if !linked {
        let mut padded = get(target, note.record_id).await;
        padded.data["kind"] = serde_json::json!(" 381 ");
        let mut conn = db.acquire().await.unwrap();
        let channel = storage::load_channel(&mut conn, padded.schema_id, "out").await.unwrap();
        assert_eq!(channel.for_document(&mut conn, &padded).await.unwrap().mapping, "CreditNote");
    }
    if two_full {
        let first = issue(&draft).await;
        let next = create().await.unwrap().into_inner();
        edit(target, next.record_id, "Number", "CN-2").await;
        let second = get(target, next.record_id).await;
        issue(&second).await;
        let pending = reserve(&draft, &first).await;
        let check = async || exchange.check_document(request(actor, api::CheckDocumentRequest {
            profile_name: PROFILE.into(), channel: "out".into(), document_revision: Some(revision(&second)),
        })).await.unwrap().into_inner();
        let limited = |check: &api::CheckDocumentResponse| check.issues.iter().any(|issue|
            issue.message == crate::i18n::text("server-credit-limit"));
        assert!(limited(&check().await));
        let send = exchange.send_document(request(actor, api::SendDocumentRequest {
            profile_name: PROFILE.into(), channel: "out".into(), document_revision: Some(revision(&second)),
            ..Default::default()
        })).await.unwrap().into_inner();
        assert!(send.delivery.is_none() && limited(send.check.as_ref().unwrap()));
        for (status, progress, previous, counts) in [
            ("unconfirmed", None, None, true),
            ("accepted", Some("open"), None, true),
            ("accepted", Some("undelivered"), None, false),
            ("rejected", Some("undelivered"), Some("accepted"), false),
            ("rejected", Some("sent"), Some("accepted"), true),
            ("failed", None, None, true),
        ] {
            sqlx::query("UPDATE einvoicing_deliveries SET status = $2, progress = $3, previous_status = $4,
                         retry_until = clock_timestamp() + INTERVAL '1 hour' WHERE id = $1")
                .bind(pending).bind(status).bind(progress).bind(previous).execute(&pool).await.unwrap();
            assert_eq!(limited(&check().await), counts, "{status} {progress:?}");
        }
        sqlx::query("UPDATE einvoicing_deliveries SET retried = TRUE WHERE id = $1")
            .bind(pending).execute(&pool).await.unwrap();
        assert!(!limited(&check().await));
        return;
    }
    // Issue half the invoice before sending it.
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
    scenario(pool, false, false).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn credit_account_separate_linked(pool: PgPool) {
    scenario(pool, true, false).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_full_credit_in_flight_blocks_a_second_full_credit(pool: PgPool) {
    scenario(pool, false, true).await;
}
