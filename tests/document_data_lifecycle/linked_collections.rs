use super::*;
use common::proto::kompress::{
    document_data::{
        DocumentRevisionRequest, FinalizeDocumentRequest, InvoiceXmlReview, SourceRecord,
        document_data_service_server::DocumentDataService,
    },
    einvoicing::{self as api, einvoicing_server::Einvoicing},
    tables_data::{DeleteTableDataRequest, GetTableDataRequest},
    xml::{
        ExportXmlRequest, ImportXmlRequest, PutXmlMappingRequest, XmlMapping, XmlMappingNode,
        xml_server::Xml,
    },
};
use server::documents::{DocumentDataSnapshotRow, grpc::DocumentDataServiceImpl};
use server::modules::{einvoicing::grpc::EinvoicingService, xml::grpc::XmlService};
use test_support::superadmin_request;

fn column(name: &str, kind: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: kind.into(),
        ..Default::default()
    }
}

fn table(profile: &str, name: &str, columns: Vec<ColumnDefinition>) -> PostTableDefinitionRequest {
    PostTableDefinitionRequest {
        profile_name: profile.into(),
        table_name: name.into(),
        row_display_columns: columns
            .first()
            .map(|c| c.name.clone())
            .into_iter()
            .collect(),
        columns,
        ..Default::default()
    }
}

async fn setup(
    db: &server::db::DatabaseContext,
    profile: &str,
) -> ApplyInvoiceTemplateTableRequest {
    test_support::enable_profile_modules(db, profile, &["documents_text", "xml", "einvoicing"])
        .await;
    post_table_definition(db, table(profile, "zakazka", vec![column("Name", "text")]))
        .await
        .unwrap();
    post_table_definition(
        db,
        table(
            profile,
            "tovar",
            vec![
                ColumnDefinition {
                    currency: "EUR".into(),
                    ..column("Price", "money")
                },
                ColumnDefinition {
                    required: true,
                    ..column("Order", "link(zakazka)")
                },
            ],
        ),
    )
    .await
    .unwrap();
    let revision = sqlx::query_scalar("SELECT t.row_revision FROM table_definitions t JOIN schemas s ON s.id = t.schema_id WHERE s.name = $1 AND t.table_name = 'tovar'")
        .bind(profile).fetch_one(db).await.unwrap();
    server::table_definition::set_table_lifecycle_policy(
        db,
        profile,
        "tovar",
        common::lifecycle_policy::TableLifecyclePolicy {
            owner_link_column: Some("Order".into()),
            ..Default::default()
        },
        revision,
    )
    .await
    .unwrap();
    let template = register_document_template_version(
        db,
        DocumentTemplateVersionInput {
            template_name: format!("orders_{}", uuid::Uuid::new_v4().simple()),
            input_table_name: "faktura".into(),
            format: DocumentFormat::PlainText,
            source_code: "{{number}} {{#items}}{{price}}{{/items}}".into(),
            renderer_version: common::text_template::VERSION.into(),
            pdf_layout: None,
            created_by: None,
        },
    )
    .await
    .unwrap();
    ApplyInvoiceTemplateTableRequest {
        profile_name: profile.into(),
        template_name: template.template_name,
        template_version_id: template.id,
        tables: vec![
            InvoiceTemplateTableDefinition {
                collection_path: String::new(),
                definition: Some(table(
                    profile,
                    "faktura",
                    vec![column("Number", "text"), column("Job", "link(zakazka)")],
                )),
            },
            InvoiceTemplateTableDefinition {
                collection_path: "items[]".into(),
                definition: Some(table(profile, "tovar", vec![])),
            },
        ],
        field_bindings: vec![
            regular_binding("number", "", "Number"),
            regular_binding("items[].price", "items[]", "Price"),
        ],
    }
}

#[tokio::test]
async fn ambiguous_collection_names_both_links() {
    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    let mut request = setup(&db, &profile).await;
    request.tables[0]
        .definition
        .as_mut()
        .unwrap()
        .columns
        .push(column("Other job", "link(zakazka)"));
    let error = apply_invoice_template_table(&db, request)
        .await
        .unwrap_err();
    for column in ["Job", "Other job", "Order"] {
        assert!(error.message().contains(column), "{error:?}");
    }
}

fn request<T>(actor: uuid::Uuid, value: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(value);
    request.extensions_mut().insert(server::auth::jwt::Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

#[tokio::test]
#[serial_test::serial]
async fn linked_rows_stay_live_until_issue_and_after_unlock() {
    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    let config = setup(&db, &profile).await;
    let name = config.template_name.clone();
    let applied = apply_invoice_template_table(&db, config).await.unwrap();
    assert_eq!(applied.tables.len(), 1);
    let actor = test_support::data_writer(&db, &profile).await;
    let (indexer_tx, _rx) = tokio::sync::mpsc::channel(16);
    let documents = DocumentDataServiceImpl {
        db_pool: db.pool().clone(),
    };
    let xml = XmlService {
        db_pool: db.clone(),
        indexer_tx: indexer_tx.clone(),
    };
    let exchange = EinvoicingService {
        db_pool: db.clone(),
        indexer_tx: indexer_tx.clone(),
    };
    let node = |path: &str, column: &str| XmlMappingNode {
        path: path.into(),
        column: column.into(),
        ..Default::default()
    };
    xml.put_xml_mapping(superadmin_request(PutXmlMappingRequest {
        mapping: Some(XmlMapping {
            profile_name: profile.clone(),
            name: "lines".into(),
            table_name: "faktura".into(),
            root_element: "Invoice".into(),
            nodes: vec![
                node("ID", "Number"),
                XmlMappingNode {
                    repeat_table: "tovar".into(),
                    ..node("Line", "Order")
                },
                XmlMappingNode {
                    row_number: true,
                    ..node("Line/ID", "")
                },
                node("Line/Price", "Price"),
                XmlMappingNode {
                    value: "EUR".into(),
                    ..node("Line/Price/@currencyID", "")
                },
            ],
            ..Default::default()
        }),
    }))
    .await
    .unwrap();
    exchange
        .put_format(superadmin_request(api::PutFormatRequest {
            format: Some(api::Format {
                name: "Invoice".into(),
                root_element: "Invoice".into(),
                rules: vec![api::Rule {
                    path: "ID".into(),
                    required: true,
                    severity: api::Severity::Error.into(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
        }))
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    exchange
        .put_channel(superadmin_request(api::PutChannelRequest {
            channel: Some(api::Channel {
                profile_name: profile.clone(),
                name: "out".into(),
                format: "Invoice".into(),
                mapping: "lines".into(),
                protocol: api::Protocol::HttpPost.into(),
                endpoint: format!("http://{}", listener.local_addr().unwrap()),
                ..Default::default()
            }),
        }))
        .await
        .unwrap();
    let order = insert_source_row(
        &db,
        &profile,
        "zakazka",
        &[("Name", Kind::Text("One".into()))],
    )
    .await;
    let link = || {
        Kind::Link(LinkValue {
            id: order.record_id,
            version: None,
        })
    };
    let eur = |amount: &str| {
        Kind::Money(common::proto::kompress::common::Money {
            amount: amount.into(),
            currency: "EUR".into(),
        })
    };
    let item = async |price: &str| {
        insert_source_row(
            &db,
            &profile,
            "tovar",
            &[("Price", eur(price)), ("Order", link())],
        )
        .await
    };
    let invoice = async |number: &str| {
        insert_source_row(
            &db,
            &profile,
            "faktura",
            &[("Number", Kind::Text(number.into())), ("Job", link())],
        )
        .await
    };
    let version = async |row: &SourceRecord| -> i64 {
        server::tables_data::get_table_data(
            &db,
            GetTableDataRequest {
                profile_name: profile.clone(),
                table_name: row.table_name.clone(),
                id: row.record_id,
            },
        )
        .await
        .unwrap()
        .data["row_revision"]
            .parse()
            .unwrap()
    };
    let change_price = async |row: &SourceRecord, amount: &str| {
        server::tables_data::put_table_data(
            &db,
            common::proto::kompress::tables_data::PutTableDataRequest {
                profile_name: profile.clone(),
                table_name: row.table_name.clone(),
                id: row.record_id,
                expected_revision: version(row).await,
                data: common::cell_input::value_writes([(
                    "Price".into(),
                    CellValue {
                        kind: Some(eur(amount)),
                    },
                )]),
            },
            &indexer_tx,
        )
        .await
        .unwrap();
    };
    let remove = async |row: &SourceRecord| {
        server::tables_data::delete_table_data(
            &db,
            DeleteTableDataRequest {
                profile_name: profile.clone(),
                table_name: row.table_name.clone(),
                record_id: row.record_id,
                expected_revision: version(row).await,
            },
            &indexer_tx,
            Some(actor),
        )
        .await
        .unwrap();
    };
    let open = async |head: &DocumentDataSnapshotRow| {
        refresh_document_draft(
            &db,
            FinalizeDocumentInput {
                profile_name: profile.clone(),
                document_run_id: head.document_run_id,
                expected_version_number: head.version_number,
            },
            None,
            Some(actor),
        )
        .await
        .unwrap()
    };
    let revision = |head: &DocumentDataSnapshotRow| DocumentRevisionRequest {
        profile_name: profile.clone(),
        document_id: head.document_run_id,
        expected_version_number: head.version_number,
    };
    let review = async |head: &DocumentDataSnapshotRow| {
        exchange
            .check_document(request(
                actor,
                api::CheckDocumentRequest {
                    profile_name: profile.clone(),
                    channel: "out".into(),
                    document_revision: Some(revision(head)),
                },
            ))
            .await
            .unwrap()
            .into_inner()
    };
    let issue = async |head: &DocumentDataSnapshotRow, review_sha256: String| {
        documents
            .finalize_document(request(
                actor,
                FinalizeDocumentRequest {
                    revision: Some(revision(head)),
                    pdf: None,
                    invoice_xml: Some(InvoiceXmlReview {
                        channel: "out".into(),
                        review_sha256,
                    }),
                },
            ))
            .await
    };

    let empty = insert_source_row(
        &db,
        &profile,
        "faktura",
        &[("Number", Kind::Text("Empty".into()))],
    )
    .await;
    assert_eq!(
        automatic_document(&db, &profile, &name, empty.record_id)
            .await
            .data["items"],
        json!([])
    );
    let first = item("10").await;
    let removed = item("11").await;
    let root = invoice("A").await;
    let initial = automatic_document(&db, &profile, &name, root.record_id).await;
    assert_eq!(
        initial.data["items"],
        json!([{"price":"10.00"},{"price":"11.00"}])
    );
    change_price(&first, "12").await;
    let last = item("13").await;
    remove(&removed).await;
    let draft = open(&initial).await;
    assert_eq!(
        draft.data["items"],
        json!([{"price":"12.00"},{"price":"13.00"}])
    );
    let checked = review(&draft).await;
    assert!(checked.can_send, "{:?}", checked.issues);
    change_price(&first, "14").await;
    let assert_stale = |stale: &api::CheckDocumentResponse| {
        assert!(!stale.can_send && stale.review_sha256.is_empty());
        let errors = stale.issues.iter().filter(|issue| issue.severity() == api::Severity::Error).collect::<Vec<_>>();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].message, server::i18n::text_args("server-invoice-source-changed", &[]));
    };
    let stale_draft = review(&draft).await;
    assert_stale(&stale_draft);
    assert!(stale_draft.xml.is_empty());
    assert_eq!(
        issue(&draft, checked.review_sha256)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Aborted
    );
    let draft = automatic_document(&db, &profile, &name, root.record_id).await;
    assert_eq!(
        draft.data["items"],
        json!([{"price":"14.00"},{"price":"13.00"}])
    );
    let checked = review(&draft).await;
    assert!(checked.xml.contains("<ID>1</ID>"));
    assert!(checked.xml.contains("<ID>2</ID>"));
    assert!(
        checked
            .xml
            .contains(r#"<Price currencyID="EUR">14.00</Price>"#)
    );
    assert!(
        checked
            .xml
            .contains(r#"<Price currencyID="EUR">13.00</Price>"#)
    );
    let live = xml
        .export_xml(superadmin_request(ExportXmlRequest {
            profile_name: profile.clone(),
            mapping_name: "lines".into(),
            record_id: root.record_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(checked.xml, live.xml);
    let refused = xml
        .import_xml(superadmin_request(ImportXmlRequest {
            profile_name: profile.clone(),
            mapping_name: "lines".into(),
            xml: live.xml,
        }))
        .await
        .unwrap_err();
    assert_eq!(
        refused.metadata().get("kompress-message-key").unwrap(),
        "server-collection-export-only"
    );
    let other = invoice("B").await;
    let second = automatic_document(&db, &profile, &name, other.record_id).await;
    let prior = review(&second).await;
    assert!(prior.can_send);
    issue(&draft, checked.review_sha256).await.unwrap();
    let issued = open(&draft).await;
    assert_eq!(issued.state, DocumentState::Finalized);
    assert_eq!(issued.source_records.len(), 4);
    for (saved, row) in issued
        .source_records
        .iter()
        .zip([&root, &order, &first, &last])
    {
        assert_eq!(
            (saved.table_def_id, saved.record_id),
            (row.table_def_id, row.record_id)
        );
        assert!(saved.row_version.is_some());
    }
    let summary = issued.invoice_xml.as_ref().unwrap();
    assert_eq!(summary.mapping_name, "lines");
    let mapping: String = sqlx::query_scalar(
        "SELECT invoice_mapping FROM doc_draft_cycles WHERE schema_id = $1 AND document_run_id = $2 AND last_revision = $3",
    ).bind(issued.schema_id).bind(issued.document_run_id).bind(issued.version_number).fetch_one(&db).await.unwrap();
    use sha2::Digest;
    assert_eq!(summary.mapping_sha256, format!("{:x}", sha2::Sha256::digest(mapping.as_bytes())));
    let duplicate = review(&second).await;
    assert!(!duplicate.can_send);
    assert!(
        duplicate
            .issues
            .iter()
            .any(|issue| issue.severity == api::Severity::Error as i32)
    );
    assert_eq!(
        issue(&second, prior.review_sha256)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Aborted
    );
    change_price(&last, "15").await;
    server::tables_data::freeze_row(
        &db, &profile, "faktura", root.record_id, version(&root).await, Some(actor), "keep frozen",
    ).await.unwrap();
    let held = open(&issued).await;
    assert_eq!(held.version_number, issued.version_number);
    assert_eq!(held.history.len(), 1);
    let saved = review(&held).await;
    assert!(saved.can_send);
    assert_eq!(saved.xml, checked.xml);
    use server::tables_data::row_locks::{self, RowLockLevel, RowLockSpec};
    let mut tx = db.begin().await.unwrap();
    row_locks::acquire_row_locks_batch_in_tx(&mut tx, issued.schema_id, root.table_def_id, &[root.record_id],
        &RowLockSpec {
            owner_module: "einvoicing".into(), owner_ref: "dispatch".into(), lock_level: RowLockLevel::Frozen,
            locked_columns: vec![], locked_by: Some(actor), reason: "dispatch".into(),
        }).await.unwrap();
    tx.commit().await.unwrap();
    let refused = server::tables_data::unfreeze_row(
        &db, &profile, "faktura", root.record_id, version(&root).await, Some(actor), "change",
    ).await.unwrap_err();
    assert_eq!(refused.metadata().get("kompress-message-key").unwrap(), "server-invoice-unlock-dispatch");
    let mut tx = db.begin().await.unwrap();
    row_locks::release_locks_by_owner_in_tx(&mut tx, issued.schema_id, "manual", "freeze").await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(open(&issued).await.id, issued.id);
    server::tables_data::freeze_row(
        &db, &profile, "faktura", root.record_id, version(&root).await, Some(actor), "keep frozen",
    ).await.unwrap();
    let mut tx = db.begin().await.unwrap();
    row_locks::release_locks_by_owner_in_tx(&mut tx, issued.schema_id, "einvoicing", "dispatch").await.unwrap();
    tx.commit().await.unwrap();
    server::tables_data::unfreeze_row(
        &db,
        &profile,
        "faktura",
        root.record_id,
        version(&root).await,
        Some(actor),
        "change",
    )
    .await
    .unwrap();
    let stale_issue = review(&held).await;
    assert_stale(&stale_issue);
    assert_eq!(stale_issue.xml, checked.xml);
    let changed = open(&held).await;
    assert_eq!(changed.state, DocumentState::Draft);
    assert_eq!(changed.data["items"][1]["price"], "15.00");
    remove(&root).await;
    let second = open(&second).await;
    let available = review(&second).await;
    assert!(available.can_send, "{:?}", available.issues);
    issue(&second, available.review_sha256).await.unwrap();
    server::tables_data::seal_row(
        &db, &profile, "faktura", other.record_id, version(&other).await, Some(actor), "sent",
    ).await.unwrap();
    let error = server::tables_data::unfreeze_row(
        &db, &profile, "faktura", other.record_id, version(&other).await, Some(actor), "change",
    ).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-row-lock-sealed-permanent");
    let mut tx = db.begin().await.unwrap();
    row_locks::release_locks_by_owner_in_tx(&mut tx, issued.schema_id, "manual", "freeze").await.unwrap();
    tx.commit().await.unwrap();
    change_price(&last, "16").await;
    assert_eq!(open(&second).await.state, DocumentState::Finalized);

    let job = insert_source_row(&db, &profile, "zakazka", &[("Name", Kind::Text("Two".into()))]).await;
    let link = || Kind::Link(LinkValue { id: job.record_id, version: None });
    let line = insert_source_row(&db, &profile, "tovar", &[("Price", eur("17")), ("Order", link())]).await;
    let third = insert_source_row(&db, &profile, "faktura", &[("Number", Kind::Text("C".into())), ("Job", link())]).await;
    let draft = automatic_document(&db, &profile, &name, third.record_id).await;
    let checked = review(&draft).await;
    issue(&draft, checked.review_sha256).await.unwrap();
    let unlock = async || server::tables_data::unfreeze_row(
        &db, &profile, "faktura", third.record_id, version(&third).await, Some(actor), "edit",
    ).await;
    unlock().await.unwrap();
    assert!(review(&draft).await.can_send);
    let send = exchange.send_document(request(actor, api::SendDocumentRequest {
        profile_name: profile.clone(), channel: "out".into(), document_revision: Some(revision(&draft)),
    }));
    let confirm = async {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = vec![0; checked.xml.len() + 4096];
        let mut length = 0;
        while !bytes[..length].ends_with(checked.xml.as_bytes()) {
            let count = socket.read(&mut bytes[length..]).await.unwrap();
            assert_ne!(count, 0);
            length += count;
        }
        change_price(&line, "18").await;
        socket.write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n").await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(send, confirm)
    }).await.unwrap();
    assert!(!result.unwrap().into_inner().delivery.unwrap().confirmed_at.is_empty());
    let reason = unlock().await.unwrap_err();
    assert_eq!(reason.metadata().get("kompress-message-key").unwrap(), "server-row-lock-sealed-permanent");
}

#[tokio::test]
async fn copies_and_blueprints_keep_the_collection_outside_the_invoice_family() {
    use common::proto::kompress::table_definition::{
        CopyProfileRequest, ExportProfileBlueprintRequest, ImportProfileBlueprintRequest,
        PlanProfileBlueprintImportRequest,
    };
    use server::table_definition::{
        copy_profile, export_profile_blueprint, import_profile_blueprint,
        plan_profile_blueprint_import,
    };
    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    let config = setup(&db, &profile).await;
    let name = config.template_name.clone();
    apply_invoice_template_table(&db, config).await.unwrap();
    let copied = unique_profile_name();
    copy_profile(
        &db,
        CopyProfileRequest {
            source_profile_name: profile.clone(),
            target_profile_name: copied.clone(),
            table_names: vec![],
        },
    )
    .await
    .unwrap();
    let exported = export_profile_blueprint(
        &db,
        ExportProfileBlueprintRequest {
            profile_name: profile.clone(),
            table_names: vec![],
        },
    )
    .await
    .unwrap();
    let imported = unique_profile_name();
    let plan = plan_profile_blueprint_import(
        &db,
        PlanProfileBlueprintImportRequest {
            target_profile_name: imported.clone(),
            keep_existing_tables: vec![],
            blueprint_json: exported.blueprint_json.clone(),
        },
    )
    .await
    .unwrap();
    assert!(plan.can_import, "{:?}", plan.actions);
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&db)
        .await
        .unwrap();
    import_profile_blueprint(
        &db,
        ImportProfileBlueprintRequest {
            target_profile_name: imported.clone(),
            keep_existing_tables: vec![],
            blueprint_json: exported.blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        },
        actor,
    )
    .await
    .unwrap();
    for target in [&profile, &copied, &imported] {
        let owner: String = sqlx::query_scalar(
            "SELECT parent.table_name FROM table_definitions child
             JOIN schemas s ON s.id = child.schema_id
             JOIN table_definition_columns col ON col.table_definition_id = child.id
               AND col.physical_name = child.lifecycle_policy->>'owner_link_column'
             JOIN table_definition_links link ON link.column_id = col.id
             JOIN table_definitions parent ON parent.id = link.linked_table_id
             WHERE s.name = $1 AND child.table_name = 'tovar' AND child.root_table_definition_id IS NULL",
        ).bind(target).fetch_one(&db).await.unwrap();
        assert_eq!(owner, "zakazka");
        let order = insert_source_row(
            &db,
            target,
            "zakazka",
            &[("Name", Kind::Text("One".into()))],
        )
        .await;
        let link = || {
            Kind::Link(LinkValue {
                id: order.record_id,
                version: None,
            })
        };
        insert_source_row(
            &db,
            target,
            "tovar",
            &[
                ("Order", link()),
                (
                    "Price",
                    Kind::Money(common::proto::kompress::common::Money {
                        amount: "1.2".into(),
                        currency: "EUR".into(),
                    }),
                ),
            ],
        )
        .await;
        let invoice = insert_source_row(
            &db,
            target,
            "faktura",
            &[("Job", link()), ("Number", Kind::Text("A".into()))],
        )
        .await;
        let draft = automatic_document(&db, target, &name, invoice.record_id).await;
        assert_eq!(draft.data["items"], json!([{"price":"1.20"}]));
    }
}

#[tokio::test]
#[serial_test::serial]
async fn empty_collection_still_requires_read_access_for_open_list_and_refresh() {
    use common::proto::kompress::document_data::{GetDocumentRequest, GetDocumentsRequest, RefreshDocumentDraftRequest};
    use server::auth::{middleware::AuthenticatedUser, rbac};

    fn limited<T>(value: T) -> tonic::Request<T> {
        let mut request = superadmin_request(value);
        request.extensions_mut().get_mut::<AuthenticatedUser>().unwrap().role = "invoice_editor".into();
        request
    }

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    let config = setup(&db, &profile).await;
    let name = config.template_name.clone();
    apply_invoice_template_table(&db, config).await.unwrap();
    let row = insert_source_row(&db, &profile, "faktura", &[("Number", Kind::Text("A".into()))]).await;
    let draft = automatic_document(&db, &profile, &name, row.record_id).await;
    assert_eq!(draft.source_records.len(), 1);
    let documents = DocumentDataServiceImpl { db_pool: db.pool().clone() };
    sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ('invoice_editor', 'data', FALSE)")
        .execute(&db).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('invoice_editor', $1, 'update')")
        .bind(format!("data:{profile}/faktura")).execute(&db).await.unwrap();
    for (table, allowed) in [("faktura", false), ("tovar", false), ("zakazka", true)] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('invoice_editor', $1, 'read')")
            .bind(format!("data:{profile}/{table}")).execute(&db).await.unwrap();
        rbac::reload(&db).await.unwrap();
        let shown = documents.get_document(limited(GetDocumentRequest {
            profile_name: profile.clone(), document_id: draft.document_run_id,
        })).await.unwrap().into_inner();
        assert_eq!(shown.document.is_some(), allowed);
        let list = documents.get_documents(limited(GetDocumentsRequest {
            profile_name: profile.clone(), ..Default::default()
        })).await.unwrap().into_inner();
        assert_eq!(!list.documents.is_empty(), allowed);
        let result = documents.refresh_document_draft(limited(RefreshDocumentDraftRequest {
            revision: Some(DocumentRevisionRequest {
                profile_name: profile.clone(), document_id: draft.document_run_id,
                expected_version_number: draft.version_number,
            }),
            ..Default::default()
        })).await;
        if allowed {
            assert!(result.unwrap().into_inner().document.is_some());
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::PermissionDenied);
        }
    }
}

async fn drafts_with_different_sources() -> (server::db::DatabaseContext, String, String, FinalizeDocumentInput) {
    use server::auth::rbac;

    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    let config = setup(&db, &profile).await;
    let name = config.template_name.clone();
    apply_invoice_template_table(&db, config).await.unwrap();
    let invoice = insert_source_row(&db, &profile, "faktura", &[("Number", Kind::Text("Issued".into()))]).await;
    let draft = automatic_document(&db, &profile, &name, invoice.record_id).await;
    let mut revision = FinalizeDocumentInput {
        profile_name: profile.clone(), document_run_id: draft.document_run_id, expected_version_number: draft.version_number,
    };
    finalize_document(&db, revision.clone()).await.unwrap();
    insert_source_row(&db, &profile, "faktura", &[("Number", Kind::Text("With lines".into()))]).await;

    let simple = register_document_template_version(&db, DocumentTemplateVersionInput {
        template_name: name.clone(), input_table_name: "faktura".into(),
        format: DocumentFormat::PlainText, source_code: "{{number}}".into(),
        renderer_version: common::text_template::VERSION.into(), pdf_layout: None, created_by: None,
    }).await.unwrap();
    apply_invoice_template_table(&db, ApplyInvoiceTemplateTableRequest {
        profile_name: profile.clone(), template_name: name.clone(), template_version_id: simple.id,
        tables: vec![], field_bindings: vec![],
    }).await.unwrap();
    // Model an active design that no longer reads the issued design's collection.
    sqlx::query("DELETE FROM doc_bindings WHERE schema_id = $1 AND template_version_id = $2 AND field_path = 'items[].price'")
        .bind(draft.schema_id).bind(simple.id).execute(&db).await.unwrap();
    let preview = refresh_document_draft(&db, revision.clone(), Some(simple.id), None).await.unwrap();
    revision.expected_version_number = preview.version_number;
    insert_source_row(&db, &profile, "faktura", &[("Number", Kind::Text("Simple".into()))]).await;

    let role = format!("editor_{}", uuid::Uuid::new_v4().simple());
    sqlx::query("INSERT INTO roles (name, kind, built_in, parent) VALUES ($1, 'data', FALSE, NULL)")
        .bind(&role).execute(&db).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, 'read'), ($1, $2, 'update')")
        .bind(&role).bind(format!("data:{profile}/faktura")).execute(&db).await.unwrap();
    rbac::reload(&db).await.unwrap();
    (db, profile, role, revision)
}

#[tokio::test]
#[serial_test::serial]
async fn discard_requires_access_to_the_issued_design_even_with_empty_lines() {
    use server::auth::middleware::AuthenticatedUser;

    let (db, profile, role, revision) = drafts_with_different_sources().await;
    let service = DocumentDataServiceImpl { db_pool: db.pool().clone() };
    let request = DocumentRevisionRequest {
        profile_name: profile, document_id: revision.document_run_id, expected_version_number: revision.expected_version_number,
    };
    let discard = || {
        let mut edit = superadmin_request(request.clone());
        edit.extensions_mut().get_mut::<AuthenticatedUser>().unwrap().role = role.clone();
        service.discard_document_draft(edit)
    };
    assert_eq!(discard().await.unwrap_err().code(), tonic::Code::PermissionDenied);
    for table in ["zakazka", "tovar"] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, 'read')")
            .bind(&role).bind(format!("data:{}/{table}", request.profile_name)).execute(&db).await.unwrap();
    }
    server::auth::rbac::reload(&db).await.unwrap();
    let restored = discard().await.unwrap().into_inner().document.unwrap();
    assert_eq!(restored.version_number, 1);
}

#[tokio::test]
#[serial_test::serial]
async fn broken_draft_is_hidden_before_pagination_for_restricted_readers() {
    use common::proto::kompress::document_data::GetDocumentsRequest;
    use server::auth::middleware::AuthenticatedUser;

    let (db, profile, role, revision) = drafts_with_different_sources().await;
    sqlx::query(
        "DELETE FROM table_definition_links WHERE source_table_id = (
            SELECT t.id FROM table_definitions t JOIN schemas s ON s.id = t.schema_id
            WHERE s.name = $1 AND t.table_name = 'tovar')",
    ).bind(&profile).execute(&db).await.unwrap();
    let service = DocumentDataServiceImpl { db_pool: db.pool().clone() };
    let request = |limit| GetDocumentsRequest { profile_name: profile.clone(), limit, ..Default::default() };
    for limit in [1, 2] {
        let mut restricted = superadmin_request(request(limit));
        restricted.extensions_mut().get_mut::<AuthenticatedUser>().unwrap().role = role.clone();
        let page = service.get_documents(restricted).await.unwrap().into_inner();
        assert_eq!(page.documents.len(), limit as usize);
        assert_eq!(page.has_more, limit == 1);
        if limit == 2 {
            assert_eq!(page.documents[1].document_id, revision.document_run_id);
        }
    }
    // Conflicting scope tables are an internal error. Only a restricted
    // request whose candidates include that design should encounter it.
    sqlx::query(
        "UPDATE doc_bindings SET field_path = 'item' WHERE field_path = 'items[].price'
         AND schema_id = (SELECT id FROM schemas WHERE name = $1)",
    ).bind(&profile).execute(&db).await.unwrap();
    let mut restricted = superadmin_request(request(10));
    restricted.extensions_mut().get_mut::<AuthenticatedUser>().unwrap().role = role.clone();
    assert_eq!(service.get_documents(restricted).await.unwrap_err().code(), tonic::Code::Internal);
    let all = service.get_documents(superadmin_request(request(10))).await.unwrap().into_inner();
    assert_eq!(all.documents.len(), 3);
    let mut filtered = superadmin_request(GetDocumentsRequest {
        source_record_id: Some(all.documents[0].source_records[0].record_id), ..request(10)
    });
    filtered.extensions_mut().get_mut::<AuthenticatedUser>().unwrap().role = role;
    assert_eq!(service.get_documents(filtered).await.unwrap().into_inner().documents.len(), 1);
}

#[tokio::test]
async fn deleted_middle_record_is_reported_when_opening_the_draft() {
    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    let config = setup(&db, &profile).await;
    let name = config.template_name.clone();
    apply_invoice_template_table(&db, config).await.unwrap();
    let order = insert_source_row(&db, &profile, "zakazka", &[("Name", Kind::Text("Job".into()))]).await;
    let invoice = insert_source_row(&db, &profile, "faktura", &[
        ("Number", Kind::Text("A".into())),
        ("Job", Kind::Link(LinkValue { id: order.record_id, version: None })),
    ]).await;
    let draft = automatic_document(&db, &profile, &name, invoice.record_id).await;
    let source = server::catalog::shared::table_source::load(&*db, order.table_def_id).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {} SET deleted = TRUE WHERE id = $1", source.physical_relation())))
        .bind(order.record_id).execute(&db).await.unwrap();
    let error = refresh_document_draft(&db, FinalizeDocumentInput {
        profile_name: profile, document_run_id: draft.document_run_id, expected_version_number: draft.version_number,
    }, None, None).await.unwrap_err();
    let status = error.downcast_ref::<tonic::Status>().unwrap();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert_eq!(status.metadata().get("kompress-message-key").unwrap(), "server-document-record-missing");
}

#[tokio::test]
async fn partial_copy_binds_the_existing_collection_by_its_public_column_name() {
    use common::proto::kompress::table_definition::CopyProfileRequest;
    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    let config = setup(&db, &profile).await;
    let version = config.template_version_id;
    apply_invoice_template_table(&db, config).await.unwrap();

    let target = unique_profile_name();
    test_support::enable_profile_modules(&db, &target, &["documents_text", "xml", "einvoicing"]).await;
    post_table_definition(&db, table(&target, "zakazka", vec![column("Name", "text")])).await.unwrap();
    post_table_definition(&db, table(&target, "tovar", vec![
        column("Other", "text"), column("Order", "link(zakazka)"),
        ColumnDefinition { currency: "EUR".into(), ..column("Unit amount", "money") },
    ])).await.unwrap();
    test_support::set_single_column_alias(&db, test_support::SingleColumnAliasChange {
        profile_name: target.clone(), table_name: "tovar".into(),
        old_column_name: "Unit amount".into(), new_column_name: "Price".into(),
    }).await.unwrap();
    server::table_definition::copy_profile(&db, CopyProfileRequest {
        source_profile_name: profile, target_profile_name: target.clone(), table_names: vec!["faktura".into()],
    }).await.unwrap();
    let bindings = server::documents::list_document_template_field_bindings(&db, &target, version).await.unwrap();
    assert_eq!(bindings.iter().find(|field| field.field_path == "items[].price").unwrap().column_name, "Price");
}
