use super::*;
use common::field_type::FieldType::{self, Date, Link, Money, Numeric, Text};
use common::proto::kompress::{document_data as docs, table_definition as td};
use common::proto::kompress::document_data::{
    Document, PrepareDocumentRequest, TextTemplateAttachment, TextTemplateList,
    document_data_service_server::DocumentDataService,
};
use server::auth::{jwt::Claims, rbac};
use server::db::DatabaseContext;
use server::documents::grpc::DocumentDataServiceImpl;
use tonic::{Code, Request, Status};

struct Fixture {
    db: DatabaseContext,
    profile: String,
    writer: uuid::Uuid,
}

impl Fixture {
    async fn new() -> Self {
        let db = setup_isolated_db().await;
        let profile = unique_profile_name();
        test_support::enable_profile_modules(&db, &profile, &["documents"]).await;
        let writer = test_support::data_writer(&db, &profile).await;
        Self {
            db,
            profile,
            writer,
        }
    }

    async fn another_year(&self) -> Self {
        let profile = unique_profile_name();
        test_support::enable_profile_modules(&self.db, &profile, &["documents"]).await;
        Self { db: self.db.clone(), profile, writer: self.writer }
    }

    async fn import_year(&self) -> String {
        let blueprint_json = server::table_definition::export_profile_blueprint(&self.db, td::ExportProfileBlueprintRequest {
            profile_name: self.profile.clone(), table_names: vec![],
        }).await.unwrap().blueprint_json;
        let imported = unique_profile_name();
        let plan = server::table_definition::plan_profile_blueprint_import(&self.db, td::PlanProfileBlueprintImportRequest {
            target_profile_name: imported.clone(), blueprint_json: blueprint_json.clone(), keep_existing_tables: vec![],
        }).await.unwrap();
        assert!(plan.can_import, "{:?}", plan.actions);
        server::table_definition::import_profile_blueprint(&self.db, td::ImportProfileBlueprintRequest {
            target_profile_name: imported.clone(), blueprint_json, expected_plan_sha256: plan.plan_sha256, keep_existing_tables: vec![],
        }, self.writer).await.unwrap();
        imported
    }

    async fn table(&self, name: &str, columns: &[(&str, FieldType)]) {
        let definition = PostTableDefinitionRequest {
            profile_name: self.profile.clone(),
            table_name: name.into(),
            row_display_columns: vec![columns[0].0.into()],
            columns: columns
                .iter()
                .map(|(name, kind)| ColumnDefinition {
                    name: (*name).into(),
                    field_type: kind.to_string(),
                    currency: if kind.is_money() {
                        "EUR".into()
                    } else {
                        String::new()
                    },
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        post_table_definition(&self.db, definition).await.unwrap();
    }

    async fn insert(&self, name: &str, values: &[(&str, Kind)]) -> i64 {
        insert_source_row(&self.db, &self.profile, name, values)
            .await
            .record_id
    }

    async fn rename(&self, table: &str, old: &str, new: &str) {
        test_support::set_single_column_alias(&self.db, test_support::SingleColumnAliasChange {
            profile_name: self.profile.clone(), table_name: table.into(),
            old_column_name: old.into(), new_column_name: new.into(),
        }).await.unwrap();
    }

    // Gives an empty table another name, or takes one of its columns away.
    async fn redefine(&self, table: &str, new_name: &str, removed: Option<&str>) -> Result<(), Status> {
        let (revision, column) = sqlx::query_as::<_, (i64, Option<i64>)>(
            "SELECT t.row_revision, c.id FROM table_definitions t JOIN schemas s ON s.id = t.schema_id
             LEFT JOIN table_definition_columns c ON c.table_definition_id = t.id AND c.display_name = $3
             WHERE s.name = $1 AND t.table_name = $2",
        ).bind(&self.profile).bind(table).bind(removed).fetch_one(&self.db).await.unwrap();
        server::table_definition::put_table_definition(&self.db, td::PutTableDefinitionRequest {
            profile_name: self.profile.clone(), table_name: table.into(), new_table_name: new_name.into(),
            expected_table_revision: revision, remove_column_ids: column.into_iter().collect(), ..Default::default()
        }).await.map(|_| ())
    }

    async fn template(
        &self,
        name: &str,
        source: &str,
        lists: Vec<TextTemplateList>,
    ) -> ApplyInvoiceTemplateTableRequest {
        let template = register_document_template_revision(
            &self.db,
            DocumentTemplateRevisionInput {
                template_name: name.into(),
                input_table_name: "Zakazka".into(),
                format: DocumentFormat::PlainText,
                source_code: source.into(),
                renderer_version: common::text_template::VERSION.into(),
                pdf_layout: None,
                created_by: None,
            },
        )
        .await
        .unwrap();
        ApplyInvoiceTemplateTableRequest {
            profile_name: self.profile.clone(),
            template_name: template.template_name,
            template_revision_id: template.id,
            existing_tables: Some(TextTemplateAttachment {
                root_table: "Zakazka".into(),
                lists,
            }),
            ..Default::default()
        }
    }

    async fn open(
        &self,
        template: &ApplyInvoiceTemplateTableRequest,
        record_id: i64,
    ) -> Result<Document, Status> {
        let request = self.request(PrepareDocumentRequest {
            profile_name: self.profile.clone(),
            template_name: template.template_name.clone(),
            expected_template_revision_id: template.template_revision_id,
            record_id,
        });
        let service = DocumentDataServiceImpl {
            db_pool: self.db.clone(),
        };
        Ok(service
            .get_record_document(request)
            .await?
            .into_inner()
            .document
            .unwrap())
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.extensions_mut().insert(Claims {
            sub: self.writer,
            exp: i64::MAX,
            iat: 0,
            epoch: 0,
        });
        request
    }

    async fn issue(&self, draft: &Document) -> anyhow::Result<jiff::Timestamp> {
        issue_document(
            &self.db,
            DocumentRevisionInput {
                profile_name: self.profile.clone(),
                document_run_id: draft.document_id,
                expected_revision: draft.document_revision,
            },
        )
        .await
    }

    async fn output(&self, draft: &Document) -> Vec<u8> {
        server::documents::get_document_output(
            &self.db,
            &self.profile,
            draft.document_id,
            draft.document_revision,
        )
        .await
        .unwrap()
        .content
    }

    async fn library(&self, format: docs::DocumentFormat) -> Vec<docs::DocumentTemplateRevision> {
        DocumentDataServiceImpl { db_pool: self.db.clone() }
            .list_document_templates(test_support::superadmin_request(docs::ListDocumentTemplatesRequest {
                format: format.into(), ..Default::default()
            })).await.unwrap().into_inner().templates
    }

    async fn delete_template(&self, id: i64) -> Result<(), Status> {
        DocumentDataServiceImpl { db_pool: self.db.clone() }
            .delete_document_template(test_support::superadmin_request(docs::DeleteDocumentTemplateRequest {
                expected_retained_tables: Vec::new(),
                expected_deletion_tables: Vec::new(),
                expected_template_revision_id: id,
            })).await.map(|_| ())
    }

    fn service(&self) -> DocumentDataServiceImpl {
        DocumentDataServiceImpl { db_pool: self.db.clone() }
    }

    async fn admin<T>(&self, message: T) -> Request<T> {
        let mut request = self.request(message);
        request.extensions_mut().get_mut::<Claims>().unwrap().sub =
            sqlx::query_scalar("SELECT id FROM users WHERE username = 'admin'").fetch_one(&self.db).await.unwrap();
        request
    }

    async fn grant_templates(&self) {
        let request = self.admin(common::proto::kompress::auth::GrantPermissionRequest {
            role: "row_writer".into(), object: rbac::templates_object(&self.profile),
            action: rbac::action::CREATE_DELETE.into(),
        }).await;
        server::auth::handlers::roles::grant_permission(&self.db, request).await.unwrap();
    }

    fn local(&self, source: &str, expected: Option<i64>) -> docs::SaveProfileDocumentTemplateRequest {
        docs::SaveProfileDocumentTemplateRequest {
            profile_name: self.profile.clone(), template_name: "order_label".into(),
            template_source: source.into(), renderer_version: common::text_template::VERSION.into(),
            existing_tables: Some(TextTemplateAttachment { root_table: "Zakazka".into(), lists: vec![] }),
            pdf_layout: None, expected_template_revision_id: expected, format: docs::DocumentFormat::PlainText.into(),
        }
    }

    async fn save(&self, request: docs::SaveProfileDocumentTemplateRequest) -> Result<docs::DocumentTemplateRevision, Status> {
        Ok(self.service().save_profile_document_template(self.request(request)).await?
            .into_inner().template_revision.unwrap())
    }

    async fn local_templates(&self) -> Vec<docs::DocumentTemplateRevision> {
        self.service().list_enabled_document_templates(self.request(docs::ListEnabledDocumentTemplatesRequest {
            profile_name: self.profile.clone(),
        })).await.unwrap().into_inner().templates.into_iter().filter(|v| v.profile_local).collect()
    }

    async fn remove(&self, id: i64) -> Result<(), Status> {
        let review = self.review_local(id).await?;
        self.remove_local_review(id, review).await
    }

    async fn review_local(&self, id: i64) -> Result<docs::ReviewDocumentTemplateDeletionResponse, Status> {
        Ok(self.service().review_document_template_deletion(self.request(docs::ReviewDocumentTemplateDeletionRequest {
            profile_name: Some(self.profile.clone()), expected_template_revision_id: id,
        })).await?.into_inner())
    }

    async fn remove_local_review(&self, id: i64, review: docs::ReviewDocumentTemplateDeletionResponse) -> Result<(), Status> {
        self.service().delete_profile_document_template(self.request(docs::DeleteProfileDocumentTemplateRequest {
            profile_name: self.profile.clone(), expected_template_revision_id: id,
            expected_retained_tables: review.retained_tables,
            expected_preview_snapshot_ids: review.preview_snapshot_ids,
        })).await.map(|_| ())
    }

    fn local_attachment(&self, design: &docs::DocumentTemplateRevision) -> ApplyInvoiceTemplateTableRequest {
        ApplyInvoiceTemplateTableRequest {
            profile_name: self.profile.clone(), template_name: design.template_name.clone(),
            template_revision_id: design.id, ..Default::default()
        }
    }
}

fn list(path: &str, table: &str, link: &str) -> TextTemplateList {
    TextTemplateList {
        collection_path: path.into(),
        table_name: table.into(),
        parent_link: link.into(),
    }
}

fn link(id: i64) -> Kind {
    Kind::Link(LinkValue { id })
}

fn text(value: &str) -> Kind {
    Kind::Text(value.into())
}

fn eur(amount: &str) -> Kind {
    Kind::Money(common::proto::kompress::common::Money {
        amount: amount.into(),
        currency: "EUR".into(),
    })
}

// The order fields and totals are already saved. The document only reads them.
async fn saved_orders(f: &Fixture) -> (i64, i64, i64) {
    post_table_definition(
        &f.db,
        PostTableDefinitionRequest {
            global: true,
            table_name: "adresar".into(),
            row_display_columns: vec!["Nazov".into()],
            columns: [
                "Nazov", "ICO", "DIC", "IC DPH", "Ulica", "PSC", "Mesto", "Stat",
            ]
            .map(|name| ColumnDefinition {
                name: name.into(),
                field_type: Text.to_string(),
                ..Default::default()
            })
            .to_vec(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('row_writer', $1, 'read')",
    )
    .bind(rbac::table_object("global", "adresar"))
    .execute(&f.db)
    .await
    .unwrap();
    rbac::reload(&f.db).await.unwrap();
    f.table("Dodacia_adresa", &[("Nazov", Text)]).await;
    f.table(
        "Zakazka",
        &[
            ("C.Zakazky", Text),
            ("C.Faktury", Text),
            ("ObjObj", Text),
            ("Obj", Text),
            ("Datum_dodania", Date),
            ("Datum_vystavenia", Date),
            ("Datum_splatnosti", Date),
            ("Odberatel", Link("adresar".into())),
            ("Dodacia_adresa", Link("Dodacia_adresa".into())),
            ("Dodanie Ulica", Text),
            ("Dodanie PSC", Text),
            ("Dodanie Mesto", Text),
            ("Dodanie Stat", Text),
            ("SPZ", Text),
            ("Sofer", Text),
            ("c.OP", Text),
            ("Spolu bez DPH", Money),
            ("Spolu DPH", Money),
            ("Spolu s DPH", Money),
        ],
    )
    .await;
    f.table("Skladova_karta", &[("C.Karty", Text), ("Tovar", Text)])
        .await;
    f.table(
        "Tovar",
        &[
            ("Sarza", Text),
            ("C.Zakazky", Link("Zakazka".into())),
            ("C.Karty", Link("Skladova_karta".into())),
            ("DPH %", Numeric),
            ("Expiracia", Date),
            ("Ks v Kart", Text),
            ("JPC", Money),
            ("PocetMJ", Numeric),
        ],
    )
    .await;
    f.table(
        "DPH_zakazky",
        &[
            ("Sadzba", Numeric),
            ("Zakazka", Link("Zakazka".into())),
            ("Zaklad", Money),
            ("DPH", Money),
        ],
    )
    .await;
    let javor = insert_source_row(
        &f.db,
        "global",
        "adresar",
        &[
            ("Nazov", text("Javor, s. r. o.")),
            ("ICO", text("99875011")),
            ("DIC", text("2029770021")),
            ("IC DPH", text("SK2029770021")),
            ("Ulica", text("Brezova 7")),
            ("PSC", text("94901")),
            ("Mesto", text("Nitra")),
            ("Stat", text("SK")),
        ],
    )
    .await;
    let buk = insert_source_row(
        &f.db,
        "global",
        "adresar",
        &[
            ("Nazov", text("Buk, s. r. o.")),
            ("ICO", text("99875012")),
            ("DIC", text("99875012")),
            ("IC DPH", text("CZ99875012")),
            ("Ulica", text("Lipova 12")),
            ("PSC", text("60200")),
            ("Mesto", text("Brno")),
            ("Stat", text("CZ")),
        ],
    )
    .await;
    let place = f
        .insert("Dodacia_adresa", &[("Nazov", text("Sklad Sever"))])
        .await;
    let domestic = f
        .insert(
            "Zakazka",
            &[
                ("C.Zakazky", text("2508")),
                ("C.Faktury", text("1508")),
                ("Odberatel", link(javor.record_id)),
                ("ObjObj", text("OBJ")),
                ("Obj", text("4708")),
                ("Datum_dodania", Kind::Temporal("2027-01-20".into())),
                ("Datum_vystavenia", Kind::Temporal("2027-01-22".into())),
                ("Datum_splatnosti", Kind::Temporal("2027-02-05".into())),
                ("Spolu bez DPH", eur("329.7")),
                ("Spolu DPH", eur("70.49")),
                ("Spolu s DPH", eur("400.19")),
            ],
        )
        .await;
    let eu = f
        .insert(
            "Zakazka",
            &[
                ("C.Zakazky", text("2509")),
                ("C.Faktury", text("1509")),
                ("Odberatel", link(buk.record_id)),
                ("ObjObj", text("OBJ")),
                ("Obj", text("4709")),
                ("Datum_dodania", Kind::Temporal("2027-01-20".into())),
                ("Datum_vystavenia", Kind::Temporal("2027-01-22".into())),
                ("Datum_splatnosti", Kind::Temporal("2027-02-05".into())),
                ("Spolu bez DPH", eur("551")),
                ("Spolu DPH", eur("0")),
                ("Spolu s DPH", eur("551")),
                ("Dodacia_adresa", link(place)),
                ("Dodanie Ulica", text("Skladni 5")),
                ("Dodanie PSC", text("77900")),
                ("Dodanie Mesto", text("Olomouc")),
                ("Dodanie Stat", text("CZ")),
                ("SPZ", text("BA123XY")),
                ("Sofer", text("Jan Novy")),
                ("c.OP", text("AB123456")),
            ],
        )
        .await;
    for (order, rate, base, tax) in [
        (domestic, "23", "300", "69"),
        (eu, "0", "551", "0"),
        (domestic, "5", "29.7", "1.49"),
    ] {
        f.insert(
            "DPH_zakazky",
            &[
                ("Zakazka", link(order)),
                ("Sadzba", Kind::Decimal(rate.into())),
                ("Zaklad", eur(base)),
                ("DPH", eur(tax)),
            ],
        )
        .await;
    }
    let card = async |code: &str, product: &str| {
        f.insert(
            "Skladova_karta",
            &[("C.Karty", text(code)), ("Tovar", text(product))],
        )
        .await
    };
    let chair = card(
        "501",
        "Jedalenska stolicka z masivneho duboveho dreva s calunenym sedadlom",
    )
    .await;
    let book = card("502", "Kniha o dreve").await;
    let desk = card("503", "Dubovy stol").await;
    for (order, product, rate, batch, expiry, pack, price) in [
        (domestic, chair, "23", "A15", "2029-03-31", "4", "150"),
        (eu, desk, "0", "C37", "2028-07-15", "2", "275.5"),
    ] {
        f.insert(
            "Tovar",
            &[
                ("C.Zakazky", link(order)),
                ("C.Karty", link(product)),
                ("DPH %", Kind::Decimal(rate.into())),
                ("Sarza", text(batch)),
                ("Expiracia", Kind::Temporal(expiry.into())),
                ("Ks v Kart", text(pack)),
                ("JPC", eur(price)),
                ("PocetMJ", Kind::Decimal("2".into())),
            ],
        )
        .await;
    }

    (domestic, eu, book)
}

#[tokio::test]
#[serial_test::serial]
async fn both_invoice_files_print_existing_orders_2508_and_2509_exactly() {
    let f = Fixture::new().await;
    let (domestic, eu, book) = saved_orders(&f).await;

    // Attaching must not change the table family, column ownership or schema revision.
    let catalog = async || {
        sqlx::query_as::<_, (i64, i64, Option<i64>, bool)>(
            "SELECT t.id, t.row_revision, t.root_table_definition_id, c.invoice_template_managed
             FROM table_definitions t JOIN table_definition_columns c ON c.table_definition_id = t.id
             JOIN schemas s ON s.id = t.schema_id
             WHERE s.name = $1 OR t.is_global ORDER BY t.id, c.id",
        ).bind(&f.profile).fetch_all(&f.db).await.unwrap()
    };
    let before = catalog().await;
    let lists = vec![
        list("items[]", "Tovar", "C.Zakazky"),
        list("rates[]", "DPH_zakazky", "Zakazka"),
    ];
    let invoice = f
        .template("faktura", include_str!("faktura.txt"), lists.clone())
        .await;
    let invoice_eu = f
        .template("faktura_eu", include_str!("faktura_eu.txt"), lists)
        .await;
    for request in [&invoice, &invoice_eu] {
        let result = apply_invoice_template_table(&f.db, request.clone())
            .await
            .unwrap();
        assert!(result.tables.is_empty());
    }
    assert_eq!(
        list_enabled_document_templates(&f.db, &f.profile)
            .await
            .unwrap()
            .len(),
        2
    );

    assert_eq!(catalog().await, before);
    let first = f.open(&invoice, domestic).await.unwrap();

    // A second line arrived while the first preview was open.
    f.insert(
        "Tovar",
        &[
            ("C.Zakazky", link(domestic)),
            ("C.Karty", link(book)),
            ("DPH %", Kind::Decimal("5".into())),
            ("Sarza", text("B26")),
            ("Ks v Kart", text("12")),
            ("JPC", eur("9.9")),
            ("PocetMJ", Kind::Decimal("3".into())),
        ],
    )
    .await;
    let stale = f.issue(&first).await.unwrap_err();
    assert_eq!(
        stale.downcast_ref::<Status>().unwrap().code(),
        Code::Aborted
    );
    let revised = f.open(&invoice, domestic).await.unwrap();
    assert_eq!(revised.document_id, first.document_id);
    assert!(revised.document_revision > first.document_revision);
    f.issue(&revised).await.unwrap();
    let european = f.open(&invoice_eu, eu).await.unwrap();
    f.issue(&european).await.unwrap();
    assert_eq!(
        f.output(&revised).await,
        include_bytes!("printed_faktura_2508.txt")
    );
    assert_eq!(
        f.output(&european).await,
        include_bytes!("printed_faktura_eu_2509.txt")
    );

    edit_source(&f.db, &revised.source_records[0], "Obj", "changed").await;
    apply_invoice_template_table(
        &f.db,
        ApplyInvoiceTemplateTableRequest {
            existing_tables: None,
            detach: true,
            ..invoice
        },
    )
    .await
    .unwrap();
    assert_eq!(
        f.output(&revised).await,
        include_bytes!("printed_faktura_2508.txt")
    );
}

const LINES: &str = "{{ Zakazka.Number }} {{ #items }}{{ Tovar.Name }}{{ /items }}";

#[tokio::test]
#[serial_test::serial]
async fn one_profile_grant_allows_creation_and_own_unused_deletion_but_never_editing() {
    use common::proto::kompress::auth::{ListGrantableObjectsRequest, RevokePermissionRequest};
    use server::auth::handlers::roles::{list_grantable_objects, revoke_permission};
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    let choices = list_grantable_objects(&f.db, f.admin(ListGrantableObjectsRequest {
        target_role: "row_writer".into(),
    }).await).await.unwrap().into_inner().objects;
    assert!(!choices.iter().any(|o| o.object == "templates:global"));
    let object = rbac::templates_object(&f.profile);
    let choice = choices.iter().find(|o| o.object == object).unwrap();
    assert_eq!(choice.kind, "templates");
    assert_eq!(choice.allowed_actions, ["create_delete"]);
    let create = f.local("{{ Zakazka.Number }}", None);
    assert_eq!(f.save(create.clone()).await.unwrap_err().code(), Code::PermissionDenied);
    f.grant_templates().await;
    let first = f.save(create.clone()).await.unwrap();
    assert!(first.profile_local && first.owned_by_me);
    let edit = f.local("Order {{ Zakazka.Number }}", Some(first.id));
    assert_eq!(f.save(edit.clone()).await.unwrap_err().code(), Code::PermissionDenied);
    let mut overwrite = f.local("Replacement {{ Zakazka.Number }}", None);
    overwrite.template_name = " ORDER_LABEL ".into();
    assert_eq!(f.save(overwrite).await.unwrap_err().code(), Code::AlreadyExists);
    assert_eq!(f.local_templates().await[0].id, first.id);
    assert_eq!(f.service().register_document_template(f.request(docs::RegisterDocumentTemplateRequest::default()))
        .await.unwrap_err().code(), Code::PermissionDenied);
    assert!(!rbac::may_manage_area("row_writer", rbac::area::TABLE).unwrap());

    let current = f.service().save_profile_document_template(f.admin(edit).await)
        .await.unwrap().into_inner().template_revision.unwrap();
    assert!(!current.owned_by_me);
    assert!(f.local_templates().await[0].owned_by_me);
    assert_eq!(f.remove(first.id).await.unwrap_err().code(), Code::Aborted);
    let peer = Fixture {
        db: f.db.clone(), profile: f.profile.clone(),
        writer: sqlx::query_scalar(
            "INSERT INTO users (username, role, phone_country) VALUES ('peer', 'row_writer', 'SK') RETURNING id",
        ).fetch_one(&f.db).await.unwrap(),
    };
    assert!(!peer.local_templates().await[0].owned_by_me);
    assert_eq!(peer.remove(current.id).await.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(f.delete_template(current.id).await.unwrap_err().code(), Code::NotFound);

    let reviewed = f.review_local(current.id).await.unwrap();
    revoke_permission(&f.db, f.admin(RevokePermissionRequest {
        role: "row_writer".into(), object: object.clone(), action: rbac::action::CREATE_DELETE.into(),
    }).await).await.unwrap();
    assert_eq!(f.save(create).await.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(f.remove_local_review(current.id, reviewed).await.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(f.local_templates().await[0].id, current.id);
    f.grant_templates().await;
    f.remove(current.id).await.unwrap();
    assert!(f.local_templates().await.is_empty());
    assert!(f.has_table("Zakazka").await);
    assert_eq!(f.remove(current.id).await.unwrap_err().code(), Code::NotFound);
    server::table_definition::delete_profile(&f.db, td::DeleteProfileRequest {
        profile_name: f.profile.clone(),
    }).await.unwrap();
    assert!(!rbac::enforce("row_writer", &object, rbac::action::CREATE_DELETE).unwrap());
}

#[tokio::test]
#[serial_test::serial]
async fn profile_templates_check_all_sources_and_roll_back_unreadable_bindings() {
    let f = Fixture::new().await;
    f.table("Company", &[("Title", Text)]).await;
    f.table("Buyer", &[("Name", Text), ("Company", Link("Company".into()))]).await;
    f.table("Zakazka", &[("Number", Text), ("Customer", Link("Buyer".into()))]).await;
    f.table("Tovar", &[("Name", Text), ("Order", Link("Zakazka".into()))]).await;
    f.grant_templates().await;
    for table in ["Company", "Tovar"] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('row_writer', $1, 'deny_read')")
            .bind(rbac::table_object(&f.profile, table)).execute(&f.db).await.unwrap();
    }
    rbac::reload(&f.db).await.unwrap();
    let path = "{{ Zakazka.Customer.Company.Title }}";
    assert_eq!(f.save(f.local(path, None)).await.unwrap_err().code(), Code::PermissionDenied);
    let mut list_template = f.local(LINES, None);
    list_template.existing_tables.as_mut().unwrap().lists.push(list("items[]", "Tovar", "Order"));
    assert_eq!(f.save(list_template).await.unwrap_err().code(), Code::PermissionDenied);
    let mut unknown = f.local("{{ Missing.Title }}", None);
    unknown.existing_tables.as_mut().unwrap().root_table = "Missing".into();
    assert_eq!(f.save(unknown).await.unwrap_err().code(), Code::PermissionDenied);
    assert!(f.local_templates().await.is_empty());
    let first = f.save(f.local("{{ Zakazka.Number }}", None)).await.unwrap();
    assert_eq!(f.local_templates().await[0].id, first.id);
    let counts = sqlx::query_as::<_, (i64, i64, i64)>(
        "SELECT (SELECT count(*) FROM doc_versions), (SELECT count(*) FROM doc_bindings),
                (SELECT count(*) FROM table_definitions WHERE table_name = 'Missing')",
    ).fetch_one(&f.db).await.unwrap();
    assert_eq!(counts, (1, 1, 0));
}

#[tokio::test]
#[serial_test::serial]
async fn local_templates_stay_out_of_the_library_other_profiles_and_blueprints() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    let other = f.another_year().await;
    other.table("Zakazka", &[("Number", Text)]).await;
    test_support::data_writer(&f.db, &other.profile).await;
    f.grant_templates().await;
    let source = "Only here {{ Zakazka.Number }}";
    assert_eq!(other.save(other.local(source, None)).await.unwrap_err().code(), Code::PermissionDenied);
    let mut global = f.local(source, None);
    global.profile_name = "global".into();
    assert_eq!(f.service().save_profile_document_template(f.admin(global).await).await.unwrap_err().code(), Code::InvalidArgument);
    let local = f.save(f.local(source, None)).await.unwrap();
    assert!(other.local_templates().await.is_empty());
    assert!(f.library(docs::DocumentFormat::PlainText).await.is_empty());
    assert!(server::documents::get_document_template_revision(&f.db, &other.profile, local.id).await.unwrap().is_none());
    assert_eq!(f.delete_template(local.id).await.unwrap_err().code(), Code::NotFound);
    assert_eq!(apply_invoice_template_table(&f.db, td::ApplyInvoiceTemplateTableRequest {
        profile_name: f.profile.clone(), template_name: local.template_name.clone(),
        template_revision_id: local.id, detach: true, ..Default::default()
    }).await.unwrap_err().code(), Code::NotFound);
    for (name, id) in [("doc_templates", local.template_id), ("doc_versions", local.id)] {
        let rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM search_index_outbox WHERE table_name = $1 AND row_id = $2",
        ).bind(name).bind(id).fetch_one(&f.db).await.unwrap();
        assert_eq!(rows, 0);
        let row = server::tables_data::get_table_data(&f.db, common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: "global".into(), table_name: name.into(), id,
        }).await;
        assert!(row.is_err());
    }
    let shared = f.template("order_label", "{{ Zakazka.Number }}", vec![]).await;
    assert_ne!(shared.template_revision_id, local.id);
    assert!(apply_invoice_template_table(&f.db, shared.clone()).await.is_err());
    assert_eq!(f.local_templates().await[0].id, local.id);
    let copied = unique_profile_name();
    server::table_definition::copy_profile(&f.db, td::CopyProfileRequest {
        source_profile_name: f.profile.clone(), target_profile_name: copied.clone(), table_names: vec![],
    }).await.unwrap();
    assert!(list_enabled_document_templates(&f.db, &copied).await.unwrap().is_empty());
    let export = server::table_definition::export_profile_blueprint(&f.db, td::ExportProfileBlueprintRequest {
        profile_name: f.profile.clone(), table_names: vec![],
    }).await.unwrap();
    assert!(!export.blueprint_json.contains("order_label") && !export.blueprint_json.contains("Only here"));
    let retained = f.service().review_document_template_deletion(f.admin(docs::ReviewDocumentTemplateDeletionRequest {
        profile_name: Some(f.profile.clone()), expected_template_revision_id: local.id,
    }).await).await.unwrap().into_inner().retained_tables;
    f.service().delete_profile_document_template(f.admin(docs::DeleteProfileDocumentTemplateRequest {
        profile_name: f.profile.clone(), expected_template_revision_id: local.id,
        expected_retained_tables: retained,
        expected_preview_snapshot_ids: vec![],
    }).await).await.unwrap();
    apply_invoice_template_table(&f.db, shared.clone()).await.unwrap();
    assert!(f.save(f.local(source, None)).await.is_err());
    assert_eq!(f.remove(shared.template_revision_id).await.unwrap_err().code(), Code::NotFound);
}

#[tokio::test]
#[serial_test::serial]
async fn linked_template_settings_protect_a_local_design_without_documents() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.grant_templates().await;
    let local = f.save(f.local("{{ Zakazka.Number }}", None)).await.unwrap();
    f.review_local(local.id).await.unwrap();
    f.table("Notes", &[("Title", Text), ("Design", Link("active_templates".into()))]).await;
    let id = sqlx::query_scalar("SELECT id FROM active_templates WHERE template_id = $1")
        .bind(local.template_id).fetch_one(&f.db).await.unwrap();
    f.insert("Notes", &[("Title", text("Keep")), ("Design", link(id))]).await;
    assert_eq!(f.remove(local.id).await.unwrap_err().code(), Code::FailedPrecondition);
    assert_eq!(f.local_templates().await[0].id, local.id);
}

#[tokio::test]
#[serial_test::serial]
async fn profile_deletion_removes_only_reviewed_previews_and_keeps_source_rows_and_links() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.table("Tovar", &[("Name", Text), ("Order", Link("Zakazka".into()))]).await;
    f.grant_templates().await;
    let mut design = f.local(LINES, None);
    design.existing_tables.as_mut().unwrap().lists.push(list("items[]", "Tovar", "Order"));
    let first = f.save(design.clone()).await.unwrap();
    let order = f.insert("Zakazka", &[("Number", text("15"))]).await;
    let item = f.insert("Tovar", &[("Name", text("Book")), ("Order", link(order))]).await;
    let empty = f.review_local(first.id).await.unwrap();
    assert!(empty.preview_snapshot_ids.is_empty());
    let draft = f.open(&f.local_attachment(&first), order).await.unwrap();
    assert_eq!(f.remove_local_review(first.id, empty).await.unwrap_err().code(), Code::Aborted);
    let reviewed = f.review_local(first.id).await.unwrap();
    assert_eq!(reviewed.preview_snapshot_ids, [draft.snapshot_id]);
    assert!(sqlx::query("DELETE FROM doc_snapshots WHERE id = $1")
        .bind(draft.snapshot_id).execute(&f.db).await.is_err());
    edit_source(&f.db, &draft.source_records[0], "Number", "16").await;
    let refreshed = f.open(&f.local_attachment(&first), order).await.unwrap();
    assert_ne!(draft.snapshot_id, refreshed.snapshot_id);
    assert_eq!(f.remove_local_review(first.id, reviewed).await.unwrap_err().code(), Code::Aborted);

    design.template_source = format!("New {LINES}");
    design.expected_template_revision_id = Some(first.id);
    let latest = f.service().save_profile_document_template(f.admin(design).await)
        .await.unwrap().into_inner().template_revision.unwrap();
    let next = f.insert("Zakazka", &[("Number", text("17"))]).await;
    let another = f.open(&f.local_attachment(&latest), next).await.unwrap();
    let mut separate = f.local("Other {{ Zakazka.Number }}", None);
    separate.template_name = "separate".into();
    let other = f.save(separate).await.unwrap();
    let independent = f.open(&f.local_attachment(&other), order).await.unwrap();
    f.issue(&independent).await.unwrap();
    let review = f.review_local(latest.id).await.unwrap();
    assert_eq!(review.preview_snapshot_ids, [refreshed.snapshot_id, another.snapshot_id]);
    assert!(review.deletion_tables.is_empty());
    assert!(review.retained_tables.iter().all(|t| t.has_rows));
    let link_id = review.retained_tables[1].parent_link_column_id.unwrap();
    let mut missing = review.clone();
    missing.preview_snapshot_ids.clear();
    assert_eq!(f.remove_local_review(latest.id, missing).await.unwrap_err().code(), Code::Aborted);
    assert_eq!(f.review_local(latest.id).await.unwrap(), review);
    f.remove_local_review(latest.id, review).await.unwrap();
    let remaining: (bool, bool, bool, bool) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM doc_runs WHERE id = ANY($1)),
                EXISTS (SELECT 1 FROM doc_draft_cycles WHERE document_run_id = ANY($1)),
                EXISTS (SELECT 1 FROM doc_snapshots WHERE document_run_id = ANY($1)),
                EXISTS (SELECT 1 FROM table_definition_links WHERE column_id = $2)",
    ).bind(vec![draft.document_id, another.document_id]).bind(link_id).fetch_one(&f.db).await.unwrap();
    assert_eq!(remaining, (false, false, false, true));
    assert_eq!(f.output(&independent).await, b"Other 16");
    for (name, id, column, value) in [("Zakazka", order, "Number", "16"), ("Tovar", item, "Name", "Book")] {
        let row = server::tables_data::get_table_data(&f.db, common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: f.profile.clone(), table_name: name.into(), id,
        }).await.unwrap();
        assert_eq!(row.data[column], value);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_saved_user_adjustment_is_not_an_automatic_profile_preview() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.grant_templates().await;
    let design = f.save(f.local("{{ Zakazka.Number }}", None)).await.unwrap();
    let order = f.insert("Zakazka", &[("Number", text("15"))]).await;
    let draft = f.open(&f.local_attachment(&design), order).await.unwrap();
    let reviewed = f.review_local(design.id).await.unwrap();
    sqlx::query(
        "INSERT INTO doc_snapshots (schema_id, document_run_id, template_version_id, source_records, data, data_sha256, change_kind, version_number)
         SELECT schema_id, document_run_id, template_version_id, source_records, data, data_sha256, 'user_adjustment', version_number + 1
         FROM doc_snapshots WHERE id = $1",
    ).bind(draft.snapshot_id).execute(&f.db).await.unwrap();
    assert_eq!(f.remove_local_review(design.id, reviewed).await.unwrap_err().code(), Code::FailedPrecondition);
    assert_eq!(f.review_local(design.id).await.unwrap_err().code(), Code::FailedPrecondition);
}

#[tokio::test]
#[serial_test::serial]
async fn issuing_and_confirming_profile_deletion_cannot_both_commit() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.grant_templates().await;
    let design = f.save(f.local("{{ Zakazka.Number }}", None)).await.unwrap();
    let order = f.insert("Zakazka", &[("Number", text("15"))]).await;
    let draft = f.open(&f.local_attachment(&design), order).await.unwrap();
    let reviewed = f.review_local(design.id).await.unwrap();
    let issue = server::documents::issue_document(&f.db, DocumentRevisionInput {
        profile_name: f.profile.clone(), document_run_id: draft.document_id,
        expected_revision: draft.document_revision,
    }, f.writer, None);
    let (issued, removed) = tokio::join!(issue, f.remove_local_review(design.id, reviewed));
    assert_ne!(issued.is_ok(), removed.is_ok());
    if issued.is_ok() {
        assert_eq!(f.output(&draft).await, b"15");
        assert!(f.local_templates().await[0].has_issued_documents);
    } else {
        assert!(f.local_templates().await.is_empty());
        assert!(get_latest_snapshot_for_run(&f.db, &f.profile, draft.document_id).await.unwrap().is_none());
    }
}

#[tokio::test]
#[serial_test::serial]
async fn administrator_edits_preserve_profile_template_history_and_block_owner_deletion() {
    use td::table_definition_server::TableDefinition;
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.grant_templates().await;
    let first = f.save(f.local("Order {{ Zakazka.Number }}", None)).await.unwrap();
    let order = f.insert("Zakazka", &[("Number", text("15"))]).await;
    let draft = f.open(&f.local_attachment(&first), order).await.unwrap();
    let review = f.review_local(first.id).await.unwrap();
    assert_eq!(review.preview_snapshot_ids, [draft.snapshot_id]);
    assert!(!f.local_templates().await[0].has_issued_documents);
    f.issue(&draft).await.unwrap();
    assert_eq!(f.remove_local_review(first.id, review).await.unwrap_err().code(), Code::FailedPrecondition);
    let edit = f.local("New {{ Zakazka.Number }}", Some(first.id));
    let latest = f.service().save_profile_document_template(f.admin(edit).await)
        .await.unwrap().into_inner().template_revision.unwrap();
    assert_eq!(latest.template_id, first.template_id);
    let pending = refresh_document_draft(&f.db, DocumentRevisionInput {
        profile_name: f.profile.clone(), document_run_id: draft.document_id,
        expected_revision: draft.document_revision,
    }, Some(latest.id), Some(f.writer)).await.unwrap();
    assert_eq!(pending.state, DocumentState::Draft);
    assert_eq!(pending.template_revision_id, latest.id);
    assert_eq!(f.remove(latest.id).await.unwrap_err().code(), Code::FailedPrecondition);
    assert!(f.local_templates().await[0].has_issued_documents);
    let service = server::table_definition::grpc::TableDefinitionService::new(f.db.clone());
    let detach = ApplyInvoiceTemplateTableRequest { detach: true, ..f.local_attachment(&latest) };
    assert_eq!(service.apply_invoice_template_table(f.request(detach.clone())).await.unwrap_err().code(), Code::PermissionDenied);
    let stale = ApplyInvoiceTemplateTableRequest { template_revision_id: first.id, ..detach.clone() };
    assert_eq!(service.apply_invoice_template_table(f.admin(stale).await).await.unwrap_err().code(), Code::Aborted);
    service.apply_invoice_template_table(f.admin(detach).await).await.unwrap();
    assert!(f.local_templates().await.is_empty());
    assert_eq!(f.output(&draft).await, b"Order 15");
    let kept = get_snapshot_revision_for_run(&f.db, &f.profile, draft.document_id, Some(pending.revision))
        .await.unwrap().unwrap();
    assert_eq!(kept.id, pending.id);
}

#[tokio::test]
#[serial_test::serial]
async fn profile_typst_templates_attach_to_existing_tables_only() {
    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    test_support::enable_profile_modules(&db, &profile, &["documents"]).await;
    let writer = test_support::data_writer(&db, &profile).await;
    let f = Fixture { db, profile, writer };
    f.table("Zakazka", &[("Number", Text)]).await;
    f.grant_templates().await;
    let mut request = f.local("#let kompress_fields = (\"Zakazka.Number\",)\n#let kompress_render(data) = [#data.Zakazka.Number]", None);
    request.format = docs::DocumentFormat::Typst.into();
    request.renderer_version = "typst 0.13.1".into();
    let template = f.save(request.clone()).await.unwrap();
    assert_eq!(template.format(), docs::DocumentFormat::Typst);
    assert!(f.library(docs::DocumentFormat::Typst).await.is_empty());
    let active = f.local_templates().await;
    assert_eq!(active[0].existing_tables.as_ref().unwrap().root_table, "Zakazka");
    assert!(active[0].owned_by_me);
    let order = f.insert("Zakazka", &[("Number", text("15"))]).await;
    f.open(&f.local_attachment(&template), order).await.unwrap();
    f.remove(template.id).await.unwrap();
    let another = f.save(request).await.unwrap();
    let draft = f.open(&f.local_attachment(&another), order).await.unwrap();
    f.issue(&draft).await.unwrap();
    assert_eq!(f.remove(another.id).await.unwrap_err().code(), Code::FailedPrecondition);
    apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
        detach: true, ..f.local_attachment(&another)
    }).await.unwrap();
    assert!(f.output(&draft).await.starts_with(b"%PDF"));
}

#[tokio::test]
#[serial_test::serial]
async fn deleting_an_unused_template_requires_admin_and_the_reviewed_library_revision() {
    let f = Fixture::new().await;
    let first = f.template("invoice", "{{ Zakazka.Number }}", vec![]).await.template_revision_id;
    let service = DocumentDataServiceImpl { db_pool: f.db.clone() };
    let denied = service.delete_document_template(f.request(docs::DeleteDocumentTemplateRequest {
        expected_retained_tables: Vec::new(),
        expected_deletion_tables: Vec::new(),
        expected_template_revision_id: first,
    })).await.unwrap_err();
    assert_eq!(denied.code(), Code::PermissionDenied);
    assert_eq!(f.delete_template(0).await.unwrap_err().code(), Code::InvalidArgument);
    let second = f.template("invoice", "Order {{ Zakazka.Number }}", vec![]).await.template_revision_id;
    assert_eq!(f.delete_template(first).await.unwrap_err().code(), Code::Aborted);
    // The library may choose an older revision again.
    f.template("invoice", "{{ Zakazka.Number }}", vec![]).await;
    let library = f.library(docs::DocumentFormat::PlainText).await;
    assert_eq!(library[0].id, first);
    assert!(f.review(first).await.unwrap().expected_deletion_tables.is_empty());
    assert_eq!(f.delete_template(second).await.unwrap_err().code(), Code::Aborted);
    assert!(sqlx::query("DELETE FROM doc_versions WHERE id = $1")
        .bind(second).execute(&f.db).await.is_err());
    f.delete_template(first).await.unwrap();
    assert!(f.library(docs::DocumentFormat::PlainText).await.is_empty());
    let remains: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM doc_templates WHERE id = $1)
             OR EXISTS (SELECT 1 FROM doc_versions WHERE template_id = $1)
             OR EXISTS (SELECT 1 FROM doc_template_heads WHERE template_id = $1)",
    ).bind(library[0].template_id).fetch_one(&f.db).await.unwrap();
    assert!(!remains);
    let replacement = f.template("invoice", "{{ Zakazka.Number }}", vec![]).await;
    assert_eq!(f.delete_template(first).await.unwrap_err().code(), Code::NotFound);
    assert_eq!(f.library(docs::DocumentFormat::PlainText).await[0].id, replacement.template_revision_id);
}

#[tokio::test]
#[serial_test::serial]
async fn deleting_an_imported_typst_template_uses_the_library_fallback() {
    let f = Fixture::new().await;
    let template = register_document_template_revision(&f.db, template_input("Invoice", "typst 0.13.1")).await.unwrap();
    // Blueprint imports create the template and its version without a separate head.
    sqlx::query("DELETE FROM doc_template_heads WHERE template_id = $1")
        .bind(template.template_id).execute(&f.db).await.unwrap();
    f.review(template.id).await.unwrap();
    f.delete_template(template.id).await.unwrap();
    assert!(f.library(docs::DocumentFormat::Typst).await.is_empty());
}

#[tokio::test]
#[serial_test::serial]
async fn another_profiles_attachment_or_detached_draft_protects_every_revision() {
    let f = Fixture::new().await;
    let other = f.another_year().await;
    other.table("Zakazka", &[("Number", Text)]).await;
    let old = other.template("invoice", "{{ Zakazka.Number }}", vec![]).await;
    let latest = f.template("invoice", "Order {{ Zakazka.Number }}", vec![]).await.template_revision_id;
    apply_invoice_template_table(&f.db, old.clone()).await.unwrap();
    assert_eq!(f.delete_template(latest).await.unwrap_err().code(), Code::Aborted);
    let detach = ApplyInvoiceTemplateTableRequest { existing_tables: None, detach: true, ..old.clone() };
    apply_invoice_template_table(&f.db, detach.clone()).await.unwrap();

    let order = other.insert("Zakazka", &[("Number", text("2507"))]).await;
    apply_invoice_template_table(&f.db, old.clone()).await.unwrap();
    test_support::data_writer(&f.db, &other.profile).await;
    let draft = other.open(&old, order).await.unwrap();
    apply_invoice_template_table(&f.db, detach).await.unwrap();
    assert_eq!(f.delete_template(latest).await.unwrap_err().code(), Code::FailedPrecondition);
    assert!(f.review(latest).await.unwrap_err().message().contains(&other.profile));
    assert_eq!(draft.template_revision_id, old.template_revision_id);
}

#[tokio::test]
#[serial_test::serial]
async fn catalog_links_to_an_old_revision_prevent_template_deletion() {
    let f = Fixture::new().await;
    let old = f.template("invoice", "{{ Zakazka.Number }}", vec![]).await;
    let latest = f.template("invoice", "Order {{ Zakazka.Number }}", vec![]).await.template_revision_id;
    f.table("Notes", &[("Title", Text), ("Design", Link("doc_versions".into()))]).await;
    f.insert("Notes", &[("Title", text("Keep")), ("Design", link(old.template_revision_id))]).await;
    let error = f.review(latest).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("Notes") && error.message().contains(&f.profile));
}

#[tokio::test]
#[serial_test::serial]
async fn detached_issue_opens_and_prints_and_the_saved_template_can_be_attached_again() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    let order = f.insert("Zakazka", &[("Number", text("2507"))]).await;
    let template = f.template("invoice", "{{ Zakazka.Number }}", vec![]).await;
    apply_invoice_template_table(&f.db, template.clone()).await.unwrap();
    let draft = f.open(&template, order).await.unwrap();
    edit_source(&f.db, &draft.source_records[0], "Number", "2508").await;
    let first = f.open(&template, order).await.unwrap();
    f.issue(&first).await.unwrap();
    apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
        existing_tables: None, detach: true, ..template.clone()
    }).await.unwrap();
    assert_eq!(f.review(template.template_revision_id).await.unwrap_err().code(), Code::FailedPrecondition);
    let service = DocumentDataServiceImpl { db_pool: f.db.clone() };
    let revision = docs::DocumentRevisionRef {
        profile_name: f.profile.clone(), document_id: first.document_id, document_revision: first.document_revision,
    };
    let opened = service.refresh_document_draft(f.request(docs::RefreshDocumentDraftRequest {
        expected_revision: Some(revision.clone()), apply_template_revision_id: None,
    })).await.unwrap().into_inner().document.unwrap();
    assert_eq!(opened.state(), docs::DocumentState::Issued);
    let printed = service.get_document_output(f.request(revision.clone())).await.unwrap().into_inner();
    assert_eq!(printed.content, b"2508");
    let earlier = service.get_document_revision(f.request(docs::DocumentRevisionRef {
        profile_name: f.profile.clone(), document_id: draft.document_id, document_revision: draft.document_revision,
    })).await.unwrap().into_inner().document.unwrap();
    assert_eq!(earlier.state(), docs::DocumentState::Draft);
    assert!(earlier.data_json.contains("2507"));
    let text_of_draft = service.get_document_template_revision(f.request(docs::GetDocumentTemplateRevisionRequest {
        profile_name: f.profile.clone(), document_id: draft.document_id,
        document_revision: draft.document_revision, template_revision_id: draft.template_revision_id,
    })).await.unwrap().into_inner().template_revision;
    assert!(text_of_draft.is_some());
    apply_invoice_template_table(&f.db, template.clone()).await.unwrap();
    let next = f.insert("Zakazka", &[("Number", text("2509"))]).await;
    let preview = f.open(&template, next).await.unwrap();
    assert_eq!(preview.template_revision_id, template.template_revision_id);

    // Attach a changed file after another detach. The issue still has its old version.
    apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
        existing_tables: None, detach: true, ..template
    }).await.unwrap();
    let changed = f.template("invoice", "No. {{ Zakazka.Number }}", vec![]).await;
    apply_invoice_template_table(&f.db, changed.clone()).await.unwrap();
    let draft = service.refresh_document_draft(f.request(docs::RefreshDocumentDraftRequest {
        expected_revision: Some(revision), apply_template_revision_id: Some(changed.template_revision_id),
    })).await.unwrap().into_inner().document.unwrap();
    assert_eq!(draft.state(), docs::DocumentState::Draft);
    assert_eq!(draft.template_revision_id, changed.template_revision_id);
}

#[tokio::test]
#[serial_test::serial]
async fn a_reader_can_open_and_refresh_the_first_preview_but_cannot_issue_it() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.table("Tovar", &[("Name", Text), ("Order", Link("Zakazka".into()))]).await;
    let template = f.template("invoice", LINES, vec![list("items[]", "Tovar", "Order")]).await;
    apply_invoice_template_table(&f.db, template.clone()).await.unwrap();
    let order = f.insert("Zakazka", &[("Number", text("2508"))]).await;
    sqlx::query("DELETE FROM role_permissions WHERE role = 'row_writer' AND action <> 'read'")
        .execute(&f.db).await.unwrap();
    rbac::reload(&f.db).await.unwrap();
    let first = f.open(&template, order).await.unwrap();
    f.insert("Tovar", &[("Name", text("Book")), ("Order", link(order))]).await;
    let revised = f.open(&template, order).await.unwrap();
    assert_eq!(first.document_id, revised.document_id);
    assert!(revised.document_revision > first.document_revision);
    assert!(revised.data_json.contains("Book"));
    let service = DocumentDataServiceImpl { db_pool: f.db.clone() };
    let error = service.issue_document(f.request(docs::IssueDocumentRequest {
        expected_revision: Some(docs::DocumentRevisionRef {
            profile_name: f.profile.clone(), document_id: revised.document_id, document_revision: revised.document_revision,
        }),
        ..Default::default()
    })).await.unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
}

#[tokio::test]
#[serial_test::serial]
async fn projected_columns_follow_their_sources_until_issue_and_then_stay_frozen() {
    let f = Fixture::new().await;
    f.table("Company", &[("Name", Text)]).await;
    f.table("Buyer", &[("Name", Text), ("Firma", Link("Company".into()))]).await;
    f.table("Stock", &[("Tovar", Text)]).await;
    let projected = |name: &str, link: &str, target: &str| vec![
        ColumnDefinition { name: link.into(), field_type: Link(target.into()).to_string(), ..Default::default() },
        ColumnDefinition {
            name: name.into(),
            linked_value: Some(td::LinkedValueDefinition {
                link_column: link.into(), source_column: name.into(), mode: td::LinkMode::Lookup as i32,
                ..Default::default()
            }),
            ..Default::default()
        },
    ];
    let mut goods = projected("Tovar", "C.Karty", "Stock");
    goods.push(ColumnDefinition { name: "Order".into(), field_type: Link("Zakazka".into()).to_string(), ..Default::default() });
    for (table, columns) in [("Zakazka", projected("Firma", "Customer", "Buyer")), ("Tovar", goods)] {
        post_table_definition(&f.db, PostTableDefinitionRequest {
            profile_name: f.profile.clone(), table_name: table.into(), row_display_columns: vec![columns[1].name.clone()],
            columns, ..Default::default()
        }).await.unwrap();
    }
    let company = f.insert("Company", &[("Name", text("ABC"))]).await;
    let buyer = f.insert("Buyer", &[("Name", text("Shop")), ("Firma", link(company))]).await;
    let product = f.insert("Stock", &[("Tovar", text("Book"))]).await;
    let order = f.insert("Zakazka", &[("Customer", link(buyer))]).await;
    f.insert("Tovar", &[("Order", link(order)), ("C.Karty", link(product))]).await;
    // The projected company is itself a link, so the paper would show only its number.
    let number = f.template("invoice", "{{ Zakazka.Firma }}", vec![]).await;
    let error = apply_invoice_template_table(&f.db, number).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-document-input-link");
    let template = f.template("invoice",
        "{{ Zakazka.Customer.Name }} {{ Zakazka.Firma.Name }} {{ #items }}{{ Tovar.Tovar }}{{ /items }}",
        vec![list("items[]", "Tovar", "Order")]).await;
    apply_invoice_template_table(&f.db, template.clone()).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('row_writer', $1, 'deny_read')")
        .bind(rbac::table_object(&f.profile, "Stock")).execute(&f.db).await.unwrap();
    rbac::reload(&f.db).await.unwrap();
    assert_eq!(f.open(&template, order).await.unwrap_err().code(), Code::PermissionDenied);
    sqlx::query("DELETE FROM role_permissions WHERE role = 'row_writer' AND action = 'deny_read'")
        .execute(&f.db).await.unwrap();
    rbac::reload(&f.db).await.unwrap();
    let first = f.open(&template, order).await.unwrap();
    let stock = first.source_records.iter().find(|source| source.table_name == "Stock").unwrap();
    edit_source(&f.db, stock, "Tovar", "Paper").await;
    f.rename("Buyer", "Firma", "Owner").await;
    f.rename("Company", "Name", "Title").await;
    let updated = f.open(&template, order).await.unwrap();
    assert!(updated.document_revision > first.document_revision);
    f.issue(&updated).await.unwrap();
    edit_source(&f.db, stock, "Tovar", "Pen").await;
    let owner = updated.source_records.iter().find(|source| source.table_name == "Company").unwrap();
    edit_source(&f.db, owner, "Title", "XYZ").await;
    assert_eq!(f.output(&updated).await, b"Shop ABC Paper");
}

#[tokio::test]
#[serial_test::serial]
async fn importing_reuses_the_library_design_with_a_different_suggested_root() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    let template = f.template("invoice", "{{ Zakazka.Number }}", vec![]).await;
    apply_invoice_template_table(&f.db, template.clone()).await.unwrap();
    let exported = server::table_definition::export_profile_blueprint(&f.db, td::ExportProfileBlueprintRequest {
        profile_name: f.profile.clone(), table_names: vec![],
    }).await.unwrap();
    let mut blueprint: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
    blueprint["profile"]["documents"]["templates"][0]["input_table_name"] = json!("Suggested");
    let imported = unique_profile_name();
    for target in [&f.profile, &imported] {
        let plan = server::table_definition::plan_profile_blueprint_import(&f.db, td::PlanProfileBlueprintImportRequest {
            target_profile_name: target.clone(), blueprint_json: blueprint.to_string(), keep_existing_tables: vec![],
        }).await.unwrap();
        assert!(plan.can_import, "{:?}", plan.actions);
        if target == &imported {
            server::table_definition::import_profile_blueprint(&f.db, td::ImportProfileBlueprintRequest {
                target_profile_name: imported.clone(), blueprint_json: blueprint.to_string(),
                expected_plan_sha256: plan.plan_sha256, keep_existing_tables: vec![],
            }, f.writer).await.unwrap();
        }
    }
    let enabled = list_enabled_document_templates(&f.db, &imported).await.unwrap();
    assert_eq!(enabled[0].id, template.template_revision_id);
    assert_eq!(enabled[0].input_table_name, "Zakazka");
}

#[tokio::test]
#[serial_test::serial]
async fn reverting_an_attachment_preserves_each_revisions_binding_order() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text), ("Name", Text), ("Note", Text)]).await;
    let mut first = f.template("invoice", "{{a}} {{b}}", vec![]).await;
    first.field_bindings = vec![regular_binding("a", "", "Number"), regular_binding("b", "", "Name")];
    apply_invoice_template_table(&f.db, first.clone()).await.unwrap();
    let mut second = f.template("invoice", "{{c}} {{a}} {{b}}", vec![]).await;
    second.field_bindings = vec![regular_binding("c", "", "Note")];
    second.field_bindings.extend(first.field_bindings.clone());
    apply_invoice_template_table(&f.db, second.clone()).await.unwrap();
    for (revision, expected) in [(first, vec!["a", "b"]), (second, vec!["c", "a", "b"])] {
        apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
            existing_tables: None, field_bindings: vec![], ..revision.clone()
        }).await.unwrap();
        let bindings = server::documents::list_document_template_field_bindings(
            &f.db, &f.profile, revision.template_revision_id,
        ).await.unwrap();
        assert_eq!(bindings.iter().map(|b| b.field_path.as_str()).collect::<Vec<_>>(), expected);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_renamed_parent_link_survives_and_another_blueprint_link_conflicts_in_the_plan() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.table("Tovar", &[("Name", Text), ("First", Link("Zakazka".into())), ("Second", Link("Zakazka".into()))]).await;
    let order = f.insert("Zakazka", &[("Number", text("2508"))]).await;
    f.insert("Tovar", &[("Name", text("Book")), ("Second", link(order))]).await;
    let template = f.template("invoice", LINES, vec![list("items[]", "Tovar", "Second")]).await;
    apply_invoice_template_table(&f.db, template.clone()).await.unwrap();
    test_support::set_single_column_alias(&f.db, test_support::SingleColumnAliasChange {
        profile_name: f.profile.clone(), table_name: "Tovar".into(),
        old_column_name: "Second".into(), new_column_name: "Order".into(),
    }).await.unwrap();
    let preview = f.open(&template, order).await.unwrap();
    assert!(preview.data_json.contains("Book"));
    let exported = server::table_definition::export_profile_blueprint(&f.db, td::ExportProfileBlueprintRequest {
        profile_name: f.profile.clone(), table_names: vec![],
    }).await.unwrap();
    let mut blueprint: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
    let templates = &mut blueprint["profile"]["documents"];
    assert_eq!(templates["templates"][0]["source_code"], LINES);
    let link = &mut templates["enabled_templates"][0]["existing_tables"]["lists"][0]["parent_link"];
    assert_eq!(*link, "Order");
    *link = json!("First");
    let plan = server::table_definition::plan_profile_blueprint_import(&f.db, td::PlanProfileBlueprintImportRequest {
        target_profile_name: f.profile.clone(), blueprint_json: blueprint.to_string(), keep_existing_tables: vec![],
    }).await.unwrap();
    assert!(!plan.can_import);
    assert!(plan.actions.iter().any(|action| action.action == "conflict" && action.resource.ends_with("/enabled-template/invoice")));
}

#[tokio::test]
#[serial_test::serial]
async fn renamed_columns_and_the_page_setup_survive_a_copied_year_and_a_blueprint() {
    let f = Fixture::new().await;
    f.table("Country", &[("Code", Text)]).await;
    f.table("Buyer", &[("Name", Text), ("Country", Link("Country".into()))]).await;
    f.table("Zakazka", &[("Number", Text), ("Customer", Link("Buyer".into()))]).await;
    f.table("Tovar", &[("Name", Text), ("Order", Link("Zakazka".into()))]).await;
    let source = [LINES, "{{ Zakazka.Customer.Country.Code }}"].join(" ");
    let template = f.template("invoice", &source, vec![list("items[]", "Tovar", "Order")]).await;
    apply_invoice_template_table(&f.db, template.clone()).await.unwrap();
    for (table, old, new) in [
        ("Zakazka", "Number", "Label"), ("Tovar", "Name", "Goods"), ("Buyer", "Country", "Land"), ("Country", "Code", "Short"),
    ] {
        f.rename(table, old, new).await;
    }

    // Only the page setup of the same text changes. Its old names are not looked up again.
    let layout = common::text_pdf::TextPdfLayout {
        margin_top_mm: 11, margin_bottom_mm: 11, margin_left_mm: 20, margin_right_mm: 20, ..Default::default()
    };
    let revision = register_document_template_revision(&f.db, DocumentTemplateRevisionInput {
        template_name: "invoice".into(), input_table_name: "Zakazka".into(), format: DocumentFormat::PlainText,
        source_code: source, renderer_version: common::text_template::VERSION.into(),
        pdf_layout: Some(layout.clone()), created_by: None,
    }).await.unwrap();
    apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
        template_revision_id: revision.id, existing_tables: None, ..template
    }).await.unwrap();

    let copied = unique_profile_name();
    let copy = async |tables: &[&str]| server::table_definition::copy_profile(&f.db, td::CopyProfileRequest {
        source_profile_name: f.profile.clone(), target_profile_name: copied.clone(),
        table_names: tables.iter().map(|table| table.to_string()).collect(),
    }).await;
    let error = copy(&["Zakazka", "Buyer", "Country"]).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-template-31871f2ef07c");
    copy(&[]).await.unwrap();
    let imported = f.import_year().await;

    for year in [copied, imported] {
        let enabled = list_enabled_document_templates(&f.db, &year).await.unwrap();
        assert_eq!(enabled[0].pdf_layout.as_ref(), Some(&layout));
        let columns = sqlx::query_as::<_, (String, String)>(
            "SELECT b.field_path, c.display_name FROM doc_bindings b JOIN schemas s ON s.id = b.schema_id
             JOIN table_definition_columns c
               ON c.id = COALESCE(b.later_column_ids[1], b.source_column_definition_id, b.column_definition_id)
             JOIN table_definitions t ON t.id = c.table_definition_id AND t.schema_id = s.id
             WHERE s.name = $1 ORDER BY b.field_path COLLATE \"C\"",
        ).bind(&year).fetch_all(&f.db).await.unwrap();
        assert_eq!(columns, [
            ("Zakazka.Customer.Country.Code", "Short"), ("Zakazka.Number", "Label"), ("items[].Tovar.Name", "Goods"),
        ].map(|(field, column)| (field.to_owned(), column.to_owned())));
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_copied_template_reads_the_tables_a_year_already_had_by_column_name() {
    let f = Fixture::new().await;
    f.table("Country", &[("Code", Text), ("Name", Text)]).await;
    f.table("Buyer", &[("Name", Text), ("Country", Link("Country".into()))]).await;
    f.table("Zakazka", &[("Number", Text), ("Customer", Link("Buyer".into()))]).await;
    f.table("Tovar", &[("Name", Text), ("Order", Link("Zakazka".into()))]).await;
    let source = [LINES, "{{ Zakazka.Customer.Name }}{{ Zakazka.Customer.Country.Code }}"].join(" ");
    let template = f.template("invoice", &source, vec![list("items[]", "Tovar", "Order")]).await;
    apply_invoice_template_table(&f.db, template).await.unwrap();
    let copy = async |year: &Fixture, tables: &[&str]| server::table_definition::copy_profile(&f.db, td::CopyProfileRequest {
        source_profile_name: f.profile.clone(), target_profile_name: year.profile.clone(),
        table_names: tables.iter().map(|table| table.to_string()).collect(),
    }).await;

    // The same columns were created in another order here.
    let year = f.another_year().await;
    year.table("Country", &[("Name", Text), ("Code", Text)]).await;
    year.table("Buyer", &[("Country", Link("Country".into())), ("Name", Text)]).await;
    copy(&year, &["Zakazka", "Tovar"]).await.unwrap();
    let columns = sqlx::query_as::<_, (String, String, String)>(
        "SELECT b.field_path, first.display_name, last.display_name FROM doc_bindings b
         JOIN schemas s ON s.id = b.schema_id
         JOIN table_definition_columns first ON first.id = COALESCE(b.source_column_definition_id, b.column_definition_id)
         JOIN table_definition_columns last
           ON last.id = COALESCE(b.later_column_ids[1], b.source_column_definition_id, b.column_definition_id)
         WHERE s.name = $1 ORDER BY b.field_path COLLATE \"C\"",
    ).bind(&year.profile).fetch_all(&f.db).await.unwrap();
    assert_eq!(columns, [
        ("Zakazka.Customer.Country.Code", "Country", "Code"), ("Zakazka.Customer.Name", "Name", "Name"),
        ("Zakazka.Number", "Number", "Number"), ("items[].Tovar.Name", "Name", "Name"),
    ].map(|(field, first, last)| (field.to_owned(), first.to_owned(), last.to_owned())));

    let lacking = f.another_year().await;
    lacking.table("Country", &[("Name", Text)]).await;
    lacking.table("Buyer", &[("Country", Link("Country".into())), ("Name", Text)]).await;
    let error = copy(&lacking, &["Zakazka", "Tovar"]).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-document-copy-column");
    assert!(error.message().contains("Country") && error.message().contains("Code"));

    // Goods the year already had do not belong to the copied orders.
    let goods = f.another_year().await;
    goods.table("Tovar", &[("Name", Text), ("Order", Text)]).await;
    let error = copy(&goods, &["Zakazka", "Buyer", "Country"]).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-document-list-link");
}

#[tokio::test]
#[serial_test::serial]
async fn a_single_exported_table_is_imported_with_or_without_its_template() {
    let f = Fixture::new().await;
    let year = f.another_year().await;
    for target in [&f, &year] {
        target.table("Zakazka", &[("Number", Text)]).await;
    }
    f.table("Tovar", &[("Name", Text), ("Order", Link("Zakazka".into()))]).await;
    let invoice = f.template("invoice", LINES, vec![list("items[]", "Tovar", "Order")]).await;
    apply_invoice_template_table(&f.db, invoice).await.unwrap();
    let label = year.template("label", "{{ Zakazka.Number }}", vec![]).await;
    apply_invoice_template_table(&year.db, label).await.unwrap();

    let export = async |table: &str| server::table_definition::export_profile_blueprint(&f.db, td::ExportProfileBlueprintRequest {
        profile_name: f.profile.clone(), table_names: vec![table.into()],
    }).await.unwrap().blueprint_json;
    let plan = async |target: &str, blueprint_json: String| server::table_definition::plan_profile_blueprint_import(
        &f.db, td::PlanProfileBlueprintImportRequest {
            target_profile_name: target.into(), blueprint_json, keep_existing_tables: vec![],
        },
    ).await.unwrap();
    // The goods leave the template of the order out, the order takes the goods along.
    for (table, templates) in [("Tovar", vec!["label"]), ("Zakazka", vec!["invoice", "label"])] {
        let blueprint_json = export(table).await;
        let plan = plan(&year.profile, blueprint_json.clone()).await;
        assert!(plan.can_import, "{:?}", plan.actions);
        server::table_definition::import_profile_blueprint(&f.db, td::ImportProfileBlueprintRequest {
            target_profile_name: year.profile.clone(), blueprint_json, expected_plan_sha256: plan.plan_sha256, keep_existing_tables: vec![],
        }, f.writer).await.unwrap();
        let mut enabled = list_enabled_document_templates(&f.db, &year.profile).await.unwrap()
            .into_iter().map(|template| template.template_name).collect::<Vec<_>>();
        enabled.sort();
        assert_eq!(enabled, templates);
    }

    // The review already refuses a file without the list table.
    let mut lacking: serde_json::Value = serde_json::from_str(&export("Zakazka").await).unwrap();
    lacking["tables"].as_array_mut().unwrap().retain(|table| table["name"] != "Tovar");
    assert!(!plan(&unique_profile_name(), lacking.to_string()).await.can_import);
}

#[tokio::test]
#[serial_test::serial]
async fn a_lost_column_hides_neither_other_documents_nor_an_issued_one() {
    let f = Fixture::new().await;
    f.table("Country", &[("Code", Text)]).await;
    f.table("Buyer", &[("Name", Text), ("Country", Link("Country".into()))]).await;
    f.table("Zakazka", &[("Number", Text), ("Customer", Link("Buyer".into()))]).await;
    let first = f.insert("Zakazka", &[("Number", text("2508"))]).await;
    let second = f.insert("Zakazka", &[("Number", text("2509"))]).await;
    let invoice = f.template("invoice", "{{ Zakazka.Number }}{{ Zakazka.Customer.Country.Code }}", vec![]).await;
    let label = f.template("label", "{{ Zakazka.Number }}", vec![]).await;
    for template in [&invoice, &label] {
        apply_invoice_template_table(&f.db, template.clone()).await.unwrap();
    }
    let issued = f.open(&invoice, first).await.unwrap();
    f.issue(&issued).await.unwrap();
    f.open(&invoice, second).await.unwrap();
    let other = f.open(&label, second).await.unwrap();

    // Removing a used column is refused, so make its catalogue entry disappear directly.
    sqlx::query("UPDATE doc_bindings SET later_column_ids = '{0}' WHERE field_path = 'Zakazka.Customer.Country.Code'")
        .execute(&f.db).await.unwrap();
    let error = f.open(&invoice, second).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-document-lost-column");
    let service = DocumentDataServiceImpl { db_pool: f.db.clone() };
    let mut listed = service.get_documents(f.request(docs::GetDocumentsRequest {
        profile_name: f.profile.clone(), ..Default::default()
    })).await.unwrap().into_inner().documents.iter().map(|document| document.document_id).collect::<Vec<_>>();
    listed.sort();
    assert_eq!(listed, [issued.document_id, other.document_id]);
    let opened = service.refresh_document_draft(f.request(docs::RefreshDocumentDraftRequest {
        expected_revision: Some(docs::DocumentRevisionRef {
            profile_name: f.profile.clone(), document_id: issued.document_id, document_revision: issued.document_revision,
        }),
        apply_template_revision_id: None,
    })).await.unwrap().into_inner().document.unwrap();
    assert_eq!(opened.state(), docs::DocumentState::Issued);
    assert_eq!(f.output(&issued).await, b"2508");
}

#[tokio::test]
#[serial_test::serial]
async fn a_used_column_stays_and_a_lost_one_is_named_in_the_template_list() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Label", Text), ("Number", Text), ("Note", Text)]).await;
    f.table("Tovar", &[("Name", Text), ("Order", Link("Zakazka".into()))]).await;
    let template = f.template("invoice", LINES, vec![list("items[]", "Tovar", "Order")]).await;
    apply_invoice_template_table(&f.db, template.clone()).await.unwrap();
    let remove = async |table: &str, column: &str| f.redefine(table, table, Some(column)).await;
    for (table, column) in [("Zakazka", "Number"), ("Tovar", "Order")] {
        let error = remove(table, column).await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-document-column-in-use");
        assert!(error.message().contains("invoice"));
    }
    remove("Zakazka", "Note").await.unwrap();

    // A profile can already have lost its columns before they were protected.
    sqlx::query(r#"UPDATE active_templates SET existing_tables = '[{"collection_path":"items[]","link_column_id":0}]'"#)
        .execute(&f.db).await.unwrap();
    sqlx::query("DELETE FROM doc_bindings WHERE field_path = 'Zakazka.Number'").execute(&f.db).await.unwrap();
    let service = DocumentDataServiceImpl { db_pool: f.db.clone() };
    let listed = service.list_enabled_document_templates(f.request(docs::ListEnabledDocumentTemplatesRequest {
        profile_name: f.profile.clone(),
    })).await.unwrap().into_inner().templates;
    assert_eq!(listed[0].template_name, "invoice");
    assert_eq!(listed[0].lost_fields, ["Zakazka.Number", "items[]"]);
    apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
        existing_tables: None, detach: true, ..template
    }).await.unwrap();
    remove("Tovar", "Order").await.unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn a_new_column_with_an_old_name_from_the_text_can_be_removed() {
    let f = Fixture::new().await;
    f.table("Buyer", &[("Name", Text)]).await;
    post_table_definition(&f.db, PostTableDefinitionRequest {
        profile_name: f.profile.clone(), table_name: "Zakazka".into(), row_display_columns: vec!["Number".into()],
        columns: vec![
            ColumnDefinition { name: "Number".into(), field_type: Text.to_string(), ..Default::default() },
            ColumnDefinition { name: "Customer".into(), field_type: Link("Buyer".into()).to_string(), ..Default::default() },
            ColumnDefinition {
                name: "Name".into(),
                linked_value: Some(td::LinkedValueDefinition {
                    link_column: "Customer".into(), source_column: "Name".into(), mode: td::LinkMode::Lookup as i32,
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
        ..Default::default()
    }).await.unwrap();
    let template = f.template("invoice", "{{ Zakazka.Customer.Name }} {{ Zakazka.Name }}", vec![]).await;
    apply_invoice_template_table(&f.db, template).await.unwrap();
    // The text names the shown column, which reads the link of the template.
    let error = f.redefine("Zakazka", "Zakazka", Some("Name")).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-document-column-in-use");

    f.rename("Zakazka", "Customer", "Client").await;
    f.rename("Zakazka", "Name", "Label").await;
    let text_column = |name: &str| ColumnDefinition { name: name.into(), field_type: Text.to_string(), ..Default::default() };
    server::table_definition::add_table_columns(&f.db, td::AddTableColumnsRequest {
        profile_name: f.profile.clone(), table_name: "Zakazka".into(),
        columns: vec![text_column("Customer"), text_column("Name")], ..Default::default()
    }).await.unwrap();
    for column in ["Customer", "Name"] {
        f.redefine("Zakazka", "Zakazka", Some(column)).await.unwrap();
    }
}

#[tokio::test]
#[serial_test::serial]
async fn the_main_table_is_renamed_only_after_the_template_is_detached() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.table("Tovar", &[("Name", Text), ("Order", Link("Zakazka".into()))]).await;
    let template = f.template("invoice", LINES, vec![list("items[]", "Tovar", "Order")]).await;
    apply_invoice_template_table(&f.db, template.clone()).await.unwrap();
    f.redefine("Tovar", "Goods", None).await.unwrap();
    let error = f.redefine("Zakazka", "Objednavka", None).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-document-table-in-use");
    assert!(error.message().contains("Zakazka") && error.message().contains("invoice"));
    assert_eq!(list_enabled_document_templates(&f.db, &f.profile).await.unwrap().len(), 1);

    apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
        existing_tables: None, detach: true, ..template
    }).await.unwrap();
    f.redefine("Zakazka", "Objednavka", None).await.unwrap();
    // The catalog keeps its suggested name. This installation now uses the renamed table.
    let input = |name: &str| DocumentTemplateRevisionInput {
        template_name: name.into(), input_table_name: "Objednavka".into(), format: DocumentFormat::PlainText,
        source_code: "{{ Objednavka.Number }}".into(), renderer_version: common::text_template::VERSION.into(),
        pdf_layout: None, created_by: None,
    };
    let renamed = register_document_template_revision(&f.db, input("invoice")).await.unwrap();
    apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
        profile_name: f.profile.clone(), template_name: "invoice".into(), template_revision_id: renamed.id,
        existing_tables: Some(TextTemplateAttachment { root_table: "Objednavka".into(), lists: vec![] }),
        ..Default::default()
    }).await.unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn attached_field_follows_each_link_from_the_bound_table() {
    let f = Fixture::new().await;
    f.table("Countries", &[("C.Name", Text)]).await;
    f.table(
        "Buyer",
        &[("Name", Text), ("Country", Link("Countries".into()))],
    )
    .await;
    f.table(
        "Zakazka",
        &[("Number", Text), ("Customer", Link("Buyer".into()))],
    )
    .await;
    let country = f
        .insert("Countries", &[("C.Name", text("Slovensko"))])
        .await;
    let buyer = f
        .insert(
            "Buyer",
            &[("Name", text("ABC")), ("Country", link(country))],
        )
        .await;
    let order = f
        .insert(
            "Zakazka",
            &[("Number", text("15")), ("Customer", link(buyer))],
        )
        .await;
    let bad = f
        .template("invoice", "{{ Zakazka.Customer.Country.Missing }}", vec![])
        .await;
    assert_eq!(
        apply_invoice_template_table(&f.db, bad)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let invoice = f
        .template(
            "invoice",
            r#"{{ Zakazka.Customer.Country."C.Name" }}"#,
            vec![],
        )
        .await;
    apply_invoice_template_table(&f.db, invoice.clone())
        .await
        .unwrap();
    let draft = f.open(&invoice, order).await.unwrap();
    let data: serde_json::Value = serde_json::from_str(&draft.data_json).unwrap();
    assert_eq!(
        data["Zakazka"]["Customer"]["Country"]["C.Name"],
        "Slovensko"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn list_without_a_link_cannot_be_attached() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.table("Tovar", &[("Name", Text), ("Order", Text)]).await;
    let request = f
        .template("invoice", LINES, vec![list("items[]", "Tovar", "Order")])
        .await;
    let error = apply_invoice_template_table(&f.db, request)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        "server-document-list-link"
    );
    for invalid in [
        "{{ Zakazka.Number }} {{ Tovar.Name }}",
        "{{ Zakazka.Missing }}",
        "{{ Zakazka.Number.Name }}",
        "{{ Zakazka.Number }} {{ #items }}hello{{ /items }}",
    ] {
        let request = f.template("invoice", invalid, vec![]).await;
        assert_eq!(
            apply_invoice_template_table(&f.db, request)
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
    assert!(
        list_enabled_document_templates(&f.db, &f.profile)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
#[serial_test::serial]
async fn two_links_require_a_choice_and_keep_it_after_a_layout_change() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.table(
        "Tovar",
        &[
            ("Name", Text),
            ("First", Link("Zakazka".into())),
            ("Second", Link("Zakazka".into())),
        ],
    )
    .await;
    let a = f.insert("Zakazka", &[("Number", text("A"))]).await;
    let b = f.insert("Zakazka", &[("Number", text("B"))]).await;
    f.insert(
        "Tovar",
        &[
            ("Name", text("Book")),
            ("First", link(a)),
            ("Second", link(b)),
        ],
    )
    .await;
    let mut request = f
        .template("invoice", LINES, vec![list("items[]", "Tovar", "")])
        .await;
    assert!(
        apply_invoice_template_table(&f.db, request.clone())
            .await
            .is_err()
    );
    request.existing_tables.as_mut().unwrap().lists[0].parent_link = "Second".into();
    apply_invoice_template_table(&f.db, request.clone())
        .await
        .unwrap();
    let data = async |template: &ApplyInvoiceTemplateTableRequest, id| {
        let doc = f.open(template, id).await.unwrap();
        serde_json::from_str::<serde_json::Value>(&doc.data_json).unwrap()
    };
    assert_eq!(data(&request, a).await["items"], json!([]));
    let mut revision = f
        .template("invoice", &format!("Invoice {LINES}"), vec![])
        .await;
    revision.existing_tables = None;
    apply_invoice_template_table(&f.db, revision.clone())
        .await
        .unwrap();
    assert_eq!(
        data(&revision, b).await["items"],
        json!([{"Tovar": {"Name": "Book"}}])
    );
    let updated = f
        .template(
            "invoice",
            &[LINES, "{{ #other }}{{ Tovar.Name }}{{ /other }}"].join(" "),
            vec![
                list("items[]", "Tovar", "Second"),
                list("other[]", "Tovar", "First"),
            ],
        )
        .await;
    apply_invoice_template_table(&f.db, updated.clone())
        .await
        .unwrap();
    let c = f.insert("Zakazka", &[("Number", text("C"))]).await;
    f.insert("Tovar", &[("Name", text("Chair")), ("First", link(c))])
        .await;
    let changed = data(&updated, c).await;
    assert_eq!(changed["items"], json!([]));
    assert_eq!(changed["other"], json!([{"Tovar": {"Name": "Chair"}}]));
    apply_invoice_template_table(
        &f.db,
        ApplyInvoiceTemplateTableRequest {
            existing_tables: None,
            detach: true,
            ..updated
        },
    )
    .await
    .unwrap();
    assert!(
        list_enabled_document_templates(&f.db, &f.profile)
            .await
            .unwrap()
            .is_empty()
    );
    let saved = server::tables_data::get_table_data(
        &f.db,
        common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: f.profile.clone(),
            table_name: "Zakazka".into(),
            id: b,
        },
    )
    .await
    .unwrap();
    assert_eq!(saved.data["Number"], "B");
}

#[tokio::test]
#[serial_test::serial]
async fn empty_order_saves_but_opening_requires_read_access_even_to_an_empty_list() {
    let f = Fixture::new().await;
    f.table("Buyer", &[("Name", Text)]).await;
    f.table(
        "Zakazka",
        &[
            ("Number", Text),
            ("Customer", Link("Buyer".into())),
            ("Issued", Date),
        ],
    )
    .await;
    f.table(
        "Tovar",
        &[("Name", Text), ("Order", Link("Zakazka".into()))],
    )
    .await;
    let source = [LINES, "{{ Zakazka.Customer.Name }} {{ Zakazka.Issued }}"].join(" ");
    let invoice = f
        .template("invoice", &source, vec![list("items[]", "Tovar", "Order")])
        .await;
    apply_invoice_template_table(&f.db, invoice.clone())
        .await
        .unwrap();
    let order = f
        .insert("Zakazka", &[("Number", Kind::Empty(Default::default()))])
        .await;
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('row_writer', $1, 'deny_read')")
        .bind(rbac::table_object(&f.profile, "Tovar")).execute(&f.db).await.unwrap();
    rbac::reload(&f.db).await.unwrap();
    assert_eq!(
        f.open(&invoice, order).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let docs = server::documents::list_documents(&f.db, &f.profile, None, None, None, None, 10)
        .await
        .unwrap();
    assert!(docs.is_empty());
    sqlx::query("DELETE FROM role_permissions WHERE role = 'row_writer' AND action = 'deny_read'")
        .execute(&f.db)
        .await
        .unwrap();
    rbac::reload(&f.db).await.unwrap();
    let preview = f.open(&invoice, order).await.unwrap();
    let data: serde_json::Value = serde_json::from_str(&preview.data_json).unwrap();
    assert_eq!(
        data,
        json!({"Zakazka": {"Number": "", "Customer": {"Name": null}, "Issued": ""}, "items": []})
    );
    // The empty customer has no entry in source_records. A saved draft still
    // requires the right to read its table, including on direct and list reads.
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('row_writer', $1, 'deny_read')")
        .bind(rbac::table_object(&f.profile, "Buyer")).execute(&f.db).await.unwrap();
    rbac::reload(&f.db).await.unwrap();
    use common::proto::kompress::document_data::{GetDocumentRequest, GetDocumentsRequest};
    let service = DocumentDataServiceImpl {
        db_pool: f.db.clone(),
    };
    let denied = service
        .get_document(f.request(GetDocumentRequest {
            profile_name: f.profile.clone(),
            document_id: preview.document_id,
        }))
        .await
        .unwrap_err();
    assert_eq!(denied.code(), Code::PermissionDenied);
    let docs = service
        .get_documents(f.request(GetDocumentsRequest {
            profile_name: f.profile.clone(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(docs.documents.is_empty());
}

impl Fixture {
    async fn generate_family(&self) -> docs::DeleteDocumentTemplateRequest {
        let mut request = self.template("generated", "{{number}} {{#lines}}{{item}}{{/lines}}", vec![]).await;
        let column = |name: &str, kind: &str| ColumnDefinition {
            name: name.into(), field_type: kind.into(), required: true, ..Default::default()
        };
        let table = |name: &str, path: &str, columns: Vec<ColumnDefinition>| InvoiceTemplateTableDefinition {
            collection_path: path.into(),
            definition: Some(PostTableDefinitionRequest {
                profile_name: self.profile.clone(), table_name: name.into(),
                row_display_columns: vec![columns.last().unwrap().name.clone()],
                columns, ..Default::default()
            }),
        };
        request.existing_tables = None;
        request.tables = vec![
            table("Zakazka", "", vec![column("Number", "text")]),
            table("Tovar", "lines[]", vec![column("Owner", "link(Zakazka)"), column("Item", "text")]),
        ];
        request.field_bindings = vec![
            regular_binding("number", "", "Number"),
            regular_binding("lines[].item", "lines[]", "Item"),
        ];
        let id = request.template_revision_id;
        apply_invoice_template_table(&self.db, request).await.unwrap();
        self.review(id).await.unwrap()
    }

    async fn review(&self, id: i64) -> Result<docs::DeleteDocumentTemplateRequest, Status> {
        let response = DocumentDataServiceImpl { db_pool: self.db.clone() }
            .review_document_template_deletion(test_support::superadmin_request(docs::ReviewDocumentTemplateDeletionRequest {
                expected_template_revision_id: id, profile_name: None,
            })).await?.into_inner();
        Ok(docs::DeleteDocumentTemplateRequest {
            expected_template_revision_id: id,
            expected_deletion_tables: response.deletion_tables,
            expected_retained_tables: response.retained_tables,
        })
    }

    async fn confirm(&self, review: &docs::DeleteDocumentTemplateRequest) -> Result<(), Status> {
        DocumentDataServiceImpl { db_pool: self.db.clone() }
            .delete_document_template(test_support::superadmin_request(review.clone())).await.map(|_| ())
    }

    async fn has_table(&self, name: &str) -> bool {
        sqlx::query_scalar(
            "SELECT to_regclass(format('%I.%I', $1::text, $2::text)) IS NOT NULL AND EXISTS (
                 SELECT 1 FROM table_definitions d JOIN schemas s ON s.id = d.schema_id
                 WHERE s.name = $1 AND d.table_name = $2
             )",
        ).bind(&self.profile).bind(name).fetch_one(&self.db).await.unwrap()
    }
}

async fn mixed_design(f: &Fixture, format: DocumentFormat, name: &str) -> ApplyInvoiceTemplateTableRequest {
    let (source, renderer) = match format {
        DocumentFormat::PlainText => ("{{invoice.number}} {{#lines}}{{item}}{{/lines}}", common::text_template::VERSION),
        DocumentFormat::Typst => (r#"#let kompress_fields = ("invoice.number", "lines[].item")
#let kompress_render(data) = [#data.invoice.number #for line in data.lines [#line.item]]"#, "typst 0.13.1"),
    };
    let version = register_document_template_revision(&f.db, DocumentTemplateRevisionInput {
        template_name: name.into(), input_table_name: "invoices".into(), format,
        source_code: source.into(), renderer_version: renderer.into(), pdf_layout: None, created_by: None,
    }).await.unwrap();
    ApplyInvoiceTemplateTableRequest {
        profile_name: f.profile.clone(), template_name: name.into(), template_revision_id: version.id,
        existing_tables: Some(TextTemplateAttachment {
            root_table: "Zakazka".into(), lists: vec![list("lines[]", "Tovar", "Owner")],
        }),
        field_bindings: vec![
            regular_binding("invoice.number", "", "Number"),
            regular_binding("lines[].item", "lines[]", "Item"),
        ],
        ..Default::default()
    }
}

#[tokio::test]
#[serial_test::serial]
async fn text_and_typst_share_one_table_family_in_either_creation_order() {
    for (creator, attached) in [
        (DocumentFormat::PlainText, DocumentFormat::Typst),
        (DocumentFormat::Typst, DocumentFormat::PlainText),
    ] {
        let f = Fixture::new().await;
        let mut create = mixed_design(&f, creator, "Original").await;
        let column = |name: &str, kind: &str| ColumnDefinition {
            name: name.into(), field_type: kind.into(), required: true, ..Default::default()
        };
        let table = |name: &str, path: &str, columns: Vec<ColumnDefinition>| InvoiceTemplateTableDefinition {
            collection_path: path.into(), definition: Some(PostTableDefinitionRequest {
                profile_name: f.profile.clone(), table_name: name.into(),
                row_display_columns: vec![columns.last().unwrap().name.clone()], columns, ..Default::default()
            }),
        };
        create.existing_tables = None;
        create.tables = vec![
            table("Zakazka", "", vec![column("Number", "text")]),
            table("Tovar", "lines[]", vec![column("Owner", "link(Zakazka)"), column("Item", "text")]),
        ];
        let made = apply_invoice_template_table(&f.db, create.clone()).await.unwrap();
        assert_eq!(made.tables.len(), 2);
        server::table_definition::add_table_columns(&f.db, td::AddTableColumnsRequest {
            profile_name: f.profile.clone(), table_name: "Zakazka".into(),
            columns: vec![ColumnDefinition { name: "Note".into(), field_type: "text".into(), ..Default::default() }],
            ..Default::default()
        }).await.unwrap();
        let other = mixed_design(&f, attached, "Alternative").await;
        let mut invalid = other.clone();
        invalid.field_bindings[1].column_name = "Missing".into();
        assert_eq!(apply_invoice_template_table(&f.db, invalid).await.unwrap_err().code(), Code::InvalidArgument);
        assert!(server::documents::list_document_template_field_bindings(
            &f.db, &f.profile, other.template_revision_id,
        ).await.unwrap().is_empty());
        let installed = apply_invoice_template_table(&f.db, other.clone()).await.unwrap();
        assert!(installed.tables.is_empty());
        let enabled = list_enabled_document_templates(&f.db, &f.profile).await.unwrap();
        assert_eq!(enabled.len(), 2);
        assert!(enabled.iter().all(|t| t.input_table_name == "Zakazka"));
        assert_ne!(enabled[0].format, enabled[1].format);

        let order = f.insert("Zakazka", &[("Number", text("15"))]).await;
        f.insert("Tovar", &[("Owner", link(order)), ("Item", text("Book"))]).await;
        let first = f.open(&create, order).await.unwrap();
        let second = f.open(&other, order).await.unwrap();
        assert_ne!(first.document_id, second.document_id);
        let expected = json!({"invoice": {"number": "15"}, "lines": [{"item": "Book"}]});
        for (draft, format) in [(&first, creator), (&second, attached)] {
            assert_eq!(serde_json::from_str::<serde_json::Value>(&draft.data_json).unwrap(), expected);
            f.issue(draft).await.unwrap();
            let output = server::documents::get_document_output(
                &f.db, &f.profile, draft.document_id, draft.document_revision,
            ).await.unwrap();
            assert_eq!(output.format(), docs::DocumentFormat::from(format));
            match format {
                DocumentFormat::PlainText => assert_eq!(output.content, b"15 Book"),
                DocumentFormat::Typst => assert!(output.content.starts_with(b"%PDF-")),
            }
        }

        let copied = unique_profile_name();
        server::table_definition::copy_profile(&f.db, td::CopyProfileRequest {
            source_profile_name: f.profile.clone(), target_profile_name: copied.clone(), table_names: vec![],
        }).await.unwrap();
        for year in [copied, f.import_year().await] {
            let restored = list_enabled_document_templates(&f.db, &year).await.unwrap();
            assert_eq!(restored.len(), 2);
            for (saved, original) in restored.iter().zip(&enabled) {
                assert_eq!((saved.id, saved.format), (original.id, original.format));
                assert_eq!(saved.input_table_name, "Zakazka");
                let bindings = server::documents::list_document_template_field_bindings(
                    &f.db, &year, saved.id,
                ).await.unwrap();
                assert_eq!(bindings.iter().map(|b| (b.field_path.as_str(), b.column_name.as_str())).collect::<Vec<_>>(),
                    [("invoice.number", "Number"), ("lines[].item", "Item")]);
            }
        }

        apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
            profile_name: f.profile.clone(), template_name: create.template_name,
            template_revision_id: create.template_revision_id, detach: true, ..Default::default()
        }).await.unwrap();
        assert_eq!(f.open(&other, order).await.unwrap().document_id, second.document_id);
        assert!(!f.output(&first).await.is_empty());
    }
}

#[tokio::test]
#[serial_test::serial]
async fn creator_maps_added_columns_without_recreating_tables_or_changing_old_bindings() {
    let f = Fixture::new().await;
    let created = f.generate_family().await;
    for (table, name) in [("Zakazka", "Note"), ("Tovar", "Code")] {
        server::table_definition::add_table_columns(&f.db, td::AddTableColumnsRequest {
            profile_name: f.profile.clone(), table_name: table.into(),
            columns: vec![ColumnDefinition { name: name.into(), field_type: "text".into(), ..Default::default() }],
            ..Default::default()
        }).await.unwrap();
    }
    let enabled = f.service().list_enabled_document_templates(
        test_support::superadmin_request(docs::ListEnabledDocumentTemplatesRequest { profile_name: f.profile.clone() }),
    ).await.unwrap().into_inner().templates.remove(0);
    let family = enabled.generated_tables.unwrap();
    assert_eq!(family.root_table, "Zakazka");
    assert_eq!(family.lists, vec![list("lines[]", "Tovar", "Owner")]);
    let mut revision = f.template("generated", "{{memo}} {{number}} {{#lines}}{{sku}}{{/lines}}", family.lists).await;
    revision.field_bindings = vec![regular_binding("memo", "", "Note"), regular_binding("lines[].sku", "lines[]", "Code")];
    let mut invalid = revision.clone();
    invalid.existing_tables.as_mut().unwrap().root_table = "Tovar".into();
    assert!(apply_invoice_template_table(&f.db, invalid).await.is_err());
    let mut invalid = revision.clone();
    invalid.field_bindings[1].column_name = "Missing".into();
    assert!(apply_invoice_template_table(&f.db, invalid).await.is_err());
    assert!(server::documents::list_document_template_field_bindings(
        &f.db, &f.profile, revision.template_revision_id,
    ).await.unwrap().is_empty());
    let result = apply_invoice_template_table(&f.db, revision.clone()).await.unwrap();
    assert!(result.tables.is_empty());
    let managed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definition_columns c JOIN table_definitions d ON d.id = c.table_definition_id
                        JOIN schemas s ON s.id = d.schema_id WHERE s.name = $1 AND c.display_name IN ('Note', 'Code')
                        AND c.invoice_template_managed)",
    ).bind(&f.profile).fetch_one(&f.db).await.unwrap();
    assert!(!managed);
    let review = f.review(revision.template_revision_id).await.unwrap();
    assert_eq!(review.expected_deletion_tables.iter().map(|t| t.table_definition_id).collect::<Vec<_>>(),
        created.expected_deletion_tables.iter().map(|t| t.table_definition_id).collect::<Vec<_>>());
    let earlier = server::documents::list_document_template_field_bindings(
        &f.db, &f.profile, created.expected_template_revision_id,
    ).await.unwrap();
    assert_eq!(earlier.len(), 2);
    apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
        template_revision_id: created.expected_template_revision_id,
        existing_tables: None, field_bindings: vec![], ..revision.clone()
    }).await.unwrap();
    let mut restored = revision.clone();
    restored.field_bindings.reverse();
    apply_invoice_template_table(&f.db, restored).await.unwrap();
    let bindings = server::documents::list_document_template_field_bindings(
        &f.db, &f.profile, revision.template_revision_id,
    ).await.unwrap();
    assert_eq!(bindings.len(), 4);
    let order = f.insert("Zakazka", &[("Number", text("17")), ("Note", text("Sale"))]).await;
    f.insert("Tovar", &[("Owner", link(order)), ("Item", text("Pen")), ("Code", text("P1"))]).await;
    let document = f.open(&revision, order).await.unwrap();
    assert_eq!(serde_json::from_str::<serde_json::Value>(&document.data_json).unwrap(),
        json!({"memo":"Sale", "number":"17", "lines":[{"item":"Pen", "sku":"P1"}]}));
}

#[tokio::test]
#[serial_test::serial]
async fn creator_detach_releases_columns_and_protects_the_owner_until_the_last_consumer_detaches() {
    let f = Fixture::new().await;
    let created = f.generate_family().await;
    let other = mixed_design(&f, DocumentFormat::Typst, "Alternative").await;
    apply_invoice_template_table(&f.db, other.clone()).await.unwrap();
    let detach = async |name: &str, version| {
        apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
            profile_name: f.profile.clone(), template_name: name.into(),
            template_revision_id: version, detach: true, ..Default::default()
        }).await.unwrap();
    };
    let remove_owner = async || {
        let revision = sqlx::query_scalar(
            "SELECT d.row_revision FROM table_definitions d JOIN schemas s ON s.id = d.schema_id
             WHERE s.name = $1 AND d.table_name = 'Tovar' AND d.root_table_definition_id IS NOT NULL",
        ).bind(&f.profile).fetch_one(&f.db).await.unwrap();
        server::table_definition::set_table_lifecycle_policy(
            &f.db, &f.profile, "Tovar", Default::default(), revision,
        ).await
    };
    assert!(remove_owner().await.is_err());
    detach("generated", created.expected_template_revision_id).await;
    let marked: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definition_columns c JOIN table_definitions d ON d.id = c.table_definition_id
                        JOIN schemas s ON s.id = d.schema_id WHERE s.name = $1 AND c.invoice_template_managed)",
    ).bind(&f.profile).fetch_one(&f.db).await.unwrap();
    assert!(!marked);
    assert!(remove_owner().await.is_err());
    detach("Alternative", other.template_revision_id).await;
    remove_owner().await.unwrap();
    assert!(f.has_table("Zakazka").await && f.has_table("Tovar").await);
}

#[tokio::test]
#[serial_test::serial]
async fn deleting_a_creator_retains_the_tables_attached_by_another_format() {
    let f = Fixture::new().await;
    let original = f.generate_family().await;
    assert_eq!(original.expected_deletion_tables.len(), 2);
    let alternative = mixed_design(&f, DocumentFormat::Typst, "Alternative").await;
    apply_invoice_template_table(&f.db, alternative.clone()).await.unwrap();
    assert_eq!(f.confirm(&original).await.unwrap_err().code(), Code::Aborted);
    let current = f.review(original.expected_template_revision_id).await.unwrap();
    assert!(current.expected_deletion_tables.is_empty());
    assert_eq!(current.expected_retained_tables.len(), 2);
    f.confirm(&current).await.unwrap();
    let order = f.insert("Zakazka", &[("Number", text("42"))]).await;
    f.insert("Tovar", &[("Owner", link(order)), ("Item", text("Pencil"))]).await;
    let draft = f.open(&alternative, order).await.unwrap();
    assert!(draft.data_json.contains("Pencil"));
}

#[tokio::test]
#[serial_test::serial]
async fn failed_typst_render_leaves_the_reviewed_draft_unissued() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    let order = f.insert("Zakazka", &[("Number", text("15"))]).await;
    let version = register_document_template_revision(&f.db, DocumentTemplateRevisionInput {
        template_name: "invalid".into(), input_table_name: "Zakazka".into(), format: DocumentFormat::Typst,
        source_code: r#"#let kompress_fields = ("Zakazka.Number",)
#let kompress_render(data) = panic("no output")"#.into(),
        renderer_version: "typst 0.13.1".into(), pdf_layout: None, created_by: None,
    }).await.unwrap();
    let request = ApplyInvoiceTemplateTableRequest {
        profile_name: f.profile.clone(), template_name: version.template_name, template_revision_id: version.id,
        existing_tables: Some(TextTemplateAttachment { root_table: "Zakazka".into(), lists: vec![] }),
        ..Default::default()
    };
    apply_invoice_template_table(&f.db, request.clone()).await.unwrap();
    let draft = f.open(&request, order).await.unwrap();
    assert!(f.issue(&draft).await.is_err());
    let saved = f.open(&request, order).await.unwrap();
    assert_eq!(saved.snapshot_id, draft.snapshot_id);
    assert_eq!(saved.state(), docs::DocumentState::Draft);
    assert!(server::documents::get_document_output(
        &f.db, &f.profile, draft.document_id, draft.document_revision,
    ).await.is_err());
}

#[tokio::test]
#[serial_test::serial]
async fn deleting_generated_tables_requires_the_complete_review_across_profiles() {
    let f = Fixture::new().await;
    let first = f.generate_family().await;
    let other = f.another_year().await;
    let review = other.generate_family().await;
    assert_eq!(review.expected_deletion_tables.len(), 4);
    assert_eq!(f.confirm(&first).await.unwrap_err().code(), Code::Aborted);
    let mut stale = review.clone();
    stale.expected_deletion_tables[0].table_revision += 1;
    assert_eq!(f.confirm(&stale).await.unwrap_err().code(), Code::Aborted);
    // Two previews and two rejected confirmations must restore storage and metadata.
    let before: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM active_templates), (SELECT count(*) FROM doc_bindings),
                (SELECT count(*) FROM doc_versions)",
    ).fetch_one(&f.db).await.unwrap();
    assert_eq!(before, (2, 4, 1));
    assert!(f.has_table("Zakazka").await && other.has_table("Tovar").await);
    assert_eq!(f.review(review.expected_template_revision_id).await.unwrap(), review);
    f.confirm(&review).await.unwrap();
    for year in [&f, &other] {
        assert!(!year.has_table("Zakazka").await && !year.has_table("Tovar").await);
    }
    assert!(f.library(docs::DocumentFormat::PlainText).await.is_empty());
}

#[tokio::test]
#[serial_test::serial]
async fn generated_tables_are_reviewed_with_their_scripts_rules_and_version_policies() {
    let f = Fixture::new().await;
    let first = f.generate_family().await;
    let id = first.expected_template_revision_id;
    // Each name is the one of the whole family before anything is removed.
    for table in &first.expected_deletion_tables {
        let plan = server::table_definition::get_table_deletion_plan(&f.db, td::GetTableDeletionPlanRequest {
            profile_name: table.profile_name.clone(), table_name: table.table_name.clone(),
        }, false).await.unwrap();
        assert_eq!(table.review_token, plan.review_token, "{}", table.table_name);
    }
    let changed = first.expected_deletion_tables.iter().find(|t| t.table_name == "Tovar").unwrap().table_definition_id;
    for (change, sql) in [
        ("rule", "INSERT INTO table_validation_rules (table_def_id, data_key, config)
             SELECT table_definition_id, physical_name, '{\"required\": false}'::jsonb FROM table_definition_columns
             WHERE table_definition_id = $1 AND display_name = 'Item'
             ON CONFLICT (table_def_id, data_key) DO UPDATE SET config = EXCLUDED.config"),
        ("script added", "INSERT INTO table_scripts (table_definitions_id, target_table, target_column, target_column_type, script, description, schema_id)
             SELECT d.id, d.table_name, c.physical_name, c.field_type, '1', 'Item name', d.schema_id
             FROM table_definitions d JOIN table_definition_columns c ON c.table_definition_id = d.id
             WHERE d.id = $1 AND c.display_name = 'Item'"),
        ("script body", "UPDATE table_scripts SET script = '2' WHERE table_definitions_id = $1"),
        ("version policy", "INSERT INTO record_version_hooks (table_id, schema_id, revision, manual, buttons, script, bindings)
             SELECT id, schema_id, 1, TRUE, '{}', '1', '{}'::jsonb FROM table_definitions WHERE id = $1"),
    ] {
        let before = f.review(id).await.unwrap();
        let updated = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(changed).execute(&f.db).await.unwrap();
        assert!(updated.rows_affected() > 0, "{change}");
        assert_eq!(f.confirm(&before).await.unwrap_err().code(), Code::Aborted, "{change}");
        let after = f.review(id).await.unwrap();
        for (old, new) in before.expected_deletion_tables.iter().zip(&after.expected_deletion_tables) {
            assert_eq!(old.table_definition_id, new.table_definition_id);
            assert_eq!(old.table_revision, new.table_revision, "{change}: the table revision alone cannot tell");
            assert_eq!(old.review_token != new.review_token, new.table_definition_id == changed, "{change}");
        }
        assert!(f.has_table("Zakazka").await && f.has_table("Tovar").await, "{change}");
    }
    let current = f.review(id).await.unwrap();
    let mut unnamed = current.clone();
    unnamed.expected_deletion_tables[0].review_token.clear();
    assert_eq!(f.confirm(&unnamed).await.unwrap_err().code(), Code::InvalidArgument);
    f.confirm(&current).await.unwrap();
    assert!(!f.has_table("Zakazka").await && !f.has_table("Tovar").await);
    // The family was everything the profile had, and the profile stays.
    let profile: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)")
        .bind(&f.profile).fetch_one(&f.db).await.unwrap();
    assert!(profile);
}

#[tokio::test]
#[serial_test::serial]
async fn a_changed_script_of_an_attached_table_leaves_its_review_current() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    let attachment = f.template("invoice", "{{ Zakazka.Number }}", vec![]).await;
    let id = attachment.template_revision_id;
    apply_invoice_template_table(&f.db, attachment).await.unwrap();
    let review = f.review(id).await.unwrap();
    sqlx::query(
        "INSERT INTO table_scripts (table_definitions_id, target_table, target_column, target_column_type, script, description, schema_id)
         SELECT d.id, d.table_name, c.physical_name, c.field_type, '1', '', d.schema_id
         FROM table_definitions d JOIN table_definition_columns c ON c.table_definition_id = d.id
         WHERE d.id = $1 AND c.display_name = 'Number'",
    ).bind(review.expected_retained_tables[0].table_definition_id).execute(&f.db).await.unwrap();
    assert_eq!(f.review(id).await.unwrap(), review);
    f.confirm(&review).await.unwrap();
    let kept: i64 = sqlx::query_scalar("SELECT count(*) FROM table_scripts WHERE table_definitions_id = $1")
        .bind(review.expected_retained_tables[0].table_definition_id).fetch_one(&f.db).await.unwrap();
    assert!(f.has_table("Zakazka").await);
    assert_eq!(kept, 1);
}

#[tokio::test]
#[serial_test::serial]
async fn generated_tables_with_live_or_soft_deleted_data_block_review_and_confirmation() {
    let f = Fixture::new().await;
    let review = f.generate_family().await;
    let table = format!(r#""{}"."Tovar""#, f.profile);
    for command in [format!("INSERT INTO {table} DEFAULT VALUES"), format!("UPDATE {table} SET deleted = TRUE")] {
        sqlx::query(sqlx::AssertSqlSafe(command)).execute(&f.db).await.unwrap();
        let error = f.review(review.expected_template_revision_id).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert!(error.message().contains(&f.profile) && error.message().contains("Tovar"));
        assert_eq!(f.confirm(&review).await.unwrap_err().message(), error.message());
        assert_eq!(f.library(docs::DocumentFormat::PlainText).await.len(), 1);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn generated_table_removal_refuses_unowned_children_grants_views_and_external_links() {
    let f = Fixture::new().await;
    let review = f.generate_family().await;
    let id = review.expected_template_revision_id;
    let root = review.expected_deletion_tables.iter().find(|t| t.table_name == "Zakazka").unwrap();
    f.table("Extra", &[("Name", Text)]).await;
    sqlx::query("UPDATE table_definitions SET root_table_definition_id = $1 WHERE schema_id = $2 AND table_name = 'Extra'")
        .bind(root.table_definition_id).bind(root.schema_id).execute(&f.db).await.unwrap();
    assert_eq!(f.review(id).await.unwrap_err().code(), Code::FailedPrecondition);
    sqlx::query("UPDATE table_definitions SET root_table_definition_id = NULL WHERE schema_id = $1 AND table_name = 'Extra'")
        .bind(root.schema_id).execute(&f.db).await.unwrap();
    let grant = rbac::table_object(&f.profile, "Zakazka");
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('row_writer', $1, 'read')")
        .bind(&grant).execute(&f.db).await.unwrap();
    assert_eq!(f.review(id).await.unwrap_err().code(), Code::FailedPrecondition);
    sqlx::query("DELETE FROM role_permissions WHERE object = $1").bind(&grant).execute(&f.db).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(r#"CREATE VIEW external_view AS SELECT id FROM "{}"."Tovar""#, f.profile)))
        .execute(&f.db).await.unwrap();
    assert!(f.review(id).await.unwrap_err().message().contains("Tovar"));
    assert_eq!(f.confirm(&review).await.unwrap_err().code(), Code::FailedPrecondition);
    sqlx::query("DROP VIEW external_view").execute(&f.db).await.unwrap();
    assert_eq!(f.review(id).await.unwrap(), review);
    f.table("Other", &[("Note", Text), ("Order", Link("Zakazka".into()))]).await;
    let error = f.review(id).await.unwrap_err();
    assert!(error.message().contains("Other") && error.message().contains("Zakazka"));
    assert!(f.has_table("Other").await && f.has_table("Tovar").await && f.has_table("Zakazka").await);
}

async fn confirm_during_insert(f: &Fixture, review: &docs::DeleteDocumentTemplateRequest) -> Result<(), Status> {
    let mut writer = f.db.begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *writer).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(r#"INSERT INTO "{}"."Zakazka" DEFAULT VALUES"#, f.profile)))
        .execute(&mut *writer).await.unwrap();
    let (result, ()) = tokio::join!(f.confirm(review), async {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)))",
                ).bind(pid).fetch_one(&f.db).await.unwrap();
                if waiting {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }).await.expect("deletion must wait for the inserting transaction");
        writer.commit().await.unwrap();
    });
    result
}

#[tokio::test]
#[serial_test::serial]
async fn a_concurrent_first_insert_blocks_the_entire_reviewed_removal() {
    let f = Fixture::new().await;
    let review = f.generate_family().await;
    let result = confirm_during_insert(&f, &review).await;
    assert_eq!(result.unwrap_err().code(), Code::FailedPrecondition);
    assert!(f.has_table("Zakazka").await && f.has_table("Tovar").await);
}

#[tokio::test]
#[serial_test::serial]
async fn deleting_an_attachment_requires_fresh_row_presence_and_preserves_every_source_and_link() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.table("Tovar", &[("Name", Text), ("Order", Link("Zakazka".into()))]).await;
    let request = f.template("invoice", LINES, vec![list("items[]", "Tovar", "Order")]).await;
    let id = request.template_revision_id;
    apply_invoice_template_table(&f.db, request).await.unwrap();
    let denied = DocumentDataServiceImpl { db_pool: f.db.clone() }
        .review_document_template_deletion(f.request(docs::ReviewDocumentTemplateDeletionRequest {
            expected_template_revision_id: id, profile_name: None,
        })).await.unwrap_err();
    assert_eq!(denied.code(), Code::PermissionDenied);
    let empty = f.review(id).await.unwrap();
    assert!(empty.expected_deletion_tables.is_empty());
    assert_eq!(empty.expected_retained_tables.len(), 2);
    assert!(empty.expected_retained_tables.iter().all(|t| !t.has_rows));
    let link_id = empty.expected_retained_tables[1].parent_link_column_id.unwrap();
    let order = f.insert("Zakazka", &[("Number", text("2508"))]).await;
    assert_eq!(f.confirm(&empty).await.unwrap_err().code(), Code::Aborted);
    let root = f.review(id).await.unwrap();
    assert!(root.expected_retained_tables[0].has_rows && !root.expected_retained_tables[1].has_rows);
    let item = f.insert("Tovar", &[("Name", text("Book")), ("Order", link(order))]).await;
    assert_eq!(f.confirm(&root).await.unwrap_err().code(), Code::Aborted);
    let current = f.review(id).await.unwrap();
    assert!(current.expected_retained_tables.iter().all(|t| t.has_rows));
    f.confirm(&current).await.unwrap();
    let saved: (bool, bool, bool) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM table_definition_links WHERE column_id = $1),
                EXISTS (SELECT 1 FROM active_templates WHERE applied_template_version_id = $2),
                EXISTS (SELECT 1 FROM doc_bindings WHERE template_version_id = $2)",
    ).bind(link_id).bind(id).fetch_one(&f.db).await.unwrap();
    assert_eq!(saved, (true, false, false));
    let row = server::tables_data::get_table_data(&f.db, common::proto::kompress::tables_data::GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "Tovar".into(), id: item,
    }).await.unwrap();
    assert_eq!(row.data["Name"], "Book");
}

#[tokio::test]
#[serial_test::serial]
async fn mixed_profile_removal_requires_both_scopes_and_only_drops_the_generated_family() {
    let f = Fixture::new().await;
    let first = f.generate_family().await;
    let other = f.another_year().await;
    other.table("Zakazka", &[("Number", Text)]).await;
    let attached = other.template("generated", "{{ Zakazka.Number }}", vec![]).await;
    let id = attached.template_revision_id;
    apply_invoice_template_table(&f.db, attached).await.unwrap();
    let review = f.review(id).await.unwrap();
    assert_eq!(review.expected_deletion_tables, first.expected_deletion_tables);
    assert_eq!(review.expected_retained_tables[0].attachment_profile_name, other.profile);
    for generated in [true, false] {
        let mut missing = review.clone();
        if generated { missing.expected_deletion_tables.clear(); } else { missing.expected_retained_tables.clear(); }
        assert_eq!(f.confirm(&missing).await.unwrap_err().code(), Code::Aborted);
    }
    assert!(f.has_table("Zakazka").await && f.has_table("Tovar").await);
    f.confirm(&review).await.unwrap();
    assert!(!f.has_table("Zakazka").await && !f.has_table("Tovar").await);
    assert!(other.has_table("Zakazka").await);
}

#[tokio::test]
#[serial_test::serial]
async fn an_insert_during_confirmation_requires_a_new_attached_table_review() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    let attachment = f.template("invoice", "{{ Zakazka.Number }}", vec![]).await;
    apply_invoice_template_table(&f.db, attachment).await.unwrap();
    let id = f.library(docs::DocumentFormat::PlainText).await[0].id;
    let review = f.review(id).await.unwrap();
    assert!(!review.expected_retained_tables[0].has_rows);
    let result = confirm_during_insert(&f, &review).await;
    assert_eq!(result.unwrap_err().code(), Code::Aborted);
    let latest = f.review(id).await.unwrap();
    assert!(latest.expected_retained_tables[0].has_rows);
    f.confirm(&latest).await.unwrap();
    assert!(f.has_table("Zakazka").await);
}

#[tokio::test]
#[serial_test::serial]
async fn local_removal_requires_a_fresh_source_review_and_read_access_even_for_the_owner() {
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    f.grant_templates().await;
    let local = f.save(f.local("{{ Zakazka.Number }}", None)).await.unwrap();
    let empty = f.review_local(local.id).await.unwrap();
    assert_eq!(empty.retained_tables.len(), 1);
    assert!(!empty.retained_tables[0].has_rows);
    assert_eq!(f.review(local.id).await.unwrap_err().code(), Code::NotFound);
    assert_eq!(f.remove_local_review(local.id, Default::default()).await.unwrap_err().code(), Code::Aborted);
    let order = f.insert("Zakazka", &[("Number", text("2508"))]).await;
    assert_eq!(f.remove_local_review(local.id, empty).await.unwrap_err().code(), Code::Aborted);
    let current = f.review_local(local.id).await.unwrap();
    assert!(current.retained_tables[0].has_rows);
    let object = rbac::table_object(&f.profile, "Zakazka");
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('row_writer', $1, 'deny_read')")
        .bind(&object).execute(&f.db).await.unwrap();
    rbac::reload(&f.db).await.unwrap();
    assert_eq!(f.review_local(local.id).await.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(f.remove_local_review(local.id, current.clone()).await.unwrap_err().code(), Code::PermissionDenied);
    sqlx::query("DELETE FROM role_permissions WHERE role = 'row_writer' AND object = $1 AND action = 'deny_read'")
        .bind(&object).execute(&f.db).await.unwrap();
    rbac::reload(&f.db).await.unwrap();
    f.remove_local_review(local.id, current).await.unwrap();
    let saved = server::tables_data::get_table_data(&f.db, common::proto::kompress::tables_data::GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "Zakazka".into(), id: order,
    }).await.unwrap();
    assert_eq!(saved.data["Number"], "2508");
    assert!(f.local_templates().await.is_empty());
}

#[tokio::test]
#[serial_test::serial]
async fn deleting_invoice_and_items_keeps_bound_adresar_and_products_data() {
    let f = Fixture::new().await;
    f.table("adresar", &[("ICO", Text)]).await;
    f.table("products", &[("Name", Text)]).await;
    let customer = f.insert("adresar", &[("ICO", text("12345678"))]).await;
    let product = f.insert("products", &[("Name", text("Book"))]).await;
    let template = register_document_template_revision(&f.db, DocumentTemplateRevisionInput {
        template_name: "Invoice".into(), input_table_name: "invoice".into(), format: DocumentFormat::PlainText,
        source_code: "{{adresar.ICO}} {{#items}}{{products.Name}}{{/items}}".into(),
        renderer_version: common::text_template::VERSION.into(), pdf_layout: None, created_by: None,
    }).await.unwrap();
    let column = |name: &str, kind: &str| ColumnDefinition {
        name: name.into(), field_type: kind.into(), ..Default::default()
    };
    let table = |name: &str, path: &str, display: &str, columns: Vec<ColumnDefinition>| InvoiceTemplateTableDefinition {
        collection_path: path.into(), definition: Some(PostTableDefinitionRequest {
            profile_name: f.profile.clone(), table_name: name.into(), row_display_columns: vec![display.into()],
            columns, ..Default::default()
        }),
    };
    apply_invoice_template_table(&f.db, ApplyInvoiceTemplateTableRequest {
        profile_name: f.profile.clone(), template_name: template.template_name, template_revision_id: template.id,
        tables: vec![
            table("invoice", "", "Number", vec![
                column("Number", "text"),
                ColumnDefinition { link_mode: td::LinkMode::Copied.into(), ..column("Customer", "link(adresar)") },
            ]),
            table("invoice_items", "items[]", "Quantity", vec![
                ColumnDefinition { required: true, ..column("Owner", "link(invoice)") },
                ColumnDefinition { link_mode: td::LinkMode::Copied.into(), ..column("Product", "link(products)") },
                column("Quantity", "int"),
            ]),
        ],
        field_bindings: vec![
            InvoiceTemplateFieldBinding {
                source_table_name: "adresar".into(), source_column_name: "ICO".into(),
                ..regular_binding("adresar.ICO", "", "Customer")
            },
            InvoiceTemplateFieldBinding {
                source_table_name: "products".into(), source_column_name: "Name".into(),
                ..regular_binding("items[].products.Name", "items[]", "Product")
            },
        ],
        ..Default::default()
    }).await.unwrap();
    let bindings: Vec<(String, String)> = sqlx::query_as(
        "SELECT d.table_name, c.display_name FROM doc_bindings b
         JOIN table_definitions d ON d.id = b.source_table_definition_id
         JOIN table_definition_columns c ON c.id = b.source_column_definition_id
         WHERE b.template_version_id = $1 ORDER BY d.table_name",
    ).bind(template.id).fetch_all(&f.db).await.unwrap();
    assert_eq!(bindings, vec![("adresar".into(), "ICO".into()), ("products".into(), "Name".into())]);
    let review = f.review(template.id).await.unwrap();
    assert_eq!(review.expected_deletion_tables.len(), 2);
    let backlinks = sqlx::query_scalar::<_, i64>(
        "SELECT c.id FROM table_definition_columns c JOIN table_definitions d ON d.id = c.table_definition_id
         JOIN schemas s ON s.id = d.schema_id WHERE s.name = $1 AND d.table_name IN ('adresar', 'products')
           AND c.child_link_column_id IS NOT NULL",
    ).bind(&f.profile).fetch_all(&f.db).await.unwrap();
    assert_eq!(backlinks.len(), 2);
    f.confirm(&review).await.unwrap();
    assert!(!f.has_table("invoice").await && !f.has_table("invoice_items").await);
    for (name, id, key, value) in [("adresar", customer, "ICO", "12345678"), ("products", product, "Name", "Book")] {
        let row = server::tables_data::get_table_data(&f.db, common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: f.profile.clone(), table_name: name.into(), id,
        }).await.unwrap();
        assert_eq!(row.data[key], value);
    }
    assert!(!sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM table_definition_columns WHERE id = ANY($1))")
        .bind(&backlinks).fetch_one(&f.db).await.unwrap());
}

#[tokio::test]
#[serial_test::serial]
async fn preview_source_requires_template_rights_in_the_selected_profile() {
    use docs::render_document_preview_request::Source;
    let f = Fixture::new().await;
    let other = f.another_year().await;
    let service = f.service();
    let preview = |profile: &str| docs::RenderDocumentPreviewRequest {
        profile_name: profile.into(),
        source: Some(Source::TemplateSource("#let kompress_render(data) = [sample]".into())),
        data_json: "{}".into(),
        ..Default::default()
    };
    assert_eq!(service.render_document_preview(f.request(preview(&f.profile))).await.unwrap_err().code(), Code::PermissionDenied);
    f.grant_templates().await;
    assert_eq!(service.render_document_preview(f.request(preview(&other.profile))).await.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(service.render_document_preview(f.request(preview("global"))).await.unwrap_err().code(), Code::PermissionDenied);
    service.render_document_preview(f.request(preview(&f.profile))).await.unwrap();
    service.render_document_preview(f.admin(preview("global")).await).await.unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn document_reader_previews_only_the_authorized_revision_and_its_stored_data() {
    use docs::render_document_preview_request::Source;
    let f = Fixture::new().await;
    f.table("Zakazka", &[("Number", Text)]).await;
    let template = f.template("invoice", "{{ Zakazka.Number }}", vec![]).await;
    apply_invoice_template_table(&f.db, template.clone()).await.unwrap();
    let order = f.insert("Zakazka", &[("Number", text("2508"))]).await;
    let draft = f.open(&template, order).await.unwrap();
    let service = f.service();
    let mut request = docs::RenderDocumentPreviewRequest {
        source: Some(Source::DocumentRevision(docs::DocumentRevisionRef {
            profile_name: f.profile.clone(), document_id: draft.document_id,
            document_revision: draft.document_revision,
        })),
        ..Default::default()
    };
    let pdf = service.render_document_preview(f.request(request.clone())).await.unwrap().into_inner();
    assert!(pdf.content.starts_with(b"%PDF-"));
    request.data_json = "{}".into();
    assert_eq!(service.render_document_preview(f.request(request.clone())).await.unwrap_err().code(), Code::InvalidArgument);
    request.data_json.clear();
    f.issue(&draft).await.unwrap();
    service.render_document_preview(f.request(request.clone())).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('row_writer', $1, 'deny_read')")
        .bind(rbac::table_object(&f.profile, "Zakazka")).execute(&f.db).await.unwrap();
    rbac::reload(&f.db).await.unwrap();
    assert_eq!(service.render_document_preview(f.request(request)).await.unwrap_err().code(), Code::PermissionDenied);
}
