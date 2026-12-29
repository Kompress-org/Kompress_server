//! The rules agreed for the checklist, each with a test of its own. The
//! received tables are the shipped ones in the shared profile. The tables of
//! the years have names the program can not know.

mod create;
mod decide;
mod link;
mod list;

use super::*;
use crate::auth::{jwt::Claims, rbac};
use crate::modules::connect_tables::SetupService;
use crate::modules::einvoicing::grpc::EinvoicingService;
use crate::modules::einvoicing::received::INVOICE_MAPPING;
use crate::modules::einvoicing::tests::database::ipostar::{PROFILE as SHARED, configure, profile};
use crate::modules::einvoicing::tests::database::{CHANNEL, FULL_CREDIT_NOTE, FULL_INVOICE};
use crate::modules::xml;
use crate::modules::xml::tests::database::PROFILE as YEAR;
use crate::search::IndexCommand;
use api::einvoicing_server::Einvoicing;
use api::{ChecklistItemKind as Kind, ProviderApproval as Approval};
use common::proto::kompress::connect_tables as connected;
use common::proto::kompress::{table_definition as td, tables_data as rows};
use connected::connect_tables_setup_server::ConnectTablesSetup;
use serde_json::json;
use sqlx::PgPool;
use tokio::sync::mpsc;
use tonic::Request;

pub(in crate::modules::einvoicing) const LATER: &str = "checklist_later";

pub(in crate::modules::einvoicing) struct Case {
    pub(in crate::modules::einvoicing) db: DatabaseContext,
    pub(in crate::modules::einvoicing) server: EinvoicingService,
    /// May read and write every table, but is no administrator.
    pub(in crate::modules::einvoicing) anna: Uuid,
    pub(in crate::modules::einvoicing) root: Uuid,
    _indexed: mpsc::Receiver<IndexCommand>,
}

pub(in crate::modules::einvoicing) fn request<T>(actor: Uuid, input: T) -> Request<T> {
    let mut request = Request::new(input);
    request.extensions_mut().insert(Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

pub(in crate::modules::einvoicing) async fn user(db: &DatabaseContext, name: &str, role: &str) -> Uuid {
    sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country) VALUES ($1, $2, 'SK') RETURNING id",
    )
    .bind(name)
    .bind(role)
    .fetch_one(db.pool())
    .await
    .unwrap()
}

/// A new role with these rights. Nobody else has them.
pub(in crate::modules::einvoicing) async fn role(db: &DatabaseContext, name: &str, rights: &[(&str, &str)]) {
    sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ($1, 'data', FALSE) ON CONFLICT DO NOTHING")
        .bind(name)
        .execute(db.pool())
        .await
        .unwrap();
    for (object, action) in rights {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, $3)")
            .bind(name)
            .bind(object)
            .bind(action)
            .execute(db.pool())
            .await
            .unwrap();
    }
    if rbac::init_rbac(db.pool()).await.is_err() {
        rbac::reload(db.pool()).await.unwrap();
    }
}

pub(in crate::modules::einvoicing) async fn enable_year(db: &DatabaseContext, year: &str) {
    crate::capabilities::runtime::configuration::set_configuration(
        db,
        td::SetModuleConfigurationRequest {
            scope: Some(td::ModuleScope {
                target: Some(td::module_scope::Target::ProfileName(year.into())),
            }),
            enabled_modules: vec!["connect_tables".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

impl Case {
    pub(in crate::modules::einvoicing) async fn new(pool: &PgPool) -> Self {
        let (db, _) = profile(pool).await;
        configure(&db, "0245:2020654321", "ipk_mock_only").await;
        sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
            .bind(LATER)
            .execute(pool)
            .await
            .unwrap();
        for year in [YEAR, LATER] {
            enable_year(&db, year).await;
        }
        let everything =
            ["read", "insert", "update", "delete", "import"].map(|action| ("data:*", action));
        role(&db, "checklist_clerk", &everything).await;
        let anna = user(&db, "anna", "checklist_clerk").await;
        let root = user(&db, "root", "superadmin").await;
        let (indexer_tx, _indexed) = mpsc::channel(4096);
        Self {
            server: EinvoicingService {
                db_pool: db.clone(),
                indexer_tx,
            },
            db,
            anna,
            root,
            _indexed,
        }
    }

    pub(in crate::modules::einvoicing) async fn table(&self, profile: &str, name: &str, columns: &[(&str, &str)]) {
        self.called(profile, name, columns, &[columns[0].0]).await;
    }

    /// A table whose records are called by these columns.
    async fn called(&self, profile: &str, name: &str, columns: &[(&str, &str)], display: &[&str]) {
        let columns = columns.iter().map(|(name, kind)| td::ColumnDefinition {
            name: name.to_string(),
            field_type: kind.to_string(),
            currency: if *kind == "money" {
                "EUR".into()
            } else {
                String::new()
            },
            ..Default::default()
        });
        let columns = columns.collect::<Vec<_>>();
        crate::table_definition::post_table_definition(
            &self.db,
            td::PostTableDefinitionRequest {
                profile_name: profile.into(),
                global: profile == SHARED,
                table_name: name.into(),
                row_display_columns: display.iter().map(|name| name.to_string()).collect(),
                columns,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    /// No record of this table can be without this column any more.
    pub(in crate::modules::einvoicing) async fn require(&self, table: &str, name: &str) {
        let (column_id, expected_row_version): (i64, i64) = sqlx::query_as(
            "SELECT col.id, own.row_revision FROM table_definition_columns col JOIN table_definitions own ON own.id = col.table_definition_id
             JOIN schemas owner ON owner.id = own.schema_id
             WHERE owner.name = $1 AND own.table_name = $2 AND col.display_name = $3",
        )
        .bind(YEAR)
        .bind(table)
        .bind(name)
        .fetch_one(self.db.pool())
        .await
        .unwrap();
        let input = td::SetColumnRequiredRequest {
            profile_name: YEAR.into(),
            table_name: table.into(),
            column_id,
            required: true,
            expected_row_version,
        };
        crate::table_definition::set_column_required(&self.db, input)
            .await
            .unwrap();
    }

    /// The tables most tests use: whole documents, VAT rows and lines.
    pub(in crate::modules::einvoicing) async fn tables(&self) {
        self.table(
            YEAR,
            "Bills",
            &[
                ("Number", "text"),
                ("Firm", "text"),
                ("Total", "money"),
                ("Document", "link(received_invoices)"),
            ],
        )
        .await;
        self.table(
            YEAR,
            "Rates",
            &[
                ("Rate", "numeric"),
                ("Base", "money"),
                ("Row", "link(received_vat)"),
            ],
        )
        .await;
        self.table(
            YEAR,
            "Goods",
            &[
                ("Name", "text"),
                ("Count", "numeric"),
                ("Line", "link(received_lines)"),
            ],
        )
        .await;
        self.table(
            YEAR,
            "Issues",
            &[
                ("Name", "text"),
                ("Count", "numeric"),
                ("Line", "link(received_lines)"),
            ],
        )
        .await;
    }

    /// Fills Bills, Rates and Goods from documents of this type.
    pub(in crate::modules::einvoicing) async fn connect(&self, code: &str) {
        let table = |name: &str| json!({"name": name, "global": true});
        let read = |from: &str, name: &str| json!({"kind": {"Source": {"table": table(from), "name": name}}});
        let pieces = json!({"kind": {"Ask": {"key": "pieces", "label": "Pieces", "initial": {"kind": {"Fixed": {"kind": {"Decimal": "1"}}}}}}});
        let connection = serde_json::from_value(json!({
            "profile": YEAR, "name": format!("receive {code}"), "source": table("received_invoices"),
            "conditions": [{"column": {"name": "Type code"}, "values": [code]}],
            "groups": [
                {
                    "key": "document", "main": "bill", "link_back": {"name": "Document"},
                    "targets": [{
                        "key": "bill", "table": {"name": "Bills"}, "can_create": true,
                        "pairs": [
                            {"column": {"name": "Number"}, "value": read("received_invoices", "Number")},
                            {"column": {"name": "Total"}, "value": read("received_invoices", "Payable amount")}
                        ]
                    }]
                },
                {
                    "key": "rates", "main": "rate", "link_back": {"name": "Row"},
                    "each": {"table": table("received_vat"), "name": "VAT total"},
                    "through": [{"table": table("received_vat_totals"), "name": "Invoice"}],
                    "targets": [{
                        "key": "rate", "table": {"name": "Rates"}, "can_create": true,
                        "pairs": [
                            {"column": {"name": "Rate"}, "value": read("received_vat", "VAT rate")},
                            {"column": {"name": "Base"}, "value": read("received_vat", "Taxable amount")}
                        ]
                    }]
                },
                {
                    "key": "goods", "main": "entry", "link_back": {"name": "Line"}, "can_leave_out": true,
                    "each": {"table": table("received_lines"), "name": "Invoice"},
                    "targets": [{
                        "key": "entry", "table": {"name": "Goods"}, "can_create": true,
                        "pairs": [
                            {"column": {"name": "Name"}, "value": read("received_lines", "Item")},
                            {"column": {"name": "Count"}, "value": {"kind": {"Multiply": {
                                "left": read("received_lines", "Quantity"), "right": pieces
                            }}}}
                        ]
                    }]
                }
            ]
        }))
        .unwrap();
        self.put(connection).await;
    }

    /// Saves a connection the way the desktop does. A link column that is there
    /// already is meant only by its ID, a name alone would make a new one.
    pub(in crate::modules::einvoicing) async fn put(&self, mut connection: connected::Connection) {
        for group in &mut connection.groups {
            let main = group.targets.iter().find(|target| target.key == group.main);
            let table = main.unwrap().table.as_ref().unwrap();
            let Some(back) = &mut group.link_back else {
                continue;
            };
            let known = sqlx::query_scalar::<_, i64>(
                "SELECT col.id FROM table_definition_columns col JOIN table_definitions own ON own.id = col.table_definition_id
                 JOIN schemas owner ON owner.id = own.schema_id
                 WHERE owner.name = $1 AND own.table_name = $2 AND col.display_name = $3",
            )
            .bind(&connection.profile)
            .bind(&table.name)
            .bind(&back.name)
            .fetch_optional(self.db.pool())
            .await
            .unwrap();
            back.id = known.unwrap_or_default();
        }
        let input = connected::PutConnectionRequest {
            connection: Some(connection),
            ..Default::default()
        };
        let setup = SetupService {
            db: self.db.clone(),
        };
        setup
            .put_connection(request(self.root, input))
            .await
            .unwrap();
    }

    /// Receives a document the way the program does and gives its line in the inbox.
    pub(in crate::modules::einvoicing) async fn receive(&self, remote: &str, xml: &str) -> i64 {
        let mapping = if xml.contains("<CreditNote") {
            "Peppol credit note (received)"
        } else {
            INVOICE_MAPPING
        };
        let template = xml::service::template(&self.db, SHARED, mapping)
            .await
            .unwrap();
        let writer = xml::Writer {
            actor: self.anna,
            timezone: "UTC".into(),
        };
        let imported = xml::service::import(
            &self.db,
            &self.server.indexer_tx,
            &writer,
            SHARED,
            &template,
            xml,
        )
        .await
        .unwrap();
        let (schema, channel) = service::load_channel(&self.db, SHARED, CHANNEL)
            .await
            .unwrap();
        let mut connection = self.db.acquire().await.unwrap();
        let received = storage::NewReceived {
            schema_id: schema,
            channel_id: channel.id,
            actor: self.anna,
            receiver: &channel.participant_id,
            provider_document_id: remote,
            metadata: &json!({}),
            xml,
        };
        storage::keep_received(&mut connection, received)
            .await
            .unwrap();
        sqlx::query_scalar(
            "UPDATE e_inbox SET settled_at = CURRENT_TIMESTAMP, import_id = $2 WHERE provider_document_id = $1 RETURNING id",
        )
        .bind(remote)
        .bind(imported.import.unwrap().id)
        .fetch_one(&mut *connection)
        .await
        .unwrap()
    }

    fn asked(&self, id: i64) -> api::ChecklistRequest {
        api::ChecklistRequest {
            document: Some(api::GetReceivedDocumentRequest {
                profile_name: SHARED.into(),
                channel: CHANNEL.into(),
                id,
            }),
            year: YEAR.into(),
        }
    }

    pub(in crate::modules::einvoicing) async fn read(&self, id: i64) -> api::InvoiceChecklist {
        self.read_as(self.anna, id).await.unwrap()
    }

    async fn read_as(&self, actor: Uuid, id: i64) -> Result<api::InvoiceChecklist, Status> {
        let response = self
            .server
            .get_invoice_checklist(request(actor, self.asked(id)))
            .await?;
        Ok(response.into_inner())
    }

    pub(in crate::modules::einvoicing) async fn insert(&self, profile: &str, table: &str, cells: &[(&str, &str)]) -> i64 {
        let id = crate::catalog::shared::table_resolution::resolve_visible_table(
            self.db.pool(),
            profile,
            table,
        )
        .await
        .unwrap()
        .table_definition_id;
        let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
            self.db.pool(),
            id,
            &[],
        )
        .await
        .unwrap();
        let cells = cells.iter().map(|(name, value)| {
            let column = columns
                .iter()
                .find(|column| column.display_name == *name)
                .unwrap();
            let cell = crate::catalog::shared::cell::Cell::parse(
                value,
                &column.field_type,
                column.currency.as_deref(),
                name,
            );
            (name.to_string(), cell.unwrap().to_proto())
        });
        let input = rows::PostTableDataRequest {
            profile_name: profile.into(),
            table_name: table.into(),
            data: common::cell_input::value_writes(cells),
        };
        crate::tables_data::post_table_data(&self.db, input, &self.server.indexer_tx)
            .await
            .unwrap()
            .inserted_id
    }

    /// The numbers in a column of the year, in the order of the records.
    async fn numbers(&self, table: &str, name: &str) -> Vec<String> {
        self.stored(table, name, "trim_scale").await
    }

    /// The same for texts.
    async fn texts(&self, table: &str, name: &str) -> Vec<String> {
        self.stored(table, name, "btrim").await
    }

    async fn stored(&self, table: &str, name: &str, read: &str) -> Vec<String> {
        use crate::catalog::shared::{column_mapping, table_resolution};
        let id = table_resolution::resolve_visible_table(self.db.pool(), YEAR, table)
            .await
            .unwrap()
            .table_definition_id;
        let columns = column_mapping::load_table_column_mappings(self.db.pool(), id, &[])
            .await
            .unwrap();
        let column = columns
            .iter()
            .find(|column| column.display_name == name)
            .unwrap();
        let sql = format!(
            "SELECT COALESCE({read}(\"{}\")::TEXT, '') FROM \"{YEAR}\".\"{table}\" WHERE NOT deleted ORDER BY id",
            column.physical_name
        );
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_all(self.db.pool())
            .await
            .unwrap()
    }

    async fn delete(&self, table: &str, record: i64) {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"{YEAR}\".\"{table}\" SET deleted = TRUE WHERE id = $1"
        )))
        .bind(record)
        .execute(self.db.pool())
        .await
        .unwrap();
    }

    /// Deletes the record of a document the way the program does. It owns its
    /// rows, so they go before it.
    async fn delete_document(&self, id: i64) {
        use crate::tables_data::operations::row_batch::RowBatch;
        use crate::tables_data::{read_source_record, row_locks};
        let (schema, table, record): (i64, i64, i64) = sqlx::query_as(
            "SELECT own.schema_id, kept.table_id, kept.record_id FROM e_inbox inbox JOIN xml_imports kept ON kept.id = inbox.import_id
             JOIN table_definitions own ON own.id = kept.table_id WHERE inbox.id = $1",
        )
        .bind(id)
        .fetch_one(self.db.pool())
        .await
        .unwrap();
        let options = crate::capabilities::RowOptions::new(Default::default(), vec![]);
        let mut batch = RowBatch::begin(self.db.pool(), &self.server.indexer_tx, options)
            .await
            .unwrap();
        let mut pending = vec![(table, vec![record])];
        let mut owned = Vec::new();
        while let Some((table, ids)) = pending.pop() {
            let below = row_locks::lock_owned_children(batch.connection(), schema, table, &ids);
            pending.extend(below.await.unwrap());
            owned.push((table, ids));
        }
        for (table, ids) in owned.into_iter().rev() {
            let name = crate::catalog::repo::tables::name_by_id(batch.connection(), table);
            let name = name.await.unwrap().unwrap();
            for record_id in ids {
                let row = read_source_record(batch.connection(), table, record_id, &[]);
                let input = rows::DeleteTableDataRequest {
                    profile_name: SHARED.into(),
                    table_name: name.clone(),
                    record_id,
                    expected_revision: row.await.unwrap().revision,
                };
                batch.delete(input, self.anna).await.unwrap();
            }
        }
        batch.commit().await.unwrap();
    }

    pub(in crate::modules::einvoicing) async fn count(&self, table: &str) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM \"{YEAR}\".\"{table}\" WHERE NOT deleted"
        )))
        .fetch_one(self.db.pool())
        .await
        .unwrap()
    }

    pub(in crate::modules::einvoicing) async fn mark(
        &self,
        actor: Uuid,
        id: i64,
        item: &api::ChecklistItem,
        needed: bool,
    ) -> Result<api::InvoiceChecklist, Status> {
        let input = api::SetChecklistItemNeededRequest {
            checklist: Some(self.asked(id)),
            kind: item.kind,
            row: item.row,
            needed,
        };
        let response = self
            .server
            .set_checklist_item_needed(request(actor, input))
            .await?;
        Ok(response.into_inner())
    }

    pub(in crate::modules::einvoicing) async fn create(
        &self,
        actor: Uuid,
        id: i64,
    ) -> Result<api::CreateMissingRecordsResponse, Status> {
        let response = self
            .server
            .create_missing_records(request(actor, self.asked(id)))
            .await?;
        Ok(response.into_inner())
    }

    fn decision(&self, id: i64, decision: Approval) -> api::DecideReceivedInvoiceRequest {
        api::DecideReceivedInvoiceRequest {
            checklist: Some(self.asked(id)),
            decision: decision.into(),
            with_open_items: true,
            ..Default::default()
        }
    }

    async fn decide(
        &self,
        input: api::DecideReceivedInvoiceRequest,
    ) -> Result<api::InvoiceChecklist, Status> {
        let response = self
            .server
            .decide_received_invoice(request(self.anna, input))
            .await?;
        Ok(response.into_inner())
    }
}

pub(in crate::modules::einvoicing) fn of(checklist: &api::InvoiceChecklist, kind: Kind) -> Vec<&api::ChecklistItem> {
    checklist
        .items
        .iter()
        .filter(|item| item.kind() == kind)
        .collect()
}

fn progress(checklist: &api::InvoiceChecklist) -> (u32, u32) {
    let summary = summary(checklist);
    (summary.done, summary.total)
}

fn summary(checklist: &api::InvoiceChecklist) -> &api::ChecklistSummary {
    checklist
        .document
        .as_ref()
        .unwrap()
        .checklist
        .as_ref()
        .unwrap()
}

fn key(error: &Status) -> &str {
    error
        .metadata()
        .get("kompress-message-key")
        .unwrap()
        .to_str()
        .unwrap()
}

/// A link as a record page writes it.
fn text(row: i64) -> String {
    row.to_string()
}
