use super::*;
use crate::{
    search::notify_indexer,
    tables_data::{
        audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event},
        grpc::{TablesDataService, load_user_table_preferences},
        operations::record_duplicate,
        write_transaction,
    },
};
use common::proto::kompress::tables_data::{
    CopyIssuedInvoiceRequest, CopyIssuedInvoiceResponse, RecordDuplicateRequest,
};
use tonic::Request;

pub(crate) struct InvoiceDraft {
    pub(crate) schema: i64,
    pub(crate) table: i64,
    pub(crate) reset: BTreeSet<i64>,
    connected: bool,
    numbers: Vec<String>,
}

impl InvoiceDraft {
    async fn load(db: &mut PgConnection, schema: i64, table: i64) -> Result<Self, Status> {
        let (installed,connected,sales):(bool,bool,bool)=sqlx::query_as(
            "SELECT to_regclass('einvoicing_channels') IS NOT NULL,
                    to_regclass('table_connection_version_links') IS NOT NULL, to_regclass('sales_rules') IS NOT NULL"
        ).fetch_one(&mut *db).await.map_err(internal)?;
        if !installed {
            return Err(refused());
        }
        let fields: Vec<(i64, String, bool)> = sqlx::query_as(
            "WITH used AS (SELECT mapping_id AS id FROM einvoicing_channels UNION SELECT mapping_id FROM einvoicing_channel_layouts)
             SELECT DISTINCT field.id, field.physical_name, node.path = prefix || 'ID'
             FROM xml_mappings mapping
             JOIN used ON used.id = mapping.id JOIN xml_mapping_nodes node ON node.mapping_id = mapping.id
             JOIN table_definition_columns field ON field.id = node.column_id
             CROSS JOIN LATERAL jsonb_array_elements(mapping.namespaces) namespace
             CROSS JOIN LATERAL (SELECT CASE WHEN namespace->>0 = '' THEN '' ELSE (namespace->>0) || ':' END AS prefix) cbc
             WHERE mapping.table_id = $1 AND namespace->>1 = $2
               AND node.via_column_id IS NULL AND node.direction IN ('export', 'both')
               AND ((node.path = prefix || 'ID' AND field.table_definition_id = mapping.table_id AND node.repeat_table_id IS NULL)
                 OR split_part(node.path, '/', -1) = prefix || 'PaymentID')"
        ).bind(table).bind(crate::modules::einvoicing::CBC).fetch_all(&mut *db).await.map_err(internal)?;
        let numbers = fields.iter().filter(|(_, _, number)| *number).map(|(_, name, _)| name.clone()).collect::<Vec<_>>();
        if numbers.is_empty() {
            return Err(refused());
        }
        let mut reset = fields.into_iter().map(|(id, _, _)| id).collect::<BTreeSet<_>>();
        if sales {
            let state: Option<i64> = sqlx::query_scalar(
                "SELECT state_column_id FROM sales_rules WHERE schema_id = $1 AND table_id = $2 AND NOT deleted"
            ).bind(schema).bind(table).fetch_optional(db).await.map_err(internal)?;
            reset.extend(state);
        }
        Ok(Self {
            schema,
            table,
            reset,
            connected,
            numbers,
        })
    }

    pub(crate) async fn sources(
        &self,
        db: &mut PgConnection,
        table: i64,
        row: i64,
    ) -> Result<Vec<Key>, Status> {
        if !self.connected {
            return Ok(Vec::new());
        }
        // Connections can start in a year and fill a shared invoice table.
        sqlx::query_as(
            "SELECT c.source_id, r.source_id FROM table_connection_reviews r
             JOIN table_connections c ON c.id = r.connection_id
             WHERE r.target_table = $1 AND r.target_id = $2
             UNION
             SELECT source_table, source_id FROM table_connection_version_links WHERE target_table = $1 AND target_id = $2
             UNION
             SELECT root_table, root_id FROM table_connection_version_links WHERE target_table = $1 AND target_id = $2"
        ).bind(table).bind(row).fetch_all(db).await.map_err(internal)
    }

    async fn verify(
        &self,
        db: &mut PgConnection,
        source: &TableSource,
        old: i64,
        new: i64,
    ) -> Result<i64, Status> {
        let same = self
            .numbers
            .iter()
            .map(|name| {
                let field = quote(name);
                format!("(fresh.{field} IS NOT NULL AND fresh.{field} IS NOT DISTINCT FROM original.{field})")
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        let revision:Option<i64>=sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT fresh.row_revision FROM {relation} fresh JOIN {relation} original ON original.id = $1
             WHERE fresh.id = $2 AND NOT fresh.deleted AND fresh.retired_at IS NULL AND fresh.freeze_state = 'open'
               AND NOT ({same})",relation=source.read_sql()
        ))).bind(old).bind(new).fetch_optional(&mut *db).await.map_err(internal)?;
        if !row_locks::list_row_locks(db, self.schema, self.table, new)
            .await?
            .is_empty()
            || !self.sources(db, self.table, new).await?.is_empty()
        {
            return Err(refused());
        }
        revision.ok_or_else(refused)
    }
}

pub(in crate::tables_data) async fn copy(
    service: &TablesDataService,
    request: Request<CopyIssuedInvoiceRequest>,
) -> Result<CopyIssuedInvoiceResponse, Status> {
    let db = &service.db_pool;
    let actor = rbac::claims(&request)?.sub;
    let role = rbac::role_of(db, &request).await?;
    let prefs = load_user_table_preferences(db, actor).await?;
    let input = request.into_inner();
    let record = input.record.ok_or_else(refused)?;
    let confirmation = input.confirmation.ok_or_else(stale)?;
    let _plans = crate::catalog::shared::read_plan_cache::read_before_save(db).await;
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        let profile = &record.profile_name;
        require_data_scope(&mut *tx, profile).await?;
        let selected = resolve_visible_table(&mut *tx, profile, &record.table_name).await?;
        rbac::authorize_catalogue_on(&mut tx, &role, selected.table_definition_id, action::READ)
            .await?;
        let mut review = Review::load(
            &mut tx,
            &role,
            (selected.table_definition_id, record.id),
            Intent::Fields,
            true,
        )
        .await?;
        review.verify(actor, profile, &confirmation)?;
        if input.expected_revision != review.revision {
            return Err(stale());
        }
        if review.decide(&[]) != Outcome::CreateCopy {
            return Err(refused());
        }
        let (table, id) = review.invoice().ok_or_else(refused)?;
        for permission in [action::READ, action::INSERT] {
            rbac::authorize_catalogue_on(&mut tx, &role, table, permission).await?;
        }
        let source = table_source::load(&mut *tx, table).await?;
        let draft = InvoiceDraft::load(&mut tx, source.schema_id, table).await?;
        let revision = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT row_revision FROM {} WHERE id = $1 AND NOT deleted AND {} FOR UPDATE",
            source.physical_relation(),
            source.scope_predicate()
        )))
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(internal)?;
        let duplicate = RecordDuplicateRequest {
            profile_name: profile.clone(),
            table_name: source.relation.clone(),
            id,
            expected_revision: revision,
            ..Default::default()
        };
        let (result, commands) = Box::pin(record_duplicate::issued_draft(
            db,
            &mut tx,
            &duplicate,
            actor,
            &role,
            &prefs,
            &service.indexer_tx,
            &draft,
        ))
        .await?;
        let new_id = result.new_id;
        let row_revision = draft.verify(&mut tx, &source, id, new_id).await?;
        record_row_audit_event(
            &mut tx,
            RowAuditEventSpec {
                schema_id: source.schema_id,
                table_definition_id: Some(table),
                row_id: Some(id),
                actor_id: Some(actor),
                row_revision: Some(revision),
                event_kind: RowAuditEventKind::IssuedCopied,
                version_number: None,
                reason: String::new(),
                details: serde_json::json!({"new_id":new_id}),
            },
        )
        .await?;
        write_transaction::commit_rows(tx, Some(actor), profile).await?;
        for command in commands {
            notify_indexer(&service.indexer_tx, command)
        }
        Ok(CopyIssuedInvoiceResponse {
            new_id,
            row_revision,
            omitted: result.omitted,
        })
    })
    .await
}
