use common::proto::komp_ac::bank_reconciliation::{
    self as api, bank_reconciliation_server::BankReconciliation,
};
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{bindings, configuration, imports, matching, model, reconciliation, review, storage};
use crate::auth::rbac::{self, action};
use crate::tables_data::retry::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};

/// Runs `$body` in a serializable transaction of `$profile` and commits it,
/// starting over when PostgreSQL aborts it for a concurrent change. Row writes
/// run serializable too, so a confirmation and an edit of the record it
/// settles never both commit on what the other changed.
macro_rules! serializable {
    ($service:expr, $profile:expr, |$tx:ident, $schema:ident| $body:expr) => {{
        let mut attempt = 0;
        loop {
            attempt += 1;
            let result: Result<_, Status> = async {
                let (mut $tx, $schema) = $service.begin($profile).await?;
                let value = $body;
                $tx.commit().await.map_err(crate::error::internal)?;
                Ok(value)
            }
            .await;
            match result {
                Err(status)
                    if attempt < TRANSACTION_MAX_ATTEMPTS
                        && is_retryable_transaction_failure(&status) =>
                {
                    tracing::warn!(attempt, "Retrying bank reconciliation transaction");
                    wait_before_transaction_retry(attempt).await;
                }
                result => break result,
            }
        }
    }};
}

#[derive(Clone)]
pub struct BankReconciliationService {
    pub db_pool: PgPool,
    pub indexer_tx: tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
}

impl BankReconciliationService {
    async fn authorize<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        table: &str,
        action: &str,
    ) -> Result<(String, Uuid), Status> {
        let role = rbac::role_of(&self.db_pool, request).await?;
        rbac::authorize_table_for_role(&self.db_pool, &role, profile, table, action).await?;
        Ok((role, rbac::claims(request)?.sub))
    }

    async fn begin(&self, profile: &str) -> Result<(Transaction<'_, Postgres>, i64), Status> {
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
        let schema = storage::profile(&mut tx, profile).await?;
        Ok((tx, schema))
    }

    async fn authorize_review(&self, role: &str, profile: &str) -> Result<(), Status> {
        for table in ["bank_statements", "bank_matches"] {
            rbac::authorize_table_for_role(&self.db_pool, role, profile, table, action::READ)
                .await?;
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl BankReconciliation for BankReconciliationService {
    async fn review_account(
        &self,
        request: Request<api::ReviewAccountRequest>,
    ) -> Result<Response<api::AccountReview>, Status> {
        let profile = &request.get_ref().profile_name;
        let (role, actor) = self
            .authorize(
                &request,
                profile,
                "bank_reconciliation_runs",
                action::INSERT,
            )
            .await?;
        self.authorize_review(&role, profile).await?;
        if request.get_ref().mode == api::ReviewMode::ResolveCertain as i32 {
            rbac::authorize_table_for_role(
                &self.db_pool,
                &role,
                profile,
                "bank_matches",
                action::INSERT,
            )
            .await?;
        }
        let input = request.into_inner();
        let result = serializable!(self, &input.profile_name, |tx, schema| {
            review::account(&mut tx, schema, &role, actor, input.clone()).await?
        })?;
        Ok(Response::new(result))
    }

    async fn resolve_transaction(
        &self,
        request: Request<api::ResolveTransactionRequest>,
    ) -> Result<Response<api::TransactionResolution>, Status> {
        let profile = &request.get_ref().profile_name;
        let (role, actor) = self
            .authorize(&request, profile, "bank_matches", action::INSERT)
            .await?;
        self.authorize_review(&role, profile).await?;
        let input = request.into_inner();
        let result = serializable!(self, &input.profile_name, |tx, schema| {
            review::resolve(&mut tx, schema, &role, actor, input.clone()).await?
        })?;
        Ok(Response::new(result))
    }

    async fn save_configuration(
        &self,
        request: Request<api::SaveConfigurationRequest>,
    ) -> Result<Response<api::SaveConfigurationResponse>, Status> {
        let input = request.get_ref();
        let binding = input.binding.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-a2821cd70cb9")
        })?;
        let action = if binding.id.is_empty() { action::INSERT } else { action::UPDATE };
        let (role, actor) = self.authorize(
            &request, &input.profile_name, "bank_bindings", action,
        ).await?;
        for action in [action::INSERT, action::UPDATE, action::DELETE] {
            rbac::authorize_table_for_role(
                &self.db_pool, &role, &input.profile_name, "bank_binding_sources", action,
            ).await?;
        }
        let id = configuration::save_batch(
            &self.db_pool, &self.indexer_tx, &input.profile_name, &role, actor,
            binding.clone(), &input.expected_affected_profiles,
        ).await?;
        Ok(Response::new(api::SaveConfigurationResponse { binding_id: id.to_string() }))
    }

    async fn get_workspace(
        &self,
        request: Request<api::WorkspaceRequest>,
    ) -> Result<Response<api::Workspace>, Status> {
        let profile = &request.get_ref().profile_name;
        let (role, _) = self
            .authorize(&request, profile, "bank_bindings", action::READ)
            .await?;
        for table in ["bank_binding_sources", "bank_statements"] {
            rbac::authorize_table_for_role(&self.db_pool, &role, profile, table, action::READ)
                .await?;
        }
        let result = serializable!(self, profile, |tx, schema| {
        let ids: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM bank_bindings WHERE schema_id = $1 AND deleted = FALSE ORDER BY name, id",
        )
        .bind(schema)
        .fetch_all(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
        let mut result = api::Workspace::default();
        for id in ids {
            let binding = storage::binding(&mut tx, schema, &id.to_string()).await?;
            match bindings::authorize_tables(&mut tx, schema, &role, &binding).await {
                Ok(()) => result.bindings.push(binding),
                Err(error) if error.code() == tonic::Code::PermissionDenied => continue,
                Err(error) => return Err(error),
            }
        }
        let ids: Vec<i64> = sqlx::query_scalar("SELECT definition.id FROM table_definitions definition
            LEFT JOIN table_storage_bindings storage ON storage.table_definition_id = definition.id
            WHERE definition.schema_id = $1 AND definition.deleted = FALSE AND storage.table_definition_id IS NULL ORDER BY definition.id")
            .bind(schema).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        for id in ids {
            match rbac::authorize_catalogue_read_on(&mut *tx, &role, id).await {
                Ok(()) => {}
                Err(error) if error.code() == tonic::Code::PermissionDenied => continue,
                Err(error) => return Err(error),
            }
            let table = crate::catalog::shared::table_source::load(&mut *tx, id).await?;
            let columns = bindings::columns(&mut tx, id)
                .await?
                .into_iter()
                .map(|column| api::Column {
                    id: column.id.to_string(),
                    name: column.name,
                    field_type: column.kind.to_string(),
                    currency: column.currency.unwrap_or_default(),
                    linked_table_id: column.linked.map(|id| id.to_string()).unwrap_or_default(),
                })
                .collect();
            result.tables.push(api::Table {
                id: id.to_string(),
                name: table.relation,
                columns,
            });
        }
        let visible: Vec<i64> = result
            .bindings
            .iter()
            .map(|binding| model::id(&binding.id))
            .collect::<Result<_, _>>()?;
        let statements: Vec<Vec<u8>> = sqlx::query_scalar("SELECT statement FROM bank_statements WHERE schema_id = $1 AND binding_id = ANY($2) ORDER BY to_date DESC, id DESC")
            .bind(schema).bind(visible).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        result.statements = statements
            .iter()
            .map(|bytes| storage::decode(bytes))
            .collect::<Result<_, _>>()?;
        result.support = [
            api::Bank::Vub,
            api::Bank::Slsp,
            api::Bank::Tatra,
            api::Bank::Csob,
            api::Bank::Unicredit,
            api::Bank::Fio,
            api::Bank::Prima,
        ]
        .into_iter()
        .map(|bank| api::BankSupport {
            bank: bank as i32,
            format: api::ImportFormat::Camt053 as i32,
            state: api::SupportState::Unverified as i32,
            description: crate::i18n::text("server-ec4f1a2a4f1b").into(),
        })
        .collect();
        result
        })?;
        Ok(Response::new(result))
    }

    async fn preview_import(
        &self,
        request: Request<api::PreviewImportRequest>,
    ) -> Result<Response<api::ImportPreview>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                "bank_imports",
                action::IMPORT,
            )
            .await?;
        let input = request.into_inner();
        let preview = serializable!(self, &input.profile_name, |tx, schema| {
            imports::preview(&mut tx, schema, &role, actor, input.clone()).await?
        })?;
        Ok(Response::new(preview))
    }

    async fn commit_import(
        &self,
        request: Request<api::CommitImportRequest>,
    ) -> Result<Response<api::ImportResult>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                "bank_imports",
                action::IMPORT,
            )
            .await?;
        let input = request.into_inner();
        let result = serializable!(self, &input.profile_name, |tx, schema| {
            imports::commit(
                &mut tx,
                schema,
                &role,
                actor,
                &input.token,
                &input.duplicate_decisions,
            )
            .await?
        })?;
        Ok(Response::new(result))
    }

    async fn get_statement(
        &self,
        request: Request<api::StatementRequest>,
    ) -> Result<Response<api::StatementDetail>, Status> {
        let profile = &request.get_ref().profile_name;
        let (role, _) = self
            .authorize(&request, profile, "bank_statements", action::READ)
            .await?;
        rbac::authorize_table_for_role(&self.db_pool, &role, profile, "bank_matches", action::READ)
            .await?;
        let result = serializable!(self, profile, |tx, schema| {
        let statement =
            storage::statement(&mut tx, schema, &request.get_ref().statement_id).await?;
        let binding = storage::binding(&mut tx, schema, &statement.binding_id).await?;
        bindings::authorize_tables(&mut tx, schema, &role, &binding).await?;
        let ids: Vec<i64> = sqlx::query_scalar(
            "SELECT entry_id FROM bank_statement_entries WHERE statement_id = $1 ORDER BY ordinal",
        )
        .bind(model::id(&statement.id)?)
        .fetch_all(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
        let mut result = api::StatementDetail {
            statement: Some(statement),
            ..Default::default()
        };
        for id in &ids {
            let (_, mut entry) = storage::entry(&mut tx, schema, &id.to_string()).await?;
            let matches = storage::matches(&mut tx, schema, *id).await?;
            matching::states(&mut tx, schema, &role, &binding, &mut entry, &matches).await?;
            result.entries.push(entry);
            result.matches.extend(matches);
        }
        let rows = sqlx::query("SELECT id, actor::TEXT, action, reason, match_id,
            created_at
            FROM bank_audit_events WHERE schema_id = $1 AND binding_id = $2 AND (entry_id = ANY($3) OR entry_id IS NULL) ORDER BY id")
            .bind(schema).bind(model::id(&binding.id)?).bind(ids).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        result.history = rows
            .iter()
            .map(|row| {
                Ok(api::AuditEvent {
                    id: row
                        .try_get::<i64, _>("id")
                        .map_err(crate::error::internal)?
                        .to_string(),
                    actor: row.try_get("actor").map_err(crate::error::internal)?,
                    action: row.try_get("action").map_err(crate::error::internal)?,
                    reason: row.try_get("reason").map_err(crate::error::internal)?,
                    created_at: row
                        .try_get::<jiff_sqlx::Timestamp, _>("created_at")
                        .map_err(crate::error::internal)?
                        .to_jiff()
                        .to_string(),
                    match_id: row
                        .try_get::<Option<i64>, _>("match_id")
                        .map_err(crate::error::internal)?
                        .map(|id| id.to_string())
                        .unwrap_or_default(),
                })
            })
            .collect::<Result<_, Status>>()?;
        result
        })?;
        Ok(Response::new(result))
    }

    async fn get_source_file(
        &self,
        request: Request<api::SourceFileRequest>,
    ) -> Result<Response<api::SourceFile>, Status> {
        let (role, _) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                "bank_imports",
                action::READ,
            )
            .await?;
        let input = request.into_inner();
        let file = serializable!(self, &input.profile_name, |tx, schema| {
        let row = sqlx::query("SELECT binding_id, filename, contents, sha256 FROM bank_imports WHERE schema_id = $1 AND id = $2 AND committed = TRUE")
            .bind(schema).bind(model::id(&input.import_id)?).fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-073118a11f9e"))?;
        let binding = storage::binding(
            &mut tx,
            schema,
            &row.try_get::<i64, _>("binding_id")
                .map_err(crate::error::internal)?
                .to_string(),
        )
        .await?;
        bindings::authorize_tables(&mut tx, schema, &role, &binding).await?;
        let file = api::SourceFile {
            filename: row.try_get("filename").map_err(crate::error::internal)?,
            contents: row.try_get("contents").map_err(crate::error::internal)?,
            sha256: row.try_get("sha256").map_err(crate::error::internal)?,
        };
        file
        })?;
        Ok(Response::new(file))
    }

    async fn suggest_matches(
        &self,
        request: Request<api::SuggestMatchesRequest>,
    ) -> Result<Response<api::MatchSuggestions>, Status> {
        let (role, _) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                "bank_matches",
                action::READ,
            )
            .await?;
        self.authorize_review(&role, &request.get_ref().profile_name)
            .await?;
        let input = request.into_inner();
        let result = serializable!(self, &input.profile_name, |tx, schema| {
            matching::suggestions(
                &mut tx,
                schema,
                &role,
                &input.entry_id,
                model::kind(input.kind)?,
                &input.query,
            )
            .await?
        })?;
        Ok(Response::new(result))
    }

    async fn confirm_match(
        &self,
        request: Request<api::ConfirmMatchRequest>,
    ) -> Result<Response<api::Match>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                "bank_matches",
                action::INSERT,
            )
            .await?;
        self.authorize_review(&role, &request.get_ref().profile_name)
            .await?;
        let input = request.into_inner();
        let result = serializable!(self, &input.profile_name, |tx, schema| {
            matching::confirm(&mut tx, schema, &role, actor, input.clone()).await?
        })?;
        Ok(Response::new(result))
    }

    async fn undo_match(
        &self,
        request: Request<api::UndoMatchRequest>,
    ) -> Result<Response<api::Match>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                "bank_matches",
                action::UPDATE,
            )
            .await?;
        self.authorize_review(&role, &request.get_ref().profile_name)
            .await?;
        let input = request.into_inner();
        let result = serializable!(self, &input.profile_name, |tx, schema| {
            matching::undo(&mut tx, schema, &role, actor, input.clone()).await?
        })?;
        Ok(Response::new(result))
    }

    async fn reconcile(
        &self,
        request: Request<api::ReconcileRequest>,
    ) -> Result<Response<api::Reconciliation>, Status> {
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                "bank_reconciliation_runs",
                action::INSERT,
            )
            .await?;
        self.authorize_review(&role, &request.get_ref().profile_name)
            .await?;
        let input = request.into_inner();
        let result = serializable!(self, &input.profile_name, |tx, schema| {
            reconciliation::run(&mut tx, schema, &role, actor, input.clone()).await?
        })?;
        Ok(Response::new(result))
    }
}
