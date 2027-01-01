use common::proto::kompress::bank_reconciliation::{
    self as api, bank_reconciliation_server::BankReconciliation,
};
use common::proto::kompress::tables_data::OwnerMovePreview;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{bindings, configuration, imports, matching, model, reconciliation, review, storage};
use crate::auth::rbac::{self, action};
use crate::tables_data::write_transaction;

/// Runs `$body` in a transaction of `$profile` and commits it for `$actor`,
/// starting over when PostgreSQL aborts it for a concurrent change. Row writes
/// are isolated the same way, so a confirmation and an edit of the record it
/// settles never both commit on what the other changed.
macro_rules! serializable {
    (@commit $tx:ident, read) => {
        $tx.commit().await.map_err(crate::error::internal)?
    };
    (@commit $tx:ident, $actor:ident) => {
        write_transaction::commit($tx, Some($actor)).await?
    };
    ($service:expr, $profile:expr, $actor:ident, |$tx:ident, $schema:ident| $body:expr) => {
        write_transaction::retry(|| async {
            let (mut $tx, $schema) = $service.begin($profile).await?;
            let value = $body;
            serializable!(@commit $tx, $actor);
            Ok(value)
        })
        .await
    };
}

#[derive(Clone)]
pub struct BankReconciliationService {
    pub db_pool: PgPool,
    pub indexer_tx: tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
}

impl BankReconciliationService {
    async fn review_undo_match(
        &self,
        request: Request<api::UndoMatchRequest>,
        apply: bool,
    ) -> Result<(api::Match, OwnerMovePreview), Status> {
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
        write_transaction::retry(|| async {
            let (mut tx, schema) = self.begin(&input.profile_name).await?;
            let (result, released) = matching::undo(&mut tx, schema, &role, actor, &input).await?;
            let preview = crate::tables_data::operations::owner_move::review_unlock(
                &mut tx, released, Some(actor), (super::ID, schema, &input.match_id, &input.reason),
                apply, &input.preview_token,
            ).await?;
            if apply {
                write_transaction::commit(tx, Some(actor)).await?;
            } else {
                tx.rollback().await.map_err(crate::error::internal)?;
            }
            Ok((result, preview))
        }).await
    }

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
        let mut tx = write_transaction::begin(&self.db_pool).await?;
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
                "bank_runs",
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
        let result = serializable!(self, &input.profile_name, actor, |tx, schema| {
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
        let result = serializable!(self, &input.profile_name, actor, |tx, schema| {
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
            &request, &input.profile_name, "bank_links", action,
        ).await?;
        for action in [action::INSERT, action::UPDATE, action::DELETE] {
            rbac::authorize_table_for_role(
                &self.db_pool, &role, &input.profile_name, "bank_sources", action,
            ).await?;
        }
        let id = configuration::save_batch(
            &self.db_pool, &self.indexer_tx, &input.profile_name, &role, actor,
            binding.clone(),
        ).await?;
        Ok(Response::new(api::SaveConfigurationResponse { binding_id: id.to_string() }))
    }

    async fn get_workspace(
        &self,
        request: Request<api::WorkspaceRequest>,
    ) -> Result<Response<api::Workspace>, Status> {
        let profile = &request.get_ref().profile_name;
        let (role, _) = self
            .authorize(&request, profile, "bank_links", action::READ)
            .await?;
        for table in ["bank_sources", "bank_statements"] {
            rbac::authorize_table_for_role(&self.db_pool, &role, profile, table, action::READ)
                .await?;
        }
        let result = serializable!(self, profile, read, |tx, schema| {
        let ids: Vec<i64> = sqlx::query_scalar!(
            "SELECT id FROM bank_links WHERE schema_id = $1 AND deleted = FALSE ORDER BY name, id",
            schema,
        )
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
        let ids: Vec<i64> = sqlx::query_scalar!("SELECT definition.id FROM table_definitions definition
            LEFT JOIN table_storage_bindings storage ON storage.table_definition_id = definition.id
            WHERE definition.deleted = FALSE AND definition.schema_id = $1 AND storage.table_definition_id IS NULL ORDER BY definition.id",
            schema)
            .fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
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
                    id: column.stored.id.to_string(),
                    name: column.stored.display_name,
                    field_type: column.stored.field_type.to_string(),
                    currency: column.stored.currency.unwrap_or_default(),
                    linked_table_id: column.stored.linked_table_id.map(|id| id.to_string()).unwrap_or_default(),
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
        let statements: Vec<Vec<u8>> = sqlx::query_scalar!("SELECT statement FROM bank_statements WHERE schema_id = $1 AND binding_id = ANY($2) ORDER BY to_date DESC, id DESC",
            schema, &visible)
            .fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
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
        let preview = serializable!(self, &input.profile_name, actor, |tx, schema| {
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
        let result = serializable!(self, &input.profile_name, actor, |tx, schema| {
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
        let result = serializable!(self, profile, read, |tx, schema| {
        let statement =
            storage::statement(&mut tx, schema, &request.get_ref().statement_id).await?;
        let binding = storage::binding(&mut tx, schema, &statement.binding_id).await?;
        bindings::authorize_tables(&mut tx, schema, &role, &binding).await?;
        let ids: Vec<i64> = sqlx::query_scalar!(
            "SELECT entry_id FROM bank_statement_entries WHERE statement_id = $1 ORDER BY ordinal",
            model::id(&statement.id)?,
        )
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
        let rows = sqlx::query!("SELECT id, actor::TEXT AS \"actor!\", action, reason, match_id,
            created_at AS \"created_at: jiff_sqlx::Timestamp\"
            FROM bank_audit_events WHERE schema_id = $1 AND binding_id = $2 AND (entry_id = ANY($3) OR entry_id IS NULL) ORDER BY id",
            schema, model::id(&binding.id)?, &ids)
            .fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        result.history = rows
            .into_iter()
            .map(|row| Ok(api::AuditEvent {
                id: row.id.to_string(),
                actor: row.actor,
                action: storage::audit_action(&row.action)? as i32,
                reason: row.reason,
                created_at: row.created_at.to_jiff().to_string(),
                match_id: row.match_id.map(|id| id.to_string()).unwrap_or_default(),
            }))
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
        let file = serializable!(self, &input.profile_name, read, |tx, schema| {
        let row = sqlx::query!("SELECT binding_id, filename, contents, sha256 FROM bank_imports WHERE schema_id = $1 AND id = $2 AND committed = TRUE",
            schema, model::id(&input.import_id)?)
            .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-073118a11f9e"))?;
        let binding = storage::binding(
            &mut tx,
            schema,
            &row.binding_id.to_string(),
        )
        .await?;
        bindings::authorize_tables(&mut tx, schema, &role, &binding).await?;
        let file = api::SourceFile {
            filename: row.filename,
            contents: row.contents,
            sha256: row.sha256,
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
        let result = serializable!(self, &input.profile_name, read, |tx, schema| {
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
        let result = serializable!(self, &input.profile_name, actor, |tx, schema| {
            matching::confirm(&mut tx, schema, &role, actor, input.clone()).await?
        })?;
        Ok(Response::new(result))
    }

    async fn preview_undo_match(
        &self,
        request: Request<api::UndoMatchRequest>,
    ) -> Result<Response<OwnerMovePreview>, Status> {
        let (_, preview) = self.review_undo_match(request, false).await?;
        Ok(Response::new(preview))
    }

    async fn undo_match(
        &self,
        request: Request<api::UndoMatchRequest>,
    ) -> Result<Response<api::Match>, Status> {
        let (result, _) = self.review_undo_match(request, true).await?;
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
                "bank_runs",
                action::INSERT,
            )
            .await?;
        self.authorize_review(&role, &request.get_ref().profile_name)
            .await?;
        let input = request.into_inner();
        let result = serializable!(self, &input.profile_name, actor, |tx, schema| {
            reconciliation::run(&mut tx, schema, &role, actor, input.clone()).await?
        })?;
        Ok(Response::new(result))
    }
}
