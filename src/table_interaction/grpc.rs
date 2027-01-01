// src/table_interaction/grpc.rs
use common::proto::kompress::table_definition::CatalogFeature;
use common::proto::kompress::table_interaction::{
    GetTableInteractionsRequest, GetTableInteractionsResponse, SetTableInteractionsRequest,
    SetTableInteractionsResponse, table_interaction_server::TableInteraction,
};
use tonic::{Code, Request, Response, Status};

use crate::auth::rbac;
use crate::catalog::shared::table_resolution::resolve_visible_table;
use crate::db::DatabaseContext;
use crate::table_definition::operations::post_table_definition::{
    TableIdentifierKind, is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use crate::table_interaction::repo;

pub struct TableInteractionService {
    pub db_pool: DatabaseContext,
}

/// Forms check these rules before every save and delete, so anyone who may
/// read, insert or update the table's rows may read them, as with its scripts.
async fn authorize_interaction_consumption<T>(
    db_pool: &DatabaseContext,
    request: &Request<T>,
    profile_name: &str,
    table_name: &str,
) -> Result<(), Status> {
    let role = rbac::role_of(db_pool, request).await?;
    if rbac::enforce(&role, rbac::area::SCRIPT, rbac::MANAGE)
        .map_err(|error| crate::error::internal(error.to_string()))?
    {
        return Ok(());
    }
    rbac::authorize_table_for_role_any(
        db_pool,
        &role,
        profile_name,
        table_name,
        &[
            rbac::action::READ,
            rbac::action::INSERT,
            rbac::action::UPDATE,
            rbac::action::DELETE,
        ],
    )
    .await
}

#[tonic::async_trait]
impl TableInteraction for TableInteractionService {
    async fn get_table_interactions(
        &self,
        request: Request<GetTableInteractionsRequest>,
    ) -> Result<Response<GetTableInteractionsResponse>, Status> {
        authorize_interaction_consumption(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
        )
        .await?;
        let request = request.into_inner();
        let resolved =
            resolve_visible_table(&self.db_pool, &request.profile_name, &request.table_name)
                .await?;
        let table_id = resolved.table_definition_id;
        // The revision is read before the rules: a change between the two
        // reads then fails the next save instead of being overwritten.
        let table_revision = sqlx::query_scalar::<_, i64>(
            "SELECT row_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE",
        )
        .bind(table_id)
        .fetch_optional(&self.db_pool)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;
        let rules = repo::load_for_table(&self.db_pool, table_id).await?;
        Ok(Response::new(GetTableInteractionsResponse {
            rules: common::interaction::rules_to_proto(&rules),
            table_revision,
        }))
    }

    async fn set_table_interactions(
        &self,
        request: Request<SetTableInteractionsRequest>,
    ) -> Result<Response<SetTableInteractionsResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::SCRIPT).await?;
        let request = request.into_inner();
        let profile_name = validate_profile_scope(&request.profile_name)?;
        if is_reserved_schema(&profile_name) {
            return Err(crate::i18n::status(
                Code::InvalidArgument,
                "server-d00d91ff597c",
            ));
        }
        let table_name =
            validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
        if request.expected_table_revision < 1 {
            return Err(crate::i18n::status(
                Code::InvalidArgument,
                "server-4329f0cb8921",
            ));
        }
        let rules = common::interaction::rules_from_proto(request.rules)
            .map_err(repo::invalid_rules)?;

        let schema_change =
            crate::catalog::shared::read_plan_cache::begin_schema_change(&self.db_pool).await;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let resolved = resolve_visible_table(&mut *tx, &profile_name, &table_name).await?;
        let table_id = resolved.table_definition_id;
        let table_revision = sqlx::query_scalar::<_, i64>(
            "SELECT row_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR UPDATE",
        )
        .bind(table_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;
        // Rules stop saves and deletes, so only tables whose rows are
        // written through forms keep them.
        crate::catalog::shared::features::require(&mut *tx, table_id, CatalogFeature::WriteRows)
            .await?;
        if table_revision != request.expected_table_revision {
            return Err(crate::i18n::status_args(
                Code::FailedPrecondition,
                "server-template-7354ec7031c8",
                &[
                    ("v0", request.expected_table_revision.to_string()),
                    ("v1", table_revision.to_string()),
                ],
            ));
        }

        repo::validate_rules_for_table(&mut *tx, table_id, &resolved.table_name, &rules).await?;
        if !repo::replace_for_table(&mut tx, table_id, &rules).await? {
            tx.commit().await.map_err(crate::error::internal)?;
            return Ok(Response::new(SetTableInteractionsResponse { table_revision }));
        }

        let table_revision = sqlx::query_scalar::<_, i64>(
            "UPDATE table_definitions SET columns = columns WHERE id = $1 RETURNING row_revision",
        )
        .bind(table_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
        schema_change
            .commit(tx)
            .await
            .map_err(crate::error::internal)?;

        Ok(Response::new(SetTableInteractionsResponse { table_revision }))
    }
}
