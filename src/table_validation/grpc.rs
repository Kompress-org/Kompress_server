// src/table_validation/grpc.rs
use crate::auth::rbac;
use crate::table_validation::config::{
    apply_field_validation_patch, deserialize_field_validation, empty_field_validation,
    has_meaningful_validation, merge_reusable_validations, serialize_field_validation,
    validate_and_normalize_field_validation, validate_and_normalize_reusable_validation,
    validate_field_keys_exist,
};
use crate::table_validation::repo;
use common::proto::kompress::table_validation::validation_set_rule_item::Source as ValidationSetRuleItemSource;
use common::proto::kompress::table_validation::{
    ApplyValidationSetRequest, ApplyValidationSetResponse, DeleteValidationRuleRequest,
    DeleteValidationRuleResponse, DeleteValidationSetRequest, DeleteValidationSetResponse,
    FieldValidation, GetTableValidationRequest, ListValidationRulesRequest,
    ListValidationRulesResponse, ListValidationSetsRequest, ListValidationSetsResponse,
    LockFieldValidationRequest, LockFieldValidationResponse, ReplaceTableValidationRequest,
    ReplaceTableValidationResponse, TableValidationResponse, UpdateFieldValidationRequest,
    UpdateFieldValidationResponse, UpsertValidationRuleRequest, UpsertValidationRuleResponse,
    UpsertValidationSetRequest, UpsertValidationSetResponse, ValidationRuleDefinition,
    ValidationSetDefinition, ValidationSetRuleItem,
    table_validation_service_server::TableValidationService,
};
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use tonic::{Request, Response, Status};

pub struct TableValidationSvc {
    pub db: crate::db::DatabaseContext,
}

async fn resolve_data_key(
    db: impl sqlx::PgExecutor<'_>,
    table_def_id: i64,
    alias: &str,
) -> Result<(String, common::field_type::FieldType), Status> {
    repo::resolve_column(db, table_def_id, alias)
        .await
        .map_err(|e| crate::error::from_error(e.context("Column mapping lookup failed").as_ref()))?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-afd1de5bf1f0",
                &[("v0", format!("{}", alias))],
            )
        })
}

// Full forms send the displayed choices back even when only another rule
// changed, and a form that never showed them sends none. Accept an exact echo
// or no list, but never put the list in the stored rule.
fn take_unchanged_options(
    field_type: &common::field_type::FieldType,
    table: &str,
    field: &mut FieldValidation,
) -> Result<(), Status> {
    let Some(options) = crate::column_types::registry::program_options(field_type) else {
        return Ok(());
    };
    let unchanged = field.allowed_values.as_ref().is_none_or(|allowed| {
        allowed.values.is_empty()
            || allowed.allow_empty == !field.required && !allowed.case_insensitive
                && allowed.values.iter().map(String::as_str).eq(options.iter().map(|&(_, label)| label))
    });
    if !unchanged {
        crate::catalog::shared::option_aliases::require_editable_options(field_type, table, &field.data_key)?;
    }
    field.allowed_values = None;
    Ok(())
}

#[tonic::async_trait]
impl TableValidationService for TableValidationSvc {
    async fn get_table_validation(
        &self,
        req: Request<GetTableValidationRequest>,
    ) -> Result<Response<TableValidationResponse>, Status> {
        // Entering rows means obeying these rules, so read access to the table
        // is enough to see them.
        // As in table_structure: only a denial falls through, never a fault.
        if let Err(error) = rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await {
            if error.code() != tonic::Code::PermissionDenied {
                return Err(error);
            }
            rbac::authorize_table(
                &self.db,
                &req,
                &req.get_ref().profile_name,
                &req.get_ref().table_name,
                rbac::action::READ,
            )
            .await?;
        }
        let req = req.into_inner();

        let table_def_id =
            repo::get_table_def_id(&self.db, &req.profile_name, &req.table_name).await?;

        let rules = repo::get_validations(&self.db, table_def_id)
            .await
            .map_err(|e| crate::error::from_error(e.context("Failed to fetch rules").as_ref()))?;
        let option_aliases =
            crate::catalog::shared::option_aliases::load_output_aliases(&self.db, table_def_id)
                .await?;

        let mut fields_out = Vec::new();
        for r in rules {
            let data_key = r.data_key.clone();
            match r.validation() {
                Ok(mut fv) => {
                    crate::catalog::shared::option_aliases::expose_validation_aliases(
                        &mut fv,
                        &option_aliases,
                    );
                    if !has_meaningful_validation(&fv) {
                        continue;
                    }

                    fields_out.push(fv);
                }
                Err(e) => {
                    tracing::warn!("Invalid JSON for {}: {}", data_key, e);
                    continue;
                }
            }
        }

        let requirements = crate::table_script::derived::display_requirements(&self.db, &[table_def_id]).await?.remove(&table_def_id).unwrap_or_default();
        for (name, required_by) in requirements {
            if let Some(field) = fields_out.iter_mut().find(|field| field.data_key == name) {
                field.required_by = required_by;
            } else {
                let mut field = empty_field_validation(name);
                field.required_by = required_by;
                fields_out.push(field);
            }
        }

        Ok(Response::new(TableValidationResponse {
            fields: fields_out,
        }))
    }

    async fn update_field_validation(
        &self,
        req: Request<UpdateFieldValidationRequest>,
    ) -> Result<Response<UpdateFieldValidationResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();
        let update_mask = req.update_mask.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-6863a00ac56b")
        })?;

        let schema_change =
            crate::catalog::shared::read_plan_cache::begin_schema_change(&self.db).await;
        let mut tx = self.db.begin().await.map_err(crate::error::internal)?;

        let table_def_id =
            repo::get_table_def_id(&mut *tx, &req.profile_name, &req.table_name).await?;
        repo::lock_table(&mut tx, table_def_id).await?;
        let (stored_data_key, field_type) = resolve_data_key(&mut *tx, table_def_id, &req.data_key).await?;

        if let Some(validation) = req.validation {
            if repo::is_field_validation_locked(&mut *tx, table_def_id, &stored_data_key)
                .await
                .map_err(|e| crate::error::from_error(e.context("DB error").as_ref()))?
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-23ce83ff88a8",
                    &[("v0", format!("{}", req.data_key))],
                ));
            }

            let required_selected = update_mask.paths.iter().any(|path| path == "required");
            let mut validation = {
                let current_config = sqlx::query_scalar!(
                    r#"SELECT validation.config
                       FROM table_validation_rules validation
                       WHERE validation.table_def_id = $1
                         AND validation.data_key = $2"#,
                    table_def_id,
                    &stored_data_key,
                )
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| crate::error::internal_with("DB error", e))?;
                let mut current = match current_config {
                    Some(config) => deserialize_field_validation(stored_data_key.clone(), config)
                        .map_err(|e| {
                        crate::error::internal(format!("Invalid stored validation: {e:#}"))
                    })?,
                    None => empty_field_validation(stored_data_key.clone()),
                };
                crate::table_validation::config::omit_program_options(&field_type, &mut current);
                apply_field_validation_patch(current, validation, &update_mask.paths)?
            };
            validation.data_key = req.data_key.clone();
            if update_mask.paths.iter().any(|path| matches!(path.as_str(), "allowed_values" | "allowedValues")) {
                take_unchanged_options(&field_type, &req.table_name, &mut validation)?;
                if validation.allowed_values.is_some() {
                    let aliases = crate::catalog::shared::option_aliases::load_output_aliases(&mut *tx, table_def_id).await?;
                    crate::catalog::shared::option_aliases::resolve_validation_alias_inputs(&mut validation, &aliases)?;
                }
            }

            let validation = validate_and_normalize_field_validation(
                &mut *tx,
                table_def_id,
                &req.data_key,
                validation,
            )
            .await?;

            let mut stored_validation = validation.clone();
            stored_validation.data_key = stored_data_key.clone();
            repo::store_field_validation(
                &mut tx,
                table_def_id,
                &stored_data_key,
                stored_validation,
                if required_selected {
                    repo::RequiredSettingSource::User
                } else {
                    repo::RequiredSettingSource::Unchanged
                },
                None,
            )
            .await?;
            schema_change
                .commit(tx)
                .await
                .map_err(crate::error::internal)?;

            Ok(Response::new(UpdateFieldValidationResponse {
                success: true,
                message: crate::i18n::text_args(
                    "server-final-0194fa678dcb",
                    &[
                        ("v0", format!("{}", req.profile_name)),
                        ("v1", format!("{}", req.table_name)),
                        ("v2", format!("{}", req.data_key)),
                    ],
                ),
            }))
        } else {
            Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-72efeb0344f9",
            ))
        }
    }

    async fn replace_table_validation(
        &self,
        req: Request<ReplaceTableValidationRequest>,
    ) -> Result<Response<ReplaceTableValidationResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();

        let schema_change =
            crate::catalog::shared::read_plan_cache::begin_schema_change(&self.db).await;
        let mut tx = self.db.begin().await.map_err(crate::error::internal)?;

        let table_def_id =
            repo::get_table_def_id(&mut *tx, &req.profile_name, &req.table_name).await?;
        repo::lock_table(&mut tx, table_def_id).await?;

        if repo::has_locked_field_validations(&mut *tx, table_def_id)
            .await
            .map_err(|e| crate::error::from_error(e.context("DB error").as_ref()))?
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-bb262b9cdf82",
            ));
        }

        let mut seen = HashSet::new();
        let mut keys = Vec::with_capacity(req.fields.len());
        for field in &req.fields {
            if field.data_key.trim().is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-4e525c030d3f",
                ));
            }

            if !seen.insert(common::alias::canonical_alias(&field.data_key)) {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-804d67241f72",
                    &[("v0", format!("{}", field.data_key))],
                ));
            }

            keys.push(field.data_key.clone());
        }

        validate_field_keys_exist(&mut *tx, table_def_id, keys).await?;

        let mut normalized_fields = Vec::with_capacity(req.fields.len());
        let option_aliases =
            crate::catalog::shared::option_aliases::load_output_aliases(&mut *tx, table_def_id)
                .await?;
        for mut field in req.fields {
            let data_key = field.data_key.clone();
            let (stored_data_key, field_type) = resolve_data_key(&mut *tx, table_def_id, &data_key).await?;
            take_unchanged_options(&field_type, &req.table_name, &mut field)?;
            crate::catalog::shared::option_aliases::resolve_validation_alias_inputs(
                &mut field,
                &option_aliases,
            )?;
            let mut normalized =
                validate_and_normalize_field_validation(&mut *tx, table_def_id, &data_key, field)
                    .await?;
            normalized.data_key = stored_data_key.clone();
            normalized_fields.push((stored_data_key, normalized));
        }

        let columns: Vec<String> = sqlx::query_scalar!(
            "SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL ORDER BY ordinal",
            table_def_id,
        ).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        let mut removed = Vec::new();
        for physical in columns {
            if !normalized_fields.iter().any(|(key, _)| key == &physical) {
                removed.push(physical.clone());
                normalized_fields.push((physical.clone(), empty_field_validation(physical)));
            }
        }
        for (stored_data_key, field) in normalized_fields {
            repo::store_field_validation(
                &mut tx,
                table_def_id,
                &stored_data_key,
                field,
                repo::RequiredSettingSource::User,
                None,
            )
            .await?;
        }
        sqlx::query!(
            "DELETE FROM table_validation_rules WHERE table_def_id = $1 AND data_key = ANY($2)",
            table_def_id,
            removed.as_slice(),
        )
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
        schema_change
            .commit(tx)
            .await
            .map_err(crate::error::internal)?;

        Ok(Response::new(ReplaceTableValidationResponse {
            success: true,
            message: crate::i18n::text_args(
                "server-final-9787aadd4c49",
                &[
                    ("v0", format!("{}", req.profile_name)),
                    ("v1", format!("{}", req.table_name)),
                ],
            ),
        }))
    }

    async fn upsert_validation_rule(
        &self,
        req: Request<UpsertValidationRuleRequest>,
    ) -> Result<Response<UpsertValidationRuleResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();
        let rule = req.rule.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-23e7c0a28103")
        })?;
        let name = normalize_name(&rule.name, "Validation rule name")?;
        let validation = rule.validation.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-17f3375b1b65")
        })?;
        let validation = validate_and_normalize_reusable_validation(validation)?;
        let json_value = serialize_field_validation(&validation)?;

        repo::upsert_reusable_rule(&self.db, &name, rule.description.as_deref(), json_value)
            .await
            .map_err(|e| crate::error::from_error(e.context("DB error").as_ref()))?;

        Ok(Response::new(UpsertValidationRuleResponse {
            success: true,
            message: crate::i18n::text_args(
                "server-final-c23550f06e81",
                &[("v0", format!("{}", name))],
            ),
        }))
    }

    async fn list_validation_rules(
        &self,
        req: Request<ListValidationRulesRequest>,
    ) -> Result<Response<ListValidationRulesResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let _req = req.into_inner();

        let rows = repo::list_reusable_rules(&self.db).await.map_err(|e| {
            crate::error::from_error(e.context("Failed to fetch validation rules").as_ref())
        })?;

        let mut rules = Vec::with_capacity(rows.len());
        for row in rows {
            rules.push(ValidationRuleDefinition {
                id: Some(row.id),
                name: row.name,
                description: row.description,
                validation: Some(deserialize_reusable_validation(row.config)?),
            });
        }

        Ok(Response::new(ListValidationRulesResponse { rules }))
    }

    async fn delete_validation_rule(
        &self,
        req: Request<DeleteValidationRuleRequest>,
    ) -> Result<Response<DeleteValidationRuleResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();
        let name = normalize_name(&req.name, "Validation rule name")?;

        let deleted = repo::delete_reusable_rule(&self.db, &name)
            .await
            .map_err(|e| crate::error::from_error(e.context("DB error").as_ref()))?;

        Ok(Response::new(DeleteValidationRuleResponse {
            success: deleted > 0,
            message: if deleted > 0 {
                crate::i18n::text_args("server-detail-4926593a7acd", &[("v0", format!("{}", name))])
            } else {
                crate::i18n::text_args("server-detail-970cf374e513", &[("v0", format!("{}", name))])
            },
        }))
    }

    async fn upsert_validation_set(
        &self,
        req: Request<UpsertValidationSetRequest>,
    ) -> Result<Response<UpsertValidationSetResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();
        let set = req.set.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-844430312a69")
        })?;
        let name = normalize_name(&set.name, "Validation set name")?;
        let items = normalize_set_items(set.rule_items)?;

        let available_rules = load_rule_maps(&self.db).await?;
        let validations = resolve_set_item_validations(&available_rules, &items)?;
        merge_reusable_validations("", validations)?;
        let items = serialize_set_items(&items)?;

        repo::upsert_validation_set(&self.db, &name, set.description.as_deref(), &items)
            .await
            .map_err(|e| crate::error::from_error(e.context("DB error").as_ref()))?;

        Ok(Response::new(UpsertValidationSetResponse {
            success: true,
            message: crate::i18n::text_args(
                "server-final-57cdf3108715",
                &[("v0", format!("{}", name))],
            ),
        }))
    }

    async fn list_validation_sets(
        &self,
        req: Request<ListValidationSetsRequest>,
    ) -> Result<Response<ListValidationSetsResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let _req = req.into_inner();

        let rows = repo::list_validation_sets(&self.db).await.map_err(|e| {
            crate::error::from_error(e.context("Failed to fetch validation sets").as_ref())
        })?;

        let mut sets = Vec::with_capacity(rows.len());
        for row in rows {
            sets.push(validation_set_definition_from_row(row)?);
        }

        Ok(Response::new(ListValidationSetsResponse { sets }))
    }

    async fn delete_validation_set(
        &self,
        req: Request<DeleteValidationSetRequest>,
    ) -> Result<Response<DeleteValidationSetResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();
        let name = normalize_name(&req.name, "Validation set name")?;

        let deleted = repo::delete_validation_set(&self.db, &name)
            .await
            .map_err(|e| crate::error::from_error(e.context("DB error").as_ref()))?;

        Ok(Response::new(DeleteValidationSetResponse {
            success: deleted > 0,
            message: if deleted > 0 {
                crate::i18n::text_args("server-detail-baf86fc33a43", &[("v0", format!("{}", name))])
            } else {
                crate::i18n::text_args("server-detail-8081b8dbf614", &[("v0", format!("{}", name))])
            },
        }))
    }

    async fn apply_validation_set(
        &self,
        req: Request<ApplyValidationSetRequest>,
    ) -> Result<Response<ApplyValidationSetResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();

        let schema_change =
            crate::catalog::shared::read_plan_cache::begin_schema_change(&self.db).await;
        let mut tx = self.db.begin().await.map_err(crate::error::internal)?;

        let table_def_id =
            repo::get_table_def_id(&mut *tx, &req.profile_name, &req.table_name).await?;
        repo::lock_table(&mut tx, table_def_id).await?;
        let set_name = normalize_name(&req.set_name, "Validation set name")?;
        let (stored_data_key, field_type) = resolve_data_key(&mut *tx, table_def_id, &req.data_key).await?;

        if repo::is_field_validation_locked(&mut *tx, table_def_id, &stored_data_key)
            .await
            .map_err(|e| crate::error::from_error(e.context("DB error").as_ref()))?
        {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-23ce83ff88a8",
                &[("v0", format!("{}", req.data_key))],
            ));
        }

        let set = repo::get_validation_set(&mut *tx, &set_name)
            .await
            .map_err(|e| crate::error::from_error(e.context("Failed to fetch validation set").as_ref()))?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b6808e1a7e77"))?;

        let validation = merge_reusable_validations(
            &req.data_key,
            reusable_validations_from_set_items(&set.items)?,
        )?;
        if validation.allowed_values.is_some() {
            crate::catalog::shared::option_aliases::require_editable_options(&field_type, &req.table_name, &req.data_key)?;
        }
        let validation = validate_and_normalize_field_validation(
            &mut *tx,
            table_def_id,
            &req.data_key,
            validation,
        )
        .await?;
        let mut stored_validation = validation.clone();
        stored_validation.data_key = stored_data_key.clone();
        repo::store_field_validation(
            &mut tx,
            table_def_id,
            &stored_data_key,
            stored_validation,
            repo::RequiredSettingSource::User,
            None,
        )
        .await?;

        let option_aliases =
            crate::catalog::shared::option_aliases::load_output_aliases(&mut *tx, table_def_id)
                .await?;
        let mut public_validation = validation;
        crate::table_validation::config::apply_program_options(&field_type, &mut public_validation);
        crate::catalog::shared::option_aliases::expose_validation_aliases(
            &mut public_validation,
            &option_aliases,
        );
        schema_change
            .commit(tx)
            .await
            .map_err(crate::error::internal)?;
        Ok(Response::new(ApplyValidationSetResponse {
            success: true,
            message: crate::i18n::text_args(
                "server-final-aabdf5634827",
                &[
                    ("v0", format!("{}", set_name)),
                    ("v1", format!("{}", req.profile_name)),
                    ("v2", format!("{}", req.table_name)),
                    ("v3", format!("{}", req.data_key)),
                ],
            ),
            validation: Some(public_validation),
        }))
    }

    async fn lock_field_validation(
        &self,
        req: Request<LockFieldValidationRequest>,
    ) -> Result<Response<LockFieldValidationResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();

        let schema_change =
            crate::catalog::shared::read_plan_cache::begin_schema_change(&self.db).await;
        let mut tx = self.db.begin().await.map_err(crate::error::internal)?;

        let table_def_id =
            repo::get_table_def_id(&mut *tx, &req.profile_name, &req.table_name).await?;
        repo::lock_table(&mut tx, table_def_id).await?;
        let (stored_data_key, _) = resolve_data_key(&mut *tx, table_def_id, &req.data_key).await?;

        validate_field_keys_exist(&mut *tx, table_def_id, [req.data_key.clone()]).await?;

        let stored = sqlx::query!(
            "SELECT config, locked FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2 FOR UPDATE",
            table_def_id,
            &stored_data_key,
        ).fetch_optional(&mut *tx).await.map_err(crate::error::internal)?;
        if !stored.as_ref().is_some_and(|row| row.locked) {
            let mut validation = if let Some(row) = stored {
                deserialize_field_validation(stored_data_key.clone(), row.config)
                    .map_err(crate::error::internal)?
            } else {
                let column = sqlx::query!(
                    "SELECT column_meta.field_type, (column_spec->>'required')::boolean AS required
                     FROM table_definitions definition
                     JOIN table_definition_columns column_meta ON column_meta.table_definition_id = definition.id
                     CROSS JOIN LATERAL jsonb_array_elements(definition.columns) AS columns(column_spec)
                     WHERE definition.deleted = FALSE
                       AND definition.id = $1 AND column_meta.physical_name = $2 AND column_spec->>'name' = column_meta.display_name",
                    table_def_id,
                    &stored_data_key,
                ).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
                crate::table_validation::config::default_field_validation(
                    stored_data_key.clone(),
                    &common::field_type::FieldType::parse(&column.field_type).map_err(crate::error::internal)?,
                    column.required.ok_or_else(|| crate::error::internal("Column metadata is missing its required flag"))?,
                )
            };
            validation.locked = true;
            repo::store_field_validation(
                &mut tx,
                table_def_id,
                &stored_data_key,
                validation,
                repo::RequiredSettingSource::Unchanged,
                None,
            )
            .await?;
        }
        schema_change
            .commit(tx)
            .await
            .map_err(crate::error::internal)?;

        Ok(Response::new(LockFieldValidationResponse {
            success: true,
            message: crate::i18n::text_args(
                "server-final-b4e1aedda45c",
                &[
                    ("v0", format!("{}", req.profile_name)),
                    ("v1", format!("{}", req.table_name)),
                    ("v2", format!("{}", req.data_key)),
                ],
            ),
        }))
    }
}

fn normalize_name(value: &str, label: &str) -> Result<String, Status> {
    let name = value.trim().to_string();
    if name.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-771394918cac",
            &[("v0", format!("{}", label))],
        ));
    }

    Ok(name)
}

fn normalize_set_items(
    rule_items: Vec<ValidationSetRuleItem>,
) -> Result<Vec<ValidationSetItemDraft>, Status> {
    if rule_items.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6d3e7c5b80ed",
        ));
    }

    let mut items = Vec::with_capacity(rule_items.len());
    let mut seen_global_names = HashSet::new();
    let mut seen_global_ids = HashSet::new();

    for item in rule_items {
        let source = item.source.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-f1732b8ea09d")
        })?;

        match source {
            ValidationSetRuleItemSource::GlobalRuleName(rule_name) => {
                let rule_name = normalize_name(&rule_name, "Validation rule name")?;
                if !seen_global_names.insert(rule_name.clone()) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-0a2b63a4f258",
                        &[("v0", format!("{}", rule_name))],
                    ));
                }
                items.push(ValidationSetItemDraft::GlobalRuleName(rule_name));
            }
            ValidationSetRuleItemSource::GlobalRuleId(rule_id) => {
                if rule_id <= 0 {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-49f9a2937b7d",
                    ));
                }
                if !seen_global_ids.insert(rule_id) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-2ff69ae2740a",
                        &[("v0", format!("{}", rule_id))],
                    ));
                }
                items.push(ValidationSetItemDraft::GlobalRuleId(rule_id));
            }
            ValidationSetRuleItemSource::InlineValidation(validation) => {
                let validation = validate_and_normalize_reusable_validation(validation)?;
                items.push(ValidationSetItemDraft::InlineRule {
                    name: normalize_optional_text(item.name),
                    description: item.description,
                    validation,
                });
            }
        }
    }

    Ok(items)
}

fn normalize_optional_text(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

struct RuleMaps {
    by_name: HashMap<String, FieldValidation>,
    by_id: HashMap<i64, FieldValidation>,
}

fn serialize_set_items(
    items: &[ValidationSetItemDraft],
) -> Result<Vec<repo::ValidationSetItemInput>, Status> {
    items
        .iter()
        .map(|item| match item {
            ValidationSetItemDraft::GlobalRuleName(rule_name) => Ok(
                repo::ValidationSetItemInput::GlobalRuleName(rule_name.clone()),
            ),
            ValidationSetItemDraft::GlobalRuleId(rule_id) => {
                Ok(repo::ValidationSetItemInput::GlobalRuleId(*rule_id))
            }
            ValidationSetItemDraft::InlineRule {
                name,
                description,
                validation,
            } => Ok(repo::ValidationSetItemInput::InlineRule {
                name: name.clone(),
                description: description.clone(),
                config: serialize_field_validation(validation)?,
            }),
        })
        .collect()
}

enum ValidationSetItemDraft {
    GlobalRuleName(String),
    GlobalRuleId(i64),
    InlineRule {
        name: Option<String>,
        description: Option<String>,
        validation: FieldValidation,
    },
}

async fn load_rule_maps(db: &PgPool) -> Result<RuleMaps, Status> {
    let rows = repo::list_reusable_rules(db)
        .await
        .map_err(|e| crate::error::from_error(e.context("Failed to fetch validation rules").as_ref()))?;

    let mut by_name = HashMap::with_capacity(rows.len());
    let mut by_id = HashMap::with_capacity(rows.len());
    for row in rows {
        let validation = deserialize_reusable_validation(row.config)?;
        by_id.insert(row.id, validation.clone());
        by_name.insert(row.name, validation);
    }

    Ok(RuleMaps { by_name, by_id })
}

fn resolve_set_item_validations(
    available_rules: &RuleMaps,
    items: &[ValidationSetItemDraft],
) -> Result<Vec<FieldValidation>, Status> {
    items
        .iter()
        .map(|item| match item {
            ValidationSetItemDraft::GlobalRuleName(rule_name) => available_rules
                .by_name
                .get(rule_name)
                .cloned()
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-7c1c45fca341",
                        &[("v0", format!("{}", rule_name))],
                    )
                }),
            ValidationSetItemDraft::GlobalRuleId(rule_id) => {
                available_rules.by_id.get(rule_id).cloned().ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-66daa595d5f5",
                        &[("v0", format!("{}", rule_id))],
                    )
                })
            }
            ValidationSetItemDraft::InlineRule { validation, .. } => Ok(validation.clone()),
        })
        .collect()
}

fn validation_set_definition_from_row(
    row: repo::ValidationSetRow,
) -> Result<ValidationSetDefinition, Status> {
    let validations = reusable_validations_from_set_items(&row.items)?;
    let resolved = merge_reusable_validations("", validations)?;
    let mut rule_items = Vec::with_capacity(row.items.len());

    for item in row.items {
        match item {
            repo::ValidationSetItemRow::GlobalRule {
                id: _,
                name,
                description,
                config: _,
                position,
            } => {
                rule_items.push(ValidationSetRuleItem {
                    position,
                    name: Some(name.clone()),
                    description,
                    source: Some(ValidationSetRuleItemSource::GlobalRuleName(name)),
                });
            }
            repo::ValidationSetItemRow::InlineRule {
                name,
                description,
                config,
                position,
            } => {
                rule_items.push(ValidationSetRuleItem {
                    position,
                    name,
                    description,
                    source: Some(ValidationSetRuleItemSource::InlineValidation(
                        deserialize_reusable_validation(config)?,
                    )),
                });
            }
        }
    }

    Ok(ValidationSetDefinition {
        name: row.name,
        description: row.description,
        rule_items,
        resolved_validation: Some(resolved),
    })
}

fn reusable_validations_from_set_items(
    items: &[repo::ValidationSetItemRow],
) -> Result<Vec<FieldValidation>, Status> {
    items
        .iter()
        .map(|item| match item {
            repo::ValidationSetItemRow::GlobalRule { config, .. }
            | repo::ValidationSetItemRow::InlineRule { config, .. } => {
                deserialize_reusable_validation(config.clone())
            }
        })
        .collect()
}

fn deserialize_reusable_validation(config: serde_json::Value) -> Result<FieldValidation, Status> {
    let mut validation = serde_json::from_value::<FieldValidation>(config).map_err(|e| {
        crate::error::internal(format!(
            "Stored reusable validation config is invalid: {}",
            e
        ))
    })?;
    validation.data_key.clear();
    Ok(validation)
}
