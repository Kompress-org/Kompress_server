// src/table_validation/grpc.rs
use crate::table_validation::config::{
    apply_field_validation_patch, deserialize_field_validation, empty_field_validation,
    has_meaningful_validation, merge_reusable_validations, serialize_field_validation,
    validate_and_normalize_field_validation,
    validate_and_normalize_reusable_validation, validate_field_keys_exist,
};
use crate::table_validation::repo;
use common::proto::komp_ac::table_validation::validation_set_rule_item::Source as ValidationSetRuleItemSource;
use common::proto::komp_ac::table_validation::{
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
use crate::auth::rbac;
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};
use tonic::{Request, Response, Status};

pub struct TableValidationSvc {
    pub db: crate::db::DatabaseContext,
}

async fn resolve_data_key(
    db: impl sqlx::PgExecutor<'_>,
    table_def_id: i64,
    alias: &str,
) -> Result<String, Status> {
    repo::resolve_column_alias(db, table_def_id, alias)
        .await
        .map_err(|e| crate::error::internal(format!("Column mapping lookup failed: {e:#}")))?
        .ok_or_else(|| {
            Status::invalid_argument(format!(
                "Validation can only target user-defined column aliases. Column '{}' was not found",
                alias
            ))
        })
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

        let table_def_id = repo::get_table_def_id(&self.db, &req.profile_name, &req.table_name)
            .await?;

        let rules = repo::get_validations(&self.db, table_def_id)
            .await
            .map_err(|e| crate::error::internal(format!("Failed to fetch rules: {:#}", e)))?;
        let option_aliases = crate::catalog::shared::option_aliases::load_output_aliases(
            &self.db,
            table_def_id,
        )
        .await?;

        let mut fields_out = Vec::new();
        for r in rules {
            let alias = r.display_name.ok_or_else(|| {
                Status::failed_precondition(
                    "A stored validation column has no public alias mapping",
                )
            })?;
            match deserialize_field_validation(alias.clone(), r.config) {
                Ok(mut fv) => {
                    fv.data_key = alias;
                    fv.locked = r.locked;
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
                    tracing::warn!("Invalid JSON for {}: {}", r.data_key, e);
                    continue;
                }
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
        let update_mask = req.update_mask.as_ref().ok_or_else(|| Status::invalid_argument("Field validation update_mask is required"))?;

        let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(&self.db).await;
        let mut tx = self.db.begin().await.map_err(crate::error::internal)?;

        let table_def_id = repo::get_table_def_id(&mut *tx, &req.profile_name, &req.table_name)
            .await?;
        repo::lock_table(&mut tx, table_def_id).await?;
        let stored_data_key = resolve_data_key(&mut *tx, table_def_id, &req.data_key).await?;

        if let Some(mut validation) = req.validation {
            validation.data_key = req.data_key.clone();
            let option_aliases = crate::catalog::shared::option_aliases::load_output_aliases(
                &mut *tx,
                table_def_id,
            )
            .await?;
            crate::catalog::shared::option_aliases::resolve_validation_alias_inputs(
                &mut validation,
                &option_aliases,
            )?;
            if repo::is_field_validation_locked(&mut *tx, table_def_id, &stored_data_key)
                .await
                .map_err(|e| crate::error::internal(format!("DB error: {e:#}")))?
            {
                return Err(Status::failed_precondition(format!(
                    "Validation for column '{}' is locked and cannot be changed",
                    req.data_key
                )));
            }

            let required_selected = update_mask.paths.iter().any(|path| path == "required");
            let validation = {
                let current_config = sqlx::query(
                    r#"SELECT validation.config
                       FROM table_validation_rules validation
                       WHERE validation.table_def_id = $1
                         AND validation.data_key = $2"#,
                )
                .bind(table_def_id)
                .bind(&stored_data_key)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| crate::error::internal(format!("DB error: {e:#}")))?
                .map(|row| row.try_get::<serde_json::Value, _>("config"))
                .transpose()
                .map_err(|e| crate::error::internal(format!("Invalid stored validation: {e:#}")))?;
                let current = match current_config {
                    Some(config) => deserialize_field_validation(
                        stored_data_key.clone(),
                        config,
                    )
                    .map_err(|e| crate::error::internal(format!("Invalid stored validation: {e:#}")))?,
                    None => empty_field_validation(stored_data_key.clone()),
                };
                apply_field_validation_patch(current, validation, &update_mask.paths)?
            };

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
                &mut tx, table_def_id, &stored_data_key, stored_validation,
                if required_selected { repo::RequiredSettingSource::User } else { repo::RequiredSettingSource::Unchanged }, None,
            ).await?;
            schema_change.commit(tx).await.map_err(crate::error::internal)?;

            Ok(Response::new(UpdateFieldValidationResponse {
                success: true,
                message: format!(
                    "Validation rules updated for {}.{} column {}",
                    req.profile_name, req.table_name, req.data_key
                ),
            }))
        } else {
            Err(Status::invalid_argument("No validation provided"))
        }
    }

    async fn replace_table_validation(
        &self,
        req: Request<ReplaceTableValidationRequest>,
    ) -> Result<Response<ReplaceTableValidationResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();

        let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(&self.db).await;
        let mut tx = self.db.begin().await.map_err(crate::error::internal)?;

        let table_def_id = repo::get_table_def_id(&mut *tx, &req.profile_name, &req.table_name)
            .await?;
        repo::lock_table(&mut tx, table_def_id).await?;

        if repo::has_locked_field_validations(&mut *tx, table_def_id)
            .await
            .map_err(|e| crate::error::internal(format!("DB error: {e:#}")))?
        {
            return Err(Status::failed_precondition(
                "Table validation contains locked fields and cannot be replaced",
            ));
        }

        let mut seen = HashSet::new();
        let mut keys = Vec::with_capacity(req.fields.len());
        for field in &req.fields {
            if field.data_key.trim().is_empty() {
                return Err(Status::invalid_argument(
                    "Each field in ReplaceTableValidation must provide dataKey",
                ));
            }

            if !seen.insert(common::alias::canonical_alias(&field.data_key)) {
                return Err(Status::invalid_argument(format!(
                    "Duplicate validation definition for column '{}'",
                    field.data_key
                )));
            }

            keys.push(field.data_key.clone());
        }

        validate_field_keys_exist(&mut *tx, table_def_id, keys).await?;

        let mut normalized_fields = Vec::with_capacity(req.fields.len());
        let option_aliases = crate::catalog::shared::option_aliases::load_output_aliases(
            &mut *tx,
            table_def_id,
        )
        .await?;
        for mut field in req.fields {
            let data_key = field.data_key.clone();
            crate::catalog::shared::option_aliases::resolve_validation_alias_inputs(
                &mut field,
                &option_aliases,
            )?;
            let stored_data_key = resolve_data_key(&mut *tx, table_def_id, &data_key).await?;
            let mut normalized = validate_and_normalize_field_validation(
                &mut *tx,
                table_def_id,
                &data_key,
                field,
            )
            .await?;
            normalized.data_key = stored_data_key.clone();
            normalized_fields.push((stored_data_key, normalized));
        }

        let columns: Vec<String> = sqlx::query_scalar(
            "SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
        ).bind(table_def_id).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        let mut removed = Vec::new();
        for physical in columns {
            if !normalized_fields.iter().any(|(key, _)| key == &physical) {
                removed.push(physical.clone());
                normalized_fields.push((physical.clone(), empty_field_validation(physical)));
            }
        }
        for (stored_data_key, field) in normalized_fields {
            repo::store_field_validation(
                &mut tx, table_def_id, &stored_data_key, field, repo::RequiredSettingSource::User, None,
            ).await?;
        }
        sqlx::query("DELETE FROM table_validation_rules WHERE table_def_id = $1 AND data_key = ANY($2)")
            .bind(table_def_id).bind(removed).execute(&mut *tx).await.map_err(crate::error::internal)?;
        schema_change.commit(tx).await.map_err(crate::error::internal)?;

        Ok(Response::new(ReplaceTableValidationResponse {
            success: true,
            message: format!(
                "Validation rules replaced for {}.{}",
                req.profile_name, req.table_name
            ),
        }))
    }

    async fn upsert_validation_rule(
        &self,
        req: Request<UpsertValidationRuleRequest>,
    ) -> Result<Response<UpsertValidationRuleResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();
        let rule = req
            .rule
            .ok_or_else(|| Status::invalid_argument("No validation rule provided"))?;
        let name = normalize_name(&rule.name, "Validation rule name")?;
        let validation = rule
            .validation
            .ok_or_else(|| Status::invalid_argument("Validation rule must provide validation"))?;
        let validation = validate_and_normalize_reusable_validation(validation)?;
        let json_value = serialize_field_validation(&validation)?;

        repo::upsert_reusable_rule(&self.db, &name, rule.description.as_deref(), json_value)
            .await
            .map_err(|e| crate::error::internal(format!("DB error: {e:#}")))?;

        Ok(Response::new(UpsertValidationRuleResponse {
            success: true,
            message: format!("Validation rule '{}' saved", name),
        }))
    }

    async fn list_validation_rules(
        &self,
        req: Request<ListValidationRulesRequest>,
    ) -> Result<Response<ListValidationRulesResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let _req = req.into_inner();

        let rows = repo::list_reusable_rules(&self.db)
            .await
            .map_err(|e| crate::error::internal(format!("Failed to fetch validation rules: {e:#}")))?;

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
            .map_err(|e| crate::error::internal(format!("DB error: {e:#}")))?;

        Ok(Response::new(DeleteValidationRuleResponse {
            success: deleted > 0,
            message: if deleted > 0 {
                format!("Validation rule '{}' deleted", name)
            } else {
                format!("Validation rule '{}' was not found", name)
            },
        }))
    }

    async fn upsert_validation_set(
        &self,
        req: Request<UpsertValidationSetRequest>,
    ) -> Result<Response<UpsertValidationSetResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();
        let set = req
            .set
            .ok_or_else(|| Status::invalid_argument("No validation set provided"))?;
        let name = normalize_name(&set.name, "Validation set name")?;
        let items = normalize_set_items(set.rule_items)?;

        let available_rules = load_rule_maps(&self.db).await?;
        let validations = resolve_set_item_validations(&available_rules, &items)?;
        merge_reusable_validations("", validations)?;
        let items = serialize_set_items(&items)?;

        repo::upsert_validation_set(&self.db, &name, set.description.as_deref(), &items)
            .await
            .map_err(|e| crate::error::internal(format!("DB error: {e:#}")))?;

        Ok(Response::new(UpsertValidationSetResponse {
            success: true,
            message: format!("Validation set '{}' saved", name),
        }))
    }

    async fn list_validation_sets(
        &self,
        req: Request<ListValidationSetsRequest>,
    ) -> Result<Response<ListValidationSetsResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let _req = req.into_inner();

        let rows = repo::list_validation_sets(&self.db)
            .await
            .map_err(|e| crate::error::internal(format!("Failed to fetch validation sets: {e:#}")))?;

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
            .map_err(|e| crate::error::internal(format!("DB error: {e:#}")))?;

        Ok(Response::new(DeleteValidationSetResponse {
            success: deleted > 0,
            message: if deleted > 0 {
                format!("Validation set '{}' deleted", name)
            } else {
                format!("Validation set '{}' was not found", name)
            },
        }))
    }

    async fn apply_validation_set(
        &self,
        req: Request<ApplyValidationSetRequest>,
    ) -> Result<Response<ApplyValidationSetResponse>, Status> {
        rbac::authorize_area(&self.db, &req, rbac::area::VALIDATION).await?;
        let req = req.into_inner();

        let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(&self.db).await;
        let mut tx = self.db.begin().await.map_err(crate::error::internal)?;

        let table_def_id = repo::get_table_def_id(&mut *tx, &req.profile_name, &req.table_name)
            .await?;
        repo::lock_table(&mut tx, table_def_id).await?;
        let set_name = normalize_name(&req.set_name, "Validation set name")?;
        let stored_data_key = resolve_data_key(&mut *tx, table_def_id, &req.data_key).await?;

        if repo::is_field_validation_locked(&mut *tx, table_def_id, &stored_data_key)
            .await
            .map_err(|e| crate::error::internal(format!("DB error: {e:#}")))?
        {
            return Err(Status::failed_precondition(format!(
                "Validation for column '{}' is locked and cannot be changed",
                req.data_key
            )));
        }

        let set = repo::get_validation_set(&mut *tx, &set_name)
            .await
            .map_err(|e| crate::error::internal(format!("Failed to fetch validation set: {e:#}")))?
            .ok_or_else(|| Status::not_found("Validation set not found"))?;

        let validation = merge_reusable_validations(
            &req.data_key,
            reusable_validations_from_set_items(&set.items)?,
        )?;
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
            &mut tx, table_def_id, &stored_data_key, stored_validation, repo::RequiredSettingSource::User, None,
        ).await?;

        let option_aliases = crate::catalog::shared::option_aliases::load_output_aliases(
            &mut *tx,
            table_def_id,
        )
        .await?;
        let mut public_validation = validation;
        crate::catalog::shared::option_aliases::expose_validation_aliases(
            &mut public_validation,
            &option_aliases,
        );
        schema_change.commit(tx).await.map_err(crate::error::internal)?;
        Ok(Response::new(ApplyValidationSetResponse {
            success: true,
            message: format!(
                "Validation set '{}' applied to {}.{} column {}",
                set_name, req.profile_name, req.table_name, req.data_key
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

        let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(&self.db).await;
        let mut tx = self.db.begin().await.map_err(crate::error::internal)?;

        let table_def_id = repo::get_table_def_id(&mut *tx, &req.profile_name, &req.table_name)
            .await?;
        repo::lock_table(&mut tx, table_def_id).await?;
        let stored_data_key = resolve_data_key(&mut *tx, table_def_id, &req.data_key).await?;

        validate_field_keys_exist(&mut *tx, table_def_id, [req.data_key.clone()]).await?;

        let stored: Option<(serde_json::Value, bool)> = sqlx::query_as(
            "SELECT config, locked FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2 FOR UPDATE",
        ).bind(table_def_id).bind(&stored_data_key).fetch_optional(&mut *tx).await.map_err(crate::error::internal)?;
        if !stored.as_ref().is_some_and(|(_, locked)| *locked) {
            let mut validation = if let Some((config, _)) = stored {
                deserialize_field_validation(stored_data_key.clone(), config).map_err(crate::error::internal)?
            } else {
                let (field_type, required): (String, bool) = sqlx::query_as(
                    "SELECT column_meta.field_type, (column_spec->>'required')::boolean
                     FROM table_definitions definition JOIN table_definition_columns column_meta ON column_meta.table_definition_id = definition.id
                     CROSS JOIN LATERAL jsonb_array_elements(definition.columns) AS columns(column_spec)
                     WHERE definition.id = $1 AND column_meta.physical_name = $2 AND column_spec->>'name' = column_meta.display_name",
                ).bind(table_def_id).bind(&stored_data_key).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
                crate::table_validation::config::default_field_validation(stored_data_key.clone(), &field_type, required)
            };
            validation.locked = true;
            repo::store_field_validation(
                &mut tx, table_def_id, &stored_data_key, validation, repo::RequiredSettingSource::Unchanged, None,
            ).await?;
        }
        schema_change.commit(tx).await.map_err(crate::error::internal)?;

        Ok(Response::new(LockFieldValidationResponse {
            success: true,
            message: format!(
                "Validation locked for {}.{} column {}",
                req.profile_name, req.table_name, req.data_key
            ),
        }))
    }
}

fn normalize_name(value: &str, label: &str) -> Result<String, Status> {
    let name = value.trim().to_string();
    if name.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{} cannot be empty",
            label
        )));
    }

    Ok(name)
}

fn normalize_set_items(
    rule_items: Vec<ValidationSetRuleItem>,
) -> Result<Vec<ValidationSetItemDraft>, Status> {
    if rule_items.is_empty() {
        return Err(Status::invalid_argument(
            "Validation set must contain at least one item",
        ));
    }

    let mut items = Vec::with_capacity(rule_items.len());
    let mut seen_global_names = HashSet::new();
    let mut seen_global_ids = HashSet::new();

    for item in rule_items {
        let source = item
            .source
            .ok_or_else(|| Status::invalid_argument("Validation set item must provide source"))?;

        match source {
            ValidationSetRuleItemSource::GlobalRuleName(rule_name) => {
                let rule_name = normalize_name(&rule_name, "Validation rule name")?;
                if !seen_global_names.insert(rule_name.clone()) {
                    return Err(Status::invalid_argument(format!(
                        "Validation set contains duplicate rule '{}'",
                        rule_name
                    )));
                }
                items.push(ValidationSetItemDraft::GlobalRuleName(rule_name));
            }
            ValidationSetRuleItemSource::GlobalRuleId(rule_id) => {
                if rule_id <= 0 {
                    return Err(Status::invalid_argument(
                        "Validation rule id must be greater than zero",
                    ));
                }
                if !seen_global_ids.insert(rule_id) {
                    return Err(Status::invalid_argument(format!(
                        "Validation set contains duplicate rule id '{}'",
                        rule_id
                    )));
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
        .map_err(|e| crate::error::internal(format!("Failed to fetch validation rules: {e:#}")))?;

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
                    Status::invalid_argument(format!(
                        "Validation rule '{}' does not exist",
                        rule_name
                    ))
                }),
            ValidationSetItemDraft::GlobalRuleId(rule_id) => {
                available_rules.by_id.get(rule_id).cloned().ok_or_else(|| {
                    Status::invalid_argument(format!(
                        "Validation rule id '{}' does not exist",
                        rule_id
                    ))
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
