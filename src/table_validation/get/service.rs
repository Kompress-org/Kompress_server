// src/table_validation/get/service.rs
use crate::table_validation::config::{
    deserialize_field_validation, has_meaningful_validation, merge_reusable_validations,
    serialize_field_validation, validate_and_normalize_field_validation,
    validate_and_normalize_reusable_validation, validate_field_keys_exist,
};
use crate::table_validation::post::repo;
use common::proto::komp_ac::table_validation::{
    table_validation_service_server::TableValidationService, ApplyValidationSetRequest,
    ApplyValidationSetResponse, DeleteValidationRuleRequest, DeleteValidationRuleResponse,
    DeleteValidationSetRequest, DeleteValidationSetResponse, FieldValidation,
    GetTableValidationRequest, ListValidationRulesRequest, ListValidationRulesResponse,
    ListValidationSetsRequest, ListValidationSetsResponse, ReplaceTableValidationRequest,
    ReplaceTableValidationResponse, TableValidationResponse, UpdateFieldValidationRequest,
    UpdateFieldValidationResponse, UpsertValidationRuleRequest, UpsertValidationRuleResponse,
    UpsertValidationSetRequest, UpsertValidationSetResponse, ValidationRuleDefinition,
    ValidationSetDefinition,
};
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use tonic::{Request, Response, Status}; // repo still lives in post

pub struct TableValidationSvc {
    pub db: PgPool,
}

#[tonic::async_trait]
impl TableValidationService for TableValidationSvc {
    async fn get_table_validation(
        &self,
        req: Request<GetTableValidationRequest>,
    ) -> Result<Response<TableValidationResponse>, Status> {
        let req = req.into_inner();

        let table_def_id = repo::get_table_def_id(&self.db, &req.profile_name, &req.table_name)
            .await
            .map_err(|_| Status::not_found("Table definition not found"))?;

        let rules = repo::get_validations(&self.db, table_def_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to fetch rules: {}", e)))?;

        let mut fields_out = Vec::new();
        for r in rules {
            match deserialize_field_validation(r.data_key.clone(), r.config) {
                Ok(mut fv) => {
                    fv.data_key = r.data_key;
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
        let req = req.into_inner();

        let table_def_id = repo::get_table_def_id(&self.db, &req.profile_name, &req.table_name)
            .await
            .map_err(|_| Status::not_found("Table definition not found"))?;

        if let Some(validation) = req.validation {
            let validation = validate_and_normalize_field_validation(
                &self.db,
                table_def_id,
                &req.data_key,
                validation,
            )
            .await?;

            let json_value = serialize_field_validation(&validation)?;

            sqlx::query!(
                r#"
                INSERT INTO table_validation_rules (
                    table_def_id, data_key, config, updated_at
                )
                VALUES ($1, $2, $3, now())
                ON CONFLICT (table_def_id, data_key)
                DO UPDATE SET
                    config = EXCLUDED.config,
                    updated_at = now()
                "#,
                table_def_id,
                req.data_key,
                json_value
            )
            .execute(&self.db)
            .await
            .map_err(|e| Status::internal(format!("DB error: {e}")))?;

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
        let req = req.into_inner();

        let table_def_id = repo::get_table_def_id(&self.db, &req.profile_name, &req.table_name)
            .await
            .map_err(|_| Status::not_found("Table definition not found"))?;

        let mut seen = HashSet::new();
        let mut keys = Vec::with_capacity(req.fields.len());
        for field in &req.fields {
            if field.data_key.trim().is_empty() {
                return Err(Status::invalid_argument(
                    "Each field in ReplaceTableValidation must provide dataKey",
                ));
            }

            if !seen.insert(field.data_key.clone()) {
                return Err(Status::invalid_argument(format!(
                    "Duplicate validation definition for column '{}'",
                    field.data_key
                )));
            }

            keys.push(field.data_key.clone());
        }

        validate_field_keys_exist(&self.db, table_def_id, keys).await?;

        let mut normalized_fields = Vec::with_capacity(req.fields.len());
        for field in req.fields {
            let data_key = field.data_key.clone();
            normalized_fields.push(
                validate_and_normalize_field_validation(&self.db, table_def_id, &data_key, field)
                    .await?,
            );
        }

        let mut tx = self
            .db
            .begin()
            .await
            .map_err(|e| Status::internal(format!("DB error: {e}")))?;

        sqlx::query!(
            "DELETE FROM table_validation_rules WHERE table_def_id = $1",
            table_def_id
        )
        .execute(&mut *tx)
        .await
        .map_err(|e| Status::internal(format!("DB error: {e}")))?;

        for field in &normalized_fields {
            let json_value = serialize_field_validation(field)?;

            sqlx::query!(
                r#"
                INSERT INTO table_validation_rules (
                    table_def_id, data_key, config, updated_at
                )
                VALUES ($1, $2, $3, now())
                "#,
                table_def_id,
                field.data_key,
                json_value
            )
            .execute(&mut *tx)
            .await
            .map_err(|e| Status::internal(format!("DB error: {e}")))?;
        }

        tx.commit()
            .await
            .map_err(|e| Status::internal(format!("DB error: {e}")))?;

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
        let req = req.into_inner();
        let schema_id = repo::get_schema_id(&self.db, &req.profile_name)
            .await
            .map_err(|_| Status::not_found("Profile not found"))?;

        let rule = req
            .rule
            .ok_or_else(|| Status::invalid_argument("No validation rule provided"))?;
        let name = normalize_name(&rule.name, "Validation rule name")?;
        let validation = rule
            .validation
            .ok_or_else(|| Status::invalid_argument("Validation rule must provide validation"))?;
        let validation = validate_and_normalize_reusable_validation(validation)?;
        let json_value = serialize_field_validation(&validation)?;

        repo::upsert_reusable_rule(
            &self.db,
            schema_id,
            &name,
            rule.description.as_deref(),
            json_value,
        )
        .await
        .map_err(|e| Status::internal(format!("DB error: {e}")))?;

        Ok(Response::new(UpsertValidationRuleResponse {
            success: true,
            message: format!("Validation rule '{}' saved", name),
        }))
    }

    async fn list_validation_rules(
        &self,
        req: Request<ListValidationRulesRequest>,
    ) -> Result<Response<ListValidationRulesResponse>, Status> {
        let req = req.into_inner();
        let schema_id = repo::get_schema_id(&self.db, &req.profile_name)
            .await
            .map_err(|_| Status::not_found("Profile not found"))?;

        let rows = repo::list_reusable_rules(&self.db, schema_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to fetch validation rules: {e}")))?;

        let mut rules = Vec::with_capacity(rows.len());
        for row in rows {
            rules.push(ValidationRuleDefinition {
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
        let req = req.into_inner();
        let schema_id = repo::get_schema_id(&self.db, &req.profile_name)
            .await
            .map_err(|_| Status::not_found("Profile not found"))?;
        let name = normalize_name(&req.name, "Validation rule name")?;

        let deleted = repo::delete_reusable_rule(&self.db, schema_id, &name)
            .await
            .map_err(|e| Status::internal(format!("DB error: {e}")))?;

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
        let req = req.into_inner();
        let schema_id = repo::get_schema_id(&self.db, &req.profile_name)
            .await
            .map_err(|_| Status::not_found("Profile not found"))?;

        let set = req
            .set
            .ok_or_else(|| Status::invalid_argument("No validation set provided"))?;
        let name = normalize_name(&set.name, "Validation set name")?;
        let rule_names = normalize_rule_names(set.rule_names)?;

        let available_rules = load_rule_map(&self.db, schema_id).await?;
        let validations = resolve_rule_names(&available_rules, &rule_names)?;
        merge_reusable_validations("", validations)?;

        repo::upsert_validation_set(
            &self.db,
            schema_id,
            &name,
            set.description.as_deref(),
            &rule_names,
        )
        .await
        .map_err(|e| Status::internal(format!("DB error: {e}")))?;

        Ok(Response::new(UpsertValidationSetResponse {
            success: true,
            message: format!("Validation set '{}' saved", name),
        }))
    }

    async fn list_validation_sets(
        &self,
        req: Request<ListValidationSetsRequest>,
    ) -> Result<Response<ListValidationSetsResponse>, Status> {
        let req = req.into_inner();
        let schema_id = repo::get_schema_id(&self.db, &req.profile_name)
            .await
            .map_err(|_| Status::not_found("Profile not found"))?;

        let rows = repo::list_validation_sets(&self.db, schema_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to fetch validation sets: {e}")))?;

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
        let req = req.into_inner();
        let schema_id = repo::get_schema_id(&self.db, &req.profile_name)
            .await
            .map_err(|_| Status::not_found("Profile not found"))?;
        let name = normalize_name(&req.name, "Validation set name")?;

        let deleted = repo::delete_validation_set(&self.db, schema_id, &name)
            .await
            .map_err(|e| Status::internal(format!("DB error: {e}")))?;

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
        let req = req.into_inner();

        let schema_id = repo::get_schema_id(&self.db, &req.profile_name)
            .await
            .map_err(|_| Status::not_found("Profile not found"))?;
        let table_def_id = repo::get_table_def_id(&self.db, &req.profile_name, &req.table_name)
            .await
            .map_err(|_| Status::not_found("Table definition not found"))?;
        let set_name = normalize_name(&req.set_name, "Validation set name")?;

        let set = repo::get_validation_set(&self.db, schema_id, &set_name)
            .await
            .map_err(|e| Status::internal(format!("Failed to fetch validation set: {e}")))?
            .ok_or_else(|| Status::not_found("Validation set not found"))?;

        let validation = merge_reusable_validations(
            &req.data_key,
            reusable_validations_from_configs(set.configs)?,
        )?;
        let validation = validate_and_normalize_field_validation(
            &self.db,
            table_def_id,
            &req.data_key,
            validation,
        )
        .await?;
        let json_value = serialize_field_validation(&validation)?;

        sqlx::query!(
            r#"
            INSERT INTO table_validation_rules (
                table_def_id, data_key, config, updated_at
            )
            VALUES ($1, $2, $3, now())
            ON CONFLICT (table_def_id, data_key)
            DO UPDATE SET
                config = EXCLUDED.config,
                updated_at = now()
            "#,
            table_def_id,
            req.data_key,
            json_value
        )
        .execute(&self.db)
        .await
        .map_err(|e| Status::internal(format!("DB error: {e}")))?;

        Ok(Response::new(ApplyValidationSetResponse {
            success: true,
            message: format!(
                "Validation set '{}' applied to {}.{} column {}",
                set_name, req.profile_name, req.table_name, req.data_key
            ),
            validation: Some(validation),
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

fn normalize_rule_names(rule_names: Vec<String>) -> Result<Vec<String>, Status> {
    if rule_names.is_empty() {
        return Err(Status::invalid_argument(
            "Validation set must contain at least one rule",
        ));
    }

    let mut seen = HashSet::new();
    let mut normalized = Vec::with_capacity(rule_names.len());
    for rule_name in rule_names {
        let rule_name = normalize_name(&rule_name, "Validation rule name")?;
        if !seen.insert(rule_name.clone()) {
            return Err(Status::invalid_argument(format!(
                "Validation set contains duplicate rule '{}'",
                rule_name
            )));
        }
        normalized.push(rule_name);
    }

    Ok(normalized)
}

async fn load_rule_map(
    db: &PgPool,
    schema_id: i64,
) -> Result<HashMap<String, FieldValidation>, Status> {
    let rows = repo::list_reusable_rules(db, schema_id)
        .await
        .map_err(|e| Status::internal(format!("Failed to fetch validation rules: {e}")))?;

    let mut rules = HashMap::with_capacity(rows.len());
    for row in rows {
        rules.insert(row.name, deserialize_reusable_validation(row.config)?);
    }

    Ok(rules)
}

fn resolve_rule_names(
    available_rules: &HashMap<String, FieldValidation>,
    rule_names: &[String],
) -> Result<Vec<FieldValidation>, Status> {
    rule_names
        .iter()
        .map(|rule_name| {
            available_rules.get(rule_name).cloned().ok_or_else(|| {
                Status::invalid_argument(format!("Validation rule '{}' does not exist", rule_name))
            })
        })
        .collect()
}

fn validation_set_definition_from_row(
    row: repo::ValidationSetRow,
) -> Result<ValidationSetDefinition, Status> {
    let validations = reusable_validations_from_configs(row.configs)?;
    let resolved = merge_reusable_validations("", validations)?;

    Ok(ValidationSetDefinition {
        name: row.name,
        description: row.description,
        rule_names: row.rule_names,
        resolved_validation: Some(resolved),
    })
}

fn reusable_validations_from_configs(
    configs: Vec<serde_json::Value>,
) -> Result<Vec<FieldValidation>, Status> {
    configs
        .into_iter()
        .map(deserialize_reusable_validation)
        .collect()
}

fn deserialize_reusable_validation(config: serde_json::Value) -> Result<FieldValidation, Status> {
    let mut validation = serde_json::from_value::<FieldValidation>(config).map_err(|e| {
        Status::internal(format!(
            "Stored reusable validation config is invalid: {}",
            e
        ))
    })?;
    validation.data_key.clear();
    Ok(validation)
}
