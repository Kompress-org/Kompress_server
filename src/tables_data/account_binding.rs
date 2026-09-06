use std::collections::HashMap;

use prost_types::{Value, value::Kind};
use sqlx::{PgExecutor, PgPool};
use tonic::Status;

use crate::accounting::JOURNAL_LINES_TABLE_NAME;

#[derive(Clone, Debug)]
pub(crate) struct AccountBinding {
    public_name: String,
    mapped_name: String,
    physical_name: String,
    defines_account: bool,
}

impl AccountBinding {
    pub(crate) fn physical_name(&self) -> &str {
        &self.physical_name
    }

    pub(crate) async fn expose_search_output(
        &self,
        db_pool: &PgPool,
        profile_name: &str,
        content: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, Status> {
        if self.physical_name != common::system_column::ACCOUNT_REFERENCE_COLUMN {
            let stored = match content.get(&self.mapped_name) {
                Some(serde_json::Value::Number(value)) => value.to_string(),
                Some(serde_json::Value::String(value)) => value.clone(),
                None | Some(serde_json::Value::Null) => return Ok(self.public_name.clone()),
                _ => return Err(crate::error::internal("Stored account reference is invalid")),
            };
            let mut data = HashMap::from([(self.mapped_name.clone(), stored)]);
            expose_account_output(db_pool, profile_name, Some(self), &mut data).await?;
            content.remove(&self.mapped_name);
            content.extend(data.into_iter().map(|(key, value)| (key, serde_json::Value::String(value))));
        }
        Ok(self.public_name.clone())
    }

    pub(crate) fn add_input_name(&self, names: &mut crate::catalog::row_data::ColumnNames) -> Result<(), Status> {
        names.insert(&self.public_name, &self.physical_name)
    }

    pub(crate) fn expose_name<'a>(&'a self, mapped_name: &'a str) -> &'a str {
        if mapped_name == self.mapped_name {
            &self.public_name
        } else {
            mapped_name
        }
    }
}

pub(crate) async fn load_account_binding<'e, E: PgExecutor<'e>>(
    executor: E,
    table_definition_id: i64,
) -> Result<Option<AccountBinding>, Status> {
    sqlx::query_as::<_, (String, String, String, bool)>(
        r#"SELECT column_definition.display_name, column_definition.display_name, column_definition.physical_name, FALSE
           FROM table_accounting_definitions accounting
           JOIN table_definition_columns column_definition
             ON column_definition.table_definition_id = accounting.table_definition_id
            AND column_definition.physical_name = accounting.account_physical_column
           WHERE accounting.table_definition_id = $1
           UNION ALL
           SELECT 'account', column_definition.display_name, column_definition.physical_name, FALSE
           FROM table_definitions definition
           JOIN table_definition_columns column_definition
             ON column_definition.table_definition_id = definition.id
            AND column_definition.physical_name = 'account_id'
           WHERE definition.id = $1
             AND definition.table_kind = 'system'
             AND definition.table_name = $2
           UNION ALL
           SELECT column_definition.display_name, column_definition.display_name, column_definition.physical_name, TRUE
           FROM profile_account_definitions account_definition
           JOIN table_definition_columns column_definition
             ON column_definition.id = account_definition.account_column_id
           WHERE account_definition.table_definition_id = $1
           LIMIT 1"#,
    )
    .bind(table_definition_id)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(executor)
    .await
    .map(|binding| {
        binding.map(|(public_name, mapped_name, physical_name, defines_account)| AccountBinding {
            public_name,
            mapped_name,
            physical_name,
            defines_account,
        })
    })
    .map_err(|error| crate::error::internal(format!("Failed to load account binding: {error}")))
}

pub(crate) async fn resolve_account_input(
    db_pool: &PgPool,
    profile_name: &str,
    table_definition_id: i64,
    binding: Option<&AccountBinding>,
    account_required: bool,
    data: &mut crate::catalog::row_data::PhysicalRow<Value>,
) -> Result<(), Status> {
    let Some(binding) = binding else {
        return Ok(());
    };
    if binding.defines_account {
        return Ok(());
    }
    let Some(value) = data.remove(&binding.physical_name) else {
        if account_required {
            return Err(Status::invalid_argument(format!(
                "'{}' is required for an accounting-enabled table",
                binding.public_name
            )));
        }
        return Ok(());
    };
    let resolved = match value.kind {
        None | Some(Kind::NullValue(_)) => {
            return Err(Status::invalid_argument(format!(
                "'{}' cannot be null",
                binding.public_name
            )));
        }
        Some(Kind::StringValue(account)) => {
            let currency = crate::accounting::accounting_reference_currency(
                db_pool,
                table_definition_id,
            )
            .await?
            .ok_or_else(|| crate::error::internal("Accounting table has no account currency"))?;
            let account_id = crate::accounting::resolve_external_account_id(
                db_pool,
                profile_name,
                &account,
                &currency,
            )
            .await
            .map_err(|mut status| {
                let missing_account = status
                    .metadata()
                    .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
                    .is_some_and(|reason| reason == common::grpc_error::ACCOUNT_NOT_FOUND_REASON);
                if missing_account {
                    status.metadata_mut().insert_bin(
                        common::grpc_error::ACCOUNT_FIELD_METADATA_KEY,
                        tonic::metadata::MetadataValue::from_bytes(binding.public_name.as_bytes()),
                    );
                }
                status
            })?;
            Value {
                kind: Some(Kind::StringValue(account_id.to_string())),
            }
        }
        _ => {
            return Err(Status::invalid_argument(format!(
                "'{}' must be a slash-delimited string",
                binding.public_name
            )));
        }
    };
    data.insert(binding.physical_name.clone(), resolved);
    Ok(())
}

pub(crate) async fn expose_account_output(
    db_pool: &PgPool,
    profile_name: &str,
    binding: Option<&AccountBinding>,
    data: &mut HashMap<String, String>,
) -> Result<(), Status> {
    let Some(binding) = binding else {
        return Ok(());
    };
    let Some(stored) = data.remove(&binding.mapped_name) else {
        return Ok(());
    };
    let account = if stored.is_empty() {
        String::new()
    } else {
        let account_id = stored.parse::<i64>().map_err(|_| {
            crate::error::internal(format!("Stored account reference '{stored}' is invalid"))
        })?;
        crate::accounting::external_account_for_id(db_pool, profile_name, account_id).await?
    };
    data.insert(binding.public_name.clone(), account);
    Ok(())
}
