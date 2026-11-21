use common::field_type::FieldType;
use super::{configuration, model, storage};
use crate::capabilities::contracts::*;
use crate::capabilities::TableContract;
use common::blueprint::{BlueprintSettings, TableDeclaration};
use common::proto::komp_ac::sales as api;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) struct SalesBlueprint;
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct PortableBinding {
    table: String,
    state_column: String,
    customer_column: String,
    total_column: String,
    kind: api::DocumentKind,
    lines: Vec<PortableLine>,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct PortableLine {
    table: String,
    parent_column: String,
}

impl PortableBinding {
    fn business_columns(&self) -> Result<(&str, &str), Status> {
        if !self.customer_column.trim().is_empty() && !self.total_column.trim().is_empty() {
            Ok((&self.customer_column, &self.total_column))
        } else {
            Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-7ce563d49a6e",
                &[("v0", format!("{}", self.table))],
            ))
        }
    }
}

fn decode(settings: &BlueprintSettings) -> Result<Vec<PortableBinding>, Status> {
    let bindings: Vec<PortableBinding> = settings
        .get("sales_rules")
        .map(|value| {
            serde_json::from_value(value.clone()).map_err(|error| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-4530915b60b8",
                    &[("detail0", format!("{}", error))],
                )
            })
        })
        .transpose()?
        .unwrap_or_default();
    let mut tables = std::collections::HashSet::new();
    for binding in &bindings {
        model::stored_kind(binding.kind)?;
        if binding.table.trim().is_empty()
            || binding.state_column.trim().is_empty()
            || !tables.insert(common::alias::canonical_table_name(&binding.table))
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f80387174977",
            ));
        }
        for line in &binding.lines {
            if line.table.trim().is_empty()
                || line.parent_column.trim().is_empty()
                || !tables.insert(common::alias::canonical_table_name(&line.table))
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-6072ec9ea8d1",
                ));
            }
        }
    }
    Ok(bindings)
}

async fn capture(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    selected: &[i64],
) -> Result<Vec<PortableBinding>, Status> {
    let mut result = Vec::new();
    for binding in storage::bindings(&mut **tx, schema).await? {
        let table_id = binding.table_id;
        let mut participating = vec![table_id];
        let (table, state_column): (String, String) = sqlx::query_as(
            "SELECT t.table_name, c.display_name FROM table_definitions t JOIN table_definition_columns c ON c.table_definition_id = t.id WHERE t.id = $1 AND c.id = $2")
            .bind(table_id).bind(binding.state_column_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        let mut business_columns = Vec::new();
        for id in [binding.customer_column_id, binding.total_column_id] {
            business_columns.push(
                sqlx::query_scalar::<_, String>(
                    "SELECT display_name FROM table_definition_columns WHERE id = $1",
                )
                .bind(id)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?,
            );
        }
        let mut lines = Vec::new();
        for link in &binding.line_link_column_ids {
            let (id, table, parent_column): (i64, String, String) = sqlx::query_as(
                "SELECT t.id, t.table_name, c.display_name FROM table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id WHERE c.id = $1")
                .bind(link).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            participating.push(id);
            lines.push(PortableLine {
                table,
                parent_column,
            });
        }
        if participating.iter().any(|id| selected.contains(id)) {
            lines.sort_by(|a, b| a.table.cmp(&b.table));
            result.push(PortableBinding {
                table,
                state_column,
                customer_column: business_columns[0].clone(),
                total_column: business_columns[1].clone(),
                kind: binding.kind,
                lines,
            });
        }
    }
    result.sort_by(|a, b| a.table.cmp(&b.table));
    Ok(result)
}

async fn resolve(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table: &str,
    column: &str,
) -> Result<(i64, i64), Status> {
    let table =
        crate::catalog::shared::table_resolution::resolve_visible_table(&mut **tx, profile, table)
            .await?;
    if table.is_global {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-09566761e928",
        ));
    }
    let columns: Vec<(i64, String)> = sqlx::query_as(
        "SELECT id, display_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
    )
    .bind(table.table_definition_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let column = columns
        .iter()
        .find(|(_, alias)| {
            common::alias::canonical_alias(alias) == common::alias::canonical_alias(column)
        })
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-ea1719567108"))?
        .0;
    Ok((table.table_definition_id, column))
}

async fn apply(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    profile: &str,
    values: &[PortableBinding],
) -> Result<(), Status> {
    configuration::lock(tx, schema).await?;
    for value in values {
        let (table, state) = resolve(tx, profile, &value.table, &value.state_column).await?;
        let (customer, total) = value.business_columns()?;
        let customer = resolve(tx, profile, &value.table, customer).await?.1;
        let total = resolve(tx, profile, &value.table, total).await?.1;
        let mut binding = storage::Binding {
            id: 0,
            table_id: table,
            kind: value.kind,
            state_column_id: state,
            customer_column_id: customer,
            total_column_id: total,
            line_link_column_ids: Vec::new(),
        };
        for line in &value.lines {
            binding.line_link_column_ids.push(
                resolve(tx, profile, &line.table, &line.parent_column)
                    .await?
                    .1,
            );
        }
        binding.line_link_column_ids.sort_unstable();
        let existing = storage::bindings(&mut **tx, schema)
            .await?
            .into_iter()
            .find(|old| old.table_id == binding.table_id);
        if let Some(existing) = existing {
            if (storage::Binding {
                id: existing.id,
                ..binding.clone()
            }) == existing
            {
                continue;
            }
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-89c878ce0ee7",
            ));
        }
        binding.id = storage::insert(&mut **tx, schema, &value.table, &binding).await?;
        storage::validate_binding(&mut **tx, schema, &binding, true).await?;
    }
    Ok(())
}

impl ProfileBlueprint for SalesBlueprint {
    type ImportOperation = SalesOperation;
    fn fields(&self) -> &'static [&'static str] {
        &["sales_rules"]
    }
    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        decode(settings).map(|_| ())
    }
    fn validate_tables(
        &self,
        settings: &BlueprintSettings,
        tables: &[TableDeclaration],
        created: &CreatedTables,
    ) -> Result<(), Status> {
        for binding in decode(settings)? {
            let (customer, total) = binding.business_columns()?;
            let table = tables
                .iter()
                .find(|table| {
                    !table.global
                        && common::alias::canonical_table_name(&table.name)
                            == common::alias::canonical_table_name(&binding.table)
                })
                .ok_or_else(|| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-e15dedebc1d2")
                })?;
            let find_column = |alias: &str| {
                created.column(table, alias).ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-efca4d61b784",
                        &[
                            ("v0", format!("{}", binding.table)),
                            ("v1", format!("{}", alias)),
                        ],
                    )
                })
            };
            let customer = find_column(customer)?;
            let total = find_column(total)?;
            if customer.field_type.link_target().is_none() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-1a4391284f6e",
                ));
            }
            let required = table
                .validations
                .iter()
                .find(|validation| {
                    common::alias::canonical_alias(&validation.column)
                        == common::alias::canonical_alias(&customer.name)
                })
                .and_then(|validation| validation.changes.get("required"))
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(customer.required);
            if !required {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-0d14baa95caf",
                ));
            }
            if total.field_type != FieldType::Money {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-3410aabf302c",
                ));
            }
            crate::column_types::money::require_iso_currency_code(
                total.currency.as_deref().unwrap_or_default(),
            )
            .map_err(Status::invalid_argument)?;
            for (name, column, header) in
                std::iter::once((&binding.table, &binding.state_column, true)).chain(
                    binding
                        .lines
                        .iter()
                        .map(|line| (&line.table, &line.parent_column, false)),
                )
            {
                let table = tables
                    .iter()
                    .find(|table| {
                        !table.global
                            && common::alias::canonical_table_name(&table.name)
                                == common::alias::canonical_table_name(name)
                    })
                    .ok_or_else(|| {
                        crate::i18n::status(tonic::Code::InvalidArgument, "server-8534706b53a1")
                    })?;
                let column = created.column(table, column).ok_or_else(|| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-8996b3a1170d")
                })?;
                if header && column.field_type != FieldType::Text {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-b16a85f75b65",
                    ));
                }
                if !header
                    && !column.field_type.link_target().is_some_and(|target| {
                        common::alias::canonical_table_name(target)
                            == common::alias::canonical_table_name(&binding.table)
                    })
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-deb1be004d64",
                    ));
                }
            }
        }
        Ok(())
    }
    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
        ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        Ok(BlueprintSettings::from([(
            "sales_rules".into(),
            serde_json::to_value(capture(tx, schema, ids).await?)
                .map_err(crate::error::internal)?,
        )]))
    }
    async fn table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        if table.global {
            return Ok(Vec::new());
        }
        let profile: String = sqlx::query_scalar("SELECT name FROM schemas WHERE id = $1")
            .bind(schema)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
            &mut **tx,
            &profile,
            &table.name,
        )
        .await?;
        let mut result = std::collections::BTreeSet::new();
        for binding in capture(tx, schema, &[resolved.table_definition_id]).await? {
            result.insert(
                resolve(tx, &profile, &binding.table, &binding.state_column)
                    .await?
                    .0,
            );
            for line in binding.lines {
                result.insert(
                    resolve(tx, &profile, &line.table, &line.parent_column)
                        .await?
                        .0,
                );
            }
        }
        result.remove(&resolved.table_definition_id);
        Ok(result
            .into_iter()
            .map(|id| (id, "Sales workflow binding".into()))
            .collect())
    }
    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<SalesOperation>>, Status> {
        let values = decode(settings)?;
        let current = if let Some(schema) = context.target_schema_id {
            let ids: Vec<i64> = sqlx::query_scalar(
                "SELECT id FROM table_definitions WHERE schema_id = $1 AND deleted = FALSE",
            )
            .bind(schema)
            .fetch_all(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            capture(tx, schema, &ids).await?
        } else {
            Vec::new()
        };
        Ok(values
            .into_iter()
            .map(|value| {
                let resource = format!("sales/{}", value.table);
                if let Some(old) = current.iter().find(|old| {
                    common::alias::canonical_table_name(&old.table)
                        == common::alias::canonical_table_name(&value.table)
                }) {
                    if old == &value {
                        BlueprintStep::Reuse {
                            resource,
                            detail: "Sales binding already matches".into(),
                        }
                    } else {
                        BlueprintStep::Conflict {
                            resource,
                            detail:
                                "Destination Sales workflow differs; resolve its binding explicitly"
                                    .into(),
                        }
                    }
                } else {
                    BlueprintStep::Execute(SalesOperation(value))
                }
            })
            .collect())
    }
}

#[derive(Serialize)]
pub(crate) struct SalesOperation(PortableBinding);
impl BlueprintOperation for SalesOperation {
    fn phase(&self) -> BlueprintImportPhase {
        BlueprintImportPhase::AfterScripts
    }
    fn action(&self) -> BlueprintAction {
        BlueprintAction {
            differences: None,
            action: BlueprintActionKind::Create,
            resource: format!("sales/{}", self.0.table),
            detail: "Attach Sales rules to ordinary document and line tables".into(),
        }
    }
    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        apply(
            tx,
            context.target_schema_id,
            context.target_profile_name,
            std::slice::from_ref(&self.0),
        )
        .await?;
        Ok(BlueprintApplyResult::default())
    }
}

pub(super) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
) -> Result<(), Status> {
    if phase == ProfileCopyPhase::AfterScripts {
        let values = capture(tx, context.source_schema_id, context.source_table_ids).await?;
        apply(
            tx,
            context.target_schema_id,
            context.target_profile_name,
            &values,
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn absent_sales_rules_are_empty() {
        assert!(decode(&BlueprintSettings::new()).unwrap().is_empty());
    }

    #[test]
    fn bindings_require_business_columns() {
        let value = json!([{"table":"quotes","state_column":"state","kind":"Quote","lines":[]}]);
        assert!(decode(&BlueprintSettings::from([(
            "sales_rules".into(),
            value,
        )]))
        .is_err());
    }

    #[test]
    fn portable_bindings_keep_aliases_and_reject_shared_line_ownership() {
        let value = json!([{
            "table": "Customer offers", "state_column": "Approval status", "kind": "Quote",
            "customer_column": "Client", "total_column": "Agreed amount",
            "lines": [{"table": "Offer positions", "parent_column": "Belongs to"}]
        }]);
        let settings = BlueprintSettings::from([("sales_rules".into(), value.clone())]);
        assert_eq!(
            serde_json::to_value(decode(&settings).unwrap()).unwrap(),
            value
        );
        for invalid in [
            json!([{"table":"quotes","state_column":"state","kind":"Unspecified","lines":[]}]),
            json!([{"table":"quotes","state_column":"state","kind":"Quote","lines":[{"table":"quotes","parent_column":"self"}]}]),
            json!([
                {"table":"quotes","state_column":"state","kind":"Quote","lines":[{"table":"lines","parent_column":"quote"}]},
                {"table":"orders","state_column":"state","kind":"Order","lines":[{"table":"lines","parent_column":"order"}]}
            ]),
            json!([{"table":"quotes","state_column":"state","kind":"Quote","lines":[],"discard_me":"never"}]),
        ] {
            assert!(
                decode(&BlueprintSettings::from([(
                    "sales_rules".into(),
                    invalid
                )]))
                .is_err()
            );
        }
    }

    #[test]
    fn declared_sales_columns_use_aliases_required_overrides_and_default_currency() {
        let settings = BlueprintSettings::from([("sales_rules".into(), json!([{
            "table": "Offers", "state_column": "approval status", "kind": "Quote",
            "customer_column": "client", "total_column": "agreed amount", "lines": [
                {"table": "Positions", "parent_column": "belongs to"}
            ]
        }]))]);
        let mut tables: Vec<TableDeclaration> = serde_json::from_value(json!([
            {"name": "Offers", "default_currency": "EUR", "columns": [
                {"name": "Approval status", "field_type": "TEXT"},
                {"name": "Client", "field_type": "link(Customers)", "required": true},
                {"name": "Agreed amount", "field_type": "MONEY"}
            ]},
            {"name": "Positions", "columns": [
                {"name": "Belongs to", "field_type": "link(Offers)"}
            ]}
        ])).unwrap();
        let created_from = |tables: &[TableDeclaration]| {
            let mut created = CreatedTables::default();
            for table in tables {
                let columns = table.columns.iter().map(|column| CreatedColumn {
                    name: column.name.clone(),
                    field_type: column.field_type.clone().unwrap(),
                    required: column.required,
                    currency: column.currency.clone().or(table.default_currency.clone()),
                }).collect();
                created.insert(table, columns);
            }
            created
        };
        let created = created_from(&tables);
        assert!(SalesBlueprint.validate_tables(&settings, &tables, &created).is_ok());
        tables[0].validations = serde_json::from_value(json!([
            {"column": "CLIENT", "changes": {"required": false}}
        ])).unwrap();
        assert!(SalesBlueprint.validate_tables(&settings, &tables, &created).is_err());
        tables[0].columns[1].required = false;
        tables[0].validations[0].changes.insert("required".into(), json!(true));
        assert!(SalesBlueprint.validate_tables(&settings, &tables, &created_from(&tables)).is_ok());
        tables[0].columns[2].currency = Some("invalid".into());
        assert!(SalesBlueprint.validate_tables(&settings, &tables, &created_from(&tables)).is_err());
        tables[0].columns[2].currency = Some("USD".into());
        assert!(SalesBlueprint.validate_tables(&settings, &tables, &created_from(&tables)).is_ok());
        tables[1].columns[0].field_type = Some(FieldType::Link("Other".into()));
        assert!(SalesBlueprint.validate_tables(&settings, &tables, &created_from(&tables)).is_err());
    }
}
