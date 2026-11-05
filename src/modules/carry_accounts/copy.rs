use crate::catalog::shared::{cell::Cell, row_data::PhysicalRow};
use crate::tables_data::operations::{
    computed_value::ComputedValues,
    post_table_data::{IncomingRow, TransactionalInsert},
    row_batch::RowBatch,
};
use common::proto::komp_ac::{
    accounting::{CopyCarryAccountsClosingRulesRequest, CopyCarryAccountsClosingRulesResponse},
    common::{CellValue, cell_value::Kind},
    tables_data::PutTableDataRequest,
};
use sqlx::{PgPool, Row};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

pub async fn copy_closing_rules(
    pool: &PgPool,
    request: CopyCarryAccountsClosingRulesRequest,
    actor: Uuid,
    indexer: &mpsc::Sender<crate::search::IndexCommand>,
) -> Result<CopyCarryAccountsClosingRulesResponse, Status> {
    let preferences = crate::tables_data::grpc::load_user_table_preferences(pool, actor).await?;
    let mut batch = RowBatch::begin(
        pool, indexer, crate::capabilities::RowOptions::new(Default::default(), Vec::new()),
    ).await?;
    let row = sqlx::query(
        "SELECT target.schema_id, profile.name, settings.id, settings.row_revision, source.schema_id AS source_schema
         FROM periods target JOIN schemas profile ON profile.id = target.schema_id
         JOIN carry_account_settings settings ON settings.schema_id = target.schema_id AND NOT settings.deleted
         JOIN periods source ON source.id = target.previous_period_id
         WHERE target.id = $1 AND target.financial_year_id IS NULL",
    ).bind(request.target_period_id).fetch_optional(batch.connection()).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::failed_precondition("Configure current and previous year's carry settings first"))?;
    let schema: i64 = row.try_get("schema_id").map_err(crate::error::internal)?;
    let previous: i64 = row
        .try_get("source_schema")
        .map_err(crate::error::internal)?;
    let profile: String = row.try_get("name").map_err(crate::error::internal)?;
    let settings: i64 = row.try_get("id").map_err(crate::error::internal)?;
    let revision: i64 = row
        .try_get("row_revision")
        .map_err(crate::error::internal)?;
    let selected: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = $1 AND module_id IN ('carry_basic', 'carry_exact'))")
        .bind(&profile).fetch_one(batch.connection()).await.map_err(crate::error::internal)?;
    if !selected {
        return Err(Status::failed_precondition(
            "Select carry_basic or carry_exact in the target profile",
        ));
    }
    let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM carry_account_closing_rules WHERE schema_id = $1 AND NOT deleted)")
        .bind(schema).fetch_one(batch.connection()).await.map_err(crate::error::internal)?;
    if exists {
        return Err(Status::failed_precondition(
            "Current settings already have closing selection rules",
        ));
    }
    let partial: bool = sqlx::query_scalar("SELECT allow_partial_roots FROM carry_account_settings WHERE schema_id = $1 AND NOT deleted")
        .bind(previous).fetch_optional(batch.connection()).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::failed_precondition("Previous year has no carry settings"))?;
    let rules: Vec<(Option<String>, Option<String>, String)> = sqlx::query_as(
        "SELECT account_number, account_type, action FROM carry_account_closing_rules WHERE schema_id = $1 AND NOT deleted ORDER BY id",
    ).bind(previous).fetch_all(batch.connection()).await.map_err(crate::error::internal)?;
    let alias: String = sqlx::query_scalar(
        "SELECT column_definition.display_name FROM table_definition_columns column_definition
         JOIN table_definitions definition ON definition.id = column_definition.table_definition_id
         WHERE definition.schema_id = $1 AND definition.canonical_table_name = 'carry_account_settings'
           AND column_definition.physical_name = 'allow_partial_roots' AND NOT definition.deleted",
    ).bind(schema).fetch_one(batch.connection()).await.map_err(crate::error::internal)?;
    batch
        .update(
            PutTableDataRequest {
                profile_name: profile.clone(),
                table_name: "carry_account_settings".into(),
                id: settings,
                expected_revision: revision,
                data: [(
                    alias,
                    CellValue {
                        kind: Some(Kind::Boolean(partial)),
                    },
                )]
                .into(),
            },
            actor,
            &preferences.timezone,
            Some(&preferences.phone_country),
            true,
            std::slice::from_ref(&profile),
        )
        .await?;
    let count = rules.len() as u32;
    for (number, class, action) in rules {
        let mut data = std::collections::HashMap::from([
            ("settings_id".into(), Cell::Integer(settings)),
            ("action".into(), Cell::Text(action)),
        ]);
        if let Some(number) = number {
            data.insert("account_number".into(), Cell::Text(number));
        }
        if let Some(class) = class {
            data.insert("account_type".into(), Cell::Text(class));
        }
        batch
            .insert(TransactionalInsert {
                profile_name: profile.clone(),
                table_name: "carry_account_closing_rules".into(),
                row: IncomingRow::Physical(PhysicalRow::from_storage(data)),
                computed: ComputedValues::Supplied,
                actor,
                user_timezone: preferences.timezone.clone(),
                phone_country: Some(preferences.phone_country.clone()),
            })
            .await?;
    }
    batch.commit().await?;
    Ok(CopyCarryAccountsClosingRulesResponse {
        copied_rules: count,
    })
}
