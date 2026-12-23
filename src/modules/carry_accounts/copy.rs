use crate::catalog::shared::{cell::Cell, row_data::PhysicalRow};
use crate::tables_data::grpc::UserTablePreferences;
use crate::tables_data::operations::{
    computed_value::ComputedValues,
    post_table_data::{IncomingRow, TransactionalInsert},
    row_batch::RowBatch,
};
use crate::tables_data::write_transaction;
use common::proto::kompress::{
    accounting::{CopyCarryAccountsClosingRulesRequest, CopyCarryAccountsClosingRulesResponse},
    common::{CellValue, cell_value::Kind},
    tables_data::PutTableDataRequest,
};
use sqlx::PgPool;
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
    write_transaction::retry(|| copy_attempt(pool, &request, actor, indexer, &preferences)).await
}

async fn copy_attempt(
    pool: &PgPool,
    request: &CopyCarryAccountsClosingRulesRequest,
    actor: Uuid,
    indexer: &mpsc::Sender<crate::search::IndexCommand>,
    preferences: &UserTablePreferences,
) -> Result<CopyCarryAccountsClosingRulesResponse, Status> {
    let mut batch = RowBatch::begin(
        pool, indexer, crate::capabilities::RowOptions::new(Default::default(), Vec::new()),
    ).await?;
    let row = sqlx::query!(
        "SELECT target.schema_id, profile.name, settings.id, settings.row_revision, source.schema_id AS source_schema
         FROM periods target JOIN schemas profile ON profile.id = target.schema_id
         JOIN carry_account_settings settings ON settings.schema_id = target.schema_id AND NOT settings.deleted
         JOIN periods source ON source.id = target.previous_period_id
         WHERE target.id = $1 AND target.financial_year_id IS NULL",
        request.target_period_id,
    ).fetch_optional(batch.connection()).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-64f86c2c4a87"))?;
    let schema: i64 = row.schema_id;
    let previous: i64 = row.source_schema;
    let profile: String = row.name;
    let settings: i64 = row.id;
    let revision: i64 = row.row_revision;
    let selected: bool = crate::catalog::repo::profile_modules::profile_selects_any(
        batch.connection(),
        &profile,
        &["carry_basic", "carry_exact"],
    )
    .await
    .map_err(crate::error::internal)?;
    if !selected {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-7adf40e68f7b",
        ));
    }
    let exists: bool = sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM carry_account_closing_rules WHERE schema_id = $1 AND NOT deleted) AS "exists!""#, schema).fetch_one(batch.connection()).await.map_err(crate::error::internal)?;
    if exists {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-33a8d17b11e8",
        ));
    }
    let partial: bool = sqlx::query_scalar!("SELECT allow_partial_roots FROM carry_account_settings WHERE schema_id = $1 AND NOT deleted", previous).fetch_optional(batch.connection()).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-fb34119e48f8"))?;
    let rules = sqlx::query!(
        "SELECT account_number, account_type, action FROM carry_account_closing_rules WHERE schema_id = $1 AND NOT deleted ORDER BY id",
        previous,
    ).fetch_all(batch.connection()).await.map_err(crate::error::internal)?;
    let alias: String = sqlx::query_scalar!(
        "SELECT column_definition.display_name FROM table_definition_columns column_definition
         JOIN table_definitions definition ON definition.id = column_definition.table_definition_id
         WHERE definition.deleted = FALSE AND definition.schema_id = $1 AND definition.canonical_table_name = 'carry_account_settings'
           AND column_definition.physical_name = 'allow_partial_roots'",
        schema,
    ).fetch_one(batch.connection()).await.map_err(crate::error::internal)?;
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
                    }.into(),
                )]
                .into(),
            },
            actor,
            &preferences.timezone,
            Some(&preferences.phone_country),
            true,
            std::slice::from_ref(&profile),
            ComputedValues::Supplied,
        )
        .await?;
    let count = rules.len() as u32;
    for rule in rules {
        let mut data = std::collections::HashMap::from([
            ("settings_id".into(), Cell::Integer(settings)),
            ("action".into(), Cell::Text(rule.action)),
        ]);
        if let Some(number) = rule.account_number {
            data.insert("account_number".into(), Cell::Text(number));
        }
        if let Some(class) = rule.account_type {
            data.insert("account_type".into(), Cell::Text(class));
        }
        batch
            .insert(TransactionalInsert {
                profile_name: profile.clone(),
                table_name: "carry_account_closing_rules".into(),
                row: IncomingRow::MappedInputs(PhysicalRow::from_storage(data)),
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
