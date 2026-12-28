use crate::catalog::shared::alias_history::AliasKind;
use common::proto::kompress::table_definition::{
    AliasChangeHistoryEntry, AliasChangeKind, GetAliasChangeHistoryRequest,
    GetAliasChangeHistoryResponse,
};
use sqlx::PgPool;
use tonic::Status;
use uuid::Uuid;

use crate::table_definition::operations::post_table_definition::validate_profile_scope;

struct AliasChangeHistoryRow {
    id: i64,
    change_set_id: Uuid,
    alias_kind: AliasKind,
    profile_name: String,
    table_definition_id: i64,
    table_name: String,
    column_id: Option<i64>,
    column_name: String,
    option_value: Option<String>,
    old_alias: Option<String>,
    new_alias: Option<String>,
    current_alias: Option<String>,
    field_type: Option<String>,
    changed_by_user_id: Option<Uuid>,
    changed_by_user_name: Option<String>,
    changed_at: jiff_sqlx::Timestamp,
}

pub async fn get_alias_change_history(
    db_pool: &PgPool,
    request: GetAliasChangeHistoryRequest,
) -> Result<GetAliasChangeHistoryResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if request.table_definition_id.is_some_and(|id| id <= 0) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-3a253a8548d3",
        ));
    }
    if request.column_id.is_some_and(|id| id <= 0) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-9892ed1c55d4",
        ));
    }
    let alias_kind = match AliasChangeKind::try_from(request.alias_kind) {
        Ok(AliasChangeKind::Unspecified) => None,
        Ok(AliasChangeKind::Column) => Some(AliasKind::Column),
        Ok(AliasChangeKind::Option) => Some(AliasKind::Option),
        Err(_) => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-7d08e7cf9dac",
            ));
        }
    };
    let option_value = request
        .option_value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    if alias_kind == Some(AliasKind::Column) && option_value.is_some() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-baa4672da71b",
        ));
    }
    let limit = match request.limit {
        0 => 200_i64,
        value => i64::from(value.min(1_000)),
    };

    let rows = sqlx::query_as!(
        AliasChangeHistoryRow,
        r#"SELECT history.id, history.change_set_id, history.alias_kind AS "alias_kind: AliasKind", history.profile_name,
                  history.table_definition_id, history.table_name, history.column_id, history.column_name,
                  history.option_value, history.old_alias, history.new_alias,
                  current_option.display_alias AS "current_alias?", history.changed_by_user_id,
                  history.changed_by_user_name, history.changed_at AS "changed_at: jiff_sqlx::Timestamp",
                  c.field_type AS "field_type?"
           FROM alias_change_history history
           LEFT JOIN table_definition_columns c ON c.id = history.column_id
           LEFT JOIN column_option_value_aliases current_option
             ON current_option.column_id = history.column_id
            AND current_option.canonical_value = history.option_value
           WHERE history.profile_name = $1
             AND ($2::BIGINT IS NULL OR history.table_definition_id = $2)
             AND ($3::BIGINT IS NULL OR history.column_id = $3)
             AND ($4::TEXT IS NULL OR history.alias_kind = $4)
             AND ($5::TEXT IS NULL OR history.option_value = $5)
           ORDER BY history.changed_at DESC, history.id DESC
           LIMIT $6"#,
        &profile_name,
        request.table_definition_id,
        request.column_id,
        alias_kind.map(AliasKind::as_str),
        option_value.as_deref(),
        limit,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to fetch alias history: {error}")))?;

    let entries = rows
        .into_iter()
        .map(|mut row| {
            if let (Some(kind), Some(value)) = (&row.field_type, &row.option_value) {
                let field_type = crate::table_definition::models::decode_field_type(kind, "field_type")
                    .map_err(crate::error::internal)?;
                if crate::column_types::registry::program_options(&field_type).is_some() {
                    row.current_alias = crate::catalog::shared::option_aliases::program_label(&field_type, value)
                        .map(str::to_owned);
                }
            }
            if row.current_alias.is_some() {
                if row.old_alias == row.option_value {
                    row.old_alias = None;
                }
                if row.new_alias == row.option_value {
                    row.new_alias = None;
                }
            }
            Ok(AliasChangeHistoryEntry {
                id: row.id,
                change_set_id: row.change_set_id.to_string(),
                alias_kind: match row.alias_kind {
                    AliasKind::Column => AliasChangeKind::Column as i32,
                    AliasKind::Option => AliasChangeKind::Option as i32,
                },
                profile_name: row.profile_name,
                table_definition_id: row.table_definition_id,
                table_name: row.table_name,
                column_id: row.column_id,
                column_name: row.column_name,
                option_value: row.current_alias.or(row.option_value),
                old_alias: row.old_alias,
                new_alias: row.new_alias,
                changed_by_user_id: row.changed_by_user_id.map(|id| id.to_string()),
                changed_by_user_name: row.changed_by_user_name,
                changed_at: row.changed_at.to_jiff().to_string(),
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;

    Ok(GetAliasChangeHistoryResponse {
        profile_name,
        entries,
    })
}
