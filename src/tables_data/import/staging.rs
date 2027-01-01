use super::ImportStatus;
use common::domain::ImportContractRef;
use common::proto::kompress::tables_data::TableDataImportRow;
use sqlx::{PgPool, Postgres, QueryBuilder};
use tonic::Status;
use uuid::Uuid;

const MAX_STAGE_ROWS: usize = 10_000;

pub(crate) async fn begin(
    pool: &PgPool,
    actor_id: Uuid,
    profile_name: &str,
) -> Result<Uuid, Status> {
    crate::catalog::shared::table_resolution::require_data_scope(pool, profile_name).await?;
    let import_id = Uuid::new_v4();
    let mut transaction = pool.begin().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to start import session transaction: {error}"
        ))
    })?;
    // Staging has no profile side effects, so explicitly starting over replaces an abandoned
    // session owned by the same actor for the same profile.
    sqlx::query!("DELETE FROM table_data_imports WHERE actor_id = $1 AND profile_name = $2", actor_id, profile_name)
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to replace stale import: {error}"))
        })?;
    sqlx::query!(
        r#"INSERT INTO table_data_imports (id, actor_id, profile_name)
           VALUES ($1, $2, $3)"#,
        import_id,
        actor_id,
        profile_name,
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to start import staging session: {error}"))
    })?;
    transaction.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit import session: {error}"))
    })?;
    Ok(import_id)
}

pub(crate) async fn profile_for_actor(
    pool: &PgPool,
    import_id: Uuid,
    actor_id: Uuid,
) -> Result<String, Status> {
    sqlx::query_scalar!(
        "SELECT profile_name FROM table_data_imports WHERE id = $1 AND actor_id = $2",
        import_id,
        actor_id,
    )
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load import session: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-8336a818d8a7"))
}

/// Stages rows for the table and import revision they were prepared for. The
/// first chunk fixes both for the whole import, and every later chunk and the
/// commit have to find them unchanged.
pub(crate) async fn stage(
    pool: &PgPool,
    import_id: Uuid,
    actor_id: Uuid,
    table_name: &str,
    contract: ImportContractRef,
    rows: Vec<TableDataImportRow>,
) -> Result<(i64, i64), Status> {
    if rows.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-2344271c165d",
        ));
    }
    if rows.len() > MAX_STAGE_ROWS {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-aea18327d507",
            &[("v0", format!("{}", MAX_STAGE_ROWS))],
        ));
    }

    let staged_rows = i64::try_from(rows.len())
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-408b7410ec67"))?;
    let mut transaction = pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start staging transaction: {error}"))
    })?;
    let session = sqlx::query!(
        r#"SELECT status AS "status: ImportStatus", profile_name FROM table_data_imports
           WHERE id = $1 AND actor_id = $2 FOR UPDATE"#,
        import_id,
        actor_id,
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock import session: {error}")))?
    .map(|session| (session.status, session.profile_name));
    let Some((status, profile_name)) = session else {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-8336a818d8a7",
        ));
    };
    if status != ImportStatus::Staging {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-8336a818d8a7",
        ));
    }

    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut *transaction,
        &profile_name,
        table_name,
    )
    .await?;
    // The name finds the table, the id says whether it is the prepared one.
    if resolved.table_definition_id != contract.table_id.get() {
        return Err(table_replaced(&resolved.table_name));
    }
    let current_revision = sqlx::query_scalar!(
        "SELECT import_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR SHARE",
        resolved.table_definition_id,
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to lock import table definition: {error}"))
    })?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-d9f084f222b7"))?;
    if contract.revision.get() != current_revision {
        return Err(revision_changed(
            &resolved.table_name,
            contract.revision.get(),
            current_revision,
        ));
    }

    let staged_definition = sqlx::query!(
        r#"SELECT table_definition_id, import_revision
           FROM table_data_import_staged_tables
           WHERE import_id = $1 AND table_name = $2 FOR UPDATE"#,
        import_id,
        &resolved.table_name,
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load staged table definition: {error}"))
    })?;
    if let Some(staged_definition) = staged_definition {
        let (table_definition_id, import_revision) =
            (staged_definition.table_definition_id, staged_definition.import_revision);
        if table_definition_id != contract.table_id.get() {
            return Err(table_replaced(&resolved.table_name));
        }
        if import_revision != contract.revision.get() {
            return Err(revision_changed(
                &resolved.table_name,
                import_revision,
                current_revision,
            ));
        }
    } else {
        sqlx::query!(
            r#"INSERT INTO table_data_import_staged_tables
               (import_id, table_name, table_definition_id, import_revision)
               VALUES ($1, $2, $3, $4)"#,
            import_id,
            &resolved.table_name,
            contract.table_id.get(),
            contract.revision.get(),
        )
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to snapshot import table definition: {error}"
            ))
        })?;
    }

    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *transaction,
        resolved.table_definition_id,
        &[],
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load import column names: {error}"))
    })?;
    let mut column_names = crate::catalog::shared::row_data::ColumnNames::from_mappings(&mappings)?;
    let bindings = crate::capabilities::registry()
        .value_bindings(&mut *transaction, resolved.table_definition_id)
        .await?;
    bindings.add_input_names(&mut column_names)?;
    let import_bindings = bindings.import_bindings();
    let overridable = crate::tables_data::operations::value_overrides::targets(
        &mut *transaction, resolved.table_definition_id,
    ).await?;
    let staged_link_matches = super::link_matching::StagedLinkMatches::prepare(
        &mut *transaction,
        resolved.table_definition_id,
        &column_names,
        &rows,
    )
    .await?;
    let rows = rows
        .into_iter()
        .map(|mut row| {
            let reference_match =
                common::proto::kompress::tables_data::ImportReferenceMatch::try_from(
                    row.reference_match,
                )
                .map_err(|_| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-09801fb056e5")
                })?;
            if reference_match == common::proto::kompress::tables_data::ImportReferenceMatch::Id
                && !import_bindings.iter().any(|binding| binding.reference)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-9ebd4c8e4744",
                ));
            }
            let physical = crate::catalog::shared::row_data::PhysicalRow::from_public(
                row.data,
                &column_names,
                // Imported rows are created live, like posted rows.
                &[],
            )?;
            // Validate the instruction now, but keep it on the staged row for apply.
            let (values, mut modes) = crate::tables_data::operations::value_overrides::physical_write_cells(
                physical.clone(), &column_names,
            )?;
            crate::tables_data::operations::value_overrides::validate_modes(
                &mut modes, &values, &column_names, |name| overridable.get(name).copied(),
            )?;
            row.data = physical.into_inner();
            staged_link_matches.translate(&mut row)?;
            if import_bindings.iter().any(|binding| {
                row.link_matches
                    .iter()
                    .any(|link_match| link_match.link_column == binding.physical_name)
            }) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-5803dcd12c40",
                ));
            }
            Ok(row)
        })
        .enumerate()
        .map(|(row_index, row)| {
            row.map_err(|mut status| {
                if let Ok(value) = row_index.to_string().parse() {
                    status.metadata_mut().insert(
                        common::grpc_error::IMPORT_FAILED_ROW_INDEX_METADATA_KEY,
                        value,
                    );
                }
                status
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;

    let mut insert = QueryBuilder::<Postgres>::new(
        "INSERT INTO table_data_import_staged_rows (import_id, table_name, row_payload) ",
    );
    insert.push_values(rows, |mut values, row| {
        values
            .push_bind(import_id)
            .push_bind(&resolved.table_name)
            .push_bind(super::encode_row(&row));
    });
    insert
        .build()
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to stage import rows: {error}")))?;
    sqlx::query!("UPDATE table_data_imports SET updated_at = CURRENT_TIMESTAMP WHERE id = $1", import_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to update import session: {error}"))
        })?;
    let total = sqlx::query_scalar!(
        r#"SELECT COUNT(*)::BIGINT AS "count!" FROM table_data_import_staged_rows WHERE import_id = $1"#,
        import_id,
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to count staged rows: {error}")))?;
    transaction.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit staged import chunk: {error}"))
    })?;
    Ok((staged_rows, total))
}

pub(crate) async fn staged_tables_for_actor(
    pool: &PgPool,
    import_id: Uuid,
    actor_id: Uuid,
) -> Result<(String, Vec<String>, Option<i64>), Status> {
    let session = sqlx::query!(
        r#"SELECT profile_name, status AS "status: ImportStatus", inserted_rows
           FROM table_data_imports WHERE id = $1 AND actor_id = $2"#,
        import_id,
        actor_id,
    )
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load import session: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-8336a818d8a7"))?;
    let (profile_name, status, inserted_rows) =
        (session.profile_name, session.status, session.inserted_rows);
    if status == ImportStatus::Committed {
        return Ok((profile_name, Vec::new(), inserted_rows));
    }
    let tables = sqlx::query_scalar!(
        r#"SELECT staged.table_name
           FROM table_data_import_staged_tables staged
           JOIN table_data_imports import ON import.id = staged.import_id
           WHERE import.id = $1 AND import.actor_id = $2
           ORDER BY staged.table_name"#,
        import_id,
        actor_id,
    )
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load staged tables: {error}")))?;
    Ok((profile_name, tables, None))
}

/// Another table has taken the name the rows were prepared for. Its revision
/// can be the same number, so only the table is named.
pub(crate) fn table_replaced(table_name: &str) -> Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-template-e1c8b2142798",
        &[("v0", table_name.to_string())],
    )
}

pub(crate) fn revision_changed(
    table_name: &str,
    expected_revision: i64,
    current_revision: i64,
) -> Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-template-58649b943265",
        &[
            ("v0", format!("{}", table_name)),
            ("v1", format!("{}", expected_revision)),
            ("v2", format!("{}", current_revision)),
        ],
    )
}

pub(crate) async fn abort(pool: &PgPool, import_id: Uuid, actor_id: Uuid) -> Result<bool, Status> {
    let deleted = sqlx::query!(
        "DELETE FROM table_data_imports WHERE id = $1 AND actor_id = $2 AND status = 'staging'",
        import_id,
        actor_id,
    )
    .execute(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to abort import: {error}")))?
    .rows_affected();
    Ok(deleted == 1)
}
