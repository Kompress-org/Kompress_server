use crate::column_types::money as amounts;
use jiff_sqlx::ToSqlx;
use std::collections::HashMap;

use common::proto::komp_ac::bank_reconciliation as api;
use prost::Message;
use sqlx::{PgConnection, Row};
use tonic::Status;
use uuid::Uuid;

use super::{bindings, camt, model, storage};
use crate::column_types::money::format_decimal;

pub(super) fn fingerprint(entry: &api::Entry) -> String {
    let mut stable = entry.clone();
    stable.id.clear();
    stable.payment_state = 0;
    stable.invoice_state = 0;
    stable.ledger_state = 0;
    if let Ok(amount) = amounts::read_money_proto(stable.amount.as_ref()) {
        let mut value = common::iso_money::money_to_proto(&amount);
        value.amount = format_decimal(&amount.amount().normalize());
        stable.amount = Some(value);
    }
    crate::digest::sha256_hex(&stable.encode_to_vec())
}

fn weak_fingerprint(entry: &api::Entry) -> String {
    let value = entry.amount.as_ref();
    let amount = amounts::read_money_proto(value)
        .map(|amount| format_decimal(&amount.amount().normalize()))
        .unwrap_or_else(|_| value.map(|value| value.amount.clone()).unwrap_or_default());
    let currency = value.map(|value| value.currency.as_str()).unwrap_or_default();
    crate::digest::sha256_hex(
        &serde_json::to_vec(&[
            entry.booking_date.as_str(),
            &amount,
            currency,
            &entry.reference,
            &entry.counterparty_iban,
        ])
        .unwrap_or_default(),
    )
}

enum DuplicateTarget {
    Separate,
    Stored(i64),
    Staged(String, u32),
}

async fn validate(
    connection: &mut PgConnection,
    schema: i64,
    binding: &api::Binding,
    statements: &mut [api::PreviewStatement],
) -> Result<(), Status> {
    let id = model::id(&binding.id)?;
    let rows = sqlx::query("SELECT id, bank_reference, fingerprint, entry FROM bank_entries WHERE schema_id = $1 AND binding_id = $2 ORDER BY id")
        .bind(schema).bind(id).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut references = HashMap::new();
    let mut weak = HashMap::new();
    for row in rows {
        let entry: api::Entry = storage::decode(
            &row.try_get::<Vec<u8>, _>("entry")
                .map_err(crate::error::internal)?,
        )?;
        let record_id = row
            .try_get::<i64, _>("id")
            .map_err(crate::error::internal)?
            .to_string();
        let reference: Option<String> = row
            .try_get("bank_reference")
            .map_err(crate::error::internal)?;
        if let Some(reference) = reference {
            references.insert(reference, (fingerprint(&entry), record_id.clone()));
        }
        weak.insert(weak_fingerprint(&entry), record_id);
    }
    let mut statement_refs = std::collections::HashSet::new();
    let mut staged_weak = HashMap::<String, (String, u32)>::new();
    let mut periods = Vec::<(String, String)>::new();
    for preview in statements {
        preview
            .issues
            .retain(|issue| issue.kind == api::IssueKind::IncompleteCoverage as i32);
        let statement = preview
            .statement
            .as_ref()
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-907f04da2873"))?;
        if statement.iban != binding.iban || statement.currency != binding.currency {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-19ccf335814a",
            ));
        }
        if !statement_refs.insert(statement.bank_reference.clone()) {
            preview.issues.push(model::issue(
                api::IssueKind::DuplicateStatement,
                crate::i18n::text("server-748be65fd9c5"),
                true,
            ));
        }
        let existing: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM bank_statements WHERE schema_id = $1 AND binding_id = $2 AND bank_reference = $3)")
            .bind(schema).bind(id).bind(&statement.bank_reference).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        if existing {
            preview.issues.push(model::issue(
                api::IssueKind::DuplicateStatement,
                crate::i18n::text("server-3685aac8589b"),
                true,
            ));
        }
        let overlap: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM bank_statements WHERE schema_id = $1 AND binding_id = $2 AND from_date <= $3 AND to_date >= $4)")
            .bind(schema).bind(id).bind(model::date(&statement.to_date)?.to_sqlx()).bind(model::date(&statement.from_date)?.to_sqlx()).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        let staged_overlap = periods
            .iter()
            .any(|(from, to)| from <= &statement.to_date && to >= &statement.from_date);
        if overlap || staged_overlap {
            preview.issues.push(model::issue(
                api::IssueKind::Overlap,
                crate::i18n::text("server-367325437cc3"),
                false,
            ));
        }
        periods.push((statement.from_date.clone(), statement.to_date.clone()));
        let mut within_statement = std::collections::HashSet::new();
        for (ordinal, entry) in preview.entries.iter().enumerate() {
            let current = fingerprint(entry);
            if !entry.bank_reference.is_empty() {
                if !within_statement.insert(entry.bank_reference.clone()) {
                    preview.issues.push(model::issue(
                        api::IssueKind::ReferenceConflict,
                        crate::i18n::text("server-12fb146f1141"),
                        true,
                    ));
                }
                if let Some((previous, record_id)) = references.get(&entry.bank_reference) {
                    if previous != &current {
                        preview.issues.push(api::Issue {
                            entry_id: ordinal.to_string(),
                            record_id: record_id.clone(),
                            ..model::issue(
                                api::IssueKind::ReferenceConflict,
                                crate::i18n::text("server-0d0a5d6f75a0"),
                                true,
                            )
                        });
                    }
                } else {
                    references.insert(entry.bank_reference.clone(), (current, String::new()));
                }
            } else if let Some(record_id) = weak.get(&weak_fingerprint(entry)) {
                preview.issues.push(api::Issue {
                    entry_id: ordinal.to_string(),
                    record_id: record_id.clone(),
                    ..model::issue(
                        api::IssueKind::PossibleDuplicate,
                        crate::i18n::text("server-24d5e4491f4d"),
                        true,
                    )
                });
            } else if let Some((reference, index)) = staged_weak.get(&weak_fingerprint(entry)) {
                preview.issues.push(api::Issue {
                    entry_id: ordinal.to_string(),
                    duplicate_statement_reference: reference.clone(),
                    duplicate_entry_index: *index,
                    ..model::issue(
                        api::IssueKind::PossibleDuplicate,
                        crate::i18n::text("server-6819efcaf02e"),
                        true,
                    )
                });
            }
        }
        for (index, entry) in preview.entries.iter().enumerate() {
            staged_weak
                .entry(weak_fingerprint(entry))
                .or_insert((statement.bank_reference.clone(), index as u32));
        }
    }
    Ok(())
}

pub(super) async fn preview(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    input: api::PreviewImportRequest,
) -> Result<api::ImportPreview, Status> {
    if api::ImportFormat::try_from(input.format) != Ok(api::ImportFormat::Camt053) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-82cb91361bab",
        ));
    }
    if input.filename.trim().is_empty()
        || input.filename.len() > 255
        || input.filename.chars().any(char::is_control)
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-97906f365630",
        ));
    }
    let mut statements = camt::parse(&input.contents)?;
    let binding_id = if input.binding_id.is_empty() {
        let statement = statements
            .first()
            .and_then(|preview| preview.statement.as_ref())
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-b2e2a02d5a83")
            })?;
        let id: Option<i64> = sqlx::query_scalar(
            "SELECT binding_id FROM bank_binding_accounts WHERE schema_id = $1 AND iban = $2 AND currency = $3",
        )
        .bind(schema)
        .bind(&statement.iban)
        .bind(&statement.currency)
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        id.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-fd47dfaed516")
        })?
        .to_string()
    } else {
        input.binding_id.clone()
    };
    let binding = storage::binding(connection, schema, &binding_id).await?;
    bindings::authorize(connection, schema, role, &binding).await?;
    storage::lock(connection, schema).await?;
    let hash = crate::digest::sha256_hex(&input.contents);
    let old = sqlx::query("SELECT id, committed, token, actor FROM bank_imports
        WHERE schema_id = $1 AND binding_id = $2 AND sha256 = $3 AND (committed = TRUE OR actor = $4)
        ORDER BY committed DESC LIMIT 1")
        .bind(schema).bind(model::id(&binding.id)?).bind(&hash).bind(actor).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
    if let Some(old) = &old {
        if old
            .try_get::<bool, _>("committed")
            .map_err(crate::error::internal)?
        {
            return Ok(api::ImportPreview {
                file_sha256: hash,
                binding_id: binding.id.clone(),
                existing_import_id: old
                    .try_get::<i64, _>("id")
                    .map_err(crate::error::internal)?
                    .to_string(),
                issues: vec![model::issue(
                    api::IssueKind::DuplicateFile,
                    crate::i18n::text("server-048e7acf43d4"),
                    true,
                )],
                ..Default::default()
            });
        }
    }
    validate(connection, schema, &binding, &mut statements).await?;
    for preview in &mut statements {
        if let Some(statement) = &mut preview.statement {
            statement.binding_id = binding.id.clone();
            statement.filename = input.filename.clone();
        }
    }
    let token = old
        .map(|row| {
            row.try_get::<Uuid, _>("token")
                .map_err(crate::error::internal)
        })
        .transpose()?
        .unwrap_or_else(Uuid::new_v4);
    let preview = api::ImportPreview {
        token: token.to_string(),
        file_sha256: hash.clone(),
        can_commit: statements
            .iter()
            .all(|statement| statement.issues.iter().all(|issue| !issue.blocking)),
        statements,
        issues: Vec::new(),
        binding_id: binding.id.clone(),
        existing_import_id: String::new(),
    };
    sqlx::query("INSERT INTO bank_imports (schema_id, binding_id, binding_revision, token, actor, filename, sha256, contents, preview)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                 ON CONFLICT (schema_id, binding_id, sha256, actor) WHERE NOT committed
                 DO UPDATE SET binding_revision = EXCLUDED.binding_revision, preview = EXCLUDED.preview, filename = EXCLUDED.filename")
        .bind(schema).bind(model::id(&binding.id)?).bind(model::id(&binding.revision)?).bind(token).bind(actor).bind(&input.filename).bind(hash).bind(input.contents).bind(preview.encode_to_vec())
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(preview)
}

pub(super) async fn commit(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    token: &str,
    decisions: &[api::DuplicateDecision],
) -> Result<api::ImportResult, Status> {
    let token = Uuid::parse_str(token)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-3d631ee5969f"))?;
    storage::lock(connection, schema).await?;
    let row = sqlx::query("SELECT id, binding_id, binding_revision, committed, preview FROM bank_imports WHERE schema_id = $1 AND token = $2 AND actor = $3 FOR UPDATE")
        .bind(schema).bind(token).bind(actor).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-47f459b19305"))?;
    let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
    let binding_id: i64 = row.try_get("binding_id").map_err(crate::error::internal)?;
    let binding = storage::binding(connection, schema, &binding_id.to_string()).await?;
    bindings::authorize(connection, schema, role, &binding).await?;
    if row
        .try_get::<bool, _>("committed")
        .map_err(crate::error::internal)?
    {
        let ids: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM bank_statements WHERE schema_id = $1 AND import_id = $2 ORDER BY id",
        )
        .bind(schema)
        .bind(id)
        .fetch_all(connection)
        .await
        .map_err(crate::error::internal)?;
        return Ok(api::ImportResult {
            import_id: id.to_string(),
            statement_ids: ids.into_iter().map(|id| id.to_string()).collect(),
        });
    }
    if row
        .try_get::<i64, _>("binding_revision")
        .map_err(crate::error::internal)?
        != model::id(&binding.revision)?
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-ad05d1d1cb01",
        ));
    }
    let mut preview: api::ImportPreview = storage::decode(
        &row.try_get::<Vec<u8>, _>("preview")
            .map_err(crate::error::internal)?,
    )?;
    validate(connection, schema, &binding, &mut preview.statements).await?;
    let mut staged_candidates = HashMap::new();
    let mut statement_order = HashMap::new();
    for (position, preview) in preview.statements.iter().enumerate() {
        let reference = &preview
            .statement
            .as_ref()
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-907f04da2873"))?
            .bank_reference;
        statement_order.insert(reference.clone(), position);
        for (index, entry) in preview.entries.iter().enumerate() {
            staged_candidates.insert(
                (reference.clone(), index as u32),
                (position, weak_fingerprint(entry)),
            );
        }
    }
    let mut resolved = HashMap::new();
    for decision in decisions {
        let choice = api::DuplicateChoice::try_from(decision.choice).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-de88fb1674eb")
        })?;
        if choice == api::DuplicateChoice::Unspecified
            || decision.reason.trim().is_empty()
            || decision.reason.len() > 2000
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f5664c664b7c",
            ));
        }
        let statement = preview
            .statements
            .iter_mut()
            .find(|preview| {
                preview.statement.as_ref().is_some_and(|statement| {
                    statement.bank_reference == decision.statement_reference
                })
            })
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-7ba0626d2cba")
            })?;
        let entry = statement
            .entries
            .get(decision.entry_index as usize)
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-d27f99656377")
            })?;
        let mut found = false;
        for issue in &mut statement.issues {
            if issue.kind == api::IssueKind::PossibleDuplicate as i32
                && issue.entry_id == decision.entry_index.to_string()
            {
                found = true;
                issue.blocking = false;
            }
        }
        if !found {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-b709021e5173",
            ));
        }
        let existing = if choice == api::DuplicateChoice::Existing {
            if !decision.existing_statement_reference.is_empty() {
                if !decision.existing_entry_id.is_empty() {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-c1f15b45e986",
                    ));
                }
                let (position, fingerprint) = staged_candidates
                    .get(&(
                        decision.existing_statement_reference.clone(),
                        decision.existing_entry_index,
                    ))
                    .ok_or_else(|| {
                        crate::i18n::status(tonic::Code::InvalidArgument, "server-f9414fbfcbc6")
                    })?;
                if *position
                    >= *statement_order
                        .get(&decision.statement_reference)
                        .ok_or_else(|| {
                            crate::i18n::status(tonic::Code::DataLoss, "server-181c25f351b9")
                        })?
                    || fingerprint != &weak_fingerprint(entry)
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-ddd96b35b3b9",
                    ));
                }
                DuplicateTarget::Staged(
                    decision.existing_statement_reference.clone(),
                    decision.existing_entry_index,
                )
            } else {
                let (owner, existing) =
                    storage::entry(connection, schema, &decision.existing_entry_id).await?;
                if owner != binding_id
                    || weak_fingerprint(&existing) != weak_fingerprint(entry)
                    || decision.existing_entry_index != 0
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-ecef807eb89f",
                    ));
                }
                DuplicateTarget::Stored(model::id(&decision.existing_entry_id)?)
            }
        } else {
            if !decision.existing_entry_id.is_empty()
                || !decision.existing_statement_reference.is_empty()
                || decision.existing_entry_index != 0
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-a10d027eac8b",
                ));
            }
            DuplicateTarget::Separate
        };
        if resolved
            .insert(
                (decision.statement_reference.clone(), decision.entry_index),
                existing,
            )
            .is_some()
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-186cc8e3a41c",
            ));
        }
    }
    if preview
        .statements
        .iter()
        .any(|statement| statement.issues.iter().any(|issue| issue.blocking))
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-95ef477f2d3c",
        ));
    }
    let imported_at = storage::timestamp(connection).await?;
    let mut ids = Vec::new();
    let mut inserted_entries = HashMap::new();
    for mut preview in preview.statements {
        let mut statement = preview
            .statement
            .take()
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-907f04da2873"))?;
        statement.import_id = id.to_string();
        statement.imported_at = imported_at.clone();
        let statement_id: i64 = sqlx::query_scalar("INSERT INTO bank_statements (schema_id, binding_id, import_id, bank_reference, from_date, to_date, statement, issues)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id")
            .bind(schema).bind(binding_id).bind(id).bind(&statement.bank_reference).bind(model::date(&statement.from_date)?.to_sqlx()).bind(model::date(&statement.to_date)?.to_sqlx()).bind(statement.encode_to_vec())
            .bind(api::ImportPreview { issues: preview.issues, ..Default::default() }.encode_to_vec())
            .fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        statement.id = statement_id.to_string();
        sqlx::query("UPDATE bank_statements SET statement = $2 WHERE id = $1 AND schema_id = $3")
            .bind(statement_id)
            .bind(statement.encode_to_vec())
            .bind(schema)
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        let mut selected_entries = std::collections::HashSet::new();
        for (ordinal, entry) in preview.entries.into_iter().enumerate() {
            let bank_reference =
                (!entry.bank_reference.is_empty()).then_some(entry.bank_reference.as_str());
            let by_reference: Option<i64> = sqlx::query_scalar("SELECT id FROM bank_entries WHERE schema_id = $1 AND binding_id = $2 AND bank_reference = $3")
                .bind(schema).bind(binding_id).bind(bank_reference).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
            let existing = match resolved.get(&(statement.bank_reference.clone(), ordinal as u32)) {
                Some(DuplicateTarget::Stored(id)) => Some(*id),
                Some(DuplicateTarget::Staged(reference, index)) => Some(
                    *inserted_entries
                        .get(&(reference.clone(), *index))
                        .ok_or_else(|| {
                            crate::i18n::status(tonic::Code::DataLoss, "server-15d6c88d8ea2")
                        })?,
                ),
                Some(DuplicateTarget::Separate) | None => by_reference,
            };
            let entry_id = if let Some(id) = existing {
                id
            } else {
                sqlx::query_scalar::<_, i64>("INSERT INTO bank_entries (schema_id, binding_id, bank_reference, fingerprint, entry) VALUES ($1, $2, $3, $4, $5) RETURNING id")
                    .bind(schema).bind(binding_id).bind(bank_reference).bind(fingerprint(&entry)).bind(entry.encode_to_vec()).fetch_one(&mut *connection).await.map_err(crate::error::internal)?
            };
            if !selected_entries.insert(entry_id) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-1771f18441ee",
                ));
            }
            inserted_entries.insert((statement.bank_reference.clone(), ordinal as u32), entry_id);
            sqlx::query("INSERT INTO bank_statement_entries (statement_id, entry_id, ordinal) VALUES ($1, $2, $3)")
                .bind(statement_id).bind(entry_id).bind(ordinal as i32).execute(&mut *connection).await.map_err(crate::error::internal)?;
        }
        ids.push(statement_id.to_string());
    }
    sqlx::query("UPDATE bank_imports SET committed = TRUE, committed_at = CURRENT_TIMESTAMP WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(id).execute(&mut *connection).await.map_err(crate::error::internal)?;
    let result = api::ImportResult {
        import_id: id.to_string(),
        statement_ids: ids,
    };
    for decision in decisions {
        storage::audit(
            connection,
            schema,
            binding_id,
            None,
            None,
            actor,
            storage::AuditAction::DuplicateResolved,
            &decision.reason,
            &decision.encode_to_vec(),
        )
        .await?;
    }
    storage::audit(
        connection,
        schema,
        binding_id,
        None,
        None,
        actor,
        storage::AuditAction::Imported,
        "",
        &result.encode_to_vec(),
    )
    .await?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_identity_ignores_amount_scale_and_local_review_state() {
        let mut entry = api::Entry {
            booking_date: "2026-09-27".into(),
            amount: Some(common::proto::komp_ac::common::Money { amount: "12.50".into(), currency: "EUR".into() }),
            reference: "000123".into(),
            bank_reference: "BANK-1".into(),
            ..Default::default()
        };
        let original = fingerprint(&entry);
        let weak = weak_fingerprint(&entry);
        entry.id = "42".into();
        entry.invoice_state = api::EntryState::Matched as i32;
        entry.amount.as_mut().unwrap().amount = "12.500".into();
        assert_eq!(original, fingerprint(&entry));
        assert_eq!(weak, weak_fingerprint(&entry));
        entry.reference = "123".into();
        assert_ne!(original, fingerprint(&entry));
        assert_ne!(weak, weak_fingerprint(&entry));
    }
}
