use common::alias::{MAX_ALIAS_BYTES, canonical_alias, has_disallowed_alias_characters};
use tonic::Status;

/// Validates any user-visible alias while preserving its entered spelling.
/// Domain-specific alias types may layer additional reserved-name rules on top.
pub(crate) fn validate_visible_alias(alias: &str, subject: &str) -> Result<String, Status> {
    if alias.is_empty() {
        return Err(Status::invalid_argument(format!("{subject} cannot be empty")));
    }
    if alias != alias.trim() {
        return Err(Status::invalid_argument(format!(
            "{subject} cannot have leading or trailing whitespace"
        )));
    }
    if alias.len() > MAX_ALIAS_BYTES {
        return Err(Status::invalid_argument(format!(
            "{subject} '{}' exceeds the {} UTF-8 byte limit.",
            alias, MAX_ALIAS_BYTES
        )));
    }
    if has_disallowed_alias_characters(alias)
        || alias
            .chars()
            .any(|character| matches!(character, '\u{2028}' | '\u{2029}'))
    {
        return Err(Status::invalid_argument(format!(
            "{subject} cannot contain control characters"
        )));
    }
    if canonical_alias(alias).is_empty() {
        return Err(Status::invalid_argument(format!(
            "{subject} must contain a letter, number, punctuation mark, or non-emoji symbol"
        )));
    }

    Ok(alias.to_string())
}

pub(crate) async fn stage_column_presentation(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    // Move both unique values out of the public namespaces before assigning
    // the requested aliases and positions, so swaps are safe.
    sqlx::query(
        r#"UPDATE table_definition_columns
           SET display_name = CHR(1) || 'KOMP_AC_PRESENTATION_' || id::text,
               canonical_display_name = CHR(1) || 'KOMP_AC_PRESENTATION_' || id::text,
               ordinal = -ordinal
           WHERE table_definition_id = $1"#,
    )
    .bind(table_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to stage column presentation: {error}"))
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::validate_visible_alias;

    #[test]
    fn generic_aliases_preserve_localized_spelling() {
        assert_eq!(
            validate_visible_alias("Má dať (MD)", "Option alias").unwrap(),
            "Má dať (MD)"
        );
    }

    #[test]
    fn generic_aliases_reject_whitespace_only_and_edge_whitespace() {
        assert!(validate_visible_alias("   ", "Option alias").is_err());
        assert!(validate_visible_alias(" Dal", "Option alias").is_err());
    }
}
