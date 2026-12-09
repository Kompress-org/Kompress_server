use common::alias::{MAX_ALIAS_BYTES, canonical_alias, has_disallowed_alias_characters};
use tonic::Status;

/// Validates any user-visible alias while preserving its entered spelling.
/// Domain-specific alias types may layer additional reserved-name rules on top.
pub(crate) fn validate_visible_alias(alias: &str, subject: &str) -> Result<String, Status> {
    if alias.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-771394918cac",
            &[("v0", format!("{}", subject))],
        ));
    }
    if alias != alias.trim() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-c5651b5ba5c6",
            &[("v0", format!("{}", subject))],
        ));
    }
    if alias.len() > MAX_ALIAS_BYTES {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-bdebc3889399",
            &[
                ("v0", format!("{}", subject)),
                ("v1", format!("{}", alias)),
                ("v2", format!("{}", MAX_ALIAS_BYTES)),
            ],
        ));
    }
    if has_disallowed_alias_characters(alias)
        || alias
            .chars()
            .any(|character| matches!(character, '\u{2028}' | '\u{2029}'))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-edb2bcfb575c",
            &[("v0", format!("{}", subject))],
        ));
    }
    if canonical_alias(alias).is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-7ecae90318a8",
            &[("v0", format!("{}", subject))],
        ));
    }

    Ok(alias.to_string())
}

pub(crate) async fn stage_column_presentation(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    // Move both unique values out of the public namespaces before assigning
    // the requested aliases and positions, so swaps are safe. A child reference
    // column keeps its name and only steps out of the way of the positions;
    // `child_references::place_staged_after_columns` puts back what the caller
    // does not place itself.
    sqlx::query!(
        r#"UPDATE table_definition_columns
           SET display_name = CASE WHEN child_link_column_id IS NULL
                   THEN CHR(1) || 'KOMPRESS_PRESENTATION_' || id::text ELSE display_name END,
               canonical_display_name = CASE WHEN child_link_column_id IS NULL
                   THEN CHR(1) || 'KOMPRESS_PRESENTATION_' || id::text ELSE canonical_display_name END,
               ordinal = -ordinal
           WHERE table_definition_id = $1"#,
        table_id,
    )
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
