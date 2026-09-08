pub(crate) fn declarations(
    profile: &str,
    control: &str,
) -> Vec<crate::catalog::table_spec::TableSpec> {
    crate::documents::tables::declarations(profile, control)
}
