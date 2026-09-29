use std::collections::HashMap;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProfileCopyPhase {
    ProfileCreated,
    BeforeTables,
    TablesCreated,
    AfterTables,
    AfterScripts,
}

pub(crate) struct ProfileCopyContext<'a> {
    pub source_schema_id: i64,
    pub target_schema_id: i64,
    pub target_profile_name: &'a str,
    pub source_table_ids: &'a [i64],
    pub table_id_map: &'a HashMap<i64, i64>,
}
