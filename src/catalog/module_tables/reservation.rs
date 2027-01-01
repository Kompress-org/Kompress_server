/// Who keeps a user's table from taking the name of a module's table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reservation {
    /// The server, wherever a user names a table.
    Reserved,
    /// The module, in its own words, when a user creates or renames a table.
    /// Everywhere else the table can be named like a table of the user.
    ByModule,
    /// Nobody. A table of a user can already have the name, and it keeps it.
    Free,
}

/// Storage in the control schema that no catalog lists, but whose name a table
/// of a user must not take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PrivateTable {
    pub(crate) relation: &'static str,
    pub(crate) reservation: Reservation,
}
