// src/auth/rbac/objects.rs
//
// The object namespace: every place an object string is built, parsed, or
// checked for shape. Nothing else in the server should know the format.

/// Structural areas. Every one of these takes only the `MANAGE` action, and
/// grants on them exist exclusively in the base policy.
pub mod area {
    pub const PROFILE: &str = "struct:profile";
    pub const TABLE: &str = "struct:table";
    pub const SCRIPT: &str = "struct:script";
    pub const VALIDATION: &str = "struct:validation";
    pub const ROLE: &str = "struct:role";
    pub const USER: &str = "struct:user";
    pub const ACCOUNTING: &str = "struct:accounting";
    pub const ANALYTICS: &str = "struct:analytics";
    pub const BACKUP: &str = "struct:backup";
}

/// The only action structural areas accept.
pub const MANAGE: &str = "manage";

/// Actions on the data plane.
pub mod action {
    pub const READ: &str = "read";
    /// Withholds `read`. On a diagnostic object it restricts UUID lookup.
    pub const DENY_READ: &str = "deny_read";
    pub const DENY_INSERT: &str = "deny_insert";
    pub const DENY_UPDATE: &str = "deny_update";
    pub const DENY_DELETE: &str = "deny_delete";
    pub const DENY_EXPORT: &str = "deny_export";
    pub const DENY_IMPORT: &str = "deny_import";
    pub const INSERT: &str = "insert";
    pub const UPDATE: &str = "update";
    pub const DELETE: &str = "delete";
    pub const CREATE: &str = "create";
    pub const EDIT_OWN: &str = "edit_own";
    pub const DELETE_OWN: &str = "delete_own";
    /// Taking a whole table out as a file.
    pub const EXPORT: &str = "export";
    /// Loading a whole file's worth of rows in.
    pub const IMPORT: &str = "import";
}

pub const TEMPLATE_ACTIONS: [&str; 3] = [action::CREATE, action::EDIT_OWN, action::DELETE_OWN];

pub const DATA_ACTIONS: [&str; 6] = [
    action::READ,
    action::INSERT,
    action::UPDATE,
    action::DELETE,
    action::EXPORT,
    action::IMPORT,
];

/// Denials withhold the matching data action on an object even when a wider
/// grant, or a parent role, allows it. A table can therefore sit below its
/// profile default while new tables keep following that default.
pub const DENY_ACTIONS: [&str; 6] = [
    action::DENY_READ,
    action::DENY_INSERT,
    action::DENY_UPDATE,
    action::DENY_DELETE,
    action::DENY_EXPORT,
    action::DENY_IMPORT,
];

/// The denial that withholds `action`, if the action can be denied.
pub fn deny_of(action: &str) -> Option<&'static str> {
    match action {
        action::READ => Some(action::DENY_READ),
        action::INSERT => Some(action::DENY_INSERT),
        action::UPDATE => Some(action::DENY_UPDATE),
        action::DELETE => Some(action::DENY_DELETE),
        action::EXPORT => Some(action::DENY_EXPORT),
        action::IMPORT => Some(action::DENY_IMPORT),
        _ => None,
    }
}

/// Bulk transfer of whole tables, which is its own thing to hold rather than
/// something `read` and `insert` imply.
///
/// Reading one row at a time and downloading the table are the same rows, but
/// not the same act: the second is what leaves a copy of the dataset outside
/// the system. Loading a file in is the mirror of that, and it is the whole
/// authorization for the bulk endpoint -- `import` covers the rows it writes,
/// so a role that may import need not also hold `insert`, which stays what
/// creating a row by hand takes.
pub const TRANSFER_ACTIONS: [&str; 2] = [action::EXPORT, action::IMPORT];

/// Actions that write rows one at a time. A structural role may never hold one
/// of these (superadmin's `insert` carve-out aside; see
/// `guard::reject_structural_write`). Bulk transfer is not in the set: an
/// import is authorized as `import`, not as the inserts it performs.
pub const WRITE_ACTIONS: [&str; 3] = [action::INSERT, action::UPDATE, action::DELETE];

/// What a structural role may be handed. Looking at data (`read`), taking a
/// copy out (`export`), and loading a file in (`import`): filling a deployment
/// from a CSV is the system-shaping act superadmin already did, so admin can be
/// handed it too. The row actions are all absent, and `import` does not smuggle
/// one in -- it authorizes the bulk load itself and grants nothing on the
/// ordinary one-row path.
pub const STRUCTURAL_ACTIONS: [&str; 3] = [action::READ, action::EXPORT, action::IMPORT];

pub const ALL_DATA: &str = "data:*";
pub const ALL_JOURNALS: &str = "journal:*";
pub const ALL_EXCHANGE_RATES: &str = "exchange-rates:*";
/// Server diagnostics that may contain database and deployment details.
pub const INTERNAL_ERROR_DETAILS: &str = "diagnostics:internal-errors";

pub fn internal_error_object(reference_id: uuid::Uuid) -> String {
    format!("{INTERNAL_ERROR_DETAILS}/{reference_id}")
}

pub fn is_internal_error_object(object: &str) -> bool {
    object == INTERNAL_ERROR_DETAILS
        || object
            .strip_prefix("diagnostics:internal-errors/")
            .and_then(|reference| {
                uuid::Uuid::parse_str(reference)
                    .ok()
                    .map(|id| (reference, id))
            })
            .is_some_and(|(reference, id)| reference == id.to_string())
}

pub fn is_grantable_action(object: &str, action: &str) -> bool {
    if object.starts_with("templates:") {
        TEMPLATE_ACTIONS.contains(&action)
    } else if is_internal_error_object(object) {
        action == action::DENY_READ
    } else {
        DATA_ACTIONS.contains(&action) || DENY_ACTIONS.contains(&action)
    }
}

/// Exchange-rate conversion data is imported and written by the server alone, so its
/// objects only ever carry `read`.
pub const EXCHANGE_RATE_ACTIONS: [&str; 1] = [action::READ];

/// The permission object for one table. `root_table` must already be the family
/// root -- use [`resolve_table_object`](super::guard::resolve_table_object) when
/// starting from an arbitrary table.
pub fn table_object(profile: &str, root_table: &str) -> String {
    format!("data:{profile}/{root_table}")
}

pub fn profile_object(profile: &str) -> String {
    format!("data:{profile}/*")
}

pub fn journal_object(profile: &str) -> String {
    format!("journal:{profile}")
}

pub fn templates_object(profile: &str) -> String {
    format!("templates:{profile}")
}

/// Exchange-rate previews and conversion evidence for one profile. Separate from the
/// profile's tables so a role can hold one without the other.
pub fn exchange_rate_object(profile: &str) -> String {
    format!("exchange-rates:{profile}")
}

/// Whether an object names Exchange-rate conversion data.
pub fn is_exchange_rate_object(object: &str) -> bool {
    object == ALL_EXCHANGE_RATES || object.starts_with("exchange-rates:")
}

fn is_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn is_table_name(value: &str) -> bool {
    !value.is_empty()
        && value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '_' | '-'))
        && value
            .chars()
            .next()
            .is_some_and(|character| character.is_ascii_alphanumeric())
        && value
            .chars()
            .last()
            .is_some_and(|character| character.is_ascii_alphanumeric())
}

/// Whether an object string is one an admin is allowed to grant. Structural
/// areas are excluded on purpose. Diagnostic restrictions use the same role
/// grant store, scoped to all errors or an exact UUID.
pub fn is_grantable_object(object: &str) -> bool {
    if object == ALL_DATA
        || object == ALL_JOURNALS
        || object == ALL_EXCHANGE_RATES
        || is_internal_error_object(object)
    {
        return true;
    }
    if let Some(profile) = object.strip_prefix("templates:") {
        return is_identifier(profile) && profile != crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
    }
    if let Some(profile) = object.strip_prefix("journal:") {
        return is_identifier(profile);
    }
    if let Some(profile) = object.strip_prefix("exchange-rates:") {
        return is_identifier(profile);
    }
    let Some(rest) = object.strip_prefix("data:") else {
        return false;
    };
    let Some((profile, table)) = rest.split_once('/') else {
        return false;
    };
    is_identifier(profile) && (table == "*" || is_table_name(table))
}

/// The profile an object refers to, or `None` for the all-profiles wildcards.
pub fn object_profile(object: &str) -> Option<&str> {
    if object == ALL_DATA || object == ALL_JOURNALS || object == ALL_EXCHANGE_RATES {
        return None;
    }
    if let Some(profile) = object.strip_prefix("templates:") {
        return Some(profile);
    }
    if let Some(profile) = object.strip_prefix("journal:") {
        return Some(profile);
    }
    if let Some(profile) = object.strip_prefix("exchange-rates:") {
        return Some(profile);
    }
    let rest = object.strip_prefix("data:")?;
    rest.split_once('/').map(|(profile, _)| profile)
}

/// The table an object refers to, or `None` for wildcards and journals.
pub fn object_table(object: &str) -> Option<&str> {
    let rest = object.strip_prefix("data:")?;
    match rest.split_once('/') {
        Some((_, "*")) => None,
        Some((_, table)) => Some(table),
        None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_supported_objects_are_grantable() {
        assert!(is_grantable_object(ALL_DATA));
        assert!(is_grantable_object("data:acme/*"));
        assert!(is_grantable_object("data:acme/invoices"));
        assert!(is_grantable_object("data:global/*"));
        assert!(is_grantable_object("data:global/currencies"));
        assert!(is_grantable_object("journal:acme"));
        assert!(is_grantable_object(INTERNAL_ERROR_DETAILS));
        assert!(!is_grantable_object(area::BACKUP));
        assert!(!is_grantable_object("struct:table"));
        assert!(!is_grantable_object("*"));
        assert!(!is_grantable_object("data:Acme/invoices"));
        assert!(!is_grantable_object("data:acme"));
    }

    #[test]
    fn object_parts_are_extracted() {
        assert_eq!(object_profile("data:acme/invoices"), Some("acme"));
        assert_eq!(object_table("data:acme/invoices"), Some("invoices"));
        assert_eq!(object_table("data:acme/*"), None);
        assert_eq!(object_profile("journal:acme"), Some("acme"));
        assert_eq!(object_profile(ALL_DATA), None);
    }
}
