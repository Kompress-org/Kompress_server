// src/auth/logic/rbac.rs
//
// Casbin-backed authorization, split into two planes that no single user can
// span, because a user holds exactly one role and a role belongs to exactly
// one plane:
//
//   structural plane   superadmin and admin. They design the system: profiles,
//                      table definitions, scripts, validations, roles and user
//                      assignments. They can never write row data -- that is a
//                      Rust-level invariant, not a policy row, so no amount of
//                      grant editing can produce a structural role that posts
//                      data. superadmin additionally reads all data and owns
//                      backups (a dump is every row, so admin cannot take one).
//
//   data plane         guest, accountant and every role an admin creates. All
//                      of their grants live in `role_permissions` and are
//                      edited at runtime.
//
// Objects are strings in one of these shapes:
//
//   struct:<area>              a structural area, granted only from Rust below
//   data:<profile>/<table>     one root table and its whole template family
//   data:<profile>/*           every table in a profile, including future ones
//   data:*                     every table everywhere
//   journal:<profile>          the accounting journal of one profile
//   journal:*                  every profile's journal
//   ecb:<profile>              ECB conversion previews and evidence, one profile
//   ecb:*                      ECB conversion data everywhere
//
// `keyMatch` gives the wildcards their meaning, so a grant on `data:acme/*`
// automatically covers a table defined in `acme` tomorrow.

use casbin::{CoreApi, DefaultModel, Enforcer, MemoryAdapter, MgmtApi};
use sqlx::PgPool;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use tonic::{Request, Status};

use crate::auth::logic::jwt::Claims;
use crate::auth::models::AuthError;

/// The model: subjects are roles, objects are the strings described above,
/// actions are verbs. Objects match by prefix so `*` works; actions match
/// exactly so a grant can never widen by accident.
const MODEL: &str = r#"
[request_definition]
r = sub, obj, act

[policy_definition]
p = sub, obj, act

[role_definition]
g = _, _

[policy_effect]
e = some(where (p.eft == allow))

[matchers]
m = g(r.sub, p.sub) && keyMatch(r.obj, p.obj) && r.act == p.act
"#;

// ---------------------------------------------------------------------------
// Roles
// ---------------------------------------------------------------------------

pub const SUPERADMIN: &str = "superadmin";
pub const ADMIN: &str = "admin";
pub const GUEST: &str = "guest";

/// The only structural roles that will ever exist. Roles created at runtime are
/// always data roles, which is what keeps the two planes from mixing.
pub const STRUCTURAL_ROLES: [&str; 2] = [SUPERADMIN, ADMIN];

/// Roles that cannot be renamed, deleted, or reparented through the API.
pub const BUILT_IN_ROLES: [&str; 3] = [SUPERADMIN, ADMIN, GUEST];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoleKind {
    Structural,
    Data,
}

impl RoleKind {
    pub fn as_str(self) -> &'static str {
        match self {
            RoleKind::Structural => "structural",
            RoleKind::Data => "data",
        }
    }

    pub fn parse(value: &str) -> Result<Self, AuthError> {
        match value {
            "structural" => Ok(RoleKind::Structural),
            "data" => Ok(RoleKind::Data),
            other => Err(AuthError::ConfigError(format!("Unknown role kind '{other}'"))),
        }
    }
}

pub fn is_structural(role: &str) -> bool {
    STRUCTURAL_ROLES.contains(&role)
}

pub fn kind_of(role: &str) -> RoleKind {
    if is_structural(role) {
        RoleKind::Structural
    } else {
        RoleKind::Data
    }
}

/// Authority ranking, used for every "may X administer Y" question. superadmin
/// outranks admin, admin outranks every data role, and no role outranks itself
/// -- so superadmin is never editable and an admin can never mint another admin.
pub fn rank(role: &str) -> u8 {
    match role {
        SUPERADMIN => 3,
        ADMIN => 2,
        _ => 1,
    }
}

/// Strictly greater rank: the single rule behind editing roles, editing grants,
/// and assigning roles to users.
pub fn outranks(actor: &str, target: &str) -> bool {
    rank(actor) > rank(target)
}

// ---------------------------------------------------------------------------
// Objects and actions
// ---------------------------------------------------------------------------

/// Structural areas. Every one of these takes only the `MANAGE` action, and
/// grants on them exist exclusively in [`base_policies`].
pub mod area {
    pub const PROFILE: &str = "struct:profile";
    pub const TABLE: &str = "struct:table";
    pub const SCRIPT: &str = "struct:script";
    pub const VALIDATION: &str = "struct:validation";
    pub const ROLE: &str = "struct:role";
    pub const USER: &str = "struct:user";
    pub const ACCOUNTING: &str = "struct:accounting";
    pub const BACKUP: &str = "struct:backup";
}

/// The only action structural areas accept.
pub const MANAGE: &str = "manage";

/// Actions on the data plane.
pub mod action {
    pub const READ: &str = "read";
    pub const INSERT: &str = "insert";
    pub const UPDATE: &str = "update";
    pub const DELETE: &str = "delete";
}

pub const DATA_ACTIONS: [&str; 4] = [
    action::READ,
    action::INSERT,
    action::UPDATE,
    action::DELETE,
];

/// Actions that write. A structural role may never hold one of these.
pub const WRITE_ACTIONS: [&str; 3] = [action::INSERT, action::UPDATE, action::DELETE];

pub const ALL_DATA: &str = "data:*";
pub const ALL_JOURNALS: &str = "journal:*";
pub const ALL_ECB: &str = "ecb:*";

/// ECB conversion data is imported and written by the server alone, so its
/// objects only ever carry `read`.
pub const ECB_ACTIONS: [&str; 1] = [action::READ];

/// The permission object for one table. `root_table` must already be the family
/// root -- use [`resolve_table_object`] when starting from an arbitrary table.
pub fn table_object(profile: &str, root_table: &str) -> String {
    format!("data:{profile}/{root_table}")
}

pub fn profile_object(profile: &str) -> String {
    format!("data:{profile}/*")
}

pub fn journal_object(profile: &str) -> String {
    format!("journal:{profile}")
}

/// ECB previews and conversion evidence for one profile. Separate from the
/// profile's tables so a role can hold one without the other.
pub fn ecb_object(profile: &str) -> String {
    format!("ecb:{profile}")
}

/// Whether an object names ECB conversion data.
pub fn is_ecb_object(object: &str) -> bool {
    object == ALL_ECB || object.starts_with("ecb:")
}

// ---------------------------------------------------------------------------
// The built-in policy
// ---------------------------------------------------------------------------

/// Structural areas an admin manages. Backup is deliberately absent: it would
/// hand admin every row in the database, and admin does not read data.
const ADMIN_AREAS: [&str; 7] = [
    area::PROFILE,
    area::TABLE,
    area::SCRIPT,
    area::VALIDATION,
    area::ROLE,
    area::USER,
    area::ACCOUNTING,
];

/// superadmin inherits everything admin holds, then adds backups and read
/// access to all data.
fn base_grouping() -> Vec<Vec<String>> {
    vec![vec![SUPERADMIN.to_string(), ADMIN.to_string()]]
}

fn base_policies() -> Vec<Vec<String>> {
    let mut policies: Vec<Vec<String>> = ADMIN_AREAS
        .iter()
        .map(|a| vec![ADMIN.to_string(), (*a).to_string(), MANAGE.to_string()])
        .collect();

    policies.push(vec![
        SUPERADMIN.to_string(),
        area::BACKUP.to_string(),
        MANAGE.to_string(),
    ]);
    policies.push(vec![
        SUPERADMIN.to_string(),
        ALL_DATA.to_string(),
        action::READ.to_string(),
    ]);
    policies.push(vec![
        SUPERADMIN.to_string(),
        ALL_JOURNALS.to_string(),
        action::READ.to_string(),
    ]);
    policies.push(vec![
        SUPERADMIN.to_string(),
        ALL_ECB.to_string(),
        action::READ.to_string(),
    ]);

    policies
}

// ---------------------------------------------------------------------------
// Enforcer state
// ---------------------------------------------------------------------------

/// The enforcer plus the rules it was built from. Keeping our own copy of the
/// rules lets us answer "everything this role can do" without a mutable
/// borrow of the enforcer, so the hot path stays a shared read.
struct Policy {
    enforcer: Enforcer,
    /// (role, object, action)
    policies: Vec<Vec<String>>,
    /// (role, inherits_from)
    grouping: Vec<Vec<String>>,
}

static ENFORCER: OnceLock<RwLock<Arc<Policy>>> = OnceLock::new();
static POLICY_VERSION: AtomicI64 = AtomicI64::new(0);

/// The version every freshly minted token is stamped with. Any change to roles
/// or grants bumps it, which invalidates every token issued before the change.
pub fn policy_version() -> i64 {
    POLICY_VERSION.load(Ordering::SeqCst)
}

#[derive(sqlx::FromRow)]
struct StoredRoleRow {
    name: String,
    kind: String,
    parent: Option<String>,
}

#[derive(sqlx::FromRow)]
struct StoredGrantRow {
    role: String,
    object: String,
    action: String,
}

/// Builds an enforcer from the Rust base policy plus every stored data grant.
/// Rebuilding wholesale rather than patching incrementally means the in-memory
/// policy can never drift from the database.
async fn build(pool: &PgPool) -> Result<Policy, AuthError> {
    let model = DefaultModel::from_str(MODEL)
        .await
        .map_err(|e| AuthError::ConfigError(format!("RBAC model error: {e}")))?;
    let mut enforcer = Enforcer::new(model, MemoryAdapter::default())
        .await
        .map_err(|e| AuthError::ConfigError(format!("RBAC enforcer error: {e}")))?;

    let mut grouping = base_grouping();
    let mut policies = base_policies();

    let roles = sqlx::query_as::<_, StoredRoleRow>("SELECT name, kind, parent FROM roles")
        .fetch_all(pool)
        .await
        .map_err(|e| AuthError::DatabaseError(e.to_string()))?;

    for role in &roles {
        let Some(parent) = role.parent.as_deref() else {
            continue;
        };
        // Inheritance may never cross planes; a data role inheriting a
        // structural one would smuggle system permissions onto the data plane.
        if RoleKind::parse(&role.kind)? != kind_of(parent) {
            tracing::warn!(
                role = role.name,
                parent,
                "ignoring role inheritance across planes"
            );
            continue;
        }
        if is_structural(&role.name) {
            // Structural inheritance is fixed in base_grouping.
            continue;
        }
        grouping.push(vec![role.name.clone(), parent.to_string()]);
    }

    let grants =
        sqlx::query_as::<_, StoredGrantRow>("SELECT role, object, action FROM role_permissions")
            .fetch_all(pool)
            .await
            .map_err(|e| AuthError::DatabaseError(e.to_string()))?;

    for grant in grants {
        // Defence in depth: the grant API rejects these, and so does loading,
        // so a row written directly to the database still cannot break the
        // "structural roles never write data" invariant.
        if !is_grantable_object(&grant.object) || !DATA_ACTIONS.contains(&grant.action.as_str()) {
            tracing::warn!(
                role = grant.role,
                object = grant.object,
                action = grant.action,
                "ignoring stored grant with an object or action outside the data plane"
            );
            continue;
        }
        if is_structural(&grant.role) && grant.action != action::READ {
            tracing::warn!(
                role = grant.role,
                action = grant.action,
                "ignoring write grant on a structural role"
            );
            continue;
        }
        policies.push(vec![grant.role, grant.object, grant.action]);
    }

    if !grouping.is_empty() {
        enforcer
            .add_grouping_policies(grouping.clone())
            .await
            .map_err(|e| AuthError::ConfigError(format!("RBAC grouping policy error: {e}")))?;
    }
    if !policies.is_empty() {
        enforcer
            .add_policies(policies.clone())
            .await
            .map_err(|e| AuthError::ConfigError(format!("RBAC policy error: {e}")))?;
    }

    Ok(Policy {
        enforcer,
        policies,
        grouping,
    })
}

async fn read_policy_version(pool: &PgPool) -> Result<i64, AuthError> {
    sqlx::query_scalar::<_, i64>("SELECT version FROM rbac_policy_version")
        .fetch_one(pool)
        .await
        .map_err(|e| AuthError::DatabaseError(e.to_string()))
}

/// Builds the enforcer and installs it. Called once at server startup.
pub async fn init_rbac(pool: &PgPool) -> Result<(), AuthError> {
    let policy = build(pool).await?;
    POLICY_VERSION.store(read_policy_version(pool).await?, Ordering::SeqCst);

    ENFORCER
        .set(RwLock::new(Arc::new(policy)))
        .map_err(|_| AuthError::ConfigError("RBAC already initialized".to_string()))?;
    Ok(())
}

/// Rebuilds the enforcer from the database. Call after any role or grant write.
pub async fn reload(pool: &PgPool) -> Result<(), AuthError> {
    let policy = build(pool).await?;
    let version = read_policy_version(pool).await?;

    let slot = ENFORCER
        .get()
        .ok_or_else(|| AuthError::ConfigError("RBAC not initialized".to_string()))?;
    {
        let mut guard = slot
            .write()
            .map_err(|_| AuthError::ConfigError("RBAC lock poisoned".to_string()))?;
        *guard = Arc::new(policy);
    }
    POLICY_VERSION.store(version, Ordering::SeqCst);
    Ok(())
}

/// Bumps the stored policy version and reloads. Every mutation of roles or
/// grants goes through here, so no caller can forget one half of the pair.
pub async fn bump_and_reload(pool: &PgPool) -> Result<(), AuthError> {
    sqlx::query("UPDATE rbac_policy_version SET version = version + 1")
        .execute(pool)
        .await
        .map_err(|e| AuthError::DatabaseError(e.to_string()))?;
    reload(pool).await
}

fn policy() -> Result<Arc<Policy>, AuthError> {
    let slot = ENFORCER
        .get()
        .ok_or_else(|| AuthError::ConfigError("RBAC not initialized".to_string()))?;
    let guard = slot
        .read()
        .map_err(|_| AuthError::ConfigError("RBAC lock poisoned".to_string()))?;
    Ok(Arc::clone(&guard))
}

/// Raw check: may `role` perform `action` on `object`?
pub fn enforce(role: &str, object: &str, action: &str) -> Result<bool, AuthError> {
    policy()?
        .enforcer
        .enforce((role, object, action))
        .map_err(|e| AuthError::ConfigError(format!("RBAC enforce error: {e}")))
}

/// Every grant a role holds, including inherited ones, as (object, action).
pub fn effective_permissions(role: &str) -> Result<Vec<(String, String)>, AuthError> {
    let policy = policy()?;

    // Transitive closure over the inheritance edges, then every rule whose
    // subject falls inside it.
    let mut roles = vec![role.to_string()];
    let mut index = 0;
    while index < roles.len() {
        let current = roles[index].clone();
        for edge in &policy.grouping {
            if edge.len() == 2 && edge[0] == current && !roles.contains(&edge[1]) {
                roles.push(edge[1].clone());
            }
        }
        index += 1;
    }

    let mut permissions: Vec<(String, String)> = policy
        .policies
        .iter()
        .filter_map(|rule| match rule.as_slice() {
            [subject, object, action] if roles.contains(subject) => {
                Some((object.clone(), action.clone()))
            }
            _ => None,
        })
        .collect();

    permissions.sort();
    permissions.dedup();
    Ok(permissions)
}

// ---------------------------------------------------------------------------
// Object validation
// ---------------------------------------------------------------------------

fn is_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Whether an object string is one an admin is allowed to grant. Structural
/// areas are excluded on purpose: they exist only in the Rust base policy.
pub fn is_grantable_object(object: &str) -> bool {
    if object == ALL_DATA || object == ALL_JOURNALS || object == ALL_ECB {
        return true;
    }
    if let Some(profile) = object.strip_prefix("journal:") {
        return is_identifier(profile);
    }
    if let Some(profile) = object.strip_prefix("ecb:") {
        return is_identifier(profile);
    }
    let Some(rest) = object.strip_prefix("data:") else {
        return false;
    };
    let Some((profile, table)) = rest.split_once('/') else {
        return false;
    };
    is_identifier(profile) && (table == "*" || is_identifier(table))
}

/// The profile an object refers to, or `None` for the all-profiles wildcards.
pub fn object_profile(object: &str) -> Option<&str> {
    if object == ALL_DATA || object == ALL_JOURNALS || object == ALL_ECB {
        return None;
    }
    if let Some(profile) = object.strip_prefix("journal:") {
        return Some(profile);
    }
    if let Some(profile) = object.strip_prefix("ecb:") {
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

/// Every rule a proposed grant must satisfy, with no database involved. The
/// caller still has to check that the profile and table named actually exist.
///
/// Together these keep the two planes apart: a structural role can be handed
/// read access (that is how a superadmin lets an admin see data) but never a
/// write, and nobody can grant at or above their own authority.
pub fn validate_grant_rules(
    actor: &str,
    target: &str,
    target_kind: RoleKind,
    object: &str,
    action: &str,
) -> Result<(), Status> {
    if !DATA_ACTIONS.contains(&action) {
        return Err(Status::invalid_argument(format!(
            "Action must be one of {DATA_ACTIONS:?}"
        )));
    }
    if !is_grantable_object(object) {
        return Err(Status::invalid_argument(format!(
            "'{object}' is not a grantable object; expected data:<profile>/<table>, \
             data:<profile>/*, data:*, journal:<profile>, journal:*, ecb:<profile> \
             or ecb:*"
        )));
    }
    if is_ecb_object(object) && action != action::READ {
        return Err(Status::invalid_argument(
            "ECB conversion data is written by the server and can only be granted for reading",
        ));
    }
    if !outranks(actor, target) {
        return Err(Status::permission_denied(format!(
            "Role '{actor}' may not edit the permissions of '{target}'"
        )));
    }
    if target_kind == RoleKind::Structural && action != action::READ {
        return Err(Status::permission_denied(format!(
            "Role '{target}' designs the system and may never write row data"
        )));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Request-facing helpers
// ---------------------------------------------------------------------------

pub fn claims<T>(request: &Request<T>) -> Result<&Claims, Status> {
    request
        .extensions()
        .get::<Claims>()
        .ok_or_else(|| Status::unauthenticated("Missing authentication claims"))
}

pub fn role_of<T>(request: &Request<T>) -> Result<&str, Status> {
    claims(request).map(|claims| claims.role.as_str())
}

fn denied(role: &str, object: &str, action: &str) -> Status {
    Status::permission_denied(format!(
        "Role '{role}' may not perform '{action}' on '{object}'"
    ))
}

/// Checks an already-canonical object against the caller's role.
pub fn authorize<T>(request: &Request<T>, object: &str, action: &str) -> Result<(), Status> {
    let role = role_of(request)?;
    if enforce(role, object, action).map_err(|e| Status::internal(e.to_string()))? {
        Ok(())
    } else {
        Err(denied(role, object, action))
    }
}

/// Checks a structural area. Structural areas take only `MANAGE`.
pub fn authorize_area<T>(request: &Request<T>, area: &str) -> Result<(), Status> {
    authorize(request, area, MANAGE)
}

/// Rejects any attempt to write row data from a structural role. This is the
/// invariant that makes the two planes real, so it is checked in code rather
/// than expressed as policy.
fn reject_structural_write(role: &str, action: &str) -> Result<(), Status> {
    if is_structural(role) && WRITE_ACTIONS.contains(&action) {
        return Err(Status::permission_denied(format!(
            "Role '{role}' designs the system and may never write row data"
        )));
    }
    Ok(())
}

/// The single answer given both for a table that does not exist and for one the
/// caller may not know about. Keeping them identical is what stops an
/// unauthorized caller from mapping out the table names in a profile by
/// watching which error comes back.
fn unknown_table(profile: &str, table: &str) -> Status {
    Status::not_found(format!(
        "Table '{table}' not found in profile '{profile}'"
    ))
}

/// Resolves an arbitrary table to the permission object of its family root, or
/// `None` when no such table exists. A child of a template family answers with
/// its root, so one grant covers the header and every line-item table beneath
/// it.
pub async fn resolve_table_object(
    pool: &PgPool,
    profile: &str,
    table: &str,
) -> Result<Option<String>, Status> {
    let root = sqlx::query_scalar::<_, String>(
        r#"
        SELECT COALESCE(root.table_name, definition.table_name)
        FROM table_definitions definition
        JOIN schemas schema ON schema.id = definition.schema_id
        LEFT JOIN table_definitions root ON root.id = definition.root_table_definition_id
        WHERE schema.name = $1 AND definition.table_name = $2 AND definition.deleted = FALSE
        "#,
    )
    .bind(profile)
    .bind(table)
    .fetch_optional(pool)
    .await
    .map_err(|e| Status::internal(format!("Failed to resolve table permission object: {e}")))?;

    Ok(root.map(|root| table_object(profile, &root)))
}

/// The check every data-plane handler makes: resolve the table to its family
/// root, refuse structural writers outright, then enforce.
///
/// A caller who cannot read the table is told it does not exist, so a missing
/// table and a forbidden one are indistinguishable. Only once a caller can read
/// the table does a refusal name the action it refused -- at that point they
/// already know the table is there, and a precise error is worth more than the
/// secret it keeps.
pub async fn authorize_table<T>(
    pool: &PgPool,
    request: &Request<T>,
    profile: &str,
    table: &str,
    action: &str,
) -> Result<(), Status> {
    let role = role_of(request)?.to_string();
    reject_structural_write(&role, action)?;

    let Some(object) = resolve_table_object(pool, profile, table).await? else {
        return Err(unknown_table(profile, table));
    };

    if enforce(&role, &object, action).map_err(|e| Status::internal(e.to_string()))? {
        return Ok(());
    }

    let visible =
        enforce(&role, &object, action::READ).map_err(|e| Status::internal(e.to_string()))?;
    if visible {
        Err(denied(&role, &object, action))
    } else {
        Err(unknown_table(profile, table))
    }
}

/// Journal access for one profile. Journals are their own object namespace so
/// that a grant on a profile's tables does not silently include its ledger.
pub fn authorize_journal<T>(
    request: &Request<T>,
    profile: &str,
    action: &str,
) -> Result<(), Status> {
    let role = role_of(request)?;
    reject_structural_write(role, action)?;
    let object = journal_object(profile);

    if enforce(role, &object, action).map_err(|e| Status::internal(e.to_string()))? {
        Ok(())
    } else {
        Err(denied(role, &object, action))
    }
}

/// Non-failing read check, for filtering listings down to what a caller may see.
/// A table that no longer exists reads as invisible rather than as an error, so
/// one stale reference cannot fail a whole listing.
pub async fn may_read_table(
    pool: &PgPool,
    role: &str,
    profile: &str,
    table: &str,
) -> Result<bool, Status> {
    let Some(object) = resolve_table_object(pool, profile, table).await? else {
        return Ok(false);
    };
    enforce(role, &object, action::READ).map_err(|e| Status::internal(e.to_string()))
}

/// ECB conversion previews and evidence for one profile.
pub fn authorize_ecb<T>(request: &Request<T>, profile: &str) -> Result<(), Status> {
    let role = role_of(request)?;
    let object = ecb_object(profile);

    if enforce(role, &object, action::READ).map_err(|e| Status::internal(e.to_string()))? {
        Ok(())
    } else {
        Err(denied(role, &object, action::READ))
    }
}

/// Whether a role may see anything at all in a profile. Used to reject a
/// listing outright before doing per-table work.
pub fn may_read_any_in_profile(role: &str, profile: &str) -> Result<bool, Status> {
    // A per-table grant does not satisfy this, so callers that can filter
    // should filter instead of relying on it.
    enforce(role, &profile_object(profile), action::READ)
        .map_err(|e| Status::internal(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Builds an enforcer from the base policy alone, with the given stored
    /// grants layered on, without touching a database.
    async fn enforcer_with(grants: &[(&str, &str, &str)], grouping: &[(&str, &str)]) -> Enforcer {
        let model = DefaultModel::from_str(MODEL).await.unwrap();
        let mut enforcer = Enforcer::new(model, MemoryAdapter::default())
            .await
            .unwrap();

        let mut g = base_grouping();
        g.extend(
            grouping
                .iter()
                .map(|(child, parent)| vec![child.to_string(), parent.to_string()]),
        );
        let mut p = base_policies();
        p.extend(
            grants
                .iter()
                .map(|(s, o, a)| vec![s.to_string(), o.to_string(), a.to_string()]),
        );

        enforcer.add_grouping_policies(g).await.unwrap();
        enforcer.add_policies(p).await.unwrap();
        enforcer
    }

    #[tokio::test]
    async fn admin_designs_the_system_but_never_touches_data() {
        let e = enforcer_with(&[], &[]).await;
        assert!(e.enforce((ADMIN, area::TABLE, MANAGE)).unwrap());
        assert!(e.enforce((ADMIN, area::ROLE, MANAGE)).unwrap());
        assert!(!e.enforce((ADMIN, "data:acme/invoices", action::READ)).unwrap());
        assert!(
            !e.enforce((ADMIN, "data:acme/invoices", action::INSERT))
                .unwrap()
        );
    }

    #[tokio::test]
    async fn admin_cannot_back_up_because_a_dump_is_all_the_data() {
        let e = enforcer_with(&[], &[]).await;
        assert!(!e.enforce((ADMIN, area::BACKUP, MANAGE)).unwrap());
        assert!(e.enforce((SUPERADMIN, area::BACKUP, MANAGE)).unwrap());
    }

    #[tokio::test]
    async fn superadmin_reads_all_data_but_still_cannot_write_it() {
        let e = enforcer_with(&[], &[]).await;
        assert!(
            e.enforce((SUPERADMIN, "data:acme/invoices", action::READ))
                .unwrap()
        );
        assert!(
            !e.enforce((SUPERADMIN, "data:acme/invoices", action::INSERT))
                .unwrap()
        );
        // And the code path refuses it even if a policy row ever appeared.
        assert!(reject_structural_write(SUPERADMIN, action::INSERT).is_err());
    }

    #[tokio::test]
    async fn guest_holds_nothing_until_granted() {
        let e = enforcer_with(&[], &[]).await;
        for act in DATA_ACTIONS {
            assert!(!e.enforce((GUEST, "data:acme/invoices", act)).unwrap());
        }
    }

    #[tokio::test]
    async fn profile_wildcard_covers_tables_defined_later() {
        let e = enforcer_with(&[("clerk", "data:acme/*", action::INSERT)], &[]).await;
        assert!(
            e.enforce(("clerk", "data:acme/anything_new", action::INSERT))
                .unwrap()
        );
        assert!(
            !e.enforce(("clerk", "data:other/anything_new", action::INSERT))
                .unwrap()
        );
    }

    #[tokio::test]
    async fn actions_do_not_widen_into_each_other() {
        let e = enforcer_with(&[("clerk", "data:acme/invoices", action::INSERT)], &[]).await;
        assert!(
            e.enforce(("clerk", "data:acme/invoices", action::INSERT))
                .unwrap()
        );
        assert!(
            !e.enforce(("clerk", "data:acme/invoices", action::DELETE))
                .unwrap()
        );
        assert!(
            !e.enforce(("clerk", "data:acme/invoices", action::READ))
                .unwrap()
        );
    }

    #[tokio::test]
    async fn a_data_role_inherits_its_parent() {
        let e = enforcer_with(
            &[
                ("clerk", "data:acme/invoices", action::INSERT),
                ("senior_clerk", "data:acme/invoices", action::DELETE),
            ],
            &[("senior_clerk", "clerk")],
        )
        .await;
        assert!(
            e.enforce(("senior_clerk", "data:acme/invoices", action::INSERT))
                .unwrap()
        );
        assert!(
            !e.enforce(("clerk", "data:acme/invoices", action::DELETE))
                .unwrap()
        );
    }

    #[tokio::test]
    async fn journals_are_not_covered_by_table_grants() {
        let e = enforcer_with(&[("clerk", ALL_DATA, action::READ)], &[]).await;
        assert!(e.enforce(("clerk", "data:acme/invoices", action::READ)).unwrap());
        assert!(!e.enforce(("clerk", "journal:acme", action::READ)).unwrap());
    }

    #[tokio::test]
    async fn a_data_grant_can_never_reach_a_structural_area() {
        let e = enforcer_with(&[("clerk", ALL_DATA, action::READ)], &[]).await;
        for area in [area::TABLE, area::ROLE, area::BACKUP] {
            assert!(!e.enforce(("clerk", area, MANAGE)).unwrap(), "{area}");
        }
    }

    #[test]
    fn ranking_decides_who_may_administer_whom() {
        assert!(outranks(SUPERADMIN, ADMIN));
        assert!(outranks(ADMIN, "accountant"));
        assert!(!outranks(ADMIN, ADMIN));
        assert!(!outranks(ADMIN, SUPERADMIN));
        assert!(!outranks("accountant", "clerk"));
    }

    #[test]
    fn only_data_plane_objects_are_grantable() {
        assert!(is_grantable_object(ALL_DATA));
        assert!(is_grantable_object("data:acme/*"));
        assert!(is_grantable_object("data:acme/invoices"));
        assert!(is_grantable_object("journal:acme"));
        assert!(!is_grantable_object(area::BACKUP));
        assert!(!is_grantable_object("struct:table"));
        assert!(!is_grantable_object("*"));
        assert!(!is_grantable_object("data:Acme/invoices"));
        assert!(!is_grantable_object("data:acme"));
    }

    #[test]
    fn a_superadmin_may_let_an_admin_read_data_but_not_write_it() {
        assert!(
            validate_grant_rules(
                SUPERADMIN,
                ADMIN,
                RoleKind::Structural,
                "data:acme/*",
                action::READ
            )
            .is_ok()
        );

        for act in WRITE_ACTIONS {
            let error = validate_grant_rules(
                SUPERADMIN,
                ADMIN,
                RoleKind::Structural,
                "data:acme/*",
                act,
            )
            .expect_err("a structural role must never receive a write grant");
            assert_eq!(error.code(), tonic::Code::PermissionDenied, "{act}");
        }
    }

    #[test]
    fn an_admin_may_not_grant_to_a_peer_or_a_superior() {
        for target in [ADMIN, SUPERADMIN] {
            let error = validate_grant_rules(
                ADMIN,
                target,
                RoleKind::Structural,
                "data:acme/*",
                action::READ,
            )
            .expect_err("nobody may edit a role at or above their own authority");
            assert_eq!(error.code(), tonic::Code::PermissionDenied, "{target}");
        }
    }

    #[test]
    fn an_admin_grants_freely_on_the_data_plane() {
        for act in DATA_ACTIONS {
            assert!(
                validate_grant_rules(ADMIN, "clerk", RoleKind::Data, "data:acme/invoices", act)
                    .is_ok(),
                "{act}"
            );
        }
    }

    #[test]
    fn structural_areas_and_unknown_actions_are_refused_as_grants() {
        let error =
            validate_grant_rules(SUPERADMIN, "clerk", RoleKind::Data, area::BACKUP, action::READ)
                .expect_err("structural areas are not grantable");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);

        let error = validate_grant_rules(
            SUPERADMIN,
            "clerk",
            RoleKind::Data,
            "data:acme/*",
            "manage",
        )
        .expect_err("manage is not a data-plane action");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn ecb_data_is_withheld_until_granted_and_never_bundled_with_tables() {
        let e = enforcer_with(&[("clerk", ALL_DATA, action::READ)], &[]).await;

        // A role with the run of every table still cannot see ECB conversions,
        // so an admin excludes them simply by not granting them.
        assert!(!e.enforce(("clerk", "ecb:acme", action::READ)).unwrap());

        let granted = enforcer_with(&[("analyst", "ecb:acme", action::READ)], &[]).await;
        assert!(granted.enforce(("analyst", "ecb:acme", action::READ)).unwrap());
        assert!(!granted.enforce(("analyst", "ecb:other", action::READ)).unwrap());

        // superadmin reads it everywhere, like the rest of the data plane.
        assert!(e.enforce((SUPERADMIN, "ecb:acme", action::READ)).unwrap());
    }

    #[test]
    fn ecb_objects_are_grantable_for_reading_only() {
        assert!(is_grantable_object(ALL_ECB));
        assert!(is_grantable_object("ecb:acme"));
        assert!(!is_grantable_object("ecb:Acme"));

        assert!(
            validate_grant_rules(ADMIN, "clerk", RoleKind::Data, "ecb:acme", action::READ).is_ok()
        );
        for act in WRITE_ACTIONS {
            let error =
                validate_grant_rules(ADMIN, "clerk", RoleKind::Data, "ecb:acme", act)
                    .expect_err("ECB data is written by the server alone");
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{act}");
        }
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
