// src/auth/rbac/policy.rs
//
// The enforcer: the Casbin model, the base policy that is fixed in Rust, and
// the machinery that rebuilds both from the database and answers questions
// against them.

use casbin::{CoreApi, DefaultModel, Enforcer, MemoryAdapter, MgmtApi};
use sqlx::PgPool;
use std::sync::{Arc, OnceLock, RwLock};

use crate::auth::error::AuthError;
use crate::auth::rbac::objects::{
    ALL_DATA, ALL_EXCHANGE_RATES, ALL_JOURNALS, INTERNAL_ERROR_DETAILS, MANAGE, STRUCTURAL_ACTIONS,
    action, area, deny_of, internal_error_object, is_grantable_action, is_grantable_object,
};
use crate::auth::rbac::roles::{ADMIN, RoleKind, SUPERADMIN, is_structural, kind_of};

/// The model: subjects are roles, objects are the strings described in the
/// module header, actions are verbs. Objects match by prefix so `*` works;
/// actions match exactly so a grant can never widen by accident.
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
// The built-in policy
// ---------------------------------------------------------------------------

/// Structural areas an admin manages. Backup remains deliberately absent: it
/// includes deployment data beyond the table rows admins can read and export.
const ADMIN_AREAS: [&str; 8] = [
    area::PROFILE,
    area::TABLE,
    area::SCRIPT,
    area::VALIDATION,
    area::ROLE,
    area::USER,
    area::ACCOUNTING,
    area::ANALYTICS,
];

/// superadmin inherits everything admin holds, then adds backups and direct
/// journal access.
fn base_grouping() -> Vec<Vec<String>> {
    vec![vec![SUPERADMIN.to_string(), ADMIN.to_string()]]
}

fn base_policies() -> Vec<Vec<String>> {
    let mut policies: Vec<Vec<String>> = ADMIN_AREAS
        .iter()
        .map(|a| vec![ADMIN.to_string(), (*a).to_string(), MANAGE.to_string()])
        .collect();

    policies.push(vec![
        ADMIN.to_string(),
        ALL_DATA.to_string(),
        action::READ.to_string(),
    ]);
    policies.push(vec![
        ADMIN.to_string(),
        ALL_EXCHANGE_RATES.to_string(),
        action::READ.to_string(),
    ]);
    policies.push(vec![
        SUPERADMIN.to_string(),
        area::BACKUP.to_string(),
        MANAGE.to_string(),
    ]);
    // Loading a CSV is how a deployment is filled before any data role exists,
    // and superadmin is the role that already holds the whole dataset through
    // backup and restore. So it holds `import` everywhere -- which is also what
    // lets it hand either transfer action to anyone else -- plus `insert` for
    // creating a row by hand. Only those two: changing or removing rows that
    // are already there stays off the structural plane, for admin and
    // superadmin alike.
    for action in [action::INSERT, action::EXPORT, action::IMPORT] {
        policies.push(vec![
            SUPERADMIN.to_string(),
            ALL_DATA.to_string(),
            action.to_string(),
        ]);
    }
    policies.push(vec![
        SUPERADMIN.to_string(),
        ALL_JOURNALS.to_string(),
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

struct StoredRoleRow {
    name: String,
    kind: String,
    parent: Option<String>,
}

struct StoredGrantRow {
    role: String,
    object: String,
    action: String,
}

/// Builds an enforcer from the Rust base policy plus every stored grant.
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

    let roles = sqlx::query_as!(StoredRoleRow, "SELECT name, kind, parent FROM roles")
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
        sqlx::query_as!(StoredGrantRow, "SELECT role, object, action FROM role_permissions")
            .fetch_all(pool)
            .await
            .map_err(|e| AuthError::DatabaseError(e.to_string()))?;

    for grant in grants {
        // Defence in depth: the grant API rejects these, and so does loading,
        // so a row written directly to the database still cannot break the
        // "structural roles never write data" invariant.
        if !is_grantable_object(&grant.object) || !is_grantable_action(&grant.object, &grant.action)
        {
            tracing::warn!(
                role = grant.role,
                object = grant.object,
                action = grant.action,
                "ignoring stored grant with an unsupported object or action"
            );
            continue;
        }
        if is_structural(&grant.role) && !STRUCTURAL_ACTIONS.contains(&grant.action.as_str()) {
            tracing::warn!(
                role = grant.role,
                action = grant.action,
                "ignoring row-write grant on a structural role"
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

/// Builds the enforcer and installs it. Called once at server startup.
pub async fn init_rbac(pool: &PgPool) -> Result<(), AuthError> {
    let policy = build(pool).await?;

    ENFORCER
        .set(RwLock::new(Arc::new(policy)))
        .map_err(|_| AuthError::ConfigError("RBAC already initialized".to_string()))?;
    Ok(())
}

/// Rebuilds the enforcer from the database. Call after any role or grant write.
pub async fn reload(pool: &PgPool) -> Result<(), AuthError> {
    let policy = build(pool).await?;

    let slot = ENFORCER
        .get()
        .ok_or_else(|| AuthError::ConfigError("RBAC not initialized".to_string()))?;
    {
        let mut guard = slot
            .write()
            .map_err(|_| AuthError::ConfigError("RBAC lock poisoned".to_string()))?;
        *guard = Arc::new(policy);
    }
    Ok(())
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

/// Raw check: may `role` perform `action` on `object`? An allow counts only
/// when no matching denial (own or inherited) withholds the same action.
pub fn enforce(role: &str, object: &str, action: &str) -> Result<bool, AuthError> {
    allowed(&policy()?.enforcer, role, object, action)
}

fn allowed(enforcer: &Enforcer, role: &str, object: &str, action: &str) -> Result<bool, AuthError> {
    let matches = |act: &str| {
        enforcer
            .enforce((role, object, act))
            .map_err(|e| AuthError::ConfigError(format!("RBAC enforce error: {e}")))
    };
    if !matches(action)? {
        return Ok(false);
    }
    match deny_of(action) {
        Some(denial) => Ok(!matches(denial)?),
        None => Ok(true),
    }
}

/// Whether the rule behind a decision belongs to the role itself (`Some(true)`),
/// is inherited (`Some(false)`), or no rule decides it (`None`). `allowed` is the
/// outcome being explained: an allow looks for the grant, a refusal for its deny.
pub(crate) fn direct_decision(
    role: &str,
    object: &str,
    action: &str,
    allowed: bool,
) -> Result<Option<bool>, AuthError> {
    let policy = policy()?;
    let effective = if allowed { Some(action) } else { deny_of(action) };
    let Some(effective) = effective else {
        return Ok(None);
    };
    let mut roles = vec![role.to_owned()];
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
    let mut inherited = false;
    for rule in &policy.policies {
        if let [subject, pattern, verb] = rule.as_slice()
            && roles.contains(subject)
            && verb == effective
            && casbin::function_map::key_match(object, pattern)
        {
            if subject == role {
                return Ok(Some(true));
            }
            inherited = true;
        }
    }
    Ok(inherited.then_some(false))
}

pub fn may_lookup_internal_error(role: &str, reference_id: uuid::Uuid) -> Result<bool, AuthError> {
    internal_error_access(&policy()?.enforcer, role, reference_id)
}

/// [`may_lookup_internal_error`] for internal errors as a whole. A deny on one
/// reference id does not change this answer.
pub fn may_lookup_internal_errors(role: &str) -> Result<bool, AuthError> {
    if is_structural(role) {
        return Ok(true);
    }
    let denied = policy()?
        .enforcer
        .enforce((role, INTERNAL_ERROR_DETAILS, action::DENY_READ))
        .map_err(|error| AuthError::ConfigError(format!("RBAC enforce error: {error}")))?;
    Ok(!denied)
}

fn internal_error_access(
    enforcer: &Enforcer,
    role: &str,
    reference_id: uuid::Uuid,
) -> Result<bool, AuthError> {
    if is_structural(role) {
        return Ok(true);
    }
    let object = internal_error_object(reference_id);
    let denied = enforcer
        .enforce((role, INTERNAL_ERROR_DETAILS, action::DENY_READ))
        .and_then(|all| {
            if all {
                Ok(true)
            } else {
                enforcer.enforce((role, object.as_str(), action::DENY_READ))
            }
        })
        .map_err(|error| AuthError::ConfigError(format!("RBAC enforce error: {error}")))?;
    Ok(!denied)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::rbac::guard::reject_structural_write;
    use crate::auth::rbac::objects::{DATA_ACTIONS, WRITE_ACTIONS};
    use crate::auth::rbac::roles::{GUEST, MAX_INHERITANCE_STEPS};

    /// Fails if a Casbin upgrade moves the depth the role cap is built on.
    #[tokio::test]
    async fn casbin_follows_inheritance_exactly_to_the_role_depth_cap() {
        let chain: Vec<String> = (0..=MAX_INHERITANCE_STEPS + 1)
            .map(|step| format!("level{step}"))
            .collect();
        let links: Vec<(&str, &str)> = chain
            .windows(2)
            .map(|pair| (pair[0].as_str(), pair[1].as_str()))
            .collect();
        let e = enforcer_with(
            &[
                (chain[MAX_INHERITANCE_STEPS].as_str(), "data:p/within", action::READ),
                (chain[MAX_INHERITANCE_STEPS + 1].as_str(), "data:p/beyond", action::READ),
            ],
            &links,
        )
        .await;
        assert!(e.enforce((chain[0].as_str(), "data:p/within", action::READ)).unwrap());
        assert!(!e.enforce((chain[0].as_str(), "data:p/beyond", action::READ)).unwrap());
    }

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

    /// Adding rules to an enforcer and loading them from an adapter take
    /// different ways through Casbin. Both have to decide alike.
    #[tokio::test]
    async fn added_and_loaded_rules_decide_alike() {
        use casbin::Adapter;
        let grants = [
            ("clerk", "data:acme/*", action::READ),
            ("clerk", "data:acme/invoices", action::DENY_READ),
            ("senior", "data:acme/invoices", action::INSERT),
            ("other", ALL_DATA, action::READ),
        ];
        let links = [("senior", "clerk"), ("lead", "senior")];
        let added = enforcer_with(&grants, &links).await;

        let mut grouping = base_grouping();
        grouping.extend(links.map(|(child, parent)| vec![child.to_string(), parent.to_string()]));
        let mut policies = base_policies();
        policies.extend(grants.map(|(s, o, a)| vec![s.to_string(), o.to_string(), a.to_string()]));
        let mut adapter = MemoryAdapter::default();
        adapter.add_policies("g", "g", grouping).await.unwrap();
        adapter.add_policies("p", "p", policies).await.unwrap();
        let model = DefaultModel::from_str(MODEL).await.unwrap();
        let loaded = Enforcer::new(model, adapter).await.unwrap();

        let objects = [
            "data:acme/invoices",
            "data:acme/payments",
            "data:other/invoices",
            "data:acme/*",
            "data:acme",
            "journal:acme",
            area::TABLE,
            area::BACKUP,
        ];
        let actions = [action::READ, action::INSERT, action::DELETE, action::DENY_READ, MANAGE];
        let roles = ["clerk", "senior", "lead", "other", "stranger", GUEST, ADMIN, SUPERADMIN];
        for role in roles {
            for object in objects {
                for act in actions {
                    assert_eq!(
                        added.enforce((role, object, act)).unwrap(),
                        loaded.enforce((role, object, act)).unwrap(),
                        "{role} {act} {object}"
                    );
                }
            }
        }
        for (role, object, act, expected) in [
            ("lead", "data:acme/payments", action::READ, true),
            ("lead", "data:acme/invoices", action::READ, false),
            ("lead", "data:acme/invoices", action::INSERT, true),
            ("clerk", "data:acme/invoices", action::INSERT, false),
            ("clerk", "data:other/invoices", action::READ, false),
            ("other", "data:other/invoices", action::READ, true),
            ("stranger", "data:acme/payments", action::READ, false),
        ] {
            assert_eq!(
                allowed(&loaded, role, object, act).unwrap(),
                expected,
                "{role} {act} {object}"
            );
        }
    }

    #[tokio::test]
    async fn a_removed_role_link_stops_inheritance_at_once() {
        let grants = [("clerk", "data:acme/*", action::READ)];
        let mut e = enforcer_with(&grants, &[("junior", "clerk")]).await;
        let link = || vec!["junior".to_string(), "clerk".to_string()];
        assert!(allowed(&e, "junior", "data:acme/invoices", action::READ).unwrap());
        assert!(e.remove_grouping_policy(link()).await.unwrap());
        assert!(!allowed(&e, "junior", "data:acme/invoices", action::READ).unwrap());
        assert!(e.add_grouping_policy(link()).await.unwrap());
        assert!(allowed(&e, "junior", "data:acme/invoices", action::READ).unwrap());
    }

    /// The requested name comes from the client, so a wildcard may end in the
    /// middle of one of its letters. Casbin 2 panicked there.
    #[tokio::test]
    async fn a_wildcard_ending_inside_a_letter_does_not_match() {
        let e = enforcer_with(&[("clerk", "data:acme/*", action::READ)], &[]).await;
        assert!(!"data:acmeč/invoices".is_char_boundary("data:acme/".len()));
        assert!(!allowed(&e, "clerk", "data:acmeč/invoices", action::READ).unwrap());
        assert!(!casbin::function_map::key_match("data:acmeč/invoices", "data:acme/*"));
        assert!(allowed(&e, "clerk", "data:acme/č", action::READ).unwrap());
    }

    #[tokio::test]
    async fn admin_designs_the_system_and_can_read_but_not_write_data() {
        let e = enforcer_with(&[], &[]).await;
        assert!(e.enforce((ADMIN, area::TABLE, MANAGE)).unwrap());
        assert!(e.enforce((ADMIN, area::ROLE, MANAGE)).unwrap());
        assert!(
            e.enforce((ADMIN, ALL_EXCHANGE_RATES, action::READ))
                .unwrap()
        );
        assert!(
            e.enforce((ADMIN, "data:acme/invoices", action::READ))
                .unwrap()
        );
        assert!(
            !e.enforce((ADMIN, "data:acme/invoices", action::INSERT))
                .unwrap()
        );
    }

    #[tokio::test]
    async fn error_lookup_is_public_to_roles_unless_restricted() {
        let reference = uuid::Uuid::new_v4();
        let other = uuid::Uuid::new_v4();
        let object = internal_error_object(reference);
        let e = enforcer_with(
            &[("accountant", object.as_str(), action::DENY_READ)],
            &[("junior", "accountant")],
        )
        .await;
        assert!(!internal_error_access(&e, "accountant", reference).unwrap());
        assert!(!internal_error_access(&e, "junior", reference).unwrap());
        assert!(internal_error_access(&e, "accountant", other).unwrap());
        assert!(internal_error_access(&e, "junior", other).unwrap());
        for role in [GUEST, ADMIN, SUPERADMIN, "unrestricted"] {
            assert!(internal_error_access(&e, role, reference).unwrap());
        }
        let e = enforcer_with(
            &[("accountant", INTERNAL_ERROR_DETAILS, action::DENY_READ)],
            &[("junior", "accountant")],
        )
        .await;
        for reference in [reference, other] {
            assert!(!internal_error_access(&e, "accountant", reference).unwrap());
            assert!(!internal_error_access(&e, "junior", reference).unwrap());
            assert!(internal_error_access(&e, GUEST, reference).unwrap());
        }
        let e = enforcer_with(&[], &[("junior", "accountant")]).await;
        assert!(internal_error_access(&e, "accountant", reference).unwrap());
        assert!(internal_error_access(&e, "junior", reference).unwrap());
    }

    /// An admin granted `import` may run the bulk load and nothing else. The
    /// grant covers the rows the import writes, because the bulk endpoint
    /// authorizes `import` rather than the inserts underneath -- so no `insert`
    /// appears anywhere, and the ordinary one-row path stays shut.
    #[tokio::test]
    async fn an_import_grant_opens_the_bulk_load_and_no_row_action() {
        let e = enforcer_with(&[(ADMIN, "data:acme/*", action::IMPORT)], &[]).await;

        assert!(
            e.enforce((ADMIN, "data:acme/invoices", action::IMPORT))
                .unwrap()
        );
        // The grant is scoped: another profile is untouched.
        assert!(
            !e.enforce((ADMIN, "data:other/invoices", action::IMPORT))
                .unwrap()
        );

        for act in WRITE_ACTIONS {
            assert!(
                !e.enforce((ADMIN, "data:acme/invoices", act)).unwrap(),
                "an import grant must not imply {act}"
            );
            assert!(reject_structural_write(ADMIN, act).is_err(), "{act}");
        }
    }

    /// The same rule on the data plane: the two are separate grants, and one
    /// never stands in for the other in either direction.
    #[tokio::test]
    async fn import_and_insert_do_not_imply_each_other_for_a_data_role() {
        let e = enforcer_with(&[(GUEST, "data:acme/*", action::IMPORT)], &[]).await;
        assert!(
            e.enforce((GUEST, "data:acme/invoices", action::IMPORT))
                .unwrap()
        );
        assert!(
            !e.enforce((GUEST, "data:acme/invoices", action::INSERT))
                .unwrap()
        );

        let e = enforcer_with(&[(GUEST, "data:acme/*", action::INSERT)], &[]).await;
        assert!(
            e.enforce((GUEST, "data:acme/invoices", action::INSERT))
                .unwrap()
        );
        assert!(
            !e.enforce((GUEST, "data:acme/invoices", action::IMPORT))
                .unwrap()
        );
    }

    #[tokio::test]
    async fn admin_cannot_back_up_because_a_dump_is_all_the_data() {
        let e = enforcer_with(&[], &[]).await;
        assert!(!e.enforce((ADMIN, area::BACKUP, MANAGE)).unwrap());
        assert!(e.enforce((SUPERADMIN, area::BACKUP, MANAGE)).unwrap());
    }

    /// Superadmin fills a deployment from a CSV, which it does through
    /// `import`, and it also holds `insert` for creating a row by hand. It
    /// still may not rewrite what is already there: update and delete stay on
    /// the data plane.
    #[tokio::test]
    async fn superadmin_reads_and_inserts_data_but_cannot_rewrite_it() {
        let e = enforcer_with(&[], &[]).await;
        assert!(
            e.enforce((SUPERADMIN, "data:acme/invoices", action::READ))
                .unwrap()
        );
        assert!(
            e.enforce((SUPERADMIN, "data:acme/invoices", action::INSERT))
                .unwrap()
        );
        assert!(reject_structural_write(SUPERADMIN, action::INSERT).is_ok());
        // And it holds both transfer actions, so it is the role that can pass
        // them on to a data role.
        for action in [action::EXPORT, action::IMPORT] {
            assert!(reject_structural_write(SUPERADMIN, action).is_ok());
            assert!(
                e.enforce((SUPERADMIN, "data:acme/invoices", action))
                    .unwrap(),
                "superadmin may {action}"
            );
        }
        for action in [action::UPDATE, action::DELETE] {
            assert!(
                !e.enforce((SUPERADMIN, "data:acme/invoices", action))
                    .unwrap(),
                "superadmin may not {action} row data"
            );
            assert!(reject_structural_write(SUPERADMIN, action).is_err());
        }
        // Admin designs the system and is not the restore path, so it stays
        // read-only on every row. An import grant would open the bulk load
        // without changing that.
        assert!(reject_structural_write(ADMIN, action::INSERT).is_err());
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
    async fn a_table_denial_lowers_it_below_the_profile_default() {
        let e = enforcer_with(
            &[
                ("clerk", "data:acme/*", action::READ),
                ("clerk", "data:acme/*", action::INSERT),
                ("clerk", "data:acme/*", action::DELETE),
                ("clerk", "data:acme/invoices", action::DENY_DELETE),
                ("clerk", "data:acme/invoices", action::DENY_INSERT),
            ],
            &[("junior", "clerk")],
        )
        .await;
        for role in ["clerk", "junior"] {
            assert!(allowed(&e, role, "data:acme/invoices", action::READ).unwrap());
            assert!(!allowed(&e, role, "data:acme/invoices", action::INSERT).unwrap());
            assert!(!allowed(&e, role, "data:acme/invoices", action::DELETE).unwrap());
            // Other and later tables keep following the default.
            assert!(allowed(&e, role, "data:acme/payments", action::INSERT).unwrap());
            assert!(allowed(&e, role, "data:acme/anything_new", action::DELETE).unwrap());
        }
        // A table denial does not close the profile-wide check.
        assert!(allowed(&e, "clerk", "data:acme/*", action::INSERT).unwrap());
    }

    #[tokio::test]
    async fn a_child_role_can_deny_what_its_parent_allows_without_changing_the_parent() {
        let e = enforcer_with(
            &[
                ("clerk", "data:acme/*", action::READ),
                ("junior", "data:acme/payments", action::DENY_READ),
            ],
            &[("junior", "clerk")],
        )
        .await;
        assert!(allowed(&e, "clerk", "data:acme/payments", action::READ).unwrap());
        assert!(!allowed(&e, "junior", "data:acme/payments", action::READ).unwrap());
        assert!(allowed(&e, "junior", "data:acme/invoices", action::READ).unwrap());
    }

    #[tokio::test]
    async fn journals_are_not_covered_by_table_grants() {
        let e = enforcer_with(&[("clerk", ALL_DATA, action::READ)], &[]).await;
        assert!(
            e.enforce(("clerk", "data:acme/invoices", action::READ))
                .unwrap()
        );
        assert!(!e.enforce(("clerk", "journal:acme", action::READ)).unwrap());
    }

    #[tokio::test]
    async fn a_data_grant_can_never_reach_a_structural_area() {
        let e = enforcer_with(&[("clerk", ALL_DATA, action::READ)], &[]).await;
        for area in [area::TABLE, area::ROLE, area::BACKUP] {
            assert!(!e.enforce(("clerk", area, MANAGE)).unwrap(), "{area}");
        }
    }

    #[tokio::test]
    async fn exchange_rate_data_is_withheld_until_granted_and_never_bundled_with_tables() {
        let e = enforcer_with(&[("clerk", ALL_DATA, action::READ)], &[]).await;

        // A role with the run of every table still cannot see rate conversions,
        // so an admin excludes them simply by not granting them.
        assert!(
            !e.enforce(("clerk", "exchange-rates:acme", action::READ))
                .unwrap()
        );

        let granted = enforcer_with(&[("analyst", "exchange-rates:acme", action::READ)], &[]).await;
        assert!(
            granted
                .enforce(("analyst", "exchange-rates:acme", action::READ))
                .unwrap()
        );
        assert!(
            !granted
                .enforce(("analyst", "exchange-rates:other", action::READ))
                .unwrap()
        );

        // superadmin reads it everywhere, like the rest of the data plane.
        assert!(
            e.enforce((SUPERADMIN, "exchange-rates:acme", action::READ))
                .unwrap()
        );
    }
}
