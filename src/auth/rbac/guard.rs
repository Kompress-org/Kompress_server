// src/auth/rbac/guard.rs
//
// The request-facing API. Everything outside `auth` authorizes through the
// functions here rather than reaching for the enforcer directly, so the policy
// engine underneath stays an implementation detail.

use sqlx::PgPool;
use std::collections::HashSet;
use tonic::{Request, Status};

use crate::auth::jwt::Claims;
use crate::auth::middleware::{AuthenticatedUser, VerifiedRole};
use crate::auth::rbac::objects::{
    MANAGE, WRITE_ACTIONS, action, exchange_rate_object, journal_object, profile_object,
    table_object,
};
use crate::auth::rbac::policy::enforce;
use crate::auth::rbac::roles::{SUPERADMIN, is_structural};

pub fn claims<T>(request: &Request<T>) -> Result<&Claims, Status> {
    request
        .extensions()
        .get::<Claims>()
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-3cef941d4635"))
}

/// The role the caller holds *now*, read from the row rather than from the
/// token, so a demotion takes effect on the caller's next request.
///
/// An authenticated request already carries the role its authentication read
/// from the row, in the same lookup that checked the token's epoch; only a
/// request that skipped authentication is looked up here.
pub async fn role_of<T>(pool: &PgPool, request: &Request<T>) -> Result<String, Status> {
    let claims = claims(request)?;
    // Only the integration tests put an AuthenticatedUser on a request; see its
    // definition. In a running server this branch is never taken.
    if let Some(user) = request.extensions().get::<AuthenticatedUser>() {
        return (user.id == claims.sub)
            .then(|| user.role.clone())
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::Unauthenticated, "server-f963597ebb8f")
            });
    }
    if let Some(verified) = request.extensions().get::<VerifiedRole>() {
        return (verified.user_id == claims.sub)
            .then(|| verified.role.clone())
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::Unauthenticated, "server-f963597ebb8f")
            });
    }
    let user_id = claims.sub;
    sqlx::query_scalar!("SELECT role FROM users WHERE id = $1", user_id)
        .fetch_optional(pool)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to load authenticated user: {error}"))
        })?
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-bb0bb8377cf2"))
}

fn denied(role: &str, object: &str, action: &str) -> Status {
    crate::i18n::status_args(
        tonic::Code::PermissionDenied,
        "server-template-f6aa7194180d",
        &[
            ("v0", format!("{}", role)),
            ("v1", format!("{}", action)),
            ("v2", format!("{}", object)),
        ],
    )
}

/// Checks an already-canonical object against the caller's role.
pub async fn authorize<T>(
    pool: &PgPool,
    request: &Request<T>,
    object: &str,
    action: &str,
) -> Result<(), Status> {
    let role = role_of(pool, request).await?;
    if enforce(&role, object, action).map_err(|e| crate::error::internal(e.to_string()))? {
        Ok(())
    } else {
        Err(denied(&role, object, action))
    }
}

/// Checks a structural area. Structural areas take only `MANAGE`.
pub async fn authorize_area<T>(
    pool: &PgPool,
    request: &Request<T>,
    area: &str,
) -> Result<(), Status> {
    authorize(pool, request, area, MANAGE).await
}

/// The decision [`authorize_area`] makes, for an already-loaded role.
pub fn may_manage_area(role: &str, area: &str) -> Result<bool, Status> {
    enforce(role, area, MANAGE).map_err(|e| crate::error::internal(e.to_string()))
}

/// Whether the role may retrieve a diagnostic by its exact reference.
pub fn may_lookup_internal_error(role: &str, reference_id: uuid::Uuid) -> Result<bool, Status> {
    super::policy::may_lookup_internal_error(role, reference_id)
        .map_err(|error| crate::error::internal(error.to_string()))
}

pub fn may_lookup_internal_errors(role: &str) -> Result<bool, Status> {
    super::policy::may_lookup_internal_errors(role)
        .map_err(|error| crate::error::internal(error.to_string()))
}

/// Rejects any attempt to write row data from a structural role. This is the
/// invariant that makes the two planes real, so it is checked in code rather
/// than expressed as policy.
///
/// The transfer actions are not row writes and never reach this check: a bulk
/// import authorizes `import` and nothing else, which is how an admin can be
/// granted one without ever holding `insert`.
///
/// Superadmin inserting rows is the one carve-out, and it is now only about
/// creating rows one at a time: the bulk load it was written for no longer
/// asks for `insert`. Updating and deleting stay refused for both structural
/// roles -- rewriting data that is already there is what the two planes exist
/// to keep apart.
pub(crate) fn reject_structural_write(role: &str, action: &str) -> Result<(), Status> {
    if role == SUPERADMIN && action == action::INSERT {
        return Ok(());
    }
    if is_structural(role) && WRITE_ACTIONS.contains(&action) {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-6eeb79c61dbb",
            &[("v0", format!("{}", role))],
        ));
    }
    Ok(())
}

/// A table that genuinely is not there. A caller who lacks permission gets a
/// permission error instead: table names are not secret in a single-company
/// deployment, and a truthful refusal is worth more than the disclosure it
/// avoids -- a masked denial reads as a missing table and sends whoever
/// investigates after the wrong problem.
fn unknown_table(profile: &str, table: &str) -> Status {
    crate::i18n::status_args(
        tonic::Code::NotFound,
        "server-template-0445977a74d3",
        &[("v0", format!("{}", table)), ("v1", format!("{}", profile))],
    )
}

async fn table_definition_object<'e>(
    pool: impl sqlx::PgExecutor<'e>,
    table_definition_id: i64,
) -> Result<Option<String>, Status> {
    let resolved = sqlx::query!(
        r#"
        SELECT schema.name AS profile, COALESCE(root.table_name, definition.table_name) AS "root!"
        FROM table_definitions definition
        JOIN schemas schema ON schema.id = definition.schema_id
        LEFT JOIN table_definitions root ON root.id = definition.root_table_definition_id
        WHERE definition.deleted = FALSE
          AND definition.id = $1
        "#,
        table_definition_id,
    )
    .fetch_optional(pool)
    .await
    .map(|row| row.map(|row| (row.profile, row.root)))
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to resolve table permission object: {error}"
        ))
    })?;

    Ok(resolved.map(|(profile, root)| table_object(&profile, &root)))
}

pub async fn may_read_table_definition(
    pool: &PgPool,
    role: &str,
    table_definition_id: i64,
) -> Result<bool, Status> {
    let Some(object) = table_definition_object(pool, table_definition_id).await? else {
        return Ok(false);
    };
    enforce(role, &object, action::READ).map_err(|error| crate::error::internal(error.to_string()))
}

/// Whether a role may see that a table exists, which is what the maps a client
/// navigates by are filtered on: the profile tree, the table catalog, and a
/// profile's details.
///
/// Reading rows is one reason to be shown a table, and holding a bulk transfer
/// on it is another -- nobody can pick an export target, or map CSV columns
/// onto a destination, that they are never shown. Being listed is all this
/// grants: the row data behind the table still takes `read`, checked where it
/// is served.
pub async fn may_see_table_definition(
    pool: &PgPool,
    role: &str,
    table_definition_id: i64,
) -> Result<bool, Status> {
    let Some(object) = table_definition_object(pool, table_definition_id).await? else {
        return Ok(false);
    };
    may_see_object(role, &object)
}

/// Which of `table_definition_ids` a role may see: [`may_see_table_definition`]
/// for many tables, resolved in one query.
pub async fn visible_table_definitions(
    pool: &PgPool,
    role: &str,
    table_definition_ids: &[i64],
) -> Result<HashSet<i64>, Status> {
    permitted_definitions(pool, table_definition_ids, |object| may_see_object(role, object)).await
}

/// A stream, like a row read, requires read permission on the family root.
/// A table visible only for import or export must not receive events.
pub(crate) async fn readable_table_definitions(
    pool: &PgPool,
    role: &str,
    table_definition_ids: &[i64],
) -> Result<HashSet<i64>, Status> {
    permitted_definitions(pool, table_definition_ids, |object| {
        enforce(role, object, action::READ).map_err(|error| crate::error::internal(error.to_string()))
    }).await
}

async fn permitted_definitions(
    pool: &PgPool,
    table_definition_ids: &[i64],
    permitted: impl Fn(&str) -> Result<bool, Status>,
) -> Result<HashSet<i64>, Status> {
    let resolved = sqlx::query!(
        r#"
        SELECT definition.id, schema.name AS profile, COALESCE(root.table_name, definition.table_name) AS "root!"
        FROM table_definitions definition
        JOIN schemas schema ON schema.id = definition.schema_id
        LEFT JOIN table_definitions root ON root.id = definition.root_table_definition_id
        WHERE definition.deleted = FALSE
          AND definition.id = ANY($1)
        "#,
        table_definition_ids,
    )
    .fetch_all(pool)
    .await
    .map(|rows| rows.into_iter().map(|row| (row.id, row.profile, row.root)).collect::<Vec<_>>())
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to resolve table permission object: {error}"
        ))
    })?;

    let mut visible = HashSet::with_capacity(resolved.len());
    for (table_definition_id, profile, root) in resolved {
        if permitted(&table_object(&profile, &root))? {
            visible.insert(table_definition_id);
        }
    }
    Ok(visible)
}

/// The decision [`may_see_table_definition`] makes, for an already-resolved object.
pub fn may_see_object(role: &str, object: &str) -> Result<bool, Status> {
    for act in [action::READ, action::EXPORT, action::IMPORT] {
        if enforce(role, object, act).map_err(|error| crate::error::internal(error.to_string()))? {
            return Ok(true);
        }
    }
    Ok(false)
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
    let canonical = common::alias::canonical_table_name(table);
    let resolved = sqlx::query_as::<_, (String, String)>(
        "SELECT schema_meta.name, COALESCE(root.table_name, definition.table_name)
         FROM table_definitions definition
         JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
         LEFT JOIN table_definitions root ON root.id = definition.root_table_definition_id
         WHERE definition.deleted = FALSE
           AND definition.canonical_table_name = $2
           AND (schema_meta.name = $1 OR definition.is_global = TRUE)
         ORDER BY definition.is_global ASC
         LIMIT 1",
    )
    .bind(profile)
    .bind(canonical)
    .fetch_optional(pool)
    .await
    .map_err(|e| {
        crate::error::internal(format!("Failed to resolve table permission object: {e}"))
    })?;
    Ok(resolved.map(|(profile, root)| table_object(&profile, &root)))
}

/// The check every data-plane handler makes: resolve the table to its family
/// root, refuse structural writers outright, then enforce.
///
/// A refusal always says it is a refusal, and names the object and action, so
/// the person reading the error learns what grant they are missing.
pub async fn authorize_table<T>(
    pool: &PgPool,
    request: &Request<T>,
    profile: &str,
    table: &str,
    action: &str,
) -> Result<(), Status> {
    let role = role_of(pool, request).await?;
    authorize_table_for_role(pool, &role, profile, table, action).await
}

/// The accounting storage relations that make a table a configuration table.
const CONFIGURATION_RELATIONS: [&str; 3] =
    ["transfer_settings", "rounding_rules", "rounding_accounts"];

/// Checks a table family root against an already-loaded role.
pub async fn authorize_table_for_role(
    pool: &PgPool,
    role: &str,
    profile: &str,
    table: &str,
    action: &str,
) -> Result<(), Status> {
    if role == SUPERADMIN && action == action::UPDATE {
        let configuration: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             JOIN table_storage_bindings storage ON storage.table_definition_id = definition.id
             WHERE definition.deleted = FALSE
               AND profile.name = $1 AND definition.canonical_table_name = $2
               AND storage.owner_module = 'accounting'
               AND storage.storage->>'relation' = ANY($3)) AS "exists!""#,
            profile, common::alias::canonical_table_name(table), &CONFIGURATION_RELATIONS[..] as _,
        ).fetch_one(pool).await.map_err(crate::error::internal)?;
        if configuration {
            return Ok(());
        }
    }
    reject_structural_write(role, action)?;

    let Some(object) = resolve_table_object(pool, profile, table).await? else {
        return Err(unknown_table(profile, table));
    };
    if enforce(role, &object, action).map_err(|e| crate::error::internal(e.to_string()))? {
        Ok(())
    } else {
        Err(denied(role, &object, action))
    }
}

/// The canonical names of a profile's configuration tables, the ones superadmin
/// may update under the exception in [`authorize_table_for_role`].
pub async fn configuration_tables(pool: &PgPool, profile: &str) -> Result<HashSet<String>, Status> {
    let names = sqlx::query_scalar!(
        r#"SELECT definition.canonical_table_name AS "canonical_table_name!" FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         JOIN table_storage_bindings storage ON storage.table_definition_id = definition.id
         WHERE definition.deleted = FALSE
           AND profile.name = $1
           AND storage.owner_module = 'accounting'
           AND storage.storage->>'relation' = ANY($2)"#,
        profile,
        &CONFIGURATION_RELATIONS[..] as _,
    )
    .fetch_all(pool)
    .await
    .map_err(crate::error::internal)?;
    Ok(names.into_iter().collect())
}

/// Which of `actions` [`authorize_table_for_role`] would allow on a table, given
/// its resolved `object` and whether it is in [`configuration_tables`].
pub fn allowed_table_actions<'a>(
    role: &str,
    object: &str,
    configuration: bool,
    actions: &[&'a str],
) -> Result<Vec<&'a str>, Status> {
    let mut allowed = Vec::new();
    for &action in actions {
        let decision = (role == SUPERADMIN && action == action::UPDATE && configuration)
            || (reject_structural_write(role, action).is_ok()
                && enforce(role, object, action)
                    .map_err(|e| crate::error::internal(e.to_string()))?);
        if decision {
            allowed.push(action);
        }
    }
    Ok(allowed)
}

pub(crate) async fn authorize_table_read_for_role(
    pool: &PgPool,
    role: &str,
    profile: &str,
    table: &str,
) -> Result<crate::catalog::shared::table_resolution::ResolvedTable, Status> {
    let canonical = common::alias::canonical_table_name(table);
    let row = sqlx::query_as::<_, (i64, String, i64, String, bool, String)>(
        "SELECT schema_meta.id, schema_meta.name,
                definition.id, definition.table_name, definition.is_global,
                COALESCE(root.table_name, definition.table_name)
         FROM table_definitions definition
         JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
         LEFT JOIN table_definitions root ON root.id = definition.root_table_definition_id
         WHERE definition.deleted = FALSE
           AND definition.canonical_table_name = $2
           AND (schema_meta.name = $1 OR definition.is_global = TRUE)
         ORDER BY definition.is_global ASC
         LIMIT 1",
    )
    .bind(profile)
    .bind(canonical)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Table resolution failed: {error}")))?
    .ok_or_else(|| unknown_table(profile, table))?;
    let (schema_id, schema_name, table_definition_id, table_name, is_global, root) = row;
    let object = table_object(&schema_name, &root);
    if enforce(role, &object, action::READ).map_err(|e| crate::error::internal(e.to_string()))? {
        Ok(crate::catalog::shared::table_resolution::ResolvedTable {
            schema_id,
            schema_name,
            table_definition_id,
            table_name,
            is_global,
        })
    } else {
        Err(denied(role, &object, action::READ))
    }
}

/// Checks whether a role may perform at least one of the supplied actions on a
/// table family. This is for table-scoped supporting operations shared by more
/// than one data capability, such as consuming scripts while reading, inserting,
/// or updating rows.
pub async fn authorize_table_for_role_any(
    pool: &PgPool,
    role: &str,
    profile: &str,
    table: &str,
    actions: &[&str],
) -> Result<(), Status> {
    let Some(object) = resolve_table_object(pool, profile, table).await? else {
        return Err(unknown_table(profile, table));
    };

    for action in actions {
        if reject_structural_write(role, action).is_ok()
            && enforce(role, &object, action)
                .map_err(|error| crate::error::internal(error.to_string()))?
        {
            return Ok(());
        }
    }

    Err(denied(role, &object, &actions.join(" or ")))
}

/// Journal access for one profile. Journals are their own object namespace so
/// that a grant on a profile's tables does not silently include its ledger.
pub async fn authorize_journal<T>(
    pool: &PgPool,
    request: &Request<T>,
    profile: &str,
    action: &str,
) -> Result<(), Status> {
    let role = role_of(pool, request).await?;
    authorize_journal_for_role(&role, profile, action)
}

pub fn authorize_journal_for_role(role: &str, profile: &str, action: &str) -> Result<(), Status> {
    reject_structural_write(&role, action)?;
    let object = journal_object(profile);

    if enforce(&role, &object, action).map_err(|e| crate::error::internal(e.to_string()))? {
        Ok(())
    } else {
        Err(denied(&role, &object, action))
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
    enforce(role, &object, action::READ).map_err(|e| crate::error::internal(e.to_string()))
}

/// Exchange-rate previews and evidence for one profile.
pub async fn authorize_exchange_rates<T>(
    pool: &PgPool,
    request: &Request<T>,
    profile: &str,
) -> Result<(), Status> {
    let role = role_of(pool, request).await?;
    let object = exchange_rate_object(profile);

    if enforce(&role, &object, action::READ).map_err(|e| crate::error::internal(e.to_string()))? {
        Ok(())
    } else {
        Err(denied(&role, &object, action::READ))
    }
}

/// Whether a role may see anything at all in a profile. Used to reject a
/// listing outright before doing per-table work.
pub fn may_read_any_in_profile(role: &str, profile: &str) -> Result<bool, Status> {
    // A per-table grant does not satisfy this, so callers that can filter
    // should filter instead of relying on it.
    enforce(role, &profile_object(profile), action::READ)
        .map_err(|e| crate::error::internal(e.to_string()))
}

/// Authorize a catalogue without acquiring another connection while a report holds a transaction.
pub(crate) async fn authorize_catalogue_read_on(
    connection: &mut sqlx::PgConnection,
    role: &str,
    id: i64,
) -> Result<(), Status> {
    authorize_catalogue_on(connection, role, id, action::READ).await
}

pub(crate) async fn authorize_catalogue_on(
    connection: &mut sqlx::PgConnection,
    role: &str,
    id: i64,
    action: &str,
) -> Result<(), Status> {
    reject_structural_write(role, action)?;
    let object = table_definition_object(connection, id)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::PermissionDenied, "server-289a253ce037"))?;
    if enforce(role, &object, action).map_err(crate::error::internal)? {
        Ok(())
    } else {
        Err(denied(role, &object, action))
    }
}
