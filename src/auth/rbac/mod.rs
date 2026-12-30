// src/auth/rbac/mod.rs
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
//                      data. Bulk transfer is the exception, and it is not a
//                      row write: an import authorizes `import` alone, so a
//                      structural role can be handed one without ever holding
//                      `insert`. superadmin holds `import` on everything from
//                      the base policy; an admin holds it wherever a superadmin
//                      granted it. superadmin additionally reads all data and
//                      owns backups (a dump is every row, so admin cannot take
//                      one).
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
//   templates:<profile>        designs saved only in one profile
//   journal:*                  every profile's journal
//   exchange-rates:<profile>              Conversion previews and evidence, one profile
//   exchange-rates:*                      Exchange-rate conversion data everywhere
//   diagnostics:internal-errors            Restrict all diagnostic UUID lookups
//   diagnostics:internal-errors/<uuid>     Restrict one diagnostic UUID lookup
//
// `keyMatch` gives the wildcards their meaning, so a grant on `data:acme/*`
// automatically covers a table defined in `acme` tomorrow.
//
// The module is laid out so the layering is visible from the imports alone:
//
//   roles     the role vocabulary and the authority ranking
//   objects   the object namespace: how object strings are built and parsed
//   policy    the enforcer itself -- built from the database, asked questions
//   grants    the rules a proposed grant must satisfy
//   guard     the request-facing API the rest of the server calls

pub mod grants;
pub mod guard;
pub mod objects;
pub mod policy;
pub mod roles;

pub use grants::validate_grant_rules;
pub use guard::{
    allowed_table_actions, authorize, authorize_area, may_manage_area, authorize_exchange_rates, authorize_journal,
    authorize_journal_for_role, authorize_table, authorize_table_for_role,
    authorize_table_for_role_any, claims, configuration_tables, may_lookup_internal_error, may_lookup_internal_errors, may_read_any_in_profile,
    may_read_table, may_read_table_definition, may_see_object, may_see_table_definition, resolve_table_object,
    role_of, visible_table_definitions,
};
pub use objects::{
    ALL_DATA, ALL_EXCHANGE_RATES, ALL_JOURNALS, DATA_ACTIONS, DENY_ACTIONS, EXCHANGE_RATE_ACTIONS,
    INTERNAL_ERROR_DETAILS, MANAGE, STRUCTURAL_ACTIONS, WRITE_ACTIONS, action, area,
    exchange_rate_object, is_exchange_rate_object, is_grantable_object, journal_object,
    object_profile, object_table, profile_object, table_object, templates_object, TEMPLATE_ACTIONS,
};
pub use policy::{effective_permissions, enforce, init_rbac, reload};
pub use roles::{
    ADMIN, BUILT_IN_ROLES, GUEST, RoleKind, STRUCTURAL_ROLES, SUPERADMIN, is_structural, kind_of,
    outranks, rank,
};

pub(crate) use guard::{authorize_catalogue_on, authorize_catalogue_read_on};
