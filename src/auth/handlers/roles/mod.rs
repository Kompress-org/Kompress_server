// src/auth/handlers/roles/mod.rs
//
// Role and grant administration. Two rules run through every call here:
//
//   * the caller must hold the struct:role area (admin and superadmin do), and
//   * the target role must rank strictly below the caller's own role.
//
// The second rule is what stops an admin from minting another admin, editing
// superadmin, or promoting anyone past themselves. Combined with roles created
// at runtime always being data roles, it also means an admin can never acquire
// data access: taking a data role would mean giving up being an admin.

pub mod crud;
pub mod grants;
pub mod store;

pub use crud::{add_role, list_roles, remove_role};
pub use grants::{
    grant_permission, list_grantable_objects, list_role_permissions, revoke_permission,
};
pub(crate) use store::validate_role_name;
