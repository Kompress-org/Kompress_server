// src/auth/handlers/mod.rs

pub mod bootstrap;
pub mod login;
pub mod register;
pub mod roles;
pub mod timezone;
pub mod users;

fn password_error(error: crate::auth::identity::PasswordError) -> tonic::Status {
    match error {
        crate::auth::identity::PasswordError::Busy => tonic::Status::resource_exhausted(
            "Password processing capacity is exhausted; try again later",
        ),
        error => crate::shared::error::internal(error),
    }
}
