// src/auth/handlers/mod.rs

pub mod login;
pub mod password;
pub mod register;
pub mod roles;
pub mod sessions;
pub mod timezone;
pub mod users;

fn password_error(error: crate::auth::identity::PasswordError) -> tonic::Status {
    match error {
        crate::auth::identity::PasswordError::Busy => tonic::Status::resource_exhausted(
            "Password processing capacity is exhausted; try again later",
        ),
        error => crate::error::internal(error),
    }
}
