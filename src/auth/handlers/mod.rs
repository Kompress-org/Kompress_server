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
        crate::auth::identity::PasswordError::Busy => {
            crate::i18n::status(tonic::Code::ResourceExhausted, "server-c97aa3201ce8")
        }
        error => crate::error::internal(error),
    }
}
