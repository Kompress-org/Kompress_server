// src/auth/handlers/mod.rs

pub mod login;
pub mod password;
pub mod register;
pub mod roles;
pub mod sessions;
pub mod timezone;
pub mod users;

pub(crate) fn password_error(error: crate::auth::identity::PasswordError) -> tonic::Status {
    match error {
        crate::auth::identity::PasswordError::TooLong => crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-3d80733d3d2f",
            &[("v0", common::password::MAX_PASSWORD_BYTES.to_string())],
        ),
        crate::auth::identity::PasswordError::Busy => {
            crate::i18n::status(tonic::Code::ResourceExhausted, "server-c97aa3201ce8")
        }
        error => crate::error::internal(error),
    }
}
