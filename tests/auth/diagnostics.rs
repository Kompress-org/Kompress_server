use common::proto::kompress::auth::{
    GetInternalErrorRequest, GrantPermissionRequest, ListInternalErrorsRequest,
    PermissionAction, RevokePermissionRequest,
};
use server::auth::{
    error::AuthError,
    handlers::roles::{grant_permission, revoke_permission},
    rbac,
};
use server::diagnostics::grpc::{get_internal_error, list_internal_errors};
use tonic::{Code, Request};
use uuid::Uuid;

use super::authenticated_request;

#[tokio::test]
#[serial_test::serial(db)]
async fn diagnostic_visibility_uses_existing_role_grants() {
    let db = crate::common::setup_isolated_db().await;
    sqlx::query("INSERT INTO roles (name, kind, built_in, parent) VALUES ('junior', 'data', false, 'accountant')")
        .execute(&db).await.unwrap();
    let admin = Uuid::new_v4();
    let superadmin = Uuid::new_v4();
    let accountant = Uuid::new_v4();
    let junior = Uuid::new_v4();
    let guest = Uuid::new_v4();
    for (id, role) in [
        (admin, "admin"),
        (superadmin, "superadmin"),
        (accountant, "accountant"),
        (junior, "junior"),
        (guest, "guest"),
    ] {
        sqlx::query("INSERT INTO users (id, username, role, timezone, phone_country) VALUES ($1, $2, $3, 'UTC', 'SK')")
            .bind(id).bind(format!("diagnostics-{id}")).bind(role).execute(&db).await.unwrap();
    }
    match rbac::init_rbac(&db).await {
        Ok(()) => {}
        Err(AuthError::ConfigError(message)) if message == "RBAC already initialized" => {
            rbac::reload(&db).await.unwrap()
        }
        Err(error) => panic!("RBAC initialization failed: {error}"),
    }
    let reference = Uuid::new_v4();
    let other = Uuid::new_v4();
    for id in [reference, other] {
        sqlx::query("INSERT INTO internal_errors (reference_id, user_id, detail) VALUES ($1, $2, 'actual database failure')")
            .bind(id).bind(admin).execute(&db).await.unwrap();
    }
    let lookup = |user, id: Uuid| {
        authenticated_request(
            user,
            GetInternalErrorRequest {
                reference_id: id.to_string(),
            },
        )
    };
    for user in [accountant, junior, guest, admin, superadmin] {
        assert_eq!(
            get_internal_error(&db, lookup(user, reference))
                .await
                .unwrap()
                .into_inner()
                .detail,
            "actual database failure"
        );
    }
    assert_eq!(
        get_internal_error(
            &db,
            Request::new(GetInternalErrorRequest {
                reference_id: reference.to_string()
            })
        )
        .await
        .unwrap_err()
        .code(),
        Code::Unauthenticated
    );
    assert_eq!(
        get_internal_error(
            &db,
            authenticated_request(
                guest,
                GetInternalErrorRequest {
                    reference_id: String::new()
                }
            )
        )
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        list_internal_errors(
            &db,
            authenticated_request(
                guest,
                ListInternalErrorsRequest {
                    reference_id: reference.to_string(),
                    ..Default::default()
                }
            )
        )
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        list_internal_errors(
            &db,
            authenticated_request(admin, ListInternalErrorsRequest::default())
        )
        .await
        .unwrap()
        .into_inner()
        .total_count,
        2
    );

    let exact = rbac::objects::internal_error_object(reference);
    for object in [exact, rbac::INTERNAL_ERROR_DETAILS.to_string()] {
        let permission = GrantPermissionRequest {
            role: "accountant".into(),
            object: object.clone(),
            action: PermissionAction::DenyRead as i32,
        };
        assert_eq!(
            grant_permission(&db, authenticated_request(guest, permission.clone()))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        let permissions = grant_permission(&db, authenticated_request(admin, permission))
            .await
            .unwrap()
            .into_inner();
        assert!(
            permissions
                .permissions
                .iter()
                .any(|permission| permission.object == object
                    && permission.action() == PermissionAction::DenyRead)
        );
        for user in [accountant, junior] {
            assert_eq!(
                get_internal_error(&db, lookup(user, reference))
                    .await
                    .unwrap_err()
                    .code(),
                Code::PermissionDenied
            );
            let result = get_internal_error(&db, lookup(user, other)).await;
            if object == rbac::INTERNAL_ERROR_DETAILS {
                assert_eq!(result.unwrap_err().code(), Code::PermissionDenied);
            } else {
                assert!(result.is_ok());
            }
        }
        for user in [guest, admin, superadmin] {
            assert!(
                get_internal_error(&db, lookup(user, reference))
                    .await
                    .is_ok()
            );
        }
        revoke_permission(
            &db,
            authenticated_request(
                admin,
                RevokePermissionRequest {
                    role: "accountant".into(),
                    object,
                    action: PermissionAction::DenyRead as i32,
                },
            ),
        )
        .await
        .unwrap();
        for user in [accountant, junior] {
            assert!(
                get_internal_error(&db, lookup(user, reference))
                    .await
                    .is_ok()
            );
        }
    }
}
