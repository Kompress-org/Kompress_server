// src/auth/audit.rs
//
// The authentication and authorization audit trail.
//
// This is the one part of auth that cannot be added retroactively: a rewrite
// later can move a password into another table or put a session behind a
// refresh token, but nothing can reconstruct events that were never recorded.
// So it is written from the start, and it records failures as well as
// successes -- a run of refused logins is the only trace a password-guessing
// attempt leaves behind.
//
// Writes never fail a request. An audit insert that errors is logged at error
// level and the operation carries on: a full disk or a broken connection
// should not lock every user out of the system. If a deployment ever needs the
// opposite -- refuse to act rather than act unobserved -- [`record`] is the one
// place that changes.

use sqlx::PgPool;
use uuid::Uuid;

/// Everything worth a permanent record. Reads are deliberately absent: they
/// would drown the events that matter in traffic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::IntoStaticStr)]
pub enum AuthEvent {
    /// A password was accepted and a token minted.
    #[strum(serialize = "login_succeeded")]
    LoginSucceeded,
    #[strum(serialize = "ssh_key_login")]
    SshKeyLogin,
    #[strum(serialize = "ssh_primary_verified")]
    SshPrimaryVerified,
    #[strum(serialize = "ssh_key_registered")]
    SshKeyRegistered,
    #[strum(serialize = "ssh_key_removed")]
    SshKeyRemoved,
    #[strum(serialize = "totp_enabled")]
    TotpEnabled,
    #[strum(serialize = "totp_disabled")]
    TotpDisabled,
    #[strum(serialize = "second_factor_failed")]
    SecondFactorFailed,
    #[strum(serialize = "recovery_code_used")]
    RecoveryCodeUsed,
    #[strum(serialize = "recovery_codes_replaced")]
    RecoveryCodesReplaced,
    #[strum(serialize = "security_settings_changed")]
    SecuritySettingsChanged,
    #[strum(serialize = "other_sessions_revoked")]
    OtherSessionsRevoked,
    #[strum(serialize = "sensitive_action_verified")]
    SensitiveActionVerified,
    /// A login was refused, for any reason. The reason is in `detail`.
    #[strum(serialize = "login_failed")]
    LoginFailed,
    /// A user ended their own sessions. Recorded because a trail of logins with
    /// no logouts cannot answer the question an incident actually asks: was
    /// that session still live at the time?
    #[strum(serialize = "logged_out")]
    LoggedOut,
    /// Every token of one user was revoked by someone else -- an administrator
    /// evicting a leaked token or a departing account.
    #[strum(serialize = "sessions_revoked")]
    SessionsRevoked,
    #[strum(serialize = "device_session_revoked")]
    DeviceSessionRevoked,
    #[strum(serialize = "session_refresh_rejected")]
    SessionRefreshRejected,
    /// A user changed their own password. Also revokes every token they hold.
    #[strum(serialize = "password_changed")]
    PasswordChanged,
    /// An administrator reset another user's password. Also revokes every token
    /// the target holds.
    #[strum(serialize = "password_reset")]
    PasswordReset,
    /// Someone self-registered.
    #[strum(serialize = "user_registered")]
    UserRegistered,
    /// A data role was created.
    #[strum(serialize = "role_created")]
    RoleCreated,
    /// A role was removed.
    #[strum(serialize = "role_removed")]
    RoleRemoved,
    /// A grant was added to a role.
    #[strum(serialize = "permission_granted")]
    PermissionGranted,
    /// A grant was taken away from a role.
    #[strum(serialize = "permission_revoked")]
    PermissionRevoked,
    /// A user was moved to a different role.
    #[strum(serialize = "user_role_assigned")]
    UserRoleAssigned,
}

impl AuthEvent {
    pub fn as_str(self) -> &'static str {
        self.into()
    }
}

/// One record, built through the `actor_*`/`subject`/`detail` setters so a call
/// site only names the fields its event actually has.
#[derive(Debug, Default)]
pub struct AuthEventRecord {
    actor_user_id: Option<Uuid>,
    actor_name: Option<String>,
    actor_role: Option<String>,
    subject_user_id: Option<Uuid>,
    subject_name: Option<String>,
    detail: Option<String>,
}

impl AuthEventRecord {
    pub fn new() -> Self {
        Self::default()
    }

    /// The authenticated caller behind the action.
    pub fn actor(mut self, user_id: Uuid, role: impl Into<String>) -> Self {
        self.actor_user_id = Some(user_id);
        self.actor_role = Some(role.into());
        self
    }

    /// The identifier an unauthenticated caller presented. Recorded as given,
    /// because on a failed login it is the only thing known about them.
    pub fn actor_name(mut self, name: impl Into<String>) -> Self {
        self.actor_name = Some(name.into());
        self
    }

    /// The user the action was performed on.
    pub fn subject_user(mut self, user_id: Uuid, username: impl Into<String>) -> Self {
        self.subject_user_id = Some(user_id);
        self.subject_name = Some(username.into());
        self
    }

    /// The role or object the action was performed on.
    pub fn subject_name(mut self, name: impl Into<String>) -> Self {
        self.subject_name = Some(name.into());
        self
    }

    pub fn detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }
}

/// Writes one event. Never returns an error: see the module header.
pub async fn record(pool: &PgPool, event: AuthEvent, succeeded: bool, entry: AuthEventRecord) {
    let result = sqlx::query!(
        r#"
        INSERT INTO auth_events (
            event, succeeded,
            actor_user_id, actor_name, actor_role,
            subject_user_id, subject_name,
            detail
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        "#,
        event.as_str(),
        succeeded,
        entry.actor_user_id,
        entry.actor_name.as_deref(),
        entry.actor_role.as_deref(),
        entry.subject_user_id,
        entry.subject_name.as_deref(),
        entry.detail.as_deref(),
    )
    .execute(pool)
    .await;

    if let Err(error) = result {
        // Loud, because an audit trail with a silent hole in it is worse than
        // one that is known to be incomplete.
        tracing::error!(
            event = event.as_str(),
            succeeded,
            %error,
            "failed to write auth audit event"
        );
    }
}

/// Records a success.
pub async fn succeeded(pool: &PgPool, event: AuthEvent, entry: AuthEventRecord) {
    record(pool, event, true, entry).await;
}

/// Records a refusal. `detail` says why, in the words the operator will read
/// months later.
pub async fn failed(pool: &PgPool, event: AuthEvent, entry: AuthEventRecord) {
    record(pool, event, false, entry).await;
}
