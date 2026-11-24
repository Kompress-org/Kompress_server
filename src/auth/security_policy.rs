use crate::{
    connection_management::sessions,
    ssh_auth::{flows::Binding, service::binding},
};
use common::proto::komp_ac::auth::{
    AuthenticationGroup, AuthenticationMethod as Method, AuthenticationPolicy, SecuritySettings,
};
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, PgPool};
use tonic::{Request, Status};
use uuid::Uuid;

const RECENT_SECONDS: i64 = 300;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Methods(u8);
impl Methods {
    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
    pub fn with(self, method: Method) -> Self {
        Self(self.0 | Self::one(method).0)
    }
    pub fn without(self, method: Method) -> Self {
        Self(self.0 & !Self::one(method).0)
    }
    pub fn one(method: Method) -> Self {
        Self(match method {
            Method::Password => 1,
            Method::Ssh => 2,
            Method::Totp => 4,
            Method::Unspecified => 0,
        })
    }
    fn list(self) -> Vec<i32> {
        [Method::Password, Method::Ssh, Method::Totp]
            .into_iter()
            .filter(|m| self.contains(Self::one(*m)))
            .map(|m| m as i32)
            .collect()
    }
}
#[derive(Clone, Debug)]
pub struct Rule(Vec<Methods>);
impl Rule {
    pub fn parse(policy: &AuthenticationPolicy) -> Result<Self, Status> {
        Self::from_values(
            &policy
                .groups
                .iter()
                .map(|group| group.methods.clone())
                .collect::<Vec<_>>(),
        )
    }
    fn from_values(values: &[Vec<i32>]) -> Result<Self, Status> {
        if values.len() > 32 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-d64362fe67da",
            ));
        }
        let mut groups = Vec::new();
        for group in values {
            if group.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-f6363b4f5c4f",
                ));
            }
            let mut methods = Methods::default();
            for value in group {
                let method = Method::try_from(*value).map_err(|_| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-16cf7d790073")
                })?;
                if method == Method::Unspecified || methods.contains(Methods::one(method)) {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-791a4580c654",
                    ));
                }
                methods = methods.with(method);
            }
            if groups.contains(&methods) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-3aff5942204d",
                ));
            }
            groups.push(methods);
        }
        Ok(Self(groups))
    }
    pub fn satisfied(&self, verified: Methods) -> bool {
        self.0.is_empty() || self.0.iter().any(|group| verified.contains(*group))
    }
    pub fn and(&self, other: &Self) -> Self {
        if self.0.is_empty() {
            return other.clone();
        }
        if other.0.is_empty() {
            return self.clone();
        }
        let mut groups = Vec::new();
        for left in &self.0 {
            for right in &other.0 {
                let group = Methods(left.0 | right.0);
                if !groups.contains(&group) {
                    groups.push(group);
                }
            }
        }
        Self(
            groups
                .iter()
                .copied()
                .filter(|group| {
                    !groups
                        .iter()
                        .any(|smaller| group != smaller && group.contains(*smaller))
                })
                .collect(),
        )
    }
    pub fn contract(&self) -> AuthenticationPolicy {
        AuthenticationPolicy {
            groups: self
                .values()
                .into_iter()
                .map(|methods| AuthenticationGroup { methods })
                .collect(),
        }
    }
    pub fn values(&self) -> Vec<Vec<i32>> {
        self.0.iter().map(|group| group.list()).collect()
    }
}

pub struct Policies {
    pub minimum_login: Rule,
    pub minimum_sensitive: Rule,
    pub selected_login: Option<Rule>,
    pub selected_sensitive: Option<Rule>,
    pub login: Rule,
    pub sensitive: Rule,
    pub available: Methods,
}
pub async fn load(connection: &mut PgConnection, user: Uuid) -> Result<Policies, Status> {
    let (login, sensitive): (
        sqlx::types::Json<Vec<Vec<i32>>>,
        sqlx::types::Json<Vec<Vec<i32>>>,
    ) = sqlx::query!(
        r#"SELECT login_groups AS "login_groups: sqlx::types::Json<Vec<Vec<i32>>>", sensitive_groups AS "sensitive_groups: sqlx::types::Json<Vec<Vec<i32>>>" FROM auth_security_policy WHERE singleton FOR SHARE"#,
    )
    .fetch_one(&mut *connection)
    .await
    .map(|row| (row.login_groups, row.sensitive_groups))
    .map_err(crate::error::internal)?;
    let selected: Option<(
        Option<sqlx::types::Json<Vec<Vec<i32>>>>,
        Option<sqlx::types::Json<Vec<Vec<i32>>>>,
    )> = sqlx::query!(
        r#"SELECT login_groups AS "login_groups: sqlx::types::Json<Vec<Vec<i32>>>", sensitive_groups AS "sensitive_groups: sqlx::types::Json<Vec<Vec<i32>>>" FROM auth_user_policy WHERE user_id = $1"#,
        user,
    )
    .fetch_optional(&mut *connection)
    .await
    .map(|row| row.map(|row| (row.login_groups, row.sensitive_groups)))
    .map_err(crate::error::internal)?;
    let (password, ssh, totp): (bool, bool, bool) = sqlx::query!(
        r#"SELECT password_hash IS NOT NULL AS "password!",
                EXISTS (SELECT 1 FROM auth_ssh_keys WHERE user_id = $1) AS "ssh!",
                EXISTS (SELECT 1 FROM auth_totp WHERE user_id = $1 AND secret IS NOT NULL) AS "totp!"
         FROM users WHERE id = $1"#,
        user,
    )
    .fetch_one(connection)
    .await
    .map(|row| (row.password, row.ssh, row.totp))
    .map_err(crate::error::internal)?;
    let minimum_login = Rule::from_values(&login.0)?;
    let minimum_sensitive = Rule::from_values(&sensitive.0)?;
    let (selected_login, selected_sensitive) = selected.unwrap_or_default();
    let selected_login = selected_login
        .as_ref()
        .map(|groups| Rule::from_values(&groups.0))
        .transpose()?;
    let selected_sensitive = selected_sensitive
        .as_ref()
        .map(|groups| Rule::from_values(&groups.0))
        .transpose()?;
    let login = selected_login
        .as_ref()
        .map_or_else(|| minimum_login.clone(), |rule| minimum_login.and(rule));
    let sensitive = selected_sensitive.as_ref().map_or_else(
        || minimum_sensitive.clone(),
        |rule| minimum_sensitive.and(rule),
    );
    let mut available = Methods::default();
    for (present, method) in [
        (password, Method::Password),
        (ssh, Method::Ssh),
        (totp, Method::Totp),
    ] {
        if present {
            available = available.with(method);
        }
    }
    Ok(Policies {
        minimum_login,
        minimum_sensitive,
        selected_login,
        selected_sensitive,
        login,
        sensitive,
        available,
    })
}

#[derive(Clone, Copy)]
pub enum Access {
    Everyday,
    Sensitive,
}
pub async fn verified(
    connection: &mut PgConnection,
    actor: Binding,
    access: Access,
) -> Result<Methods, Status> {
    let row: Option<(Option<jiff_sqlx::Timestamp>, Option<jiff_sqlx::Timestamp>, Option<jiff_sqlx::Timestamp>)> = sqlx::query!(
        r#"SELECT s.password_verified_at AS "password_verified_at: jiff_sqlx::Timestamp",
                CASE WHEN EXISTS (SELECT 1 FROM auth_ssh_keys k WHERE k.id = s.verified_ssh_key_id AND k.user_id = s.user_id) THEN s.ssh_verified_at END AS "ssh_verified_at?: jiff_sqlx::Timestamp",
                s.second_factor_verified_at AS "second_factor_verified_at: jiff_sqlx::Timestamp"
         FROM connection_sessions s JOIN server_identity i ON i.singleton AND i.instance_id = s.server_id
         JOIN users u ON u.id = s.user_id AND u.token_epoch = s.epoch
         WHERE s.id = $1 AND s.user_id = $2 AND s.epoch = $3 AND s.revoked_at IS NULL
             AND s.expires_at > $4 AND (s.idle_seconds IS NULL OR s.last_activity_at + make_interval(secs => s.idle_seconds::DOUBLE PRECISION) > $4)"#,
        actor.session, actor.user, actor.epoch, sessions::now().to_sqlx() as _)
        .fetch_optional(connection).await
        .map(|row| row.map(|row| (row.password_verified_at, row.ssh_verified_at, row.second_factor_verified_at)))
        .map_err(crate::error::internal)?;
    let (password, ssh, totp) = row
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-51db2eb9009e"))?;
    let since = match access {
        Access::Everyday => jiff::Timestamp::MIN,
        Access::Sensitive => sessions::now()
            .checked_sub(jiff::SignedDuration::from_secs(RECENT_SECONDS))
            .map_err(crate::error::internal)?,
    };
    let mut verified = Methods::default();
    for (time, method) in [
        (password, Method::Password),
        (ssh, Method::Ssh),
        (totp, Method::Totp),
    ] {
        if time.is_some_and(|time| time.to_jiff() > since) {
            verified = verified.with(method);
        }
    }
    Ok(verified)
}
pub async fn require_on(
    connection: &mut PgConnection,
    actor: Binding,
    access: Access,
    enrollment: bool,
) -> Result<(), Status> {
    let policy = load(connection, actor.user).await?;
    let verified = verified(connection, actor, access).await?;
    let verified = Methods(verified.0 & policy.available.0);
    let rule = match access {
        Access::Everyday => &policy.login,
        Access::Sensitive => &policy.sensitive,
    };
    if rule.satisfied(verified) {
        return Ok(());
    }
    if enrollment && !rule.satisfied(policy.available) && verified.contains(policy.available) {
        return Ok(());
    }
    Err(Status::failed_precondition(match access {
        Access::Everyday => {
            "Complete the required verification or authentication setup in Account Security to access the app"
        }
        Access::Sensitive => {
            "Verify the required methods in Account Security, then retry within five minutes"
        }
    }))
}
pub async fn require<T>(pool: &PgPool, request: &Request<T>) -> Result<(), Status> {
    require_on(
        &mut *pool.acquire().await.map_err(crate::error::internal)?,
        binding(request)?,
        Access::Sensitive,
        false,
    )
    .await
}
pub async fn verify_password_on(
    connection: &mut PgConnection,
    actor: Binding,
    supplied: &str,
) -> Result<(), Status> {
    if supplied.is_empty() {
        return Ok(());
    }
    if supplied.len() > 1024 {
        return Err(crate::i18n::status(
            tonic::Code::PermissionDenied,
            "server-6958aed8d429",
        ));
    }
    let hash: Option<String> = sqlx::query_scalar!("SELECT password_hash FROM users WHERE id = $1", actor.user)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    let Some(hash) = hash else {
        return Err(crate::i18n::status(
            tonic::Code::PermissionDenied,
            "server-80e300a7a332",
        ));
    };
    if !crate::auth::identity::verify_password(supplied, &hash)
        .await
        .map_err(crate::error::internal)?
    {
        return Err(crate::i18n::status(
            tonic::Code::PermissionDenied,
            "server-6958aed8d429",
        ));
    }
    sqlx::query!(
        "UPDATE connection_sessions SET password_verified_at = $2 WHERE id = $1",
        actor.session,
        sessions::now().to_sqlx() as _,
    )
    .execute(connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}
pub async fn authorize<T>(
    pool: &PgPool,
    request: &Request<T>,
    password: &str,
    enrollment: bool,
) -> Result<(), Status> {
    let actor = binding(request)?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    sqlx::query!("SELECT id FROM users WHERE id = $1 FOR UPDATE", actor.user)
        .fetch_optional(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    verify_password_on(&mut tx, actor, password).await?;
    require_on(&mut tx, actor, Access::Sensitive, enrollment).await?;
    tx.commit().await.map_err(crate::error::internal)
}
pub async fn ensure_removal(
    connection: &mut PgConnection,
    user: Uuid,
    method: Method,
) -> Result<(), Status> {
    let policy = load(connection, user).await?;
    let remaining = policy.available.without(method);
    if !policy.login.satisfied(remaining) || !policy.sensitive.satisfied(remaining) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-472b7db6d7a0",
        ));
    }
    Ok(())
}
pub async fn settings_on(
    connection: &mut PgConnection,
    actor: Option<Binding>,
    can_edit: bool,
) -> Result<SecuritySettings, Status> {
    let global = crate::connection_management::policy::Policy::load(connection).await?;
    let limits = common::proto::komp_ac::auth::SessionLimits {
        allow_persistent_sign_in: global.allow_persistent,
        idle_timeout_seconds: global.idle,
        reauthenticate_after_seconds: global.reauthenticate,
        refresh_unused_seconds: global.refresh_unused,
    };
    let Some(actor) = actor else {
        let mut settings = crate::connection_management::policy::Policy::load(connection)
            .await?
            .settings(false);
        let (login, sensitive): (sqlx::types::Json<Vec<Vec<i32>>>, sqlx::types::Json<Vec<Vec<i32>>>) = sqlx::query!(r#"SELECT login_groups AS "login_groups: sqlx::types::Json<Vec<Vec<i32>>>", sensitive_groups AS "sensitive_groups: sqlx::types::Json<Vec<Vec<i32>>>" FROM auth_security_policy WHERE singleton FOR SHARE"#)
            .fetch_one(connection).await.map(|row| (row.login_groups, row.sensitive_groups)).map_err(crate::error::internal)?;
        settings.minimum_login_policy = Some(Rule::from_values(&login.0)?.contract());
        settings.minimum_sensitive_policy = Some(Rule::from_values(&sensitive.0)?.contract());
        settings.server_limits = Some(limits);
        return Ok(settings);
    };
    let mut settings =
        crate::connection_management::policy::Policy::load_for(connection, actor.user)
            .await?
            .settings(can_edit);
    settings.server_limits = Some(limits);
    let policy = load(connection, actor.user).await?;
    let recent = verified(connection, actor, Access::Sensitive).await?;
    let everyday = verified(connection, actor, Access::Everyday).await?;
    settings.login_policy = policy.selected_login.map(|p| p.contract());
    settings.sensitive_policy = policy.selected_sensitive.map(|p| p.contract());
    settings.minimum_login_policy = Some(policy.minimum_login.contract());
    settings.minimum_sensitive_policy = Some(policy.minimum_sensitive.contract());
    settings.effective_login_policy = Some(policy.login.contract());
    settings.effective_sensitive_policy = Some(policy.sensitive.contract());
    settings.available_methods = policy.available.list();
    settings.verified_methods = Methods(recent.0 & policy.available.0).list();
    settings.login_satisfied = policy
        .login
        .satisfied(Methods(everyday.0 & policy.available.0));
    settings.sensitive_satisfied = policy
        .sensitive
        .satisfied(Methods(recent.0 & policy.available.0));
    Ok(settings)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn alternatives_and_required_methods_are_distinct() {
        let rule = Rule::from_values(&[vec![1, 3], vec![2, 3]]).unwrap();
        assert!(rule.satisfied(Methods::one(Method::Password).with(Method::Totp)));
        assert!(rule.satisfied(Methods::one(Method::Ssh).with(Method::Totp)));
        assert!(!rule.satisfied(Methods::one(Method::Password).with(Method::Ssh)));
    }
    #[test]
    fn personal_preferences_cannot_weaken_minimums() {
        let minimum = Rule::from_values(&[vec![1, 3], vec![2, 3]]).unwrap();
        let choice = Rule::from_values(&[vec![2]]).unwrap();
        assert_eq!(minimum.and(&choice).values(), vec![vec![2, 3]]);
    }

    #[test]
    fn empty_policy_requires_nothing_and_combines_as_identity() {
        let empty = Rule::from_values(&[]).unwrap();
        let choice = Rule::from_values(&[vec![2]]).unwrap();
        assert!(empty.satisfied(Methods::default()));
        assert!(
            Rule::parse(&empty.contract())
                .unwrap()
                .satisfied(Methods::default())
        );
        assert!(empty.and(&empty).satisfied(Methods::default()));
        assert!(!empty.and(&choice).satisfied(Methods::default()));
        assert!(!choice.and(&empty).satisfied(Methods::default()));
        assert!(empty.and(&choice).satisfied(Methods::one(Method::Ssh)));
        assert_eq!(empty.and(&choice).values(), choice.values());
        assert_eq!(choice.and(&empty).values(), choice.values());
    }
    #[test]
    fn invalid_empty_and_duplicate_groups_are_rejected() {
        for values in [
            vec![vec![]],
            vec![vec![0]],
            vec![vec![99]],
            vec![vec![1, 1]],
            vec![vec![1, 3], vec![3, 1]],
        ] {
            assert!(Rule::from_values(&values).is_err());
        }
    }
    #[test]
    fn merging_groups_preserves_both_requirements_for_every_method_set() {
        let left = Rule::from_values(&[vec![1], vec![2, 3]]).unwrap();
        let right = Rule::from_values(&[vec![3], vec![1, 2]]).unwrap();
        let merged = left.and(&right);
        for available in 0..8 {
            let verified = Methods(available);
            assert_eq!(
                merged.satisfied(verified),
                left.satisfied(verified) && right.satisfied(verified)
            );
        }
        assert_eq!(
            Rule::parse(&merged.contract()).unwrap().values(),
            merged.values()
        );
    }
}
