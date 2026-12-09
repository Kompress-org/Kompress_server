use common::proto::kompress::auth::SecuritySettings;
use sqlx::PgConnection;
use tonic::Status;

pub const ACCESS_SECONDS: i64 = 900;

#[derive(Clone, Copy, Debug)]
pub struct Policy {
    pub allow_persistent: bool,
    pub idle: Option<u32>,
    pub reauthenticate: Option<u32>,
    pub refresh_unused: u32,
}

impl Policy {
    pub fn parse(settings: &SecuritySettings) -> Result<Self, Status> {
        if settings.idle_timeout_seconds == Some(0)
            || settings.reauthenticate_after_seconds == Some(0)
            || settings.refresh_unused_seconds == 0
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-4459065a4a19",
            ));
        }
        Ok(Self {
            allow_persistent: settings.allow_persistent_sign_in,
            idle: settings.idle_timeout_seconds,
            reauthenticate: settings.reauthenticate_after_seconds,
            refresh_unused: settings.refresh_unused_seconds,
        })
    }

    pub async fn load(connection: &mut PgConnection) -> Result<Self, Status> {
        let (allow, idle, reauthenticate, unused): (bool, Option<i64>, Option<i64>, i64) = sqlx::query!(
            "SELECT allow_persistent_sign_in, idle_seconds, reauthenticate_seconds, refresh_unused_seconds FROM auth_security_policy WHERE singleton")
            .fetch_one(connection).await
            .map(|row| (row.allow_persistent_sign_in, row.idle_seconds, row.reauthenticate_seconds, row.refresh_unused_seconds))
            .map_err(crate::error::internal)?;
        let duration = |value: i64| u32::try_from(value).map_err(crate::error::internal);
        Self::parse(&SecuritySettings {
            allow_persistent_sign_in: allow,
            idle_timeout_seconds: idle.map(duration).transpose()?,
            reauthenticate_after_seconds: reauthenticate.map(duration).transpose()?,
            refresh_unused_seconds: duration(unused)?,
            can_edit: false,
            ..Default::default()
        })
    }

    pub async fn load_for(connection: &mut PgConnection, user: uuid::Uuid) -> Result<Self, Status> {
        let minimum = Self::load(connection).await?;
        let selected: Option<(bool, Option<i64>, Option<i64>, i64)> = sqlx::query!(
            "SELECT allow_persistent_sign_in, idle_seconds, reauthenticate_seconds, refresh_unused_seconds FROM auth_user_policy WHERE user_id = $1", user)
            .fetch_optional(connection).await
            .map(|row| row.map(|row| (row.allow_persistent_sign_in, row.idle_seconds, row.reauthenticate_seconds, row.refresh_unused_seconds)))
            .map_err(crate::error::internal)?;
        let Some((allow, idle, reauthenticate, unused)) = selected else {
            return Ok(minimum);
        };
        let duration = |value: i64| u32::try_from(value).map_err(crate::error::internal);
        let stricter = |a: Option<u32>, b: Option<u32>| match (a, b) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        Ok(Self {
            allow_persistent: minimum.allow_persistent && allow,
            idle: stricter(minimum.idle, idle.map(duration).transpose()?),
            reauthenticate: stricter(
                minimum.reauthenticate,
                reauthenticate.map(duration).transpose()?,
            ),
            refresh_unused: minimum.refresh_unused.min(duration(unused)?),
        })
    }

    pub fn settings(self, can_edit: bool) -> SecuritySettings {
        SecuritySettings {
            allow_persistent_sign_in: self.allow_persistent,
            idle_timeout_seconds: self.idle,
            reauthenticate_after_seconds: self.reauthenticate,
            refresh_unused_seconds: self.refresh_unused,
            can_edit,
            ..Default::default()
        }
    }

    pub fn deadline(
        self,
        authenticated: jiff::Timestamp,
        refreshed: jiff::Timestamp,
    ) -> Result<jiff::Timestamp, Status> {
        let unused = refreshed
            .checked_add(jiff::SignedDuration::from_secs(i64::from(
                self.refresh_unused,
            )))
            .map_err(crate::error::internal)?;
        self.reauthenticate
            .map(|seconds| {
                authenticated
                    .checked_add(jiff::SignedDuration::from_secs(i64::from(seconds)))
                    .map(|deadline| unused.min(deadline))
                    .map_err(crate::error::internal)
            })
            .unwrap_or(Ok(unused))
    }

    pub fn idle_deadline(
        self,
        activity: jiff::Timestamp,
    ) -> Result<Option<jiff::Timestamp>, Status> {
        self.idle
            .map(|seconds| {
                activity
                    .checked_add(jiff::SignedDuration::from_secs(i64::from(seconds)))
                    .map_err(crate::error::internal)
            })
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> Policy {
        Policy::parse(&SecuritySettings {
            allow_persistent_sign_in: true,
            refresh_unused_seconds: 2592000,
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn renewal_extends_unused_expiry_but_not_required_reauthentication() {
        let mut policy = policy();
        let timestamp = |seconds| jiff::Timestamp::from_second(seconds).unwrap();
        assert_eq!(
            policy.deadline(timestamp(100), timestamp(200)).unwrap(),
            timestamp(200 + 2592000)
        );
        assert_eq!(policy.idle_deadline(timestamp(100)).unwrap(), None);
        policy.reauthenticate = Some(3600);
        assert_eq!(
            policy.deadline(timestamp(100), timestamp(2000)).unwrap(),
            timestamp(3700)
        );
        policy.idle = Some(300);
        assert_eq!(
            policy.idle_deadline(timestamp(100)).unwrap(),
            Some(timestamp(400))
        );
    }

    #[test]
    fn deadlines_reject_timestamp_overflow() {
        let mut policy = policy();
        assert!(
            policy
                .deadline(jiff::Timestamp::MAX, jiff::Timestamp::MAX)
                .is_err()
        );
        policy.idle = Some(1);
        assert!(policy.idle_deadline(jiff::Timestamp::MAX).is_err());
    }

    #[test]
    fn invalid_policy_values_are_rejected() {
        let mut settings = policy().settings(false);
        settings.idle_timeout_seconds = Some(0);
        assert!(Policy::parse(&settings).is_err());
        settings.idle_timeout_seconds = None;
        settings.refresh_unused_seconds = 0;
        assert!(Policy::parse(&settings).is_err());
    }
}
