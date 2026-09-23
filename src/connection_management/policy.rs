use tonic::Status;

#[derive(Clone, Copy, Debug)]
pub struct Policy {
    pub access_seconds: i64,
    pub session_seconds: i64,
    pub remembered_seconds: i64,
    pub idle_seconds: i64,
    pub allow_remember: bool,
}

impl Policy {
    pub fn from_env() -> Result<Self, Status> {
        Self::parse(|name| std::env::var(name).ok())
    }

    fn parse(get: impl Fn(&str) -> Option<String>) -> Result<Self, Status> {
        let seconds = |name, default, maximum| {
            let value = get(name).map(|value| value.parse::<i64>()).transpose()
                .map_err(|_| Status::failed_precondition("Invalid connection-management session policy"))?
                .unwrap_or(default);
            if !(60..=maximum).contains(&value) {
                return Err(Status::failed_precondition("Invalid connection-management session policy"));
            }
            Ok(value)
        };
        let allow_remember = match get("ERP_SESSIONS_ALLOW_REMEMBER").as_deref() {
            None | Some("true" | "1") => true,
            Some("false" | "0") => false,
            _ => return Err(Status::failed_precondition("ERP_SESSIONS_ALLOW_REMEMBER must be true or false")),
        };
        let policy = Self {
            access_seconds: seconds("ERP_SESSIONS_ACCESS_SECS", 900, 3600)?,
            session_seconds: seconds("ERP_SESSIONS_SESSION_SECS", 28800, 86400)?,
            remembered_seconds: seconds("ERP_SESSIONS_REMEMBER_SECS", 2592000, 31536000)?,
            idle_seconds: seconds("ERP_SESSIONS_IDLE_SECS", 604800, 2592000)?,
            allow_remember,
        };
        if policy.access_seconds > policy.session_seconds || policy.access_seconds > policy.remembered_seconds {
            return Err(Status::failed_precondition("Session lifetime must cover the access-token lifetime"));
        }
        Ok(policy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn session_policy_has_finite_limits_and_rejects_invalid_values() {
        let policy = Policy::parse(|_| None).unwrap();
        assert_eq!(policy.access_seconds, 900);
        assert_eq!(policy.remembered_seconds, 2592000);
        for value in ["0", "-1", "forever", "999999999"] {
            assert!(Policy::parse(|name| (name == "ERP_SESSIONS_IDLE_SECS").then(|| value.into())).is_err());
        }
    }
}
