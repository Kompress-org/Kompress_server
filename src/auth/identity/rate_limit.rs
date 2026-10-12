use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};
use tonic::{Request, Status};

const LOGIN_ATTEMPTS_PER_WINDOW: u32 = 30;
const LOGIN_WINDOW: Duration = Duration::from_secs(20);
const REGISTRATIONS_PER_WINDOW: u32 = 5;
const REGISTRATION_WINDOW: Duration = Duration::from_secs(20);

static LOGIN_LIMITER: LazyLock<FixedWindowLimiter> =
    LazyLock::new(|| FixedWindowLimiter::new(LOGIN_ATTEMPTS_PER_WINDOW, LOGIN_WINDOW));
static REGISTRATION_LIMITER: LazyLock<FixedWindowLimiter> =
    LazyLock::new(|| FixedWindowLimiter::new(REGISTRATIONS_PER_WINDOW, REGISTRATION_WINDOW));

#[derive(Clone, Copy)]
struct Window {
    started_at: Instant,
    attempts: u32,
}

struct FixedWindowLimiter {
    attempts: Mutex<HashMap<String, Window>>,
    maximum: u32,
    duration: Duration,
}

impl FixedWindowLimiter {
    fn new(maximum: u32, duration: Duration) -> Self {
        Self {
            attempts: Mutex::new(HashMap::new()),
            maximum,
            duration,
        }
    }

    fn check(&self, key: String) -> Result<(), Status> {
        let now = Instant::now();
        let mut attempts = self.attempts.lock().map_err(|error| {
            crate::error::internal(format!("Authentication rate limiter failed: {error}"))
        })?;

        if attempts.len() > 10_000 {
            attempts.retain(|_, window| now.duration_since(window.started_at) < self.duration);
        }

        let window = attempts.entry(key).or_insert(Window {
            started_at: now,
            attempts: 0,
        });
        if now.duration_since(window.started_at) >= self.duration {
            *window = Window {
                started_at: now,
                attempts: 0,
            };
        }
        if window.attempts >= self.maximum {
            return Err(crate::i18n::status(
                tonic::Code::ResourceExhausted,
                "server-10ad7be0503b",
            ));
        }

        window.attempts += 1;
        Ok(())
    }
}

fn peer_key<T>(request: &Request<T>) -> String {
    request
        .remote_addr()
        .map(|address| address.ip().to_string())
        .unwrap_or_else(|| "unknown-peer".to_string())
}

pub fn check_login<T>(request: &Request<T>) -> Result<(), Status> {
    LOGIN_LIMITER.check(peer_key(request))
}

pub fn check_registration<T>(request: &Request<T>) -> Result<(), Status> {
    REGISTRATION_LIMITER.check(peer_key(request))
}

#[cfg(test)]
mod tests {
    use super::FixedWindowLimiter;
    use std::time::Duration;

    #[test]
    fn limiter_is_scoped_by_peer_and_rejects_excess_attempts() {
        let limiter = FixedWindowLimiter::new(1, Duration::from_secs(60));

        assert!(limiter.check("first".to_string()).is_ok());
        assert_eq!(
            limiter
                .check("first".to_string())
                .expect_err("the second attempt must be limited")
                .code(),
            tonic::Code::ResourceExhausted
        );
        assert!(limiter.check("second".to_string()).is_ok());
    }
}
