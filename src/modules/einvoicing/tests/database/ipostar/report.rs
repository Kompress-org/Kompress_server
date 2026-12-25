use super::*;
use futures::FutureExt;
use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::time::Duration;

pub(super) fn redact(text: String) -> String {
    match std::env::var("IPOSTAR_SANDBOX_API_KEY") {
        Ok(key) if !key.is_empty() => text.replace(&key, "***"),
        _ => text,
    }
}

pub(super) fn issues(check: &api::CheckDocumentResponse) -> String {
    let mut details = String::new();
    for issue in &check.issues {
        details.push_str(&format!("\n  {}: {}", issue.path, issue.message));
    }
    if let Some(report) = &check.official_validation {
        for issue in &report.issues {
            details.push_str(&format!("\n  {}: {}", issue.rule_id, issue.message));
        }
    }
    details
}

pub(super) fn reason(error: &(dyn Any + Send)) -> &str {
    if let Some(message) = error.downcast_ref::<String>() {
        message
    } else {
        error
            .downcast_ref::<&str>()
            .copied()
            .unwrap_or("Unknown panic")
    }
}

// SQLx runs the suite on one thread. Report caught assertions once, below
// their scenario, and leave the normal hook in place for other threads.
pub(super) async fn capture<T>(task: impl Future<Output = T>) -> std::thread::Result<T> {
    let thread = std::thread::current().id();
    let previous = std::sync::Arc::new(panic::take_hook());
    let other = previous.clone();
    panic::set_hook(Box::new(move |info| {
        if std::thread::current().id() != thread {
            other(info);
        }
    }));
    let result = AssertUnwindSafe(task).catch_unwind().await;
    panic::set_hook(Box::new(move |info| previous(info)));
    result
}

#[derive(Default)]
pub(super) struct Report {
    passed: usize,
    total: usize,
}

impl Report {
    pub(super) fn record(&mut self, label: &str, result: std::thread::Result<()>) {
        self.total += 1;
        match result {
            Ok(()) => {
                self.passed += 1;
                report_line!("OK    {label}");
            }
            Err(error) => report_line!("FAIL  {label}\n  {}", reason(&*error)),
        }
    }

    pub(super) async fn scenario(&mut self, label: &str, task: impl Future<Output = ()>) {
        let run = async {
            tokio::time::timeout(Duration::from_secs(1800), task)
                .await
                .expect("Scenario timed out after 1800 seconds");
        };
        self.record(label, AssertUnwindSafe(run).catch_unwind().await);
    }

    pub(super) fn finish(self) -> bool {
        report_line!("{} of {} passed", self.passed, self.total);
        self.passed == self.total
    }
}
