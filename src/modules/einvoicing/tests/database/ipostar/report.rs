use super::*;
use futures::FutureExt;
use std::any::Any;
use std::panic::{self, AssertUnwindSafe};

pub(super) fn redact(text: String) -> String {
    match std::env::var("IPOSTAR_SANDBOX_API_KEY") {
        Ok(key) if !key.is_empty() => text.replace(&key, "***"),
        _ => text,
    }
}

pub(super) fn problems(preview: &api::OutgoingInvoicePreview) -> String {
    let mut details = String::new();
    for problem in &preview.problems {
        details.push_str(&format!("\n  {}: {}", problem.path, problem.message));
    }
    if let Some(report) = &preview.official_validation {
        for problem in &report.problems {
            details.push_str(&format!("\n  {}: {}", problem.rule_id, problem.message));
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

// SQLx runs the test on one thread. Report a caught assertion once, without
// the key, and leave the normal hook in place for other threads.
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
