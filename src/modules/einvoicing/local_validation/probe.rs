use std::io;
use std::path::Path;
use std::time::Duration;

use common::proto::kompress::einvoicing::LocalValidatorStatus as Health;

use super::super::format::Severity;
use super::report::{Layer, Release};
use super::runner::{ATTEMPT_TIMEOUT, SLOTS, attempt};

pub(super) async fn availability(path: &Path) -> Health {
    let metadata = match tokio::fs::metadata(path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Health::Missing,
        Err(_) => return Health::NotExecutable,
    };
    if !metadata.is_file() {
        return Health::NotExecutable;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o111 == 0 {
            return Health::NotExecutable;
        }
    }
    Health::Available
}

// Probe exactly one program. A fallback or a helper returning "clean" for
// every input must never conceal a broken primary or backup.
pub(super) async fn probe(path: &Path, release: Release) -> Health {
    let available = availability(path).await;
    if available != Health::Available {
        return available;
    }
    let Ok(_slot) = SLOTS.try_acquire() else {
        return Health::Busy;
    };
    match sample_check(path, release, ATTEMPT_TIMEOUT).await {
        Ok(()) => Health::Passed,
        Err(failure) => failure,
    }
}

async fn sample_check(path: &Path, release: Release, timeout: Duration) -> Result<(), Health> {
    const SAMPLE: &str = include_str!("validator_sample.xml");
    let valid = attempt(path, SAMPLE, release, timeout).await?;
    if !valid.issues.is_empty() {
        return Err(Health::IncorrectResult);
    }
    let missing_reference = SAMPLE.replace("<cbc:BuyerReference>Order-42</cbc:BuyerReference>", "");
    let invalid = attempt(path, &missing_reference, release, timeout).await?;
    if !invalid.issues.iter().any(|issue| {
        matches!(issue.layer, Layer::Peppol)
            && issue.severity == Severity::Error
            && issue.rule_id == "PEPPOL-EN16931-R003"
    }) {
        return Err(Health::IncorrectResult);
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::super::runner::executable;
    use super::*;

    #[tokio::test]
    async fn local_probe_requires_both_expected_answers_from_the_selected_helper() {
        let dir = tempfile::tempdir().unwrap();
        let release = Release::current().unwrap();
        let clean = r#"printf '{"version":"%s","issues":[]}' "$1""#;
        let error = r#"printf '{"version":"%s","issues":[{"layer":"peppol","severity":"error","rule_id":"PEPPOL-EN16931-R003","location":"/","message":"Missing reference"}]}' "$1""#;
        let read_sample = r#"reference=0
while IFS= read -r line; do
    case "$line" in *BuyerReference*) reference=1;; esac
done"#;
        let script =
            |body: &str| executable(dir.path(), "sample", &format!("{read_sample}\n{body}"));
        let both = format!("if [ \"$reference\" = 1 ]; then {clean}; else {error}; fi");
        let path = script(&both);
        assert_eq!(availability(&path).await, Health::Available);
        assert_eq!(probe(&path, release).await, Health::Passed);
        let wrong_rule = both.replace("R003", "R999");
        for (body, expected) in [
            (clean, Health::IncorrectResult),
            (error, Health::IncorrectResult),
            (wrong_rule.as_str(), Health::IncorrectResult),
            ("echo invalid", Health::InvalidReport),
            (
                r#"echo '{"version":"old","issues":[]}'"#,
                Health::WrongVersion,
            ),
            ("exit 1", Health::Failed),
        ] {
            assert_eq!(
                sample_check(&script(body), release, ATTEMPT_TIMEOUT).await,
                Err(expected)
            );
        }
        let hang = script("while :; do :; done");
        assert_eq!(
            sample_check(&hang, release, Duration::from_millis(100)).await,
            Err(Health::TimedOut)
        );
        assert_eq!(probe(dir.path(), release).await, Health::NotExecutable);
        assert_eq!(
            probe(&dir.path().join("absent"), release).await,
            Health::Missing
        );
    }
}
