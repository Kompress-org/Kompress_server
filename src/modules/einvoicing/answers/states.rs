//! The decision and the refusal of many documents at once. One document is
//! read by `store::journal` and `Journal::rejected`, a list can not load the
//! journals of the whole inbox. Both say the same.
//!
//! The conditions read `e_inbox inbox` and its `einvoicing_invoice_answers answers`.

use common::proto::kompress::einvoicing::ProviderApproval;

/// The newest decision known here as a `ProviderApproval`, 0 without one. What
/// came with the postman's list counts unless the journal has a newer one. A
/// decision kept here alone was written to the row too, and only a newer one
/// of the postman gets there after it, so the row is right.
pub(in crate::modules::einvoicing) const DECISION: &str = "COALESCE(CASE
    WHEN answers.journal ? 'kept' AND inbox.provider_approval > 0 THEN inbox.provider_approval
    WHEN NOT COALESCE(answers.journal ? 'kept', FALSE) AND inbox.provider_approval IS NOT NULL AND (answers.journal #>> '{decision,approvalAt}' IS NULL
         OR (answers.journal #>> '{decision,approvalAt}')::TIMESTAMPTZ <= inbox.provider_updated_at)
    THEN inbox.provider_approval
    ELSE CASE answers.journal #>> '{decision,approval}'
         WHEN 'pending' THEN 1 WHEN 'approved' THEN 2 WHEN 'rejected' THEN 3 END
    END, 0)";

/// Rejected by the decision, or by an answer that went out or waits to. Without
/// an approval at the postman also by the newest answer nobody could deliver.
pub(in crate::modules::einvoicing) fn rejected() -> String {
    format!(
        r#"({DECISION} = {} OR COALESCE(jsonb_path_exists(answers.journal, '$.entries[*] ?
            (@.answer.status == "RE" && (@.receipt.delivery == "SENT" || @.receipt.delivery == "SANDBOX"
                || @.receipt.delivery == "QUEUED"))'), FALSE)
            OR ({DECISION} = 0 AND COALESCE(jsonb_path_query_array(answers.journal, '$.entries[*] ?
                (@.receipt.delivery == "SENT" || @.receipt.delivery == "SANDBOX" || @.receipt.delivery == "QUEUED"
                    || @.receipt.delivery == "NOT_SUPPORTED" || @.receipt.delivery == "NOT_PEPPOL")')
                -> -1 #>> '{{answer,status}}' = 'RE', FALSE)))"#,
        ProviderApproval::Rejected as i32,
    )
}

#[cfg(test)]
#[sqlx::test(migrations = false)]
async fn a_list_and_one_document_know_the_same_decision(pool: sqlx::PgPool) {
    use super::{
        history::{Entry, Journal},
        store, wire,
    };
    use digital_postman::{Approval, answers::*};
    use jiff::Timestamp;
    use jiff_sqlx::ToSqlx;
    use sqlx::Row;

    let [early, late] =
        ["2026-12-01T10:00:00Z", "2026-12-02T10:00:00Z"].map(|at| at.parse::<Timestamp>().unwrap());
    let entry = |status, delivery| Entry {
        attempt: None,
        actor: None,
        created_at: early,
        answer: Answer {
            status,
            reason_code: None,
            reason: None,
        },
        receipt: Receipt::new(delivery),
        saved_decision: None,
        resolution: None,
    };
    let decisions = [
        None,
        Some(Approval::Pending),
        Some(Approval::Approved),
        Some(Approval::Rejected),
    ];
    let mut journals = vec![None];
    for status in [AnswerStatus::Accepted, AnswerStatus::Rejected] {
        let mut journal = Journal::default();
        let answer = entry(status, AnswerDelivery::NotFound).answer;
        journal.keep(uuid::Uuid::new_v4(), "anna".into(), answer, None);
        journals.push(Some(journal));
    }
    for approval in decisions {
        for approval_at in [None, Some(early), Some(late)] {
            let decision = Decision {
                approval,
                approval_at,
                ..Default::default()
            };
            journals.push(Some(Journal {
                decision,
                ..Default::default()
            }));
        }
    }
    for delivery in [
        AnswerDelivery::Sent,
        AnswerDelivery::Sandbox,
        AnswerDelivery::Queued,
        AnswerDelivery::Failed,
        AnswerDelivery::Unknown,
        AnswerDelivery::NotSupported,
        AnswerDelivery::NotPeppol,
        AnswerDelivery::NotSent,
    ] {
        for status in [AnswerStatus::Rejected, AnswerStatus::Accepted] {
            let first = entry(AnswerStatus::Received, AnswerDelivery::Sent);
            let undelivered = entry(AnswerStatus::Rejected, AnswerDelivery::NotSupported);
            for entries in [
                vec![first, entry(status, delivery)],
                vec![undelivered.clone(), entry(status, delivery)],
                vec![entry(status, delivery), undelivered],
            ] {
                journals.push(Some(Journal {
                    entries,
                    ..Default::default()
                }));
            }
        }
    }
    let sql = format!(
        "SELECT inbox.*, answers.*, {DECISION} AS decision, {} AS rejected
         FROM (SELECT $1::INTEGER AS provider_approval, $2::TIMESTAMPTZ AS provider_updated_at) inbox,
              (SELECT $3::JSONB AS journal) answers",
        rejected(),
    );
    for listed in [None, Some(0), Some(1), Some(2), Some(3)] {
        for updated in [None, Some(early), Some(late)] {
            for journal in &journals {
                let row = sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
                    .bind(listed)
                    .bind(updated.map(|at| at.to_sqlx()))
                    .bind(journal.as_ref().map(sqlx::types::Json))
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                let known = store::journal(&row).unwrap();
                let case = format!("{listed:?} {updated:?} {journal:?}");
                assert_eq!(
                    row.get::<i32, _>("decision"),
                    wire::approval(known.decision.approval) as i32,
                    "{case}"
                );
                assert_eq!(row.get::<bool, _>("rejected"), known.rejected(), "{case}");
            }
        }
    }
}
