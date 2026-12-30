use super::*;

#[test]
fn every_owner_has_a_cause_and_outcome() {
    use Outcome::*;
    for (owner, cause, outcome) in [
        (Owner::Manual, Cause::ManualLock, EditOnce),
        (Owner::Retired, Cause::Retired, ResolveFirst),
        (Owner::Sales, Cause::SalesDocument, EditOnce),
        (Owner::Taken((1, 2)), Cause::TakenByRecord, EditOnce),
        (
            Owner::Filled {
                source: (1, 2),
                follows: true,
                immediate: false,
            },
            Cause::FilledFromRecord,
            EditOnce,
        ),
        (
            Owner::Filled {
                source: (1, 2),
                follows: true,
                immediate: true,
            },
            Cause::FilledFromRecord,
            ResolveFirst,
        ),
        (
            Owner::Connected((1, 2)),
            Cause::ConnectedDocumentIssued,
            EditOnce,
        ),
        (Owner::Document, Cause::DocumentIssued, EditOnce),
        (Owner::Invoice, Cause::InvoiceIssued, CreateCopy),
        (
            Owner::InvoicePosting((1, 2)),
            Cause::InvoiceIssued,
            CreateCopy,
        ),
        (Owner::Pending, Cause::DeliveryPending, ResolveFirst),
        (Owner::Period(1), Cause::PeriodClosed, ResolveFirst),
        (
            Owner::SingleEntry(1),
            Cause::SingleEntryPeriodClosed,
            ResolveFirst,
        ),
        (Owner::Bank, Cause::BankMatch, ResolveFirst),
        (Owner::Inventory, Cause::InventoryResult, Final),
        (Owner::Approval, Cause::ProfileApproved, Final),
        (Owner::Unknown, Cause::Unspecified, Final),
    ] {
        assert_eq!(owner.policy(), (cause, outcome))
    }
    assert_eq!(Owner::InvoicePosting((1, 2)).source(), Some((1, 2)));
    assert_eq!(Owner::Period(5).period_id(), Some(5));
    assert_eq!(Owner::SingleEntry(7).period_id(), Some(7));
    assert!(strength(CreateCopy) > strength(Final));
    assert!(strength(Final) > strength(ResolveFirst));
    assert!(strength(ResolveFirst) > strength(EditOnce));
    assert!(strength(EditOnce) > strength(Open));
}

#[test]
fn code_binds_actor_workspace_revision_and_locks() {
    let mut review = Review {
        rows: vec![(3, 7)],
        revision: 1,
        reasons: vec![],
        locks: vec![],
        fingerprint: vec![3, 7, 1],
    };
    let actor = Uuid::new_v4();
    let mut confirmation = review.confirmation(actor, "year", Uuid::new_v4());
    assert_eq!(confirmation.code.len(), 4);
    assert!(
        confirmation
            .code
            .bytes()
            .all(|b| b"23456789ABCDEFGHJKLMNPQRSTUVWXYZ".contains(&b))
    );
    confirmation.code.make_ascii_lowercase();
    review.verify(actor, "year", &confirmation).unwrap();
    assert!(
        review
            .verify(Uuid::new_v4(), "year", &confirmation)
            .is_err()
    );
    assert!(review.verify(actor, "other", &confirmation).is_err());
    review.fingerprint.push(2);
    let status = review.verify(actor, "year", &confirmation).unwrap_err();
    assert!(!crate::tables_data::retry::is_retryable_transaction_failure(&status));
}
