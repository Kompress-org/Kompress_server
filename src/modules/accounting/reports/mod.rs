//! Accounting financial reports.
//!
//! Each report owns its presentation rules. Loading an immutable closed-period
//! source is shared so predvaha, súvaha, and výsledovka cannot drift apart.

mod period_snapshot;
pub(crate) use period_snapshot::{AccountBalance, PeriodSnapshot, load_period_snapshot};

mod statement_source;
pub(crate) use statement_source::{
    AccountMetadata, ClosingJournal, ReportingInput, load_reporting_input_on, report_catalogue,
};
pub(crate) use statement_source::{current_report_period_on, lock_report_period_on};
