//! Accounting financial reports.
//!
//! Each report owns its presentation rules. Loading an immutable closed-period
//! source is shared so predvaha, súvaha, and výsledovka cannot drift apart.

mod period_snapshot;
pub(crate) use period_snapshot::{AccountBalance, PeriodSnapshot, load_period_snapshot};
