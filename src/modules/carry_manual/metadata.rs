use crate::capabilities::contracts::{SystemAccess, SystemTablePolicy};
pub(super) const SYSTEM_TABLES: &[SystemTablePolicy] = &[
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::TRANSFERS,
        access: SystemAccess::Editable,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::LINES,
        access: SystemAccess::Editable,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        blocks_deactivation: true,
        name: super::CONDITIONS,
        access: SystemAccess::Editable,
        write_error: None,
        delete_error: None,
    },
];
