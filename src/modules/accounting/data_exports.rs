use crate::capabilities::contracts::{DataExport, DataExportId};

pub(crate) const PERIOD_BALANCES: DataExport = DataExport::new(
    DataExportId::new("accounting", "period_balances", 1),
    "account identities, currency, opening balances, debit/credit movements, and closing balances",
    &[
        (
            "sk",
            "účty, mena, počiatočné zostatky, obraty Má dať/Dal a konečné zostatky",
        ),
        (
            "cs",
            "účty, měna, počáteční zůstatky, obraty Má dáti/Dal a konečné zůstatky",
        ),
    ],
);
