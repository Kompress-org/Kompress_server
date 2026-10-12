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
        (
            "hu",
            "főkönyvi számlák azonosítói, pénznem, nyitóegyenlegek, tartozik/követel forgalom és záróegyenlegek",
        ),
    ],
);

pub(crate) const REPORT_ACCOUNT_METADATA: DataExport = DataExport::new(
    DataExportId::new("accounting", "report_account_metadata", 1),
    "account catalogue identities, statement classifications, expected balance sides, and denomination currencies",
    &[
        (
            "sk",
            "účtový rozvrh, zaradenie do výkazov, očakávané strany zostatkov a meny účtov",
        ),
        (
            "cs",
            "účtový rozvrh, zařazení do výkazů, očekávané strany zůstatků a měny účtů",
        ),
        (
            "hu",
            "számlakatalógus-azonosítók, kimutatási besorolások, elvárt egyenlegoldalak és számlapénznemek",
        ),
    ],
);

pub(crate) const REPORT_CLOSING_ACTIVITY: DataExport = DataExport::new(
    DataExportId::new("accounting", "report_closing_activity", 1),
    "account movements of selected closing journals and generated profit/loss transfers and reversals for financial reports",
    &[
        (
            "sk",
            "obraty účtov z vybraných uzávierkových zápisov a automatických prevodov výsledku hospodárenia a ich stornovaní",
        ),
        (
            "cs",
            "obraty účtů z vybraných uzávěrkových zápisů a automatických převodů výsledku hospodaření a jejich stornování",
        ),
        (
            "hu",
            "kiválasztott zárókönyvelések számlamozgásai, valamint pénzügyi kimutatásokhoz létrehozott eredményátvezetések és visszafordításaik",
        ),
    ],
);
