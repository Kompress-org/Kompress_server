use super::*;
use crate::modules::accounting::{configure_accounting_period, periods::PeriodStatus};
use common::proto::kompress::{
    accounting::{AccountingPeriodType, ConfigureAccountingPeriodRequest},
    table_definition as td,
};
use jiff::civil::date;
use jiff_sqlx::ToSqlx;

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn financial_year_follows_delivery_until_a_profile_takes_the_invoice(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), years(pool))
        .await
        .unwrap();
}

async fn years(pool: PgPool) {
    let f = Fixture::new(pool).await;
    let db = &f.api.db;
    let line = async |source| {
        f.insert(
            "global",
            "review_lines",
            &[
                ("Document", link(source)),
                ("Code", text("A")),
                ("Quantity", Cell::Decimal(dec!(1))),
            ],
        )
        .await
    };
    let invoice = async |delivery: Cell, issue: &str| {
        let source = f
            .insert(
                "global",
                "review_documents",
                &[
                    ("Type", text("380")),
                    ("Tax", text("123")),
                    ("Delivered", delivery),
                    ("Issued", Cell::Temporal(issue.into())),
                ],
            )
            .await;
        let row = line(source).await;
        api::ReviewRequest {
            profile_name: OTHER.into(),
            connection: "receive".into(),
            source,
            answers: vec![api::Answer {
                group: "goods".into(),
                source_row: row,
                choice: api::Choice::LeaveOut.into(),
                ..Default::default()
            }],
            ..Default::default()
        }
    };
    let list = async |doc: &api::ReviewRequest, waiting_only| {
        f.api
            .list_sources(request(
                f.actor,
                api::SourcesRequest {
                    profile_name: doc.profile_name.clone(),
                    connection: doc.connection.clone(),
                    waiting_only,
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .sources
            .into_iter()
            .find(|r| r.id == doc.source)
    };
    let note = |day: &str, profile: &str| {
        Some(api::OtherYear {
            date: day.into(),
            profile_name: profile.into(),
        })
    };
    let december = invoice(Cell::Temporal("2026-12-29".into()), "2027-01-08").await;
    assert!(f.preview(&december).await.unwrap().other_year.is_none());

    let mut previous_period_id = None;
    for (profile, start) in [(YEAR, "2026-04-01"), (OTHER, "2027-04-01")] {
        crate::capabilities::runtime::configuration::set_configuration(
            db,
            td::SetModuleConfigurationRequest {
                scope: Some(td::ModuleScope {
                    target: Some(td::module_scope::Target::ProfileName(profile.into())),
                }),
                enabled_modules: vec!["connect_tables".into(), "accounting".into()],
                accounting_currency: "EUR".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        if profile == OTHER {
            assert!(f.preview(&december).await.unwrap().other_year.is_none());
        }
        let year = configure_accounting_period(
            db.pool(),
            ConfigureAccountingPeriodRequest {
                profile_name: profile.into(),
                period_start: start.into(),
                period_type: AccountingPeriodType::Year.into(),
                previous_period_id,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        previous_period_id = Some(year.id);
    }
    // A closed month does not close its financial year.
    sqlx::query("INSERT INTO periods (schema_id, financial_year_id, period_start, period_end, period_type, status, closed_at, closed_by)
                 SELECT schema_id, id, $2, $3, 'month', $4, CURRENT_TIMESTAMP, $5 FROM periods
                 WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND financial_year_id IS NULL")
        .bind(YEAR)
        .bind(date(2026, 12, 1).to_sqlx())
        .bind(date(2026, 12, 31).to_sqlx())
        .bind(PeriodStatus::Closed)
        .bind(f.actor)
        .execute(db).await.unwrap();

    let undated = f.invoice("380", "undated").await;
    assert!(f.preview(&undated).await.unwrap().other_year.is_none());
    let earlier = f.preview(&december).await.unwrap();
    assert_eq!(earlier.other_year, note("2026-12-29", YEAR));
    assert_eq!(
        list(&december, true).await.unwrap().other_year,
        earlier.other_year
    );
    let march = invoice(Cell::Empty, "2027-03-31").await;
    assert_eq!(
        f.preview(&march).await.unwrap().other_year,
        note("2027-03-31", YEAR)
    );
    let outside = invoice(Cell::Empty, "2028-04-01").await;
    assert_eq!(
        list(&outside, true).await.unwrap().other_year,
        note("2028-04-01", "")
    );
    assert_eq!(
        f.preview(&outside).await.unwrap().other_year,
        note("2028-04-01", "")
    );

    sqlx::query("UPDATE periods SET status = $2, closed_at = CURRENT_TIMESTAMP, closed_by = $3
                 WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND financial_year_id IS NULL")
        .bind(YEAR)
        .bind(PeriodStatus::Closed)
        .bind(f.actor)
        .execute(db).await.unwrap();
    let here = f.preview(&december).await.unwrap();
    assert!(here.other_year.is_none());
    assert_ne!(here.digest, earlier.digest);
    assert!(list(&december, true).await.unwrap().other_year.is_none());

    let mut first = december.clone();
    first.profile_name = YEAR.into();
    assert!(list(&first, true).await.is_none());
    let later = f.preview(&first).await.unwrap();
    assert_eq!(later.other_year, note("2026-12-29", OTHER));
    assert_eq!(
        list(&first, false).await.unwrap().other_year,
        later.other_year
    );

    // The suggestion is advisory. A new line belongs with the one already taken.
    f.allow(&first, &later).await.unwrap();
    line(first.source).await;
    let partial = list(&first, true).await.unwrap();
    assert_eq!((partial.left_out, partial.rows), (1, 2));
    assert!(partial.other_year.is_none());
    assert!(f.preview(&first).await.unwrap().other_year.is_none());
    // A differently named connection is not a destination, even with the same source.
    sqlx::query("UPDATE table_connections SET name = 'other' WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)")
        .bind(OTHER).execute(db).await.unwrap();
    let mut unmatched = march;
    unmatched.profile_name = YEAR.into();
    assert_eq!(
        list(&unmatched, true).await.unwrap().other_year,
        note("2027-03-31", "")
    );

    // Even outside all configured years, another profile's claim takes precedence.
    let mut claimed = outside.clone();
    claimed.profile_name = YEAR.into();
    let shown = f.preview(&claimed).await.unwrap();
    f.allow(&claimed, &shown).await.unwrap();
    let mut other = outside;
    other.connection = "other".into();
    // The owner is visible even without permission to open its receipts.
    use crate::auth::rbac;
    sqlx::query("DELETE FROM role_permissions WHERE role = 'accountant' AND object = 'data:*'")
        .execute(db).await.unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action)
                 VALUES ('accountant', $1, 'read'), ('accountant', $2, 'read') ON CONFLICT DO NOTHING")
        .bind(rbac::profile_object("global")).bind(rbac::profile_object(OTHER))
        .execute(db).await.unwrap();
    rbac::reload(db).await.unwrap();
    assert_eq!(f.preview(&first).await.unwrap_err().code(), Code::PermissionDenied);
    let taken = list(&other, false).await.unwrap();
    assert_eq!(taken.taken_by, YEAR);
    assert!(taken.other_year.is_none());

    sqlx::query("INSERT INTO role_permissions (role, object, action)
                 VALUES ('accountant', 'data:*', 'read') ON CONFLICT DO NOTHING")
        .execute(db).await.unwrap();
    rbac::reload(db).await.unwrap();

    // Matching names alone cannot move a document to a list that excludes it.
    use crate::modules::connect_tables::setup;
    let mut tx = db.begin().await.unwrap();
    let schema = crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, OTHER)
        .await.unwrap();
    let mut def = setup::load(&mut tx, schema, "other").await.unwrap();
    def.name = unmatched.connection.clone();
    def.conditions[0].values = vec!["381".into()];
    setup::put(&mut tx, def, "other").await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        list(&unmatched, true).await.unwrap().other_year,
        note("2027-03-31", "")
    );
}
