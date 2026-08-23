//! The pivot-based conversion algorithm, written against nothing more specific
//! than "a pivot currency" and "a source that can hop a currency into or out of
//! it." Nothing in this file knows what ECB or the euro are -- that knowledge
//! lives entirely in whatever implements [`PivotRateSource`] (today, only ECB's
//! implementation in `native_conversion.rs`).
//!
//! A single-pivot rate source can price any currency pair with at most two hops:
//! original currency into the pivot, then the pivot into the native currency.
//! Either hop is skipped when the currency on that side already is the pivot, and
//! both are skipped when original and native currency are simply the same. This
//! is the entire shape any such source's conversions can take, regardless of
//! which currency its pivot happens to be.

use common::proto::komp_ac::ecb::ExchangeRateSource;
use sqlx::PgConnection;

use super::selection::ResolvedExchangeRateSelection;
use super::{
    EcbConversionContext, EcbCurrency, EcbError, FromPivotConversion, IntoPivotConversion,
    PostingConversion,
};
use crate::column_types::money::IsoMoney;

/// A single-pivot rate source: every rate it publishes is quoted against its own
/// pivot currency. [`convert_via_pivot`] is written entirely against this trait,
/// so a second source (for example a national central bank whose own currency is
/// the pivot, publishing rates ECB does not) plugs in by implementing it, not by
/// touching the conversion algorithm.
#[tonic::async_trait]
pub(crate) trait PivotRateSource: Sync {
    /// The currency every rate this source publishes is quoted against.
    fn pivot_currency(&self) -> EcbCurrency;

    /// Convert `money`, in some currency other than the pivot, into the pivot,
    /// honoring the caller's rate-source selection (official / saved custom /
    /// manual).
    async fn into_pivot(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        money: IsoMoney,
        selection: ResolvedExchangeRateSelection,
    ) -> Result<IntoPivotConversion, EcbError>;

    /// Convert `pivot_money`, in the pivot currency, into `target_currency`,
    /// honoring the same selection.
    async fn from_pivot(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        pivot_money: IsoMoney,
        target_currency: EcbCurrency,
        selection: &ResolvedExchangeRateSelection,
    ) -> Result<FromPivotConversion, EcbError>;

    /// The official-rate-only variant of [`Self::into_pivot`]: the first leg of
    /// a two-hop conversion never honors a saved-custom or manual override,
    /// because those name one specific non-pivot currency's rate and a two-hop
    /// conversion needs two, independently chosen legs -- see
    /// [`convert_via_pivot`] for why that combination is refused outright
    /// instead of guessed at.
    async fn into_pivot_official(
        &self,
        connection: &mut PgConnection,
        money: IsoMoney,
        context: EcbConversionContext,
    ) -> Result<IntoPivotConversion, EcbError>;

    /// The official-rate-only variant of [`Self::from_pivot`].
    async fn from_pivot_official(
        &self,
        connection: &mut PgConnection,
        pivot_money: IsoMoney,
        target_currency: EcbCurrency,
        context: EcbConversionContext,
    ) -> Result<FromPivotConversion, EcbError>;
}

/// Convert `original_money` into `native_currency` using `source`. This is the
/// entire pivot-conversion algorithm: it resolves to zero, one, or two hops
/// purely from comparing `original_money`'s currency, `native_currency`, and
/// `source.pivot_currency()` -- the only three currencies that can ever matter
/// for a single-pivot source.
pub(crate) async fn convert_via_pivot<S: PivotRateSource + ?Sized>(
    source: &S,
    connection: &mut PgConnection,
    profile_name: &str,
    original_money: IsoMoney,
    native_currency: EcbCurrency,
    selection: ResolvedExchangeRateSelection,
) -> Result<PostingConversion, EcbError> {
    let source_currency = EcbCurrency::from_iso(original_money.currency());
    let pivot_currency = source.pivot_currency();

    if source_currency == native_currency {
        if selection.source() == ExchangeRateSource::Manual {
            return Err(EcbError::InvalidRateSelection(
                "a manual rate cannot be applied when no currency conversion is needed".to_string(),
            ));
        }
        return Ok(PostingConversion::unchanged(original_money));
    }

    if native_currency == pivot_currency {
        let hop = source
            .into_pivot(connection, profile_name, original_money, selection)
            .await?;
        return Ok(PostingConversion::single_hop_into_pivot(hop));
    }
    if source_currency == pivot_currency {
        let hop = source
            .from_pivot(
                connection,
                profile_name,
                original_money,
                native_currency,
                &selection,
            )
            .await?;
        return Ok(PostingConversion::single_hop_from_pivot(hop));
    }
    if !selection.is_official() {
        return Err(EcbError::InvalidRateSelection(
            "a saved-custom or manual rate is supported only when one side of the conversion \
             is the rate source's pivot currency; converting between two other currencies \
             always uses the official reference rate for both legs"
                .to_string(),
        ));
    }
    let into_pivot = source
        .into_pivot_official(connection, original_money, selection.context())
        .await?;
    let from_pivot = source
        .from_pivot_official(
            connection,
            into_pivot.pivot_money(),
            native_currency,
            selection.context(),
        )
        .await?;
    Ok(PostingConversion::chained(into_pivot, from_pivot))
}

#[cfg(test)]
mod tests {
    //! `convert_via_pivot` is exercised everywhere else in this codebase only
    //! through ECB, whose pivot always happens to be EUR -- which is exactly
    //! the assumption this whole module exists to not make. This test proves
    //! the algorithm itself with a source pivoted on CZK instead, built only
    //! for this test and never registered anywhere real, to demonstrate the
    //! engine has no EUR- or ECB-shaped assumption hiding in it.
    //!
    //! `PivotRateSource`'s methods take `&mut PgConnection` (the real ECB
    //! implementation needs one to query its observations table), so this
    //! fake source needs a connection value to satisfy that signature even
    //! though it never issues a query through it -- hence connecting to the
    //! test database the same way every other test in this project does,
    //! purely to obtain a live handle, not to touch any table.

    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use sqlx::postgres::PgPoolOptions;

    use super::*;
    use crate::column_types::money::money_from_decimal;
    use crate::ecb::{ConversionRate, EcbConversionContext, ManualRateObservation};

    struct FakeCzkPivotSource;

    /// Fixed, made-up foreign-currency units per one CZK, matching the same
    /// normalized quote contract used by every real provider adapter.
    fn fake_units_per_czk(currency: EcbCurrency) -> Decimal {
        match currency.code() {
            "USD" => dec!(0.05),
            "JPY" => dec!(5),
            other => panic!("no fake CZK rate defined for {other}"),
        }
    }

    #[tonic::async_trait]
    impl PivotRateSource for FakeCzkPivotSource {
        fn pivot_currency(&self) -> EcbCurrency {
            EcbCurrency::from_user_input("CZK").unwrap()
        }

        async fn into_pivot(
            &self,
            connection: &mut PgConnection,
            _profile_name: &str,
            money: IsoMoney,
            selection: ResolvedExchangeRateSelection,
        ) -> Result<IntoPivotConversion, EcbError> {
            self.into_pivot_official(connection, money, selection.context())
                .await
        }

        async fn from_pivot(
            &self,
            connection: &mut PgConnection,
            _profile_name: &str,
            pivot_money: IsoMoney,
            target_currency: EcbCurrency,
            selection: &ResolvedExchangeRateSelection,
        ) -> Result<FromPivotConversion, EcbError> {
            self.from_pivot_official(
                connection,
                pivot_money,
                target_currency,
                selection.context(),
            )
            .await
        }

        async fn into_pivot_official(
            &self,
            _connection: &mut PgConnection,
            money: IsoMoney,
            context: EcbConversionContext,
        ) -> Result<IntoPivotConversion, EcbError> {
            let foreign_currency = EcbCurrency::from_iso(money.currency());
            let units_per_czk = fake_units_per_czk(foreign_currency);
            let pivot_money = foreign_currency.checked_money_into_pivot(
                money,
                self.pivot_currency(),
                units_per_czk,
            )?;
            Ok(IntoPivotConversion {
                original_money: money,
                pivot_money,
                context,
                rate: ConversionRate::Manual(ManualRateObservation {
                    rate_date: context.conversion_basis_date(),
                    units_per_pivot: units_per_czk,
                }),
                selection_reason: String::new(),
                source_id: Some("fake-czk"),
            })
        }

        async fn from_pivot_official(
            &self,
            _connection: &mut PgConnection,
            pivot_money: IsoMoney,
            target_currency: EcbCurrency,
            context: EcbConversionContext,
        ) -> Result<FromPivotConversion, EcbError> {
            let units_per_czk = fake_units_per_czk(target_currency);
            let native_money = target_currency.checked_money_from_pivot(
                pivot_money,
                self.pivot_currency(),
                units_per_czk,
            )?;
            Ok(FromPivotConversion {
                pivot_money,
                native_money,
                context,
                rate: ConversionRate::Manual(ManualRateObservation {
                    rate_date: context.conversion_basis_date(),
                    units_per_pivot: units_per_czk,
                }),
                selection_reason: String::new(),
                source_id: Some("fake-czk"),
            })
        }
    }

    async fn unused_connection() -> sqlx::pool::PoolConnection<sqlx::Postgres> {
        dotenvy::from_filename(".env_test").ok();
        let url = std::env::var("TEST_DATABASE_URL")
            .expect("TEST_DATABASE_URL must be set (see .env_test) to run this test");
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .expect("test database must be reachable");
        pool.acquire().await.expect("must acquire a connection")
    }

    fn selection() -> ResolvedExchangeRateSelection {
        ResolvedExchangeRateSelection::previous_publication(jiff::civil::date(2026, 8, 13))
    }

    #[tokio::test]
    async fn a_currency_that_already_is_the_native_currency_needs_no_hop() {
        let mut connection = unused_connection().await;
        let usd_100 = money_from_decimal(dec!(100), "USD").unwrap();
        let native_currency = EcbCurrency::from_user_input("USD").unwrap();

        let conversion = convert_via_pivot(
            &FakeCzkPivotSource,
            &mut connection,
            "unused",
            usd_100,
            native_currency,
            selection(),
        )
        .await
        .unwrap();

        assert!(conversion.into_pivot().is_none());
        assert!(conversion.from_pivot().is_none());
        assert_eq!(*conversion.native_money().amount(), dec!(100));
    }

    #[tokio::test]
    async fn native_currency_equal_to_the_pivot_needs_only_the_into_pivot_hop() {
        let mut connection = unused_connection().await;
        let usd_100 = money_from_decimal(dec!(100), "USD").unwrap();
        let czk = EcbCurrency::from_user_input("CZK").unwrap();

        let conversion = convert_via_pivot(
            &FakeCzkPivotSource,
            &mut connection,
            "unused",
            usd_100,
            czk,
            selection(),
        )
        .await
        .unwrap();

        assert!(conversion.into_pivot().is_some());
        assert!(conversion.from_pivot().is_none());
        assert_eq!(*conversion.native_money().amount(), dec!(2000));
        assert_eq!(conversion.native_money().currency().iso_alpha_code, "CZK");
    }

    #[tokio::test]
    async fn original_currency_equal_to_the_pivot_needs_only_the_from_pivot_hop() {
        let mut connection = unused_connection().await;
        let czk_2000 = money_from_decimal(dec!(2000), "CZK").unwrap();
        let usd = EcbCurrency::from_user_input("USD").unwrap();

        let conversion = convert_via_pivot(
            &FakeCzkPivotSource,
            &mut connection,
            "unused",
            czk_2000,
            usd,
            selection(),
        )
        .await
        .unwrap();

        assert!(conversion.into_pivot().is_none());
        assert!(conversion.from_pivot().is_some());
        assert_eq!(*conversion.native_money().amount(), dec!(100));
        assert_eq!(conversion.native_money().currency().iso_alpha_code, "USD");
    }

    /// Neither currency is the pivot: this is the case that only exists once a
    /// source's pivot is something other than the currency everyone happens to
    /// already be dealing in, so it is the one case ECB alone can never
    /// actually exercise (ECB's pivot, EUR, is also its most common native
    /// currency). 100 USD -> 2000 CZK -> 10000 JPY, chained through the pivot.
    #[tokio::test]
    async fn neither_currency_being_the_pivot_chains_both_hops() {
        let mut connection = unused_connection().await;
        let usd_100 = money_from_decimal(dec!(100), "USD").unwrap();
        let jpy = EcbCurrency::from_user_input("JPY").unwrap();

        let conversion = convert_via_pivot(
            &FakeCzkPivotSource,
            &mut connection,
            "unused",
            usd_100,
            jpy,
            selection(),
        )
        .await
        .unwrap();

        let into_pivot = conversion.into_pivot().expect("first hop into the pivot");
        let from_pivot = conversion
            .from_pivot()
            .expect("second hop out of the pivot");
        assert_eq!(into_pivot.pivot_money(), from_pivot.pivot_money());
        assert_eq!(*into_pivot.pivot_money().amount(), dec!(2000));
        assert_eq!(into_pivot.pivot_money().currency().iso_alpha_code, "CZK");
        assert_eq!(*conversion.native_money().amount(), dec!(10000));
        assert_eq!(conversion.native_money().currency().iso_alpha_code, "JPY");
    }
}
