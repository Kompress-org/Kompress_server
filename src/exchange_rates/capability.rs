use sqlx::PgPool;
use tonic::Status;

use crate::capabilities::{Capability, Extensions, HookFuture, RowInput, RowMutation};

pub(crate) struct ExchangeRatesCapability;

impl Capability for ExchangeRatesCapability {
    fn id(&self) -> &'static str {
        "exchange_rates"
    }

    fn row_input<'a>(
        &'a self,
        _pool: &'a PgPool,
        input: &'a mut RowInput<'_>,
        _state: &'a mut Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async move {
            if input.table.table_name == crate::accounting::CUSTOM_EXCHANGE_RATES_TABLE_NAME {
                match input.mutation {
                    RowMutation::Insert => {
                        super::validate_custom_rate_post_input(input.data, input.names)?
                    }
                    RowMutation::Update => {
                        super::validate_custom_rate_put_input(input.data, input.names)?
                    }
                    RowMutation::Delete => {}
                }
            }
            Ok(())
        })
    }

    fn storage_error(&self, error: &sqlx::Error, _state: &Extensions) -> Option<Status> {
        super::duplicate_custom_rate_status(error)
    }
}
