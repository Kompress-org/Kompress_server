use sqlx::PgPool;
use tonic::Status;

use crate::auth::rbac;

pub(super) async fn authorize_catalog_search(
    pool: &PgPool,
    role: &str,
    profile: &str,
) -> Result<(), Status> {
    rbac::authorize_table_for_role(
        pool,
        role,
        profile,
        super::LEDGER_ACCOUNTS_TABLE_NAME,
        rbac::action::READ,
    )
    .await
}
