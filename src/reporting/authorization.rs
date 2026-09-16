use super::{ReportingServiceImpl, store};
use crate::auth::rbac;
use common::proto::komp_ac::analytics::*;
use tonic::{Request, Status};
use uuid::Uuid;

pub(super) struct Actor {
    pub id: Uuid,
    pub role: String,
    pub manage: bool,
    pub today: jiff::civil::Date,
}

impl Actor {
    pub fn require_manage(&self) -> Result<(), Status> {
        if self.manage {
            Ok(())
        } else {
            Err(Status::permission_denied(
                "Managing analytics reports requires structural analytics permission",
            ))
        }
    }
}

impl ReportingServiceImpl {
    pub(super) async fn actor<T>(&self, request: &Request<T>) -> Result<Actor, Status> {
        let id = rbac::claims(request)?.sub;
        let role = rbac::role_of(&self.pool, request).await?;
        let manage = rbac::enforce(&role, rbac::area::ANALYTICS, rbac::MANAGE)
            .map_err(|error| crate::error::internal(error.to_string()))?;
        let timezone = sqlx::query_scalar::<_, String>("SELECT timezone FROM users WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(store::database_error)?
            .unwrap_or_else(|| "UTC".into());
        let today = jiff::Timestamp::now()
            .in_tz(&timezone)
            .map_err(|error| crate::error::internal(error.to_string()))?
            .date();
        Ok(Actor {
            id,
            role,
            manage,
            today,
        })
    }

    pub(super) async fn published_report(
        &self,
        actor: &Actor,
        profile: &str,
        asset: &store::Asset,
    ) -> Result<store::Version, Status> {
        let version = store::published(&self.pool, asset, actor).await?;
        self.require_source_access(actor, profile, &version.definition, &version.datasets).await?;
        Ok(version)
    }

    #[cfg(not(feature = "datafusion"))]
    pub(super) async fn require_source_access(
        &self,
        _actor: &Actor,
        _profile: &str,
        _definition: &ReportDefinition,
        _snapshots: &[ReportDatasetSnapshot],
    ) -> Result<(), Status> {
        Err(Status::unimplemented("Analytics reports require the datafusion feature"))
    }
}
