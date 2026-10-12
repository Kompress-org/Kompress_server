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
    pub fn can_edit(&self, asset: &store::Asset) -> bool {
        self.manage || asset.created_by == self.id
    }

    pub fn require_edit(&self, asset: &store::Asset) -> Result<(), Status> {
        if self.can_edit(asset) {
            Ok(())
        } else {
            Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-2df72e8c1c65",
            ))
        }
    }

    pub fn require_manage(&self) -> Result<(), Status> {
        if self.manage {
            Ok(())
        } else {
            Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-425e45005bef",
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
        let version = store::published(&self.pool, asset).await?;
        self.require_source_access(actor, profile, &version.definition, &version.datasets)
            .await?;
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
        Err(crate::i18n::status(
            tonic::Code::Unimplemented,
            "server-6a961f1b4909",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn draft_editing_is_limited_to_owner_or_report_manager() {
        let mut actor = Actor {
            id: Uuid::new_v4(),
            role: "reader".into(),
            manage: false,
            today: jiff::civil::Date::new(2026, 9, 18).unwrap(),
        };
        let asset = store::Asset {
            id: Uuid::new_v4(),
            schema_id: 1,
            created_by: actor.id,
            kind: ReportAssetKind::Dashboard.into(),
            draft: sqlx::types::Json(ReportDefinition::default()),
            draft_revision: 1,
            published_version: 0,
            archived: false,
            updated_at: jiff::Timestamp::UNIX_EPOCH.into(),
        };
        assert!(actor.require_edit(&asset).is_ok());
        assert!(actor.require_manage().is_err());
        actor.id = Uuid::new_v4();
        assert_eq!(
            actor.require_edit(&asset).unwrap_err().code(),
            tonic::Code::PermissionDenied
        );
        actor.manage = true;
        assert!(actor.require_edit(&asset).is_ok());
    }
}
