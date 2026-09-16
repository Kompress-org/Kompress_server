use super::{ReportingServiceImpl, store};
use crate::auth::rbac;
use common::proto::komp_ac::analytics::*;
use common::reporting::enum_value;
use std::collections::HashSet;
use tonic::{Request, Status};
use uuid::Uuid;

pub(super) const ALL_CAPABILITIES: [ReportCapability; 5] = [
    ReportCapability::View,
    ReportCapability::Filter,
    ReportCapability::Drill,
    ReportCapability::Export,
    ReportCapability::Customize,
];

pub(super) struct Actor {
    pub id: Uuid,
    pub role: String,
    pub roles: HashSet<String>,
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

    pub fn capabilities(
        &self,
        definition: &ReportDefinition,
    ) -> Result<HashSet<ReportCapability>, Status> {
        if self.manage {
            return Ok(ALL_CAPABILITIES.into_iter().collect());
        }
        let Some(report_definition::Content::Dashboard(dashboard)) = &definition.content else {
            return Ok(HashSet::new());
        };
        let mut capabilities = HashSet::new();
        for grant in &dashboard.grants {
            let matches = match &grant.subject {
                Some(report_grant::Subject::Role(role)) => self.roles.contains(role),
                Some(report_grant::Subject::UserId(id)) => {
                    Uuid::parse_str(id).ok() == Some(self.id)
                }
                None => false,
            };
            if matches {
                for capability in &grant.capabilities {
                    capabilities.insert(
                        enum_value(*capability, "report capability")
                            .map_err(Status::failed_precondition)?,
                    );
                }
            }
        }
        Ok(capabilities)
    }

    pub fn require(
        &self,
        definition: &ReportDefinition,
        capability: ReportCapability,
    ) -> Result<(), Status> {
        let capabilities = self.capabilities(definition)?;
        if capabilities.contains(&ReportCapability::View) && capabilities.contains(&capability) {
            Ok(())
        } else {
            Err(Status::permission_denied(
                "This report does not allow the requested operation",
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
        let roles = sqlx::query_scalar::<_, String>(
            "WITH RECURSIVE lineage(name, parent) AS (
                SELECT name, parent FROM roles WHERE name = $1
                UNION
                SELECT parent_role.name, parent_role.parent FROM roles parent_role
                JOIN lineage ON parent_role.name = lineage.parent
            ) SELECT name FROM lineage",
        )
        .bind(&role)
        .fetch_all(&self.pool)
        .await
        .map_err(store::database_error)?
        .into_iter()
        .collect();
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
            roles,
            manage,
            today,
        })
    }

    pub(super) async fn validate_grants(
        &self,
        dashboard: &ReportDashboardDefinition,
    ) -> Result<(), Status> {
        for grant in &dashboard.grants {
            let exists = match grant
                .subject
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("Grant subject is required"))?
            {
                report_grant::Subject::Role(role) => sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS (SELECT 1 FROM roles WHERE name = $1)",
                )
                .bind(role)
                .fetch_one(&self.pool)
                .await
                .map_err(store::database_error)?,
                report_grant::Subject::UserId(id) => sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS (SELECT 1 FROM users WHERE id = $1)",
                )
                .bind(store::uuid(id)?)
                .fetch_one(&self.pool)
                .await
                .map_err(store::database_error)?,
            };
            if !exists {
                return Err(Status::invalid_argument(
                    "A report grant refers to a missing role or user",
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn combines_user_and_inherited_role_grants_without_granting_management() {
        let id = Uuid::new_v4();
        let actor = Actor {
            id,
            role: "regional".into(),
            roles: HashSet::from(["regional".into(), "accountant".into()]),
            manage: false,
            today: jiff::civil::Date::new(2026, 9, 16).unwrap(),
        };
        let definition = ReportDefinition {
            schema_version: 1,
            content: Some(report_definition::Content::Dashboard(
                ReportDashboardDefinition {
                    grants: vec![
                        ReportGrant {
                            subject: Some(report_grant::Subject::Role("accountant".into())),
                            capabilities: vec![
                                ReportCapability::View.into(),
                                ReportCapability::Filter.into(),
                            ],
                        },
                        ReportGrant {
                            subject: Some(report_grant::Subject::UserId(id.to_string())),
                            capabilities: vec![
                                ReportCapability::View.into(),
                                ReportCapability::Export.into(),
                            ],
                        },
                    ],
                    ..Default::default()
                },
            )),
        };
        assert!(actor.require(&definition, ReportCapability::Filter).is_ok());
        assert!(actor.require(&definition, ReportCapability::Export).is_ok());
        assert!(
            actor
                .require(&definition, ReportCapability::Customize)
                .is_err()
        );
        assert!(actor.require_manage().is_err());
    }
}
