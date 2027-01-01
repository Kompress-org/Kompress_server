//! The host controls executable paths. Administrators can select and order
//! those paths for the whole database, or probe a single one using test data.
use std::{collections::HashSet, path::PathBuf, time::Duration};

use common::proto::kompress::einvoicing as api;
use sqlx::PgPool;
use tonic::{Code, Status};

use super::probe::{availability, probe};
use super::report::{Release, Report};
use super::runner;
use crate::digest::sha256_hex;

struct Entry {
    id: String,
    path: PathBuf,
}

struct Catalog(Vec<Entry>);

#[derive(sqlx::FromRow, serde::Serialize)]
struct Preferences {
    revision: i64,
    enabled: bool,
    ordered_ids: Vec<String>,
}

impl Preferences {
    async fn read(db: &PgPool) -> Result<Self, sqlx::Error> {
        sqlx::query_as(
            "SELECT revision, enabled, ordered_ids FROM einvoicing_local_validators WHERE singleton",
        )
        .fetch_one(db)
        .await
    }
}

fn invalid_selection() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-local-validators-invalid")
}

fn stale() -> Status {
    crate::i18n::status(Code::Aborted, "server-local-validators-changed")
}

impl Catalog {
    fn configured() -> Self {
        let paths = std::env::var_os("KOMPRESS_PEPPOL_VALIDATORS").unwrap_or_default();
        Self::new(std::env::split_paths(&paths))
    }

    fn new(paths: impl IntoIterator<Item = PathBuf>) -> Self {
        let mut seen = HashSet::new();
        Self(
            paths
                .into_iter()
                .filter(|path| {
                    path.is_absolute() && path.file_name().is_some() && seen.insert(path.clone())
                })
                .map(|path| Entry {
                    id: sha256_hex(path.as_os_str().as_encoded_bytes()),
                    path,
                })
                .collect(),
        )
    }

    fn find(&self, id: &str) -> Option<&Entry> {
        self.0.iter().find(|entry| entry.id == id)
    }

    fn selection(&self, preferences: &Preferences) -> (bool, Vec<&Entry>) {
        // Revision zero is the host's initial opt-in. Once saved, a newly
        // installed program must be explicitly selected, even after a restart.
        let entries: Vec<_> = if preferences.revision == 0 {
            self.0.iter().collect()
        } else {
            preferences
                .ordered_ids
                .iter()
                .filter_map(|id| self.find(id))
                .collect()
        };
        let enabled = (preferences.revision == 0 || preferences.enabled) && !entries.is_empty();
        (enabled, entries)
    }

    /// Names the saved settings together with the programs installed here.
    fn settings_token(&self, preferences: &Preferences) -> Result<String, Status> {
        let ids: Vec<_> = self.0.iter().map(|entry| &entry.id).collect();
        let bytes = serde_json::to_vec(&(ids, preferences)).map_err(crate::error::internal)?;
        Ok(sha256_hex(&bytes))
    }

    async fn settings(
        &self,
        preferences: &Preferences,
    ) -> Result<api::LocalValidatorSettings, Status> {
        let (enabled, selection) = self.selection(preferences);
        let mut validators = Vec::with_capacity(self.0.len());
        for entry in &self.0 {
            let basename = entry.path.file_name().unwrap_or_default();
            let mut name = basename.to_string_lossy().into_owned();
            if self
                .0
                .iter()
                .any(|other| other.id != entry.id && other.path.file_name() == Some(basename))
            {
                name.push_str(&format!(" ({})", &entry.id[..8]));
            }
            validators.push(api::LocalValidator {
                id: entry.id.clone(),
                name,
                status: availability(&entry.path).await.into(),
            });
        }
        Ok(api::LocalValidatorSettings {
            enabled,
            ordered_ids: selection.iter().map(|entry| entry.id.clone()).collect(),
            validators,
            rules_version: Release::current()?.version().into(),
            settings_token: self.settings_token(preferences)?,
            using_server_defaults: preferences.revision == 0,
        })
    }

    async fn save(
        &self,
        db: &PgPool,
        request: api::SetLocalValidatorSettingsRequest,
    ) -> Result<api::LocalValidatorSettings, Status> {
        let previous = Preferences::read(db)
            .await
            .map_err(crate::error::database)?;
        if request.settings_token != self.settings_token(&previous)? {
            return Err(stale());
        }
        let mut seen = HashSet::new();
        if (request.enabled && request.ordered_ids.is_empty())
            || request.ordered_ids.len() > self.0.len()
            || request
                .ordered_ids
                .iter()
                .any(|id| self.find(id).is_none() || !seen.insert(id))
        {
            return Err(invalid_selection());
        }
        let saved = sqlx::query_as::<_, Preferences>(
            "UPDATE einvoicing_local_validators
             SET revision = revision + 1, enabled = $1, ordered_ids = $2
             WHERE singleton AND revision = $3
             RETURNING revision, enabled, ordered_ids",
        )
        .bind(request.enabled)
        .bind(&request.ordered_ids)
        .bind(previous.revision)
        .fetch_optional(db)
        .await
        .map_err(crate::error::database)?
        .ok_or_else(stale)?;
        self.settings(&saved).await
    }

    async fn test(&self, id: &str) -> Result<api::TestLocalValidatorResponse, Status> {
        let entry = self.find(id).ok_or_else(invalid_selection)?;
        let release = Release::current()?;
        Ok(api::TestLocalValidatorResponse {
            id: entry.id.clone(),
            status: probe(&entry.path, release).await.into(),
            rules_version: release.version().into(),
        })
    }
}

pub(in crate::modules::einvoicing) async fn get_settings(
    db: &PgPool,
) -> Result<api::LocalValidatorSettings, Status> {
    let preferences = Preferences::read(db)
        .await
        .map_err(crate::error::database)?;
    Catalog::configured().settings(&preferences).await
}

pub(in crate::modules::einvoicing) async fn save_settings(
    db: &PgPool,
    request: api::SetLocalValidatorSettingsRequest,
) -> Result<api::LocalValidatorSettings, Status> {
    Catalog::configured().save(db, request).await
}

pub(in crate::modules::einvoicing) async fn test_validator(
    id: &str,
) -> Result<api::TestLocalValidatorResponse, Status> {
    Catalog::configured().test(id).await
}

#[derive(Default)]
pub(crate) struct LocalValidators(Vec<PathBuf>);

impl LocalValidators {
    #[cfg(all(test, unix))]
    pub(in crate::modules::einvoicing) fn test_helper(dir: &std::path::Path, body: &str) -> Self {
        Self(vec![runner::executable(dir, "validate", body)])
    }

    pub(in crate::modules::einvoicing) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) async fn load(db: &PgPool) -> Self {
        Self::from_catalog(db, &Catalog::configured()).await
    }

    async fn from_catalog(db: &PgPool, catalog: &Catalog) -> Self {
        if catalog.0.is_empty() {
            return Self::default();
        }
        // Keep this read outside the business transaction. If the selection
        // is unknown, skip diagnostics rather than granting access to XML.
        let Ok(Ok(preferences)) =
            tokio::time::timeout(Duration::from_secs(1), Preferences::read(db)).await
        else {
            return Self::default();
        };
        let (enabled, entries) = catalog.selection(&preferences);
        if !enabled {
            return Self::default();
        }
        Self(
            entries
                .into_iter()
                .map(|entry| entry.path.clone())
                .collect(),
        )
    }

    pub(in crate::modules::einvoicing) async fn check(self, xml: &str) -> super::LocalCheck {
        if self.is_empty() {
            return super::LocalCheck::Skipped;
        }
        super::LocalCheck::Attempted(self.validate(xml).await)
    }

    pub(in crate::modules::einvoicing) async fn validate(self, xml: &str) -> Option<Report> {
        runner::validate(xml, self.0).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{jwt::Claims, middleware::AuthenticatedUser, rbac};
    use crate::modules::einvoicing::grpc::EinvoicingService;
    use api::einvoicing_server::Einvoicing;
    use tonic::Request;

    #[sqlx::test(migrations = false)]
    async fn only_selected_host_programs_can_receive_invoices(db: PgPool) {
        let dir = tempfile::tempdir().unwrap();
        let primary = dir.path().join("first/check");
        let backup = dir.path().join("second/check");
        let new = dir.path().join("new");
        let catalog = Catalog::new([
            primary.clone(),
            PathBuf::from("relative"),
            primary.clone(),
            backup.clone(),
        ]);
        // No settings table, no disclosure. A failed preference read must
        // never fall back to running everything the host installed.
        assert!(
            LocalValidators::from_catalog(&db, &catalog)
                .await
                .0
                .is_empty()
        );
        crate::db::migrate(&db).await.unwrap();
        let preferences = Preferences::read(&db).await.unwrap();
        let initial = catalog.settings(&preferences).await.unwrap();
        assert!(initial.using_server_defaults);
        assert!(
            Catalog::new([])
                .settings(&preferences)
                .await
                .unwrap()
                .using_server_defaults
        );
        assert!(initial.enabled);
        assert_eq!(initial.validators.len(), 2);
        let first = &initial.validators[0];
        let second = &initial.validators[1];
        assert_ne!(first.name, second.name);
        assert!(!first.name.contains("first"));
        assert_eq!(first.status(), api::LocalValidatorStatus::Missing);
        assert_eq!(
            LocalValidators::from_catalog(&db, &catalog).await.0,
            [primary.clone(), backup.clone()]
        );
        assert_eq!(
            catalog
                .test(&primary.to_string_lossy())
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );

        let save = |ordered_ids| api::SetLocalValidatorSettingsRequest {
            enabled: true,
            ordered_ids,
            settings_token: initial.settings_token.clone(),
        };
        for ids in [
            vec![],
            vec![first.id.clone(), first.id.clone()],
            vec![String::from("unknown")],
        ] {
            let error = catalog.save(&db, save(ids)).await.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument);
        }

        let request = save(initial.ordered_ids.clone());
        let expanded = Catalog::new([new.clone(), primary.clone(), backup.clone()]);
        assert_eq!(
            expanded
                .save(&db, request.clone())
                .await
                .unwrap_err()
                .code(),
            Code::Aborted
        );
        let saved = catalog.save(&db, request.clone()).await.unwrap();
        assert!(!saved.using_server_defaults);
        assert_ne!(saved.settings_token, initial.settings_token);
        assert_eq!(
            catalog.save(&db, request).await.unwrap_err().code(),
            Code::Aborted
        );
        assert_eq!(
            LocalValidators::from_catalog(&db, &expanded).await.0,
            [primary.clone(), backup.clone()]
        );
        let reorder = api::SetLocalValidatorSettingsRequest {
            enabled: true,
            ordered_ids: vec![second.id.clone(), first.id.clone()],
            settings_token: saved.settings_token,
        };
        let saved = catalog.save(&db, reorder).await.unwrap();
        assert_eq!(
            LocalValidators::from_catalog(&db, &expanded).await.0,
            [backup, primary]
        );

        let persisted = Preferences::read(&db).await.unwrap();
        let replaced = Catalog::new([new]).settings(&persisted).await.unwrap();
        assert!(!replaced.using_server_defaults);
        assert!(!replaced.enabled);
        assert!(replaced.ordered_ids.is_empty());
        assert_eq!(replaced.validators.len(), 1);
        let disabled = api::SetLocalValidatorSettingsRequest {
            enabled: false,
            ordered_ids: vec![second.id.clone()],
            settings_token: saved.settings_token,
        };
        let settings = catalog.save(&db, disabled).await.unwrap();
        assert!(!settings.enabled);
        assert_eq!(settings.ordered_ids, [second.id.clone()]);
        assert!(
            LocalValidators::from_catalog(&db, &expanded)
                .await
                .0
                .is_empty()
        );
        assert_eq!(
            catalog.test(&second.id).await.unwrap().status(),
            api::LocalValidatorStatus::Missing
        );
    }

    fn guest<T: Default>() -> Request<T> {
        let mut request = Request::new(T::default());
        let id = uuid::Uuid::new_v4();
        request.extensions_mut().insert(Claims {
            sub: id,
            exp: i64::MAX,
            iat: 0,
            epoch: 0,
        });
        request.extensions_mut().insert(AuthenticatedUser {
            id,
            role: rbac::GUEST.into(),
        });
        request
    }

    #[sqlx::test(migrations = false)]
    #[serial_test::serial]
    async fn all_validator_operations_require_validation_management(db: PgPool) {
        crate::db::migrate(&db).await.unwrap();
        if rbac::init_rbac(&db).await.is_err() {
            rbac::reload(&db).await.unwrap();
        }
        for role in [rbac::ADMIN, rbac::SUPERADMIN] {
            assert!(rbac::may_manage_area(role, rbac::area::VALIDATION).unwrap());
        }
        let service = EinvoicingService {
            db_pool: crate::db::DatabaseContext::new(db),
            indexer_tx: tokio::sync::mpsc::channel(1).0,
        };
        let anonymous = service
            .get_local_validator_settings(Request::new(Default::default()))
            .await
            .unwrap_err();
        assert_eq!(anonymous.code(), Code::Unauthenticated);
        for error in [
            service
                .get_local_validator_settings(guest())
                .await
                .unwrap_err(),
            service
                .set_local_validator_settings(guest())
                .await
                .unwrap_err(),
            service.test_local_validator(guest()).await.unwrap_err(),
        ] {
            assert_eq!(error.code(), Code::PermissionDenied);
        }
    }
}
