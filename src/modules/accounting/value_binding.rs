use std::collections::HashMap;
use std::sync::Arc;

use common::field_type::FieldType;
use common::proto::kompress::tables_data::ImportReferenceMatch;
use sqlx::{PgExecutor, PgPool};
use tonic::Status;

use crate::capabilities::contracts::OutputKey;
use crate::catalog::shared::cell::Cell;
use crate::modules::accounting::{AccountNumber, JOURNAL_LINES_TABLE_NAME};

#[derive(Clone, Debug, Default)]
struct OutputNumbers(Option<Arc<HashMap<i64, String>>>);

impl OutputNumbers {
    async fn number(&self, pool: &PgPool, profile: &str, id: i64) -> Result<String, Status> {
        if let Some(number) = self.0.as_ref().and_then(|numbers| numbers.get(&id)) {
            return Ok(number.clone());
        }
        super::external_account_for_id(pool, profile, id).await
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AccountBinding {
    numbers: OutputNumbers,
    public_name: String,
    mapped_name: String,
    physical_name: String,
    defines_account: bool,
    /// The column links the account row, rather than holding its id as a
    /// plain number.
    link: bool,
}

impl AccountBinding {
    pub(crate) fn is_reference(&self) -> bool {
        !self.defines_account
    }

    pub(crate) fn physical_name(&self) -> &str {
        &self.physical_name
    }

    pub(crate) async fn expose_search_output(
        &self,
        _db_pool: &PgPool,
        _profile_name: &str,
        content: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, Status> {
        match content.get(&self.mapped_name) {
            Some(serde_json::Value::String(_)) => {
                if let Some(path) = content.remove(&self.mapped_name) {
                    content.insert(self.public_name.clone(), path);
                }
            }
            None | Some(serde_json::Value::Null) => {}
            _ => return Err(crate::error::internal("Indexed account path is invalid")),
        }
        Ok(self.public_name.clone())
    }

    pub(crate) fn add_input_name(
        &self,
        names: &mut crate::catalog::shared::row_data::ColumnNames,
    ) -> Result<(), Status> {
        names.insert(&self.public_name, &self.physical_name)
    }

    pub(crate) fn expose_name<'a>(&'a self, mapped_name: &'a str) -> &'a str {
        if mapped_name == self.mapped_name {
            &self.public_name
        } else {
            mapped_name
        }
    }
}

pub(crate) async fn load_account_binding(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<Option<AccountBinding>, Status> {
    let binding = sqlx::query!(
        r#"SELECT column_definition.display_name AS "public_name!", column_definition.display_name AS "mapped_name!",
                  column_definition.physical_name AS "physical_name!", FALSE AS "defines_account!", column_definition.field_type AS "field_type!"
           FROM table_accounting_definitions accounting
           JOIN table_definition_columns column_definition
             ON column_definition.table_definition_id = accounting.table_definition_id
            AND column_definition.physical_name = accounting.account_physical_column
           WHERE accounting.table_definition_id = $1
           UNION ALL
           SELECT column_definition.display_name, column_definition.display_name, column_definition.physical_name, FALSE, column_definition.field_type
           FROM table_definitions definition
           JOIN table_definition_columns column_definition
             ON column_definition.table_definition_id = definition.id
            AND column_definition.physical_name = 'account_ref'
           WHERE definition.id = $1
             AND definition.table_kind <> 'dynamic'
             AND definition.table_name = $2
           UNION ALL
           SELECT column_definition.display_name, column_definition.display_name, column_definition.physical_name, TRUE, column_definition.field_type
           FROM profile_account_definitions account_definition
           JOIN table_definition_columns column_definition
             ON column_definition.id = account_definition.account_column_id
           WHERE account_definition.table_definition_id = $1
           LIMIT 1"#,
        table_definition_id,
        JOURNAL_LINES_TABLE_NAME,
    )
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load account binding: {error}")))?;
    binding
        .map(|binding| {
            let field_type = FieldType::parse(&binding.field_type).map_err(crate::error::internal)?;
            Ok(AccountBinding {
                numbers: OutputNumbers::default(),
                public_name: binding.public_name,
                mapped_name: binding.mapped_name,
                physical_name: binding.physical_name,
                defines_account: binding.defines_account,
                link: field_type.link_target().is_some(),
            })
        })
        .transpose()
}

#[derive(Debug, PartialEq)]
enum AccountInput {
    Number(AccountNumber),
    Id(i64),
}

impl AccountInput {
    /// An account arrives as the text it was written as, whether the column
    /// stores it as a link or as a number; `mode` says whether that text is
    /// a path or an id.
    fn parse(value: Cell, mode: ImportReferenceMatch, field: &str) -> Result<Self, Status> {
        let invalid_id = || {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-6f671426ba9c",
                &[("v0", format!("{}", field))],
            )
        };
        let text = match value {
            Cell::Empty => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-c4ecd03c684b",
                    &[("v0", format!("{}", field))],
                ));
            }
            Cell::Text(text) => text,
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-bb317a6d0aad",
                    &[("v0", format!("{}", field))],
                ));
            }
        };
        match mode {
            ImportReferenceMatch::Key => AccountNumber::parse(&text)
                .map(Self::Number)
                .map_err(Status::invalid_argument),
            ImportReferenceMatch::Id => text
                .parse::<i64>()
                .ok()
                .filter(|id| *id > 0)
                .map(Self::Id)
                .ok_or_else(invalid_id),
        }
    }
}

pub(crate) async fn resolve_account_input(
    connection: &mut sqlx::PgConnection,
    profile_name: &str,
    table_definition_id: i64,
    binding: Option<&AccountBinding>,
    account_required: bool,
    reference_match: ImportReferenceMatch,
    data: &mut crate::catalog::shared::row_data::PhysicalRow<Cell>,
) -> Result<(), Status> {
    if reference_match == ImportReferenceMatch::Id
        && !binding.is_some_and(AccountBinding::is_reference)
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-9ebd4c8e4744",
        ));
    }
    let Some(binding) = binding else {
        return Ok(());
    };
    if binding.defines_account {
        return Ok(());
    }
    let Some(value) = data.remove(&binding.physical_name) else {
        if account_required {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-a0ce29281359",
                &[("v0", format!("{}", binding.public_name))],
            ));
        }
        return Ok(());
    };
    let account = AccountInput::parse(value, reference_match, &binding.public_name)?;
    let account_id = match account {
        AccountInput::Number(account) => {
            crate::modules::accounting::resolve_external_account_id_on(
                connection,
                profile_name,
                account.as_str(),
            )
            .await
        }
        AccountInput::Id(account_id) => {
            super::accounts::tracking::validate_account_id(
                connection,
                profile_name,
                account_id,
            )
            .await
        }
    }
    .map_err(|mut status| {
        let missing_account = status
            .metadata()
            .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
            .is_some_and(|reason| reason == common::grpc_error::ACCOUNT_NOT_FOUND_REASON);
        if missing_account {
            status.metadata_mut().insert_bin(
                common::grpc_error::ACCOUNT_FIELD_METADATA_KEY,
                tonic::metadata::MetadataValue::from_bytes(binding.public_name.as_bytes()),
            );
        }
        status
    })?;
    let account = if binding.link {
        Cell::Link { id: account_id, version: None }
    } else {
        Cell::Integer(account_id)
    };
    data.insert(binding.physical_name.clone(), account);
    Ok(())
}

pub(crate) async fn expose_account_output(
    db_pool: &PgPool,
    profile_name: &str,
    binding: Option<&AccountBinding>,
    data: &mut HashMap<String, String>,
) -> Result<(), Status> {
    let Some(binding) = binding else {
        return Ok(());
    };
    let Some(stored) = data.remove(&binding.mapped_name) else {
        return Ok(());
    };
    let account = if stored.is_empty() {
        String::new()
    } else {
        let account_id = stored.parse::<i64>().map_err(|_| {
            crate::error::internal(format!("Stored account reference '{stored}' is invalid"))
        })?;
        binding.numbers.number(db_pool, profile_name, account_id).await?
    };
    data.insert(binding.public_name.clone(), account);
    Ok(())
}

impl crate::capabilities::contracts::ValueBinding for AccountBinding {
    fn import_binding(&self) -> Option<crate::capabilities::contracts::ImportBinding<'_>> {
        Some(crate::capabilities::contracts::ImportBinding {
            physical_name: &self.physical_name,
            reference: self.is_reference(),
        })
    }

    fn add_input_names(
        &self,
        names: &mut crate::catalog::shared::row_data::ColumnNames,
    ) -> Result<(), Status> {
        self.add_input_name(names)
    }

    fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
        AccountBinding::expose_name(self, name)
    }

    async fn expose_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        _record_id: i64,
        data: &mut HashMap<String, String>,
    ) -> Result<(), Status> {
        expose_account_output(pool, profile_name, Some(self), data).await
    }

    async fn expose_search_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        data: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<Option<String>, Status> {
        AccountBinding::expose_search_output(self, pool, profile_name, data)
            .await
            .map(Some)
    }

    async fn decorate_read_response(
        &self,
        pool: &PgPool,
        profile_name: &str,
        table_definition_id: i64,
        record_id: i64,
        response: &mut common::proto::kompress::tables_data::GetTableDataResponse,
    ) -> Result<(), Status> {
        let posting =
            super::journal_id_for_source(pool, profile_name, table_definition_id, record_id)
                .await?;
        response
            .module_records
            .extend(posting.map(super::capability::posting_reference));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::ValueBindings;
    use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};

    #[test]
    fn account_input_mode_distinguishes_numeric_paths_from_ids() {
        let value = || Cell::Text("1015".into());
        assert_eq!(
            AccountInput::parse(value(), ImportReferenceMatch::Key, "Account").unwrap(),
            AccountInput::Number(AccountNumber::parse("1015").unwrap())
        );
        assert_eq!(
            AccountInput::parse(value(), ImportReferenceMatch::Id, "Account").unwrap(),
            AccountInput::Id(1015)
        );
        let path = Cell::Text("221201".into());
        assert_eq!(
            AccountInput::parse(path, ImportReferenceMatch::Key, "Renamed account").unwrap(),
            AccountInput::Number(AccountNumber::parse("221201").unwrap())
        );
    }

    #[test]
    fn account_id_input_requires_a_positive_exact_i64() {
        for invalid in ["", "0", "-1", "1.5", "221/20/1", "9223372036854775808"] {
            let value = Cell::Text(invalid.into());
            assert_eq!(
                AccountInput::parse(value, ImportReferenceMatch::Id, "Account")
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
        for value in [Cell::Integer(1015), Cell::Link { id: 1015, version: None }, Cell::Empty, Cell::Boolean(true)] {
            assert!(AccountInput::parse(value, ImportReferenceMatch::Id, "Account").is_err());
        }
        let value = Cell::Text(i64::MAX.to_string());
        assert_eq!(
            AccountInput::parse(value, ImportReferenceMatch::Id, "Account").unwrap(),
            AccountInput::Id(i64::MAX)
        );
    }

    fn bindings(public_name: &str, physical_name: &str) -> ValueBindings {
        ValueBindings::new(vec![
            crate::capabilities::runtime::ModuleValueBinding::Accounting(
                AccountValueBinding::Account(AccountBinding {
                    numbers: OutputNumbers::default(),
                    public_name: public_name.to_string(),
                    mapped_name: "stored_alias".to_string(),
                    physical_name: physical_name.to_string(),
                    defines_account: false,
                    link: false,
                }),
            ),
        ])
    }

    #[test]
    fn import_bindings_preserve_account_reference_metadata() {
        use crate::capabilities::runtime::ModuleValueBinding;

        for defines_account in [false, true] {
            for public_name in ["Account", "Renamed Account", "7"] {
                let bindings = ValueBindings::new(vec![
                    ModuleValueBinding::Accounting(AccountValueBinding::Account(AccountBinding {
                        numbers: OutputNumbers::default(),
                        public_name: public_name.into(),
                        mapped_name: public_name.into(),
                        physical_name: "8".into(),
                        defines_account,
                        link: false,
                    })),
                    ModuleValueBinding::Accounting(AccountValueBinding::Managed(
                        ManagedAccountBinding::default(),
                    )),
                ]);
                let imports = bindings.import_bindings();
                assert_eq!(imports.len(), 1);
                assert_eq!(imports[0].physical_name, "8");
                assert_eq!(imports[0].reference, !defines_account);
            }
        }
    }

    #[tokio::test]
    async fn builtin_bindings_preserve_order_fallback_and_errors_after_cloning() {
        use crate::capabilities::ValueBindings;
        use serde_json::{Value, json};

        fn require_send<T: Send>(value: T) -> T {
            value
        }
        fn binding(mapped: &str, public: &str) -> AccountValueBinding {
            AccountValueBinding::Account(AccountBinding {
                numbers: OutputNumbers::default(),
                public_name: public.to_string(),
                mapped_name: mapped.to_string(),
                physical_name: "7".to_string(),
                defines_account: false,
                link: false,
            })
        }

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .unwrap();
        let original = ValueBindings::new(
            vec![binding("stored", "first"), binding("first", "second")]
                .into_iter()
                .map(crate::capabilities::runtime::ModuleValueBinding::Accounting)
                .collect(),
        );
        let bindings = original.clone();
        drop(original);
        assert_eq!(bindings.expose_name("stored"), "second");

        let mut data = HashMap::from([("stored".to_string(), String::new())]);
        require_send(bindings.expose_output(&pool, "profile", 1, &mut data))
            .await
            .unwrap();
        assert_eq!(data, HashMap::from([("second".to_string(), String::new())]));

        let Value::Object(mut search) = json!({"stored": ""}) else {
            unreachable!()
        };
        let fallback = require_send(bindings.expose_search_output(&pool, "profile", &mut search))
            .await
            .unwrap();
        assert_eq!(fallback.as_deref(), Some("first"));
        assert_eq!(Value::Object(search), json!({"second": ""}));

        let mut data = HashMap::from([
            ("stored".to_string(), "invalid".to_string()),
            ("first".to_string(), String::new()),
        ]);
        assert!(
            require_send(bindings.expose_output(&pool, "profile", 1, &mut data))
                .await
                .is_err()
        );
        assert!(data.contains_key("first"));
        assert!(!data.contains_key("second"));

        let empty = ValueBindings::default();
        let before = data.clone();
        require_send(empty.expose_output(&pool, "profile", 1, &mut data))
            .await
            .unwrap();
        assert_eq!(data, before);
        let mut response = common::proto::kompress::tables_data::GetTableDataResponse::default();
        require_send(empty.decorate_read_response(&pool, "profile", 1, 1, &mut response))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn search_output_preserves_projected_account_paths() {
        use serde_json::{Value, json};

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .unwrap();
        for public_name in ["Account", "Renamed Account", "7", "stored_alias"] {
            for path in ["311", "311112", "221201", ""] {
                let bindings = bindings(public_name, "account_id");
                let Value::Object(mut content) = json!({"stored_alias": path, "unrelated": "kept"})
                else {
                    unreachable!()
                };
                let fallback = bindings
                    .expose_search_output(&pool, "profile", &mut content)
                    .await
                    .unwrap();
                assert_eq!(fallback.as_deref(), Some(public_name));
                assert_eq!(content.get(public_name), Some(&json!(path)));
                assert_eq!(content.get("unrelated"), Some(&json!("kept")));
                assert_eq!(content.len(), 2);
            }
        }
        for invalid in [json!(311), json!(true), json!([]), json!({})] {
            let bindings = bindings("Account", "account_id");
            let Value::Object(mut content) = json!({"stored_alias": invalid}) else {
                unreachable!()
            };
            assert!(
                bindings
                    .expose_search_output(&pool, "profile", &mut content)
                    .await
                    .is_err()
            );
        }
    }

    #[test]
    fn registered_bindings_resolve_renamed_aliases_and_reject_duplicate_or_unknown_input() {
        for alias in ["Account", "Renamed Account"] {
            let mut names = ColumnNames::default();
            let bindings = bindings(alias, "7");
            bindings.add_input_names(&mut names).unwrap();
            let row =
                PhysicalRow::from_public(HashMap::from([(alias.to_string(), 42)]), &names, &[])
                    .unwrap();
            assert_eq!(row.get("7"), Some(&42));
            for invalid in ["7", "unknown"] {
                assert!(
                    PhysicalRow::from_public(
                        HashMap::from([(invalid.to_string(), 42)]),
                        &names,
                        &[],
                    )
                    .is_err()
                );
            }
            assert!(
                PhysicalRow::from_public(
                    HashMap::from([(alias.to_string(), 42), (alias.to_uppercase(), 43)]),
                    &names,
                    &[],
                )
                .is_err()
            );
            assert_eq!(bindings.clone().expose_name("stored_alias"), alias);
            assert_eq!(bindings.expose_name("unrelated"), "unrelated");
        }
    }

    #[tokio::test]
    async fn batch_account_numbers_skip_empty_and_invalid_references() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused").unwrap();
        pool.close().await;
        let batch = bindings("Account", "7").prepare_outputs(&pool, "profile", |_| Vec::new()).await;
        let mut data = HashMap::from([("stored_alias".into(), String::new())]);
        batch.expose_output(&pool, "profile", 1, &mut data).await.unwrap();
        assert_eq!(data["Account"], "");

        data.insert("stored_alias".into(), "invalid".into());
        let error = batch.expose_output(&pool, "profile", 2, &mut data).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal);
        assert_eq!(std::error::Error::source(&error).unwrap().to_string(),
            "Stored account reference 'invalid' is invalid");
    }

    #[test]
    fn registered_bindings_preserve_physical_looking_aliases_and_reject_conflicts() {
        let mut names = ColumnNames::default();
        names.insert("Account", "7").unwrap();
        bindings("7", "8").add_input_names(&mut names).unwrap();
        let row = PhysicalRow::from_public(
            HashMap::from([("Account".to_string(), 42), ("7".to_string(), 43)]),
            &names,
            &[],
        )
        .unwrap();
        assert_eq!(row.get("7"), Some(&42));
        assert_eq!(row.get("8"), Some(&43));
        assert!(
            bindings("ACCOUNT", "9")
                .add_input_names(&mut names)
                .is_err()
        );
    }
}

#[derive(Clone, Default)]
pub(crate) struct ManagedAccountBinding {
    numbers: OutputNumbers,
}

impl crate::capabilities::contracts::ValueBinding for ManagedAccountBinding {
    async fn expose_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        record_id: i64,
        data: &mut HashMap<String, String>,
    ) -> Result<(), Status> {
        let path = self.numbers.number(pool, profile_name, record_id).await?;
        data.insert(common::system_column::ACCOUNT_API_COLUMN.to_string(), path);
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) enum AccountValueBinding {
    Account(AccountBinding),
    Managed(ManagedAccountBinding),
}

impl crate::capabilities::contracts::ValueBinding for AccountValueBinding {
    async fn prepare_outputs(
        bindings: Vec<&mut Self>,
        pool: &PgPool,
        profile_name: &str,
        ids: impl Fn(OutputKey<'_>) -> Vec<i64>,
    ) {
        let ids = bindings.iter().flat_map(|binding| match binding {
            Self::Account(binding) => ids(OutputKey::Column(&binding.mapped_name)),
            Self::Managed(_) => ids(OutputKey::RecordId),
        }).collect::<Vec<_>>();
        if ids.is_empty() { return; }

        // A speculative lookup must not record a diagnostic ahead of the row that fails.
        let Ok(Some(accounts)) = super::accounts::tracking::find_account_tracking_relation(pool, profile_name).await else {
            return;
        };
        let Ok(rows) = sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
            "SELECT id, number FROM {} WHERE id = ANY($1) AND deleted = FALSE",
            accounts.table()
        )))
        .bind(ids)
        .fetch_all(pool)
        .await else { return };
        let numbers = OutputNumbers(Some(Arc::new(rows.into_iter().collect())));
        for binding in bindings {
            match binding {
                Self::Account(binding) => binding.numbers = numbers.clone(),
                Self::Managed(binding) => binding.numbers = numbers.clone(),
            }
        }
    }

    fn import_binding(&self) -> Option<crate::capabilities::contracts::ImportBinding<'_>> {
        use crate::capabilities::contracts::ValueBinding;
        match self {
            Self::Account(binding) => ValueBinding::import_binding(binding),
            Self::Managed(binding) => ValueBinding::import_binding(binding),
        }
    }

    fn add_input_names(
        &self,
        names: &mut crate::catalog::shared::row_data::ColumnNames,
    ) -> Result<(), Status> {
        use crate::capabilities::contracts::ValueBinding;
        match self {
            Self::Account(binding) => ValueBinding::add_input_names(binding, names),
            Self::Managed(binding) => ValueBinding::add_input_names(binding, names),
        }
    }

    fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
        use crate::capabilities::contracts::ValueBinding;
        match self {
            Self::Account(binding) => ValueBinding::expose_name(binding, name),
            Self::Managed(binding) => ValueBinding::expose_name(binding, name),
        }
    }

    async fn expose_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        record_id: i64,
        data: &mut HashMap<String, String>,
    ) -> Result<(), Status> {
        use crate::capabilities::contracts::ValueBinding;
        match self {
            Self::Account(binding) => {
                ValueBinding::expose_output(binding, pool, profile_name, record_id, data).await
            }
            Self::Managed(binding) => {
                ValueBinding::expose_output(binding, pool, profile_name, record_id, data).await
            }
        }
    }

    async fn expose_search_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        data: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<Option<String>, Status> {
        use crate::capabilities::contracts::ValueBinding;
        match self {
            Self::Account(binding) => {
                ValueBinding::expose_search_output(binding, pool, profile_name, data).await
            }
            Self::Managed(binding) => {
                ValueBinding::expose_search_output(binding, pool, profile_name, data).await
            }
        }
    }

    async fn decorate_read_response(
        &self,
        pool: &PgPool,
        profile_name: &str,
        table_definition_id: i64,
        record_id: i64,
        response: &mut common::proto::kompress::tables_data::GetTableDataResponse,
    ) -> Result<(), Status> {
        use crate::capabilities::contracts::ValueBinding;
        match self {
            Self::Account(binding) => {
                ValueBinding::decorate_read_response(
                    binding,
                    pool,
                    profile_name,
                    table_definition_id,
                    record_id,
                    response,
                )
                .await
            }
            Self::Managed(binding) => {
                ValueBinding::decorate_read_response(
                    binding,
                    pool,
                    profile_name,
                    table_definition_id,
                    record_id,
                    response,
                )
                .await
            }
        }
    }
}

pub(crate) async fn load_value_bindings(
    connection: &mut sqlx::PgConnection,
    table_definition_id: i64,
) -> Result<Vec<AccountValueBinding>, Status> {
    let mut bindings = Vec::new();
    if let Some(binding) = load_account_binding(&mut *connection, table_definition_id).await? {
        bindings.push(AccountValueBinding::Account(binding));
    }
    let managed_accounts = sqlx::query_scalar!(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM table_definitions
            WHERE id = $1
              AND table_name = $2
        ) AS "exists!"
        "#,
        table_definition_id,
        super::LEDGER_ACCOUNTS_TABLE_NAME,
    )
    .fetch_one(connection)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load account table binding: {error}"))
    })?;
    if managed_accounts {
        bindings.push(AccountValueBinding::Managed(ManagedAccountBinding::default()));
    }
    Ok(bindings)
}
