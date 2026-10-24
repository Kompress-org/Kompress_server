use std::collections::HashMap;

use common::field_type::FieldType;
use common::proto::komp_ac::tables_data::ImportReferenceMatch;
use sqlx::{PgExecutor, PgPool};
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::modules::accounting::JOURNAL_LINES_TABLE_NAME;

#[derive(Clone, Debug)]
pub(crate) struct AccountBinding {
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
    let binding = sqlx::query_as::<_, (String, String, String, bool, String)>(
        r#"SELECT column_definition.display_name, column_definition.display_name, column_definition.physical_name, FALSE, column_definition.field_type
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
             AND definition.table_kind = 'system'
             AND definition.table_name = $2
           UNION ALL
           SELECT column_definition.display_name, column_definition.display_name, column_definition.physical_name, TRUE, column_definition.field_type
           FROM profile_account_definitions account_definition
           JOIN table_definition_columns column_definition
             ON column_definition.id = account_definition.account_column_id
           WHERE account_definition.table_definition_id = $1
           LIMIT 1"#,
    )
    .bind(table_definition_id)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load account binding: {error}")))?;
    binding
        .map(|(public_name, mapped_name, physical_name, defines_account, field_type)| {
            let field_type = FieldType::parse(&field_type).map_err(crate::error::internal)?;
            Ok(AccountBinding {
                public_name,
                mapped_name,
                physical_name,
                defines_account,
                link: field_type.link_target().is_some(),
            })
        })
        .transpose()
}

#[derive(Debug, PartialEq)]
enum AccountInput {
    Path(String),
    Id(i64),
}

impl AccountInput {
    /// `link` says whether the column takes the account as a link or as a
    /// plain number.
    fn parse(value: Cell, mode: ImportReferenceMatch, link: bool, field: &str) -> Result<Self, Status> {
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
            Cell::Link { id, .. } if mode == ImportReferenceMatch::Id && link => {
                return (id > 0).then_some(Self::Id(id)).ok_or_else(invalid_id);
            }
            Cell::Integer(id) if mode == ImportReferenceMatch::Id && !link => {
                return (id > 0).then_some(Self::Id(id)).ok_or_else(invalid_id);
            }
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-bb317a6d0aad",
                    &[("v0", format!("{}", field))],
                ));
            }
        };
        match mode {
            ImportReferenceMatch::Key => Ok(Self::Path(text)),
            // Imported ids arrive as the text of the file.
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
    db_pool: &PgPool,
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
    let account = AccountInput::parse(value, reference_match, binding.link, &binding.public_name)?;
    let currency =
        crate::modules::accounting::accounting_reference_currency(db_pool, table_definition_id)
            .await?
            .ok_or_else(|| crate::error::internal("Accounting table has no account currency"))?;
    let account_id = match account {
        AccountInput::Path(account) => {
            crate::modules::accounting::resolve_external_account_id(
                db_pool,
                profile_name,
                &account,
                &currency,
            )
            .await
        }
        AccountInput::Id(account_id) => {
            super::accounts::tracking::validate_account_id(
                db_pool,
                profile_name,
                account_id,
                &currency,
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
        crate::modules::accounting::external_account_for_id(db_pool, profile_name, account_id)
            .await?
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
        response: &mut common::proto::komp_ac::tables_data::GetTableDataResponse,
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
            AccountInput::parse(value(), ImportReferenceMatch::Key, false, "Account").unwrap(),
            AccountInput::Path("1015".into())
        );
        assert_eq!(
            AccountInput::parse(value(), ImportReferenceMatch::Id, false, "Account").unwrap(),
            AccountInput::Id(1015)
        );
        let path = Cell::Text("221/20/1".into());
        assert_eq!(
            AccountInput::parse(path, ImportReferenceMatch::Key, false, "Renamed account").unwrap(),
            AccountInput::Path("221/20/1".into())
        );
    }

    #[test]
    fn account_id_input_requires_a_positive_exact_i64() {
        for invalid in ["", "0", "-1", "1.5", "221/20/1", "9223372036854775808"] {
            let value = Cell::Text(invalid.into());
            assert_eq!(
                AccountInput::parse(value, ImportReferenceMatch::Id, false, "Account")
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
        for value in [Cell::Integer(0), Cell::Empty, Cell::Boolean(true)] {
            assert!(AccountInput::parse(value, ImportReferenceMatch::Id, false, "Account").is_err());
        }
        assert_eq!(
            AccountInput::parse(Cell::Integer(1015), ImportReferenceMatch::Id, false, "Account").unwrap(),
            AccountInput::Id(1015)
        );
        assert!(AccountInput::parse(Cell::Integer(1015), ImportReferenceMatch::Key, false, "Account").is_err());
        let value = Cell::Text(i64::MAX.to_string());
        assert_eq!(
            AccountInput::parse(value, ImportReferenceMatch::Id, false, "Account").unwrap(),
            AccountInput::Id(i64::MAX)
        );
    }

    #[test]
    fn a_linked_account_takes_a_link_and_a_numbered_one_an_integer() {
        let link = || Cell::Link { id: 1015, version: None };
        assert_eq!(
            AccountInput::parse(link(), ImportReferenceMatch::Id, true, "Account").unwrap(),
            AccountInput::Id(1015)
        );
        assert!(AccountInput::parse(Cell::Integer(1015), ImportReferenceMatch::Id, true, "Account").is_err());
        assert!(AccountInput::parse(link(), ImportReferenceMatch::Id, false, "Account").is_err());
    }

    fn bindings(public_name: &str, physical_name: &str) -> ValueBindings {
        ValueBindings::new(vec![
            crate::capabilities::runtime::ModuleValueBinding::Accounting(
                AccountValueBinding::Account(AccountBinding {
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
                        public_name: public_name.into(),
                        mapped_name: public_name.into(),
                        physical_name: "8".into(),
                        defines_account,
                        link: false,
                    })),
                    ModuleValueBinding::Accounting(AccountValueBinding::Managed(
                        ManagedAccountBinding,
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
        let mut response = common::proto::komp_ac::tables_data::GetTableDataResponse::default();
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
            for path in ["311", "311/11/2", "Assets/Bank/Main", ""] {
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

pub(crate) struct ManagedAccountBinding;

impl crate::capabilities::contracts::ValueBinding for ManagedAccountBinding {
    async fn expose_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        record_id: i64,
        data: &mut HashMap<String, String>,
    ) -> Result<(), Status> {
        let path = super::external_account_for_id(pool, profile_name, record_id).await?;
        data.insert(common::system_column::ACCOUNT_API_COLUMN.to_string(), path);
        Ok(())
    }
}

pub(crate) enum AccountValueBinding {
    Account(AccountBinding),
    Managed(ManagedAccountBinding),
}

impl crate::capabilities::contracts::ValueBinding for AccountValueBinding {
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
        response: &mut common::proto::komp_ac::tables_data::GetTableDataResponse,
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
    let managed_accounts = sqlx::query_scalar::<_, bool>(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM table_definitions
            WHERE id = $1
              AND table_name = $2
        )
        "#,
    )
    .bind(table_definition_id)
    .bind(super::LEDGER_ACCOUNTS_TABLE_NAME)
    .fetch_one(connection)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load account table binding: {error}"))
    })?;
    if managed_accounts {
        bindings.push(AccountValueBinding::Managed(ManagedAccountBinding));
    }
    Ok(bindings)
}
