use std::collections::{HashMap, HashSet};

use common::field_type::FieldType;
use common::proto::kompress::tables_data::ImportReferenceMatch;
use sqlx::{PgExecutor, PgPool, Row};
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::modules::accounting::{AccountNumber, JOURNAL_LINES_TABLE_NAME};

#[derive(Clone, Debug)]
pub(crate) struct AccountBinding {
    public_name: String,
    mapped_name: String,
    physical_name: String,
    defines_account: bool,
    /// The column links the account row, rather than holding its id as a
    /// plain number.
    link: bool,
    schema_id: Option<i64>,
    accounts_storage: Option<String>,
    posts_to_journal: bool,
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
    let binding = sqlx::query(
        "SELECT definition.schema_id, namespace.nspname AS control_schema,
                column_definition.display_name AS public_name, column_definition.display_name AS mapped_name,
                column_definition.physical_name, FALSE AS defines_account, TRUE AS posts_to_journal,
                column_definition.field_type
         FROM table_accounting_definitions accounting
         JOIN table_definitions definition ON definition.id = accounting.table_definition_id
         JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
         JOIN pg_class relation ON relation.oid = schema_meta.tableoid
         JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
         JOIN table_definition_columns column_definition
           ON column_definition.table_definition_id = accounting.table_definition_id
          AND column_definition.physical_name = accounting.account_physical_column
         WHERE accounting.table_definition_id = $1
         UNION ALL
         SELECT definition.schema_id, namespace.nspname,
                column_definition.display_name, column_definition.display_name,
                column_definition.physical_name, FALSE, FALSE, column_definition.field_type
         FROM table_definitions definition
         JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
         JOIN pg_class relation ON relation.oid = schema_meta.tableoid
         JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
         JOIN table_definition_columns column_definition
           ON column_definition.table_definition_id = definition.id
          AND column_definition.physical_name = 'account_ref'
         WHERE definition.id = $1
           AND definition.table_kind <> 'dynamic'
           AND definition.table_name = $2
         UNION ALL
         SELECT account_definition.schema_id, namespace.nspname,
                column_definition.display_name, column_definition.display_name,
                column_definition.physical_name, TRUE, FALSE, column_definition.field_type
         FROM profile_account_definitions account_definition
         JOIN schemas schema_meta ON schema_meta.id = account_definition.schema_id
         JOIN pg_class relation ON relation.oid = schema_meta.tableoid
         JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
         JOIN table_definition_columns column_definition
           ON column_definition.id = account_definition.account_column_id
         WHERE account_definition.table_definition_id = $1
         LIMIT 1",
    )
    .bind(table_definition_id)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load account binding: {error}")))?;
    binding
        .map(|binding| {
            let field_type_raw: String = binding.try_get("field_type").map_err(crate::error::internal)?;
            let field_type = FieldType::parse(&field_type_raw).map_err(crate::error::internal)?;
            let schema_id: i64 = binding.try_get("schema_id").map_err(crate::error::internal)?;
            let control_schema: String = binding.try_get("control_schema").map_err(crate::error::internal)?;
            let accounts_storage = format!(
                "{}.{}",
                quote_identifier(&control_schema),
                quote_identifier(super::LEDGER_ACCOUNTS_TABLE_NAME),
            );
            Ok(AccountBinding {
                public_name: binding.try_get("public_name").map_err(crate::error::internal)?,
                mapped_name: binding.try_get("mapped_name").map_err(crate::error::internal)?,
                physical_name: binding.try_get("physical_name").map_err(crate::error::internal)?,
                defines_account: binding.try_get("defines_account").map_err(crate::error::internal)?,
                link: field_type.link_target().is_some(),
                schema_id: Some(schema_id),
                accounts_storage: Some(accounts_storage),
                posts_to_journal: binding.try_get("posts_to_journal").map_err(crate::error::internal)?,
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

async fn load_account_numbers_by_ids(
    pool: &PgPool,
    profile_name: &str,
    schema_id: Option<i64>,
    storage: Option<&str>,
    ids: &[i64],
) -> Result<HashMap<i64, String>, Status> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    if let (Some(schema_id), Some(storage)) = (schema_id, storage) {
        let rows = sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
            "SELECT id, number FROM {storage} WHERE schema_id = $1 AND id = ANY($2) AND deleted = FALSE"
        )))
        .bind(schema_id)
        .bind(ids)
        .fetch_all(pool)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to load account paths: {error}")))?;
        return Ok(rows.into_iter().collect());
    }
    let mut paths = HashMap::with_capacity(ids.len());
    for &account_id in ids {
        let path = super::external_account_for_id(pool, profile_name, account_id).await?;
        paths.insert(account_id, path);
    }
    Ok(paths)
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
        if let (Some(schema_id), Some(storage)) = (binding.schema_id, binding.accounts_storage.as_deref()) {
            sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
                "SELECT number FROM {storage} WHERE schema_id = $1 AND id = $2 AND deleted = FALSE"
            )))
            .bind(schema_id)
            .bind(account_id)
            .fetch_optional(db_pool)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to load account path: {error}")))?
            .ok_or_else(|| crate::error::internal(format!("Account {account_id} was not found")))?
        } else {
            crate::modules::accounting::external_account_for_id(db_pool, profile_name, account_id)
                .await?
        }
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

    async fn expose_outputs(
        &self,
        pool: &PgPool,
        profile_name: &str,
        rows: &mut [(i64, &mut HashMap<String, String>)],
    ) -> Result<(), Status> {
        let mut pending: Vec<(usize, Option<i64>)> = Vec::with_capacity(rows.len());
        let mut seen = HashSet::new();
        let mut unique_ids = Vec::new();
        for (index, (_, data)) in rows.iter_mut().enumerate() {
            let Some(stored) = data.remove(&self.mapped_name) else {
                continue;
            };
            if stored.is_empty() {
                pending.push((index, None));
            } else {
                let account_id = stored.parse::<i64>().map_err(|_| {
                    crate::error::internal(format!("Stored account reference '{stored}' is invalid"))
                })?;
                if seen.insert(account_id) {
                    unique_ids.push(account_id);
                }
                pending.push((index, Some(account_id)));
            }
        }
        let paths = load_account_numbers_by_ids(
            pool,
            profile_name,
            self.schema_id,
            self.accounts_storage.as_deref(),
            &unique_ids,
        )
        .await?;
        for (index, account_id) in pending {
            let account = match account_id {
                None => String::new(),
                Some(account_id) => paths
                    .get(&account_id)
                    .cloned()
                    .ok_or_else(|| {
                        crate::error::internal(format!("Account {account_id} was not found"))
                    })?,
            };
            rows[index].1.insert(self.public_name.clone(), account);
        }
        Ok(())
    }

    async fn expose_json_outputs(
        &self,
        pool: &PgPool,
        profile_name: &str,
        rows: &mut [(i64, &mut serde_json::Map<String, serde_json::Value>)],
    ) -> Result<(), Status> {
        let mut pending: Vec<(usize, i64)> = Vec::new();
        let mut seen = HashSet::new();
        let mut unique_ids = Vec::new();
        for (index, (_, object)) in rows.iter().enumerate() {
            let Some(stored) = object
                .get(&self.mapped_name)
                .filter(|value| !value.is_null())
            else {
                continue;
            };
            let account_id = match stored {
                serde_json::Value::Number(value) => value.as_i64(),
                serde_json::Value::String(value) => value.parse().ok(),
                _ => None,
            }
            .ok_or_else(|| crate::error::internal("Stored account reference is invalid"))?;
            if seen.insert(account_id) {
                unique_ids.push(account_id);
            }
            pending.push((index, account_id));
        }
        if pending.is_empty() {
            return Ok(());
        }
        let paths = load_account_numbers_by_ids(
            pool,
            profile_name,
            self.schema_id,
            self.accounts_storage.as_deref(),
            &unique_ids,
        )
        .await?;
        for (index, account_id) in pending {
            let path = paths
                .get(&account_id)
                .cloned()
                .ok_or_else(|| {
                    crate::error::internal(format!("Account {account_id} was not found"))
                })?;
            rows[index]
                .1
                .insert(self.public_name.clone(), serde_json::Value::String(path));
        }
        Ok(())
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
        if !self.posts_to_journal {
            return Ok(());
        }
        let posting = if let Some(schema_id) = self.schema_id {
            sqlx::query_scalar::<_, i64>(
                "SELECT line.journal_book_id
                 FROM journal_lines line
                 WHERE line.schema_id = $1
                   AND NOT line.deleted AND line.reverses_line_id IS NULL
                   AND NOT EXISTS (SELECT 1 FROM journal_lines reversal WHERE reversal.schema_id = $1 AND reversal.reverses_line_id = line.id)
                   AND line.source_table_definition_id = $2
                   AND line.source_record_id = $3
                   AND line.source_component = 'primary'",
            )
            .bind(schema_id)
            .bind(table_definition_id)
            .bind(record_id)
            .fetch_optional(pool)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to resolve journal for source row: {error}"))
            })?
        } else {
            super::journal_id_for_source(pool, profile_name, table_definition_id, record_id)
                .await?
        };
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
                    public_name: public_name.to_string(),
                    mapped_name: "stored_alias".to_string(),
                    physical_name: physical_name.to_string(),
                    defines_account: false,
                    link: false,
                    schema_id: None,
                    accounts_storage: None,
                    posts_to_journal: true,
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
                        schema_id: None,
                        accounts_storage: None,
                        posts_to_journal: !defines_account,
                    })),
                    ModuleValueBinding::Accounting(AccountValueBinding::Managed(
                        ManagedAccountBinding {
                            schema_id: None,
                            accounts_storage: None,
                        },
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
                schema_id: None,
                accounts_storage: None,
                posts_to_journal: true,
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

pub(crate) struct ManagedAccountBinding {
    schema_id: Option<i64>,
    accounts_storage: Option<String>,
}

impl crate::capabilities::contracts::ValueBinding for ManagedAccountBinding {
    async fn expose_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        record_id: i64,
        data: &mut HashMap<String, String>,
    ) -> Result<(), Status> {
        let path = if let (Some(schema_id), Some(storage)) =
            (self.schema_id, self.accounts_storage.as_deref())
        {
            sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
                "SELECT number FROM {storage} WHERE schema_id = $1 AND id = $2 AND deleted = FALSE"
            )))
            .bind(schema_id)
            .bind(record_id)
            .fetch_optional(pool)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to load account path: {error}")))?
            .ok_or_else(|| crate::error::internal(format!("Account {record_id} was not found")))?
        } else {
            super::external_account_for_id(pool, profile_name, record_id).await?
        };
        data.insert(common::system_column::ACCOUNT_API_COLUMN.to_string(), path);
        Ok(())
    }

    async fn expose_outputs(
        &self,
        pool: &PgPool,
        profile_name: &str,
        rows: &mut [(i64, &mut HashMap<String, String>)],
    ) -> Result<(), Status> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let mut unique_ids = Vec::with_capacity(rows.len());
        for (record_id, _) in rows.iter() {
            if seen.insert(*record_id) {
                unique_ids.push(*record_id);
            }
        }
        let paths = load_account_numbers_by_ids(
            pool,
            profile_name,
            self.schema_id,
            self.accounts_storage.as_deref(),
            &unique_ids,
        )
        .await?;
        for (record_id, data) in rows.iter_mut() {
            let path = paths
                .get(record_id)
                .cloned()
                .ok_or_else(|| {
                    crate::error::internal(format!("Account {record_id} was not found"))
                })?;
            data.insert(common::system_column::ACCOUNT_API_COLUMN.to_string(), path);
        }
        Ok(())
    }

    async fn expose_json_outputs(
        &self,
        pool: &PgPool,
        profile_name: &str,
        rows: &mut [(i64, &mut serde_json::Map<String, serde_json::Value>)],
    ) -> Result<(), Status> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let mut unique_ids = Vec::with_capacity(rows.len());
        for (record_id, _) in rows.iter() {
            if seen.insert(*record_id) {
                unique_ids.push(*record_id);
            }
        }
        let paths = load_account_numbers_by_ids(
            pool,
            profile_name,
            self.schema_id,
            self.accounts_storage.as_deref(),
            &unique_ids,
        )
        .await?;
        for (record_id, object) in rows.iter_mut() {
            let path = paths
                .get(record_id)
                .cloned()
                .ok_or_else(|| {
                    crate::error::internal(format!("Account {record_id} was not found"))
                })?;
            object.insert(
                common::system_column::ACCOUNT_API_COLUMN.to_string(),
                serde_json::Value::String(path),
            );
        }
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

    async fn expose_outputs(
        &self,
        pool: &PgPool,
        profile_name: &str,
        rows: &mut [(i64, &mut HashMap<String, String>)],
    ) -> Result<(), Status> {
        use crate::capabilities::contracts::ValueBinding;
        match self {
            Self::Account(binding) => {
                ValueBinding::expose_outputs(binding, pool, profile_name, rows).await
            }
            Self::Managed(binding) => {
                ValueBinding::expose_outputs(binding, pool, profile_name, rows).await
            }
        }
    }

    async fn expose_json_outputs(
        &self,
        pool: &PgPool,
        profile_name: &str,
        rows: &mut [(i64, &mut serde_json::Map<String, serde_json::Value>)],
    ) -> Result<(), Status> {
        use crate::capabilities::contracts::ValueBinding;
        match self {
            Self::Account(binding) => {
                ValueBinding::expose_json_outputs(binding, pool, profile_name, rows).await
            }
            Self::Managed(binding) => {
                ValueBinding::expose_json_outputs(binding, pool, profile_name, rows).await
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
    let managed = sqlx::query_as::<_, (i64, String)>(
        "SELECT definition.schema_id, namespace.nspname
         FROM table_definitions definition
         JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
         JOIN pg_class relation ON relation.oid = schema_meta.tableoid
         JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
         WHERE definition.id = $1
           AND definition.table_name = $2",
    )
    .bind(table_definition_id)
    .bind(super::LEDGER_ACCOUNTS_TABLE_NAME)
    .fetch_optional(connection)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load account table binding: {error}"))
    })?;
    if let Some((schema_id, control_schema)) = managed {
        let accounts_storage = format!(
            "{}.{}",
            quote_identifier(&control_schema),
            quote_identifier(super::LEDGER_ACCOUNTS_TABLE_NAME),
        );
        bindings.push(AccountValueBinding::Managed(ManagedAccountBinding {
            schema_id: Some(schema_id),
            accounts_storage: Some(accounts_storage),
        }));
    }
    Ok(bindings)
}
