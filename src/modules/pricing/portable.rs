use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use crate::catalog::repo::columns::{by_id, by_table};
use crate::catalog::shared::{table_resolution, table_source};

use super::model::{Policy, Validity};
use super::{binding, records, tables};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TableRef {
    pub name: String,
    pub global: bool,
}

impl TableRef {
    pub(super) async fn capture(connection: &mut PgConnection, id: i64) -> Result<Self, Status> {
        let table = table_source::load(connection, id).await?;
        Ok(Self {
            global: table.schema == table_resolution::GLOBAL_SCHEMA_NAME,
            name: table.relation,
        })
    }

    pub(super) async fn resolve(
        &self,
        connection: &mut PgConnection,
        profile: &str,
    ) -> Result<i64, Status> {
        let resolved =
            table_resolution::resolve_visible_table(connection, profile, &self.name).await?;
        if resolved.is_global != self.global {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-18ef47d771e0",
                &[("v0", format!("{}", self.name))],
            ));
        }
        Ok(resolved.table_definition_id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ColumnRef {
    pub table: TableRef,
    pub alias: String,
}

impl ColumnRef {
    async fn capture(connection: &mut PgConnection, id: i64) -> Result<Self, Status> {
        let row = by_id(&mut *connection, id)
            .await?
            .ok_or_else(|| crate::error::internal(sqlx::Error::RowNotFound))?;
        Ok(Self {
            table: TableRef::capture(connection, row.table_definition_id).await?,
            alias: row.display_name,
        })
    }

    async fn resolve(&self, connection: &mut PgConnection, profile: &str) -> Result<i64, Status> {
        let table = self.table.resolve(&mut *connection, profile).await?;
        let columns = by_table(connection, table).await?;
        let key = common::alias::canonical_alias(&self.alias);
        columns
            .into_iter()
            .find(|column| common::alias::canonical_alias(&column.display_name) == key)
            .map(|column| column.id)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-08398fdc9626",
                    &[
                        ("v0", format!("{}", self.table.name)),
                        ("v1", format!("{}", self.alias)),
                    ],
                )
            })
    }
}

macro_rules! column_roles {
    ($name:ident { $($variant:ident => $field:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
        pub(super) enum $name { $(#[serde(rename = $field)] $variant),+ }
        impl $name {
            pub(super) const ALL: &'static [Self] = &[$(Self::$variant),+];
            pub(super) fn field(self) -> &'static str { match self { $(Self::$variant => $field),+ } }
        }
    };
}

column_roles!(SourceRole {
    List => "list_column_id", Item => "item_column_id", Customer => "customer_column_id",
    Quantity => "quantity_column_id", Price => "price_column_id", From => "valid_from_column_id", Until => "valid_until_column_id",
    AssignmentCustomer => "assignment_customer_column_id", AssignmentList => "assignment_list_column_id",
    AssignmentFrom => "assignment_from_column_id", AssignmentUntil => "assignment_until_column_id",
});
column_roles!(BindingRole {
    Item => "item_column_id", CustomerLink => "customer_link_column_id", Customer => "customer_column_id",
    Quantity => "quantity_column_id", DateLink => "date_link_column_id", Date => "date_column_id", Price => "price_column_id",
});

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Source {
    pub key: i64,
    pub name: String,
    pub entries: TableRef,
    pub assignments: Option<TableRef>,
    pub columns: BTreeMap<SourceRole, ColumnRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SavedPolicy {
    pub key: i64,
    pub name: String,
    pub policy: Policy,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct List {
    pub key: i64,
    pub name: String,
    pub source: i64,
    pub valid_from: Option<String>,
    pub valid_until: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub name: String,
    pub source: i64,
    pub policy: i64,
    pub default_list: Option<i64>,
    pub sales: TableRef,
    pub columns: BTreeMap<BindingRole, ColumnRef>,
    pub enabled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Configuration {
    version: u32,
    sources: Vec<Source>,
    policies: Vec<SavedPolicy>,
    lists: Vec<List>,
    bindings: Vec<Binding>,
}

impl Configuration {
    pub(super) fn empty() -> Self {
        Self {
            version: 1,
            sources: vec![],
            policies: vec![],
            lists: vec![],
            bindings: vec![],
        }
    }
    pub(super) fn is_empty(&self) -> bool {
        self.sources.is_empty()
            && self.policies.is_empty()
            && self.lists.is_empty()
            && self.bindings.is_empty()
    }

    pub(super) fn validate(&self) -> Result<(), Status> {
        if self.version != 1 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-ea41acc9649e",
            ));
        }
        fn keys(values: impl Iterator<Item = (i64, String)>) -> Result<HashSet<i64>, Status> {
            let mut keys = HashSet::new();
            for (key, name) in values {
                if key <= 0 || !keys.insert(key) {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-9737674bba7b",
                    ));
                }
                label(&name)?;
            }
            Ok(keys)
        }
        let sources = keys(
            self.sources
                .iter()
                .map(|value| (value.key, value.name.clone())),
        )?;
        let policies = keys(
            self.policies
                .iter()
                .map(|value| (value.key, value.name.clone())),
        )?;
        let lists = keys(
            self.lists
                .iter()
                .map(|value| (value.key, value.name.clone())),
        )?;
        let mut entry_tables = HashSet::new();
        for source in &self.sources {
            if source.entries.global || !entry_tables.insert(source.entries.clone()) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-4d99496f04ef",
                ));
            }
            for role in [
                SourceRole::List,
                SourceRole::Item,
                SourceRole::Quantity,
                SourceRole::Price,
            ] {
                if !source.columns.contains_key(&role) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-557c11586e46",
                        &[
                            ("v0", format!("{}", source.name)),
                            ("v1", format!("{}", role.field())),
                        ],
                    ));
                }
            }
            for (role, column) in &source.columns {
                let assignment = matches!(
                    role,
                    SourceRole::AssignmentCustomer
                        | SourceRole::AssignmentList
                        | SourceRole::AssignmentFrom
                        | SourceRole::AssignmentUntil
                );
                let expected = if assignment {
                    source.assignments.as_ref()
                } else {
                    Some(&source.entries)
                };
                if expected != Some(&column.table) {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-957fb21afd1c",
                    ));
                }
            }
            if let Some(assignment) = &source.assignments {
                if assignment.global
                    || !entry_tables.insert(assignment.clone())
                    || !source.columns.contains_key(&SourceRole::AssignmentCustomer)
                    || !source.columns.contains_key(&SourceRole::AssignmentList)
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-488b6180b00f",
                    ));
                }
            }
        }
        for list in &self.lists {
            if !sources.contains(&list.source) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-94e45c37dd00",
                ));
            }
            let parse = |value: &Option<String>| {
                value
                    .as_ref()
                    .map(|value| {
                        crate::column_types::temporal::parse_civil_date(value, "Date").map_err(
                            |_| {
                                crate::i18n::status(
                                    tonic::Code::InvalidArgument,
                                    "server-dc4cd61ec5ac",
                                )
                            },
                        )
                    })
                    .transpose()
            };
            Validity {
                from: parse(&list.valid_from)?,
                until: parse(&list.valid_until)?,
            }
            .validate()?;
        }
        let mut enabled_prices = HashSet::new();
        for binding in &self.bindings {
            label(&binding.name)?;
            if binding.sales.global
                || !sources.contains(&binding.source)
                || !policies.contains(&binding.policy)
                || binding.default_list.is_some_and(|id| !lists.contains(&id))
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-4303c20d6785",
                ));
            }
            if binding.default_list.is_some_and(|id| {
                self.lists
                    .iter()
                    .any(|list| list.key == id && list.source != binding.source)
            }) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-a30fe4ffe996",
                ));
            }
            for role in [
                BindingRole::Item,
                BindingRole::Quantity,
                BindingRole::Date,
                BindingRole::Price,
            ] {
                if !binding.columns.contains_key(&role) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-c9d71c156dd8",
                        &[
                            ("v0", format!("{}", binding.name)),
                            ("v1", format!("{}", role.field())),
                        ],
                    ));
                }
            }
            for (role, column) in &binding.columns {
                let indirect = match role {
                    BindingRole::Customer => {
                        binding.columns.contains_key(&BindingRole::CustomerLink)
                    }
                    BindingRole::Date => binding.columns.contains_key(&BindingRole::DateLink),
                    _ => false,
                };
                if !indirect && column.table != binding.sales {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-b697a24c31cf",
                    ));
                }
            }
            if binding.columns.contains_key(&BindingRole::CustomerLink)
                && !binding.columns.contains_key(&BindingRole::Customer)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-d4925e301344",
                ));
            }
            if binding.enabled {
                let column = &binding.columns[&BindingRole::Price];
                if !enabled_prices.insert((
                    column.table.clone(),
                    common::alias::canonical_alias(&column.alias),
                )) {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-88df19f60fdc",
                    ));
                }
            }
        }
        for table in self.table_references() {
            crate::table_definition::operations::post_table_definition::validate_exact_identifier(
                &table.name,
                "Pricing table",
            )?;
        }
        for column in self.column_references() {
            crate::table_definition::operations::post_table_definition::validate_column_alias(
                &column.alias,
            )?;
        }
        Ok(())
    }

    pub(super) fn table_references(&self) -> Vec<&TableRef> {
        self.sources
            .iter()
            .flat_map(|source| std::iter::once(&source.entries).chain(source.assignments.as_ref()))
            .chain(self.bindings.iter().map(|binding| &binding.sales))
            .chain(
                self.column_references()
                    .into_iter()
                    .map(|column| &column.table),
            )
            .collect()
    }

    pub(super) fn column_references(&self) -> Vec<&ColumnRef> {
        self.sources
            .iter()
            .flat_map(|source| source.columns.values())
            .chain(
                self.bindings
                    .iter()
                    .flat_map(|binding| binding.columns.values()),
            )
            .collect()
    }

    pub(super) fn canonical(mut self) -> Result<Self, Status> {
        self.validate()?;
        self.sources
            .sort_by(|a, b| (&a.entries, &a.name, a.key).cmp(&(&b.entries, &b.name, b.key)));
        let source_keys: HashMap<_, _> = self
            .sources
            .iter()
            .enumerate()
            .map(|(index, source)| (source.key, index as i64 + 1))
            .collect();
        for source in &mut self.sources {
            source.key = source_keys[&source.key];
        }
        for list in &mut self.lists {
            list.source = source_keys[&list.source];
        }
        for binding in &mut self.bindings {
            binding.source = source_keys[&binding.source];
        }
        self.lists.sort_by(|a, b| {
            (a.source, &a.name, &a.valid_from, &a.valid_until, a.key).cmp(&(
                b.source,
                &b.name,
                &b.valid_from,
                &b.valid_until,
                b.key,
            ))
        });
        let list_keys: HashMap<_, _> = self
            .lists
            .iter()
            .enumerate()
            .map(|(index, list)| (list.key, index as i64 + 1))
            .collect();
        for list in &mut self.lists {
            list.key = list_keys[&list.key];
        }
        for binding in &mut self.bindings {
            binding.default_list = binding.default_list.map(|key| list_keys[&key]);
        }
        let mut policies = self
            .policies
            .into_iter()
            .map(|policy| {
                Ok((
                    serde_json::to_string(&policy.policy).map_err(crate::error::internal)?,
                    policy,
                ))
            })
            .collect::<Result<Vec<_>, Status>>()?;
        policies.sort_by(|a, b| (&a.1.name, &a.0, a.1.key).cmp(&(&b.1.name, &b.0, b.1.key)));
        self.policies = policies.into_iter().map(|(_, policy)| policy).collect();
        let policy_keys: HashMap<_, _> = self
            .policies
            .iter()
            .enumerate()
            .map(|(index, policy)| (policy.key, index as i64 + 1))
            .collect();
        for policy in &mut self.policies {
            policy.key = policy_keys[&policy.key];
        }
        for binding in &mut self.bindings {
            binding.policy = policy_keys[&binding.policy];
        }
        self.bindings.sort_by(|a, b| {
            (&a.sales, &a.name, &a.columns[&BindingRole::Price].alias).cmp(&(
                &b.sales,
                &b.name,
                &b.columns[&BindingRole::Price].alias,
            ))
        });
        Ok(self)
    }
}

fn label(value: &str) -> Result<(), Status> {
    if value.trim().is_empty() || value.len() > 2048 || value.chars().any(char::is_control) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-b7b7578f550a",
        ));
    }
    Ok(())
}

pub(super) async fn capture(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    selected_tables: &[i64],
) -> Result<Configuration, Status> {
    let mut result = Configuration::empty();
    let table_ids: HashMap<String, i64> = sqlx::query!(r#"SELECT table_name, id FROM table_definitions WHERE deleted = FALSE AND schema_id = $1 AND table_name = ANY($2::text[])"#,
        schema, tables::EDITABLE as &[&str]).fetch_all(&mut **tx).await.map_err(crate::error::internal)?
        .into_iter().map(|row| (row.table_name, row.id)).collect();
    let Some(&source_table) = table_ids.get(tables::SOURCES) else {
        return Ok(result);
    };
    let source_ids: Vec<i64> = sqlx::query_scalar!(
        "SELECT id FROM sources WHERE schema_id = $1 AND deleted = FALSE
           AND (entry_table_id = ANY($2) OR assignment_table_id = ANY($2)
                OR id IN (SELECT source_id FROM price_links WHERE schema_id = $1 AND sale_table_id = ANY($2) AND deleted = FALSE)) ORDER BY name, id", schema, selected_tables,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for id in &source_ids {
        let row = records::read(&mut **tx, source_table, *id, None).await?;
        let mut columns = BTreeMap::new();
        for role in SourceRole::ALL {
            if let Some(id) = records::optional_id(&row, role.field())? {
                columns.insert(*role, ColumnRef::capture(&mut **tx, id).await?);
            }
        }
        let assignments = match records::optional_id(&row, "assignment_table_id")? {
            Some(id) => Some(TableRef::capture(&mut **tx, id).await?),
            None => None,
        };
        result.sources.push(Source {
            key: *id,
            name: records::text(&row, "name")?.to_owned(),
            entries: TableRef::capture(&mut **tx, records::id(&row, "entry_table_id")?).await?,
            assignments,
            columns,
        });
    }
    let list_rows = sqlx::query!(
        r#"SELECT id, name, source_id, valid_from AS "valid_from: jiff_sqlx::Date",
                  valid_until AS "valid_until: jiff_sqlx::Date"
           FROM price_lists WHERE schema_id = $1 AND source_id = ANY($2) AND deleted = FALSE ORDER BY name, id"#,
        schema, source_ids.as_slice(),
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for row in list_rows {
        result.lists.push(List {
            key: row.id,
            name: row.name,
            source: row.source_id,
            valid_from: row.valid_from.map(|date| date.to_jiff().to_string()),
            valid_until: row.valid_until.map(|date| date.to_jiff().to_string()),
        });
    }
    let mut policy_keys = HashMap::new();
    if let (Some(&policy_table), Some(&binding_table)) = (
        table_ids.get(tables::POLICIES),
        table_ids.get(tables::BINDINGS),
    ) {
        let policies = sqlx::query!("SELECT id, row_revision FROM price_rules WHERE schema_id = $1 AND deleted = FALSE ORDER BY name, id",
            schema).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        for policy in policies {
            let id = policy.id;
            let version = policy.row_revision;
            let row = records::read(&mut **tx, policy_table, id, Some(version)).await?;
            let key = result.policies.len() as i64 + 1;
            result.policies.push(SavedPolicy {
                key,
                name: records::text(&row, "name")?.to_owned(),
                policy: binding::load_policy(&mut **tx, schema, id, Some(version)).await?,
            });
            policy_keys.insert((id, records::id(&row, "row_revision")?), key);
        }
        let binding_ids: Vec<i64> = sqlx::query_scalar!("SELECT id FROM price_links WHERE schema_id = $1 AND sale_table_id = ANY($2) AND deleted = FALSE ORDER BY name, id",
            schema, selected_tables).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        for id in binding_ids {
            let row = records::read(&mut **tx, binding_table, id, None).await?;
            let policy_id = records::id(&row, "policy_id")?;
            let version = records::id(&row, "policy_version")?;
            let policy_row = binding::accepted_policy(&mut **tx, binding_table, id, policy_id, version).await?;
            let identity = (policy_id, records::id(&policy_row, "row_revision")?);
            let key = match policy_keys.get(&identity) {
                Some(key) => *key,
                None => {
                    let key = result.policies.len() as i64 + 1;
                    result.policies.push(SavedPolicy {
                        key,
                        name: records::text(&policy_row, "name")?.to_owned(),
                        policy: binding::parse_policy(&policy_row)?,
                    });
                    policy_keys.insert(identity, key);
                    key
                }
            };
            let mut columns = BTreeMap::new();
            for role in BindingRole::ALL {
                if let Some(id) = records::optional_id(&row, role.field())? {
                    columns.insert(*role, ColumnRef::capture(&mut **tx, id).await?);
                }
            }
            result.bindings.push(Binding {
                name: records::text(&row, "name")?.to_owned(),
                source: records::id(&row, "source_id")?,
                policy: key,
                default_list: records::optional_id(&row, "default_list_id")?,
                sales: TableRef::capture(&mut **tx, records::id(&row, "sale_table_id")?).await?,
                columns,
                enabled: records::text(&row, "enabled")?.parse().map_err(|_| {
                    crate::i18n::status(tonic::Code::DataLoss, "server-dac9768db972")
                })?,
            });
        }
    }
    result.canonical()
}

pub(super) async fn ensure_empty(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
) -> Result<(), Status> {
    let occupied: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM sources WHERE schema_id = $1 AND deleted = FALSE)
             OR EXISTS (SELECT 1 FROM price_rules WHERE schema_id = $1 AND deleted = FALSE)
             OR EXISTS (SELECT 1 FROM price_links WHERE schema_id = $1 AND deleted = FALSE) AS "exists!""#,
        schema,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if occupied {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-b5c64ab90b1e",
        ));
    }
    Ok(())
}

pub(super) async fn apply(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    profile: &str,
    configuration: &Configuration,
) -> Result<(), Status> {
    configuration.validate()?;
    if configuration.is_empty() {
        return Ok(());
    }
    super::configuration::lock(tx, schema).await?;
    ensure_empty(tx, schema).await?;
    let mut policies = HashMap::new();
    for policy in &configuration.policies {
        let value = policy.policy;
        let id: i64 = sqlx::query_scalar!("INSERT INTO price_rules (schema_id, name, selection_strategy, missing_price, manual_price, require_manual_reason, rounding) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id",
            schema, &policy.name, value.selection.as_str(), value.missing.as_str(), value.manual.as_str(), value.require_manual_reason, value.rounding.as_storage_str())
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        policies.insert(policy.key, id);
    }
    let mut sources = HashMap::new();
    for source in &configuration.sources {
        let entry_table = source.entries.resolve(&mut **tx, profile).await?;
        let assignment_table = match &source.assignments {
            Some(table) => Some(table.resolve(&mut **tx, profile).await?),
            None => None,
        };
        let mut columns = BTreeMap::new();
        for (role, column) in &source.columns {
            columns.insert(*role, column.resolve(&mut **tx, profile).await?);
        }
        let id: i64 = sqlx::query_scalar!(
            "INSERT INTO sources (schema_id, name, entry_table_id, assignment_table_id,
                 list_column_id, item_column_id, quantity_column_id, price_column_id, customer_column_id,
                 valid_from_column_id, valid_until_column_id, assignment_customer_column_id,
                 assignment_list_column_id, assignment_from_column_id, assignment_until_column_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15) RETURNING id", schema, &source.name, entry_table, assignment_table,
            columns[&SourceRole::List], columns[&SourceRole::Item], columns[&SourceRole::Quantity], columns[&SourceRole::Price],
            columns.get(&SourceRole::Customer), columns.get(&SourceRole::From), columns.get(&SourceRole::Until),
            columns.get(&SourceRole::AssignmentCustomer), columns.get(&SourceRole::AssignmentList),
            columns.get(&SourceRole::AssignmentFrom), columns.get(&SourceRole::AssignmentUntil),
        )
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        let loaded = super::source::PriceSource::load(&mut **tx, schema, id).await?;
        if let Some(assignments) =
            super::assignments::AssignmentSource::load(&mut **tx, schema, &loaded).await?
        {
            assignments.read(&mut **tx, schema, id).await?;
        }
        sources.insert(source.key, id);
    }
    let mut lists = HashMap::new();
    for list in &configuration.lists {
        let from = list
            .valid_from
            .as_deref()
            .map(|value| crate::column_types::temporal::parse_civil_date(value, "Valid from"))
            .transpose()?
            .map(jiff_sqlx::Date::from);
        let until = list
            .valid_until
            .as_deref()
            .map(|value| crate::column_types::temporal::parse_civil_date(value, "Valid until"))
            .transpose()?
            .map(jiff_sqlx::Date::from);
        let id: i64 = sqlx::query_scalar!("INSERT INTO price_lists (schema_id, name, source_id, publication, valid_from, valid_until) VALUES ($1, $2, $3, 'draft', $4, $5) RETURNING id",
            schema, &list.name, sources[&list.source], from as _, until as _)
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        let table = crate::catalog::repo::tables::id_in_schema(&mut **tx, schema, tables::LISTS)
            .await.and_then(crate::catalog::repo::required).map_err(crate::error::internal)?;
        let storage = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
        crate::tables_data::operations::link_positions::after_write(tx, table, &storage, id, None).await?;
        lists.insert(list.key, id);
    }
    for binding in &configuration.bindings {
        let sales = binding.sales.resolve(&mut **tx, profile).await?;
        let mut columns = BTreeMap::new();
        for (role, column) in &binding.columns {
            columns.insert(*role, column.resolve(&mut **tx, profile).await?);
        }
        let id: i64 = sqlx::query_scalar!(
            "INSERT INTO price_links (schema_id, name, source_id, policy_id, default_list_id, default_list_version,
                 sale_table_id, item_column_id, quantity_column_id, price_column_id, customer_link_column_id,
                 customer_column_id, date_link_column_id, date_column_id, enabled)
             VALUES ($1, $2, $3, $4, $5, CASE WHEN $5::BIGINT IS NULL THEN NULL ELSE 1 END, $6, $7, $8, $9, $10, $11, $12, $13, $14) RETURNING id", schema, &binding.name, sources[&binding.source], policies[&binding.policy], binding.default_list.map(|key| lists[&key]),
            sales, columns[&BindingRole::Item], columns[&BindingRole::Quantity], columns[&BindingRole::Price],
            columns.get(&BindingRole::CustomerLink), columns.get(&BindingRole::Customer), columns.get(&BindingRole::DateLink), columns[&BindingRole::Date], binding.enabled,
        )
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        let table = crate::catalog::repo::tables::id_in_schema(&mut **tx, schema, tables::BINDINGS)
            .await.and_then(crate::catalog::repo::required).map_err(crate::error::internal)?;
        let storage = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
        crate::tables_data::operations::link_positions::after_write(tx, table, &storage, id, None).await?;
        binding::Binding::load(&mut **tx, schema, id).await?;
    }
    Ok(())
}
