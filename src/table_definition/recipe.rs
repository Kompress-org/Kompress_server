use std::collections::{BTreeMap, HashMap, HashSet};

use common::alias::{canonical_alias, canonical_table_name};
use common::blueprint::{ColumnDeclaration, CurrencyFillDeclaration};
use common::field_type::FieldType;
use common::proto::kompress::table_definition::{
    ColumnDefinition, GeneratedColumnAlias, LinkedValueDefinition, RowCurrencyDefinition,
};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::CapabilityRegistry;
use crate::table_definition::models::{self, GeneratedAliases};

/// What the superadmin declared for a table, kept as they change it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TableRecipe {
    #[serde(default)]
    pub columns: Vec<ColumnDeclaration>,
    /// Generated column's default name -> the name the superadmin gave it.
    #[serde(default)]
    pub generated_aliases: BTreeMap<String, String>,
}

/// What a linked value becomes when created: the type, currency and
/// per-row currency of the column it reads.
#[derive(Clone, Debug)]
pub(crate) struct LinkedSource {
    pub field_type: FieldType,
    pub currency: Option<String>,
    pub row_money: bool,
}

/// The column creation makes for a linked value reading `source`.
pub(crate) fn typed_linked_value(
    column: &ColumnDeclaration,
    source: LinkedSource,
) -> models::ColumnDeclaration {
    let value = column.linked_value.as_ref().expect("a linked value");
    models::ColumnDeclaration {
        name: column.name.clone(),
        field_type: source.field_type,
        link_mode: column.link_mode,
        rounding: common::money::MoneyRounding::None.into(),
        quantity_ledger: false,
        currency: source.currency.unwrap_or_default(),
        required: column.required,
        unique: false,
        boolean_ledger: 0,
        linked_value: Some(LinkedValueDefinition {
            link_column: value.link_column.clone(),
            source_column: value.source_column.clone(),
            mode: value.mode as i32,
            overridable: value.overridable,
        }),
        row_currency: source.row_money.then(|| RowCurrencyDefinition {
            column: format!("{}_currency", column.name),
            fill: common::proto::kompress::common::CurrencyFill::Manual as i32,
            ..Default::default()
        }),
        conversion: None,
        exchange_rate: None,
        ledger_postings: Vec::new(),
        accounting: None,
    }
}

/// A linked value's type as creation gave it, read from its own column.
async fn linked_source_of(
    tx: &mut Transaction<'_, Postgres>,
    column_id: i64,
) -> Result<LinkedSource, Status> {
    let row = sqlx::query!(
        "SELECT field_type, currency, currency_column, currency_fill, currency_source_link, currency_source_column
         FROM table_definition_columns WHERE id = $1",
        column_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(LinkedSource {
        field_type: models::decode_field_type(&row.field_type, "field_type").map_err(crate::error::internal)?,
        currency: row.currency,
        row_money: crate::column_types::row_currency::decode(
            row.currency_column,
            row.currency_fill,
            row.currency_source_link,
            row.currency_source_column,
        )
        .map_err(crate::error::internal)?
        .is_row_money(),
    })
}

/// The table's recipe, or `None` for a table no superadmin declared.
pub(crate) async fn load(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Option<TableRecipe>, Status> {
    let value = sqlx::query_scalar!("SELECT recipe FROM table_definitions WHERE id = $1", table_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    parse(value)
}

/// The recipe locked for a change, so concurrent changes to one table's
/// recipe, including those made through another table, apply one after another.
async fn load_for_update(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Option<TableRecipe>, Status> {
    let value = sqlx::query_scalar!("SELECT recipe FROM table_definitions WHERE id = $1 FOR UPDATE", table_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    parse(value)
}

fn parse(value: Option<serde_json::Value>) -> Result<Option<TableRecipe>, Status> {
    value
        .map(serde_json::from_value)
        .transpose()
        .map_err(crate::error::internal)
}

pub(crate) async fn save(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    recipe: &TableRecipe,
) -> Result<(), Status> {
    // Bumping only the import revision keeps the row revision: the recipe
    // follows a table change that already bumped it.
    sqlx::query!(
        "UPDATE table_definitions SET recipe = $1, import_revision = import_revision + 1
         WHERE id = $2 AND recipe IS DISTINCT FROM $1",
        serde_json::to_value(recipe).map_err(crate::error::internal)?,
        table_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

fn declarations(columns: &[ColumnDefinition]) -> Result<Vec<ColumnDeclaration>, Status> {
    columns
        .iter()
        .map(|column| ColumnDeclaration::from_definition(column).map_err(Status::invalid_argument))
        .collect()
}

fn append(
    recipe: &mut TableRecipe,
    columns: Vec<ColumnDeclaration>,
    aliases: &[GeneratedColumnAlias],
) {
    recipe.columns.extend(columns);
    recipe.columns.sort_by_key(|column| column.linked_value.is_some());
    recipe.generated_aliases.extend(
        aliases.iter().map(|alias| (alias.generated_name.trim().to_owned(), alias.alias.clone())),
    );
    recipe.generated_aliases.retain(|key, value| key != value);
}

pub(crate) async fn record_created(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    columns: &[ColumnDefinition],
    aliases: &[GeneratedColumnAlias],
) -> Result<(), Status> {
    let mut recipe = TableRecipe::default();
    append(&mut recipe, declarations(columns)?, aliases);
    save(tx, table_id, &recipe).await
}

pub(crate) async fn record_added(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    columns: &[ColumnDefinition],
    aliases: &[GeneratedColumnAlias],
) -> Result<(), Status> {
    let Some(mut recipe) = load_for_update(tx, table_id).await? else {
        return Ok(());
    };
    append(&mut recipe, declarations(columns)?, aliases);
    save(tx, table_id, &recipe).await
}

fn remove(recipe: &mut TableRecipe, names: &[String], remaining: &[String]) {
    let removed = names.iter().map(|name| canonical_alias(name)).collect::<HashSet<_>>();
    recipe.columns.retain(|column| !removed.contains(&canonical_alias(&column.name)));
    let remaining = remaining.iter().map(|name| canonical_alias(name)).collect::<HashSet<_>>();
    recipe.generated_aliases.retain(|_, value| remaining.contains(&canonical_alias(value)));
}

pub(crate) async fn record_removed(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    names: &[String],
) -> Result<(), Status> {
    let Some(mut recipe) = load_for_update(tx, table_id).await? else {
        return Ok(());
    };
    let remaining = catalog_names(tx, table_id).await?;
    remove(&mut recipe, names, &remaining);
    save(tx, table_id, &recipe).await
}

async fn catalog_names(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Vec<String>, Status> {
    sqlx::query_scalar!(
        "SELECT display_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL ORDER BY ordinal",
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)
}

fn reorder(recipe: &mut TableRecipe, names: &[String]) {
    let ordinals = names
        .iter()
        .enumerate()
        .map(|(index, name)| (canonical_alias(name), index))
        .collect::<HashMap<_, _>>();
    recipe.columns.sort_by_key(|column| {
        (
            column.linked_value.is_some(),
            ordinals.get(&canonical_alias(&column.name)).copied().unwrap_or(usize::MAX),
        )
    });
}

pub(crate) async fn record_reordered(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    let Some(mut recipe) = load_for_update(tx, table_id).await? else {
        return Ok(());
    };
    reorder(&mut recipe, &catalog_names(tx, table_id).await?);
    save(tx, table_id, &recipe).await
}

pub(crate) fn rate_targets(columns: &[ColumnDeclaration]) -> HashMap<String, String> {
    columns.iter().filter_map(|column| {
        let rate = column.exchange_rate.as_ref()?;
        Some((canonical_alias(&column.name), rate.target_currency.clone()))
    }).collect()
}

fn replace(name: &mut String, old: &str, new: &str) {
    if canonical_alias(name) == canonical_alias(old) {
        *name = new.to_owned();
    }
}

fn currency_source(column: &mut ColumnDeclaration) -> Option<&mut common::row_currency::CurrencySource> {
    match &mut column.row_currency.as_mut()?.fill {
        CurrencyFillDeclaration::Manual => None,
        CurrencyFillDeclaration::DefaultFromSource { source }
        | CurrencyFillDeclaration::LockedToSource { source } => Some(source),
    }
}

fn postings(column: &mut ColumnDeclaration) -> impl Iterator<Item = &mut common::blueprint::LedgerPostingDeclaration> {
    column.ledger_postings.iter_mut()
        .chain(column.conversion.iter_mut().flat_map(|conversion| &mut conversion.ledger_postings))
}

fn move_alias(recipe: &mut TableRecipe, old: &str, new: &str) {
    let current = recipe.generated_aliases.remove(old).unwrap_or_else(|| old.to_owned());
    if current != new {
        recipe.generated_aliases.insert(new.to_owned(), current);
    }
}

/// `linked` is the renamed column's source when it is a linked value, whose
/// generated columns follow from the type it reads.
fn rename(
    recipe: &mut TableRecipe,
    old: &str,
    new: &str,
    modules: &CapabilityRegistry,
    linked: Option<&LinkedSource>,
) -> Result<(), Status> {
    for column in &mut recipe.columns {
        if let Some(rate) = &mut column.exchange_rate {
            replace(&mut rate.date_column, old, new);
            replace(&mut rate.source_currency_column, old, new);
        }
        if let Some(conversion) = &mut column.conversion {
            replace(&mut conversion.rate_column, old, new);
        }
    }
    if let Some(index) = recipe.columns.iter().position(|column| {
        canonical_alias(&column.name) == canonical_alias(old)
    }) {
        let before = recipe.columns[index].clone();
        recipe.columns[index].name = new.to_owned();
        for column in &mut recipe.columns {
            if let Some(linked) = &mut column.linked_value {
                replace(&mut linked.link_column, old, new);
            }
            if let Some(source) = currency_source(column) {
                replace(&mut source.link_column, old, new);
            }
            for posting in postings(column) {
                replace(&mut posting.link_column, old, new);
                if let Some(date) = &mut posting.date_column {
                    replace(date, old, new);
                }
            }
            if let Some(currency) = &mut column.row_currency {
                replace(&mut currency.column, old, new);
            }
            if let Some(accounting) = &mut column.accounting {
                if let Some(name) = &mut accounting.name_column {
                    replace(name, old, new);
                }
                if let Some(date) = &mut accounting.tax_point_date_column {
                    replace(date, old, new);
                }
            }
        }
        let expand = |column: &ColumnDeclaration| {
            let made = match (&column.linked_value, linked) {
                (None, _) => models::ColumnDeclaration::from_request(column.to_definition())?,
                (Some(_), Some(source)) => typed_linked_value(column, source.clone()),
                (Some(_), None) => {
                    return Err(crate::error::internal(format!(
                        "Linked value '{}' was renamed without its source",
                        column.name
                    )));
                }
            };
            models::expand_with_rate_targets(
                vec![made], &GeneratedAliases::default(), modules, rate_targets(&recipe.columns),
            )
        };
        let old_columns = expand(&before)?;
        let new_columns = expand(&recipe.columns[index])?;
        for old_column in old_columns.iter().filter(|column| column.generated_role.is_some()) {
            if let Some(new_column) = new_columns.iter().find(|column| {
                column.generated_role == old_column.generated_role
            }) {
                move_alias(recipe, &old_column.definition.name, &new_column.definition.name);
            }
        }
    } else if recipe.columns.iter().any(|column| {
        column.row_currency.as_ref().is_some_and(|currency| currency_named(&currency.column, old))
    }) {
        for column in &mut recipe.columns {
            if let Some(currency) = &mut column.row_currency {
                if currency_named(&currency.column, old) {
                    currency.column = if new == models::DEFAULT_CURRENCY_COLUMN {
                        String::new()
                    } else {
                        new.to_owned()
                    };
                }
            }
        }
    } else {
        let key = recipe.generated_aliases.iter()
            .find(|(_, value)| canonical_alias(value) == canonical_alias(old))
            .map(|(key, _)| key.clone())
            .unwrap_or_else(|| old.to_owned());
        recipe.generated_aliases.insert(key, new.to_owned());
    }
    recipe.generated_aliases.retain(|key, value| key != value);
    Ok(())
}

fn currency_named(column: &str, name: &str) -> bool {
    canonical_alias(column) == canonical_alias(name)
        || (column.is_empty()
            && canonical_alias(name) == canonical_alias(models::DEFAULT_CURRENCY_COLUMN))
}

fn rename_source(recipe: &mut TableRecipe, link: &str, old: &str, new: &str) {
    for column in &mut recipe.columns {
        if let Some(linked) = &mut column.linked_value {
            if canonical_alias(&linked.link_column) == canonical_alias(link) {
                replace(&mut linked.source_column, old, new);
            }
        }
        if let Some(source) = currency_source(column) {
            if canonical_alias(&source.link_column) == canonical_alias(link) {
                replace(&mut source.source_column, old, new);
            }
        }
        for posting in postings(column) {
            if canonical_alias(&posting.link_column) == canonical_alias(link) {
                replace(&mut posting.target_column, old, new);
            }
        }
    }
}

async fn incoming_links(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Vec<(i64, String)>, Status> {
    let rows = sqlx::query!(
        "SELECT column_meta.table_definition_id, column_meta.display_name
         FROM table_definition_links link
         JOIN table_definition_columns column_meta ON column_meta.id = link.column_id
         WHERE link.linked_table_id = $1 ORDER BY column_meta.table_definition_id, column_meta.ordinal",
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(rows.into_iter().map(|row| (row.table_definition_id, row.display_name)).collect())
}

pub(crate) async fn record_renamed(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    column_id: i64,
    old: &str,
    new: &str,
    modules: &CapabilityRegistry,
) -> Result<(), Status> {
    if let Some(mut recipe) = load_for_update(tx, table_id).await? {
        let renames_linked_value = recipe.columns.iter().any(|column| {
            canonical_alias(&column.name) == canonical_alias(old) && column.linked_value.is_some()
        });
        let linked = if renames_linked_value {
            Some(linked_source_of(tx, column_id).await?)
        } else {
            None
        };
        rename(&mut recipe, old, new, modules, linked.as_ref())?;
        save(tx, table_id, &recipe).await?;
    }
    let inheritors = sqlx::query_scalar::<_, i64>(
        "SELECT DISTINCT child.table_definition_id
         FROM table_definition_rates rate JOIN table_definition_columns child ON child.id = rate.rate_column_id
         WHERE rate.owner_rate_column_id = $1",
    ).bind(column_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for child in inheritors {
        if let Some(mut recipe) = load_for_update(tx, child).await? {
            for rate in recipe.columns.iter_mut().filter_map(|column| column.exchange_rate.as_mut()) {
                replace(&mut rate.owner_rate_column, old, new);
            }
            save(tx, child, &recipe).await?;
        }
    }
    for (source_id, link) in incoming_links(tx, table_id).await? {
        if let Some(mut recipe) = load_for_update(tx, source_id).await? {
            rename_source(&mut recipe, &link, old, new);
            save(tx, source_id, &recipe).await?;
        }
    }
    Ok(())
}

pub(crate) async fn record_table_renamed(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    old: &str,
    new: &str,
) -> Result<(), Status> {
    let source_ids = incoming_links(tx, table_id).await?
        .into_iter().map(|(id, _)| id).collect::<HashSet<_>>();
    for source_id in source_ids {
        if let Some(mut recipe) = load_for_update(tx, source_id).await? {
            for column in &mut recipe.columns {
                if let Some(FieldType::Link(target)) = &mut column.field_type {
                    if canonical_table_name(target) == canonical_table_name(old) {
                        *target = new.to_owned();
                    }
                }
            }
            save(tx, source_id, &recipe).await?;
        }
    }
    Ok(())
}

/// Keep the declaration on the input amount when the editor changes the
/// postings of its generated result. The result can have any public alias.
pub(crate) async fn record_postings(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    column_id: i64,
    column: &models::ColumnDeclaration,
) -> Result<(), Status> {
    let Some(mut recipe) = load_for_update(tx, table_id).await? else { return Ok(()) };
    let amount = sqlx::query_scalar::<_, String>(
        "SELECT amount.display_name FROM table_definition_conversions conversion
         JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         WHERE amount.table_definition_id = $1 AND conversion.converted_column_id = $2",
    ).bind(table_id).bind(column_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let source = amount.as_ref().unwrap_or(&column.name);
    let Some(declaration) = recipe.columns.iter_mut().find(|item| {
        canonical_alias(&item.name) == canonical_alias(source)
    }) else {
        return Ok(());
    };
    let postings = match amount {
        Some(_) => &mut declaration.conversion.as_mut()
            .ok_or_else(|| crate::error::internal("Converted posting has no amount declaration"))?.ledger_postings,
        None => &mut declaration.ledger_postings,
    };
    *postings = column.ledger_postings.iter()
        .map(common::blueprint::LedgerPostingDeclaration::from_definition)
        .collect::<Result<_, _>>().map_err(crate::error::internal)?;
    save(tx, table_id, &recipe).await
}

pub(crate) async fn record_unique(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    column: &str,
    unique: bool,
) -> Result<(), Status> {
    let Some(mut recipe) = load_for_update(tx, table_id).await? else {
        return Ok(());
    };
    if let Some(declaration) = recipe.columns.iter_mut().find(|item| {
        canonical_alias(&item.name) == canonical_alias(column)
    }) {
        declaration.unique = unique;
        save(tx, table_id, &recipe).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::blueprint::{ConversionDeclaration, LedgerPostingDeclaration, LinkedValueDeclaration, RowCurrencyDeclaration};
    use common::proto::kompress::table_definition::LinkMode;
    use common::row_currency::CurrencySource;

    fn linked(name: &str, link: &str, source: &str) -> ColumnDeclaration {
        let mut column = ColumnDeclaration::new(name, FieldType::Text);
        column.field_type = None;
        column.linked_value = Some(LinkedValueDeclaration {
            link_column: link.into(), source_column: source.into(), mode: LinkMode::Lookup,
            overridable: false,
        });
        column
    }

    #[test]
    fn rename_updates_local_and_paired_source_references() {
        let mut amount = ColumnDeclaration::new("Amount", FieldType::Money);
        amount.row_currency = Some(RowCurrencyDeclaration {
            column: "Date".into(),
            fill: CurrencyFillDeclaration::LockedToSource {
                source: CurrencySource { link_column: "Date".into(), source_column: "Date".into() },
            },
        });
        let mut rate = ColumnDeclaration::new("Invoice", FieldType::ExchangeRates(common::field_type::ExchangeRatesField::Rate));
        rate.exchange_rate = Some(common::blueprint::ExchangeRateDeclaration {
            source_currency: String::new(), source_currency_column: "Date".into(),
            target_currency: "EUR".into(), date_column: "Date".into(), owner_rate_column: String::new(),
        });
        amount.conversion = Some(ConversionDeclaration { column: String::new(), rate_column: "Invoice".into(), ledger_postings: vec![] });
        amount.ledger_postings.push(LedgerPostingDeclaration {
            link_column: "Date".into(), target_column: "Date".into(), date_column: Some("Date".into()),
            direction: Default::default(),
        });
        amount.conversion.as_mut().unwrap().ledger_postings = amount.ledger_postings.clone();
        let mut recipe = TableRecipe {
            columns: vec![ColumnDeclaration::new("Date", FieldType::Date), amount, linked("Value", "Date", "Date"), rate],
            ..Default::default()
        };
        rename(&mut recipe, "date", "Changed", &crate::capabilities::registry(), None).unwrap();
        let amount = &recipe.columns[1];
        assert_eq!(recipe.columns[0].name, "Changed");
        assert_eq!(amount.row_currency.as_ref().unwrap().column, "Changed");
        assert_eq!(recipe.columns[3].exchange_rate.as_ref().unwrap().date_column, "Changed");
        assert_eq!(recipe.columns[3].exchange_rate.as_ref().unwrap().source_currency_column, "Changed");
        assert_eq!(amount.ledger_postings[0].link_column, "Changed");
        assert_eq!(amount.ledger_postings[0].date_column.as_deref(), Some("Changed"));
        assert_eq!(amount.ledger_postings[0].target_column, "Date");
        assert_eq!(amount.conversion.as_ref().unwrap().ledger_postings, amount.ledger_postings);
        assert_eq!(recipe.columns[2].linked_value.as_ref().unwrap().source_column, "Date");
        rename(&mut recipe, "Invoice", "Sale", &crate::capabilities::registry(), None).unwrap();
        assert_eq!(recipe.columns[1].conversion.as_ref().unwrap().rate_column, "Sale");
        assert_eq!(recipe.generated_aliases["Sale rate"], "Invoice rate");
        rename_source(&mut recipe, "Other link", "Date", "Ignored");
        assert_eq!(recipe.columns[1].ledger_postings[0].target_column, "Date");
        rename_source(&mut recipe, "Changed", "Date", "Remote");
        assert_eq!(recipe.columns[1].ledger_postings[0].target_column, "Remote");
        assert_eq!(recipe.columns[1].conversion.as_ref().unwrap().ledger_postings[0].target_column, "Remote");
        assert_eq!(currency_source(&mut recipe.columns[1]).unwrap().source_column, "Remote");
        assert_eq!(recipe.columns[2].linked_value.as_ref().unwrap().source_column, "Remote");
    }

    #[test]
    fn generated_alias_keys_follow_parent_renames() {
        let modules = crate::capabilities::registry();
        let parent = ColumnDeclaration::new("Phone", FieldType::Phone);
        let expanded = models::expand_generated_columns_with_modules(
            vec![models::ColumnDeclaration::from_request(parent.to_definition()).unwrap()],
            &GeneratedAliases::default(), &modules,
        ).unwrap();
        let old_default = expanded.iter().find(|column| column.generated_role.is_some()).unwrap().definition.name.clone();
        let mut recipe = TableRecipe { columns: vec![parent], ..Default::default() };
        recipe.generated_aliases.insert(old_default.clone(), "Custom".into());
        rename(&mut recipe, "Phone", "Mobile", &modules, None).unwrap();
        assert!(!recipe.generated_aliases.contains_key(&old_default));
        assert!(recipe.generated_aliases.values().any(|value| value == "Custom"));
        let key = recipe.generated_aliases.iter().find(|(_, value)| value.as_str() == "Custom").unwrap().0.clone();
        rename(&mut recipe, "Custom", &key, &modules, None).unwrap();
        assert!(!recipe.generated_aliases.contains_key(&key));
        move_alias(&mut recipe, "Default", "New default");
        assert_eq!(recipe.generated_aliases["New default"], "Default");
        move_alias(&mut recipe, "New default", "Default");
        assert!(!recipe.generated_aliases.contains_key("Default"));
    }

    #[test]
    fn a_renamed_linked_value_keeps_its_companions_names() {
        let modules = crate::capabilities::registry();
        let mut recipe = TableRecipe {
            columns: vec![
                ColumnDeclaration::new("Customer", FieldType::Link("customers".into())),
                linked("Phone", "Customer", "Phone"),
            ],
            ..Default::default()
        };
        let source = LinkedSource { field_type: FieldType::Phone, currency: None, row_money: false };
        let defaults = |name: &str| {
            let mut column = recipe.columns[1].clone();
            column.name = name.into();
            models::expand_generated_columns_with_modules(
                vec![typed_linked_value(&column, source.clone())],
                &GeneratedAliases::default(),
                &modules,
            )
            .unwrap()
            .into_iter()
            .filter(|column| column.generated_role.is_some())
            .map(|column| column.definition.name)
            .collect::<Vec<_>>()
        };
        let (old, new) = (defaults("Phone"), defaults("Mobile"));
        assert!(!old.is_empty());
        assert!(rename(&mut recipe.clone(), "Phone", "Mobile", &modules, None).is_err());
        rename(&mut recipe, "Phone", "Mobile", &modules, Some(&source)).unwrap();
        // The companions keep the names they had, now as aliases of the new defaults.
        for (old, new) in old.iter().zip(&new) {
            assert_eq!(recipe.generated_aliases.get(new), Some(old));
        }
    }

    #[test]
    fn currency_rename_updates_every_shared_declaration() {
        let mut amount = ColumnDeclaration::new("Amount", FieldType::Money);
        amount.row_currency = Some(RowCurrencyDeclaration { column: String::new(), fill: CurrencyFillDeclaration::Manual });
        let mut other = amount.clone();
        other.name = "Other".into();
        let mut recipe = TableRecipe { columns: vec![amount, other], ..Default::default() };
        let modules = crate::capabilities::registry();
        rename(&mut recipe, models::DEFAULT_CURRENCY_COLUMN, "Mena", &modules, None).unwrap();
        assert!(recipe.columns.iter().all(|column| column.row_currency.as_ref().unwrap().column == "Mena"));
        rename(&mut recipe, "Mena", models::DEFAULT_CURRENCY_COLUMN, &modules, None).unwrap();
        assert!(recipe.columns.iter().all(|column| column.row_currency.as_ref().unwrap().column.is_empty()));
    }

    #[test]
    fn staged_renames_preserve_swapped_columns_and_sources() {
        let modules = crate::capabilities::registry();
        let mut recipe = TableRecipe {
            columns: vec![
                ColumnDeclaration::new("A", FieldType::Text),
                ColumnDeclaration::new("B", FieldType::Text),
                linked("Value", "A", "A"),
            ],
            ..Default::default()
        };
        recipe.columns[0].unique = true;
        let mut incoming = TableRecipe {
            columns: vec![linked("First", "Link", "A"), linked("Second", "Link", "B")],
            ..Default::default()
        };
        for (old, temporary) in [("A", "Temporary A"), ("B", "Temporary B")] {
            rename(&mut recipe, old, temporary, &modules, None).unwrap();
            rename_source(&mut incoming, "Link", old, temporary);
        }
        for (temporary, new) in [("Temporary A", "B"), ("Temporary B", "A")] {
            rename(&mut recipe, temporary, new, &modules, None).unwrap();
            rename_source(&mut incoming, "Link", temporary, new);
        }
        assert_eq!(recipe.columns[0].name, "B");
        assert!(recipe.columns[0].unique);
        assert_eq!(recipe.columns[1].name, "A");
        assert_eq!(recipe.columns[2].linked_value.as_ref().unwrap().link_column, "B");
        assert_eq!(incoming.columns[0].linked_value.as_ref().unwrap().source_column, "B");
        assert_eq!(incoming.columns[1].linked_value.as_ref().unwrap().source_column, "A");
    }

    #[test]
    fn append_reorder_and_removal_preserve_declaration_groups() {
        let mut recipe = TableRecipe {
            columns: vec![ColumnDeclaration::new("A", FieldType::Text), linked("Linked A", "A", "Name")],
            generated_aliases: BTreeMap::from([("Generated".into(), "Alias".into())]),
        };
        append(&mut recipe, vec![linked("Linked B", "B", "Name"), ColumnDeclaration::new("B", FieldType::Text)], &[]);
        assert_eq!(recipe.columns.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(), ["A", "B", "Linked A", "Linked B"]);
        reorder(&mut recipe, &["Linked B".into(), "B".into(), "Linked A".into(), "A".into()]);
        assert_eq!(recipe.columns.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(), ["B", "A", "Linked B", "Linked A"]);
        remove(&mut recipe, &["a".into(), "Linked A".into()], &["B".into(), "Linked B".into()]);
        assert_eq!(recipe.columns.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(), ["B", "Linked B"]);
        assert!(recipe.generated_aliases.is_empty());
    }
}
