//! Change only the selected pairs. Each year keeps its own table and column IDs.

use super::super::{blueprint::portable_value, problem, put};
use super::*;
use common::alias::canonical_alias;
use common::proto::kompress::einvoicing::MappingChange;
use sqlx::{Postgres, Transaction};
use tonic::Code;

type Address = (String, String);

#[derive(Default)]
pub(crate) struct Changes {
    groups: BTreeMap<Address, Original>,
}

/// Only these parts of a mapping must agree across the years.
#[derive(PartialEq)]
struct Original {
    document: i64,
    row: i64,
    form_only: bool,
    kept: BTreeMap<String, api::Value>,
}

enum Choice<'a> {
    Empty,
    Source(i64),
    Kept(&'a str),
}

impl<'a> Choice<'a> {
    fn parse(key: &'a str) -> Result<Self, Status> {
        if key.is_empty() {
            Ok(Self::Empty)
        } else if let Some(id) = key.strip_prefix("source:") {
            Ok(Self::Source(id.parse().map_err(|_| invalid())?))
        } else if let Some(name) = key.strip_prefix("kept:") {
            Ok(Self::Kept(name))
        } else {
            Err(invalid())
        }
    }
}

fn different() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-invoice-mapping-different")
}

pub(crate) async fn save(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    schema: i64,
    links: &[Link],
    changes: &[MappingChange],
    chosen: Option<&Changes>,
) -> Result<Changes, Status> {
    let links: Vec<_> = links.iter().filter(|link| link.year == profile).collect();
    let mut year = Year::load(tx, schema, &links).await?;
    let mut groups = BTreeMap::<Address, Vec<&MappingChange>>::new();
    for change in changes {
        let address = (
            canonical_alias(&change.table),
            canonical_alias(&change.link_column),
        );
        groups.entry(address).or_default().push(change);
    }
    let mut result = Changes::default();
    let mut changed = BTreeSet::new();
    for (address, edits) in groups {
        let link = year.link(&links, edits[0])?;
        let location = year.location(link);
        if chosen.is_none() {
            let revision = location.map_or(0, |(index, _)| year.definitions[index].revision);
            if edits.iter().any(|edit| edit.revision != revision) {
                return Err(storage::stale());
            }
        }
        let (index, group) = match location {
            Some(found) => found,
            None => year.add(link)?,
        };
        let original = year.edit(link, index, group, &edits)?;
        if let Some(chosen) = chosen
            && chosen.groups.get(&address) != Some(&original)
        {
            return Err(different());
        }
        result.groups.insert(address, original);
        changed.insert(index);
    }
    for index in changed {
        put(tx, std::mem::take(&mut year.definitions[index]), "").await?;
    }
    Ok(result)
}

impl Year {
    fn link<'a>(&self, links: &[&'a Link], edit: &MappingChange) -> Result<&'a Link, Status> {
        let table = canonical_alias(&edit.table);
        for &link in links {
            if canonical_alias(&self.table(link.table)?.name) == table
                && self.catalog.by_name(link.table, &edit.link_column)?.id == link.back
            {
                return Ok(link);
            }
        }
        Err(problem(
            "server-connect-reference",
            &format!("{}.{}", edit.table, edit.link_column),
        ))
    }

    fn add(&mut self, link: &Link) -> Result<(usize, usize), Status> {
        let source = self.table(link.document)?.clone();
        let table = self.table(link.table)?.clone();
        let back = self.reference(link.back)?;
        let mut path = Vec::new();
        for &(_, id) in &link.path {
            path.push(self.reference(id)?);
        }
        let mut path = path.into_iter();
        let index = self.definitions.iter().position(|def| {
            def.form_only
                && def
                    .source
                    .as_ref()
                    .is_some_and(|table| table.id == source.id)
        });
        let index = match index {
            Some(index) => index,
            None => {
                let name = unique(&table.name, |name| {
                    self.definitions
                        .iter()
                        .any(|def| def.name.to_lowercase() == name.to_lowercase())
                });
                self.definitions.push(api::Connection {
                    profile: link.year.clone(),
                    name,
                    source: Some(source),
                    form_only: true,
                    ..Default::default()
                });
                self.definitions.len() - 1
            }
        };
        let def = &mut self.definitions[index];
        let key = unique(&format!("{}.{}", table.name, back.name), |name| {
            def.groups.iter().any(|group| {
                group.key == name || group.targets.iter().any(|target| target.key == name)
            })
        });
        def.groups.push(api::Group {
            key: key.clone(),
            label: table.name.clone(),
            each: path.next(),
            through: path.collect(),
            link_back: Some(back),
            main: key.clone(),
            targets: vec![api::Target {
                key,
                label: table.name.clone(),
                table: Some(table),
                can_create: true,
                ..Default::default()
            }],
            ..Default::default()
        });
        Ok((index, def.groups.len() - 1))
    }

    fn edit(
        &mut self,
        link: &Link,
        index: usize,
        group: usize,
        edits: &[&MappingChange],
    ) -> Result<Original, Status> {
        let def = &self.definitions[index];
        let target = main(&def.groups[group])?;
        let mut original = Original {
            document: link.document,
            row: link.row,
            form_only: def.form_only,
            kept: BTreeMap::new(),
        };
        let before = |id| {
            target
                .pairs
                .iter()
                .find(|pair| pair.column.as_ref().is_some_and(|c| c.id == id))
        };
        let mut changes = BTreeMap::new();
        for edit in edits {
            let to = self.catalog.by_name(link.table, &edit.column)?;
            if changes.contains_key(&to.id)
                || !self.destination(link, to.id, before(to.id).is_some())
            {
                return Err(problem("server-connect-reference", &edit.column));
            }
            let value = match Choice::parse(&edit.value)? {
                Choice::Empty => None,
                Choice::Source(id) => {
                    if !self.source(link, id) {
                        return Err(invalid());
                    }
                    Type::from(self.column(id)?).fits(&Type::from(to), &to.display_name)?;
                    Some(api::Value {
                        kind: Some(Kind::Source(self.reference(id)?)),
                        ..Default::default()
                    })
                }
                Choice::Kept(name) => {
                    let from = self.catalog.by_name(link.table, name)?;
                    let value = before(from.id)
                        .and_then(|pair| pair.value.as_ref())
                        .filter(|value| self.offered(link, value).is_none())
                        .ok_or_else(different)?;
                    Type::from(from).fits(&Type::from(to), &to.display_name)?;
                    original.kept.insert(
                        canonical_alias(name),
                        portable_value(value.clone(), require(&def.source)?)?,
                    );
                    Some(value.clone())
                }
            };
            let pair = match value {
                Some(value) => Some(api::Pair {
                    column: Some(self.reference(to.id)?),
                    value: Some(value),
                    lock_empty: false,
                }),
                None => None,
            };
            changes.insert(to.id, pair);
        }

        // Resolve every move before replacing even the first pair.
        let group = &mut self.definitions[index].groups[group];
        let target = group
            .targets
            .iter_mut()
            .find(|target| target.key == group.main)
            .ok_or_else(invalid)?;
        let old = std::mem::take(&mut target.pairs);
        for pair in old {
            match changes.remove(&require(&pair.column)?.id) {
                None => target.pairs.push(pair),
                Some(replacement) => target.pairs.extend(replacement),
            }
        }
        target.pairs.extend(changes.into_values().flatten());
        let mut questions = BTreeSet::new();
        for value in group_values(group) {
            if let Some(Kind::Ask(ask)) = &value.kind {
                questions.insert(ask.key.clone());
            }
        }
        for target in &mut group.targets {
            if let Some(memory) = &mut target.remember {
                memory.inputs.retain(|input| questions.contains(&input.ask));
            }
        }
        Ok(original)
    }
}

fn unique(base: &str, taken: impl Fn(&str) -> bool) -> String {
    let mut name = base.to_owned();
    let mut number = 2;
    while taken(&name) {
        name = format!("{base} {number}");
        number += 1;
    }
    name
}
