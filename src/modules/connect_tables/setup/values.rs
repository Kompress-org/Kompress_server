use std::collections::{HashMap, HashSet};

use common::field_type::FieldType;
use common::proto::kompress::{
    common::CellValue,
    connect_tables::{self as api, value::Kind},
};
use tonic::Status;

use crate::catalog::repo::columns::StoredColumn;
use crate::catalog::shared::cell::Cell;
use crate::column_types::{storage::Storage, temporal::parse_for_sqlx};

use super::{catalog::Catalog, invalid, key_error, problem, require};

#[derive(Clone, Debug)]
pub(super) struct Type {
    pub field: FieldType,
    pub currency: Option<String>,
    link: Option<i64>,
}

impl From<&StoredColumn> for Type {
    fn from(column: &StoredColumn) -> Self {
        Self {
            field: column.field_type.clone(),
            currency: column.currency.clone(),
            link: column.linked_table_id,
        }
    }
}

impl Type {
    fn plain(field: FieldType) -> Self {
        Self {
            field,
            currency: None,
            link: None,
        }
    }

    pub fn link(table: &api::Table) -> Self {
        Self {
            link: Some(table.id),
            ..Self::plain(FieldType::Link(table.name.clone()))
        }
    }

    fn storage(&self) -> Result<Storage, Status> {
        Storage::of(&self.field).ok_or_else(invalid)
    }

    pub fn fits(&self, destination: &Self, name: &str) -> Result<(), Status> {
        let compatible = match (self.storage()?, destination.storage()?) {
            (Storage::Link, Storage::Link) => self.link.is_some() && self.link == destination.link,
            (Storage::Money, Storage::Money) => {
                self.currency.is_none()
                    || destination.currency.is_none()
                    || self.currency == destination.currency
            }
            (Storage::Temporal(a), Storage::Temporal(b)) => a.kind() == b.kind(),
            (Storage::Integer, Storage::BigInt | Storage::Decimal)
            | (Storage::BigInt, Storage::Decimal) => true,
            (actual, expected) => actual == expected,
        };
        if !compatible {
            return Err(problem("server-connect-type", name));
        }
        Ok(())
    }

    fn money_pair(amount: &StoredColumn, by: &StoredColumn, name: &str) -> Result<Self, Status> {
        if !amount.field_type.is_money() || !by.field_type.is_money() {
            return Err(problem("server-connect-type", name));
        }
        let ty = Self::from(amount);
        Self::from(by).fits(&ty, name)?;
        Ok(ty)
    }

    fn literal(value: &CellValue, expected: Option<&Self>, name: &str) -> Result<Self, Status> {
        let wrong = || problem("server-connect-type", name);
        let cell = if let Some(common::proto::kompress::common::cell_value::Kind::Money(money)) =
            &value.kind
            && let Some(currency) = expected.and_then(|t| t.currency.as_deref())
        {
            Cell::Money(crate::column_types::money::read_money_proto_in(
                Some(money),
                currency,
            )?)
        } else {
            Cell::from_request(value.clone(), name)?
        };
        Ok(match cell {
            Cell::Text(_) => Self::plain(FieldType::Text),
            Cell::Boolean(_) => Self::plain(FieldType::Boolean),
            Cell::Decimal(_) => Self::plain(FieldType::Numeric),
            Cell::Integer(n) if i32::try_from(n).is_ok() => Self::plain(FieldType::Int),
            Cell::Integer(_) => Self::plain(FieldType::BigInt),
            Cell::Money(money) => Self {
                currency: Some(money.currency().iso_alpha_code.into()),
                ..Self::plain(FieldType::Money)
            },
            Cell::Temporal(text) => {
                let t = expected.ok_or_else(wrong)?;
                let Storage::Temporal(kind) = t.storage()? else {
                    return Err(wrong());
                };
                parse_for_sqlx(&text, kind, "UTC")?;
                t.clone()
            }
            Cell::Link { .. } => expected
                .filter(|t| t.link.is_some())
                .ok_or_else(wrong)?
                .clone(),
            Cell::Empty => expected.ok_or_else(wrong)?.clone(),
        })
    }

    fn product(self, right: Self, operation: &Kind, name: &str) -> Result<Self, Status> {
        use Storage::{BigInt, Decimal, Integer, Money};
        match (self.storage()?, right.storage()?) {
            (Money, Decimal | Integer | BigInt) => Ok(self),
            (Decimal | Integer | BigInt, Money) if matches!(operation, Kind::Multiply(_)) => {
                Ok(right)
            }
            (Decimal | Integer | BigInt, Decimal | Integer | BigInt) => {
                Ok(Self::plain(FieldType::Numeric))
            }
            _ => Err(problem("server-connect-type", name)),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum RecordIds<'a> {
    Local,
    File(&'a str),
}

impl RecordIds<'_> {
    fn require_local(self) -> Result<(), Status> {
        match self {
            Self::Local => Ok(()),
            Self::File(name) => Err(problem("server-connect-file-record", name)),
        }
    }
}

pub(super) struct Scope<'a> {
    pub record_ids: RecordIds<'a>,
    pub catalog: &'a Catalog,
    pub source: &'a api::Table,
    pub current: &'a api::Table,
    pub through: &'a [api::Column],
    pub target: i64,
    pub rows: HashMap<String, api::Table>,
    pub asks: HashMap<String, (api::Ask, Type)>,
    pub in_initial: bool,
    pub each: bool,
    pub each_of: bool,
}

impl Scope<'_> {
    fn source_column(&self, column: &api::Column) -> Result<&StoredColumn, Status> {
        let table = require(&column.table)?.id;
        if table != self.current.id && table != self.source.id
            && !self.through.iter().any(|link| link.table.as_ref().is_some_and(|t| t.id == table))
        {
            return Err(problem("server-connect-reference", &column.name));
        }
        self.catalog.column(column, table)
    }

    pub fn conditions(&self, items: &[api::Condition]) -> Result<(), Status> {
        for item in items {
            let column = self.source_column(require(&item.column)?)?;
            if item.filled != item.values.is_empty() {
                return Err(invalid());
            }
            for value in &item.values {
                if value.is_empty() {
                    return Err(invalid());
                }
                if let Some(options) = column.field_type.enum_ledger_options()
                    && options.position(value).is_none()
                {
                    return Err(problem("server-connect-type", &column.display_name));
                }
                let cell = Cell::parse(
                    value,
                    &column.field_type,
                    column.currency.as_deref(),
                    &column.display_name,
                )?;
                if matches!(cell, Cell::Link { .. }) {
                    self.record_ids.require_local()?;
                }
            }
        }
        Ok(())
    }

    pub fn matches(&mut self, items: &[api::Match], table: i64) -> Result<(), Status> {
        for item in items {
            self.conditions(&item.only_when)?;
            if item.pairs.is_empty() {
                return Err(invalid());
            }
            let mut ids = HashSet::new();
            for pair in &item.pairs {
                if pair.lock_empty {
                    return Err(invalid());
                }
                let column = self.catalog.column(require(&pair.column)?, table)?;
                if !ids.insert(column.id) {
                    return Err(invalid());
                }
                self.value(
                    require(&pair.value)?,
                    Some(&Type::from(column)),
                    &column.display_name,
                )?;
            }
        }
        Ok(())
    }

    pub fn child(&self, via: &api::Column) -> Result<i64, Status> {
        let table = require(&via.table)?;
        let c = self.catalog.column(via, table.id)?;
        if c.linked_table_id != Some(self.source.id) {
            return Err(problem("server-connect-type", &via.name));
        }
        Ok(table.id)
    }

    pub fn value(
        &mut self,
        expr: &api::Value,
        expected: Option<&Type>,
        name: &str,
    ) -> Result<Type, Status> {
        self.conditions(&expr.only_when)?;
        let kind = require(&expr.kind)?;
        let ty = match kind {
            Kind::Today(_) => Type::plain(FieldType::Date),
            Kind::ThisRecord(_) => Type::link(self.current),
            Kind::SourceRecord(_) => Type::link(self.source),
            Kind::Source(column) => Type::from(self.source_column(column)?),
            // Remaining is a whole output of a following connection. Its
            // grouping and eligibility cannot depend on an enclosing expression.
            Kind::Remaining(_) => return Err(invalid()),
            Kind::Row(key) => Type::link(self.rows.get(key).ok_or_else(|| key_error(key))?),
            Kind::Lookup(lookup) => {
                let table = require(&lookup.table)?;
                if lookup.find.is_empty() {
                    return Err(invalid());
                }
                self.matches(&lookup.find, table.id)?;
                Type::link(table)
            }
            Kind::Child(child) => {
                let table = self.child(require(&child.via)?)?;
                self.matches(&child.find, table)?;
                Type::from(self.catalog.column(require(&child.column)?, table)?)
            }
            Kind::Share(share) => {
                if !self.each_of {
                    return Err(invalid());
                }
                let amount = self.catalog.column(require(&share.amount)?, self.source.id)?;
                let by = self.catalog.column(require(&share.by)?, self.current.id)?;
                Type::money_pair(amount, by, name)?
            }
            Kind::Reduced(reduced) => {
                if !self.each {
                    return Err(invalid());
                }
                let table = self.child(require(&reduced.via)?)?;
                let amount = self
                    .catalog
                    .column(require(&reduced.amount)?, self.current.id)?;
                let part = self.catalog.column(require(&reduced.column)?, table)?;
                let ty = Type::money_pair(amount, part, name)?;
                self.matches(&reduced.find, table)?;
                ty
            }
            Kind::Fixed(value) => {
                if matches!(value.kind, Some(common::proto::kompress::common::cell_value::Kind::Link(_))) {
                    self.record_ids.require_local()?;
                }
                Type::literal(value, expected, name)?
            }
            Kind::Ask(ask) => {
                let ask = ask.as_ref();
                if self.in_initial || ask.key.trim().is_empty() {
                    return Err(invalid());
                }
                let initial = if let Some(value) = &ask.initial {
                    self.in_initial = true;
                    let result = self.value(value, expected, name);
                    self.in_initial = false;
                    Some(result?)
                } else {
                    None
                };
                let t = expected.or(initial.as_ref()).ok_or_else(invalid)?;
                if let Some(column) = &ask.suggest_column {
                    let owner = self.rows.get(&ask.suggest_from).ok_or_else(|| key_error(&ask.suggest_from))?;
                    if ask.initial.is_some() { return Err(invalid()); }
                    if ask.suggest_next {
                        Type::from(self.catalog.column(column, self.target)?).fits(&Type::link(owner), name)?;
                    } else {
                        Type::from(self.catalog.column(column, owner.id)?).fits(t, name)?;
                    }
                } else if !ask.suggest_from.is_empty() {
                    return Err(invalid());
                }
                if ask.suggest_next
                    && !matches!(
                        t.storage()?,
                        Storage::Text | Storage::Integer | Storage::BigInt | Storage::Decimal
                    )
                {
                    return Err(key_error(&ask.key));
                }
                if let Some((previous, ty)) = self.asks.get(&ask.key) {
                    if previous != ask {
                        return Err(key_error(&ask.key));
                    }
                    ty.fits(t, name)?;
                } else {
                    self.asks.insert(ask.key.clone(), (ask.clone(), t.clone()));
                }
                t.clone()
            }
            Kind::Multiply(op) | Kind::Divide(op) => {
                let number = Type::plain(FieldType::Numeric);
                let mut operand = |v: &api::Value| {
                    let hint = if let Some(Kind::Ask(ask)) = &v.kind {
                        if ask.suggest_next {
                            return Err(key_error(&ask.key));
                        }
                        Some(&number)
                    } else {
                        None
                    };
                    self.value(v, hint, name)
                };
                let a = operand(op.left.as_deref().ok_or_else(invalid)?)?;
                let b = operand(op.right.as_deref().ok_or_else(invalid)?)?;
                a.product(b, kind, name)?
            }
            Kind::First(options) => {
                let (head, rest) = options.values.split_first().ok_or_else(invalid)?;
                let ty = self.value(head, expected, name)?;
                for opt in rest {
                    self.value(opt, Some(&ty), name)?;
                }
                ty
            }
        };
        if let Some(dest) = expected {
            ty.fits(dest, name)?;
        }
        Ok(ty)
    }
}
