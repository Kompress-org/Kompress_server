//! The tables a received document is written to, known by the places in the XML
//! they are filled from. A person can rename every one of them.

use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::einvoicing::ChecklistItemKind as Kind;
use sqlx::PgConnection;
use tonic::Status;

use crate::catalog::shared::schema_qualifier::qualified_table_name;
use crate::catalog::shared::table_source::quote;

/// What the checklist shows or compares of a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Field {
    /// The number, the VAT rate or the name of the goods.
    Title,
    /// Names a VAT row without a rate.
    Category,
    Quantity,
    Unit,
    Amount,
    /// What is left to pay of the whole document.
    Payable,
    /// What was paid before, and what rounding adds to what is left to pay.
    Advance,
    Rounding,
    Tax,
}

/// Places below the document, a VAT row and a line.
const DOCUMENT: [(&str, Field); 5] = [
    ("cbc:ID", Field::Title),
    (
        "cac:LegalMonetaryTotal/cbc:TaxInclusiveAmount",
        Field::Amount,
    ),
    ("cac:LegalMonetaryTotal/cbc:PayableAmount", Field::Payable),
    ("cac:LegalMonetaryTotal/cbc:PrepaidAmount", Field::Advance),
    (
        "cac:LegalMonetaryTotal/cbc:PayableRoundingAmount",
        Field::Rounding,
    ),
];
const VAT: [(&str, Field); 4] = [
    ("cac:TaxCategory/cbc:Percent", Field::Title),
    ("cac:TaxCategory/cbc:ID", Field::Category),
    ("cbc:TaxableAmount", Field::Amount),
    ("cbc:TaxAmount", Field::Tax),
];
const LINE: [(&str, Field); 6] = [
    ("cac:Item/cbc:Name", Field::Title),
    ("cbc:InvoicedQuantity", Field::Quantity),
    ("cbc:InvoicedQuantity/@unitCode", Field::Unit),
    ("cbc:CreditedQuantity", Field::Quantity),
    ("cbc:CreditedQuantity/@unitCode", Field::Unit),
    ("cbc:LineExtensionAmount", Field::Amount),
];
const REPEATED: [(&str, Kind, &[(&str, Field)]); 3] = [
    ("cac:TaxTotal/cac:TaxSubtotal", Kind::Vat, &VAT),
    ("cac:InvoiceLine", Kind::Line, &LINE),
    ("cac:CreditNoteLine", Kind::Line, &LINE),
];

#[derive(Clone)]
pub(super) struct Column {
    pub id: i64,
    physical: String,
    /// The currency of an amount: the same for the column or in another one.
    currency: Option<String>,
    currency_column: Option<String>,
}

impl Column {
    /// The currency of an amount, in SQL.
    fn currency_sql(&self) -> String {
        match &self.currency_column {
            Some(other) => format!("part.{}::TEXT", quote(other)),
            None => {
                let currency = self.currency.as_deref().unwrap_or_default();
                format!("'{}'::TEXT", currency.replace('\'', ""))
            }
        }
    }
}

/// One table with rows to tick.
pub(in crate::modules::einvoicing) struct Part {
    pub kind: Kind,
    pub table: i64,
    relation: String,
    /// The links from a row up to the document, each with the table it is in.
    path: Vec<(String, String)>,
    pub links: Vec<(i64, i64)>,
    pub(super) fields: BTreeMap<Field, Column>,
}

/// The tables of one kind of received documents.
pub(in crate::modules::einvoicing) struct Received {
    pub document: i64,
    pub parts: Vec<Part>,
    /// Every table the mappings write. What they link among each other is a
    /// part of the document and no link of a person.
    tables: BTreeSet<i64>,
}

#[derive(sqlx::FromRow)]
struct Node {
    document: i64,
    mapping: i64,
    path: String,
    repeat: Option<i64>,
    column_id: i64,
    physical: String,
    currency: Option<String>,
    currency_column: Option<String>,
}

impl Node {
    fn column(&self) -> Column {
        Column {
            id: self.column_id,
            physical: self.physical.clone(),
            currency: self.currency.clone(),
            currency_column: self.currency_column.clone(),
        }
    }
}

/// Loads the tables behind these tables of whole documents.
pub(in crate::modules::einvoicing) async fn load(
    connection: &mut PgConnection,
    documents: &[i64],
) -> Result<Vec<Received>, Status> {
    let nodes = sqlx::query_as::<_, Node>(
        "SELECT mapping.table_id AS document, mapping.id AS mapping, node.path, node.repeat_table_id AS repeat,
                col.id AS column_id, col.physical_name AS physical, col.currency, col.currency_column
         FROM xml_mappings mapping JOIN xml_mapping_nodes node ON node.mapping_id = mapping.id
         JOIN table_definition_columns col ON col.id = node.column_id
         WHERE mapping.table_id = ANY($1) AND node.via_column_id IS NULL ORDER BY mapping.id, node.ordinal",
    )
    .bind(documents)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::database)?;
    let tables = documents
        .iter()
        .copied()
        .chain(nodes.iter().filter_map(|node| node.repeat));
    let tables = tables.collect::<Vec<_>>();
    let relations = sqlx::query_as::<_, (i64, String, String)>(
        "SELECT definition.id, owner.name, definition.table_name
         FROM table_definitions definition JOIN schemas owner ON owner.id = definition.schema_id
         WHERE definition.id = ANY($1) AND NOT definition.deleted",
    )
    .bind(&tables)
    .fetch_all(connection)
    .await
    .map_err(crate::error::database)?
    .into_iter()
    .map(|(id, schema, table)| (id, qualified_table_name(&schema, &table)))
    .collect::<BTreeMap<_, _>>();
    Ok(documents
        .iter()
        .filter_map(|document| read(*document, &nodes, &relations))
        .collect())
}

/// The tables of the documents with rows in this one.
pub(super) async fn above(
    connection: &mut PgConnection,
    table: i64,
) -> Result<Vec<Received>, Status> {
    let documents = sqlx::query_scalar::<_, i64>(
        "SELECT DISTINCT mapping.table_id FROM xml_mapping_nodes node
         JOIN xml_mappings mapping ON mapping.id = node.mapping_id WHERE node.repeat_table_id = $1",
    )
    .bind(table)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::database)?;
    load(connection, &documents).await
}

/// The fields a mapping fills at these places below `base`.
fn fields(nodes: &[&Node], base: &str, places: &[(&str, Field)]) -> BTreeMap<Field, Column> {
    let place = |node: &Node| {
        let path = match base {
            "" => node.path.as_str(),
            base => node.path.strip_prefix(base)?.strip_prefix('/')?,
        };
        places
            .iter()
            .find(|(place, _)| *place == path)
            .map(|(_, field)| *field)
    };
    let filled = nodes.iter().filter(|node| node.repeat.is_none());
    filled
        .filter_map(|node| Some((place(node)?, node.column())))
        .collect()
}

fn read(document: i64, nodes: &[Node], relations: &BTreeMap<i64, String>) -> Option<Received> {
    let relation = relations.get(&document)?;
    let nodes = nodes
        .iter()
        .filter(|node| node.document == document)
        .collect::<Vec<_>>();
    let mut parts = vec![Part {
        kind: Kind::Document,
        table: document,
        relation: relation.clone(),
        path: Vec::new(),
        links: Vec::new(),
        fields: fields(&nodes, "", &DOCUMENT),
    }];
    let mappings = nodes
        .iter()
        .map(|node| node.mapping)
        .collect::<BTreeSet<_>>();
    for mapping in mappings {
        let nodes = nodes
            .iter()
            .copied()
            .filter(|node| node.mapping == mapping)
            .collect::<Vec<_>>();
        let repeated = |path: &str| {
            nodes
                .iter()
                .find(|node| node.path == path && node.repeat.is_some())
        };
        for (place, kind, places) in REPEATED {
            let Some(table) = repeated(place).and_then(|node| node.repeat) else {
                continue;
            };
            let fields = fields(&nodes, place, places);
            // Both the invoices and the credit notes can write to it.
            if let Some(part) = parts.iter_mut().find(|part| part.table == table) {
                part.fields.extend(fields);
                continue;
            }
            // Every repeated place above it has a table of its own.
            let mut path = Vec::new();
            let mut links = Vec::new();
            let mut above = Some(place);
            while let Some(place) = above {
                if let Some(node) = repeated(place) {
                    let table = relations.get(&node.repeat?)?;
                    path.push((table.clone(), node.physical.clone()));
                    links.push((node.repeat?, node.column_id));
                }
                above = place.rsplit_once('/').map(|(above, _)| above);
            }
            parts.push(Part {
                kind,
                table,
                relation: relations.get(&table)?.clone(),
                path,
                links,
                fields,
            });
        }
    }
    Some(Received {
        document,
        parts,
        tables: nodes
            .iter()
            .filter_map(|node| node.repeat)
            .chain([document])
            .collect(),
    })
}

impl Received {
    pub fn writes(&self, table: i64) -> bool {
        self.tables.contains(&table)
    }
}

impl Part {
    /// Its live rows as `row_id` with the document they belong to as `record_id`.
    pub fn rows_sql(&self) -> String {
        let mut from = format!("{} part", self.relation);
        let mut owner = "part.id".to_owned();
        for (index, (_, link)) in self.path.iter().enumerate() {
            let from_alias = match index {
                0 => "part".to_owned(),
                index => format!("above_{index}"),
            };
            owner = format!("{from_alias}.{}", quote(link));
            if let Some((relation, _)) = self.path.get(index + 1) {
                let alias = format!("above_{}", index + 1);
                from.push_str(&format!(
                    " JOIN {relation} {alias} ON {alias}.id = {owner} AND NOT {alias}.deleted"
                ));
            }
        }
        format!("SELECT part.id AS row_id, {owner} AS record_id FROM {from} WHERE NOT part.deleted")
    }

    /// The units of these rows that have a count.
    pub fn units_sql(&self) -> Option<String> {
        let column = |field: Field| Some(quote(&self.fields.get(&field)?.physical));
        Some(format!(
            "SELECT part.id, COALESCE(part.{}::TEXT, '') FROM {} part WHERE part.id = ANY($1) AND part.{} IS NOT NULL",
            column(Field::Unit)?,
            self.relation,
            column(Field::Quantity)?,
        ))
    }

    /// The total of a document, what is left to pay, the currency of both, the
    /// advance and the rounding. None when the mapping does not read all of them.
    pub fn payment_sql(&self) -> Option<String> {
        let read = |field: Field| {
            let column = quote(&self.fields.get(&field)?.physical);
            Some(format!("part.{column}::NUMERIC"))
        };
        Some(format!(
            "SELECT {}, {}, {}, COALESCE({}, 0), COALESCE({}, 0) FROM {} part WHERE part.id = $1",
            read(Field::Amount)?,
            read(Field::Payable)?,
            self.fields.get(&Field::Payable)?.currency_sql(),
            read(Field::Advance)?,
            read(Field::Rounding)?,
            self.relation,
        ))
    }

    /// Its fields of the rows of one document, in the order of the document.
    pub fn fields_sql(&self) -> String {
        let read = |field: Field, sql_type: &str| match self.fields.get(&field) {
            Some(column) => format!("part.{}::{sql_type}", quote(&column.physical)),
            None => format!("NULL::{sql_type}"),
        };
        let money = |field: Field| {
            let currency = self.fields.get(&field).map(Column::currency_sql);
            let currency = currency.unwrap_or_else(|| "NULL::TEXT".to_owned());
            format!("{}, {currency}", read(field, "NUMERIC"))
        };
        format!(
            "SELECT part.id, COALESCE({}, {}, ''), {}, COALESCE({}, ''), {}, {}
             FROM ({}) rows JOIN {} part ON part.id = rows.row_id
             WHERE rows.record_id = $1 ORDER BY part.id",
            read(Field::Title, "TEXT"),
            read(Field::Category, "TEXT"),
            read(Field::Quantity, "NUMERIC"),
            read(Field::Unit, "TEXT"),
            money(Field::Amount),
            money(Field::Tax),
            self.rows_sql(),
            self.relation,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(mapping: i64, path: &str, repeat: Option<i64>, column_id: i64) -> Node {
        Node {
            document: 1,
            mapping,
            path: path.into(),
            repeat,
            column_id,
            physical: column_id.to_string(),
            currency: None,
            currency_column: Some("9".into()),
        }
    }

    #[test]
    fn rows_are_found_by_their_place_in_the_xml_and_not_by_a_name() {
        let nodes = [
            node(5, "cbc:ID", None, 10),
            node(5, "cac:LegalMonetaryTotal/cbc:PayableAmount", None, 11),
            node(5, "cac:TaxTotal", Some(2), 20),
            node(5, "cac:TaxTotal/cbc:TaxAmount", None, 21),
            node(5, "cac:TaxTotal/cac:TaxSubtotal", Some(3), 30),
            node(5, "cac:TaxTotal/cac:TaxSubtotal/cbc:TaxAmount", None, 31),
            node(5, "cac:InvoiceLine", Some(4), 40),
            node(5, "cac:InvoiceLine/cbc:InvoicedQuantity", None, 41),
            node(
                5,
                "cac:InvoiceLine/cac:AllowanceCharge/cbc:Amount",
                None,
                60,
            ),
            node(6, "cac:CreditNoteLine", Some(4), 40),
            node(
                6,
                "cac:CreditNoteLine/cbc:CreditedQuantity/@unitCode",
                None,
                42,
            ),
        ];
        let relations = [(1, "docs"), (2, "totals"), (3, "rates"), (4, "goods")]
            .map(|(id, name)| (id, name.to_owned()));
        let received = read(1, &nodes, &relations.into()).unwrap();
        let ids = |part: &Part| {
            part.fields
                .iter()
                .map(|(field, column)| (*field, column.id))
                .collect::<Vec<_>>()
        };
        let [document, vat, line] = received.parts.as_slice() else {
            panic!()
        };
        assert_eq!((document.kind, document.table), (Kind::Document, 1));
        assert_eq!(ids(document), [(Field::Title, 10), (Field::Payable, 11)]);
        assert_eq!((vat.kind, vat.table), (Kind::Vat, 3));
        assert_eq!(ids(vat), [(Field::Tax, 31)]);
        assert_eq!(vat.links, [(3, 30), (2, 20)]);
        assert_eq!((line.kind, line.table), (Kind::Line, 4));
        // The discount of a line is no field of the line itself.
        assert_eq!(ids(line), [(Field::Quantity, 41), (Field::Unit, 42)]);
        assert_eq!(
            document.rows_sql(),
            "SELECT part.id AS row_id, part.id AS record_id FROM docs part WHERE NOT part.deleted"
        );
        assert_eq!(
            vat.rows_sql(),
            "SELECT part.id AS row_id, above_1.\"20\" AS record_id FROM rates part \
             JOIN totals above_1 ON above_1.id = part.\"30\" AND NOT above_1.deleted WHERE NOT part.deleted"
        );
        assert!((1..=4).all(|table| received.writes(table)) && !received.writes(5));
    }
}
