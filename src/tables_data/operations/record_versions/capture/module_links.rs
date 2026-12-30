//! Some modules store a record reference as two integer columns.
//! These pairs need explicit traversal in addition to ordinary catalog links.
//! Only registered, profile-scoped module bindings qualify.
//! A user table with the same name or column spelling has no special meaning.
use std::collections::{BTreeMap, BTreeSet};

use sqlx::{PgConnection, types::Json};
use tonic::Status;

use super::{EXCLUDED_TABLE_IDS, MAX_MEMBERS, Membership, Row, Traversal, oversized};
use crate::catalog::shared::{
    schema_qualifier::qualified_table_name,
    table_source::{self, quote},
};
use crate::error::{data_loss, database};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Storage {
    Journal,
    Book,
    Account,
    Posting,
    PostingLine,
    Obligation,
    Conversion,
    RateEvidence,
    PriceChoice,
}

impl Storage {
    fn parse(owner: &str, relation: &str) -> Option<Self> {
        match (owner, relation) {
            ("accounting", "journal_lines") => Some(Self::Journal),
            ("accounting", "journal_books") => Some(Self::Book),
            ("accounting", "ledger_accounts") => Some(Self::Account),
            ("single_entry_accounting", "se_postings") => Some(Self::Posting),
            ("single_entry_accounting", "se_posting_lines") => Some(Self::PostingLine),
            ("single_entry_accounting", "se_obligations") => Some(Self::Obligation),
            ("exchange_rates", "conversions") => Some(Self::Conversion),
            ("exchange_rates", "rate_evidence") => Some(Self::RateEvidence),
            ("pricing", "price_choices") => Some(Self::PriceChoice),
            _ => None,
        }
    }
}

enum Target {
    Source(&'static str),
    Conversion,
    Fixed(Storage),
}

use Storage::*;
const REFERENCES: &[(Storage, &str, Target)] = &[
    (
        Journal,
        "source_record_id",
        Target::Source("source_table_definition_id"),
    ),
    (Journal, "journal_book_id", Target::Fixed(Book)),
    (Journal, "account_ref", Target::Fixed(Account)),
    (Journal, "corrects_line_id", Target::Fixed(Journal)),
    (Journal, "reverses_line_id", Target::Fixed(Journal)),
    (Journal, "conversion_evidence_id", Target::Conversion),
    (
        Posting,
        "source_record_id",
        Target::Source("source_table_id"),
    ),
    (Posting, "conversion_evidence_id", Target::Conversion),
    (Posting, "reverses_posting_id", Target::Fixed(Posting)),
    (Posting, "corrects_posting_id", Target::Fixed(Posting)),
    (Posting, "closes_posting_id", Target::Fixed(Posting)),
    (PostingLine, "posting_id", Target::Fixed(Posting)),
    (PostingLine, "obligation_id", Target::Fixed(Obligation)),
    (
        Obligation,
        "source_record_id",
        Target::Source("source_table_id"),
    ),
    (PriceChoice, "sale_row_id", Target::Source("sale_table_id")),
];

struct Rule {
    source: i64,
    target: Option<i64>,
    may_be_deleted: bool,
    column: String,
    query: String,
}

pub(super) struct ModuleLinks {
    scope: i64,
    rules: Vec<Rule>,
    immutable: BTreeSet<i64>,
}

impl ModuleLinks {
    pub async fn load(conn: &mut PgConnection, scope: i64) -> Result<Self, Status> {
        let bindings = sqlx::query_as::<_, (i64, String, String, String, Json<BTreeMap<String, String>>)>(
            "SELECT d.id, b.owner_module, b.storage ->> 'schema', b.storage ->> 'relation',
                    (SELECT COALESCE(jsonb_object_agg(c.physical_name, c.display_name), '{}'::jsonb)
                     FROM table_definition_columns c WHERE c.table_definition_id = d.id AND c.child_link_column_id IS NULL)
             FROM table_storage_bindings b JOIN active_table_definitions d ON d.id = b.table_definition_id
             JOIN schemas profile ON profile.id = d.schema_id
             JOIN profile_modules enabled ON enabled.scope_name = profile.name AND enabled.module_id = b.owner_module
             WHERE d.schema_id = $1 AND b.owner_module IN ('accounting', 'single_entry_accounting', 'exchange_rates', 'pricing')
               AND b.storage -> 'row_scope' ->> 'kind' = 'profile'
               AND b.storage -> 'row_scope' ->> 'column' = 'schema_id'",
        )
        .bind(scope)
        .fetch_all(&mut *conn)
        .await
        .map_err(database)?;
        let mut tables = BTreeMap::new();
        let mut immutable = BTreeSet::new();
        for (id, owner, schema, relation, Json(aliases)) in bindings {
            if EXCLUDED_TABLE_IDS.contains(&id) {
                continue;
            }
            if let Some(kind) = Storage::parse(&owner, &relation) {
                if matches!(kind, Conversion | RateEvidence) {
                    immutable.insert(id);
                }
                tables.insert(
                    kind,
                    (id, qualified_table_name(&schema, &relation), aliases),
                );
            }
        }
        let mut rules = Vec::new();
        for (kind, physical, target) in REFERENCES {
            let Some((source, relation, aliases)) = tables.get(kind) else {
                continue;
            };
            let (destination, target_table) = match target {
                Target::Fixed(name) => {
                    let Some((id, _, _)) = tables.get(name) else {
                        continue;
                    };
                    (format!("{id}::bigint"), Some(*id))
                }
                Target::Source(key) => (format!("src.{}", quote(key)), None),
                Target::Conversion => ("src.conversion_table_definition_id".into(), None),
            };
            // Obligations expose their document number as the public
            // reference and keep the original source coordinates internal.
            let alias = match (kind, *physical) {
                (Obligation, "source_record_id") => "document_number",
                _ => *physical,
            };
            let Some(display) = aliases.get(alias) else {
                continue;
            };
            // Each branch scopes even a lookup by primary key. In particular
            // the journal tables are shared by all profiles. Never include a
            // deleted line, or substitute a quote from a previous price choice.
            let extra = match kind {
                Journal => " AND NOT src.deleted",
                PriceChoice => " AND NOT EXISTS (
                    SELECT 1 FROM price_choices newer
                    WHERE newer.schema_id = src.schema_id AND newer.binding_id = src.binding_id
                      AND newer.sale_table_id = src.sale_table_id AND newer.sale_row_id = src.sale_row_id
                      AND (newer.sale_revision, newer.id) > (src.sale_revision, src.id))",
                _ => "",
            };
            let key = quote(physical);
            let query = format!(
                "SELECT {source}::bigint AS source_table, src.id AS source_row,
                        {destination} AS target_table, src.{key} AS target_row, {}::int AS rule
                 FROM {} src
                 WHERE src.schema_id = $1 AND src.{key} IS NOT NULL{extra}
                   AND (({source}::bigint = $2 AND src.id = $3) OR ($5 AND {destination} = $2 AND src.{key} = $3))",
                rules.len(), relation,
            );
            rules.push(Rule {
                source: *source,
                target: target_table,
                may_be_deleted: matches!(target, Target::Source(_)),
                column: display.clone(),
                query,
            });
        }
        Ok(Self {
            scope,
            rules,
            immutable,
        })
    }

    /// The exchange provider inserts append-only conversions and metadata
    /// directly. The applied conversion id and its metadata_id are exact,
    /// immutable coordinates. No fresh quote or "latest rate" lookup belongs
    /// in history, including after a price was retained on a later edit.
    pub fn immutable_evidence(&self, table: i64) -> bool {
        self.immutable.contains(&table)
    }

    pub async fn follow(
        &self,
        conn: &mut PgConnection,
        traversal: &mut Traversal,
        row: Row,
        membership: Membership,
    ) -> Result<(), Status> {
        let reverse = membership == Membership::Main;
        let branches = self
            .rules
            .iter()
            .filter(|rule| {
                rule.source == row.table
                    || (reverse && rule.target.is_none_or(|id| id == row.table))
            })
            .map(|rule| rule.query.as_str())
            .collect::<Vec<_>>();
        if branches.is_empty() {
            return Ok(());
        }
        let sql = format!(
            "WITH refs AS ({})
             SELECT refs.* FROM refs JOIN active_table_definitions target ON target.id = refs.target_table
             WHERE target.schema_id = $1 OR target.is_global
             ORDER BY source_table, source_row, target_table, target_row, rule LIMIT $4",
            branches.join(" UNION ALL ")
        );
        let rows = sqlx::query_as::<_, (i64, i64, i64, i64, i32)>(sqlx::AssertSqlSafe(sql))
            .bind(self.scope)
            .bind(row.table)
            .bind(row.id)
            .bind(MAX_MEMBERS as i64 + 1)
            .bind(reverse)
            .fetch_all(&mut *conn)
            .await
            .map_err(database)?;
        if rows.len() > MAX_MEMBERS {
            return Err(oversized());
        }
        for (source, source_row, target, target_row, rule) in rows {
            if EXCLUDED_TABLE_IDS.contains(&target) {
                continue;
            }
            let rule = self
                .rules
                .get(rule as usize)
                .ok_or_else(|| data_loss("Unknown module reference"))?;
            // Corrections and reversals remain in the journal even if the
            // originating business record has since been deleted.
            if rule.may_be_deleted && source == row.table {
                let storage = table_source::load(&mut *conn, target).await?;
                let present = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
                    "SELECT EXISTS (SELECT 1 FROM {} src WHERE src.id = $1 AND NOT src.deleted)",
                    storage.read_sql(),
                )))
                .bind(target_row)
                .fetch_one(&mut *conn)
                .await
                .map_err(database)?;
                if !present {
                    continue;
                }
            }
            let from = traversal.live(source, source_row)?;
            let to = traversal.live(target, target_row)?;
            traversal.connect(from, to, &rule.column, false);
        }
        Ok(())
    }
}
