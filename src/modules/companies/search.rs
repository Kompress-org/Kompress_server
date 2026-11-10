//! Company field search, shared by every directory (Slovak and Czech registers, GLEIF cache,
//! manual companies). Names are compared through the `name_search` column, which Postgres
//! generates with `company_search_fold`: lowercase, without accents, letters and digits only.

use sqlx::{PgPool, Postgres, QueryBuilder};
use tonic::Status;

/// What the user typed, folded the same way as the stored names.
pub(crate) struct CompanySearch {
    /// Folded words; every one must occur in the name, in any order.
    words: Vec<String>,
    /// The whole folded query, for ranking names that start with it.
    folded: String,
    /// The query as a registration number (IČO, LEI), when it can be one. Registers store these
    /// in uppercase without spaces, so the columns are compared as they are and keep their index.
    number: Option<String>,
}

impl CompanySearch {
    /// Folds the query in Postgres, so typed text and stored names can never fold differently.
    pub(crate) async fn new(pool: &PgPool, query: &str) -> Result<Self, Status> {
        let folded: String = sqlx::query_scalar("SELECT company_search_fold($1)")
            .bind(query)
            .fetch_one(pool)
            .await
            .map_err(crate::error::internal)?;
        let compact: String = query.chars().filter(|c| !c.is_whitespace()).collect();
        let number = (compact.chars().all(|c| c.is_ascii_alphanumeric())
            && compact.chars().any(|c| c.is_ascii_digit()))
        .then(|| compact.to_ascii_uppercase());
        Ok(Self {
            words: folded.split(' ').filter(|word| !word.is_empty()).map(str::to_owned).collect(),
            folded,
            number,
        })
    }

    /// Nothing searchable was typed; `push_rank` needs at least one of the two.
    pub(crate) fn is_empty(&self) -> bool {
        self.words.is_empty() && self.number.is_none()
    }

    /// Pushes `(name matches OR a number column starts with the query)`.
    ///
    /// Up to two letters match only at the start of the name; inside names they would match
    /// almost everything.
    pub(crate) fn push_filter(&self, query: &mut QueryBuilder<Postgres>, name_search: &str, numbers: &[&str]) {
        query.push("(");
        if self.words.is_empty() {
            query.push("FALSE");
        } else if self.folded.chars().filter(|c| *c != ' ').count() <= 2 {
            query.push(name_search).push(" LIKE ").push_bind(format!("{}%", self.folded));
        } else {
            for (index, word) in self.words.iter().enumerate() {
                if index > 0 {
                    query.push(" AND ");
                }
                query.push(name_search).push(" LIKE ").push_bind(format!("%{word}%"));
            }
        }
        if let Some(number) = &self.number {
            for column in numbers {
                query.push(" OR ").push(*column).push(" LIKE ").push_bind(format!("{number}%"));
            }
        }
        query.push(")");
    }

    /// Pushes the ranking: exact registration number, then names starting with the query, then
    /// the rest. The caller appends its own tie-breakers (name, id).
    pub(crate) fn push_rank(&self, query: &mut QueryBuilder<Postgres>, name_search: &str, numbers: &[&str]) {
        query.push("CASE");
        if let Some(number) = &self.number {
            for column in numbers {
                query.push(" WHEN ").push(*column).push(" = ").push_bind(number.clone()).push(" THEN 0");
            }
        }
        if !self.words.is_empty() {
            query.push(" WHEN ").push(name_search).push(" LIKE ").push_bind(format!("{}%", self.folded)).push(" THEN 1");
        }
        query.push(" ELSE 2 END");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn matches(pool: &PgPool, typed: &str) -> Vec<String> {
        let search = CompanySearch::new(pool, typed).await.unwrap();
        assert!(!search.is_empty(), "{typed}");
        let mut query = QueryBuilder::new(
            "SELECT name FROM (VALUES ('Žilina, s.r.o.', '36000001'), ('Slovenská sporiteľňa, a.s.', '00151653'),
                ('Tesco Stores SR, a.s.', '31321828'), ('Zinkovňa Žilina', '12345678'))
                AS c(name, ico) WHERE ",
        );
        search.push_filter(&mut query, "company_search_fold(name)", &["ico"]);
        query.push(" ORDER BY ");
        search.push_rank(&mut query, "company_search_fold(name)", &["ico"]);
        query.push(", name");
        query.build_query_scalar().fetch_all(pool).await.unwrap()
    }

    #[sqlx::test(migrations = false)]
    async fn accents_punctuation_word_order_and_ranking(pool: PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        assert_eq!(matches(&pool, "zilina").await, ["Žilina, s.r.o.", "Zinkovňa Žilina"]);
        assert_eq!(matches(&pool, "sporitelna as").await, ["Slovenská sporiteľňa, a.s."]);
        assert_eq!(matches(&pool, "stores TESCO").await, ["Tesco Stores SR, a.s."]);
        // Two letters match only the start of the name.
        assert_eq!(matches(&pool, "Zi").await, ["Žilina, s.r.o.", "Zinkovňa Žilina"]);
        // An exact IČO comes first; a prefix still finds the company.
        assert_eq!(matches(&pool, "00151653").await, ["Slovenská sporiteľňa, a.s."]);
        assert_eq!(matches(&pool, "3132").await, ["Tesco Stores SR, a.s."]);
        assert!(CompanySearch::new(&pool, "&").await.unwrap().is_empty());
    }
}
