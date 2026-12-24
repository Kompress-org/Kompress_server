//! A full-text search request as the server reads it: trimmed, validated and
//! typed, before any catalog lookup.

use common::proto::kompress::search::{
    MatchMode, SearchOrderDirection, SearchRequest, SearchVersionScope,
};
use search::{ConstraintMode, VersionScope};
use tonic::Status;

use crate::table_definition::operations::post_table_definition::{
    TableIdentifierKind, validate_table_identifier,
};

const HARD_RESULT_LIMIT: usize = 200;

#[derive(Debug)]
pub(super) struct NormalizedSearchRequest {
    pub(super) profile_name: String,
    pub(super) table_name: Option<String>,
    pub(super) free_query: String,
    pub(super) must: Vec<NormalizedColumnConstraint>,
    pub(super) children: Vec<NormalizedChildConstraint>,
    pub(super) limit: Option<usize>,
    pub(super) offset: usize,
    pub(super) order: Option<NormalizedSearchOrder>,
    pub(super) version_scope: VersionScope,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum OrderDirection {
    Asc,
    Desc,
}

impl OrderDirection {
    pub(super) fn sql(self) -> &'static str {
        match self {
            Self::Asc => "ASC",
            Self::Desc => "DESC",
        }
    }
}

#[derive(Debug)]
pub(super) struct NormalizedSearchOrder {
    pub(super) column: String,
    pub(super) direction: OrderDirection,
}

#[derive(Debug)]
pub(super) struct NormalizedColumnConstraint {
    pub(super) column: String,
    pub(super) query: String,
    pub(super) mode: ConstraintMode,
}

#[derive(Debug)]
pub(super) struct NormalizedChildConstraint {
    pub(super) child_table: String,
    pub(super) link_column: String,
    pub(super) query: String,
}

impl NormalizedSearchRequest {
    pub(super) fn has_input(&self) -> bool {
        !self.free_query.is_empty() || !self.must.is_empty() || !self.children.is_empty()
    }
}

fn validate_identifier(value: &str, field_name: &str) -> Result<(), Status> {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return Err(Status::invalid_argument(format!(
            "{field_name} must not be empty"
        )));
    };

    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return Err(Status::invalid_argument(format!(
            "{field_name} contains invalid characters"
        )));
    }

    Ok(())
}

fn table_reference(value: &str) -> Result<String, Status> {
    validate_table_identifier(
        value,
        TableIdentifierKind::Reference {
            label: "table_name",
        },
    )
}

fn validate_search_column(value: &str) -> Result<(), Status> {
    if value.is_empty() {
        return Err(Status::invalid_argument(
            "constraint.column must not be empty",
        ));
    }

    if value.chars().any(|ch| ch.is_control() || ch == '\0') {
        return Err(Status::invalid_argument(
            "constraint.column contains invalid characters",
        ));
    }

    Ok(())
}

pub(super) fn normalize_request(req: SearchRequest) -> Result<NormalizedSearchRequest, Status> {
    let profile_name = req.profile_name.trim();
    if profile_name.is_empty() {
        return Err(Status::invalid_argument("profile_name is required"));
    }
    validate_identifier(profile_name, "profile_name")?;

    let table_name = match req.table_name.as_deref().map(str::trim) {
        Some(table_name) if !table_name.is_empty() => Some(table_reference(table_name)?),
        _ => None,
    };

    let free_query = req.free_query.trim().to_string();
    let mut must = Vec::new();

    for constraint in req.must {
        let column = constraint.column.trim();
        validate_search_column(column)?;

        let query = constraint.query.trim();
        if query.is_empty() {
            return Err(Status::invalid_argument(
                "constraint.query must not be empty",
            ));
        }

        must.push(NormalizedColumnConstraint {
            column: column.to_string(),
            query: query.to_string(),
            mode: constraint_mode_from_proto(constraint.mode)?,
        });
    }

    let has_linked = !req.linked.is_empty();
    for constraint in req.linked {
        let link_column = constraint.link_column.trim();
        validate_search_column(link_column)?;
        let query = constraint.query.trim();
        if query.is_empty() {
            return Err(Status::invalid_argument("linked.query must not be empty"));
        }
        must.push(NormalizedColumnConstraint {
            mode: ConstraintMode::Fuzzy,
            column: link_column.to_string(),
            query: query.to_string(),
        });
    }
    let mut children = Vec::new();
    for constraint in req.children {
        let child_table = table_reference(constraint.child_table.trim())?;
        let link_column = constraint.link_column.trim();
        validate_search_column(link_column)?;
        let query = constraint.query.trim();
        if query.is_empty() {
            return Err(Status::invalid_argument("children.query must not be empty"));
        }
        children.push(NormalizedChildConstraint {
            child_table,
            link_column: link_column.to_string(),
            query: query.to_string(),
        });
    }
    if (has_linked || !children.is_empty()) && table_name.is_none() {
        return Err(Status::invalid_argument(
            "table_name is required for related constraints",
        ));
    }

    let limit = req
        .limit
        .map(|value| (value as usize).min(HARD_RESULT_LIMIT));
    let offset = req.offset.unwrap_or_default() as usize;
    let order = req
        .order
        .map(|order| {
            let column = order.column.trim();
            if column.is_empty() {
                return Err(Status::invalid_argument("order.column must not be empty"));
            }
            validate_search_column(column)?;
            let direction = match SearchOrderDirection::try_from(order.direction) {
                Ok(SearchOrderDirection::Asc) => OrderDirection::Asc,
                Ok(SearchOrderDirection::Desc) => OrderDirection::Desc,
                Ok(SearchOrderDirection::Unspecified) | Err(_) => {
                    return Err(Status::invalid_argument(
                        "order.direction must be ASC or DESC",
                    ));
                }
            };
            Ok(NormalizedSearchOrder {
                column: column.to_string(),
                direction,
            })
        })
        .transpose()?;

    let version_scope = match SearchVersionScope::try_from(req.version_scope)
        .map_err(|_| Status::invalid_argument("version_scope is invalid"))?
    {
        SearchVersionScope::Current => VersionScope::Current,
        SearchVersionScope::SavedVersions => VersionScope::SavedVersions,
        SearchVersionScope::All => VersionScope::All,
    };

    if order.is_some() && table_name.is_none() {
        return Err(Status::invalid_argument(
            "table_name is required when order is specified",
        ));
    }
    if order.is_some() && version_scope != VersionScope::Current {
        return Err(Status::invalid_argument(
            "ordering saved-version search results is not supported",
        ));
    }

    Ok(NormalizedSearchRequest {
        profile_name: profile_name.to_string(),
        table_name,
        free_query,
        must,
        children,
        limit,
        offset,
        order,
        version_scope,
    })
}

fn constraint_mode_from_proto(raw_mode: i32) -> Result<ConstraintMode, Status> {
    match MatchMode::try_from(raw_mode) {
        Ok(MatchMode::Exact) => Ok(ConstraintMode::Exact),
        Ok(MatchMode::Unspecified | MatchMode::Fuzzy) => Ok(ConstraintMode::Fuzzy),
        Err(_) => Err(Status::invalid_argument("constraint.mode is invalid")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::proto::kompress::search::SearchOrder;

    fn request(order: Option<SearchOrder>, table: Option<&str>) -> SearchRequest {
        SearchRequest {
            profile_name: "test_profile".to_string(),
            table_name: table.map(str::to_string),
            order,
            ..Default::default()
        }
    }

    #[test]
    fn match_mode_rejects_unknown_wire_values_and_defaults_to_fuzzy() {
        assert_eq!(
            constraint_mode_from_proto(0).unwrap(),
            ConstraintMode::Fuzzy
        );
        assert_eq!(
            constraint_mode_from_proto(MatchMode::Fuzzy as i32).unwrap(),
            ConstraintMode::Fuzzy
        );
        assert_eq!(
            constraint_mode_from_proto(MatchMode::Exact as i32).unwrap(),
            ConstraintMode::Exact
        );
        assert_eq!(
            constraint_mode_from_proto(99).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn accepts_the_same_table_names_as_the_catalog() {
        let normalized = normalize_request(request(None, Some("2026-Sales_Q4"))).unwrap();
        assert_eq!(normalized.table_name.as_deref(), Some("2026-Sales_Q4"));
        assert!(normalize_request(request(None, Some("-sales"))).is_err());
    }

    #[test]
    fn related_constraints_normalize_and_require_nonempty_fields_and_table() {
        use common::proto::kompress::search::{ChildConstraint, LinkedConstraint};

        let mut req = request(None, Some("invoices"));
        req.linked.push(LinkedConstraint {
            link_column: " customer ".to_string(),
            query: " Alice ".to_string(),
        });
        req.children.push(ChildConstraint {
            child_table: " lines ".to_string(),
            link_column: " invoice ".to_string(),
            query: " widget ".to_string(),
        });
        let normalized = normalize_request(req.clone()).unwrap();
        assert!(normalized.has_input());
        assert_eq!(normalized.must[0].column, "customer");
        assert_eq!(normalized.must[0].query, "Alice");
        assert_eq!(normalized.children[0].child_table, "lines");
        assert_eq!(normalized.children[0].link_column, "invoice");
        assert_eq!(normalized.children[0].query, "widget");

        for field in 0..7 {
            let mut invalid = req.clone();
            match field {
                0 => invalid.linked[0].link_column = " ".to_string(),
                1 => invalid.linked[0].query = " ".to_string(),
                2 => invalid.children[0].child_table = " ".to_string(),
                3 => invalid.children[0].link_column = " ".to_string(),
                4 => invalid.children[0].query = " ".to_string(),
                5 => {
                    invalid.table_name = None;
                    invalid.children.clear();
                }
                _ => {
                    invalid.table_name = None;
                    invalid.linked.clear();
                }
            }
            assert_eq!(
                normalize_request(invalid).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[test]
    fn normalizes_typed_column_order() {
        let normalized = normalize_request(request(
            Some(SearchOrder {
                column: "created_at".to_string(),
                direction: SearchOrderDirection::Desc as i32,
            }),
            Some("invoice"),
        ))
        .unwrap();
        let order = normalized.order.unwrap();

        assert_eq!(order.column, "created_at");
        assert_eq!(order.direction, OrderDirection::Desc);
    }

    #[test]
    fn ordered_request_requires_a_table() {
        let result = normalize_request(request(
            Some(SearchOrder {
                column: "position".to_string(),
                direction: SearchOrderDirection::Desc as i32,
            }),
            None,
        ));

        assert!(result.is_err());
    }

    #[test]
    fn version_scope_is_read_from_the_request() {
        let mut saved = request(None, Some("invoice"));
        saved.version_scope = SearchVersionScope::SavedVersions as i32;
        assert_eq!(
            normalize_request(saved).unwrap().version_scope,
            VersionScope::SavedVersions
        );
        let mut invalid = request(None, Some("invoice"));
        invalid.version_scope = 99;
        assert!(normalize_request(invalid).is_err());
    }
}
