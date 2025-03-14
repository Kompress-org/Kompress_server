// src/steel/server/syntax_parser.rs
use regex::Regex;
use std::collections::HashSet;

pub struct SyntaxParser {
    column_access_re: Regex,
    relationship_re: Regex,
    indexed_access_re: Regex,
    sql_integration_re: Regex,
}

impl SyntaxParser {
    pub fn new() -> Self {
        SyntaxParser {
            column_access_re: Regex::new(r"@(\w+)").unwrap(),
            relationship_re: Regex::new(r"@(\w+)\.(\w+)").unwrap(),
            indexed_access_re: Regex::new(r"@(\w+)\[(\d+)\]\.(\w+)").unwrap(),
            sql_integration_re: Regex::new(r#"@sql\((['"])(.*?)['"]\)"#).unwrap(),
        }
    }

    pub fn parse(&self, script: &str) -> String {
        let mut transformed = script.to_string();

        // Process indexed access first to avoid overlap with relationship matches
        transformed = self.indexed_access_re.replace_all(&transformed, |caps: &regex::Captures| {
            format!("(get_related_index \"{}\" {} \"{}\")",
                &caps[1], &caps[2], &caps[3])
        }).to_string();

        // Process relationships
        transformed = self.relationship_re.replace_all(&transformed, |caps: &regex::Captures| {
            format!("(get_related_value \"{}\" \"{}\")", &caps[1], &caps[2])
        }).to_string();

        // Process basic column access
        transformed = self.column_access_re.replace_all(&transformed, |caps: &regex::Captures| {
            format!("(get_current_column \"{}\")", &caps[1])
        }).to_string();

        // Process SQL integration
        transformed = self.sql_integration_re.replace_all(&transformed, |caps: &regex::Captures| {
            format!("(query_sql_from_steel \"{}\")", &caps[2])
        }).to_string();

        transformed
    }

    pub fn extract_dependencies(&self, script: &str) -> (HashSet<String>, HashSet<String>) {
        let mut tables = HashSet::new();
        let mut columns = HashSet::new();

        for cap in self.relationship_re.captures_iter(script) {
            tables.insert(cap[1].to_string());
            columns.insert(cap[2].to_string());
        }

        for cap in self.indexed_access_re.captures_iter(script) {
            tables.insert(cap[1].to_string());
            columns.insert(cap[3].to_string());
        }

        (tables, columns)
    }
}
