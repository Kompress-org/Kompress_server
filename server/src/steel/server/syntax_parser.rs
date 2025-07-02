use regex::Regex;
use std::collections::HashSet;

pub struct SyntaxParser {
    // Existing patterns for column/SQL integration
    current_table_column_re: Regex,
    different_table_column_re: Regex,
    one_to_many_indexed_re: Regex,
    sql_integration_re: Regex,
    
    // Simple math operation replacement patterns
    math_operators: Vec<(Regex, &'static str)>,
    number_literal_re: Regex,
}

impl SyntaxParser {
    pub fn new() -> Self {
        // Define math operator replacements
        let math_operators = vec![
            // Basic arithmetic
            (Regex::new(r"\(\s*\+\s+").unwrap(), "(decimal-add "),
            (Regex::new(r"\(\s*-\s+").unwrap(), "(decimal-sub "),
            (Regex::new(r"\(\s*\*\s+").unwrap(), "(decimal-mul "),
            (Regex::new(r"\(\s*/\s+").unwrap(), "(decimal-div "),
            
            // Power and advanced operations
            (Regex::new(r"\(\s*\^\s+").unwrap(), "(decimal-pow "),
            (Regex::new(r"\(\s*\*\*\s+").unwrap(), "(decimal-pow "),
            (Regex::new(r"\(\s*pow\s+").unwrap(), "(decimal-pow "),
            (Regex::new(r"\(\s*sqrt\s+").unwrap(), "(decimal-sqrt "),
            
            // Logarithmic functions
            (Regex::new(r"\(\s*ln\s+").unwrap(), "(decimal-ln "),
            (Regex::new(r"\(\s*log\s+").unwrap(), "(decimal-ln "),
            (Regex::new(r"\(\s*log10\s+").unwrap(), "(decimal-log10 "),
            (Regex::new(r"\(\s*exp\s+").unwrap(), "(decimal-exp "),
            
            // Trigonometric functions
            (Regex::new(r"\(\s*sin\s+").unwrap(), "(decimal-sin "),
            (Regex::new(r"\(\s*cos\s+").unwrap(), "(decimal-cos "),
            (Regex::new(r"\(\s*tan\s+").unwrap(), "(decimal-tan "),
            
            // Comparison operators
            (Regex::new(r"\(\s*>\s+").unwrap(), "(decimal-gt "),
            (Regex::new(r"\(\s*<\s+").unwrap(), "(decimal-lt "),
            (Regex::new(r"\(\s*=\s+").unwrap(), "(decimal-eq "),
            (Regex::new(r"\(\s*>=\s+").unwrap(), "(decimal-gte "),
            (Regex::new(r"\(\s*<=\s+").unwrap(), "(decimal-lte "),
            
            // Utility functions
            (Regex::new(r"\(\s*abs\s+").unwrap(), "(decimal-abs "),
            (Regex::new(r"\(\s*min\s+").unwrap(), "(decimal-min "),
            (Regex::new(r"\(\s*max\s+").unwrap(), "(decimal-max "),
            (Regex::new(r"\(\s*round\s+").unwrap(), "(decimal-round "),
        ];

        SyntaxParser {
            current_table_column_re: Regex::new(r"@(\w+)").unwrap(),
            different_table_column_re: Regex::new(r"@(\w+)\.(\w+)").unwrap(),
            one_to_many_indexed_re: Regex::new(r"@(\w+)\[(\d+)\]\.(\w+)").unwrap(),
            sql_integration_re: Regex::new(r#"@sql\((['"])(.*?)['"]\)"#).unwrap(),
            
            // FIXED: Match negative numbers and avoid already quoted strings
            number_literal_re: Regex::new(r#"(?<!")(-?\d+\.?\d*(?:[eE][+-]?\d+)?)(?!")"#).unwrap(),
            
            math_operators,
        }
    }

    pub fn parse(&self, script: &str, current_table: &str) -> String {
        let mut transformed = script.to_string();

        // Step 1: Convert all numeric literals to strings (FIXED to handle negative numbers)
        transformed = self.convert_numbers_to_strings(&transformed);

        // Step 2: Replace math function calls with decimal equivalents (SIMPLIFIED)
        transformed = self.replace_math_functions(&transformed);

        // Step 3: Handle existing column and SQL integrations (unchanged)
        transformed = self.process_column_integrations(&transformed, current_table);

        transformed
    }

    /// Convert all unquoted numeric literals to quoted strings
    fn convert_numbers_to_strings(&self, script: &str) -> String {
        // This regex matches numbers that are NOT already inside quotes
        self.number_literal_re.replace_all(script, |caps: &regex::Captures| {
            format!("\"{}\"", &caps[1])
        }).to_string()
    }

    /// Replace math function calls with decimal equivalents (SIMPLIFIED)
    fn replace_math_functions(&self, script: &str) -> String {
        let mut result = script.to_string();
        
        // Apply all math operator replacements
        for (pattern, replacement) in &self.math_operators {
            result = pattern.replace_all(&result, *replacement).to_string();
        }
        
        result
    }

    /// Process existing column and SQL integrations (unchanged logic)
    fn process_column_integrations(&self, script: &str, current_table: &str) -> String {
        let mut transformed = script.to_string();

        // Process indexed access first to avoid overlap with relationship matches
        transformed = self.one_to_many_indexed_re.replace_all(&transformed, |caps: &regex::Captures| {
            format!("(steel_get_column_with_index \"{}\" {} \"{}\")",
                &caps[1], &caps[2], &caps[3])
        }).to_string();

        // Process relationships
        transformed = self.different_table_column_re.replace_all(&transformed, |caps: &regex::Captures| {
            format!("(steel_get_column \"{}\" \"{}\")", &caps[1], &caps[2])
        }).to_string();

        // Process basic column access
        transformed = self.current_table_column_re.replace_all(&transformed, |caps: &regex::Captures| {
            format!("(steel_get_column \"{}\" \"{}\")", current_table, &caps[1])
        }).to_string();

        // Process SQL integration
        transformed = self.sql_integration_re.replace_all(&transformed, |caps: &regex::Captures| {
            format!("(steel_query_sql \"{}\")", &caps[2])
        }).to_string();

        transformed
    }

    pub fn extract_dependencies(&self, script: &str, current_table: &str) -> (HashSet<String>, HashSet<String>) {
        let mut tables = HashSet::new();
        let mut columns = HashSet::new();

        for cap in self.current_table_column_re.captures_iter(script) {
            tables.insert(current_table.to_string());
            columns.insert(cap[1].to_string());
        }

        for cap in self.different_table_column_re.captures_iter(script) {
            tables.insert(cap[1].to_string());
            columns.insert(cap[2].to_string());
        }

        for cap in self.one_to_many_indexed_re.captures_iter(script) {
            tables.insert(cap[1].to_string());
            columns.insert(cap[3].to_string());
        }

        (tables, columns)
    }
}
