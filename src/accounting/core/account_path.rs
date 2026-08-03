const MAX_ACCOUNT_CODE_LENGTH: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountPath {
    segments: Vec<String>,
    code: String,
}

impl AccountPath {
    pub fn from_segments(segments: Vec<String>) -> Result<Self, String> {
        if segments.is_empty() {
            return Err("Posting account must contain at least one segment".to_string());
        }
        for (index, segment) in segments.iter().enumerate() {
            if segment.is_empty() {
                return Err(format!("Posting account segment {} cannot be empty", index + 1));
            }
            if segment.contains('/') {
                return Err(format!(
                    "Posting account segment {} cannot contain '/'",
                    index + 1
                ));
            }
            if segment.chars().any(char::is_whitespace) {
                return Err(format!(
                    "Posting account segment {} cannot contain whitespace",
                    index + 1
                ));
            }
            if segment.chars().any(char::is_control) {
                return Err(format!(
                    "Posting account segment {} cannot contain control characters",
                    index + 1
                ));
            }
        }
        let code = segments.join("/");
        if code.chars().count() > MAX_ACCOUNT_CODE_LENGTH {
            return Err(format!(
                "Posting account code cannot exceed {} characters",
                MAX_ACCOUNT_CODE_LENGTH
            ));
        }
        Ok(Self { segments, code })
    }

    pub fn from_stored_code(code: &str) -> Result<Self, String> {
        Self::from_segments(code.split('/').map(str::to_string).collect())
    }

    pub fn segments(&self) -> &[String] {
        &self.segments
    }

    pub fn code(&self) -> &str {
        &self.code
    }

    pub fn codes_leaf_to_root(&self) -> impl Iterator<Item = String> + '_ {
        (1..=self.segments.len())
            .rev()
            .map(|length| self.segments[..length].join("/"))
    }
}

#[cfg(test)]
mod tests {
    use super::AccountPath;

    #[test]
    fn builds_account_path_from_structured_segments() {
        let path = AccountPath::from_segments(vec![
            "A100".to_string(),
            "Region.EU".to_string(),
            "Store_15".to_string(),
        ])
        .unwrap();

        assert_eq!(path.code(), "A100/Region.EU/Store_15");
        assert_eq!(
            path.codes_leaf_to_root().collect::<Vec<_>>(),
            ["A100/Region.EU/Store_15", "A100/Region.EU", "A100"]
        );
    }

    #[test]
    fn rejects_malformed_structured_segments() {
        for segments in [
            Vec::new(),
            vec!["".to_string()],
            vec!["A100/Region.EU".to_string()],
            vec!["Region EU".to_string()],
            vec!["Store\n15".to_string()],
        ] {
            assert!(AccountPath::from_segments(segments).is_err());
        }
    }
}
