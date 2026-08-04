const MAX_ACCOUNT_SEGMENTS: usize = 16;
const MAX_ACCOUNT_PATH_LENGTH: usize = 128;

/// A root-to-leaf account path, held as its segments. Nothing here joins them:
/// the delimiter is a client presentation concern, and the server addresses
/// accounts by id or by segments everywhere.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountPath {
    segments: Vec<String>,
}

impl AccountPath {
    pub fn from_segments(segments: Vec<String>) -> Result<Self, String> {
        if segments.is_empty() {
            return Err("Posting account must contain at least one segment".to_string());
        }
        if segments.len() > MAX_ACCOUNT_SEGMENTS {
            return Err(format!(
                "Posting account cannot nest deeper than {} segments",
                MAX_ACCOUNT_SEGMENTS
            ));
        }
        for (index, segment) in segments.iter().enumerate() {
            if segment.is_empty() {
                return Err(format!(
                    "Posting account segment {} cannot be empty",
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
        let length = segments
            .iter()
            .map(|segment| segment.chars().count())
            .sum::<usize>();
        if length > MAX_ACCOUNT_PATH_LENGTH {
            return Err(format!(
                "Posting account segments cannot exceed {} characters in total",
                MAX_ACCOUNT_PATH_LENGTH
            ));
        }
        Ok(Self { segments })
    }

    pub fn segments(&self) -> &[String] {
        &self.segments
    }
}

#[cfg(test)]
mod tests {
    use super::AccountPath;

    #[test]
    fn keeps_structured_segments_unjoined() {
        let path = AccountPath::from_segments(vec![
            "A100".to_string(),
            "Region.EU".to_string(),
            "Store_15".to_string(),
        ])
        .unwrap();

        assert_eq!(path.segments(), ["A100", "Region.EU", "Store_15"]);
    }

    #[test]
    fn accepts_a_single_segment_account() {
        let path = AccountPath::from_segments(vec!["311".to_string()]).unwrap();

        assert_eq!(path.segments(), ["311"]);
    }

    #[test]
    fn rejects_malformed_structured_segments() {
        for segments in [
            Vec::new(),
            vec!["".to_string()],
            vec!["Region EU".to_string()],
            vec!["Store\n15".to_string()],
            vec!["a".to_string(); 17],
            vec!["a".repeat(129)],
        ] {
            assert!(AccountPath::from_segments(segments).is_err());
        }
    }
}
