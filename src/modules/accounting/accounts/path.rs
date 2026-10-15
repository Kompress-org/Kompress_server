const MAX_ACCOUNT_SEGMENTS: usize = 16;
const MAX_ACCOUNT_PATH_LENGTH: usize = 128;
const ACCOUNT_SEGMENT_SEPARATOR: char = '/';

/// A root-to-leaf account path, held as segments for hierarchy operations and
/// encoded with slashes for storage and the external API.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountPath {
    segments: Vec<String>,
}

impl AccountPath {
    pub fn parse(value: &str) -> Result<Self, String> {
        Self::from_segments(
            value
                .split(ACCOUNT_SEGMENT_SEPARATOR)
                .map(str::to_string)
                .collect(),
        )
    }

    pub fn from_segments(segments: Vec<String>) -> Result<Self, String> {
        if segments.is_empty() {
            return Err("Posting account must contain at least one segment".to_string());
        }
        if segments.len() > MAX_ACCOUNT_SEGMENTS {
            return Err(crate::i18n::text_args(
                "server-template-1952d4d9d449",
                &[("v0", format!("{}", MAX_ACCOUNT_SEGMENTS))],
            ));
        }
        for (index, segment) in segments.iter().enumerate() {
            if segment.is_empty() {
                return Err(crate::i18n::text_args(
                    "server-template-550b7ed85603",
                    &[("v0", format!("{}", index + 1))],
                ));
            }
            if segment.chars().any(char::is_whitespace) {
                return Err(crate::i18n::text_args(
                    "server-template-eb475968a74c",
                    &[("v0", format!("{}", index + 1))],
                ));
            }
            if segment.chars().any(char::is_control) {
                return Err(crate::i18n::text_args(
                    "server-template-75307e60b868",
                    &[("v0", format!("{}", index + 1))],
                ));
            }
            if segment.contains(ACCOUNT_SEGMENT_SEPARATOR) {
                return Err(crate::i18n::text_args(
                    "server-template-a826c4d4746c",
                    &[
                        ("v0", format!("{}", index + 1)),
                        ("v1", format!("{}", ACCOUNT_SEGMENT_SEPARATOR)),
                    ],
                ));
            }
        }
        let length = segments
            .iter()
            .map(|segment| segment.chars().count())
            .sum::<usize>();
        if length > MAX_ACCOUNT_PATH_LENGTH {
            return Err(crate::i18n::text_args(
                "server-template-2b50dc764603",
                &[("v0", format!("{}", MAX_ACCOUNT_PATH_LENGTH))],
            ));
        }
        Ok(Self { segments })
    }

    pub fn segments(&self) -> &[String] {
        &self.segments
    }

    pub fn as_external(&self) -> String {
        self.segments.join("/")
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
    fn parses_and_serializes_external_account() {
        let path = AccountPath::parse("123/12/1").unwrap();

        assert_eq!(path.segments(), ["123", "12", "1"]);
        assert_eq!(path.as_external(), "123/12/1");
    }

    #[test]
    fn deepest_valid_unusual_path_round_trips_without_normalization() {
        let segments = vec![
            "Assets".to_string(),
            "Region.EU".to_string(),
            "store_15".to_string(),
            "SK-BA".to_string(),
            "311+VAT".to_string(),
            "žltý".to_string(),
            "A".to_string(),
            "B".to_string(),
            "C".to_string(),
            "D".to_string(),
            "E".to_string(),
            "F".to_string(),
            "G".to_string(),
            "H".to_string(),
            "I".to_string(),
            "J".to_string(),
        ];
        let external = segments.join("/");

        let path = AccountPath::parse(&external).expect("sixteen valid segments must parse");

        assert_eq!(path.segments(), segments);
        assert_eq!(path.as_external(), external);
    }

    #[test]
    fn accepts_exact_character_limit_and_rejects_one_more() {
        let maximum = "ž".repeat(128);
        let path =
            AccountPath::parse(&maximum).expect("the documented character limit is inclusive");

        assert_eq!(path.as_external(), maximum);
        assert!(AccountPath::parse(&"ž".repeat(129)).is_err());
    }

    #[test]
    fn rejects_malformed_structured_segments() {
        for segments in [
            Vec::new(),
            vec!["".to_string()],
            vec!["Region EU".to_string()],
            vec!["Store\n15".to_string()],
            vec!["123/12".to_string()],
            vec!["a".to_string(); 17],
            vec!["a".repeat(129)],
        ] {
            assert!(AccountPath::from_segments(segments).is_err());
        }
    }

    #[test]
    fn rejects_malformed_external_accounts() {
        for account in ["", "/123", "123/", "123//1"] {
            assert!(AccountPath::parse(account).is_err());
        }
    }
}
