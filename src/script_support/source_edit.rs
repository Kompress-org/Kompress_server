//! Rewriting script source by byte range.
//!
//! Script transformations parse the source, note which ranges change, and
//! rebuild the text around those ranges. Every byte outside a range is copied
//! unchanged, so comments and literal text the parser did not point at survive.

use std::fmt;

/// One byte range of the source and the text that replaces it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceEdit {
    pub start: usize,
    pub end: usize,
    pub replacement: String,
}

/// Why a set of edits cannot be applied. Either is a bug in the code that
/// collected the edits, never a problem with the script itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourceEditError {
    /// The range is reversed, past the end, or splits a UTF-8 character.
    OutOfRange { start: usize, end: usize },
    /// The range starts inside the previous edit's range.
    Overlap { start: usize, previous_end: usize },
}

impl fmt::Display for SourceEditError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OutOfRange { start, end } => {
                write!(
                    formatter,
                    "Script edit {start}..{end} is outside the source"
                )
            }
            Self::Overlap {
                start,
                previous_end,
            } => write!(
                formatter,
                "Script edit at {start} overlaps the edit ending at {previous_end}"
            ),
        }
    }
}

/// Rebuilds `source` with each edit's range replaced.
pub(crate) fn apply_edits(
    source: &str,
    mut edits: Vec<SourceEdit>,
) -> Result<String, SourceEditError> {
    edits.sort_by_key(|edit| (edit.start, edit.end));
    let mut output = String::with_capacity(source.len());
    let mut cursor = 0;
    for edit in edits {
        if edit.start > edit.end || source.get(edit.start..edit.end).is_none() {
            return Err(SourceEditError::OutOfRange {
                start: edit.start,
                end: edit.end,
            });
        }
        if edit.start < cursor {
            return Err(SourceEditError::Overlap {
                start: edit.start,
                previous_end: cursor,
            });
        }
        output.push_str(&source[cursor..edit.start]);
        output.push_str(&edit.replacement);
        cursor = edit.end;
    }
    output.push_str(&source[cursor..]);
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edit(start: usize, end: usize, replacement: &str) -> SourceEdit {
        SourceEdit {
            start,
            end,
            replacement: replacement.to_string(),
        }
    }

    #[test]
    fn no_edits_preserve_the_source() {
        assert_eq!(
            apply_edits("(+ a b) ; ž", Vec::new()).unwrap(),
            "(+ a b) ; ž"
        );
    }

    #[test]
    fn edits_apply_in_source_order_including_adjacent_ones() {
        let source = "(+ a b)";
        let edits = vec![
            edit(5, 6, "y"),
            edit(1, 2, "add"),
            edit(3, 4, "x"),
            edit(4, 5, ""),
        ];
        assert_eq!(apply_edits(source, edits).unwrap(), "(add xy)");
    }

    #[test]
    fn multibyte_text_around_edits_is_kept() {
        let source = "(f \"čaj\" x)";
        let start = source.find('x').unwrap();
        let edits = vec![edit(start, start + 1, "ž")];
        assert_eq!(apply_edits(source, edits).unwrap(), "(f \"čaj\" ž)");
    }

    #[test]
    fn overlapping_edits_are_rejected() {
        let edits = vec![edit(0, 4, "a"), edit(2, 5, "b")];
        assert_eq!(
            apply_edits("abcdef", edits),
            Err(SourceEditError::Overlap {
                start: 2,
                previous_end: 4
            })
        );
        let duplicate = vec![edit(1, 2, "a"), edit(1, 2, "a")];
        assert!(matches!(
            apply_edits("abc", duplicate),
            Err(SourceEditError::Overlap { .. })
        ));
    }

    #[test]
    fn ranges_outside_the_source_are_rejected() {
        assert_eq!(
            apply_edits("abc", vec![edit(2, 4, "")]),
            Err(SourceEditError::OutOfRange { start: 2, end: 4 })
        );
        assert_eq!(
            apply_edits("abc", vec![edit(2, 1, "")]),
            Err(SourceEditError::OutOfRange { start: 2, end: 1 })
        );
        // "č" is two bytes; 1..2 splits it.
        assert_eq!(
            apply_edits("čx", vec![edit(1, 2, "")]),
            Err(SourceEditError::OutOfRange { start: 1, end: 2 })
        );
    }
}
