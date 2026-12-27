//! A page of a listing, and what both backends share to read one.

use std::fmt;

use crate::StorageError;

/// A page of a listing ([`crate::JournalRead::read_agent_outputs`],
/// [`crate::JournalRead::read_dead_page`]).
///
/// Its `Debug` output shows how many items it holds, never the items or the
/// cursor.
#[derive(Clone, PartialEq, Eq)]
pub struct Page<T> {
    /// The records of the page, in the listing's order.
    pub items: Vec<T>,
    /// The cursor to pass to read on; valid whether or not `more` is set.
    pub next: String,
    /// `false` if the read reached the present end without filling its
    /// limit.
    pub more: bool,
}

impl<T> fmt::Debug for Page<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Page")
            .field("items", &self.items.len())
            .field("more", &self.more)
            .finish()
    }
}

/// Fails with [`StorageError::Config`] if `value`, a page's bound named
/// `what`, is 0.
pub fn check_page_bound(what: &str, value: usize) -> Result<(), StorageError> {
    if value == 0 {
        return Err(StorageError::Config(format!("a page with a {what} of 0")));
    }
    Ok(())
}

/// The error of a cursor that does not parse. It does not echo the cursor,
/// which is whatever the caller passed.
pub fn bad_cursor() -> StorageError {
    StorageError::Config("the cursor is not one of this listing".into())
}

/// A position in a cursor: a decimal number from 0 to `i64::MAX`.
pub fn cursor_position(text: &str) -> Result<i64, StorageError> {
    text.parse::<u64>()
        .ok()
        .and_then(|n| i64::try_from(n).ok())
        .ok_or_else(bad_cursor)
}

/// The cursor of a dead-letter listing: the offset to read on from of each
/// partition, in partition order. One position per partition, so that a
/// dead letter committed to a partition the listing has passed is still
/// returned.
pub fn dead_cursor(positions: &[i64]) -> String {
    let positions: Vec<String> = positions.iter().map(i64::to_string).collect();
    format!("d{}", positions.join(","))
}

/// The positions of a [`dead_cursor`] of an agent type with `partitions`
/// partitions; all 0 without a cursor.
pub fn parse_dead_cursor(cursor: Option<&str>, partitions: i32) -> Result<Vec<i64>, StorageError> {
    let partitions = usize::try_from(partitions).map_err(|_| bad_cursor())?;
    let Some(cursor) = cursor else {
        return Ok(vec![0; partitions]);
    };
    let positions = cursor
        .strip_prefix('d')
        .ok_or_else(bad_cursor)?
        .split(',')
        .map(cursor_position)
        .collect::<Result<Vec<_>, _>>()?;
    if positions.len() != partitions {
        return Err(bad_cursor());
    }
    Ok(positions)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_shows_counts_and_neither_items_nor_the_cursor() {
        let page = Page {
            items: vec!["secret item"],
            next: "secret cursor".into(),
            more: true,
        };
        assert_eq!(format!("{page:?}"), "Page { items: 1, more: true }");
    }

    #[test]
    fn a_dead_cursor_reads_back() {
        let cursor = dead_cursor(&[0, 7, i64::MAX]);
        assert_eq!(
            parse_dead_cursor(Some(&cursor), 3).unwrap(),
            [0, 7, i64::MAX]
        );
        assert_eq!(parse_dead_cursor(None, 2).unwrap(), [0, 0]);
    }

    #[test]
    fn a_dead_cursor_that_does_not_parse_is_refused_and_not_echoed() {
        for bad in [
            "",
            "d",
            "d1",
            "d1,2,3",
            "1,2",
            "o1,2",
            "d1,-2",
            "d1,x",
            "d1,9223372036854775808",
            "d1,2secret",
        ] {
            let err = parse_dead_cursor(Some(bad), 2).unwrap_err();
            assert!(matches!(err, StorageError::Config(_)), "{bad:?}");
            assert!(!err.to_string().contains("secret"));
        }
    }
}
