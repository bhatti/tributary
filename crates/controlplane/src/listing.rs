// SPDX-License-Identifier: AGPL-3.0-or-later
//! One implementation of a list page for every List method: the filter, the page token and the
//! scan that walks a collection from a cursor.
//!
//! Theory of operation. A page costs the page, never the collection: [`scan`] reads the names of
//! a collection from the cursor ([`Store::names_after`], ascending by name, which is the order an
//! object store lists in), shows each to the caller's `visit`, and stops after `size + 1` kept
//! items. A filter that keeps few items would have to read the collection, so a call examines at
//! most [`SCAN_CAP`] names: when the budget runs out the page is returned short (possibly empty)
//! with a token that continues after the last name examined, and a client follows tokens until
//! one is empty. Memory is one page and the cost of a call is bounded whatever the collection
//! holds. A page token is opaque: it holds the cursor and a fingerprint of the method and of every
//! request field except the paging ones, so it only continues the request that made it (another
//! filter, parent or order is refused, and a token cannot be edited into another tenant's data,
//! since the cursor is only a name inside the collection the request names). Tokens do not expire:
//! a cursor is a position, not a snapshot, so a page read later simply starts after that name.
//! Order is ascending by name (path order, see `Store::names_after`) because an object store lists
//! in no other order; reading a collection backwards would read all of it.
//!
//! Filters are the AIP-160 subset `field = "value"` joined by `AND` (a bare word is a value too);
//! `OR`, `NOT`, other operators and parentheses are refused, as is naming a field twice.

use std::future::Future;

use prost::Message;
use tonic::Status;
use tributary_proto::fleet::prv::{ListCursor, PageToken};

use crate::apierr::{internal, ApiError};
use crate::{sha256_hex, Store};

/// A page without a `page_size`.
pub(crate) const DEFAULT_PAGE: usize = 100;
/// The largest page.
pub(crate) const MAX_PAGE: usize = 1000;
/// The most names one call examines (at least a full page and its look-ahead).
pub(crate) const SCAN_CAP: usize = MAX_PAGE + 1;
/// The fewest names read from the store at a time when a filter drops most of them.
const CHUNK: usize = 64;

/// The page size of a request: its `page_size`, capped, or the default.
pub(crate) fn page_size(requested: i32) -> usize {
    match requested {
        n if n <= 0 => DEFAULT_PAGE,
        n => (n as usize).min(MAX_PAGE),
    }
}

/// A filter that does not follow the grammar, names a field the method cannot filter on, or names
/// a field twice.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BadFilter;

impl From<BadFilter> for ApiError {
    fn from(_: BadFilter) -> Self {
        ApiError::invalid("filter")
    }
}

/// The terms of a parsed filter, in the order written.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Terms(Vec<(String, String)>);

impl Terms {
    /// Parses `text`; `allowed` says which fields the method can filter on.
    pub(crate) fn parse(text: &str, allowed: impl Fn(&str) -> bool) -> Result<Self, BadFilter> {
        let mut terms: Vec<(String, String)> = Vec::new();
        let text = text.trim();
        if text.is_empty() {
            return Ok(Self(terms));
        }
        let mut rest = text;
        loop {
            let (field, after) = rest.split_once('=').ok_or(BadFilter)?;
            let (value, after) = value(after.trim_start())?;
            let field = field.trim();
            if field.is_empty() || !allowed(field) || terms.iter().any(|(f, _)| f == field) {
                return Err(BadFilter);
            }
            terms.push((field.to_owned(), value));
            let after = after.trim_start();
            if after.is_empty() {
                return Ok(Self(terms));
            }
            let (and, tail) = after.split_at(after.len().min(3));
            if !and.eq_ignore_ascii_case("and") || !tail.starts_with(char::is_whitespace) {
                return Err(BadFilter);
            }
            rest = tail;
        }
    }

    /// The value of `field`, if the filter names it.
    pub(crate) fn get(&self, field: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(f, _)| f == field)
            .map(|(_, v)| v.as_str())
    }

    /// Whether every term holds, `value_of` giving an item's value for a field (`None` when the
    /// item has none, which never matches).
    pub(crate) fn all(&self, value_of: impl Fn(&str) -> Option<String>) -> bool {
        self.0
            .iter()
            .all(|(f, v)| value_of(f).is_some_and(|actual| actual == *v))
    }
}

/// A quoted string or a bare word, and what follows it.
fn value(text: &str) -> Result<(String, &str), BadFilter> {
    if let Some(inner) = text.strip_prefix('"') {
        let (value, after) = inner.split_once('"').ok_or(BadFilter)?;
        return Ok((value.to_owned(), after));
    }
    let end = text.find(char::is_whitespace).unwrap_or(text.len());
    if end == 0 {
        return Err(BadFilter);
    }
    Ok((text[..end].to_owned(), &text[end..]))
}

/// A fingerprint of the method and the request fields a page token must agree with.
pub(crate) fn query_hash(parts: &[&str]) -> String {
    sha256_hex(parts.join("\u{1f}").as_bytes())[..16].to_owned()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.is_ascii() {
        return None;
    }
    (0..text.len() / 2)
        .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok())
        .collect()
}

/// A page token for `cursor`, valid for the request fingerprinted by `hash`.
pub(crate) fn seal<M: Message>(hash: &str, cursor: &M) -> String {
    hex(&PageToken {
        query_hash: hash.to_owned(),
        cursor: cursor.encode_to_vec().into(),
    }
    .encode_to_vec())
}

/// The cursor in `token` if it was made for the request fingerprinted by `hash`.
pub(crate) fn open<M: Message + Default>(hash: &str, token: &str) -> Result<M, ApiError> {
    unhex(token)
        .and_then(|b| PageToken::decode(b.as_slice()).ok())
        .filter(|t| t.query_hash == hash)
        .and_then(|t| M::decode(t.cursor).ok())
        .ok_or_else(|| ApiError::invalid("page_token"))
}

/// What a List method asked for, checked: the page size and where to start.
pub(crate) struct Query {
    hash: String,
    size: usize,
    after: String,
}

impl Query {
    /// `fingerprint` is the method name and every request field except `page_size` and
    /// `page_token`; a non-empty `page_token` must have been made for the same fingerprint.
    pub(crate) fn new(
        fingerprint: &[&str],
        page_size: i32,
        page_token: &str,
    ) -> Result<Self, ApiError> {
        let hash = query_hash(fingerprint);
        let after = if page_token.is_empty() {
            String::new()
        } else {
            open::<ListCursor>(&hash, page_token)?.after
        };
        Ok(Self {
            hash,
            size: self::page_size(page_size),
            after,
        })
    }
}

/// One page of kept items and the token for the next, empty on the last page.
pub(crate) struct Paged<T> {
    pub(crate) items: Vec<T>,
    pub(crate) next_page_token: String,
}

/// One page of the collection under `prefix`: `visit` is shown each name from the cursor on and
/// returns the item to list (`None` drops it: a filter, or a name that vanished meanwhile).
pub(crate) async fn scan<T, F>(
    store: &Store,
    prefix: &str,
    query: &Query,
    mut visit: impl FnMut(String) -> F,
) -> Result<Paged<T>, Status>
where
    F: Future<Output = Result<Option<T>, Status>>,
{
    let mut kept: Vec<(String, T)> = Vec::new();
    let mut cursor = query.after.clone();
    let mut examined = 0;
    let token = |after: &str| {
        seal(
            &query.hash,
            &ListCursor {
                after: after.to_owned(),
            },
        )
    };
    loop {
        let budget = SCAN_CAP - examined;
        if budget == 0 {
            let items = kept.into_iter().map(|(_, item)| item).collect();
            return Ok(Paged {
                items,
                next_page_token: token(&cursor),
            });
        }
        let want = (query.size + 1 - kept.len()).max(CHUNK).min(budget);
        let names = store
            .names_after(prefix, &cursor, want)
            .await
            .map_err(internal)?;
        let last_chunk = names.len() < want;
        for name in names {
            examined += 1;
            cursor.clone_from(&name);
            if let Some(item) = visit(name.clone()).await? {
                kept.push((name, item));
                if kept.len() > query.size {
                    kept.truncate(query.size);
                    let after = kept.last().map(|(n, _)| n.clone()).unwrap_or_default();
                    let items = kept.into_iter().map(|(_, item)| item).collect();
                    return Ok(Paged {
                        items,
                        next_page_token: token(&after),
                    });
                }
            }
        }
        if last_chunk {
            let items = kept.into_iter().map(|(_, item)| item).collect();
            return Ok(Paged {
                items,
                next_page_token: String::new(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn any(_: &str) -> bool {
        true
    }

    #[test]
    fn filters_parse_the_documented_terms_and_refuse_the_rest() {
        let t = Terms::parse(r#"group = "a b" and node=n1 AND kind = DROPPED"#, any).unwrap();
        assert_eq!(t.get("group"), Some("a b"));
        assert_eq!(t.get("node"), Some("n1"));
        assert_eq!(t.get("kind"), Some("DROPPED"));
        assert_eq!(t.get("other"), None);
        assert_eq!(Terms::parse("  ", any).unwrap(), Terms::default());
        for bad in [
            "group",
            "group = ",
            r#"group = "open"#,
            "group = a OR node = b",
            "group = a AND group = b",
            "group = a AND",
            "group = a ANDnode = b",
            "= a",
        ] {
            assert!(Terms::parse(bad, any).is_err(), "{bad}");
        }
        assert!(Terms::parse("color = red", |f| f == "group").is_err());
    }

    #[test]
    fn a_token_only_opens_for_the_request_that_made_it() {
        let hash = query_hash(&["ListNodes", "tenants/a", "revoked = true"]);
        let other = query_hash(&["ListNodes", "tenants/a", "revoked = false"]);
        let token = seal(
            &hash,
            &ListCursor {
                after: "n42".into(),
            },
        );
        assert_eq!(open::<ListCursor>(&hash, &token).unwrap().after, "n42");
        assert_eq!(
            open::<ListCursor>(&other, &token),
            Err(ApiError::invalid("page_token"))
        );
        for junk in ["zz", "0", "", "00ff"] {
            assert!(open::<ListCursor>(&hash, junk).is_err(), "{junk:?}");
        }
    }

    #[test]
    fn the_page_size_is_capped_and_defaults() {
        assert_eq!(page_size(0), DEFAULT_PAGE);
        assert_eq!(page_size(-5), DEFAULT_PAGE);
        assert_eq!(page_size(7), 7);
        assert_eq!(page_size(1000), MAX_PAGE);
        assert_eq!(page_size(i32::MAX), MAX_PAGE);
    }
}
