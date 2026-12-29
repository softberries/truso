//! A listing, read page by page.

use std::fmt;
use std::vec;

use futures_util::Stream;
use futures_util::stream::unfold;
use serde::de::DeserializeOwned;

use crate::client::{Client, PageOptions};
use crate::core::{Listing, page_request, parse_page};
use crate::error::Error;
use crate::models::{DeadLetter, DeadLetterPage, Output, OutputPage, Record, RecordPage};

/// One page of a listing. Its `Debug` shows `more` only.
#[derive(Clone, PartialEq, Eq)]
pub struct Page<T> {
    /// What the page holds.
    pub items: Vec<T>,
    /// The cursor to read on from.
    pub next: String,
    /// Whether there may be more to read now. A page may be short of its
    /// limit, or empty, and there still be more.
    pub more: bool,
}

impl<T> fmt::Debug for Page<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Page")
            .field("more", &self.more)
            .finish_non_exhaustive()
    }
}

/// Makes a [`Page`] of each page of the wire.
macro_rules! pages {
    ($($wire:ident of $item:ident),+) => {
        $(
            impl From<$wire> for Page<$item> {
                fn from(page: $wire) -> Self {
                    Self {
                        items: page.items,
                        next: page.next,
                        more: page.more,
                    }
                }
            }
        )+
    };
}

pages!(OutputPage of Output, RecordPage of Record, DeadLetterPage of DeadLetter);

/// Which listing, with the id it is of.
pub(crate) enum Of {
    Outputs(String),
    Journal(String),
    Dead,
}

/// Reads an answer as a page of `T`.
type Parse<T> = fn(u16, Option<&str>, &[u8]) -> Result<Page<T>, Error>;

fn parse<W, T>(status: u16, retry_after: Option<&str>, body: &[u8]) -> Result<Page<T>, Error>
where
    W: DeserializeOwned + Into<Page<T>>,
{
    parse_page::<W>(status, retry_after, body).map(Into::into)
}

/// The pages of a listing, or with [`Pager::into_stream`] its items, read
/// until there is no more for now. Nothing is asked of the gateway before the
/// first is. Its `Debug` shows no id and no cursor.
#[must_use = "nothing is read unless a page is asked for"]
pub struct Pager<T> {
    client: Client,
    of: Of,
    agent_type: String,
    limit: Option<u32>,
    cursor: Option<String>,
    done: bool,
    parse: Parse<T>,
}

impl<T> Pager<T> {
    /// One whose pages are read as `W`.
    pub(crate) fn new<W>(client: Client, of: Of, agent_type: &str, options: PageOptions) -> Self
    where
        W: DeserializeOwned + Into<Page<T>>,
    {
        Self {
            client,
            of,
            agent_type: agent_type.to_owned(),
            limit: options.limit,
            cursor: options.cursor,
            done: false,
            parse: parse::<W, T>,
        }
    }

    /// The next page, or `None` once a page has said that there is no more.
    /// After an error, or if the future is dropped, the same page is asked for
    /// again.
    pub async fn next_page(&mut self) -> Result<Option<Page<T>>, Error> {
        if self.done {
            return Ok(None);
        }
        let listing = match &self.of {
            Of::Outputs(id) => Listing::Outputs(id),
            Of::Journal(id) => Listing::Journal(id),
            Of::Dead => Listing::Dead,
        };
        let request = page_request(
            listing,
            &self.agent_type,
            self.cursor.as_deref(),
            self.limit,
            self.client.options(),
        )?;
        let parse = self.parse;
        let page = self
            .client
            .call(&request, |answer, _| {
                parse(answer.status, answer.retry_after.as_deref(), &answer.body)
            })
            .await?;
        self.cursor = Some(page.next.clone());
        self.done = !page.more;
        Ok(Some(page))
    }

    /// Where to read on from: the `next` of the last page read, and before the
    /// first one the cursor the pager was made with. It stays valid: a new
    /// pager made with it reads what came later.
    ///
    /// It is past every item of that page, whether or not they were all taken
    /// from [`Self::into_stream`].
    pub fn cursor(&self) -> Option<&str> {
        self.cursor.as_deref()
    }

    /// The items of the pages that are left, one by one. The stream ends after
    /// an error.
    pub fn into_stream(self) -> impl Stream<Item = Result<T, Error>> + Send + Unpin
    where
        T: Send + 'static,
    {
        let start = Some((self, Vec::new().into_iter()));
        Box::pin(unfold(
            start,
            |state: Option<(Self, vec::IntoIter<T>)>| async move {
                let (mut pager, mut items) = state?;
                loop {
                    if let Some(item) = items.next() {
                        return Some((Ok(item), Some((pager, items))));
                    }
                    match pager.next_page().await {
                        Ok(Some(page)) => items = page.items.into_iter(),
                        Ok(None) => return None,
                        Err(error) => return Some((Err(error), None)),
                    }
                }
            },
        ))
    }
}

impl<T> fmt::Debug for Pager<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pager")
            .field("limit", &self.limit)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}
