//! The items of every page of a list, as a `futures::Stream` that owns what it needs.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::stream::{self, BoxStream};
use futures_util::{Stream, StreamExt};

use crate::Error;

/// The items of every page of a list, from `paginate()`. A `futures::Stream` of `Result<Item, Error>`: use `StreamExt` (`take`,
/// `try_collect`, `map`...), or the `next()` of the pager itself. It owns the client it needs, so it can be returned and moved to
/// another task. A page is fetched only when the last one is used up, and an error ends the stream.
pub struct Pager<T> {
    inner: BoxStream<'static, Result<T, Error>>,
}

impl<T: Send + 'static> Pager<T> {
    /// `step` fetches the page of its state and answers the items and the state of the next page, if there is one.
    pub(crate) fn new<S, F, Fut>(first: S, step: F) -> Self
    where
        S: Send + 'static,
        F: Fn(S) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(Vec<T>, Option<S>), Error>> + Send + 'static,
    {
        let pages = stream::unfold(Some(first), move |state| {
            let fetching = state.map(&step);

            async move {
                match fetching?.await {
                    Ok((items, next)) => Some((Ok(items), next)),
                    Err(error) => Some((Err(error), None)),
                }
            }
        });
        let items = pages.flat_map(|page| {
            stream::iter(match page {
                Ok(items) => items.into_iter().map(Ok).collect::<Vec<_>>(),
                Err(error) => vec![Err(error)],
            })
        });

        Pager { inner: items.boxed() }
    }
}

impl<T> Pager<T> {
    /// The next item, or `None` at the end.
    pub async fn next(&mut self) -> Option<Result<T, Error>> {
        StreamExt::next(&mut self.inner).await
    }
}

impl<T> Stream for Pager<T> {
    type Item = Result<T, Error>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.poll_next_unpin(context)
    }
}

impl<T> std::fmt::Debug for Pager<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pager").finish_non_exhaustive()
    }
}
