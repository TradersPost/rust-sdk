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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use super::*;

    /// A list of `pages` pages of two items each; `calls` counts the requests.
    fn pager(pages: usize, calls: Arc<AtomicUsize>) -> Pager<usize> {
        Pager::new(0_usize, move |page| {
            let calls = calls.clone();

            async move {
                calls.fetch_add(1, Ordering::SeqCst);

                Ok((vec![page * 2, page * 2 + 1], (page + 1 < pages).then_some(page + 1)))
            }
        })
    }

    #[tokio::test]
    async fn a_page_is_fetched_only_when_the_last_one_is_used_up() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut items = pager(3, calls.clone());

        assert_eq!(calls.load(Ordering::SeqCst), 0, "nothing is fetched before the first item is asked for");
        assert_eq!(items.next().await.unwrap().unwrap(), 0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(items.next().await.unwrap().unwrap(), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1, "no prefetch of the next page while the page has items");
        assert_eq!(items.next().await.unwrap().unwrap(), 2);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        drop(items);
        assert_eq!(calls.load(Ordering::SeqCst), 2, "dropping it asks for nothing more");
    }

    #[tokio::test]
    async fn the_last_page_asks_for_no_more_and_an_error_ends_it_without_another_request() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut items = pager(1, calls.clone());
        while items.next().await.is_some() {}
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let failures = Arc::new(AtomicUsize::new(0));
        let seen = failures.clone();
        let mut failing = Pager::<usize>::new(0_usize, move |_| {
            let seen = seen.clone();

            async move {
                seen.fetch_add(1, Ordering::SeqCst);

                Err(Error::Config("down".to_owned()))
            }
        });

        assert!(failing.next().await.unwrap().is_err());
        assert!(failing.next().await.is_none());
        assert_eq!(failures.load(Ordering::SeqCst), 1, "a failed page is not asked for again");
    }
}
