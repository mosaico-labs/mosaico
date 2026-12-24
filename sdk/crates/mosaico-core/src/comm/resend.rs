//! Sends again the calls that the server did not process because the connection was being closed.

use std::error::Error as StdError;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Poll, ready};

use arrow_flight::FlightData;
use futures::stream::{BoxStream, Fuse};
use futures::{Stream, StreamExt};
use tonic::{Response, Status};

use crate::error::{Error, Result};

/// One is not enough: the second attempt can still meet the connection that is being closed.
const RESENDS: usize = 3;

pub(crate) async fn resend<T, F>(mut send: impl FnMut() -> F) -> Result<T>
where
    F: Future<Output = std::result::Result<Response<T>, Status>>,
{
    let mut response = send().await;
    for _ in 0..RESENDS {
        if !response.as_ref().is_err_and(not_processed) {
            break;
        }
        response = send().await;
    }
    response
        .map(Response::into_inner)
        .map_err(Error::from_status)
}

fn not_processed(status: &Status) -> bool {
    std::iter::successors(StdError::source(status), |&error| error.source()).any(|error| {
        let refused = |error: &h2::Error| {
            error.is_go_away() && error.is_remote() && error.reason() == Some(h2::Reason::NO_ERROR)
        };
        error
            .downcast_ref::<hyper::Error>()
            .is_some_and(hyper::Error::is_canceled)
            || error.downcast_ref::<h2::Error>().is_some_and(refused)
    })
}

pub(crate) struct Upload(Arc<Mutex<Sending>>);

struct Sending {
    data: Fuse<BoxStream<'static, FlightData>>,
    first: Option<FlightData>,
    more_sent: bool,
    attempt: usize,
}

impl Upload {
    pub(crate) fn new(data: impl Stream<Item = FlightData> + Send + 'static) -> Self {
        Self(Arc::new(Mutex::new(Sending {
            data: data.boxed().fuse(),
            first: None,
            more_sent: false,
            attempt: 0,
        })))
    }

    pub(crate) fn body(&self) -> Option<impl Stream<Item = FlightData> + Send + 'static> {
        let mut sending = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if sending.more_sent {
            return None;
        }
        sending.attempt += 1;
        let attempt = sending.attempt;
        let mut resent = sending.first.clone();
        let shared = self.0.clone();
        Some(futures::stream::poll_fn(move |cx| {
            let mut sending = shared.lock().unwrap_or_else(PoisonError::into_inner);
            if sending.attempt != attempt {
                return Poll::Pending;
            }
            if resent.is_some() {
                return Poll::Ready(resent.take());
            }
            let next = ready!(sending.data.poll_next_unpin(cx));
            if sending.first.is_none() {
                sending.first.clone_from(&next);
            } else if next.is_some() {
                sending.more_sent = true;
            }
            Poll::Ready(next)
        }))
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    #[test]
    fn old_body_stops() {
        let messages = [1, 2].map(|id| FlightData::default().with_app_metadata(vec![id]));
        let upload = Upload::new(futures::stream::iter(messages.clone()));
        let mut old = upload.body().unwrap();
        assert_eq!(old.next().now_or_never().unwrap().unwrap(), messages[0]);
        let new = upload.body().unwrap();
        assert!(old.next().now_or_never().is_none());
        assert_eq!(new.collect::<Vec<_>>().now_or_never().unwrap(), messages);
        assert!(upload.body().is_none());
    }
}
