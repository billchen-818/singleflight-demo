use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::{
    sync::{Barrier, mpsc, oneshot},
    task::yield_now,
    time::timeout,
};

use crate::singleflight::{FetchError, FetchResult, Singleflight};

pub(crate) const KEY: &str = "product:42";
pub(crate) const VALUE: &str = "product-42";

#[derive(Clone)]
pub(crate) struct MockUpstream {
    arrivals: mpsc::UnboundedSender<Arrival>,
    calls: Arc<AtomicUsize>,
}

pub(crate) struct Arrival {
    pub(crate) key: String,
    reply: oneshot::Sender<FetchResult>,
}

impl Arrival {
    pub(crate) fn respond(self, result: FetchResult) {
        self.reply.send(result).expect("upstream no longer waiting");
    }
}

impl MockUpstream {
    pub(crate) fn new() -> (Self, mpsc::UnboundedReceiver<Arrival>) {
        let (arrivals, receiver) = mpsc::unbounded_channel();
        let upstream = Self {
            arrivals,
            calls: Arc::new(AtomicUsize::new(0)),
        };
        (upstream, receiver)
    }

    pub(crate) async fn load(self, key: String) -> FetchResult {
        let (reply, receiver) = oneshot::channel();
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.arrivals
            .send(Arrival { key, reply })
            .map_err(|_| FetchError::UpstreamFailed)?;
        receiver.await.unwrap_or(Err(FetchError::UpstreamFailed))
    }

    pub(crate) fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

pub(crate) async fn next_arrival(arrivals: &mut mpsc::UnboundedReceiver<Arrival>) -> Arrival {
    timeout(Duration::from_secs(5), arrivals.recv())
        .await
        .expect("upstream arrival timed out")
        .expect("upstream channel closed")
}

pub(crate) async fn wait_for_waiters(service: &Singleflight, key: &str, count: usize) {
    timeout(Duration::from_secs(5), async {
        while service.waiter_count(key) != count {
            yield_now().await;
        }
    })
    .await
    .expect("callers did not join the same flight");
}

pub(crate) async fn run_batch(request_count: usize, merge: bool) -> usize {
    let (upstream, mut arrivals) = MockUpstream::new();
    let service = Arc::new(Singleflight::new(Duration::from_secs(10)));
    let start = Arc::new(Barrier::new(request_count + 1));
    let mut requests = Vec::with_capacity(request_count);
    for _ in 0..request_count {
        let start = Arc::clone(&start);
        let service = Arc::clone(&service);
        let upstream = upstream.clone();
        requests.push(tokio::spawn(async move {
            start.wait().await;
            if merge {
                service.fetch(KEY, upstream.load(KEY.to_owned())).await
            } else {
                upstream.load(KEY.to_owned()).await
            }
        }));
    }
    timeout(Duration::from_secs(5), start.wait())
        .await
        .expect("request tasks did not reach the start barrier");

    let expected_calls = if merge { 1 } else { request_count };
    let mut pending = Vec::with_capacity(expected_calls);
    for _ in 0..expected_calls {
        let arrival = next_arrival(&mut arrivals).await;
        assert_eq!(arrival.key, KEY);
        pending.push(arrival);
    }
    if merge {
        wait_for_waiters(&service, KEY, request_count).await;
    }
    let value: Arc<str> = Arc::from(VALUE);
    for arrival in pending {
        arrival.respond(Ok(Arc::clone(&value)));
    }
    timeout(Duration::from_secs(5), async {
        for request in requests {
            assert_eq!(
                request.await.expect("request task panicked"),
                Ok(value.clone())
            );
        }
    })
    .await
    .expect("requests did not finish");

    assert_eq!(upstream.calls(), expected_calls);
    upstream.calls()
}
