use std::{
    collections::{HashMap, hash_map::Entry},
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{sync::oneshot, time::timeout};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FetchError {
    UpstreamFailed,
    Timeout,
    WorkerStopped,
}

pub(crate) type FetchResult = Result<Arc<str>, FetchError>;
type Waiters = Vec<oneshot::Sender<FetchResult>>;
type Inflight = Arc<Mutex<HashMap<String, Waiters>>>;

pub(crate) struct Singleflight {
    inflight: Inflight,
    upstream_timeout: Duration,
}

impl Singleflight {
    pub(crate) fn new(upstream_timeout: Duration) -> Self {
        Self {
            inflight: Inflight::default(),
            upstream_timeout,
        }
    }

    pub(crate) async fn fetch(
        &self,
        key: &str,
        upstream: impl Future<Output = FetchResult> + Send + 'static,
    ) -> FetchResult {
        let (sender, receiver) = oneshot::channel();
        if self.register(key, sender) {
            let mut flight = Flight {
                inflight: Arc::clone(&self.inflight),
                key: key.to_owned(),
                result: Err(FetchError::WorkerStopped),
            };
            let limit = self.upstream_timeout;
            tokio::spawn(async move {
                let result = timeout(limit, upstream)
                    .await
                    .unwrap_or(Err(FetchError::Timeout));
                flight.result = result;
                drop(flight);
            });
        }
        receiver.await.unwrap_or(Err(FetchError::WorkerStopped))
    }

    fn register(&self, key: &str, sender: oneshot::Sender<FetchResult>) -> bool {
        let mut inflight = self.inflight.lock().expect("inflight lock poisoned");
        match inflight.entry(key.to_owned()) {
            Entry::Vacant(entry) => {
                entry.insert(vec![sender]);
                true
            }
            Entry::Occupied(mut entry) => {
                entry.get_mut().push(sender);
                false
            }
        }
    }

    // The simulation uses this to check that every caller joined the batch.
    pub(crate) fn waiter_count(&self, key: &str) -> usize {
        self.inflight
            .lock()
            .expect("inflight lock poisoned")
            .get(key)
            .map_or(0, Vec::len)
    }
}

struct Flight {
    inflight: Inflight,
    key: String,
    result: FetchResult,
}

impl Drop for Flight {
    fn drop(&mut self) {
        let waiters = self
            .inflight
            .lock()
            .expect("inflight lock poisoned")
            .remove(&self.key)
            .unwrap_or_default();
        for waiter in waiters {
            let _ = waiter.send(self.result.clone());
        }
    }
}
