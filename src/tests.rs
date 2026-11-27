use std::{sync::Arc, time::Duration};

use tokio::task::JoinHandle;

use crate::{
    simulation::{KEY, MockUpstream, VALUE, next_arrival, run_batch, wait_for_waiters},
    singleflight::{FetchError, FetchResult, Singleflight},
};

fn spawn_request(
    service: Arc<Singleflight>,
    upstream: MockUpstream,
    key: &'static str,
) -> JoinHandle<FetchResult> {
    tokio::spawn(async move { service.fetch(key, upstream.load(key.to_owned())).await })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_hundred_same_key_requests_share_one_upstream_call() {
    assert_eq!(run_batch(100, false).await, 100);
    assert_eq!(run_batch(100, true).await, 1);
}

#[tokio::test]
async fn different_keys_can_both_start_before_either_finishes() {
    let (upstream, mut arrivals) = MockUpstream::new();
    let service = Arc::new(Singleflight::new(Duration::from_secs(10)));
    let a1 = spawn_request(service.clone(), upstream.clone(), "a");
    let a2 = spawn_request(service.clone(), upstream.clone(), "a");
    let b1 = spawn_request(service.clone(), upstream.clone(), "b");
    let b2 = spawn_request(service.clone(), upstream.clone(), "b");

    let first = next_arrival(&mut arrivals).await;
    let second = next_arrival(&mut arrivals).await;
    assert_ne!(first.key, second.key);
    wait_for_waiters(&service, "a", 2).await;
    wait_for_waiters(&service, "b", 2).await;
    for arrival in [first, second] {
        let value = Arc::from(arrival.key.as_str());
        arrival.respond(Ok(value));
    }
    for (request, expected) in [(a1, "a"), (a2, "a"), (b1, "b"), (b2, "b")] {
        assert_eq!(request.await.unwrap(), Ok(Arc::from(expected)));
    }
    assert_eq!(upstream.calls(), 2);
}

#[tokio::test]
async fn cancelling_first_caller_and_one_follower_keeps_the_flight_alive() {
    let (upstream, mut arrivals) = MockUpstream::new();
    let service = Arc::new(Singleflight::new(Duration::from_secs(10)));
    let first = spawn_request(service.clone(), upstream.clone(), KEY);
    let arrival = next_arrival(&mut arrivals).await;
    let follower = spawn_request(service.clone(), upstream.clone(), KEY);
    let survivor = spawn_request(service.clone(), upstream.clone(), KEY);
    wait_for_waiters(&service, KEY, 3).await;

    for request in [first, follower] {
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
    }
    arrival.respond(Ok(Arc::from(VALUE)));
    assert_eq!(survivor.await.unwrap(), Ok(Arc::from(VALUE)));
    assert_eq!(upstream.calls(), 1);
    assert_eq!(service.waiter_count(KEY), 0);
}

#[tokio::test]
async fn failure_is_shared_and_next_request_can_retry() {
    let (upstream, mut arrivals) = MockUpstream::new();
    let service = Arc::new(Singleflight::new(Duration::from_secs(10)));
    let first = spawn_request(service.clone(), upstream.clone(), KEY);
    let second = spawn_request(service.clone(), upstream.clone(), KEY);
    let arrival = next_arrival(&mut arrivals).await;
    wait_for_waiters(&service, KEY, 2).await;

    arrival.respond(Err(FetchError::UpstreamFailed));
    for request in [first, second] {
        assert_eq!(request.await.unwrap(), Err(FetchError::UpstreamFailed));
    }
    assert_eq!(upstream.calls(), 1);

    let retry = spawn_request(service.clone(), upstream.clone(), KEY);
    next_arrival(&mut arrivals)
        .await
        .respond(Ok(Arc::from(VALUE)));
    assert_eq!(retry.await.unwrap(), Ok(Arc::from(VALUE)));
    assert_eq!(upstream.calls(), 2);
}

#[tokio::test(start_paused = true)]
async fn timeout_clears_the_flight_and_next_request_can_retry() {
    let (upstream, mut arrivals) = MockUpstream::new();
    let limit = Duration::from_secs(1);
    let service = Arc::new(Singleflight::new(limit));
    let request = spawn_request(service.clone(), upstream.clone(), KEY);
    let held = next_arrival(&mut arrivals).await;
    assert_eq!(held.key, KEY);

    tokio::time::advance(limit).await;
    assert_eq!(request.await.unwrap(), Err(FetchError::Timeout));
    assert_eq!(service.waiter_count(KEY), 0);
    drop(held);

    let retry = spawn_request(service.clone(), upstream.clone(), KEY);
    next_arrival(&mut arrivals)
        .await
        .respond(Ok(Arc::from(VALUE)));
    assert_eq!(retry.await.unwrap(), Ok(Arc::from(VALUE)));
    assert_eq!(upstream.calls(), 2);
}

#[tokio::test]
async fn panicking_worker_releases_the_key() {
    let service = Singleflight::new(Duration::from_secs(10));
    let result = service
        .fetch(KEY, async { panic!("simulated upstream panic") })
        .await;
    assert_eq!(result, Err(FetchError::WorkerStopped));
    assert_eq!(service.waiter_count(KEY), 0);
    assert_eq!(
        service.fetch(KEY, async { Ok(Arc::from(VALUE)) }).await,
        Ok(Arc::from(VALUE))
    );
}
