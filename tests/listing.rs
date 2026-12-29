//! A listing is whole or it is an error, at any size.
//!
//! Callers delete what a listing does not name, so a short `Ok` is data loss.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::{TestNats, proxy::CutProxy};
use slipstream::{Connection, KvStore, KvUpdate, NatsConnection, StoreConfig};
use tokio::sync::mpsc;

mod common;

const BUCKET: &str = "listing";

/// A store over a client with the default subscription capacity.
async fn open(url: &str, max_reconnects: Option<usize>) -> (NatsConnection, Arc<dyn KvStore>) {
    let client = async_nats::ConnectOptions::new()
        .max_reconnects(max_reconnects)
        .connect(url)
        .await
        .expect("connect");
    let conn = NatsConnection::from_client(client);
    let store = conn
        .store_with_config(StoreConfig {
            name: BUCKET.to_string(),
            ..Default::default()
        })
        .await
        .expect("store");
    (conn, store)
}

fn key(i: usize) -> String {
    format!("k{i:07}")
}

/// Put keys `0..n`, published without per-message acks, and wait for the server
/// to hold them all.
async fn seed(url: &str, n: usize) {
    let client = async_nats::connect(url).await.expect("connect");
    for i in 0..n {
        client
            .publish(format!("$KV.{BUCKET}.{}", key(i)), "v".into())
            .await
            .expect("publish");
    }
    client.flush().await.expect("flush");
    let js = async_nats::jetstream::new(client);
    for _ in 0..600 {
        let stream = js.get_stream(format!("KV_{BUCKET}")).await.expect("stream");
        if stream.cached_info().state.messages == n as u64 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("seeding {n} keys never finished");
}

async fn consumers(url: &str) -> usize {
    let js = async_nats::jetstream::new(async_nats::connect(url).await.expect("connect"));
    let stream = js.get_stream(format!("KV_{BUCKET}")).await.expect("stream");
    stream.cached_info().state.consumer_count
}

#[tokio::test(flavor = "multi_thread")]
async fn two_hundred_thousand_keys_are_listed_whole() {
    const N: usize = 200_000;
    let nats = TestNats::start().await;
    let (_conn, store) = open(&nats.url, None).await;
    seed(&nats.url, N).await;
    let reader = store.reader();

    // A consumer that is busy for a moment (a `keys()` caller on a loaded
    // machine): everything a push consumer sends meanwhile has to fit in the
    // client's subscription.
    let mut streamed = HashSet::new();
    reader
        .for_each_key("", &mut |k| {
            if streamed.is_empty() {
                std::thread::sleep(Duration::from_secs(3));
            }
            streamed.insert(k);
        })
        .await
        .expect("for_each_key");
    assert_eq!(streamed.len(), N);

    let keys = reader.keys("").await.expect("keys");
    assert_eq!(keys.len(), N);
    assert_eq!(keys.iter().collect::<HashSet<_>>().len(), N);

    let entries = reader.scan("").await.expect("scan");
    assert_eq!(entries.len(), N);
    assert!(
        entries
            .iter()
            .all(|e| e.value == b"v" && e.version.as_u64().is_some_and(|v| v > 0))
    );

    assert_eq!(consumers(&nats.url).await, 0, "a listing left its consumer");

    // The watch replay (catch-up) is complete at the default capacity too.
    let watcher = store.watcher().expect("watcher");
    let (tx, mut rx) = mpsc::channel(1024);
    let watch = tokio::spawn(async move { watcher.watch_all(tx).await });
    let mut seen = HashSet::with_capacity(N);
    while seen.len() < N {
        let update = tokio::time::timeout(Duration::from_secs(60), rx.recv())
            .await
            .expect("watch replay stalled")
            .expect("watch ended");
        if seen.is_empty() {
            // Overflow the subscription: the ordered consumer must start over
            // from the gap, not skip it.
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        if let KvUpdate::Put(e) = update {
            seen.insert(e.key);
        }
    }
    watch.abort();
}

/// Writes made while a listing runs neither drop a live key from it nor show a
/// key twice. With history 1 an overwritten key leaves its old position, so
/// counting to the initial number of keys stops before its new one.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_overwritten_during_a_listing_is_still_listed() {
    const N: usize = 60_000;
    const CHURN: usize = 100;
    let nats = TestNats::start().await;
    let (_conn, store) = open(&nats.url, None).await;
    seed(&nats.url, N).await;

    // Run from the listing's first delivery, while the rest is still to come.
    let url = nats.url.clone();
    let churn = move || {
        std::thread::spawn(move || {
            tokio::runtime::Runtime::new()
                .expect("runtime")
                .block_on(async {
                    let (_conn, store) = open(&url, None).await;
                    let writer = store.writer().expect("writer");
                    // New keys first: they are what made the old count add up.
                    for i in N..N + CHURN {
                        writer.put(&key(i), b"new").await.expect("put");
                    }
                    for i in N - CHURN..N {
                        writer.put(&key(i), b"v2").await.expect("overwrite");
                    }
                    writer
                        .delete(&key(N - CHURN - 1))
                        .await
                        .expect("delete a key not yet listed");
                });
        })
        .join()
        .expect("churn");
    };

    let reader = store.reader();
    let mut listed = HashSet::new();
    let mut churn = Some(churn);
    reader
        .for_each_key("", &mut |k| {
            if let Some(churn) = churn.take() {
                churn();
            }
            listed.insert(k);
        })
        .await
        .expect("for_each_key");
    let missing = (0..N + CHURN)
        .filter(|i| *i != N - CHURN - 1 && !listed.contains(&key(*i)))
        .count();
    assert_eq!(missing, 0, "live keys missing from the listing");

    let entries = reader.scan("").await.expect("scan");
    assert_eq!(entries.len(), N + CHURN - 1);
}

/// The connection is cut part way through, and the client gives up on it: the
/// subscription closes with most of the bucket still to come.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_connection_is_an_error_not_a_short_listing() {
    const N: usize = 50_000;
    let nats = TestNats::start().await;
    let (_conn, _store) = open(&nats.url, None).await;
    seed(&nats.url, N).await;

    for scan in [false, true] {
        let proxy = CutProxy::start(&nats.url).await;
        let (_conn, store) = open(&proxy.url, Some(1)).await;
        proxy.cut_after(1024 * 1024);
        let reader = store.reader();
        let got = if scan {
            reader.scan("").await.map(|e| e.len())
        } else {
            reader.keys("").await.map(|k| k.len())
        };
        assert!(proxy.was_cut(), "the listing never reached the cut");
        assert!(got.is_err(), "a cut listing returned {got:?} of {N} keys");
    }
}

/// The connection drops once and comes back: the listing is whole or it fails.
#[tokio::test(flavor = "multi_thread")]
async fn a_reconnect_mid_listing_is_whole_or_an_error() {
    const N: usize = 50_000;
    let nats = TestNats::start().await;
    let (_conn, _store) = open(&nats.url, None).await;
    seed(&nats.url, N).await;

    let proxy = CutProxy::start(&nats.url).await;
    let (_conn, store) = open(&proxy.url, None).await;
    proxy.drop_once_after(1024 * 1024);
    let got = store.reader().keys("").await.map(|k| k.len());
    assert!(proxy.was_cut(), "the listing never reached the cut");
    assert!(
        matches!(got, Err(_) | Ok(N)),
        "a short listing returned as whole: {got:?}"
    );
}

/// A watch cut part way through its initial replay ends with an error.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_watch_is_an_error() {
    const N: usize = 50_000;
    let nats = TestNats::start().await;
    let (_conn, _store) = open(&nats.url, None).await;
    seed(&nats.url, N).await;

    let proxy = CutProxy::start(&nats.url).await;
    let (_conn, store) = open(&proxy.url, Some(1)).await;
    let watcher = store.watcher().expect("watcher");
    let (tx, mut rx) = mpsc::channel(1024);
    let delivered = Arc::new(AtomicUsize::new(0));
    let count = delivered.clone();
    let drain = tokio::spawn(async move {
        while rx.recv().await.is_some() {
            count.fetch_add(1, Ordering::Relaxed);
        }
    });
    proxy.cut_after(1024 * 1024);
    let ended = tokio::time::timeout(Duration::from_secs(60), watcher.watch_all(tx))
        .await
        .expect("the watch never ended");
    drain.await.expect("drain");
    assert!(
        ended.is_err(),
        "a cut watch ended with {ended:?} after {} of {N}",
        delivered.load(Ordering::Relaxed)
    );
}
