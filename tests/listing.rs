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

const CHURN_N: usize = 60_000;
const CHURN: usize = 100;
/// Deleted before the listing reaches it.
const GONE_UNLISTED: usize = CHURN_N - CHURN - 1;
/// Overwritten, then deleted, after the listing has delivered them.
const REWRITTEN_LISTED: usize = 1;
const GONE_LISTED: usize = 2;

/// Writes made part way through a listing of keys `0..CHURN_N`: new keys,
/// overwrites of keys not yet delivered and of one already delivered, and a
/// delete of each.
async fn churn(url: &str) {
    let (_conn, store) = open(url, None).await;
    let writer = store.writer().expect("writer");
    // New keys first: they are what made counting to CHURN_N add up.
    for i in CHURN_N..CHURN_N + CHURN {
        writer.put(&key(i), b"new").await.expect("put");
    }
    for i in (CHURN_N - CHURN..CHURN_N).chain([REWRITTEN_LISTED]) {
        writer.put(&key(i), b"v2").await.expect("overwrite");
    }
    for i in [GONE_UNLISTED, GONE_LISTED] {
        writer.delete(&key(i)).await.expect("delete");
    }
}

/// Every key live after [`churn`] and its value, in key order.
fn after_churn() -> Vec<(String, &'static str)> {
    (0..CHURN_N + CHURN)
        .filter(|&i| i != GONE_UNLISTED && i != GONE_LISTED)
        .map(|i| {
            let value = match i {
                _ if i >= CHURN_N => "new",
                _ if i >= CHURN_N - CHURN || i == REWRITTEN_LISTED => "v2",
                _ => "v",
            };
            (key(i), value)
        })
        .collect()
}

/// Run `list` over a connection that pauses after about a megabyte, [`churn`]
/// the bucket while it is paused, and return what the listing made of it.
async fn list_across_churn<T: Send + 'static>(list: impl AsyncFnOnce(Arc<dyn KvStore>) -> T) -> T {
    let nats = TestNats::start().await;
    let (_conn, _store) = open(&nats.url, None).await;
    seed(&nats.url, CHURN_N).await;

    let proxy = CutProxy::start(&nats.url).await;
    let (_conn, store) = open(&proxy.url, None).await;
    proxy.hold_after(1024 * 1024);
    let (got, ()) = tokio::join!(list(store), async {
        proxy.held().await;
        churn(&nats.url).await;
        proxy.release();
    });
    got
}

/// `keys()` is each live key once: no key lost to an overwrite, none listed
/// twice, none deleted on the way.
#[tokio::test(flavor = "multi_thread")]
async fn keys_across_writes_are_each_live_key_once() {
    let mut keys =
        list_across_churn(async |store| store.reader().keys("").await.expect("keys")).await;
    keys.sort();
    let want: Vec<String> = after_churn().into_iter().map(|(k, _)| k).collect();
    assert!(
        keys == want,
        "{} keys listed, {} live; wrongly listed {:?}",
        keys.len(),
        want.len(),
        keys.iter()
            .filter(|k| want.binary_search(k).is_err())
            .collect::<Vec<_>>()
    );
}

/// `scan()` is each live key once, with its latest value.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_across_writes_is_each_live_key_once_with_its_latest_value() {
    let mut entries =
        list_across_churn(async |store| store.reader().scan("").await.expect("scan")).await;
    entries.sort_by(|a, b| a.key.cmp(&b.key));
    let got: Vec<(String, &[u8])> = entries
        .iter()
        .map(|e| (e.key.clone(), e.value.as_slice()))
        .collect();
    let want = after_churn();
    assert_eq!(got.len(), want.len(), "entries against live keys");
    assert!(
        got.iter()
            .zip(&want)
            .all(|(g, w)| g.0 == w.0 && g.1 == w.1.as_bytes()),
        "a listed key or value is not the bucket's"
    );
}

/// `for_each_key` streams, so it cannot take a key back, but it never misses a
/// key live throughout. With history 1 an overwritten key leaves its old
/// position, so counting to the initial number of keys stops before its new one.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_overwritten_during_a_listing_is_still_listed() {
    let nats = TestNats::start().await;
    let (_conn, store) = open(&nats.url, None).await;
    seed(&nats.url, CHURN_N).await;

    // Run from the listing's first delivery, while the rest is still to come.
    let url = nats.url.clone();
    let mut pending = Some(move || {
        std::thread::spawn(move || {
            tokio::runtime::Runtime::new()
                .expect("runtime")
                .block_on(churn(&url));
        })
        .join()
        .expect("churn");
    });

    let mut listed = HashSet::new();
    store
        .reader()
        .for_each_key("", &mut |k| {
            if let Some(churn) = pending.take() {
                churn();
            }
            listed.insert(k);
        })
        .await
        .expect("for_each_key");
    let missing = after_churn()
        .iter()
        .filter(|(k, _)| !listed.contains(k))
        .count();
    assert_eq!(missing, 0, "live keys missing from the listing");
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

/// The connection drops once part way through and the client reconnects. What
/// was in flight is gone, so that listing fails; it never comes back short. The
/// next one, over the reconnected client, is whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_reconnect_mid_listing_is_an_error_and_the_next_listing_is_whole() {
    const N: usize = 50_000;
    let nats = TestNats::start().await;
    let (_conn, _store) = open(&nats.url, None).await;
    seed(&nats.url, N).await;

    let proxy = CutProxy::start(&nats.url).await;
    let (_conn, store) = open(&proxy.url, None).await;
    proxy.drop_once_after(1024 * 1024);
    let reader = store.reader();
    let got = reader.keys("").await.map(|k| k.len());
    assert!(proxy.was_cut(), "the listing never reached the cut");
    eprintln!("the listing across the reconnect: {got:?}");
    assert!(
        got.is_err(),
        "a listing across a reconnect returned {got:?}"
    );
    assert_eq!(
        reader.keys("").await.expect("keys after reconnect").len(),
        N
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
