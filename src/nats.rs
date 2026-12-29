use async_nats::jetstream::kv::Store;
use async_trait::async_trait;
use futures::StreamExt;
use std::collections::HashMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::sync::{RwLock, mpsc::Sender};
use tracing::{debug, error, info, warn};

use crate::health::LogRange;
use crate::kv::{
    KvEntry, KvError, KvPurge, KvReader, KvUpdate, KvWatcher, KvWriter, Retention, VersionToken,
    WatchCursor,
};
use crate::stores::{Connection, ConnectionCapabilities, DiscardPolicy, KvStore, StoreConfig};

/// Default per-operation timeout for NATS KV ops. async-nats's request/response
/// futures don't fail in-flight requests when the underlying TCP connection
/// goes half-dead (CLOSE_WAIT) — they just await forever. Without a timeout
/// here, ANY hung NATS connection translates into a tokio runtime deadlock as
/// soon as enough callers queue behind the dead connection. 30s is generous
/// for legitimate slow ops (cold JetStream stream sync, leader election under
/// load) and short enough that a dead connection recovers within reasonable
/// human-debug latency.
const KV_OP_TIMEOUT: Duration = Duration::from_secs(30);

/// Server-side inactivity reaper for the ephemeral consumers `scan()`/`keys()`
/// create. Our code deletes each consumer explicitly when the drain finishes,
/// but that delete is best-effort: on a half-dead (CLOSE_WAIT) connection it
/// times out, orphaning the consumer server-side where it counts against the
/// per-stream consumer limit. Setting `inactive_threshold` makes JetStream reap
/// any consumer that sees no activity for this long, so a failed explicit delete
/// self-heals instead of accumulating until the limit is hit. Comfortably longer
/// than [`KV_OP_TIMEOUT`] so it never reaps a legitimately slow in-flight drain
/// (each delivery resets the inactivity timer).
const CONSUMER_INACTIVE_THRESHOLD: Duration = Duration::from_secs(300);

/// Messages a `keys()`/`scan()` pull request asks for. No more than 1,024: a
/// customer's machine reaches NATS through Beyond's node-relay, which refuses a
/// larger pull, so every listing of theirs would fail.
const LIST_BATCH: usize = 1024;

/// Pull requests kept in flight, so a large listing does not wait a round trip
/// for every batch. What is in flight must stay below the client's subscription
/// capacity (65,536 by default): a client configured below it gets an error from
/// a large listing, never a partial one.
const LIST_WINDOW: u64 = 4;

/// Status replies in a row, with no message between them, before a listing gives
/// up. The requests in flight can each end with one.
const LIST_MAX_STATUSES: u64 = 4 * LIST_WINDOW;

/// Extra deliveries a listing accepts from writes made while it runs, before it
/// gives up with an error (the greater of this and the listing's initial size).
/// Without a bound, writes that outpace the drain would keep it running forever.
const LIST_MIN_CATCH_UP: u64 = 100_000;

/// Run a future under [`KV_OP_TIMEOUT`], returning [`KvError::Timeout`] if it
/// doesn't complete in time. Preserves the inner future's `Result` so callers
/// keep their existing error-mapping logic.
async fn timed<F, T>(fut: F) -> Result<T, KvError>
where
    F: std::future::Future<Output = T>,
{
    tokio::time::timeout(KV_OP_TIMEOUT, fut)
        .await
        .map_err(|_| KvError::Timeout)
}

/// Build NATS connect options (with auth applied) and resolve the URL to dial.
///
/// Split out from [`nats_connect`] so the connection lifecycle can attach an
/// event callback (for health tracking) to the *same* options before dialing,
/// without duplicating the auth-priority logic. Returns the options plus the URL
/// to connect to (which may differ from `url` when credentials are stripped out
/// of a `user:pass@host` URL).
///
/// Auth priority (first match wins):
/// 1. Inline credentials (base64-encoded .creds content)
/// 2. Credentials file (if provided)
/// 3. URL-embedded credentials (user:pass@host)
/// 4. No authentication
async fn build_connect_options(
    url: &str,
    creds: Option<&str>,
    creds_file: Option<&str>,
) -> Result<(async_nats::ConnectOptions, String), async_nats::ConnectError> {
    // Priority 1: Inline credentials (base64-encoded)
    if let Some(encoded) = creds {
        use base64::Engine;
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        let content = String::from_utf8(decoded)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        return Ok((
            async_nats::ConnectOptions::with_credentials(&content)?,
            url.to_string(),
        ));
    }

    // Priority 2: Credentials file
    if let Some(path) = creds_file {
        return Ok((
            async_nats::ConnectOptions::with_credentials_file(path).await?,
            url.to_string(),
        ));
    }

    // Priority 3: URL-embedded credentials
    if let Ok(parsed) = url::Url::parse(url)
        && !parsed.username().is_empty()
    {
        let user = parsed.username().to_string();
        let pass = parsed.password().unwrap_or("").to_string();
        // Rebuild URL without credentials. If the scheme doesn't support
        // userinfo, these calls fail and the credentials would remain embedded
        // in the URL we later log — warn loudly rather than silently leak them.
        let mut clean_url = parsed.clone();
        if clean_url.set_username("").is_err() || clean_url.set_password(None).is_err() {
            warn!("could not strip credentials from NATS URL; they may appear in logs");
        }
        return Ok((
            async_nats::ConnectOptions::with_user_and_password(user, pass),
            clean_url.as_str().to_string(),
        ));
    }

    // Priority 4: No authentication
    Ok((async_nats::ConnectOptions::new(), url.to_string()))
}

/// Connect to NATS with various authentication methods.
///
/// Supports the auth-priority order documented on `build_connect_options`.
/// This is the standalone helper; the [`Connection`] impl builds options the
/// same way but also installs a health-tracking event callback.
pub async fn nats_connect(
    url: &str,
    creds: Option<&str>,
    creds_file: Option<&str>,
) -> Result<async_nats::Client, async_nats::ConnectError> {
    let (opts, dial_url) = build_connect_options(url, creds, creds_file).await?;
    opts.connect(dial_url).await
}

/// Render an untrusted server payload for logging: borrowed as-is when valid
/// UTF-8, lowercase hex otherwise. `from_utf8_lossy` would mash every invalid
/// byte into U+FFFD — exactly the bytes an incident needs to see — so the
/// fallback preserves them losslessly instead.
fn payload_for_log(payload: &[u8]) -> std::borrow::Cow<'_, str> {
    match std::str::from_utf8(payload) {
        Ok(s) => std::borrow::Cow::Borrowed(s),
        Err(_) => std::borrow::Cow::Owned(format!("0x{}", crate::artifact::hex_encode(payload))),
    }
}

/// Configuration for NATS connection.
///
/// `Debug` is hand-written, not derived: `creds` holds decoded credential
/// material and `creds_file` a filesystem path to secrets. A derived `Debug`
/// would print both verbatim the moment anyone `{:?}`-formats the config (a
/// `tracing` span, an error context, a test dump), leaking credentials into
/// logs. The redacting impl below keeps that from being one careless format
/// string away.
#[derive(Clone)]
pub struct NatsConnectionConfig {
    pub url: String,
    /// Base64-encoded .creds file content (for ECS / containerized environments).
    pub creds: Option<String>,
    /// Path to .creds file on disk (for bare-metal / local development).
    pub creds_file: Option<String>,
}

impl std::fmt::Debug for NatsConnectionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsConnectionConfig")
            .field("url", &self.url)
            // Presence, never content: enough to debug "are creds set?" without
            // ever rendering the secret itself. The same applies to `creds_file`:
            // a path like `/run/secrets/prod.creds` leaks the secrets layout into
            // logs/traces, so redact it to presence too.
            .field("creds", &self.creds.as_ref().map(|_| "[redacted]"))
            .field(
                "creds_file",
                &self.creds_file.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

/// Create a KV bucket using raw JetStream API (bypasses async-nats response parsing issues).
///
/// Synadia Cloud returns responses that `async_nats` can't parse. This function
/// uses the raw JetStream API directly, bypassing the client's response deserialization.
///
/// `pub(crate)`: this is an internal Synadia Cloud workaround invoked by
/// `get_or_create_bucket`, not a stable entry point. Exposing it would pin a
/// vendor quirk into the crate's semver surface.
pub(crate) async fn create_kv_bucket_raw(
    client: &async_nats::Client,
    bucket: &str,
    max_bytes: i64,
    history: i64,
    max_age_nanos: i64,
    discard: DiscardPolicy,
    num_replicas: usize,
) -> Result<(), KvError> {
    let stream_name = format!("KV_{}", bucket);
    let subject = format!("$KV.{}.>", bucket);

    // JetStream stream config for KV bucket
    let config = serde_json::json!({
        "name": stream_name,
        "subjects": [subject],
        "max_msgs_per_subject": history,
        "max_bytes": max_bytes,
        "max_age": max_age_nanos,
        "storage": "file",
        "allow_rollup_hdrs": true,
        "deny_delete": false,
        "deny_purge": false,
        "allow_direct": true,
        "discard": discard.as_nats(),
        "num_replicas": num_replicas,
        "retention": "limits"
    });

    let payload = serde_json::to_vec(&config)
        .map_err(|e| KvError::ConnectionFailed(format!("failed to serialize config: {}", e)))?;

    let response = client
        .request(
            format!("$JS.API.STREAM.CREATE.{}", stream_name),
            payload.into(),
        )
        .await
        .map_err(|e| KvError::ConnectionFailed(format!("failed to send create request: {}", e)))?;

    debug!(bucket, response = %payload_for_log(&response.payload), "raw JetStream response");

    match classify_raw_create_response(&response.payload) {
        RawCreateOutcome::AlreadyExists => {
            info!(bucket, "bucket already exists");
            Ok(())
        }
        RawCreateOutcome::StreamLimit => {
            info!(bucket, "stream limit reached, bucket may already exist");
            Ok(())
        }
        RawCreateOutcome::Created => {
            info!(bucket, "bucket created successfully via raw API");
            Ok(())
        }
        RawCreateOutcome::Failed { code, description } => Err(KvError::ConnectionFailed(format!(
            "JetStream error {}: {}",
            code, description
        ))),
    }
}

/// Classification of a raw `$JS.API.STREAM.CREATE` response payload.
///
/// Separated from the I/O in [`create_kv_bucket_raw`] so the Synadia Cloud
/// error-code logic — the reason this raw path exists — is unit-testable
/// without a live NATS server.
#[derive(Debug, PartialEq, Eq)]
enum RawCreateOutcome {
    /// No error in the response: the bucket was created.
    Created,
    /// `10058` — stream name already in use; the bucket exists. Non-fatal.
    AlreadyExists,
    /// `400` "maximum number of streams"; Synadia Cloud returns this at the
    /// stream limit even when the bucket already exists. Non-fatal.
    StreamLimit,
    /// Any other JetStream error — fatal.
    Failed { code: i64, description: String },
}

fn classify_raw_create_response(payload: &[u8]) -> RawCreateOutcome {
    // Unparseable payloads are treated as success: the caller re-verifies the
    // bucket with a follow-up `get_key_value`, so a garbled body here does not
    // mask a real failure. Warn so the fallback assumption is auditable — if the
    // re-verify step is ever refactored away, this log is the breadcrumb.
    //
    // INVARIANT: this `Created`-on-garbage path is only sound because every
    // caller re-verifies the bucket exists after `create_kv_bucket_raw` returns
    // Ok. The sole caller — `get_or_create_bucket` — does so via the
    // `timed(js.get_key_value(...))` immediately after the raw-create fallback.
    // Do not remove that re-verify without making this path return `Failed`.
    let Ok(json) = serde_json::from_slice::<serde_json::Value>(payload) else {
        warn!(
            response = %payload_for_log(payload),
            "unparseable STREAM.CREATE response; assuming created (caller re-verifies via get_key_value)"
        );
        return RawCreateOutcome::Created;
    };

    let Some(err) = json.get("error") else {
        return RawCreateOutcome::Created;
    };

    // JetStream splits its error codes: `code` is the HTTP-style status (400,
    // 404, 500) while `err_code` carries the granular code (e.g. 10058). The
    // already-exists code can surface in either field depending on the server
    // (standard NATS puts 10058 in `err_code` with `code` = 400; some managed
    // deployments echo it in `code`), so we accept it in either.
    let code = err.get("code").and_then(|c| c.as_i64()).unwrap_or(0);
    let err_code = err.get("err_code").and_then(|c| c.as_i64()).unwrap_or(0);
    let description = err
        .get("description")
        .and_then(|d| d.as_str())
        .unwrap_or("unknown error");

    // 10058 = stream name already in use (bucket exists) - that's OK
    if code == 10058 || err_code == 10058 {
        return RawCreateOutcome::AlreadyExists;
    }

    // At the stream limit, the bucket may still exist (Synadia Cloud answers
    // this way for a bucket it already has). 10027 is the server's
    // JSMaximumStreamsLimitErr; the text is the fallback for replies without
    // it. A false positive is harmless: StreamLimit re-checks the bucket.
    if err_code == 10027
        || (code == 400
            && description
                .to_ascii_lowercase()
                .contains("maximum number of streams"))
    {
        return RawCreateOutcome::StreamLimit;
    }

    RawCreateOutcome::Failed {
        code,
        description: description.to_string(),
    }
}

struct NatsHandle {
    // Held to keep the NATS connection alive for the lifetime of the handle.
    // The `jetstream` context clones an internal reference, but this field is
    // the authoritative owner — dropping the handle drops the connection.
    // Also read by `store_with_config`, which clones it out from under the
    // handle lock.
    client: async_nats::Client,
    jetstream: async_nats::jetstream::Context,
}

/// NATS JetStream KV connection.
pub struct NatsConnection {
    config: NatsConnectionConfig,
    handle: RwLock<Option<NatsHandle>>,
    // Shared with the installed client's event callback so `is_healthy()`
    // tracks real connection state (Connected/Disconnected) rather than staying
    // pinned at its connect-time value. `Arc` because the callback outlives this
    // struct's borrow — it runs on the client's event-loop task.
    healthy: Arc<AtomicBool>,
    // Set only for connections built via `from_client`, where no health-tracking
    // event callback could be installed (the client was already connected).
    // `is_healthy()` consults this client's live `connection_state()` instead of
    // the callback-driven `healthy` flag. `None` for the `new()` + `connect()`
    // path, whose flag is kept current by the installed event callback.
    //
    // `Some(_)` is also the marker that this connection borrows a caller-owned
    // client: it carries no URL or credentials of its own (see `from_client`),
    // so it cannot redial. `connect()` refuses to reconnect such a connection
    // rather than dialing the empty config URL and surfacing a cryptic error.
    state_probe: Option<async_nats::Client>,
}

impl NatsConnection {
    pub fn new(config: NatsConnectionConfig) -> Self {
        Self {
            config,
            handle: RwLock::new(None),
            healthy: Arc::new(AtomicBool::new(false)),
            state_probe: None,
        }
    }

    /// Create a NatsConnection from an existing NATS client.
    ///
    /// This is useful when the caller already has a NATS connection and wants
    /// to reuse it for KV stores instead of creating a new connection.
    pub fn from_client(client: async_nats::Client) -> Self {
        let jetstream = async_nats::jetstream::new(client.clone());
        let config = NatsConnectionConfig {
            url: String::new(), // Not used when pre-connected
            creds: None,
            creds_file: None,
        };

        // Clone a probe handle before the client moves into `NatsHandle`.
        // `async_nats::Client` is cheap to clone (internally an `Arc`), and
        // `connection_state()` just reads a watch channel — no I/O.
        let state_probe = Some(client.clone());
        let handle = NatsHandle { client, jetstream };

        Self {
            config,
            handle: RwLock::new(Some(handle)),
            // A pre-connected client carries no health-tracking callback (we
            // didn't build its options), so `is_healthy()` reads the client's
            // live `connection_state()` via `state_probe`. The flag below only
            // gates explicit `shutdown()`.
            healthy: Arc::new(AtomicBool::new(true)),
            state_probe,
        }
    }

    async fn get_or_create_bucket(
        client: &async_nats::Client,
        js: &async_nats::jetstream::Context,
        config: &StoreConfig,
    ) -> Result<Store, KvError> {
        // Try to get existing bucket first. Bound the call so a slow/dead
        // NATS connection at startup can't park the daemon's init thread
        // forever — the rest of startup (HTTP listener bind, etc.) happens
        // after this. Without the timeout, a single bad NATS round-trip
        // here held HTTP bind for 30s+ in observed cases.
        //
        // A failure here (permission denied, JetStream disabled, timeout) is not
        // necessarily fatal — the bucket may simply not exist yet, so we fall
        // through to create. But surface the original error first: otherwise a
        // later create failure (e.g. "permission denied on STREAM.CREATE") masks
        // the real cause ("permission denied on STREAM.INFO") and makes the
        // failure undebuggable under load.
        match timed(js.get_key_value(&config.name)).await {
            Ok(Ok(kv)) => return Ok(kv),
            Ok(Err(e)) => {
                debug!(bucket = %config.name, error = ?e, "get_key_value failed; attempting create");
            }
            Err(_) => {
                warn!(bucket = %config.name, timeout = ?KV_OP_TIMEOUT, "get_key_value timed out; attempting create");
            }
        }

        // Bucket doesn't exist, create it
        let mut kv_config = async_nats::jetstream::kv::Config {
            bucket: config.name.clone(),
            num_replicas: config.num_replicas.unwrap_or(1),
            ..Default::default()
        };

        // Apply max_age (bucket-level TTL) if specified. `as_nanos()` is u128;
        // saturate to i64::MAX rather than `as i64`, which would silently wrap a
        // >292-year duration into a negative (and thus meaningless) TTL.
        let max_age_nanos = if let Some(max_age) = config.max_age {
            kv_config.max_age = max_age;
            i64::try_from(max_age.as_nanos()).unwrap_or(i64::MAX)
        } else {
            0
        };

        // Apply max_history if specified. `i64::from` is lossless for a u32 and
        // states the widening intent, where `as i64` would quietly mask a future
        // type change that no longer fits.
        let history = if let Some(history) = config.max_history {
            let history = i64::from(history);
            kv_config.history = history;
            history
        } else {
            1
        };

        // Apply max_bytes if specified (required by Synadia Cloud)
        let max_bytes = config.max_bytes.unwrap_or(10 * 1024 * 1024); // Default 10MB for Synadia Cloud
        kv_config.max_bytes = max_bytes;

        // Try normal create first, fall back to raw API if it fails (Synadia Cloud compatibility).
        //
        // A TIMEOUT also takes the fallback, not an early return: the raw path
        // exists for Synadia Cloud, which is the deployment most likely to be
        // slow or distant — `?`-propagating the timeout here would skip the
        // exact workaround built for it. If the connection is genuinely dead,
        // the raw path's own `timed()` bounds surface that promptly anyway.
        //
        // EXCEPTION: `discard:old` cannot go through the normal path —
        // async-nats' `kv::Config` exposes no discard field, so `create_key_value`
        // would silently produce a `discard:new` bucket. Skip straight to the raw
        // stream API (the only place the policy is expressible) for that case.
        if config.discard == DiscardPolicy::New {
            match timed(js.create_key_value(kv_config)).await {
                Ok(Ok(kv)) => return Ok(kv),
                Ok(Err(e)) => {
                    warn!(
                        bucket = config.name,
                        error = ?e,
                        "create_key_value failed, trying raw JetStream API"
                    );
                }
                Err(_) => {
                    warn!(
                        bucket = config.name,
                        timeout = ?KV_OP_TIMEOUT,
                        "create_key_value timed out, trying raw JetStream API"
                    );
                }
            }
        }

        // Raw JetStream API: the fallback for `discard:new`, and the ONLY path for
        // `discard:old`.
        create_kv_bucket_raw(
            client,
            &config.name,
            max_bytes,
            history,
            max_age_nanos,
            config.discard,
            config.num_replicas.unwrap_or(1),
        )
        .await?;

        // Re-verify the bucket exists. This upholds the INVARIANT in
        // `classify_raw_create_response`: the raw path reports `Created`
        // on an unparseable response, so this round-trip is what actually
        // confirms the bucket — do not remove it.
        timed(js.get_key_value(&config.name)).await?.map_err(|e| {
            error!(bucket = config.name, error = ?e, "failed to get bucket after raw create");
            KvError::ConnectionFailed(format!("get bucket after raw create: {:?}", e))
        })
    }
}

#[async_trait]
impl Connection for NatsConnection {
    async fn connect(&self) -> Result<(), KvError> {
        // Fast path: skip if already connected.
        if self.healthy.load(Ordering::Acquire) {
            return Ok(());
        }

        // A `from_client` connection borrows a caller-owned client and kept no
        // URL or credentials, so it cannot redial. Refuse here with an actionable
        // message instead of dialing the empty config URL (which fails with an
        // opaque parse/connect error). This is reachable only after `shutdown()`
        // cleared the fast-path flag above — a live borrowed client short-circuits
        // there. The caller must construct a `NatsConnection::new(config)` if it
        // needs reconnect semantics.
        if self.state_probe.is_some() {
            return Err(KvError::ConnectionFailed(
                "connection was built via NatsConnection::from_client and cannot \
                 reconnect (no URL or credentials retained); construct \
                 NatsConnection::new(config) for a reconnectable connection"
                    .to_string(),
            ));
        }

        let (opts, dial_url) = build_connect_options(
            &self.config.url,
            self.config.creds.as_deref(),
            self.config.creds_file.as_deref(),
        )
        .await
        .map_err(|e| KvError::ConnectionFailed(e.to_string()))?;

        // Drive `healthy` from the client's own connection events so it reflects
        // reality through async-nats's transparent reconnects — without this the
        // flag stays `true` straight through a NATS outage, and a readiness probe
        // built on `is_healthy()` keeps routing traffic to a node that can't
        // reach NATS.
        //
        // `installed` gates the callback: a caller that loses the connect race
        // (see the double-check below) tears down its freshly built client, and
        // that teardown fires `Disconnected`. Without the gate, the loser's drop
        // would clobber the *winner's* `healthy` flag. Only the client we
        // actually install ever flips `installed` to `true`, so the losers'
        // callbacks are inert.
        let installed = Arc::new(AtomicBool::new(false));
        let cb_healthy = Arc::clone(&self.healthy);
        let cb_installed = Arc::clone(&installed);
        let opts = opts.event_callback(move |event| {
            let cb_healthy = Arc::clone(&cb_healthy);
            let cb_installed = Arc::clone(&cb_installed);
            async move {
                if !cb_installed.load(Ordering::Acquire) {
                    return;
                }
                match event {
                    async_nats::Event::Connected => cb_healthy.store(true, Ordering::Release),
                    async_nats::Event::Disconnected => cb_healthy.store(false, Ordering::Release),
                    _ => {}
                }
            }
        });

        let client = opts
            .connect(dial_url)
            .await
            .map_err(|e| KvError::ConnectionFailed(e.to_string()))?;

        let jetstream = async_nats::jetstream::new(client.clone());

        let conn = NatsHandle { client, jetstream };

        // Re-check under the write lock: a concurrent caller may have connected
        // while we were awaiting the dial. If so, drop our freshly built handle
        // (closing its connection) instead of replacing the live one, which would
        // orphan a connection the first caller still believes is installed.
        // Leaving `installed = false` keeps our about-to-drop client's teardown
        // events from touching `healthy`.
        let mut handle = self.handle.write().await;
        if handle.is_some() {
            return Ok(());
        }
        installed.store(true, Ordering::Release);
        *handle = Some(conn);
        self.healthy.store(true, Ordering::Release);

        Ok(())
    }

    async fn shutdown(&self) -> Result<(), KvError> {
        self.healthy.store(false, Ordering::Release);
        *self.handle.write().await = None;
        Ok(())
    }

    fn is_healthy(&self) -> bool {
        // `healthy` is the shutdown gate for both construction paths: once
        // `shutdown()` clears it the connection is down regardless of socket
        // state, so check it first.
        if !self.healthy.load(Ordering::Acquire) {
            return false;
        }
        match &self.state_probe {
            // `from_client`: no event callback could be installed, so consult the
            // client's live connection state instead of a stale connect-time
            // value. A dead or reconnecting socket reports Pending/Disconnected,
            // so a readiness probe correctly sees the node as unhealthy. A
            // borrowed client is never replaced (connect() refuses to reconnect
            // it), so this probe never goes stale.
            Some(client) => matches!(
                client.connection_state(),
                async_nats::connection::State::Connected
            ),
            // `new()` + `connect()`: `healthy` is kept current by the installed
            // Connected/Disconnected event callback.
            None => true,
        }
    }

    async fn store(&self, name: &str) -> Result<Arc<dyn KvStore>, KvError> {
        let config = StoreConfig {
            name: name.to_string(),
            ..Default::default()
        };
        self.store_with_config(config).await
    }

    async fn store_with_config(&self, config: StoreConfig) -> Result<Arc<dyn KvStore>, KvError> {
        // Clone the client/jetstream out from under the read lock before the
        // (up to 60s) bucket get-or-create. Holding the read guard across that
        // await would block `shutdown()`'s `write().await` for the full
        // duration, stalling graceful shutdown behind an in-flight store call.
        let (client, js) = {
            let conn = self.handle.read().await;
            let conn = conn.as_ref().ok_or(KvError::NotConnected)?;
            (conn.client.clone(), conn.jetstream.clone())
        };

        let kv = Self::get_or_create_bucket(&client, &js, &config).await?;

        Ok(Arc::new(NatsKvStore {
            name: config.name,
            client,
            js,
            kv,
        }))
    }

    fn capabilities(&self) -> ConnectionCapabilities {
        ConnectionCapabilities {
            streaming_watch: true,
            prefix_watch: true,
            // `KvTtl` is not implemented for the NATS backend yet (only `KvWriter`
            // is vended by `writer()`), so advertising `ttl: true` would lead
            // callers that branch on this flag down a path that can never
            // succeed. Flip to `true` together with the `KvTtl` impl.
            ttl: false,
            // Byte-reclaiming purge IS implemented for NATS (rollup delete) and
            // vended via `KvStore::purge_writer`.
            purge: true,
            cas: true,
            transactions: false,
            // 0 = unlimited from this layer's perspective: we impose no cap, but
            // the NATS server still enforces its own max payload (~1MB by
            // default). Callers that branch on this must not read 0 as "any size
            // is safe" — an oversized value is rejected server-side at write time.
            max_value_size: 0,
            global_ordering: false,
        }
    }
}

struct NatsKvStore {
    name: String,
    kv: Store,
    client: async_nats::Client,
    js: async_nats::jetstream::Context,
}

impl KvStore for NatsKvStore {
    fn name(&self) -> &str {
        &self.name
    }

    fn reader(&self) -> Arc<dyn KvReader> {
        Arc::new(NatsKvReader {
            kv: self.kv.clone(),
            client: self.client.clone(),
            js: self.js.clone(),
            bucket: self.name.clone(),
        })
    }

    fn watcher(&self) -> Option<Arc<dyn KvWatcher>> {
        Some(Arc::new(NatsKvWatcher {
            kv: self.kv.clone(),
            client: self.client.clone(),
            js: self.js.clone(),
            bucket: self.name.clone(),
        }))
    }

    fn writer(&self) -> Option<Arc<dyn KvWriter>> {
        Some(Arc::new(NatsKvWriterImpl {
            kv: self.kv.clone(),
        }))
    }

    fn purge_writer(&self) -> Option<Arc<dyn KvPurge>> {
        Some(Arc::new(NatsKvWriterImpl {
            kv: self.kv.clone(),
        }))
    }
}

struct NatsKvReader {
    kv: Store,
    client: async_nats::Client,
    js: async_nats::jetstream::Context,
    // The bucket name is known at construction (it's the store's name), so
    // `consume_last_per_subject` builds its subject filters from this field
    // instead of issuing a `kv.status()` round-trip per `scan()`/`keys()` call
    // just to read it back from the server.
    bucket: String,
}

#[async_trait]
impl KvReader for NatsKvReader {
    async fn get(&self, key: &str) -> Result<Option<KvEntry>, KvError> {
        // Empty value → treat as absent. This unifies a real stored `b""` and a
        // `delete_with_version` tombstone (empty-value Put) under one "absent =
        // None" contract, consistent with `scan()`/`keys()`. Callers needing
        // zero-length semantics use `entry()`. See the `KvReader::get` trait doc.
        match self.entry(key).await? {
            Some(entry) if entry.value.is_empty() => Ok(None),
            other => Ok(other),
        }
    }

    async fn entry(&self, key: &str) -> Result<Option<KvEntry>, KvError> {
        use async_nats::jetstream::kv::Operation;
        // Use entry() instead of get() to access revision.
        // Return Put entries even with empty values — delete_with_version
        // writes empty bytes as a tombstone and callers need the version
        // for CAS conflict detection. Only filter real Delete/Purge markers.
        match timed(self.kv.entry(key)).await? {
            Ok(Some(entry)) if entry.operation == Operation::Put => Ok(Some(KvEntry {
                key: key.to_string(),
                value: entry.value.to_vec(),
                version: VersionToken::from_u64(entry.revision),
            })),
            Ok(Some(_)) => Ok(None), // Delete/Purge marker
            Ok(None) => Ok(None),
            Err(e) => Err(KvError::OperationFailed(e.to_string())),
        }
    }

    async fn keys(&self, prefix: &str) -> Result<Vec<String>, KvError> {
        debug!(prefix = %prefix, "listing keys with prefix");
        let mut keys = Vec::new();
        let mut late = HashMap::new();
        self.consume_last_per_subject(prefix, true, |msg, key, is_late| {
            let live = is_live_header(&msg);
            if is_late {
                late.insert(key.clone(), live.then_some(key));
            } else if live {
                keys.push(key);
            }
        })
        .await?;
        apply_late(&mut keys, late, |k| k);
        debug!(prefix = %prefix, keys = keys.len(), "keys listing complete");
        Ok(keys)
    }

    async fn for_each_key(
        &self,
        prefix: &str,
        f: &mut (dyn FnMut(String) + Send),
    ) -> Result<(), KvError> {
        // Streams as the listing arrives, so a key written while it runs can
        // be handed over twice, and one deleted while it runs can be handed
        // over before its delete is seen. A key live throughout is never missed.
        self.consume_last_per_subject(prefix, true, |msg, key, _| {
            if is_live_header(&msg) {
                f(key);
            }
        })
        .await
    }

    async fn scan(&self, prefix: &str) -> Result<Vec<KvEntry>, KvError> {
        let mut entries = Vec::new();
        let mut late = HashMap::new();
        self.consume_last_per_subject(prefix, false, |msg, key, is_late| {
            let entry = (!is_kv_delete(&msg) && !msg.payload.is_empty()).then(|| {
                // The KV revision is the stream sequence, carried in the JetStream
                // ACK subject (the message's reply subject). A revision of 0 means
                // we couldn't parse it; callers treat that as "unknown version".
                let revision = msg
                    .reply
                    .as_deref()
                    .and_then(stream_sequence_from_ack)
                    .unwrap_or(0);

                KvEntry {
                    key: key.clone(),
                    value: msg.payload.to_vec(),
                    version: VersionToken::from_u64(revision),
                }
            });
            if is_late {
                late.insert(key, entry);
            } else if let Some(entry) = entry {
                entries.push(entry);
            }
        })
        .await?;
        apply_late(&mut entries, late, |e| &e.key);

        debug!(prefix = %prefix, entries = entries.len(), "scan complete");
        Ok(entries)
    }
}

/// Skip both real KV deletes and CAS tombstones (empty-value Puts written by
/// `delete_with_version`) in a `headers_only` delivery. get()/scan() hide the
/// latter, so keys() must too — otherwise a list-then-get returns phantom keys.
/// With headers_only the payload is stripped, but NATS adds a `Nats-Msg-Size`
/// header we use to detect the empty value.
fn is_live_header(msg: &async_nats::Message) -> bool {
    !is_kv_delete(msg) && !is_empty_value(msg)
}

/// Let what was written while a listing ran replace what it had already
/// collected: `late` holds the last delivery of each such key (`None` = it is
/// now deleted). The result is each key once, as of when the listing caught up.
fn apply_late<T>(
    items: &mut Vec<T>,
    late: HashMap<String, Option<T>>,
    key: impl Fn(&T) -> &String,
) {
    if late.is_empty() {
        return;
    }
    items.retain(|item| !late.contains_key(key(item)));
    items.extend(late.into_values().flatten());
}

/// Extract the stream sequence (== KV revision) from a JetStream ACK subject.
///
/// The ACK subject — delivered as a push message's reply subject — comes in two
/// shapes, and the stream sequence sits at different offsets in each:
///
/// ```text
/// legacy (9 tokens):  $JS.ACK.<stream>.<consumer>.<delivered>.<stream_seq>.<consumer_seq>.<ts>.<pending>
/// modern (11–12):     $JS.ACK.<domain>.<account>.<stream>.<consumer>.<delivered>.<stream_seq>.<consumer_seq>.<ts>.<pending>[.<token>]
/// ```
///
/// The previous implementation took the *last* token, which is `num_pending`
/// (typically 0 on the final delivery), not the sequence — corrupting the
/// version on every scanned entry. We instead parse from the front, accounting
/// for the optional `<domain>.<account>` prefix that modern servers prepend.
fn stream_sequence_from_ack(reply: &str) -> Option<u64> {
    ack_fields(reply).map(|(seq, _)| seq)
}

/// The stream sequence and the message's server timestamp (Unix nanoseconds)
/// from a JetStream ACK subject ([`stream_sequence_from_ack`] has the shapes;
/// the timestamp is two tokens after the sequence).
fn ack_fields(reply: &str) -> Option<(u64, Option<u64>)> {
    let (head, seq_idx) = ack_tokens(reply)?;
    let seq = head[seq_idx].parse::<u64>().ok()?;
    Some((seq, head[seq_idx + 2].parse::<u64>().ok()))
}

/// The stream sequence, the consumer sequence, and how many messages the
/// consumer had left after this one.
fn ack_delivery(reply: &str) -> Option<(u64, u64, u64)> {
    let (head, seq_idx) = ack_tokens(reply)?;
    let field = |i: usize| head[seq_idx + i].parse::<u64>().ok();
    Some((field(0)?, field(1)?, field(3)?))
}

/// The leading tokens of a JetStream ACK subject, and where the stream sequence
/// sits among them.
fn ack_tokens(reply: &str) -> Option<([&str; 11], usize)> {
    // The stream-seq field sits at index 5 (legacy) or 7 (modern) and the
    // pending count three after it, so we only ever read the first 11 tokens.
    // Keep those in a stack array and count the remainder with the iterator —
    // no heap `Vec`, which on a large `scan()` would be one allocation per
    // delivered message.
    let mut head = [""; 11];
    let mut count = 0usize;
    for (i, token) in reply.split('.').enumerate() {
        if i < head.len() {
            head[i] = token;
        }
        count += 1;
    }
    if count < 9 || head[0] != "$JS" || head[1] != "ACK" {
        return None;
    }
    // Legacy form has exactly 9 tokens with no domain/account; anything longer
    // carries the two-token `<domain>.<account>` prefix, shifting fields right.
    Some((head, if count == 9 { 5 } else { 7 }))
}

/// Unix milliseconds of a server timestamp; 0 (unknown) before the epoch.
fn unix_ms(t: time::OffsetDateTime) -> u64 {
    u64::try_from(t.unix_timestamp_nanos() / 1_000_000).unwrap_or(0)
}

/// Unix nanoseconds of a server timestamp; 0 (unknown) before the epoch. A
/// stream's creation time in these is its incarnation (never 0 in practice).
fn unix_ns(t: time::OffsetDateTime) -> u64 {
    u64::try_from(t.unix_timestamp_nanos()).unwrap_or(0)
}

/// Check if a NATS message represents a KV delete/purge operation.
fn is_kv_delete(msg: &async_nats::Message) -> bool {
    msg.headers
        .as_ref()
        .and_then(|h| h.get("KV-Operation"))
        .is_some()
}

/// Check if a `headers_only` delivery carries an empty value (a CAS tombstone
/// written by `delete_with_version`).
///
/// When a consumer is created with `headers_only`, NATS strips the body and adds
/// a `Nats-Msg-Size` header with the original payload length. Size 0 means the
/// stored value is empty, which `get()`/`scan()` treat as absent. Messages
/// without the header (e.g. non-`headers_only` deliveries) are not classified as
/// empty here — callers on that path inspect the payload directly instead.
fn is_empty_value(msg: &async_nats::Message) -> bool {
    msg.headers
        .as_ref()
        .and_then(|h| h.get("Nats-Msg-Size"))
        .map(|v| v.as_str() == "0")
        .unwrap_or(false)
}

impl NatsKvReader {
    /// Call `on_msg` with the last message of every subject under a KV prefix:
    /// all of them, or an error.
    ///
    /// A **pull** consumer, so the server only sends what was asked for and a
    /// bucket of any size fits the client's subscription. `Ok` means the
    /// consumer reported nothing left and every message it sent arrived (their
    /// consumer sequences run 1, 2, 3, ...). Anything else is an error.
    ///
    /// The third argument marks a message written after the listing started. A
    /// key overwritten before the drain reaches it is gone from its old
    /// position (history 1), and its new value arrives as such a message: the
    /// drain runs until it has caught up, not until it has seen as many messages
    /// as there were keys.
    async fn consume_last_per_subject(
        &self,
        prefix: &str,
        headers_only: bool,
        mut on_msg: impl FnMut(async_nats::Message, String, bool),
    ) -> Result<(), KvError> {
        use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, pull};

        // The bucket name is known at construction, so the subject filters are
        // built directly from `self.bucket` — no `kv.status()` round-trip just
        // to read it back. Every await below is bounded by `timed()` or the
        // per-message timeout: a half-dead NATS connection (CLOSE_WAIT) would
        // otherwise park here forever, the same failure `timed()` guards on the
        // write path.
        let bucket = self.bucket.as_str();

        let nats_filter = if prefix.is_empty() {
            format!("$KV.{bucket}.>")
        } else {
            format!("$KV.{bucket}.{prefix}>")
        };

        let stream = timed(self.js.get_stream(format!("KV_{bucket}")))
            .await?
            .map_err(|e| KvError::OperationFailed(format!("get KV stream: {e}")))?;
        // Read before the consumer exists: anything past it was written while
        // this listing ran.
        let started_at = stream.cached_info().state.last_sequence;

        let consumer = timed(stream.create_consumer(pull::Config {
            deliver_policy: DeliverPolicy::LastPerSubject,
            filter_subject: nats_filter,
            headers_only,
            // A one-shot drain: we never ack, and a message lost on the way is
            // detected by its consumer sequence, not redelivered.
            ack_policy: AckPolicy::None,
            // Safety net for the best-effort `delete_consumer` below: if that
            // cleanup times out on a half-dead connection, JetStream still reaps
            // this consumer after `CONSUMER_INACTIVE_THRESHOLD` of inactivity, so
            // repeated timed-out scans can't pile orphaned consumers up against
            // the per-stream limit.
            inactive_threshold: CONSUMER_INACTIVE_THRESHOLD,
            ..Default::default()
        }))
        .await?
        .map_err(|e| KvError::OperationFailed(format!("create consumer: {e}")))?;

        let kv_prefix = format!("$KV.{bucket}.");
        let drained = drain_pull(&self.client, &consumer, |msg, sequence| {
            let key = msg
                .subject
                .strip_prefix(&kv_prefix)
                .unwrap_or(msg.subject.as_str())
                .to_string();
            on_msg(msg, key, sequence > started_at);
        })
        .await;

        // Clean up ephemeral consumer (best-effort), even on failure — a stalled
        // scan shouldn't also leak a server-side consumer. A leaked consumer
        // lingers on the server and counts against per-stream limits, so surface
        // failures in observability without failing the operation. Bound the
        // delete with `timed()`: on the same half-dead (CLOSE_WAIT) connection
        // that failed the drain, an unbounded delete would re-park here forever,
        // defeating the timeout recovery we just performed.
        match timed(stream.delete_consumer(&consumer.cached_info().name)).await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                // `warn!`, not `debug!`: a leaked ephemeral consumer lingers on
                // the server and counts against per-stream limits. Under a flaky
                // NATS connection every scan()/keys() leaks one, so this must be
                // visible in default spans before the pile-up hits the limit.
                warn!(error = %e, "failed to delete ephemeral consumer (best-effort)");
            }
            Err(_) => {
                warn!("timed out deleting ephemeral consumer (best-effort)");
            }
        }

        drained
    }
}

/// Pull everything a consumer has, handing each message and its stream sequence
/// to `on_msg`. `Ok` only when the consumer has nothing left and no message was
/// lost on the way.
///
/// Every request names the same inbox. The server shares its deliveries out
/// among the requests in flight, but sends them in consumer-sequence order, so
/// on one subscription they arrive in that order and a gap is a lost message.
async fn drain_pull(
    client: &async_nats::Client,
    consumer: &async_nats::jetstream::consumer::PullConsumer,
    mut on_msg: impl FnMut(async_nats::Message, u64),
) -> Result<(), KvError> {
    use async_nats::jetstream::consumer::pull::BatchConfig;

    let initial = consumer.cached_info().num_pending;
    if initial == 0 {
        return Ok(());
    }
    let limit = initial.saturating_add(initial.max(LIST_MIN_CATCH_UP));
    let incomplete = |why: String| KvError::OperationFailed(format!("listing incomplete: {why}"));

    let inbox = async_nats::Subject::from(client.new_inbox());
    let mut sub = timed(client.subscribe(inbox.clone()))
        .await?
        .map_err(|e| incomplete(format!("subscribe inbox: {e}")))?;

    let batch = LIST_BATCH as u64;
    // `asked` counts the messages the requests in flight are still good for,
    // plus those received.
    let (mut received, mut asked, mut statuses) = (0u64, 0u64, 0u64);
    loop {
        while asked.saturating_sub(received) <= (LIST_WINDOW - 1) * batch
            && asked < initial.max(received + 1)
        {
            let request = BatchConfig {
                batch: LIST_BATCH,
                no_wait: true,
                ..Default::default()
            };
            timed(consumer.request_batch(request, inbox.clone()))
                .await?
                .map_err(|e| incomplete(format!("pull request: {e}")))?;
            asked += batch;
        }

        let msg = timed(sub.next())
            .await?
            .ok_or_else(|| incomplete("subscription closed".into()))?;

        if let Some(status) = msg.status {
            // A request ended short: nothing was left for it, or it was
            // refused. Only the server can say whether that is the end.
            statuses += 1;
            if statuses > LIST_MAX_STATUSES {
                return Err(incomplete(format!(
                    "no message after {statuses} status replies, last {status}: {}",
                    msg.description.unwrap_or_default()
                )));
            }
            let info = timed(consumer.get_info())
                .await?
                .map_err(|e| incomplete(format!("consumer info after {status}: {e}")))?;
            // Equal: nothing is on its way. More: keep reading.
            if info.delivered.consumer_sequence == received {
                if info.num_pending == 0 {
                    return Ok(());
                }
                asked = received;
            }
            continue;
        }
        statuses = 0;

        let (sequence, position, pending) = msg
            .reply
            .as_deref()
            .and_then(ack_delivery)
            .ok_or_else(|| incomplete("a delivery with no readable ack subject".into()))?;
        if position != received + 1 {
            return Err(incomplete(format!(
                "{} messages lost after the first {received}",
                position.saturating_sub(received + 1)
            )));
        }
        received = position;
        on_msg(msg, sequence);
        if pending == 0 {
            return Ok(());
        }
        if received > limit {
            return Err(incomplete(format!(
                "writes outpaced the listing: {received} messages for {initial} keys"
            )));
        }
    }
}

/// Convert a NATS KV entry to a KvUpdate.
///
/// Takes the entry by value so the key `String` moves into the `KvUpdate`
/// instead of allocating a fresh copy per watch event. `origin` is the
/// incarnation of the stream the watch was attached to ([`stream_origin`]); it
/// rides in the version so the cursor built from it records where it was taken.
fn nats_entry_to_kv_update(entry: async_nats::jetstream::kv::Entry, origin: u64) -> KvUpdate {
    use async_nats::jetstream::kv::Operation;
    let version = VersionToken::from_u64(entry.revision)
        .written_at(unix_ms(entry.created))
        .with_origin(origin);
    match entry.operation {
        // An empty value is a `delete_with_version` tombstone: a delete, with
        // the tombstone's own revision — the rule `get`/`scan`/`keys` apply.
        // Watches, folds, and the repairs' key listings must all agree on it
        // (a fold holding the key as present-but-empty disagreed with every
        // read path and made the key-listing repair delete it, then re-list
        // it). `entry()` still exposes the raw tombstone for CAS callers.
        Operation::Put if entry.value.is_empty() => KvUpdate::Delete {
            key: entry.key,
            version,
        },
        Operation::Put => KvUpdate::Put(KvEntry {
            key: entry.key,
            value: entry.value.to_vec(),
            version,
        }),
        Operation::Delete => KvUpdate::Delete {
            key: entry.key,
            version,
        },
        Operation::Purge => KvUpdate::Purge {
            key: entry.key,
            version,
        },
    }
}

/// The incarnation of a bucket's stream: its creation time (Unix ns). A bucket
/// deleted and recreated under the same name is a new stream with a new
/// creation time and revisions numbered from 1 again, so this — not the name —
/// says whose positions a cursor holds ([`crate::protocol::same_incarnation`]).
///
/// Read BEFORE a watch attaches: every entry the watch delivers is stamped
/// with it, so a stream recreated in between yields a stamp that mismatches
/// and a later resume refuses, never one that vouches for the wrong stream.
#[cfg(test)]
async fn stream_origin(js: &async_nats::jetstream::Context, bucket: &str) -> Result<u64, KvError> {
    stream_origin_and_evicts(js, bucket).await.map(|(o, _)| o)
}

/// [`stream_origin`] plus whether the stream evicts current values
/// ([`evicts_current_values`]), from the same `get_stream` reply: no extra request.
async fn stream_origin_and_evicts(
    js: &async_nats::jetstream::Context,
    bucket: &str,
) -> Result<(u64, bool), KvError> {
    let stream = timed(js.get_stream(format!("KV_{bucket}")))
        .await?
        .map_err(|e| KvError::OperationFailed(format!("get KV stream for its incarnation: {e}")))?;
    let info = stream.cached_info();
    Ok((unix_ns(info.created), evicts_current_values(&info.config)))
}

/// Buckets already warned about by [`warn_raw_watch`]. Per process and bucket,
/// not per watcher: `KvStore::watcher()` builds a fresh watcher on every call,
/// and a reconnect loop re-runs the watch, so a per-watcher flag would repeat.
fn warn_raw_watch(bucket: &str, evicts: bool) {
    use std::collections::HashSet;
    use std::sync::{Mutex, OnceLock};
    static WARNED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    if !evicts || crate::kv::INTERNAL_WATCH.try_with(|_| ()).is_ok() {
        return;
    }
    let first = WARNED
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(bucket.to_string());
    if first {
        tracing::warn!(
            bucket,
            "raw watch on a bucket that evicts: its initial re-list is only what the stream \
             still holds, and can miss current keys whose last write was evicted; use \
             Preset::node_slice or Preset::full_replica (watch_applied) for the current set"
        );
    }
}

/// Stream updates from a NATS Watch into a channel until it ends or the
/// receiver drops, stamping each with the stream's `origin`.
async fn stream_watch(
    mut watcher: async_nats::jetstream::kv::Watch,
    tx: &Sender<KvUpdate>,
    origin: u64,
) -> Result<(), KvError> {
    while let Some(entry) = watcher.next().await {
        match entry {
            Ok(entry) => {
                let update = nats_entry_to_kv_update(entry, origin);
                if tx.send(update).await.is_err() {
                    debug!("watch receiver closed");
                    break;
                }
            }
            Err(e) => {
                error!(error = %e, "NATS KV watch error");
                return Err(KvError::WatchError(e.to_string()));
            }
        }
    }
    if tx.is_closed() {
        return Ok(());
    }
    Err(watch_ended())
}

/// A watch never ends by itself: its stream finishing means the subscription is
/// gone (the client gave up on its connection), possibly part way through the
/// initial replay.
fn watch_ended() -> KvError {
    error!("NATS KV watch subscription closed");
    KvError::WatchError("watch subscription closed".into())
}

/// Cadence of the floor guard's no-traffic backstop probe (one stream-info
/// RPC per interval per guarded watch). The PRIMARY detection is in-band —
/// the gapped-delivery check fires the moment evidence surfaces — so this
/// interval only bounds detection latency when NOTHING is being delivered;
/// it is not load-bearing for eventual detection.
const FLOOR_GUARD_INTERVAL: Duration = Duration::from_secs(30);

/// [`stream_watch`] for the dense ALL-scope resume path, with the LIVE
/// retention floor guard (`tests/model_live_watch.rs` — the live twin of
/// [`NatsKvWatcher::check_resume_window`]).
///
/// The hazard: retention overrunning a live consumer makes JetStream
/// silently skip evicted messages — delete markers included — with no error
/// anywhere (the same clamp behavior as resumes, mid-stream). Unguarded,
/// that is PERMANENT silent fold divergence; the model proves it reachable.
///
/// Detection is primarily **in-band**: an unfiltered `ByStartSequence`
/// consumer sees every retained message, so a delivered revision that jumps
/// the frontier by more than one is evidence of eviction inside the gap.
/// The model checker REJECTED a periodic-only design with exactly the trace
/// this closes — deliveries can catch the frontier up past the gap between
/// probes, erasing the evidence — so the check runs AT the gapped delivery,
/// before the entry is processed: fetch `first_sequence` and apply the
/// shared kernel (`protocol::resume_window_ok`) to the frontier. A benign
/// gap (interior per-subject eviction with the floor still at or below the
/// frontier) passes; head eviction past the frontier ends the watch with
/// [`KvError::CursorExpired`], after everything up to the frontier has been
/// delivered. `watch_applied` routes that into the same expiry repair a
/// resume-time expiry takes (artifact restore on a bucket that evicts current
/// values, the key-listing diff otherwise), in process. The periodic probe
/// backstops the no-traffic case.
///
/// Scope: sound only where density holds — the unfiltered resume watch.
/// Prefix-scoped watches deliver sparse revisions by design and cannot
/// distinguish benign from hazardous eviction client-side; they retain the
/// (narrowed) retention-outlives-lag operating axiom plus the resume-time
/// check on every restart (model axiom 6).
///
/// The same probes watch the stream's incarnation: a stream deleted and
/// recreated under a live consumer makes the ordered consumer reattach and
/// carry on from the old position in the new stream, silently. A creation time
/// other than `origin` ends the watch with [`KvError::ForeignCursor`], which
/// `watch_applied` repairs like a foreign resume cursor.
///
/// The guarantee split, precisely: the SAFETY half — never folding past
/// unexamined evidence of loss — is unconditional in this loop (the gap
/// check precedes processing, and a stalled downstream stalls folding too).
/// The REPAIR half belongs to the caller of the `_from` watch: a raw caller
/// that ignores the error has a loudly dead watch, never a silently wrong one.
async fn stream_watch_floor_guarded(
    mut watcher: async_nats::jetstream::kv::Watch,
    tx: &Sender<KvUpdate>,
    resume_revision: u64,
    origin: u64,
    js: &async_nats::jetstream::Context,
    bucket: &str,
) -> Result<(), KvError> {
    let stream_name = format!("KV_{bucket}");
    // The stream as it is now: `(first_sequence, last_sequence, incarnation)`.
    let position = || async {
        let stream = timed(js.get_stream(&stream_name))
            .await?
            .map_err(|e| KvError::OperationFailed(format!("floor guard stream lookup: {e}")))?;
        let info = stream.cached_info();
        Ok::<_, KvError>((
            info.state.first_sequence,
            info.state.last_sequence,
            unix_ns(info.created),
        ))
    };
    // The bucket was recreated under this live watch.
    let recreated = |bucket: &str| {
        warn!(
            bucket,
            "the bucket was deleted and recreated under this live watch; its positions \
             are another stream's, so the watch ends as a foreign cursor"
        );
        KvError::ForeignCursor
    };
    // The frontier's position has expired exactly as a resume cursor would
    // have: surface it as `CursorExpired` (mid-stream) so `watch_applied`
    // routes it into the same expiry repair as a resume-time expiry, in
    // process, instead of failing the watch and depending on a restart.
    fn trip(frontier: u64, first: u64, bucket: &str) -> KvError {
        warn!(
            frontier,
            first_sequence = first,
            bucket,
            "stream retention overran this live watch (messages in the gap were evicted \
             unseen); reporting the frontier as an expired cursor so it is repaired"
        );
        KvError::CursorExpired
    }

    let mut frontier = resume_revision;
    let mut backstop = tokio::time::interval(FLOOR_GUARD_INTERVAL);
    backstop.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    backstop.tick().await; // consume the immediate first tick

    loop {
        tokio::select! {
            entry = watcher.next() => {
                let Some(entry) = entry else { return Err(watch_ended()) };
                match entry {
                    Ok(entry) => {
                        let revision = entry.revision;
                        // In-band gap check BEFORE processing: never fold
                        // past unexamined evidence of eviction.
                        if revision > frontier.saturating_add(1) {
                            let (first, last, created) = position().await?;
                            if !crate::protocol::same_incarnation(Some(origin), frontier, created, last) {
                                return Err(recreated(bucket));
                            }
                            if !crate::protocol::resume_window_ok(frontier, first) {
                                return Err(trip(frontier, first, bucket));
                            }
                            // Benign interior gap: every evicted revision
                            // below a still-low floor was a per-subject
                            // overwrite, whose later revision the fold will
                            // see — safe for last-write-wins.
                        }
                        frontier = frontier.max(revision);
                        let update = nats_entry_to_kv_update(entry, origin);
                        if tx.send(update).await.is_err() {
                            debug!("watch receiver closed");
                            break;
                        }
                    }
                    Err(e) => {
                        error!(error = %e, "NATS KV watch error");
                        return Err(KvError::WatchError(e.to_string()));
                    }
                }
            }
            _ = backstop.tick() => {
                // No-traffic backstop: nothing is being delivered, so the
                // in-band check has no evidence to act on; probe the floor
                // directly.
                let (first, last, created) = position().await?;
                if !crate::protocol::same_incarnation(Some(origin), frontier, created, last) {
                    return Err(recreated(bucket));
                }
                if !crate::protocol::resume_window_ok(frontier, first) {
                    return Err(trip(frontier, first, bucket));
                }
            }
        }
    }
    Ok(())
}

/// Check if a NATS watch error indicates the requested start sequence is
/// too old (compacted), meaning callers should fall back to a full watch.
///
/// SECOND line of defense only: live nats-server (2.14) does not error on a
/// below-head start sequence at all — it silently clamps to the first
/// retained message (pinned by `tests/resync.rs`), so the PRIMARY expiry
/// detection is [`NatsKvWatcher::check_resume_window`]'s proactive
/// `first_sequence` comparison. This matcher remains for server versions or
/// paths that do error, where mapping to [`KvError::CursorExpired`] keeps
/// the fallback reachable instead of stranding the caller.
///
/// async-nats has no granular error kind for this: `WatchErrorKind` is only
/// `InvalidKey`/`TimedOut`/`ConsumerCreate`/`Other`, and "start sequence too old"
/// arrives as `ConsumerCreate`/`Other` with the real reason buried in the source
/// error's *message*. So we substring-match the full error string — which already
/// includes the source, since `Error`'s `Display` renders `"{kind}: {source}"`.
///
/// Two deliberate choices make this robust to wording drift:
/// - We lowercase first, so a capitalization change in NATS/async-nats can't slip
///   past.
/// - Detection is biased toward `true`. A false positive only costs an
///   unnecessary (but always-safe) full `watch_all()` replay; a false negative
///   propagates `WatchError` and strands a caller that would otherwise recover.
///
/// If these messages ever change, `cursor_expired_matches_known_nats_error_strings`
/// is the canary that fails loudly on the next dependency bump.
fn resume_start(revision: u64) -> Result<u64, KvError> {
    crate::protocol::resume_start_sequence(revision).ok_or_else(|| {
        KvError::WatchError("resume revision is u64::MAX; refusing wrap to 0".into())
    })
}

fn is_cursor_expired_error(err: &str) -> bool {
    use std::sync::OnceLock;
    // One Aho-Corasick automaton over all needles: a single pass over the error
    // string regardless of how many needles accumulate as NATS versions reword
    // their messages, vs. one `windows()` scan per needle. Case-insensitivity is
    // baked into the automaton, so no lowercased copy is allocated either.
    static MATCHER: OnceLock<aho_corasick::AhoCorasick> = OnceLock::new();
    MATCHER
        .get_or_init(|| {
            aho_corasick::AhoCorasick::builder()
                .ascii_case_insensitive(true)
                .build([
                    "start sequence",
                    "first sequence",
                    "sequence not found",
                    "too old",
                ])
                .expect("static needle set always compiles")
        })
        .is_match(err)
}

struct NatsKvWatcher {
    kv: Store,
    // `watch_prefixes_from` has no async-nats equivalent (there is no
    // `watch_many_from_revision`), so it hand-builds the multi-filter ordered
    // consumer itself — which needs the raw client (inbox allocation), the
    // JetStream context (stream lookup), and the bucket name (subject filters),
    // same as the reader's scan path.
    client: async_nats::Client,
    js: async_nats::jetstream::Context,
    bucket: String,
}

/// Decode a raw KV stream message (as delivered by a hand-built ordered push
/// consumer) into a [`KvUpdate`] — the same mapping `async-nats`'s `kv::Watch`
/// performs internally for the `watch_*` paths: key from the subject (stripping
/// the `$KV.{bucket}.` prefix), operation from the `KV-Operation` header
/// (absent = Put), revision from the stream sequence in the ACK reply subject.
///
/// Returns `None` for a subject outside the bucket's keyspace, which a
/// subject-filtered consumer should never deliver — skipped rather than
/// surfaced, matching `kv::Watch`'s behavior.
fn kv_message_to_update(
    msg: &async_nats::Message,
    kv_prefix: &str,
    origin: u64,
) -> Option<KvUpdate> {
    let key = msg.subject.strip_prefix(kv_prefix)?.to_string();
    // An unparseable (or absent) ACK subject yields the UNKNOWN version, not a
    // fabricated revision 0: `from_u64(0)` is a *parseable* position that
    // `watch_applied` would adopt as its batch high-water — regressing the
    // persisted cursor to 0 and forcing a full replay on the next restart.
    // `unknown()` is the honest value; the cursor-authority loop skips it.
    let version = msg
        .reply
        .as_deref()
        .and_then(ack_fields)
        .map(|(seq, ts)| {
            VersionToken::from_u64(seq)
                .written_at(ts.map_or(0, |ns| ns / 1_000_000))
                .with_origin(origin)
        })
        .unwrap_or_else(VersionToken::unknown);
    let operation = msg
        .headers
        .as_ref()
        .and_then(|h| h.get("KV-Operation"))
        .map(|v| v.as_str());
    Some(match operation {
        Some("DEL") => KvUpdate::Delete { key, version },
        Some("PURGE") => KvUpdate::Purge { key, version },
        // An empty value is a `delete_with_version` tombstone — a delete, as
        // in `nats_entry_to_kv_update`.
        _ if msg.payload.is_empty() => KvUpdate::Delete { key, version },
        // No header (or an explicit "PUT") is a put — the common case carries
        // no KV-Operation header at all.
        _ => KvUpdate::Put(KvEntry {
            key,
            value: msg.payload.to_vec(),
            version,
        }),
    })
}

impl NatsKvWatcher {
    /// Proactive cursor-expiry detection, REQUIRED before any `*_from` resume.
    ///
    /// NATS does **not** error when an ordered consumer's `ByStartSequence`
    /// falls below the stream's first retained sequence — it silently delivers
    /// from the first available message (pinned against a live nats-server by
    /// `tests/resync.rs::nats_silently_clamps_resume_below_first_seq`). A
    /// silent clamp skips the gap's evicted messages — delete markers
    /// included — without ever taking the `CursorExpired` → resync path, so
    /// expiry MUST be detected by comparing the stream's `first_sequence`
    /// against the resume point before trusting the consumer. The
    /// error-string matching at the consumer-create sites stays as a second
    /// line of defense for server versions that do error.
    ///
    /// Why `first_sequence` is the right boundary: interior (per-subject
    /// history) eviction inside the gap is safe for a last-write-wins fold —
    /// an overwrite-evicted revision implies a LATER revision of the same
    /// subject exists and will be delivered. Lost *deletes* come from head
    /// eviction (stream limits/age), which is exactly what advances
    /// `first_sequence`. (An admin interior purge of a subject can also
    /// destroy a delete marker without moving the head — that is a manual
    /// destructive operation, same trust class as deleting the stream.)
    ///
    /// Head eviction racing the window between this check and consumer
    /// creation is the same exposure any live consumer has against
    /// aggressive retention; the check bounds the silent gap to that
    /// milliseconds-scale window, where the prior behavior left it unbounded.
    ///
    /// Returns the KV stream handle it read, for a caller that creates its
    /// consumer on it.
    ///
    /// It also checks the cursor belongs to THIS stream
    /// ([`crate::protocol::same_incarnation`]): a bucket recreated under the
    /// same name restarts its revisions at 1, so a cursor from the old stream
    /// can sit beyond the new head (the watch would deliver nothing until the
    /// stream outgrows it) or inside the new range (old state spliced under the
    /// new tail), and passes the window check either way.
    async fn check_resume_window(
        &self,
        cursor_origin: Option<u64>,
        revision: u64,
    ) -> Result<async_nats::jetstream::stream::Stream, KvError> {
        let stream = timed(self.js.get_stream(format!("KV_{}", self.bucket)))
            .await?
            .map_err(|e| {
                KvError::OperationFailed(format!("get KV stream for resume check: {e}"))
            })?;
        let info = stream.cached_info();
        let (first, last) = (info.state.first_sequence, info.state.last_sequence);
        // The shared protocol kernels — the same guards the model checkers'
        // Resume transitions execute.
        if !crate::protocol::same_incarnation(cursor_origin, revision, unix_ns(info.created), last)
        {
            warn!(
                revision,
                cursor_origin,
                stream_origin = unix_ns(info.created),
                last_sequence = last,
                "resume cursor belongs to a different incarnation of the stream (the bucket was \
                 deleted and recreated); refusing to resume"
            );
            return Err(KvError::ForeignCursor);
        }
        if !crate::protocol::resume_window_ok(revision, first) {
            warn!(
                revision,
                first_sequence = first,
                "resume cursor is below the stream's first retained sequence; cursor expired"
            );
            return Err(KvError::CursorExpired);
        }
        Ok(stream)
    }

    /// Where to resume after `cursor` (at `revision`): `revision` itself,
    /// unless the log's first retained revision is past it AND that gap can
    /// hold no evicted message ([`gap_holds_no_eviction`]) — then the first
    /// retained revision's predecessor. Every message in such a gap was
    /// superseded by a later write the resume delivers, so resuming past it
    /// is gap-free for a last-write-wins fold, where reporting the cursor as
    /// expired would send an evicting bucket's fold to an artifact restore it
    /// may not be able to run yet (none newer than the node). Needs the time
    /// the cursor's message was written, which a cursor keeps only on a
    /// bucket that evicts, and the server's clock (`ts` in the raw
    /// stream-info reply, NATS 2.10+); without either, `revision`.
    ///
    /// [`gap_holds_no_eviction`]: crate::protocol::gap_holds_no_eviction
    async fn resume_point(&self, cursor: &WatchCursor, revision: u64) -> Result<u64, KvError> {
        let Some(written_ms) = cursor.written_ms() else {
            return Ok(revision);
        };
        let subject = format!("STREAM.INFO.KV_{}", self.bucket);
        let raw: serde_json::Value = timed(self.js.request(subject, &()))
            .await?
            .map_err(|e| KvError::OperationFailed(format!("stream info for resume: {e}")))?;
        let info: async_nats::jetstream::stream::Info = match serde_json::from_value(raw.clone()) {
            Ok(info) => info,
            // An API error reply (or a shape we can't read): no shortcut; the
            // window check reports what it finds.
            Err(_) => return Ok(revision),
        };
        let first = info.state.first_sequence;
        if crate::protocol::resume_window_ok(revision, first) {
            return Ok(revision);
        }
        let Some(now_ms) = raw
            .get("ts")
            .and_then(serde_json::Value::as_str)
            .and_then(|ts| {
                time::OffsetDateTime::parse(ts, &time::format_description::well_known::Rfc3339).ok()
            })
            .map(unix_ms)
        else {
            return Ok(revision);
        };
        let max_age_ms = u64::try_from(info.config.max_age.as_millis()).unwrap_or(u64::MAX);
        let age_ms = now_ms.saturating_sub(written_ms);
        if !crate::protocol::gap_holds_no_eviction(
            evicts_only_by_age(&info.config),
            max_age_ms,
            age_ms,
        ) {
            return Ok(revision);
        }
        let resume = first.saturating_sub(1);
        info!(
            revision,
            first_sequence = first,
            cursor_age_ms = age_ms,
            max_age_ms,
            "every message between the cursor and the first retained one was superseded \
             (none is old enough to have aged out); resuming from the first retained"
        );
        Ok(resume.max(revision))
    }

    /// Create a resume consumer (or watch) for `revision`, the ONE way every
    /// `*_from` path does it: the window checked before creation
    /// ([`check_resume_window`](Self::check_resume_window); `create` gets the
    /// stream handle it read), a creation error that names the sequence
    /// problem classified as [`KvError::CursorExpired`] (servers that do
    /// error on a compacted start), and the window re-checked AFTER the
    /// consumer exists — head eviction between the check and the creation
    /// would otherwise clamp silently. `scope` is for the log line. Returns the
    /// consumer and the incarnation of the stream it was created on, which its
    /// updates are stamped with.
    async fn create_resume<T, E, F, Fut>(
        &self,
        cursor_origin: Option<u64>,
        revision: u64,
        scope: &(dyn std::fmt::Debug + Sync),
        create: F,
    ) -> Result<(T, u64), KvError>
    where
        E: std::fmt::Display,
        F: FnOnce(async_nats::jetstream::stream::Stream) -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
    {
        let stream = self.check_resume_window(cursor_origin, revision).await?;
        let origin = unix_ns(stream.cached_info().created);
        let created = match timed(create(stream)).await? {
            Ok(c) => c,
            Err(e) => {
                let err = e.to_string();
                if is_cursor_expired_error(&err) {
                    warn!(revision, ?scope, error = %err, "cursor expired at consumer creation");
                    return Err(KvError::CursorExpired);
                }
                return Err(KvError::WatchError(err));
            }
        };
        self.check_resume_window(cursor_origin, revision).await?;
        Ok((created, origin))
    }
}

/// Whether a KV stream's retention can evict a key's CURRENT value — not just
/// history its own later revisions superseded. Any of these can:
/// - `max_age`: every message ages out, the newest revision of a key included.
/// - per-message TTLs (`allow_msg_ttl`): a key's value can carry its own expiry.
/// - `discard: old` under a byte or message limit: the oldest messages go when
///   the stream fills, whether or not they are still current.
///
/// `discard: new` rejects writes at the limit instead of evicting, and the
/// per-subject history limit only drops superseded revisions, so neither
/// counts. When this returns false, a key missing from the bucket was deleted;
/// when it returns true, it may simply have aged out.
fn evicts_current_values(config: &async_nats::jetstream::stream::Config) -> bool {
    !config.max_age.is_zero() || evicts_other_than_by_age(config)
}

/// Current values go only by age: `max_age`, and neither per-message TTLs nor
/// a `discard: old` limit.
fn evicts_only_by_age(config: &async_nats::jetstream::stream::Config) -> bool {
    !config.max_age.is_zero() && !evicts_other_than_by_age(config)
}

fn evicts_other_than_by_age(config: &async_nats::jetstream::stream::Config) -> bool {
    use async_nats::jetstream::stream::DiscardPolicy as NatsDiscard;
    config.allow_message_ttl
        || (config.discard == NatsDiscard::Old && (config.max_bytes > 0 || config.max_messages > 0))
}

#[async_trait]
impl KvWatcher for NatsKvWatcher {
    async fn watch_all(&self, tx: Sender<KvUpdate>) -> Result<(), KvError> {
        // `watch_with_history` (DeliverPolicy::LastPerSubject), NOT `watch_all`
        // (DeliverPolicy::New): the trait contract is state-sync — current value
        // of every key first, then live updates. async-nats's `watch_all` only
        // delivers messages published AFTER the consumer exists, which would
        // leave a no-cursor consumer empty until keys happen to change.
        //
        // Bound the watch *setup* with `timed()` for the same reason every KV op
        // is bounded: a half-dead (CLOSE_WAIT) NATS connection parks this await
        // forever instead of failing. The streaming drain in `stream_watch` is
        // intentionally unbounded (a watch is long-lived), but establishing it
        // must not be able to hang a reconnecting caller.
        let (origin, evicts) = stream_origin_and_evicts(&self.js, &self.bucket).await?;
        warn_raw_watch(&self.bucket, evicts);
        let watcher = timed(self.kv.watch_with_history(">"))
            .await?
            .map_err(|e| KvError::WatchError(e.to_string()))?;
        stream_watch(watcher, &tx, origin).await
    }

    async fn watch_prefix(&self, prefix: &str, tx: Sender<KvUpdate>) -> Result<(), KvError> {
        // Use native NATS subject-based filtering. KV key "node.abc" maps to
        // subject "$KV.BUCKET.node.abc", and ">" is the multi-level wildcard.
        // `_with_history` for the same state-sync contract as `watch_all`.
        let nats_key = format!("{prefix}>");
        let (origin, evicts) = stream_origin_and_evicts(&self.js, &self.bucket).await?;
        warn_raw_watch(&self.bucket, evicts);
        let watcher = timed(self.kv.watch_with_history(&nats_key))
            .await?
            .map_err(|e| KvError::WatchError(e.to_string()))?;
        stream_watch(watcher, &tx, origin).await
    }

    async fn watch_prefixes(&self, prefixes: &[&str], tx: Sender<KvUpdate>) -> Result<(), KvError> {
        if prefixes.is_empty() {
            // Nothing to watch. Critically, do NOT fall through to `watch_many`
            // with an empty filter set — an unfiltered ordered consumer would
            // watch the WHOLE bucket, the opposite of a scoped watch.
            return Ok(());
        }
        // ONE multi-filter consumer for every prefix (NATS 2.10 `filter_subjects`)
        // rather than one consumer per prefix. `watch_many_with_history` builds a
        // single ordered push consumer with `filter_subjects = [{p}> ...]` and
        // yields the same `Entry` stream as `watch`, so `stream_watch` is reused
        // verbatim. This is the per-stream-consumer-count fix: a node scoped to N
        // prefixes costs 1 consumer, not N. `_with_history` for the same
        // state-sync contract as `watch_all`.
        let keys: Vec<String> = prefixes.iter().map(|p| format!("{p}>")).collect();
        let (origin, evicts) = stream_origin_and_evicts(&self.js, &self.bucket).await?;
        warn_raw_watch(&self.bucket, evicts);
        let watcher = timed(self.kv.watch_many_with_history(keys))
            .await?
            .map_err(|e| KvError::WatchError(e.to_string()))?;
        stream_watch(watcher, &tx, origin).await
    }

    async fn watch_all_from(
        &self,
        cursor: &WatchCursor,
        tx: Sender<KvUpdate>,
    ) -> Result<(), KvError> {
        let revision = match cursor.as_u64() {
            Some(rev) if rev > 0 => rev,
            _ => return crate::kv::internal_watch(self.watch_all(tx)).await,
        };
        let revision = self.resume_point(cursor, revision).await?;
        let start = resume_start(revision)?;
        let (watcher, origin) = self
            .create_resume(cursor.origin(), revision, &"all", |_| {
                self.kv.watch_all_from_revision(start)
            })
            .await?;

        info!(revision, "resumed watch from cursor");
        // The LIVE floor guard takes over from here: in-band gapped-delivery
        // checks plus a no-traffic backstop, so retention overrunning this
        // watch mid-stream fail-stops into the restart→resync repair path
        // instead of silently skipping evicted deletes (model:
        // tests/model_live_watch.rs).
        stream_watch_floor_guarded(watcher, &tx, revision, origin, &self.js, &self.bucket).await
    }

    async fn watch_prefix_from(
        &self,
        prefix: &str,
        cursor: &WatchCursor,
        tx: Sender<KvUpdate>,
    ) -> Result<(), KvError> {
        let revision = match cursor.as_u64() {
            Some(rev) if rev > 0 => rev,
            _ => return crate::kv::internal_watch(self.watch_prefix(prefix, tx)).await,
        };
        let revision = self.resume_point(cursor, revision).await?;
        let nats_key = format!("{prefix}>");
        let start = resume_start(revision)?;
        let (watcher, origin) = self
            .create_resume(cursor.origin(), revision, &prefix, |_| {
                self.kv.watch_from_revision(&nats_key, start)
            })
            .await?;

        info!(revision, prefix, "resumed prefix watch from cursor");
        stream_watch(watcher, &tx, origin).await
    }

    async fn watch_prefixes_from(
        &self,
        prefixes: &[&str],
        cursor: &WatchCursor,
        tx: Sender<KvUpdate>,
    ) -> Result<(), KvError> {
        use async_nats::jetstream::consumer::{DeliverPolicy, ReplayPolicy, push};

        if prefixes.is_empty() {
            // Same guard as watch_prefixes: an empty filter set must not become
            // an unfiltered whole-bucket consumer.
            return Ok(());
        }
        let revision = match cursor.as_u64() {
            Some(rev) if rev > 0 => rev,
            _ => return crate::kv::internal_watch(self.watch_prefixes(prefixes, tx)).await,
        };
        let revision = self.resume_point(cursor, revision).await?;

        // async-nats has `watch_many` (multi-filter) and `watch_from_revision`
        // (seek) but no combination of the two, so build the multi-filter
        // ordered push consumer ourselves — the exact consumer
        // `watch_many_with_deliver_policy` would build, with
        // `ByStartSequence(cursor+1)` for the delta seek. The ordered-consumer
        // machinery (gap detection, auto-recreate from the last delivered
        // sequence) comes with `OrderedConfig` for free.
        let bucket = self.bucket.as_str();
        let kv_prefix = format!("$KV.{bucket}.");
        let filter_subjects: Vec<String> = prefixes
            .iter()
            .map(|p| format!("{kv_prefix}{p}>"))
            .collect();

        let start_sequence = resume_start(revision)?;
        let config = push::OrderedConfig {
            deliver_subject: self.client.new_inbox(),
            description: Some("kv multi-prefix resume consumer".to_string()),
            filter_subjects,
            replay_policy: ReplayPolicy::Instant,
            deliver_policy: DeliverPolicy::ByStartSequence { start_sequence },
            ..Default::default()
        };
        let (consumer, origin) = self
            .create_resume(cursor.origin(), revision, &prefixes, |stream| async move {
                stream.create_consumer(config).await
            })
            .await?;

        let mut messages = timed(consumer.messages())
            .await?
            .map_err(|e| KvError::WatchError(e.to_string()))?;

        info!(
            revision,
            ?prefixes,
            "resumed multi-prefix watch from cursor"
        );
        while let Some(msg) = messages.next().await {
            match msg {
                Ok(msg) => {
                    // A subject-filtered consumer only delivers in-keyspace
                    // subjects; `None` here would be a server bug, skipped to
                    // match kv::Watch's tolerance.
                    let Some(update) = kv_message_to_update(&msg, &kv_prefix, origin) else {
                        continue;
                    };
                    if tx.send(update).await.is_err() {
                        debug!("watch receiver closed");
                        break;
                    }
                }
                Err(e) => {
                    error!(error = %e, "NATS KV multi-prefix watch error");
                    return Err(KvError::WatchError(e.to_string()));
                }
            }
        }
        if tx.is_closed() {
            return Ok(());
        }
        Err(watch_ended())
    }

    async fn retention(&self) -> Result<Option<Retention>, KvError> {
        // Fresh stream info, not a cached handle: the expiry repair decides
        // from this whether the key listing can be trusted, so it must reflect
        // the bucket's config now (an operator can edit a live stream), and
        // `first_revision` gates an artifact's freshness.
        let stream = timed(self.js.get_stream(format!("KV_{}", self.bucket)))
            .await?
            .map_err(|e| KvError::OperationFailed(format!("get KV stream for retention: {e}")))?;
        let info = stream.cached_info();
        Ok(Some(Retention {
            evicts_current_values: evicts_current_values(&info.config),
            first_revision: info.state.first_sequence,
            last_revision: info.state.last_sequence,
            incarnation: Some(unix_ns(info.created)),
        }))
    }

    async fn log_range(&self) -> Result<Option<LogRange>, KvError> {
        let stream = timed(self.js.get_stream(format!("KV_{}", self.bucket)))
            .await?
            .map_err(|e| KvError::OperationFailed(format!("get KV stream for log range: {e}")))?;
        let state = &stream.cached_info().state;
        Ok(Some(LogRange {
            first: state.first_sequence,
            last: state.last_sequence,
        }))
    }
}

struct NatsKvWriterImpl {
    kv: Store,
}

#[async_trait]
impl KvWriter for NatsKvWriterImpl {
    async fn put(&self, key: &str, value: &[u8]) -> Result<VersionToken, KvError> {
        let rev = timed(self.kv.put(key, value.to_vec().into()))
            .await?
            .map_err(|e| KvError::OperationFailed(e.to_string()))?;
        Ok(VersionToken::from_u64(rev))
    }

    async fn delete(&self, key: &str) -> Result<bool, KvError> {
        // NATS delete doesn't tell us if key existed, so we always return true
        timed(self.kv.delete(key))
            .await?
            .map_err(|e| KvError::OperationFailed(e.to_string()))?;
        Ok(true)
    }

    async fn create(&self, key: &str, value: &[u8]) -> Result<VersionToken, KvError> {
        use async_nats::jetstream::kv::CreateErrorKind;
        timed(self.kv.create(key, value.to_vec().into()))
            .await?
            .map(VersionToken::from_u64)
            .map_err(|e| {
                if e.kind() == CreateErrorKind::AlreadyExists {
                    KvError::AlreadyExists
                } else {
                    KvError::OperationFailed(e.to_string())
                }
            })
    }

    async fn update(
        &self,
        key: &str,
        value: &[u8],
        expected: &VersionToken,
    ) -> Result<VersionToken, KvError> {
        use async_nats::jetstream::kv::UpdateErrorKind;
        let rev = expected.as_u64().ok_or_else(|| {
            KvError::OperationFailed("invalid version token for NATS update".into())
        })?;
        timed(self.kv.update(key, value.to_vec().into(), rev))
            .await?
            .map(VersionToken::from_u64)
            .map_err(|e| {
                if e.kind() == UpdateErrorKind::WrongLastRevision {
                    KvError::RevisionMismatch
                } else {
                    KvError::OperationFailed(e.to_string())
                }
            })
    }

    async fn delete_with_version(
        &self,
        key: &str,
        expected: &VersionToken,
    ) -> Result<bool, KvError> {
        use async_nats::jetstream::kv::UpdateErrorKind;
        let rev = expected.as_u64().ok_or_else(|| {
            KvError::OperationFailed("invalid version token for NATS delete".into())
        })?;
        // Write empty value with CAS — logically deletes while preserving conflict detection
        timed(self.kv.update(key, Vec::new().into(), rev))
            .await?
            .map(|_| true)
            .map_err(|e| {
                if e.kind() == UpdateErrorKind::WrongLastRevision {
                    KvError::RevisionMismatch
                } else {
                    KvError::OperationFailed(e.to_string())
                }
            })
    }
}

#[async_trait]
impl KvPurge for NatsKvWriterImpl {
    async fn purge(&self, key: &str) -> Result<(), KvError> {
        // Rollup purge (`Nats-Rollup: sub`): drops all prior revisions of the
        // subject, reclaiming bytes against `max_bytes` — unlike `delete`, which
        // only appends a marker. Idempotent: purging an absent key is a no-op.
        timed(self.kv.purge(key))
            .await?
            .map_err(|e| KvError::OperationFailed(e.to_string()))?;
        Ok(())
    }
}

impl std::fmt::Debug for NatsConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsConnection")
            .field("url", &self.config.url)
            // `Acquire` to match every other read of `healthy` — a `Relaxed`
            // outlier here reads like a deliberate exception during an atomics
            // audit, and the fmt path is far too cold for the ordering to cost
            // anything.
            .field("healthy", &self.healthy.load(Ordering::Acquire))
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_current_values_classifies_retention() {
        use async_nats::jetstream::stream::{Config, DiscardPolicy as NatsDiscard};
        let kv = |f: fn(&mut Config)| {
            // KV defaults: discard:new, unlimited age, per-subject history.
            let mut c = Config {
                max_messages_per_subject: 1,
                discard: NatsDiscard::New,
                ..Default::default()
            };
            f(&mut c);
            evicts_current_values(&c)
        };
        assert!(
            !kv(|_| {}),
            "history-only eviction drops superseded revisions only"
        );
        assert!(
            !kv(|c| c.max_bytes = 1 << 20),
            "discard:new rejects at the limit"
        );
        assert!(kv(|c| c.max_age = Duration::from_secs(60)), "max_age");
        assert!(kv(|c| c.allow_message_ttl = true), "per-message TTLs");
        assert!(
            kv(|c| {
                c.discard = NatsDiscard::Old;
                c.max_bytes = 1 << 20;
            }),
            "discard:old under a byte limit"
        );
        assert!(
            kv(|c| {
                c.discard = NatsDiscard::Old;
                c.max_messages = 100;
            }),
            "discard:old under a message limit"
        );
        assert!(
            !kv(|c| {
                c.discard = NatsDiscard::Old;
                c.max_bytes = -1;
                c.max_messages = -1;
            }),
            "discard:old with no limit has nothing to discard"
        );
    }

    #[test]
    fn raw_create_success_has_no_error() {
        // A successful STREAM.CREATE echoes back the stream config, no "error".
        let payload = br#"{"type":"io.nats.jetstream.api.v1.stream_create_response","config":{"name":"KV_certs"}}"#;
        assert_eq!(
            classify_raw_create_response(payload),
            RawCreateOutcome::Created
        );
    }

    #[test]
    fn raw_create_swallows_stream_already_exists() {
        // 10058 = stream name already in use → the bucket already exists, OK.
        let payload =
            br#"{"error":{"code":400,"err_code":10058,"description":"stream name already in use"}}"#;
        assert_eq!(
            classify_raw_create_response(payload),
            RawCreateOutcome::AlreadyExists
        );
    }

    #[test]
    fn raw_create_swallows_stream_limit() {
        // Synadia Cloud returns 400 + "maximum number of streams" at the limit,
        // but the bucket may already exist — treat as non-fatal.
        let payload =
            br#"{"error":{"code":400,"description":"maximum number of streams reached"}}"#;
        assert_eq!(
            classify_raw_create_response(payload),
            RawCreateOutcome::StreamLimit
        );
    }

    #[test]
    fn raw_create_stream_limit_by_code_or_reworded_text() {
        for payload in [
            &br#"{"error":{"code":400,"err_code":10027,"description":"stream limit hit"}}"#[..],
            br#"{"error":{"code":400,"description":"Maximum Number Of Streams reached"}}"#,
        ] {
            assert_eq!(
                classify_raw_create_response(payload),
                RawCreateOutcome::StreamLimit
            );
        }
    }

    #[test]
    fn raw_create_propagates_unknown_error() {
        // Any other JetStream error is fatal and must surface code + description.
        let payload = br#"{"error":{"code":403,"description":"insufficient permissions"}}"#;
        match classify_raw_create_response(payload) {
            RawCreateOutcome::Failed { code, description } => {
                assert_eq!(code, 403);
                assert_eq!(description, "insufficient permissions");
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[test]
    fn raw_create_400_without_stream_limit_is_fatal() {
        // A bare 400 that isn't the stream-limit message must NOT be swallowed,
        // otherwise a genuine bad-config rejection would masquerade as success.
        let payload = br#"{"error":{"code":400,"description":"invalid stream config"}}"#;
        match classify_raw_create_response(payload) {
            RawCreateOutcome::Failed { code, description } => {
                assert_eq!(code, 400);
                assert!(description.contains("invalid stream config"));
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[test]
    fn raw_create_unparseable_payload_is_treated_as_success() {
        // The caller re-verifies with get_key_value, so a garbled body must not
        // be reported as a hard failure here.
        assert_eq!(
            classify_raw_create_response(b"not json at all"),
            RawCreateOutcome::Created
        );
    }

    #[test]
    fn ack_subject_legacy_format() {
        // $JS.ACK.<stream>.<consumer>.<delivered>.<stream_seq>.<consumer_seq>.<ts>.<pending>
        let reply = "$JS.ACK.KV_certs.cons.1.42.7.1700000000000000000.0";
        assert_eq!(stream_sequence_from_ack(reply), Some(42));
    }

    #[test]
    fn ack_subject_modern_format_with_domain_and_account() {
        // $JS.ACK.<domain>.<account>.<stream>.<consumer>.<delivered>.<stream_seq>.<consumer_seq>.<ts>.<pending>
        let reply = "$JS.ACK.hub.AABBCC.KV_certs.cons.1.42.7.1700000000000000000.0";
        assert_eq!(stream_sequence_from_ack(reply), Some(42));
    }

    #[test]
    fn ack_subject_modern_format_with_trailing_token() {
        // Some servers append a random trailing token (12 tokens total).
        let reply = "$JS.ACK.hub.AABBCC.KV_certs.cons.1.99.7.1700000000000000000.0.rng";
        assert_eq!(stream_sequence_from_ack(reply), Some(99));
    }

    #[test]
    fn ack_subject_last_token_is_not_the_sequence() {
        // Regression guard: the final token is num_pending, never the sequence.
        // The old code returned this (0), corrupting every scanned entry's version.
        let reply = "$JS.ACK.KV_certs.cons.1.42.7.1700000000000000000.0";
        assert_ne!(stream_sequence_from_ack(reply), Some(0));
    }

    #[test]
    fn ack_subject_rejects_garbage() {
        assert_eq!(stream_sequence_from_ack(""), None);
        assert_eq!(stream_sequence_from_ack("not.an.ack.subject"), None);
        assert_eq!(stream_sequence_from_ack("$JS.ACK.too.few.tokens"), None);
        // Right shape, non-numeric sequence field.
        assert_eq!(stream_sequence_from_ack("$JS.ACK.s.c.1.notnum.7.0.0"), None);
    }

    #[test]
    fn cursor_expired_matches_known_nats_error_strings() {
        // These substrings come from async-nats error messages. If the library
        // rewrites them, watch_all_from would return WatchError instead of
        // CursorExpired, breaking callers that fall back to watch_all() on expiry.
        assert!(is_cursor_expired_error(
            "consumer start sequence is too old"
        ));
        assert!(is_cursor_expired_error("first sequence is 42, requested 1"));
        assert!(is_cursor_expired_error("sequence not found in stream"));
        // "too old" on its own (no "sequence" wording) must still be caught.
        assert!(is_cursor_expired_error("requested revision is too old"));
        // Case-insensitive: a capitalization change upstream must not slip past.
        assert!(is_cursor_expired_error("Consumer Start Sequence Too Old"));
        assert!(!is_cursor_expired_error("connection refused"));
        assert!(!is_cursor_expired_error("permission denied"));
        assert!(!is_cursor_expired_error("stream not found"));
    }

    fn raw_kv_msg(
        subject: &str,
        reply: Option<&str>,
        payload: &[u8],
        op: Option<&str>,
    ) -> async_nats::Message {
        let headers = op.map(|op| {
            let mut h = async_nats::HeaderMap::new();
            h.insert("KV-Operation", op);
            h
        });
        async_nats::Message {
            subject: subject.to_string().into(),
            reply: reply.map(|r| r.to_string().into()),
            payload: payload.to_vec().into(),
            headers,
            status: None,
            description: None,
            length: 0,
        }
    }

    const ACK_42: &str = "$JS.ACK.KV_certs.cons.1.42.7.1700000000000000000.0";

    #[test]
    fn kv_message_decodes_put_without_operation_header() {
        // The common case: a put carries no KV-Operation header at all.
        let msg = raw_kv_msg("$KV.certs.node.a", Some(ACK_42), b"v1", None);
        match kv_message_to_update(&msg, "$KV.certs.", 7).expect("in keyspace") {
            KvUpdate::Put(e) => {
                assert_eq!(e.key, "node.a");
                assert_eq!(e.value, b"v1");
                assert_eq!(e.version.as_u64(), Some(42));
            }
            other => panic!("expected Put, got {other:?}"),
        }
    }

    #[test]
    fn kv_message_decodes_delete_and_purge_markers() {
        let msg = raw_kv_msg("$KV.certs.node.a", Some(ACK_42), b"", Some("DEL"));
        assert!(matches!(
            kv_message_to_update(&msg, "$KV.certs.", 7).expect("in keyspace"),
            KvUpdate::Delete { ref key, ref version } if key == "node.a" && version.as_u64() == Some(42)
        ));

        let msg = raw_kv_msg("$KV.certs.node.a", Some(ACK_42), b"", Some("PURGE"));
        assert!(matches!(
            kv_message_to_update(&msg, "$KV.certs.", 7).expect("in keyspace"),
            KvUpdate::Purge { ref key, .. } if key == "node.a"
        ));
    }

    /// A `delete_with_version` tombstone (empty-value Put) decodes as a
    /// delete carrying its revision, so the fold drops the key exactly as
    /// `get`/`scan`/`keys` do.
    #[test]
    fn kv_message_empty_value_is_a_delete() {
        let msg = raw_kv_msg("$KV.certs.node.a", Some(ACK_42), b"", None);
        match kv_message_to_update(&msg, "$KV.certs.", 7) {
            Some(KvUpdate::Delete { key, version }) => {
                assert_eq!(key, "node.a");
                assert_eq!(version.as_u64(), Some(42), "the tombstone's own revision");
            }
            other => panic!("expected Delete, got {other:?}"),
        }
    }

    #[test]
    fn kv_message_outside_keyspace_is_skipped() {
        // A subject-filtered consumer should never deliver this; the decode
        // skips rather than mis-keys it.
        let msg = raw_kv_msg("$KV.other.node.a", Some(ACK_42), b"v", None);
        assert!(kv_message_to_update(&msg, "$KV.certs.", 7).is_none());
    }

    #[test]
    fn kv_message_without_reply_gets_unknown_version() {
        // No ACK reply subject → revision unparseable → the UNKNOWN token,
        // never a fabricated revision 0. A parseable `Some(0)` would be
        // adopted by watch_applied as a real batch high-water and regress
        // the persisted cursor to 0 (full replay on next restart); unknown
        // is skipped by the cursor-authority loop instead.
        let msg = raw_kv_msg("$KV.certs.node.a", None, b"v", None);
        match kv_message_to_update(&msg, "$KV.certs.", 7).expect("in keyspace") {
            KvUpdate::Put(e) => {
                assert!(e.version.is_unknown());
                assert_eq!(e.version.as_u64(), None);
            }
            other => panic!("expected Put, got {other:?}"),
        }
    }

    #[test]
    fn raw_create_already_exists_when_10058_in_code_field() {
        // Some Synadia Cloud deployments echo 10058 in `code` rather than
        // `err_code`. Both paths must return AlreadyExists, not Failed.
        let payload = br#"{"error":{"code":10058,"description":"stream name already in use"}}"#;
        assert_eq!(
            classify_raw_create_response(payload),
            RawCreateOutcome::AlreadyExists
        );
    }

    #[test]
    fn raw_create_error_without_code_defaults_to_zero() {
        // Defensive: a malformed error object still classifies as Failed rather
        // than silently passing, with code defaulting to 0.
        let payload = br#"{"error":{"description":"mystery"}}"#;
        match classify_raw_create_response(payload) {
            RawCreateOutcome::Failed { code, description } => {
                assert_eq!(code, 0);
                assert_eq!(description, "mystery");
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }
}

/// The integration tests' `nats-server` harness, shared rather than copied.
#[cfg(test)]
#[path = "../tests/common/nats.rs"]
mod test_nats;

/// Live-server conformance tests for the floor guard
/// ([`stream_watch_floor_guarded`]) — these drive the guarded loop DIRECTLY
/// with a deliberately clamped `Watch`, which reproduces exactly the state
/// retention leaves behind when it overruns a live consumer (the watcher
/// methods' resume-time checks can't be raced deterministically from
/// outside, but the guarded loop neither knows nor cares how its watch got
/// clamped). Spawns a throwaway `nats-server` (the shared `tests/common`
/// harness).
#[cfg(test)]
mod floor_guard_tests {
    use super::test_nats::TestNats;
    use super::*;

    /// `(js, kv store)` with five revisions across five subjects (history 1).
    async fn seeded_bucket(
        url: &str,
    ) -> (
        async_nats::jetstream::Context,
        async_nats::jetstream::kv::Store,
    ) {
        let client = async_nats::connect(url).await.unwrap();
        let js = async_nats::jetstream::new(client);
        let kv = js
            .create_key_value(async_nats::jetstream::kv::Config {
                bucket: "guard".into(),
                history: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        for i in 1..=5u8 {
            kv.put(format!("k{i}"), vec![i].into()).await.unwrap();
        }
        (js, kv)
    }

    /// `KvPurge::purge` must reclaim bytes against `max_bytes` — unlike
    /// `delete`/`delete_with_version`, which only append markers. This is the
    /// in-repo twin of the "does purge actually free bytes?" gate: fill a
    /// bucket, purge half the keys, assert the stream's byte count drops.
    #[tokio::test(flavor = "multi_thread")]
    async fn purge_reclaims_bytes() {
        use crate::kv::KvPurge;

        let server = TestNats::start().await;
        let client = async_nats::connect(&server.url).await.unwrap();
        let js = async_nats::jetstream::new(client);
        let kv = js
            .create_key_value(async_nats::jetstream::kv::Config {
                bucket: "purge".into(),
                history: 1,
                ..Default::default()
            })
            .await
            .unwrap();

        // Fill with sizable values across many distinct keys.
        let val = vec![b'x'; 4096];
        for i in 0..50u32 {
            kv.put(format!("k{i}"), val.clone().into()).await.unwrap();
        }
        let before = js
            .get_stream("KV_purge")
            .await
            .unwrap()
            .info()
            .await
            .unwrap()
            .state
            .bytes;

        // Purge half the keys through the KvPurge impl.
        let writer = NatsKvWriterImpl { kv: kv.clone() };
        for i in 0..25u32 {
            writer.purge(&format!("k{i}")).await.unwrap();
        }

        // Purge is a rollup: prior revisions of each subject are removed, so the
        // stream's byte count must fall. (A residual purge marker may remain per
        // subject — far smaller than the 4KiB value — so we assert a strict drop,
        // not zero.) Poll briefly in case the server reflects reclamation async.
        let mut after = before;
        for _ in 0..20 {
            after = js
                .get_stream("KV_purge")
                .await
                .unwrap()
                .info()
                .await
                .unwrap()
                .state
                .bytes;
            if after < before {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            after < before,
            "purge must reclaim bytes: before={before} after={after}"
        );

        // Purge is idempotent: re-purging an absent key is not an error.
        writer.purge("k0").await.unwrap();
    }

    /// TRUE POSITIVE: the watch was clamped past evicted revisions (purge
    /// advanced first_seq beyond the frontier) — the first gapped delivery
    /// must trip the guard BEFORE the entry is processed, never silently
    /// folding past the lost range. This is the live twin of the model's
    /// `GuardRepair`-only-progress gate.
    #[tokio::test(flavor = "multi_thread")]
    async fn gapped_delivery_with_advanced_floor_trips() {
        let server = TestNats::start().await;
        let (js, kv) = seeded_bucket(&server.url).await;

        // Evict revisions 1-3 outright: first_sequence becomes 4.
        let mut stream = js.get_stream("KV_guard").await.unwrap();
        stream.purge().sequence(4).await.unwrap();
        assert_eq!(stream.info().await.unwrap().state.first_sequence, 4);

        // A consumer resuming from revision 1 gets CLAMPED to revision 4
        // (NATS's silent skip, pinned by tests/resync.rs). Hand that watch
        // to the guarded loop as a live consumer whose retention just
        // overran it.
        let watch = kv.watch_all_from_revision(2).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });

        // The 5s bound pins IN-BAND detection: the trip must come from the
        // gapped-delivery check itself, not the 30s no-traffic backstop. A
        // regression to periodic-only detection (the design the model
        // checker rejected — catch-up between probes erases the evidence)
        // fails this bound.
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            stream_watch_floor_guarded(
                watch,
                &tx,
                1,
                stream_origin(&js, "guard").await.unwrap(),
                &js,
                "guard",
            ),
        )
        .await
        .expect("the trip must be IN-BAND (immediate), not backstop-paced")
        .expect_err("a gapped delivery over an advanced floor must trip");
        // Reported as an expired cursor so `watch_applied` repairs it in
        // process through the same path as a resume-time expiry.
        assert!(matches!(err, KvError::CursorExpired), "{err:?}");
        drop(tx);
        let _ = drain.await;
    }

    /// A bucket recreated under a LIVE watch: the guarded loop is told the
    /// incarnation the watch attached to, and the stream now has another
    /// (here: the watch claims a creation time the stream does not have). The
    /// first probe that reads the stream ends the watch as a foreign cursor,
    /// which `watch_applied` repairs — the ordered consumer would otherwise
    /// carry on from the old position in the new stream, silently.
    #[tokio::test(flavor = "multi_thread")]
    async fn recreated_stream_trips_the_live_guard() {
        let server = TestNats::start().await;
        let (js, kv) = seeded_bucket(&server.url).await;
        let origin = stream_origin(&js, "guard").await.unwrap();

        // A gapped delivery (resume claims revision 1, first delivery is 3).
        let watch = kv.watch_all_from_revision(3).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            stream_watch_floor_guarded(watch, &tx, 1, origin + 1, &js, "guard"),
        )
        .await
        .expect("the in-band check must trip immediately")
        .expect_err("another incarnation must end the watch");
        assert!(matches!(err, KvError::ForeignCursor), "{err:?}");

        // The same watch against its own incarnation is not tripped by it.
        let watch = kv.watch_all_from_revision(3).await.unwrap();
        let (tx2, mut rx2) = tokio::sync::mpsc::channel(64);
        let guard = tokio::spawn(async move {
            stream_watch_floor_guarded(watch, &tx2, 1, origin, &js, "guard").await
        });
        let first = tokio::time::timeout(Duration::from_secs(5), rx2.recv())
            .await
            .expect("delivers")
            .expect("alive");
        assert_eq!(first.version().as_u64(), Some(3));
        assert_eq!(first.version().origin(), Some(origin), "stamped");
        guard.abort();
        drop(tx);
        let _ = drain.await;
    }

    /// NO FALSE POSITIVE: interior (per-subject) eviction also gaps the
    /// delivered revisions, but the floor stays at or below the frontier —
    /// benign for a last-write-wins fold, and the guard must let it
    /// through. (Every existing bootstrap e2e also rides this path on its
    /// resume; this pins the discrimination explicitly.)
    #[tokio::test(flavor = "multi_thread")]
    async fn benign_interior_gap_passes() {
        let server = TestNats::start().await;
        let (js, kv) = seeded_bucket(&server.url).await;

        // Overwrite k2 and k3: revisions 2 and 3 are interior-evicted
        // (history 1), revisions 6 and 7 replace them. first_sequence stays
        // 1 (k1's revision is retained).
        kv.put("k2", vec![22].into()).await.unwrap();
        kv.put("k3", vec![33].into()).await.unwrap();
        let mut stream = js.get_stream("KV_guard").await.unwrap();
        assert_eq!(stream.info().await.unwrap().state.first_sequence, 1);

        // Resume from revision 1: deliveries jump 2 and 3 — gapped, benign.
        let watch = kv.watch_all_from_revision(2).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let guard = tokio::spawn(async move {
            stream_watch_floor_guarded(
                watch,
                &tx,
                1,
                stream_origin(&js, "guard").await.unwrap(),
                &js,
                "guard",
            )
            .await
        });

        let mut got = Vec::new();
        while got.len() < 4 {
            let update = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("deliveries continue past benign gaps")
                .expect("watch alive");
            got.push(update.version().as_u64().unwrap());
        }
        assert_eq!(got, vec![4, 5, 6, 7], "interior gaps jumped, tail dense");
        guard.abort(); // endless live watch; the assertion above is the test
    }

    /// `retention()` reads the live stream: `discard: old` under a byte limit
    /// and `max_age` both evict current values; the default `discard: new`
    /// bucket does not. `first_revision` tracks the stream's head.
    #[tokio::test(flavor = "multi_thread")]
    async fn retention_reports_current_value_eviction() {
        let server = TestNats::start().await;
        let conn = crate::NatsConnection::new(crate::NatsConnectionConfig {
            url: server.url.clone(),
            creds: None,
            creds_file: None,
        });
        conn.connect().await.unwrap();
        let open = |name: &str, max_age, discard| StoreConfig {
            name: name.to_string(),
            max_age,
            max_bytes: Some(1 << 20),
            discard,
            ..Default::default()
        };

        let config = conn
            .store_with_config(open("config", None, DiscardPolicy::New))
            .await
            .unwrap();
        let log = conn
            .store_with_config(open("log", None, DiscardPolicy::Old))
            .await
            .unwrap();
        let aged = conn
            .store_with_config(open(
                "aged",
                Some(Duration::from_secs(3600)),
                DiscardPolicy::New,
            ))
            .await
            .unwrap();

        let r = |s: &Arc<dyn KvStore>| {
            let w = s.watcher().unwrap();
            async move {
                w.retention()
                    .await
                    .unwrap()
                    .expect("NATS reports retention")
            }
        };
        assert!(
            !r(&config).await.evicts_current_values,
            "discard:new never evicts"
        );
        assert!(
            r(&log).await.evicts_current_values,
            "discard:old under max_bytes"
        );
        assert!(r(&aged).await.evicts_current_values, "max_age");

        // The two inputs no StoreConfig expresses, set on live streams:
        // per-message TTLs, and discard:old under a message-count limit.
        let raw = async_nats::connect(&server.url).await.unwrap();
        let js = async_nats::jetstream::new(raw);
        let ttl = conn
            .store_with_config(open("ttl", None, DiscardPolicy::New))
            .await
            .unwrap();
        let mut cfg = js
            .get_stream("KV_ttl")
            .await
            .unwrap()
            .cached_info()
            .config
            .clone();
        cfg.allow_message_ttl = true;
        js.update_stream(cfg)
            .await
            .expect("enable per-message TTLs");
        assert!(r(&ttl).await.evicts_current_values, "per-message TTLs");

        let counted = conn
            .store_with_config(open("counted", None, DiscardPolicy::New))
            .await
            .unwrap();
        let mut cfg = js
            .get_stream("KV_counted")
            .await
            .unwrap()
            .cached_info()
            .config
            .clone();
        cfg.max_bytes = -1;
        cfg.max_messages = 100;
        cfg.discard = async_nats::jetstream::stream::DiscardPolicy::Old;
        js.update_stream(cfg)
            .await
            .expect("discard:old under max_msgs");
        assert!(
            r(&counted).await.evicts_current_values,
            "discard:old under max_msgs"
        );

        // And an edit to a live stream is seen: retention is read live, not
        // remembered from creation.
        let mut cfg = js
            .get_stream("KV_config")
            .await
            .unwrap()
            .cached_info()
            .config
            .clone();
        cfg.max_age = Duration::from_secs(3600);
        js.update_stream(cfg)
            .await
            .expect("add max_age to a live bucket");
        assert!(
            r(&config).await.evicts_current_values,
            "max_age added out-of-band"
        );

        // first_revision follows head eviction.
        let w = config.writer().unwrap();
        for _ in 0..3 {
            w.put("k", b"v").await.unwrap();
        }
        assert_eq!(
            r(&config).await.first_revision,
            3,
            "history 1 superseded revs 1-2"
        );
    }
}
