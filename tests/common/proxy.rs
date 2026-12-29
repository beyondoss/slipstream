//! A TCP proxy that cuts the server's side of a connection after a byte budget.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, watch};

#[derive(Default)]
struct State {
    /// Server-to-client bytes left before the cut; `i64::MAX` = not armed.
    budget: AtomicI64,
    /// Whether new connections are refused after the cut.
    refuse: AtomicBool,
    cut: AtomicBool,
    /// Server-to-client bytes left before forwarding pauses; `i64::MAX` = not
    /// armed.
    hold: AtomicI64,
    held: Notify,
    release: Notify,
}

pub struct CutProxy {
    pub url: String,
    state: Arc<State>,
}

impl CutProxy {
    pub async fn start(upstream: &str) -> CutProxy {
        let upstream = upstream.trim_start_matches("nats://").to_string();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let url = format!("nats://{}", listener.local_addr().expect("proxy address"));
        let state = Arc::new(State {
            budget: AtomicI64::new(i64::MAX),
            hold: AtomicI64::new(i64::MAX),
            ..Default::default()
        });
        let (cut, _) = watch::channel(0u64);
        let accept = state.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                if accept.cut.load(Ordering::SeqCst) && accept.refuse.load(Ordering::SeqCst) {
                    continue;
                }
                let server = TcpStream::connect(&upstream).await.expect("dial upstream");
                tokio::spawn(pipe(client, server, accept.clone(), cut.clone()));
            }
        });
        CutProxy { url, state }
    }

    /// Cut every connection after `bytes` more from the server, for good.
    pub fn cut_after(&self, bytes: i64) {
        self.state.refuse.store(true, Ordering::SeqCst);
        self.state.budget.store(bytes, Ordering::SeqCst);
    }

    /// Cut once after `bytes` more from the server; reconnecting works.
    pub fn drop_once_after(&self, bytes: i64) {
        self.state.budget.store(bytes, Ordering::SeqCst);
    }

    /// Stop forwarding from the server after `bytes` more, until
    /// [`release`](Self::release). Nothing is lost.
    pub fn hold_after(&self, bytes: i64) {
        self.state.hold.store(bytes, Ordering::SeqCst);
    }

    /// Wait until forwarding has paused.
    pub async fn held(&self) {
        self.state.held.notified().await;
    }

    pub fn release(&self) {
        self.state.release.notify_one();
    }

    pub fn was_cut(&self) -> bool {
        self.state.cut.load(Ordering::SeqCst)
    }
}

async fn pipe(client: TcpStream, server: TcpStream, state: Arc<State>, cut: watch::Sender<u64>) {
    let mut cuts = cut.subscribe();
    let (mut client_read, mut client_write) = client.into_split();
    let (mut server_read, mut server_write) = server.into_split();
    let up = tokio::io::copy(&mut client_read, &mut server_write);
    let down = async {
        let mut buf = [0u8; 16 * 1024];
        loop {
            let n = match server_read.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => n,
            };
            if state.budget.load(Ordering::SeqCst) != i64::MAX
                && state.budget.fetch_sub(n as i64, Ordering::SeqCst) <= n as i64
            {
                state.budget.store(i64::MAX, Ordering::SeqCst);
                state.cut.store(true, Ordering::SeqCst);
                cut.send_modify(|c| *c += 1);
                return;
            }
            if state.hold.load(Ordering::SeqCst) != i64::MAX
                && state.hold.fetch_sub(n as i64, Ordering::SeqCst) <= n as i64
            {
                state.hold.store(i64::MAX, Ordering::SeqCst);
                state.held.notify_one();
                state.release.notified().await;
            }
            if client_write.write_all(&buf[..n]).await.is_err() {
                return;
            }
        }
    };
    tokio::select! {
        _ = up => {}
        _ = down => {}
        _ = cuts.changed() => {}
    }
}
