//! No-TLS TCP fixture that forwards an actual settlement command and withholds
//! its replies.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    sync::Notify,
};

struct WithheldCommand {
    query: &'static [u8],
    armed: AtomicBool,
    forwarded: AtomicUsize,
    completed: Notify,
}

/// One owned connection. Arm only after healthy schema and seed commits finish.
pub struct ReplyLossForwarder {
    pub port: u16,
    command: Arc<WithheldCommand>,
    peer: tokio::task::JoinHandle<()>,
    stop: tokio::sync::oneshot::Sender<()>,
}

impl ReplyLossForwarder {
    pub async fn bind(dsn: &str, command: &'static [u8]) -> Self {
        let upstream: tokio_postgres::Config = dsn.parse().expect("Postgres fixture config");
        let hostname = match upstream.get_hosts().first() {
            Some(tokio_postgres::config::Host::Tcp(host)) => host.clone(),
            _ => panic!("reply-loss fixture requires TCP"),
        };
        let upstream_port = upstream.get_ports().first().copied().unwrap_or(5432);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let command = Arc::new(WithheldCommand {
            query: command,
            armed: AtomicBool::new(false),
            forwarded: AtomicUsize::new(0),
            completed: Notify::new(),
        });
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let selected = command.clone();
        let peer = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    accepted = listener.accept() => {
                        let (client, _) = accepted.unwrap();
                        connections.spawn(forward_connection(
                            client, hostname.clone(), upstream_port, selected.clone(),
                        ));
                    }
                }
            }
            while let Some(result) = connections.join_next().await {
                result.unwrap();
            }
        });
        Self {
            port,
            command,
            peer,
            stop,
        }
    }

    pub fn arm(&self) {
        self.command.armed.store(true, Ordering::Release);
    }
    pub fn disarm(&self) {
        self.command.armed.store(false, Ordering::Release);
    }

    pub fn forwarded_count(&self) -> usize {
        self.command.forwarded.load(Ordering::Acquire)
    }

    /// The server completed the command, but its client never saw the answer.
    pub async fn wait_for_lost_reply(&self) {
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            self.command.completed.notified(),
        )
        .await
        .expect("PostgreSQL sent CommandComplete for the withheld reply");
    }

    pub async fn close(self) {
        let _ = self.stop.send(());
        self.peer.await.unwrap();
    }
}

async fn forward_connection(
    mut client: tokio::net::TcpStream,
    hostname: String,
    upstream_port: u16,
    command: Arc<WithheldCommand>,
) {
    let mut server = tokio::net::TcpStream::connect((hostname.as_str(), upstream_port))
        .await
        .unwrap();
    let size = client.read_u32().await.unwrap();
    server.write_u32(size).await.unwrap();
    let mut startup = vec![0; size as usize - 4];
    client.read_exact(&mut startup).await.unwrap();
    server.write_all(&startup).await.unwrap();
    let (mut client_read, mut client_write) = client.split();
    let (mut server_read, mut server_write) = server.split();
    let suppress = AtomicBool::new(false);
    let forward_commands = async {
        while let Ok(tag) = client_read.read_u8().await {
            let Ok(size) = client_read.read_u32().await else {
                break;
            };
            let mut payload = vec![0; size as usize - 4];
            if client_read.read_exact(&mut payload).await.is_err() {
                break;
            }
            let selected =
                command.armed.load(Ordering::Acquire) && tag == b'Q' && payload == command.query;
            if selected {
                suppress.store(true, Ordering::Release);
            }
            if server_write.write_u8(tag).await.is_err() {
                break;
            }
            if server_write.write_u32(size).await.is_err() {
                break;
            }
            if server_write.write_all(&payload).await.is_err() {
                break;
            }
            if selected {
                command.forwarded.fetch_add(1, Ordering::Release);
            }
        }
    };
    let forward_replies = async {
        while let Ok(tag) = server_read.read_u8().await {
            let Ok(size) = server_read.read_u32().await else {
                break;
            };
            let mut payload = vec![0; size as usize - 4];
            if server_read.read_exact(&mut payload).await.is_err() {
                break;
            }
            if suppress.load(Ordering::Acquire) {
                if tag == b'C' && payload == command.query {
                    command.completed.notify_one();
                }
                continue;
            }
            if client_write.write_u8(tag).await.is_err() {
                break;
            }
            if client_write.write_u32(size).await.is_err() {
                break;
            }
            if client_write.write_all(&payload).await.is_err() {
                break;
            }
        }
    };
    tokio::select! { () = forward_commands => {}, () = forward_replies => {} }
}
