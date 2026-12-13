//! The served HTTP listener refuses DNS-rebound `Host` names (#584).

use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::time::{timeout, Duration};

async fn status_line(address: SocketAddr, host: &str) -> String {
    let mut client = TcpStream::connect(address).await.unwrap();
    client
        .write_all(
            format!("GET /healthz HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    timeout(Duration::from_secs(5), client.read_to_end(&mut response))
        .await
        .expect("the daemon must answer")
        .unwrap();
    let response = String::from_utf8_lossy(&response);
    response.lines().next().unwrap_or_default().to_string()
}

#[tokio::test]
async fn served_listener_refuses_rebound_host_names() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let dir = crate::test_dir::TestDir::absent("host-guard");
            let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = probe.local_addr().unwrap();
            let runtime = build_runtime(
                Config {
                    bind: address,
                    rtmp_bind: "127.0.0.1:0".parse().unwrap(),
                    data_dir: dir.to_path_buf(),
                    networks: vec![],
                    enable_inbound: false,
                    seed_ttl_secs: 0,
                    ..Config::default()
                },
                vec![],
            )
            .await
            .unwrap();
            drop(probe);
            let (ready_tx, ready_rx) = oneshot::channel();
            let (stop, stopped) = oneshot::channel::<()>();
            let serving = tokio::task::spawn_local(async move {
                serve_http_until_ready(
                    runtime,
                    async move {
                        let _ = stopped.await;
                    },
                    Some(Box::new(move || {
                        let _ = ready_tx.send(());
                    })),
                    hangup::Hangup::none(),
                )
                .await
                .map_err(|error| error.to_string())
            });
            timeout(Duration::from_secs(5), ready_rx)
                .await
                .expect("the runtime must start its HTTP listener")
                .unwrap();

            let refused = status_line(address, "attacker.example").await;
            let allowed = status_line(address, "localhost").await;
            stop.send(()).unwrap();
            timeout(Duration::from_secs(5), serving)
                .await
                .expect("the runtime must shut down")
                .unwrap()
                .unwrap();
            assert!(refused.starts_with("HTTP/1.1 403 "), "{refused}");
            assert!(allowed.starts_with("HTTP/1.1 200 "), "{allowed}");
        })
        .await;
}
