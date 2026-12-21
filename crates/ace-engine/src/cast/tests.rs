use super::*;
use std::net::SocketAddrV4;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A fake renderer: answers each SOAP POST from `replies` in order and records the
/// `SOAPACTION` headers and bodies it received.
pub(crate) async fn fake_renderer(
    replies: Vec<(u16, &'static str)>,
) -> (SocketAddrV4, tokio::task::JoinHandle<Vec<(String, String)>>) {
    fake_renderer_paced(replies.into_iter().map(|(s, r)| (s, r, 0)).collect()).await
}

/// [`fake_renderer`] that waits `delay_ms` before each reply.
pub(crate) async fn fake_renderer_paced(
    replies: Vec<(u16, &'static str, u64)>,
) -> (SocketAddrV4, tokio::task::JoinHandle<Vec<(String, String)>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    let task = tokio::spawn(async move {
        let mut seen = Vec::new();
        for (status, reply, delay_ms) in replies {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                request.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&request);
                if let Some(head_end) = text.find("\r\n\r\n") {
                    let length: usize = text[..head_end]
                        .lines()
                        .find_map(|l| l.strip_prefix("Content-Length: "))
                        .and_then(|v| v.trim().parse().ok())
                        .unwrap_or(0);
                    if request.len() >= head_end + 4 + length || n == 0 {
                        break;
                    }
                }
            }
            let text = String::from_utf8(request).unwrap();
            let action = text
                .lines()
                .find_map(|l| l.strip_prefix("SOAPACTION: "))
                .unwrap_or_default()
                .to_string();
            let body = text.split_once("\r\n\r\n").unwrap().1.to_string();
            seen.push((action, body));
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            let response = format!(
                "HTTP/1.1 {status} X\r\nContent-Type: text/xml\r\nContent-Length: {}\r\n\r\n{reply}",
                reply.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
        seen
    });
    (addr, task)
}

pub(crate) const OK: &str =
    "<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body/></s:Envelope>";
const FAULT: &str = include_str!("../../../../tests/vectors/dlna/soap-fault.xml");
const INFO: &str =
    include_str!("../../../../tests/vectors/dlna/soap-get-transport-info-response.xml");

fn service(bind: &str) -> CastService {
    let service = CastService::new();
    service.set_http_bind(bind.parse().unwrap());
    service
}

#[tokio::test]
async fn play_status_stop_drive_av_transport_and_track_the_stream_fetch() {
    let (addr, renderer) = fake_renderer(vec![(200, OK), (200, OK), (200, INFO), (200, OK)]).await;
    let cast = service("192.168.1.2:6878");
    cast.insert_target_for_test(test_support::target("t1", addr));

    let started = cast.play("t1", "ace", "cid:0123", "Outpace").await.unwrap();
    assert!(started.url.starts_with("http://192.168.1.2:6878/cast/s/"));
    assert!(started.url.ends_with(".ts"));
    assert_eq!(started.token.len(), 32);

    let (opened, guard) = cast.open_stream(&started.token).unwrap();
    assert_eq!(
        (opened.network.as_str(), opened.id.as_str()),
        ("ace", "cid:0123")
    );
    let ended = opened.ended();
    let status = cast.status("t1").await.unwrap();
    assert_eq!(status.transport.state, "PLAYING");
    assert_eq!(status.cast.as_ref().unwrap().connections(), 1);
    drop(guard);
    assert_eq!(status.cast.unwrap().connections(), 0);

    cast.stop("t1").await.unwrap();
    assert!(cast.open_stream(&started.token).is_none());
    tokio::time::timeout(Duration::from_secs(1), ended)
        .await
        .expect("stop ends the open stream response");

    let seen = renderer.await.unwrap();
    let actions: Vec<_> = seen.iter().map(|(a, _)| a.as_str()).collect();
    assert_eq!(
        actions,
        [
            "\"urn:schemas-upnp-org:service:AVTransport:1#SetAVTransportURI\"",
            "\"urn:schemas-upnp-org:service:AVTransport:1#Play\"",
            "\"urn:schemas-upnp-org:service:AVTransport:1#GetTransportInfo\"",
            "\"urn:schemas-upnp-org:service:AVTransport:1#Stop\"",
        ]
    );
    assert!(seen[0]
        .1
        .contains(&format!("<CurrentURI>{}</CurrentURI>", started.url)));
    assert!(seen[0].1.contains("http-get:*:video/mp2t:*"));
}

#[tokio::test]
async fn loopback_bind_fails_before_contacting_the_renderer() {
    let (addr, renderer) = fake_renderer(vec![]).await;
    let cast = service("127.0.0.1:6878");
    cast.insert_target_for_test(test_support::target("t1", addr));
    assert_eq!(
        cast.play("t1", "ace", "x", "t").await.unwrap_err(),
        CastError::LoopbackBind
    );
    assert!(renderer.await.unwrap().is_empty());
    let v6 = service("[::1]:6878");
    assert_eq!(v6.check_bind(), Err(CastError::LoopbackBind));
}

#[tokio::test]
async fn illegal_mime_type_falls_back_to_the_dlna_mpeg_ts_type() {
    let (addr, renderer) = fake_renderer(vec![(500, FAULT), (200, OK), (200, OK)]).await;
    let cast = service("192.168.1.2:6878");
    cast.insert_target_for_test(test_support::target("t1", addr));
    let started = cast.play("t1", "ace", "x", "t").await.unwrap();
    assert_eq!(started.mime, "video/mpeg");
    let (open, _guard) = cast.open_stream(&started.token).unwrap();
    assert_eq!(open.mime, "video/mpeg");
    assert!(
        tokio::time::timeout(Duration::from_millis(50), open.ended())
            .await
            .is_err(),
        "re-installing the same cast for the MIME retry does not end its stream"
    );
    let seen = renderer.await.unwrap();
    assert!(seen[0].1.contains("http-get:*:video/mp2t:*"));
    assert!(seen[1].1.contains("http-get:*:video/mpeg:*"));
    assert!(seen[2].0.ends_with("#Play\""));
}

#[tokio::test]
async fn renderer_fault_is_reported_and_the_cast_is_dropped() {
    let other_fault = FAULT
        .replace("714", "701")
        .replace("Illegal MIME-type", "Transition not available");
    let other_fault: &'static str = Box::leak(other_fault.into_boxed_str());
    // A second reply is offered so a (wrong) Stop after the refusal would be recorded.
    let (addr, renderer) = fake_renderer(vec![(500, other_fault), (200, OK)]).await;
    let cast = service("192.168.1.2:6878");
    cast.insert_target_for_test(test_support::target("t1", addr));
    let error = cast.play("t1", "ace", "x", "t").await.unwrap_err();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !renderer.is_finished(),
        "a SetAVTransportURI fault is a definite refusal: no Stop follows"
    );
    renderer.abort();
    assert_eq!(
        error,
        CastError::Fault(soap::Fault {
            code: Some(701),
            description: Some("Transition not available".into()),
        })
    );
    assert_eq!(error.code(), "renderer_fault");
    assert!(cast.state.lock().unwrap().casts.is_empty());
}

#[tokio::test]
async fn a_play_failing_after_the_uri_was_set_stops_the_renderer_and_ends_its_stream() {
    // The renderer opens the stream while it handles SetAVTransportURI (slow reply), then
    // fails Play without a SOAP fault, so it may be playing anyway.
    let (addr, renderer) =
        fake_renderer_paced(vec![(200, OK, 300), (500, "busy", 0), (200, OK, 0)]).await;
    let cast = Arc::new(service("192.168.1.2:6878"));
    cast.insert_target_for_test(test_support::target("t1", addr));
    let playing = tokio::spawn({
        let cast = cast.clone();
        async move { cast.play("t1", "ace", "x", "t").await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let token = cast.state.lock().unwrap().casts[0].token.clone();
    let (opened, _guard) = cast.open_stream(&token).unwrap();
    let ended = opened.ended();

    assert_eq!(
        playing.await.unwrap().unwrap_err(),
        CastError::RendererStatus(500)
    );
    tokio::time::timeout(Duration::from_secs(1), ended)
        .await
        .expect("a failed play ends the stream response the renderer opened");
    assert!(cast.open_stream(&token).is_none());
    assert!(cast.state.lock().unwrap().casts.is_empty());
    let actions: Vec<_> = renderer
        .await
        .unwrap()
        .into_iter()
        .map(|(a, _)| {
            a.split('#')
                .nth(1)
                .unwrap()
                .trim_end_matches('"')
                .to_string()
        })
        .collect();
    assert_eq!(actions, ["SetAVTransportURI", "Play", "Stop"]);
}

/// The renderer actions a fake renderer saw, without their service prefix.
fn action_names(seen: Vec<(String, String)>) -> Vec<String> {
    seen.into_iter()
        .map(|(a, _)| {
            a.split('#')
                .nth(1)
                .unwrap()
                .trim_end_matches('"')
                .to_string()
        })
        .collect()
}

#[tokio::test]
async fn a_dropped_play_request_still_cleans_up_a_failed_play() {
    // The client goes away while the renderer is still answering SetAVTransportURI; Play then
    // fails. The sequence must still run to its end: the cast is removed and the renderer,
    // which may have opened the stream, is told to Stop.
    let (addr, renderer) =
        fake_renderer_paced(vec![(200, OK, 300), (500, "busy", 0), (200, OK, 0)]).await;
    let cast = Arc::new(service("192.168.1.2:6878"));
    cast.insert_target_for_test(test_support::target("t1", addr));
    let (hold, released) = tokio::sync::oneshot::channel::<()>();
    let request = cast.play_detached("t1", "ace", "x", "t", hold);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), request)
            .await
            .is_err(),
        "the request is dropped mid-sequence"
    );
    assert_eq!(
        cast.state.lock().unwrap().casts.len(),
        1,
        "the cast is registered while the renderer is still talking"
    );
    let actions = action_names(
        tokio::time::timeout(Duration::from_secs(5), renderer)
            .await
            .expect("the sequence goes on without its request")
            .unwrap(),
    );
    assert_eq!(actions, ["SetAVTransportURI", "Play", "Stop"]);
    tokio::time::timeout(Duration::from_secs(1), released)
        .await
        .expect("the held viewer is released when the sequence ends")
        .unwrap_err();
    assert!(cast.state.lock().unwrap().casts.is_empty());
}

#[tokio::test]
async fn a_dropped_play_request_still_starts_playback_it_registered() {
    let (addr, renderer) = fake_renderer_paced(vec![(200, OK, 300), (200, OK, 0)]).await;
    let cast = Arc::new(service("192.168.1.2:6878"));
    cast.insert_target_for_test(test_support::target("t1", addr));
    let request = cast.play_detached("t1", "ace", "x", "t", ());
    assert!(tokio::time::timeout(Duration::from_millis(100), request)
        .await
        .is_err());
    let actions = action_names(
        tokio::time::timeout(Duration::from_secs(5), renderer)
            .await
            .expect("the sequence goes on without its request")
            .unwrap(),
    );
    assert_eq!(actions, ["SetAVTransportURI", "Play"]);
    let token = cast.state.lock().unwrap().casts[0].token.clone();
    assert!(
        cast.open_stream(&token).is_some(),
        "the registered cast is the one the renderer plays"
    );
}

#[tokio::test]
async fn a_play_dropped_while_waiting_for_the_renderer_leaves_nothing_queued() {
    // The first play holds the renderer's operation lock while the renderer is slow. A second
    // play to the same renderer is dropped while it waits: it must not queue a sequence that
    // runs later, and its held viewer must be released at once.
    let (addr, renderer) = fake_renderer_paced(vec![(200, OK, 400), (200, OK, 0)]).await;
    let cast = Arc::new(service("192.168.1.2:6878"));
    cast.insert_target_for_test(test_support::target("t1", addr));
    let first = tokio::spawn({
        let cast = cast.clone();
        async move { cast.play_detached("t1", "ace", "x", "t", ()).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (hold, released) = tokio::sync::oneshot::channel::<()>();
    let second = cast.play_detached("t1", "ace", "y", "t", hold);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), second)
            .await
            .is_err(),
        "the second request is dropped while the first holds the renderer"
    );
    tokio::time::timeout(Duration::from_millis(100), released)
        .await
        .expect("a play dropped before it held the renderer releases its viewer at once")
        .unwrap_err();
    first.await.unwrap().unwrap();
    let actions = action_names(
        tokio::time::timeout(Duration::from_secs(5), renderer)
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(actions, ["SetAVTransportURI", "Play"]);
    // Nothing else reaches the renderer once the first play is done.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let casts = &cast.state.lock().unwrap().casts;
    assert_eq!(casts.len(), 1);
    assert_eq!(casts[0].id, "x");
}

#[tokio::test]
async fn a_lost_set_av_transport_uri_reply_is_followed_by_a_stop() {
    // The renderer closes the connection without answering: it may still have the URI.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    let server = tokio::spawn(async move {
        let mut actions = Vec::new();
        for answer in [false, true] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let mut request = Vec::new();
            while !String::from_utf8_lossy(&request).contains("</s:Envelope>") {
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0);
                request.extend_from_slice(&buf[..n]);
            }
            let text = String::from_utf8_lossy(&request).to_string();
            let action = text.split('#').nth(1).unwrap().split('"').next().unwrap();
            actions.push(action.to_string());
            if answer {
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{OK}",
                    OK.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        }
        actions
    });
    let cast = service("192.168.1.2:6878");
    cast.insert_target_for_test(test_support::target("t1", addr));
    let error = cast.play("t1", "ace", "x", "t").await.unwrap_err();
    assert_ne!(error.code(), "renderer_fault");
    assert_eq!(server.await.unwrap(), ["SetAVTransportURI", "Stop"]);
}

#[tokio::test]
async fn replacing_a_cast_ends_the_previous_stream() {
    let (addr, renderer) = fake_renderer(vec![(200, OK), (200, OK), (200, OK)]).await;
    let cast = service("192.168.1.2:6878");
    let target = test_support::target("t1", addr);
    cast.insert_target_for_test(target.clone());
    let old = cast.insert_cast_for_test(target, "ace", "x");
    let (opened, _guard) = cast.open_stream(&old).unwrap();
    let ended = opened.ended();
    let started = cast.play("t1", "ace", "y", "t").await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), ended)
        .await
        .expect("the replaced cast's stream ends");
    let (current, _guard) = cast.open_stream(&started.token).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), current.ended())
            .await
            .is_err(),
        "the new cast's stream keeps going"
    );
    assert_eq!(renderer.await.unwrap().len(), 3);
}

#[tokio::test]
async fn unknown_targets_are_rejected() {
    let cast = service("192.168.1.2:6878");
    assert_eq!(
        cast.play("missing", "ace", "x", "t").await.unwrap_err(),
        CastError::UnknownTarget
    );
    assert_eq!(
        cast.stop("missing").await.unwrap_err(),
        CastError::UnknownTarget
    );
    assert!(cast.status("missing").await.is_err());
    assert!(cast.open_stream("nope").is_none());
}

#[tokio::test]
async fn an_active_cast_stays_controllable_after_discovery_drops_its_renderer() {
    let (addr, renderer) = fake_renderer(vec![(200, INFO), (200, OK)]).await;
    let cast = service("192.168.1.2:6878");
    // Cast to a renderer that the current discovery result does not list.
    let token = cast.insert_cast_for_test(test_support::target("gone", addr), "ace", "x");
    assert!(cast.status("gone").await.unwrap().cast.is_some());
    cast.stop("gone").await.unwrap();
    assert!(cast.open_stream(&token).is_none());
    assert_eq!(
        cast.stop("gone").await.unwrap_err(),
        CastError::UnknownTarget
    );
    assert_eq!(renderer.await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_failed_stop_retires_the_token_but_keeps_the_renderer_reachable() {
    let (addr, renderer) = fake_renderer(vec![(500, "busy"), (200, INFO), (200, OK)]).await;
    let cast = service("192.168.1.2:6878");
    let token = cast.insert_cast_for_test(test_support::target("gone", addr), "ace", "x");
    assert_eq!(
        cast.stop("gone").await.unwrap_err(),
        CastError::RendererStatus(500)
    );
    assert!(cast.open_stream(&token).is_none());
    assert!(cast.open_stream("").is_none());
    let status = cast.status("gone").await.unwrap();
    assert!(
        status.cast.is_none(),
        "a retired cast is not reported as active"
    );
    cast.stop("gone").await.unwrap();
    assert!(matches!(
        cast.status("gone").await,
        Err(CastError::UnknownTarget)
    ));
    assert_eq!(renderer.await.unwrap().len(), 3);
}

#[tokio::test]
async fn a_new_cast_at_capacity_is_refused_instead_of_evicting_another() {
    let cast = service("192.168.1.2:6878");
    let unreachable = "127.0.0.1:9".parse().unwrap();
    let tokens: Vec<String> = (0..MAX_CASTS)
        .map(|n| {
            let target = test_support::target(&format!("busy{n}"), unreachable);
            cast.insert_cast_for_test(target, "ace", "x")
        })
        .collect();
    cast.insert_target_for_test(test_support::target("new", unreachable));
    assert_eq!(cast.check_target("new"), Err(CastError::Capacity));
    assert_eq!(
        cast.play("new", "ace", "x", "t").await.unwrap_err(),
        CastError::Capacity
    );
    assert_eq!(CastError::Capacity.code(), "capacity_exhausted");
    for token in &tokens {
        assert!(
            cast.open_stream(token).is_some(),
            "no active cast was evicted"
        );
    }

    // Replacing the cast of a target that is already casting is allowed at the limit.
    let (addr, renderer) = fake_renderer(vec![(200, OK), (200, OK), (200, OK)]).await;
    let replaced = cast.insert_cast_for_test(test_support::target("busy0", addr), "ace", "x");
    assert!(cast.check_target("busy0").is_ok());
    let started = cast.play("busy0", "ace", "y", "t").await.unwrap();
    assert!(cast.open_stream(&replaced).is_none());
    assert!(cast.open_stream(&started.token).is_some());
    assert_eq!(renderer.await.unwrap().len(), 3);
    assert_eq!(cast.state.lock().unwrap().casts.len(), MAX_CASTS);
}

#[tokio::test]
async fn operations_on_one_target_are_serialized() {
    // The renderer answers the first SOAP call only after a delay; a stop sent meanwhile
    // must wait for the play sequence to finish instead of interleaving with it.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    let server = tokio::spawn(async move {
        let mut actions = Vec::new();
        for delay in [300u64, 0, 0] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let mut request = Vec::new();
            while !String::from_utf8_lossy(&request).contains("</s:Envelope>") {
                let n = socket.read(&mut buf).await.unwrap();
                assert!(n > 0);
                request.extend_from_slice(&buf[..n]);
            }
            let text = String::from_utf8_lossy(&request).to_string();
            let action = text.split('#').nth(1).unwrap().split('"').next().unwrap();
            actions.push(action.to_string());
            tokio::time::sleep(Duration::from_millis(delay)).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{OK}",
                OK.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
        actions
    });
    let cast = Arc::new(service("192.168.1.2:6878"));
    cast.insert_target_for_test(test_support::target("t1", addr));
    let playing = tokio::spawn({
        let cast = cast.clone();
        async move { cast.play("t1", "ace", "x", "t").await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    cast.stop("t1").await.unwrap();
    let started = playing.await.unwrap().unwrap();
    assert!(cast.open_stream(&started.token).is_none());
    assert_eq!(server.await.unwrap(), ["SetAVTransportURI", "Play", "Stop"]);
}

#[test]
fn stream_address_follows_the_bind() {
    let renderer = Ipv4Addr::new(192, 168, 1, 40);
    assert_eq!(
        lan_address_for("192.168.1.2".parse().unwrap(), renderer),
        Ok(Ipv4Addr::new(192, 168, 1, 2))
    );
    assert_eq!(
        lan_address_for("127.0.0.1".parse().unwrap(), renderer),
        Err(CastError::LoopbackBind)
    );
    assert_eq!(
        lan_address_for("::1".parse().unwrap(), renderer),
        Err(CastError::LoopbackBind)
    );
    assert_eq!(
        lan_address_for("fd00::2".parse().unwrap(), renderer),
        Err(CastError::UnsupportedBind)
    );
}

#[test]
fn target_ids_are_stable_and_path_safe() {
    let location = LanUrl::parse("http://192.168.1.40:49152/d.xml").unwrap();
    let renderer = description::parse(
        include_bytes!("../../../../tests/vectors/dlna/renderer-tv.xml"),
        &location,
    )
    .unwrap();
    let a = Target::from_renderer(renderer.clone(), &location);
    let b = Target::from_renderer(renderer, &location);
    assert_eq!(a.id, b.id);
    assert_eq!(a.id.len(), 16);
    assert!(a.id.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(a.address, Ipv4Addr::new(192, 168, 1, 40));
}

/// Live check against a real renderer on this LAN. Run with
/// `OUTPACE_CAST_LIVE=1 cargo test -p ace-engine cast::tests::live_discovery -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "needs a DLNA renderer on the local network"]
async fn live_discovery() {
    if std::env::var("OUTPACE_CAST_LIVE").as_deref() != Ok("1") {
        eprintln!("skipping: set OUTPACE_CAST_LIVE=1");
        return;
    }
    let cast = service("0.0.0.0:6878");
    let found = cast.targets(true).await.unwrap();
    for target in &found.targets {
        eprintln!("{} {:?} {}", target.id, target.name, target.address);
        let status = cast.status(&target.id).await;
        eprintln!("  status: {:?}", status.map(|s| s.transport));
    }
}
