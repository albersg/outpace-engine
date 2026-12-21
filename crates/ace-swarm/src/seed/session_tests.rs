use super::test_support::ServeDuplex;
use super::*;

#[tokio::test(start_paused = true)]
async fn serve_reports_trailing_edge_eviction_before_the_next_piece_completes() {
    let store = Arc::new(Mutex::new(PieceStore::new(8, 4, 16)));
    for piece in 128..=129 {
        let mut store = store.lock().await;
        store.put_chunk(piece, 0, b"data");
        store.put_chunk(piece, 1, b"data");
    }
    let (client, serve) = ServeDuplex::live(store.clone()).open();
    let task = tokio::spawn(serve);
    let mut peer = PeerSession::new(client).with_timeout(std::time::Duration::from_secs(2));
    assert!(matches!(
        peer.read_message().await.unwrap(),
        PeerMessage::Extended { ext_id: 0, .. }
    ));
    peer.send(&PeerMessage::Extended {
        ext_id: 0,
        payload: b"de".to_vec(),
    })
    .await
    .unwrap();
    assert_eq!(peer.read_message().await.unwrap(), live_bitfield(128, 2));

    // The byte budget evicts 128 while the new head is still partial.
    store.lock().await.put_chunk(130, 0, b"data");
    assert_eq!(store.lock().await.have_pieces(), vec![129]);
    assert_eq!(
        peer.read_message().await.unwrap(),
        PeerMessage::Unknown {
            id: 10,
            payload: vec![0, 0, 0, 0, 0, 0, 0, 130],
        }
    );

    // Finishing it produces the usual HAVE, with no repeat of the eviction.
    store.lock().await.put_chunk(130, 1, b"data");
    assert_eq!(peer.read_message().await.unwrap(), live_have(130));
    assert!(
        tokio::time::timeout(LIVE_EDGE_POLL_INTERVAL * 2, peer.read_message())
            .await
            .is_err()
    );
    task.abort();
}

#[tokio::test]
async fn empty_broadcast_window_lets_a_reconnecting_viewer_resume() {
    let start = 128;
    let store = Arc::new(Mutex::new(PieceStore::new(8, 4, 1024)));
    let (client, serve) = ServeDuplex {
        broadcast_start: Some(start),
        ..ServeDuplex::live(store)
    }
    .open();
    let task = tokio::spawn(serve);
    let mut peer = PeerSession::new(client).with_timeout(std::time::Duration::from_secs(2));
    let PeerMessage::Extended { ext_id: 0, payload } = peer.read_message().await.unwrap() else {
        panic!("expected the initial signed handshake");
    };
    let handshake = ExtendedHandshake::parse(&payload).unwrap();
    let mi = handshake.raw.get(b"mi").expect("mi");
    let advertised = LivePosition {
        min_piece: mi.get(b"min_piece").and_then(Bencode::as_int).unwrap(),
        max_piece: mi.get(b"max_piece").and_then(Bencode::as_int).unwrap(),
        position: mi.get(b"position").and_then(Bencode::as_int).unwrap(),
        distance_from_source: mi
            .get(b"distance_from_source")
            .and_then(Bencode::as_int)
            .unwrap(),
    };
    assert_eq!(
        (
            advertised.min_piece,
            advertised.max_piece,
            advertised.position
        ),
        (start as i64, start as i64, start as i64)
    );
    let viewer = crate::live_session::ResumeCursor::new(start, start);
    assert!(
        viewer.window_can_resume(&advertised),
        "a viewer parked on the persisted piece accepts the empty-store window"
    );
    assert!(
        !viewer.window_can_resume(&LivePosition {
            min_piece: 0,
            max_piece: 0,
            position: 0,
            distance_from_source: -1,
        }),
        "the old 0..=0 window still rejects that viewer"
    );
    task.abort();
}

#[tokio::test]
async fn choked_peer_id6_and_bt_request_are_unanswered() {
    let store = Arc::new(Mutex::new(PieceStore::new(8, 4, 1024)));
    store.lock().await.put_chunk(7, 0, b"data");
    let coordinator = ServeCoordinator::new(0);
    let (client, serve) = ServeDuplex {
        capacity: 4096,
        coordinator: Some(coordinator),
        ..ServeDuplex::live(store)
    }
    .open();
    let task = tokio::spawn(serve);
    let mut peer = PeerSession::new(client).with_timeout(std::time::Duration::from_millis(100));
    let _ = peer.read_message().await.unwrap(); // signed handshake
    let mut id6 = 0u32.to_be_bytes().to_vec();
    id6.extend_from_slice(&7u32.to_be_bytes());
    id6.extend_from_slice(&0u16.to_be_bytes());
    peer.send(&PeerMessage::Unknown {
        id: 6,
        payload: id6,
    })
    .await
    .unwrap();
    peer.send(&PeerMessage::Request {
        index: 7,
        begin: 0,
        length: 4,
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(80), peer.read_message())
            .await
            .is_err()
    );
    task.abort();
}

#[tokio::test]
async fn legacy_serve_unchokes_only_after_first_interested() {
    let (client, serve) = ServeDuplex {
        capacity: 4096,
        ..ServeDuplex::new(None)
    }
    .open();
    let task = tokio::spawn(serve);
    let mut peer = PeerSession::new(client).with_timeout(std::time::Duration::from_millis(250));
    let _ = peer.read_message().await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), peer.read_message())
            .await
            .is_err()
    );
    peer.send(&PeerMessage::Interested).await.unwrap();
    assert_eq!(peer.read_message().await.unwrap(), PeerMessage::Unchoke);
    task.abort();
}

#[tokio::test]
async fn coordinated_serve_tracks_the_peer_its_client_and_sent_bytes() {
    let store = Arc::new(Mutex::new(PieceStore::new(8, 4, 1024)));
    store.lock().await.put_chunk(7, 0, b"data");
    let coordinator = ServeCoordinator::new(4);
    let (client, serve) = ServeDuplex {
        capacity: 4096,
        peer_ip: [192, 0, 2, 20],
        coordinator: Some(coordinator.clone()),
        ..ServeDuplex::live(store)
    }
    .open();
    let task = tokio::spawn(serve);
    let mut peer = PeerSession::new(client).with_timeout(std::time::Duration::from_millis(500));
    let _ = peer.read_message().await.unwrap(); // signed handshake
    peer.send(&PeerMessage::Extended {
        ext_id: 0,
        payload: b"d8:platformi2e1:vi3020000ee".to_vec(),
    })
    .await
    .unwrap();
    peer.send(&PeerMessage::Interested).await.unwrap();
    // Skip the live bitfield until the coordinator unchokes us.
    while peer.read_message().await.unwrap() != PeerMessage::Unchoke {}
    let mut id6 = 0u32.to_be_bytes().to_vec();
    id6.extend_from_slice(&7u32.to_be_bytes());
    id6.extend_from_slice(&0u16.to_be_bytes());
    peer.send(&PeerMessage::Unknown {
        id: 6,
        payload: id6,
    })
    .await
    .unwrap();
    loop {
        if let PeerMessage::Piece { .. } = peer.read_message().await.unwrap() {
            break;
        }
    }

    let served = coordinator.served_peers();
    assert_eq!(served.len(), 1);
    assert_eq!(served[0].ip, Some([192, 0, 2, 20]));
    assert_eq!(served[0].client.version, Some(3_020_000));
    assert_eq!(served[0].client.platform, Some(2));
    assert!(served[0].interested && served[0].unchoked);
    assert_eq!(served[0].uploaded, 4, "the chunk's media bytes");

    task.abort();
    let _ = task.await;
    assert_eq!(
        coordinator.served_count(),
        0,
        "a closed connection is dropped"
    );
}

/// A store holding complete piece 7 (two 16 KiB chunks), as the serve-loop benchmark uses.
fn piece_7_store() -> PieceStore {
    PieceStore::new(32 * 1024, 16 * 1024, 64 * 1024)
}

/// Read the signed handshake, ask for interest and wait for the coordinator's unchoke.
async fn unchoked_peer(client: tokio::io::DuplexStream) -> PeerSession<tokio::io::DuplexStream> {
    let mut peer = PeerSession::new(client).with_timeout(std::time::Duration::from_secs(2));
    assert!(matches!(
        peer.read_message().await.unwrap(),
        PeerMessage::Extended { ext_id: 0, .. }
    ));
    peer.send(&PeerMessage::Interested).await.unwrap();
    while peer.read_message().await.unwrap() != PeerMessage::Unchoke {}
    peer
}

/// Request chunk 0 of piece 7 and wait for its piece reply; false once the connection ended.
async fn served(peer: &mut PeerSession<tokio::io::DuplexStream>) -> bool {
    if peer
        .send(&ace_wire::live_codec::chunk_request(7, 0))
        .await
        .is_err()
    {
        return false;
    }
    loop {
        match peer.read_message().await {
            Ok(PeerMessage::Piece { .. }) => return true,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
}

#[tokio::test]
async fn dropping_the_last_seed_lease_ends_the_connections_served_from_it() {
    let registry = crate::listen::SeedRegistry::new();
    let key = [71; 20];
    let (store, first) = registry.lease_store(key, piece_7_store);
    let (_, second) = registry.lease_store(key, || unreachable!("the entry exists"));
    PieceStore::shared_put_complete_piece(&store, 7, [9; 8], &[17; 32 * 1024])
        .await
        .unwrap();
    let coordinator = registry.coordinator_for(&key, 4).unwrap();
    let (client, serve) = ServeDuplex {
        coordinator: Some(coordinator.clone()),
        ..ServeDuplex::live(store)
    }
    .open();
    let task = tokio::spawn(serve);
    let mut peer = unchoked_peer(client).await;
    assert!(served(&mut peer).await);

    // Another producer still holds the key: serving goes on.
    drop(first);
    assert!(served(&mut peer).await, "one lease is left");
    assert!(!coordinator.is_finished());

    // The last lease drops: the connection ends cleanly and the coordinator keeps its bytes.
    drop(second);
    let ended = tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .expect("the session must end when the last lease drops");
    assert!(ended.unwrap().is_ok());
    assert!(
        !served(&mut peer).await,
        "nothing is served after the lease dropped"
    );
    assert!(coordinator.is_finished());
    assert_eq!(coordinator.uploaded_total(), 2 * 16 * 1024);
}

#[tokio::test(flavor = "current_thread")]
async fn a_closed_coordinator_answers_no_request_already_received() {
    // `select!` polls a received request and the closed watch in random order, so a request
    // queued when the coordinator closes was answered about half the time before #759.
    for _ in 0..20 {
        let store = Arc::new(Mutex::new(piece_7_store()));
        PieceStore::shared_put_complete_piece(&store, 7, [9; 8], &[17; 32 * 1024])
            .await
            .unwrap();
        let coordinator = ServeCoordinator::new(4);
        let (client, serve) = ServeDuplex {
            coordinator: Some(coordinator.clone()),
            ..ServeDuplex::live(store)
        }
        .open();
        let task = tokio::spawn(serve);
        let mut peer = unchoked_peer(client).await;
        // On this single-threaded runtime the serve loop does not run between these two
        // steps, so the request is waiting when the coordinator closes.
        peer.send(&ace_wire::live_codec::chunk_request(7, 0))
            .await
            .unwrap();
        coordinator.close();
        loop {
            match peer.read_message().await {
                Ok(PeerMessage::Piece { .. }) => panic!("a closed coordinator served a reply"),
                Ok(_) => {}
                Err(_) => break,
            }
        }
        assert!(task.await.unwrap().is_ok());
        assert!(coordinator.is_finished());
        assert_eq!(coordinator.uploaded_total(), 0);
    }
}

#[tokio::test]
async fn a_coordinator_closed_while_a_reply_is_prepared_sends_no_reply() {
    // The serve loop checks for a closed coordinator before it prepares a reply, but preparing
    // waits for the store lock. A lease dropping in that wait must still stop the reply.
    let store = Arc::new(Mutex::new(piece_7_store()));
    PieceStore::shared_put_complete_piece(&store, 7, [9; 8], &[17; 32 * 1024])
        .await
        .unwrap();
    let coordinator = ServeCoordinator::new(4);
    let (client, serve) = ServeDuplex {
        coordinator: Some(coordinator.clone()),
        ..ServeDuplex::live(store.clone())
    }
    .open();
    let task = tokio::spawn(serve);
    let mut peer = unchoked_peer(client).await;
    let held = store.lock().await;
    peer.send(&ace_wire::live_codec::chunk_request(7, 0))
        .await
        .unwrap();
    // Let the serve loop pass its first check and block on the store.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    coordinator.close();
    drop(held);
    loop {
        match peer.read_message().await {
            Ok(PeerMessage::Piece { .. }) => panic!("a closed coordinator served a reply"),
            Ok(_) => {}
            Err(_) => break,
        }
    }
    assert!(task.await.unwrap().is_ok());
    assert!(coordinator.is_finished());
    assert_eq!(coordinator.uploaded_total(), 0);
}
