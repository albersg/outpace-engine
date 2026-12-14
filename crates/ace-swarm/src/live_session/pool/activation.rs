use super::*;
use ace_peer::session::PROBE_CONTROL_FRAME_BYTES;
use std::{future::Future, pin::Pin};
// Shared across the initial drain, proof receipt and final drain. Proof chunks
// are governed separately by the negotiated piece size.
const PROBE_CONTROL_BYTES: usize = 4 * PROBE_CONTROL_FRAME_BYTES;

pub(in crate::live_session) struct Prepared {
    pub upstream: ConnectedUpstream,
    pub permit: WorkerPermit,
    /// Reciprocal/discovery messages and any proof piece to apply on admission.
    pub deferred: Vec<PeerMessage>,
}
pub(super) struct Start {
    pub cursor: u64,
    pub head: u64,
}
pub(in crate::live_session) type WriteResult = Result<Prepared, SocketAddrV4>;
pub(super) type WriteJob = Pin<Box<dyn Future<Output = WriteResult> + Send>>;
pub(super) struct Activation {
    pub addr: SocketAddrV4,
    pub peer_id: u64,
    pub replacement: Option<u64>,
    pub probe: bool,
    /// A peer that dialled us (#589). The listener let go of it when this activation
    /// started, so a decline after the write closes it.
    pub inbound: bool,
    pub write: WriteJob,
}

/// Finish the existing signed Interested preparation and observe the final available
/// control state on that same socket. The transport remains outside the active pool.
pub(super) fn await_probe(
    mut write: WriteJob,
    addr: SocketAddrV4,
    deadline: Instant,
    delivery: Option<ProbeDelivery>,
) -> WriteJob {
    Box::pin(async move {
        let Ok(result) = tokio::time::timeout_at(deadline.into(), async {
            let mut prepared = write.as_mut().await?;
            let mut control_remaining = PROBE_CONTROL_BYTES;
            drain_probe_control(&mut prepared, true, &mut control_remaining).await?;
            if let Some(delivery) = delivery {
                delivery
                    .receive(&mut prepared, &mut control_remaining)
                    .await?;
                drain_probe_control(&mut prepared, false, &mut control_remaining).await?;
            }
            if !prepared.upstream.unchoked || Instant::now() >= deadline {
                return Err(prepared.upstream.addr);
            }
            Ok(prepared)
        })
        .await
        else {
            // Deadline expiry drops any held socket and worker permit.
            return Err(addr);
        };
        result
    })
}
/// Drain complete control frames, waiting for partial frames within the activation deadline.
async fn drain_probe_control(
    prepared: &mut Prepared,
    wait_for_unchoke: bool,
    control_remaining: &mut usize,
) -> Result<(), SocketAddrV4> {
    let addr = prepared.upstream.addr;
    // Same frame count as initial window selection, with a tighter per-frame cap.
    for _ in 0..32 {
        let upstream = &mut prepared.upstream;
        let message = upstream
            .session
            .read_probe_message(wait_for_unchoke && !upstream.unchoked)
            .await
            .map_err(|_| addr)?;
        let Some(message) = message else {
            return Ok(());
        };
        apply_probe_control(prepared, message, control_remaining)?;
    }
    Err(addr)
}

fn apply_probe_control(
    prepared: &mut Prepared,
    message: PeerMessage,
    control_remaining: &mut usize,
) -> Result<(), SocketAddrV4> {
    let upstream = &mut prepared.upstream;
    let wire_bytes = match &message {
        PeerMessage::KeepAlive => 4,
        PeerMessage::Choke
        | PeerMessage::Unchoke
        | PeerMessage::Interested
        | PeerMessage::NotInterested => 5,
        PeerMessage::Have(_) => 9,
        PeerMessage::Request { .. } | PeerMessage::Cancel { .. } => 17,
        PeerMessage::Bitfield(payload) | PeerMessage::Unknown { payload, .. } => 5 + payload.len(),
        PeerMessage::Extended { payload, .. } => 6 + payload.len(),
        PeerMessage::Piece { block, .. } => 13 + block.len(),
    };
    if wire_bytes > PROBE_CONTROL_FRAME_BYTES || wire_bytes > *control_remaining {
        return Err(upstream.addr);
    }
    *control_remaining -= wire_bytes;
    match message {
        PeerMessage::Unchoke => upstream.unchoked = true,
        PeerMessage::Choke => upstream.unchoked = false,
        PeerMessage::NotInterested => prepared
            .deferred
            .retain(|message| !matches!(message, PeerMessage::Interested)),
        message @ (PeerMessage::Interested | PeerMessage::Unknown { id: 12 | 36, .. }) => {
            prepared.deferred.push(message);
        }
        PeerMessage::Extended { payload, .. } | PeerMessage::Unknown { payload, .. }
            if !update_probe_window(&mut upstream.window, &payload) =>
        {
            return Err(upstream.addr);
        }
        _ => {}
    }
    Ok(())
}

/// An exhausted pool can skip a missing range only after receiving one complete
/// piece on the candidate socket. Reuse normal live reassembly and authentication.
pub(super) struct ProbeDelivery {
    pub(super) cursor: u64,
    pub(super) max_forward: u64,
    pub(super) info: StreamInfo,
    pub(super) chunks_per_piece: u16,
}

impl ProbeDelivery {
    async fn receive(
        self,
        prepared: &mut Prepared,
        control_remaining: &mut usize,
    ) -> Result<(), SocketAddrV4> {
        let upstream = &mut prepared.upstream;
        let addr = upstream.addr;
        let piece = self.cursor.max(upstream.window.min_piece.max(0) as u64);
        if !upstream.unchoked
            || piece > upstream.window.max_piece.max(0) as u64
            || piece - self.cursor > self.max_forward
        {
            return Err(addr);
        }
        let piece_index = u32::try_from(piece).map_err(|_| addr)?;
        let chunks_per_piece = self.chunks_per_piece.max(1);
        let mut reasm = PieceReassembler::new(self.info.piece_length, piece)
            .with_piece_trailer(self.info.sig_len as u64)
            .with_source_pubkey(self.info.source_pubkey)
            .with_max_pieces_ahead(1);
        for chunk in 0..chunks_per_piece {
            upstream
                .session
                .send(&chunk_request(piece_index, chunk))
                .await
                .map_err(|_| addr)?;
        }

        let mut received = vec![false; usize::from(chunks_per_piece)];
        // A noisy candidate cannot consume an unbounded number of frames or retain
        // duplicates. The outer activation deadline also bounds stalled reads/writes.
        for _ in 0..(2 * usize::from(chunks_per_piece) + 32) {
            let message = prepared
                .upstream
                .session
                .read_message()
                .await
                .map_err(|_| addr)?;
            if matches!(message, PeerMessage::Choke) {
                return Err(addr);
            }
            if let Some(chunk) = LiveChunk::borrow_from_message(&message) {
                if chunk.piece != piece_index || chunk.chunk >= chunks_per_piece {
                    continue;
                }
                let outcome = reasm
                    .add_live_chunk(
                        piece,
                        chunk.chunk,
                        self.info.chunk_length,
                        chunk.piece_header,
                        chunk.data,
                    )
                    .map_err(|_| addr)?;
                if outcome.contributed {
                    if std::mem::replace(&mut received[usize::from(chunk.chunk)], true) {
                        return Err(addr);
                    }
                    prepared.deferred.push(message);
                }
                if outcome.completed {
                    return reasm
                        .completed_live_piece(piece)
                        .filter(|done| {
                            matches!(
                        done.acceptance,
                        ace_wire::reassembly::LiveAcceptance::SourceVerified
                            | ace_wire::reassembly::LiveAcceptance::UnsignedAssemblyAccepted
                    )
                        })
                        .map(|_| ())
                        .ok_or(addr);
                }
            } else {
                apply_probe_control(prepared, message, control_remaining)?;
            }
        }
        Err(addr)
    }
}

/// Complete myinfo updates replace the offered bounds. A partial update can only
/// reduce the initial evidence; e.g. a head-only announcement cannot prove coverage.
fn update_probe_window(window: &mut WireLivePosition, payload: &[u8]) -> bool {
    use ace_wire::bencode::Bencode;
    let Ok((root, _)) = Bencode::parse_prefix(payload) else {
        return true;
    };
    let dict = if root.get(b"min_piece").is_some() || root.get(b"max_piece").is_some() {
        &root
    } else if let Some(dict) = root.get(b"mi") {
        dict
    } else {
        return true;
    };
    let min = dict.get(b"min_piece").and_then(Bencode::as_int);
    let max = dict.get(b"max_piece").and_then(Bencode::as_int);
    match (min, max) {
        (Some(min), Some(max)) => {
            window.min_piece = min;
            window.max_piece = max;
        }
        (Some(min), None) => window.min_piece = window.min_piece.max(min),
        (None, Some(max)) => window.max_piece = window.max_piece.min(max),
        (None, None) => (),
    }
    window.min_piece >= 0
        && window.max_piece >= window.min_piece
        && window.max_piece <= u32::MAX as i64
}

#[cfg(test)]
pub(super) fn prepare(
    _peer_id: u64,
    upstream: ConnectedUpstream,
    start: u64,
    head: u64,
    identity: &Identity,
    reachability: Option<&MonitorReceiver>,
) -> WriteJob {
    prepare_with_policy(
        Start {
            cursor: start,
            head,
        },
        upstream,
        identity,
        reachability,
        &Default::default(),
        WorkerOwnership::new(1).admission(),
    )
}
pub(super) fn prepare_with_policy(
    start: Start,
    mut upstream: ConnectedUpstream,
    identity: &Identity,
    reachability: Option<&MonitorReceiver>,
    policy: &crate::peer_policy::PeerPolicy,
    admission: WorkerAdmission,
) -> WriteJob {
    let Start {
        cursor: start,
        head,
    } = start;
    // Observe the already-received echo exactly once, before any write can fail
    // or be cancelled. The returned future owns no observer/identity borrow.
    if let Some(ip) = upstream.yourip {
        // Read now: a reload can turn inbound serving on or off under a running session.
        if let Some(monitor) = reachability.and_then(|current| current.borrow().clone()) {
            monitor.observe_yourip(ip);
        }
        // Identity mode learns our public address from the same echo. No identity, no work.
        crate::engine_location::note_public_address(ip, (*upstream.addr.ip()).into());
    }
    let hs = OutgoingExtendedHandshake {
        ace_metadata_version: 1,
        ut_metadata_id: 2,
        mi: Some(WireLivePosition {
            min_piece: start as i64,
            max_piece: head as i64,
            position: -1,
            distance_from_source: 1,
        }),
        node: policy.node_fields(),
        peer_ip: Some(upstream.addr.ip().octets()),
        metadata_size: None,
    };
    let message = PeerMessage::Extended {
        ext_id: 0,
        payload: hs.sign_and_encode(identity),
    };
    Box::pin(async move {
        let permit = admission.acquire().await;
        #[cfg(test)]
        let observed_addr = upstream.addr;
        let write = async {
            upstream.session.send(&message).await?;
            upstream.session.send(&PeerMessage::Interested).await
        };
        #[cfg(test)]
        let write = async {
            let mut write = std::pin::pin!(write);
            std::future::poll_fn(|cx| {
                let result = std::future::Future::poll(write.as_mut(), cx);
                if result.is_pending() {
                    let _ = ACTIVATION_PROBE.try_with(|probe| {
                        if probe.addr == observed_addr {
                            probe.pending.notify_one();
                        }
                    });
                }
                result
            })
            .await
        };
        if write.await.is_err() {
            return Err(upstream.addr);
        }
        Ok(Prepared {
            upstream,
            permit,
            deferred: Vec::new(),
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reachability::ReachabilityMonitor;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn probe_updates_complete_windows_and_only_narrows_partial_ones() {
        let mut window = WireLivePosition {
            min_piece: 1,
            max_piece: 2,
            position: 1,
            distance_from_source: 1,
        };
        assert!(update_probe_window(
            &mut window,
            b"d9:max_piecei6e9:min_piecei3ee"
        ));
        assert_eq!((window.min_piece, window.max_piece), (3, 6));
        assert!(update_probe_window(
            &mut window,
            b"d2:mid9:max_piecei7e9:min_piecei4eee"
        ));
        assert_eq!((window.min_piece, window.max_piece), (4, 7));
        assert!(update_probe_window(&mut window, b"d9:max_piecei9ee"));
        assert_eq!((window.min_piece, window.max_piece), (4, 7));
        assert!(!update_probe_window(&mut window, b"d9:min_piecei9ee"));
    }

    #[tokio::test]
    async fn preparation_observes_echo_once_even_when_cancelled_or_writes_fail() {
        let monitor = Arc::new(ReachabilityMonitor::default());
        // Inbound serving was off when this session took its receiver and is turned on later.
        let (inbound, current) = tokio::sync::watch::channel(None);
        inbound.send_replace(Some(monitor.clone()));
        let identity = Identity::generate();
        for fail in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = match listener.local_addr().unwrap() {
                std::net::SocketAddr::V4(addr) => addr,
                _ => unreachable!(),
            };
            let mut socket = TcpStream::connect(addr).await.unwrap();
            let (mut remote, _) = listener.accept().await.unwrap();
            if fail {
                socket.shutdown().await.unwrap();
            }
            let job = prepare(
                1,
                ConnectedUpstream {
                    session: PeerSession::new(socket),
                    addr,
                    window: WireLivePosition {
                        min_piece: 0,
                        max_piece: 1,
                        position: 0,
                        distance_from_source: 1,
                    },
                    unchoked: false,
                    yourip: Some(std::net::Ipv4Addr::new(192, 0, 2, 1).into()),
                    client: Default::default(),
                },
                0,
                1,
                &identity,
                Some(&current),
            );
            let expected = if fail { 2 } else { 1 };
            assert_eq!(monitor.observed().unwrap().total, expected);
            if fail {
                assert!(job.await.is_err());
            } else {
                drop(job);
            }
            assert_eq!(monitor.observed().unwrap().total, expected);
            let mut bytes = Vec::new();
            tokio::time::timeout(Duration::from_secs(1), remote.read_to_end(&mut bytes))
                .await
                .unwrap()
                .unwrap();
            assert!(bytes.is_empty());
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn private_activation_and_gossip_wire_do_not_advertise_inbound_port() {
    for private in [false, true] {
        for gossip in [false, true] {
            let observed = tokio::time::timeout(Duration::from_secs(2), async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let std::net::SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
                    unreachable!()
                };
                let client = TcpStream::connect(addr).await.unwrap();
                let (remote, _) = listener.accept().await.unwrap();
                let policy = if private {
                    crate::peer_policy::PeerPolicy::from_private_peers(Some(&addr.to_string()))
                        .unwrap()
                } else {
                    Default::default()
                };
                let upstream = ConnectedUpstream {
                    session: PeerSession::new(client),
                    addr,
                    window: WireLivePosition {
                        min_piece: 1,
                        max_piece: 2,
                        position: 1,
                        distance_from_source: 1,
                    },
                    unchoked: false,
                    yourip: None,
                    client: Default::default(),
                };
                let identity = Identity::generate();
                let mut remote = PeerSession::new(remote);
                let capture = async {
                    let PeerMessage::Extended { ext_id: 0, payload } =
                        remote.read_message().await.unwrap()
                    else {
                        panic!("signed extension")
                    };
                    payload
                };
                if gossip {
                    let job = pool_support::stale_gossip_job_with_policy(
                        upstream,
                        &identity,
                        tokio::time::Instant::now() + Duration::from_millis(50),
                        &policy,
                    );
                    let (_, payload) = tokio::join!(job, capture);
                    payload
                } else {
                    let job = prepare_with_policy(
                        Start { cursor: 1, head: 2 },
                        upstream,
                        &identity,
                        None,
                        &policy,
                        WorkerOwnership::new(1).admission(),
                    );
                    let (written, payload) = tokio::join!(job, capture);
                    drop(written.unwrap());
                    payload
                }
            })
            .await
            .expect("bounded activation/gossip capture");
            crate::peer_policy::assert_signed_listen_port(
                &observed,
                if private { 0 } else { 8621 },
            );
        }
    }
}

#[cfg(test)]
mod probe_interest_tests {
    use super::*;

    /// Run a probe that reads `frames` and return the messages admission would replay.
    async fn deferred_after(frames: &[PeerMessage]) -> Vec<PeerMessage> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let std::net::SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
            unreachable!();
        };
        let client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let mut server = PeerSession::new(server);
        let permit = worker_ownership::WorkerOwnership::new(1)
            .admission()
            .acquire()
            .await;
        let prepared = Prepared {
            upstream: ConnectedUpstream {
                session: PeerSession::new(client),
                addr,
                window: WireLivePosition {
                    min_piece: 0,
                    max_piece: 10,
                    position: -1,
                    distance_from_source: 1,
                },
                // Choked: the probe waits for frames until the peer unchokes.
                unchoked: false,
                yourip: None,
                client: Default::default(),
            },
            permit,
            deferred: Vec::new(),
        };
        for frame in frames.iter().chain([&PeerMessage::Unchoke]) {
            server.send(frame).await.unwrap();
        }
        let write: WriteJob = Box::pin(async move { Ok(prepared) });
        let deadline = Instant::now() + Duration::from_secs(5);
        let prepared = await_probe(write, addr, deadline, None)
            .await
            .unwrap_or_else(|_| panic!("probe admitted"));
        assert!(prepared.upstream.unchoked);
        prepared.deferred
    }

    #[tokio::test]
    async fn withdrawn_interest_is_not_replayed_on_admission() {
        // Each replayed Interested runs one reciprocal unchoke decision.
        assert!(
            deferred_after(&[PeerMessage::Interested, PeerMessage::NotInterested])
                .await
                .is_empty()
        );
        assert_eq!(
            deferred_after(&[
                PeerMessage::Interested,
                PeerMessage::NotInterested,
                PeerMessage::Interested,
            ])
            .await,
            [PeerMessage::Interested]
        );
    }
}
