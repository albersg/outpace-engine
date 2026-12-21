//! Read this daemon's signed broadcast pieces directly from the producer's store.

use crate::broadcast::{cancelled, Broadcast, BroadcastPublication};
use crate::provider::{LivePositionStats, SourceStats, TsSource};
use ace_media::mpegts::TsResync;
use ace_swarm::store::PieceStore;
use ace_swarm::types::StreamMetadata;
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::watch;

pub(in crate::ace_provider) struct BroadcastSource {
    broadcast: Broadcast,
    metadata: StreamMetadata,
    published: watch::Receiver<BroadcastPublication>,
    stopped: watch::Receiver<bool>,
    next_piece: Option<u64>,
    resync: TsResync,
    discontinuity: bool,
}

impl BroadcastSource {
    pub(in crate::ace_provider) fn new(broadcast: Broadcast, metadata: StreamMetadata) -> Self {
        Self {
            published: broadcast.cursor.published.subscribe(),
            stopped: broadcast.cursor.cancel.clone(),
            broadcast,
            metadata,
            next_piece: None,
            resync: TsResync::new(),
            discontinuity: false,
        }
    }

    async fn read(&mut self) -> Option<Bytes> {
        loop {
            let ready = {
                let published = self.published.borrow_and_update();
                published.latest.and_then(|latest| {
                    let index = self.next_piece.unwrap_or(latest.index);
                    (index <= latest.index).then(|| {
                        let wire_len = if index == latest.index {
                            latest.wire_len
                        } else {
                            published
                                .short_length(index)
                                .unwrap_or(self.broadcast.geometry.piece_length as usize)
                        };
                        (latest.index, index, wire_len)
                    })
                })
            };
            if let Some((latest_index, index, wire_len)) = ready {
                if let Some(payload) = read_payload(&self.broadcast, index, wire_len).await {
                    self.next_piece = Some(index + 1);
                    let bytes = self.resync.push(&payload);
                    if !bytes.is_empty() {
                        return Some(Bytes::from(bytes));
                    }
                } else {
                    // Eviction or an interrupted producer can leave a gap. Resume at
                    // the live edge and never carry a partial TS packet across the gap.
                    self.resync = TsResync::new();
                    self.discontinuity = true;
                    self.next_piece = Some(if index < latest_index {
                        latest_index
                    } else {
                        index + 1
                    });
                }
                continue;
            }
            self.published.changed().await.ok()?;
        }
    }
}

async fn read_payload(broadcast: &Broadcast, index: u64, wire_len: usize) -> Option<Vec<u8>> {
    let chunk_len = broadcast.geometry.chunk_length as usize;
    let payload_len = wire_len.checked_sub(broadcast.auth.signature_len())?;
    let mut payload = Vec::with_capacity(payload_len);
    for (number, offset) in (0..wire_len).step_by(chunk_len).enumerate() {
        let (chunk, _) = PieceStore::shared_chunk(&broadcast.store, index, number as u16).await?;
        if chunk.len() != chunk_len.min(wire_len - offset) {
            return None;
        }
        // The producer appends the signature after the media, even on a short final piece.
        let media_len = chunk.len().min(payload_len.saturating_sub(offset));
        payload.extend_from_slice(&chunk[..media_len]);
    }
    Some(payload)
}

#[async_trait]
impl TsSource for BroadcastSource {
    async fn next(&mut self) -> Option<Bytes> {
        let mut stopped = self.stopped.clone();
        tokio::select! {
            biased;
            () = cancelled(&mut stopped) => None,
            bytes = self.read() => bytes,
        }
    }

    fn take_discontinuity(&mut self) -> bool {
        std::mem::take(&mut self.discontinuity)
    }

    fn stats(&self) -> SourceStats {
        SourceStats {
            // Let the normal startup buffer release once it has caught up with the
            // producer, even if the configured prebuffer target exceeds the live window.
            livepos: self
                .published
                .borrow()
                .latest
                .map(|piece| LivePositionStats {
                    delivered: self.next_piece,
                    last: Some(piece.index),
                    head: Some(piece.index),
                    ..LivePositionStats::default()
                }),
            ..SourceStats::default()
        }
    }

    fn metadata(&self) -> StreamMetadata {
        self.metadata.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broadcast::{BroadcastRegistry, ProducerKind, ProducerSession};
    use ace_swarm::listen::SeedRegistry;

    async fn producer(
        registry: &BroadcastRegistry,
        seeds: &SeedRegistry,
    ) -> (Broadcast, ProducerSession) {
        registry
            .acquire_producer("synthetic-local", &[], seeds, 4 << 20, ProducerKind::RawPut)
            .await
            .unwrap()
    }

    async fn next(reader: &mut BroadcastSource) -> Bytes {
        tokio::time::timeout(std::time::Duration::from_secs(2), reader.next())
            .await
            .expect("published piece should be available")
            .unwrap()
    }

    fn packets(count: usize, marker: u8) -> Vec<u8> {
        let mut bytes = vec![marker; count * 188];
        for packet in bytes.as_chunks_mut::<188>().0 {
            packet[0] = 0x47;
        }
        bytes
    }

    #[test]
    fn short_publication_history_excludes_failed_writes() {
        use crate::broadcast::PublishedPiece;

        let mut published = BroadcastPublication::default();
        for index in 1..=4 {
            published.record_short_piece(
                PublishedPiece {
                    index,
                    wire_len: 512,
                },
                Some((1, 1)),
            );
        }
        assert_eq!(published.short_length(1), Some(512));
        for index in 2..=4 {
            assert_eq!(published.short_length(index), None);
        }
        published.record_short_piece(
            PublishedPiece {
                index: 5,
                wire_len: 512,
            },
            Some((5, 5)),
        );
        assert_eq!(published.short_length(1), None);
        assert_eq!(published.short_length(5), Some(512));
    }

    #[tokio::test]
    async fn lagging_reader_delivers_short_piece_after_producer_reattaches() {
        let registry = BroadcastRegistry::new();
        let seeds = SeedRegistry::new();
        let (broadcast, mut first) = producer(&registry, &seeds).await;
        let capacity = broadcast.geometry.piece_length as usize - broadcast.auth.signature_len();
        let full_packets = capacity.div_ceil(188);
        let mut reader = BroadcastSource::new(broadcast, StreamMetadata::default());
        let media = packets(full_packets, 0x11);
        let tail = packets(9, 0x22);
        let mut upload = media.clone();
        upload.extend_from_slice(&tail);
        // Ingest keeps one TS packet of lookahead.
        upload.extend_from_slice(&packets(1, 0x22));
        let mut ingest = first.open_ingest().unwrap();
        ingest.push_bytes(&upload).await.unwrap();
        let initial = next(&mut reader).await;
        assert_eq!(initial, media[..(capacity / 188 - 1) * 188]);

        ingest.finish().await.unwrap();
        drop(ingest);
        drop(first);

        let (_, mut second) = producer(&registry, &seeds).await;
        let mut ingest = second.open_ingest().unwrap();
        let second_upload = packets(11, 0x33);
        ingest.push_bytes(&second_upload).await.unwrap();
        ingest.finish().await.unwrap();
        drop(ingest);
        drop(second);

        let (_, mut third) = producer(&registry, &seeds).await;
        let mut ingest = third.open_ingest().unwrap();
        ingest
            .push_bytes(&packets(full_packets + 1, 0x44))
            .await
            .unwrap();

        let resumed = next(&mut reader).await;
        let mut expected = media[initial.len()..].to_vec();
        expected.extend_from_slice(&tail[..tail.len() - 188]);
        assert_eq!(
            (resumed.len(), reader.take_discontinuity()),
            (expected.len(), false)
        );
        assert_eq!(resumed, expected);

        let resumed = next(&mut reader).await;
        let mut expected = tail[tail.len() - 188..].to_vec();
        expected.extend_from_slice(&second_upload[..second_upload.len() - 2 * 188]);
        assert_eq!(resumed, expected);
        assert_eq!(
            next(&mut reader).await[..188],
            second_upload[second_upload.len() - 2 * 188..second_upload.len() - 188],
        );
        assert!(!reader.take_discontinuity());
    }

    #[tokio::test]
    #[ignore = "bounded release measurement for the local broadcast read path"]
    async fn local_broadcast_read_measurement() {
        let registry = BroadcastRegistry::new();
        let seeds = SeedRegistry::new();
        let (broadcast, mut producer) = producer(&registry, &seeds).await;
        let first_piece = broadcast.cursor.start_piece();
        let capacity = broadcast.geometry.piece_length as usize - broadcast.auth.signature_len();
        let mut reader = BroadcastSource::new(broadcast, StreamMetadata::default());
        let mut ingest = producer.open_ingest().unwrap();
        ingest
            .push_bytes(&packets((capacity * 2).div_ceil(188), 0x11))
            .await
            .unwrap();
        ingest.push_bytes(&packets(9, 0x22)).await.unwrap();
        ingest.finish().await.unwrap();

        for _ in 0..5 {
            let start = std::time::Instant::now();
            let mut total = 0;
            for _ in 0..20_000 {
                reader.next_piece = Some(first_piece);
                reader.resync = TsResync::new();
                total += std::hint::black_box(reader.read().await.unwrap()).len();
            }
            eprintln!("{total} bytes in {:?}", start.elapsed());
        }
    }
}
