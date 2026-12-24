use super::*;
use ace_swarm::vod::VodError;
use std::ops::Range;
use tokio::sync::{watch, Mutex, Notify};

#[cfg(test)]
tokio::task_local! {
    pub(super) static VOD_DISCOVERY: Arc<dyn Fn() -> Vec<SocketAddrV4> + Send + Sync>;
}

async fn discover_vod_peers(info: &VodInfo, announce_port: u16) -> Vec<SocketAddrV4> {
    #[cfg(test)]
    if let Ok(peers) = VOD_DISCOVERY.try_with(|discover| discover()) {
        return peers;
    }
    discover_peers(
        &info.trackers,
        &info.infohash,
        &random_peer_id(),
        announce_port,
    )
    .await
}
/// Pieces queued for a reader that is slower than the swarm, and the bytes they may hold.
const RANGE_QUEUE: usize = 64;
const MAX_RANGE_QUEUE_BYTES: u64 = 16 * 1024 * 1024;
/// Pieces fetched by one batch, which keeps them all in memory until it ends, and the bytes
/// they may hold. Every batch dials its peers again, so a smaller limit costs throughput: this
/// one leaves batches of pieces up to 1 MiB as they were.
const DOWNLOAD_BATCH: u64 = 64;
const MAX_BATCH_BYTES: u64 = 64 * 1024 * 1024;
const MAX_RANGE_DOWNLOADS: usize = 2;

fn range_queue_cap(piece_length: u64) -> usize {
    if piece_length == 0 {
        return 1;
    }
    let by_bytes = usize::try_from(MAX_RANGE_QUEUE_BYTES / piece_length).unwrap_or(RANGE_QUEUE);
    by_bytes.clamp(1, RANGE_QUEUE)
}

fn download_batch_cap(piece_length: u64) -> u64 {
    if piece_length == 0 {
        return 1;
    }
    (MAX_BATCH_BYTES / piece_length).clamp(1, DOWNLOAD_BATCH)
}

fn prefix_fits(held_bytes: u64, next_piece_bytes: u64) -> bool {
    held_bytes == 0 || held_bytes.saturating_add(next_piece_bytes) <= MAX_RANGE_QUEUE_BYTES
}

/// One whole verified piece from the cache, assembled chunk by chunk. `shared_block` is the
/// peer-facing API and refuses anything over one 16 KiB BitTorrent request, so asking it for a
/// whole multi-chunk piece always missed and every overlapping read re-downloaded the piece.
/// Any absent or short chunk is a miss rather than a shifted, partial piece.
async fn cached_piece(
    store: &Arc<tokio::sync::Mutex<PieceStore>>,
    info: &VodInfo,
    piece: u64,
) -> Option<Bytes> {
    let length = info.piece_size(piece);
    let chunk_length = info.chunk_length;
    if length == 0 || length > ace_swarm::resolve::MAX_PIECE_LENGTH || chunk_length == 0 {
        return None;
    }
    let chunks = u16::try_from(length.div_ceil(chunk_length)).ok()?;
    // Check the first chunk before reserving a whole piece, so a miss allocates nothing extra.
    let (mut bytes, _) = PieceStore::shared_chunk(store, piece, 0).await?;
    if bytes.len() as u64 != length.min(chunk_length) {
        return None;
    }
    bytes.reserve_exact(length as usize - bytes.len());
    for index in 1..chunks {
        let (chunk, _) = PieceStore::shared_chunk(store, piece, index).await?;
        let expected = (length - u64::from(index) * chunk_length).min(chunk_length);
        if chunk.len() as u64 != expected {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    Some(Bytes::from(bytes))
}

/// Remember a discovery result for later range reads, but only a nonempty one: caching an empty
/// result would make a VOD whose first lookup found nobody unplayable for the store's lifetime.
fn remember_peers(slot: &mut Option<Vec<SocketAddrV4>>, discovered: &[SocketAddrV4]) {
    if !discovered.is_empty() {
        *slot = Some(discovered.to_vec());
    }
}

/// The leading run of `[first_piece, end_piece)` already present in `cache`, up to
/// [`MAX_RANGE_QUEUE_BYTES`]. Returns those pieces' bytes plus the first index not among them, so
/// `open_range` serves the prefix from memory and leaves the rest to [`RangeDownloads::serve`],
/// which reads further cached pieces one at a time and downloads the missing ones. For the common
/// sequential-read pattern (each segment covers a still-hot piece plus at most one new one), the
/// shared piece is served from cache and never re-downloaded.
async fn cached_prefix(
    store: &Arc<tokio::sync::Mutex<PieceStore>>,
    info: &VodInfo,
    first_piece: u64,
    end_piece: u64,
) -> (Vec<Bytes>, u64) {
    let mut prefix = Vec::new();
    let mut held_bytes = 0u64;
    let mut p = first_piece;
    while p < end_piece {
        if !prefix_fits(held_bytes, info.piece_size(p)) {
            break;
        }
        match cached_piece(store, info, p).await {
            Some(bytes) => {
                held_bytes = held_bytes.saturating_add(bytes.len() as u64);
                prefix.push(bytes);
                p += 1;
            }
            None => break,
        }
    }
    (prefix, p)
}

/// Whether every piece of `pieces` is in the cache, without reading any.
async fn all_cached(
    store: &Arc<tokio::sync::Mutex<PieceStore>>,
    info: &VodInfo,
    pieces: Range<u64>,
) -> bool {
    // `PieceStore::has_piece` expects a full piece, which a short final one is not.
    let last = info.piece_count() - 1;
    let short_last = pieces.contains(&last) && info.piece_size(last) < info.piece_length;
    let whole = pieces.start..pieces.end - u64::from(short_last);
    let held = {
        let store = store.lock().await;
        whole.into_iter().all(|piece| store.has_piece(piece))
    };
    held && (!short_last || cached_piece(store, info, last).await.is_some())
}

/// A resolved VOD ready to serve byte ranges. Holds the descriptor geometry plus the discovery
/// inputs `open_range` needs, along with a shared bounded piece cache and reusable peer list for
/// the many range reads of one playback (HLS segments, seeks).
pub(super) struct AceVodContent {
    pub(super) peer_policy: ace_swarm::peer_policy::PeerPolicy,
    pub(super) info: Arc<VodInfo>,
    pub(super) bootstrap_peers: Vec<SocketAddrV4>,
    pub(super) announce_peer_port: tokio::sync::watch::Receiver<Option<u16>>,
    /// Shared cache/reseed store and the producer lease anchoring its registry lifetime.
    pub(super) store: (Arc<tokio::sync::Mutex<PieceStore>>, SeedLease),
    /// Nonempty discovery result reused across range reads until those peers fail to supply a piece.
    pub(super) peers: Arc<tokio::sync::Mutex<Option<Vec<SocketAddrV4>>>>,
    pub(super) downloads: Arc<RangeDownloads>,
    /// Set when a disk cache write failed because the disk is full. The running range stops,
    /// and every later range open fails with `no_space` until the handle is dropped.
    pub(super) no_space: Arc<std::sync::atomic::AtomicBool>,
    /// Per-file free-space preflight for a multi-file torrent; `None` for single-file content
    /// (checked once at resolution) and for test handles that skip the disk check.
    pub(super) file_preflight: Option<FilePreflight>,
}

/// Selected-file disk preflight state: one bit per raw `info.files` index whose check passed,
/// so each file is checked at most once per resolved handle (as a single-file VOD is checked
/// once per resolution). A file not checked yet uses the reserve in force when it starts, however
/// long ago the handle was resolved. Bounded by the decoder's file-count limit.
pub(super) struct FilePreflight {
    passed: Box<[std::sync::atomic::AtomicU64]>,
    cache_dir: std::path::PathBuf,
    store_policy: Arc<crate::store_policy::StorePolicy>,
}

impl FilePreflight {
    pub(super) fn new(
        files: usize,
        cache_dir: std::path::PathBuf,
        store_policy: Arc<crate::store_policy::StorePolicy>,
    ) -> Self {
        Self {
            passed: (0..files.div_ceil(64))
                .map(|_| std::sync::atomic::AtomicU64::new(0))
                .collect(),
            cache_dir,
            store_policy,
        }
    }

    fn passed(&self, index: usize) -> bool {
        self.passed.get(index / 64).is_some_and(|word| {
            word.load(std::sync::atomic::Ordering::Acquire) & (1 << (index % 64)) != 0
        })
    }

    fn mark(&self, index: usize) {
        if let Some(word) = self.passed.get(index / 64) {
            word.fetch_or(1 << (index % 64), std::sync::atomic::Ordering::AcqRel);
        }
    }
}

impl AceVodContent {
    /// Peers for this VOD. Reuse a nonempty result and use configured peers directly.
    async fn peers(&self) -> Vec<SocketAddrV4> {
        let mut guard = self.peers.lock().await;
        if self.peer_policy.is_private() {
            return self.peer_policy.endpoints();
        }
        if let Some(peers) = guard.as_ref() {
            return peers.clone();
        }
        let discovered = if self.bootstrap_peers.is_empty() {
            let announce_port = self.announce_peer_port.borrow().unwrap_or(0);
            discover_vod_peers(&self.info, announce_port).await
        } else {
            self.bootstrap_peers.clone()
        };
        remember_peers(&mut guard, &discovered);
        discovered
    }
}

#[async_trait]
impl VodContent for AceVodContent {
    fn content_length(&self) -> u64 {
        self.info.total_length
    }

    async fn open_range(
        &self,
        start: u64,
        end: u64,
    ) -> Result<Box<dyn VodByteSource>, ProviderError> {
        let total = self.info.total_length;
        if total == 0 || start > end || end >= total {
            return Err(ProviderError::Backend(format!(
                "vod range [{start}, {end}] out of bounds for {total}-byte content"
            )));
        }
        if self.no_space.load(std::sync::atomic::Ordering::Acquire) {
            return Err(no_space_mid_download());
        }
        let piece_length = self.info.piece_length;
        // The contiguous pieces covering [start, end]. `download_vod_pieces` verifies each whole
        // piece against its SHA-1 hash before emitting it, so trimming its output to the range
        // never yields an unverified byte.
        let first_piece = start / piece_length;
        let end_piece = end / piece_length + 1;

        // Serve any already-cached leading pieces from memory; only download the missing suffix.
        let (prefix, download_from) =
            cached_prefix(&self.store.0, &self.info, first_piece, end_piece).await;

        let (tx, rx) = mpsc::channel(range_queue_cap(piece_length));
        if download_from < end_piece {
            // A longer cached range than the prefix may hold needs no peers, so it must not
            // wait for a search, or fail when that finds nobody. If a piece is evicted before
            // it is read, the download searches for peers then.
            let cached = all_cached(&self.store.0, &self.info, download_from..end_piece).await;
            let peers = if !cached {
                self.peers().await
            } else if self.peer_policy.is_private() {
                self.peer_policy.endpoints()
            } else {
                // Empty without bootstrap peers: the download reads the remembered list itself.
                // Reading it here could wait for another range's search, which holds its lock.
                self.bootstrap_peers.clone()
            };
            if self.no_space.load(Ordering::Acquire) {
                return Err(no_space_mid_download());
            }
            crate::alog!(
                "[ace] open_range [{start}, {end}]: pieces [{download_from}, {end_piece}) \
                 (prefix {} cached), {} peer(s)",
                prefix.len(),
                peers.len()
            );
            // An empty first search is not a failed cached list. The next range
            // read tries again. Rediscovery below runs only after a nonempty list
            // was unable to supply a piece.
            if peers.is_empty() && !cached {
                return Err(ProviderError::NoPeers("no VOD peers discovered".into()));
            }
            let download = RangeDownload {
                info: self.info.clone(),
                peers,
                discovery: (self.bootstrap_peers.is_empty() && !self.peer_policy.is_private())
                    .then(|| RangePeerDiscovery {
                        peers: self.peers.clone(),
                        announce_peer_port: self.announce_peer_port.clone(),
                    }),
                #[cfg(test)]
                discovery_override: VOD_DISCOVERY.try_with(Arc::clone).ok(),
                store: self.store.0.clone(),
                peer_policy: self.peer_policy.clone(),
                no_space: self.no_space.clone(),
            };
            tokio::spawn(
                self.downloads
                    .clone()
                    .serve(download, download_from..end_piece, tx),
            );
        }

        // The first covering piece begins at `first_piece * piece_length`; drop the bytes before
        // `start`, then emit exactly the range length.
        let skip = start - first_piece * piece_length;
        let emit_len = end - start + 1;
        Ok(Box::new(VodSource {
            prefix: prefix.into(),
            rx,
            skip,
            remaining: emit_len,
            emit_len,
        }))
    }

    fn files(&self) -> Option<&[ace_swarm::types::VodFile]> {
        self.info.files.as_deref()
    }

    /// Check that the selected file's covering pieces, minus those the shared store already
    /// holds, fit on the disk cache. Runs once per file per handle: one store inspection and
    /// one free-space query, never on the piece path.
    async fn prepare_file(&self, index: usize) -> Result<(), ProviderError> {
        let Some(file) = self
            .info
            .files
            .as_deref()
            .and_then(|files| files.get(index))
        else {
            return Err(ProviderError::Backend("VOD file index out of range".into()));
        };
        let Some(preflight) = &self.file_preflight else {
            return Ok(());
        };
        if file.length == 0 || preflight.passed(index) {
            return Ok(());
        }
        let piece_length = self.info.piece_length;
        let first_piece = file.offset / piece_length;
        let end_piece = (file.offset + file.length - 1) / piece_length + 1;
        let covering =
            (end_piece * piece_length).min(self.info.total_length) - first_piece * piece_length;
        let (budget, held) = {
            let guard = self.store.0.lock().await;
            if !guard.is_disk_backed() {
                preflight.mark(index);
                return Ok(());
            }
            let held = guard
                .have_pieces()
                .into_iter()
                .filter(|piece| (first_piece..end_piece).contains(piece))
                .map(|piece| self.info.piece_size(piece))
                .sum::<u64>();
            (guard.max_bytes(), held)
        };
        let dir = preflight.cache_dir.clone();
        let available =
            tokio::task::spawn_blocking(move || crate::disk_space::available_bytes(&dir))
                .await
                .ok()
                .flatten();
        crate::disk_space::check_fit(
            covering,
            budget,
            held,
            self.info.chunk_length,
            available,
            preflight.store_policy.vod_disk_reserve(),
        )
        .map_err(|no_space| {
            crate::alog!(
                "[vod] file start refused: code=no_space required={} available={}",
                no_space.required,
                no_space.available
            );
            ProviderError::NoSpace(no_space.message())
        })?;
        preflight.mark(index);
        Ok(())
    }
}

/// A batch owns its interval and one of the download slots until the swarm workers exit.
/// The result buffer is shared by the ranges reading it and fits even when a body stops draining.
#[derive(Default)]
pub(super) struct RangeDownloads {
    active: Mutex<Vec<ActiveBatch>>,
    changed: Notify,
}

struct ActiveBatch {
    pieces: Range<u64>,
    // Cleared when the last reader cancels, while the slot still belongs to these workers.
    results: Option<watch::Sender<Vec<Bytes>>>,
}

enum RangeRead {
    Cached(Bytes),
    Batch(Range<u64>, watch::Receiver<Vec<Bytes>>),
}

#[derive(Clone)]
struct RangeDownload {
    info: Arc<VodInfo>,
    peers: Vec<SocketAddrV4>,
    discovery: Option<RangePeerDiscovery>,
    #[cfg(test)]
    discovery_override: Option<Arc<dyn Fn() -> Vec<SocketAddrV4> + Send + Sync>>,
    store: Arc<Mutex<PieceStore>>,
    peer_policy: ace_swarm::peer_policy::PeerPolicy,
    no_space: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Clone)]
struct RangePeerDiscovery {
    peers: Arc<Mutex<Option<Vec<SocketAddrV4>>>>,
    announce_peer_port: watch::Receiver<Option<u16>>,
}

impl RangeDownload {
    async fn fetch(&self, pieces: Range<u64>, tx: mpsc::Sender<Bytes>) {
        let mut next_piece = pieces.start;
        let mut peers = match &self.discovery {
            Some(discovery) => discovery.peers.lock().await.clone(),
            None => None,
        }
        .unwrap_or_else(|| self.peers.clone());

        for retry in [false, true] {
            let Err(error) = ace_swarm::vod::download_vod_pieces_with_peer_policy(
                self.info.clone(),
                peers.clone(),
                tx.clone(),
                next_piece,
                pieces.end,
                self.peer_policy.clone(),
            )
            .await
            else {
                return;
            };
            crate::alog!("[ace] vod range download attempt failed: {error:?}");
            let (VodError::Unrecoverable(piece), Some(discovery)) = (error, &self.discovery) else {
                return;
            };

            let refresh = async {
                let mut cached = discovery.peers.lock().await;
                // Another download may already have replaced this failed peer list.
                if let Some(replacement) = cached.as_ref().filter(|cached| **cached != peers) {
                    return replacement.clone();
                }
                *cached = None;
                if retry {
                    return Vec::new();
                }
                let announce_port = discovery.announce_peer_port.borrow().unwrap_or(0);
                let replacement = discover_vod_peers(&self.info, announce_port).await;
                remember_peers(&mut cached, &replacement);
                replacement
            };
            peers = tokio::select! {
                biased;
                _ = tx.closed() => return,
                peers = refresh => peers,
            };
            if peers.is_empty() {
                return;
            }
            // The coordinator already sent the verified prefix on this channel.
            next_piece = piece;
        }
    }
}

impl RangeDownloads {
    async fn serve(
        self: Arc<Self>,
        download: RangeDownload,
        pieces: Range<u64>,
        tx: mpsc::Sender<Bytes>,
    ) {
        let mut cursor = pieces.start;
        while cursor < pieces.end {
            let read = tokio::select! {
                biased;
                _ = tx.closed() => return,
                read = self.read(&download, cursor..pieces.end) => read,
            };
            match read {
                Some(RangeRead::Cached(bytes)) => {
                    if tx.send(bytes).await.is_err() {
                        return;
                    }
                    cursor += 1;
                }
                Some(RangeRead::Batch(batch, mut results)) => {
                    let end = batch.end.min(pieces.end);
                    while cursor < end {
                        let offset = (cursor - batch.start) as usize;
                        let bytes = loop {
                            if let Some(bytes) = results.borrow_and_update().get(offset).cloned() {
                                break bytes;
                            }
                            tokio::select! {
                                biased;
                                _ = tx.closed() => return,
                                change = results.changed() => {
                                    if change.is_err() {
                                        return;
                                    }
                                }
                            }
                        };
                        if tx.send(bytes).await.is_err() {
                            return;
                        }
                        cursor += 1;
                    }
                }
                None => return,
            }
        }
    }

    async fn read(
        self: &Arc<Self>,
        download: &RangeDownload,
        pieces: Range<u64>,
    ) -> Option<RangeRead> {
        loop {
            let changed = self.changed.notified();
            let mut active = self.active.lock().await;
            // Look in the cache first, so a cached piece never depends on what a download does:
            // the batch for it may be stuck, or a write may have found the disk full. The lock
            // keeps a batch from ending, and so from caching the piece, between here and below.
            if let Some(bytes) = cached_piece(&download.store, &download.info, pieces.start).await {
                return Some(RangeRead::Cached(bytes));
            }
            if download.no_space.load(Ordering::Acquire) {
                return None;
            }
            if let Some(batch) = active
                .iter()
                .find(|batch| batch.pieces.contains(&pieces.start))
            {
                if let Some(results) = &batch.results {
                    return Some(RangeRead::Batch(batch.pieces.clone(), results.subscribe()));
                }
            } else if active.len() < MAX_RANGE_DOWNLOADS {
                let mut end = pieces
                    .end
                    .min(pieces.start + download_batch_cap(download.info.piece_length));
                for batch in &*active {
                    if batch.pieces.start > pieces.start {
                        end = end.min(batch.pieces.start);
                    }
                }
                // Stop at a cached piece too. A short final piece has fewer chunks than
                // PieceStore::has_piece expects, so check that one with cached_piece.
                {
                    let store = download.store.lock().await;
                    if let Some(cached) =
                        (pieces.start + 1..end).find(|piece| store.has_piece(*piece))
                    {
                        end = cached;
                    }
                }
                let last = download.info.piece_count() - 1;
                if pieces.start < last
                    && last < end
                    && download.info.piece_size(last) < download.info.piece_length
                    && cached_piece(&download.store, &download.info, last)
                        .await
                        .is_some()
                {
                    end = last;
                }
                let pieces = pieces.start..end;
                let (results, reader) =
                    watch::channel(Vec::with_capacity((pieces.end - pieces.start) as usize));
                active.push(ActiveBatch {
                    pieces: pieces.clone(),
                    results: Some(results.clone()),
                });
                tokio::spawn(self.clone().run(download.clone(), pieces.clone(), results));
                return Some(RangeRead::Batch(pieces, reader));
            }
            drop(active);
            changed.await;
        }
    }

    async fn run(
        self: Arc<Self>,
        download: RangeDownload,
        pieces: Range<u64>,
        results: watch::Sender<Vec<Bytes>>,
    ) {
        let (dtx, drx) = mpsc::channel(1);
        let fetch = download.fetch(pieces.clone(), dtx);
        #[cfg(test)]
        let fetch = async {
            match &download.discovery_override {
                Some(discover) => VOD_DISCOVERY.scope(discover.clone(), fetch).await,
                None => fetch.await,
            }
        };
        let publish = async {
            let mut drx = drx;
            for index in pieces.clone() {
                let piece = loop {
                    tokio::select! {
                        biased;
                        _ = results.closed() => {
                            let mut active = self.active.lock().await;
                            // A reader may have joined before we took the lock.
                            if results.receiver_count() == 0 {
                                let batch = active.iter_mut().find(|batch| batch.pieces == pieces).unwrap();
                                batch.results = None;
                                return;
                            }
                        }
                        piece = drx.recv() => match piece {
                            Some(piece) => break piece,
                            None => return,
                        },
                    }
                };
                if download.no_space.load(Ordering::Acquire) {
                    return;
                }
                for (chunk, data) in piece
                    .chunks(download.info.chunk_length as usize)
                    .enumerate()
                {
                    let put = PieceStore::shared_try_put_chunk_with_header(
                        &download.store,
                        index,
                        chunk as u16,
                        [0; 8],
                        data,
                    )
                    .await;
                    if put.is_err_and(crate::disk_space::is_no_space) {
                        download.no_space.store(true, Ordering::Release);
                        crate::alog!("[vod] download stopped at piece {index}: code=no_space");
                        return;
                    }
                }
                results.send_modify(|bytes| bytes.push(piece));
            }
        };
        tokio::join!(fetch, publish);
        let mut active = self.active.lock().await;
        active.retain(|batch| batch.pieces != pieces);
        self.changed.notify_waiters();
    }
}

/// The `no_space` failure for a VOD whose disk cache filled while it downloaded.
pub(super) fn no_space_mid_download() -> ProviderError {
    ProviderError::NoSpace("not enough free disk space: the disk filled during the download".into())
}

/// Streams verified whole-piece bytes trimmed to a byte range: it drops `skip` leading bytes (the
/// offset of `start` inside the first covering piece) and stops after `emit_len` bytes, so a caller
/// only ever sees the requested `[start, end]`. Pieces come first from `prefix` (leading pieces
/// already in the VOD's cache) and then from `rx` (the freshly downloaded suffix) — a single
/// contiguous, in-order stream of the covering pieces.
pub(super) struct VodSource {
    /// Cached leading covering pieces, emitted (and trimmed) before anything from `rx`.
    pub(super) prefix: VecDeque<Bytes>,
    pub(super) rx: mpsc::Receiver<Bytes>,
    /// Bytes still to drop from the front before emitting (offset of `start` in the first piece).
    pub(super) skip: u64,
    /// Bytes still to emit before end-of-range.
    pub(super) remaining: u64,
    /// Total bytes this source will emit (the range length); constant after construction.
    pub(super) emit_len: u64,
}

#[async_trait]
impl VodByteSource for VodSource {
    fn content_length(&self) -> u64 {
        self.emit_len
    }
    async fn next(&mut self) -> Option<Bytes> {
        while self.remaining > 0 {
            // Cached prefix pieces first, then the downloaded suffix.
            let mut chunk = match self.prefix.pop_front() {
                Some(chunk) => chunk,
                None => self.rx.recv().await?,
            };
            if self.skip > 0 {
                if self.skip >= chunk.len() as u64 {
                    self.skip -= chunk.len() as u64;
                    continue;
                }
                chunk = chunk.slice(self.skip as usize..);
                self.skip = 0;
            }
            if chunk.len() as u64 > self.remaining {
                chunk = chunk.slice(..self.remaining as usize);
            }
            self.remaining -= chunk.len() as u64;
            return Some(chunk);
        }
        None
    }
}

#[cfg(test)]
mod remember_peers_tests {
    use super::*;

    #[test]
    fn empty_discovery_is_not_cached_but_a_nonempty_one_is() {
        let mut slot = None;
        remember_peers(&mut slot, &[]);
        assert_eq!(
            slot, None,
            "an empty result must leave the next read free to rediscover"
        );

        let peer = SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 6881);
        remember_peers(&mut slot, &[peer]);
        assert_eq!(slot, Some(vec![peer]));
    }

    #[test]
    fn vod_queue_and_batch_caps_bound_bytes_for_large_pieces() {
        let mib = 1024 * 1024;
        assert_eq!(range_queue_cap(8 * mib), 2);
        assert_eq!(download_batch_cap(8 * mib), 8);
        assert_eq!(range_queue_cap(mib), 16);
        assert_eq!(download_batch_cap(mib), 64);
        assert_eq!(range_queue_cap(256 * 1024), 64);
        assert_eq!(download_batch_cap(256 * 1024), 64);
        assert_eq!(range_queue_cap(32 * mib), 1);
        assert_eq!(download_batch_cap(128 * mib), 1);
        assert_eq!(range_queue_cap(0), 1);
        assert_eq!(download_batch_cap(0), 1);
        assert!(prefix_fits(0, 32 * mib));
        assert!(prefix_fits(8 * mib, 8 * mib));
        assert!(!prefix_fits(8 * mib, 8 * mib + 1));
    }
}
