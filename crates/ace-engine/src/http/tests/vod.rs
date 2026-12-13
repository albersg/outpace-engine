use super::*;

struct FakeVod {
    chunks: std::collections::VecDeque<Bytes>,
    total: u64,
}

#[async_trait]
impl VodByteSource for FakeVod {
    fn content_length(&self) -> u64 {
        self.total
    }
    async fn next(&mut self) -> Option<Bytes> {
        self.chunks.pop_front()
    }
}

#[tokio::test]
async fn vod_response_streams_body_with_content_length() {
    let src = FakeVod {
        chunks: [Bytes::from_static(b"abc"), Bytes::from_static(b"de")]
            .into_iter()
            .collect(),
        total: 5,
    };
    let resp = vod_response_from_source(Box::new(src));
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[header::CONTENT_LENGTH], "5");
    assert_eq!(resp.headers()[header::ACCEPT_RANGES], "bytes");
    let body = response_bytes_limited(resp, 64).await;
    assert_eq!(&body[..], b"abcde");
}

#[test]
fn parse_byte_range_covers_the_range_header_forms() {
    use RangeOutcome::*;
    // No / non-bytes / unparseable / multi-range specs are ignored -> serve the whole file.
    assert!(matches!(parse_byte_range(None, 10), Full));
    assert!(matches!(parse_byte_range(Some("items=0-1"), 10), Full));
    assert!(matches!(parse_byte_range(Some("bytes=abc"), 10), Full));
    assert!(matches!(parse_byte_range(Some("bytes=-"), 10), Full));
    assert!(matches!(parse_byte_range(Some("bytes=0-1,3-4"), 10), Full));
    // Explicit range, clamped to the last byte.
    assert!(matches!(
        parse_byte_range(Some("bytes=2-4"), 10),
        Satisfiable(2, 4)
    ));
    assert!(matches!(
        parse_byte_range(Some("bytes=8-100"), 10),
        Satisfiable(8, 9)
    ));
    // Open-ended: from N to the end.
    assert!(matches!(
        parse_byte_range(Some("bytes=5-"), 10),
        Satisfiable(5, 9)
    ));
    // Suffix: the last N bytes (and a suffix longer than the file clamps to the whole file).
    assert!(matches!(
        parse_byte_range(Some("bytes=-3"), 10),
        Satisfiable(7, 9)
    ));
    assert!(matches!(
        parse_byte_range(Some("bytes=-100"), 10),
        Satisfiable(0, 9)
    ));
    // Out-of-bounds / inverted / zero-suffix are unsatisfiable -> 416.
    assert!(matches!(
        parse_byte_range(Some("bytes=100-200"), 10),
        Unsatisfiable
    ));
    assert!(matches!(
        parse_byte_range(Some("bytes=5-3"), 10),
        Unsatisfiable
    ));
    assert!(matches!(
        parse_byte_range(Some("bytes=-0"), 10),
        Unsatisfiable
    ));
}

// An in-memory VOD provider for exercising the HTTP `/vod` range contract without a swarm.
// (Real SHA-1 verification of served ranges is covered by the ace-swarm vod tests.)
struct MemVodProvider {
    data: Vec<u8>,
}
struct MemVod {
    data: Vec<u8>,
}
struct MemVodSource {
    chunk: Option<Bytes>,
    len: u64,
}
#[async_trait]
impl VodByteSource for MemVodSource {
    fn content_length(&self) -> u64 {
        self.len
    }
    async fn next(&mut self) -> Option<Bytes> {
        self.chunk.take()
    }
}
#[async_trait]
impl VodContent for MemVod {
    fn content_length(&self) -> u64 {
        self.data.len() as u64
    }
    async fn open_range(
        &self,
        start: u64,
        end: u64,
    ) -> Result<Box<dyn VodByteSource>, ProviderError> {
        let slice = self.data[start as usize..=end as usize].to_vec();
        let len = slice.len() as u64;
        Ok(Box::new(MemVodSource {
            chunk: Some(Bytes::from(slice)),
            len,
        }))
    }
    fn files(&self) -> Option<&[ace_swarm::types::VodFile]> {
        None
    }
    async fn prepare_file(&self, _index: usize) -> Result<(), ProviderError> {
        Ok(())
    }
}
#[async_trait]
impl StreamProvider for MemVodProvider {
    fn network(&self) -> &'static str {
        "memvod"
    }
    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Err(ProviderError::NotFound)
    }
    async fn resolve_vod(&self, _id: &str) -> Result<Box<dyn VodContent>, ProviderError> {
        Ok(Box::new(MemVod {
            data: self.data.clone(),
        }))
    }
}

pub(super) fn memvod_router(data: Vec<u8>) -> Router {
    let mut r = ProviderRegistry::new();
    r.register(std::sync::Arc::new(MemVodProvider { data }));
    router(AppState {
        peer_policy: Default::default(),
        manager: StreamManager::new(r),
        networks: vec!["memvod".into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    })
}

#[tokio::test]
async fn vod_without_range_serves_200_and_advertises_accept_ranges() {
    let data: Vec<u8> = (0..20u8).collect();
    let resp = memvod_router(data.clone())
        .oneshot(get_request("/vod/memvod/x", None))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[header::ACCEPT_RANGES], "bytes");
    assert_eq!(resp.headers()[header::CONTENT_LENGTH], "20");
    let body = response_bytes(resp).await;
    assert_eq!(&body[..], &data[..]);
}

#[tokio::test]
async fn vod_range_serves_206_partial_content() {
    let data: Vec<u8> = (0..20u8).collect();
    let resp = memvod_router(data.clone())
        .oneshot(
            Request::get("/vod/memvod/x")
                .header(header::RANGE, "bytes=5-9")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(resp.headers()[header::CONTENT_RANGE], "bytes 5-9/20");
    assert_eq!(resp.headers()[header::CONTENT_LENGTH], "5");
    assert_eq!(resp.headers()[header::ACCEPT_RANGES], "bytes");
    let body = response_bytes(resp).await;
    assert_eq!(&body[..], &data[5..=9]);
}

#[tokio::test]
async fn vod_suffix_range_serves_the_last_bytes() {
    let data: Vec<u8> = (0..20u8).collect();
    let resp = memvod_router(data.clone())
        .oneshot(
            Request::get("/vod/memvod/x")
                .header(header::RANGE, "bytes=-4")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(resp.headers()[header::CONTENT_RANGE], "bytes 16-19/20");
    let body = response_bytes(resp).await;
    assert_eq!(&body[..], &data[16..=19]);
}

#[tokio::test]
async fn vod_unsatisfiable_range_returns_416_with_content_range() {
    let data: Vec<u8> = (0..20u8).collect();
    let resp = memvod_router(data)
        .oneshot(
            Request::get("/vod/memvod/x")
                .header(header::RANGE, "bytes=50-60")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(resp.headers()[header::CONTENT_RANGE], "bytes */20");
}

// A memvod router whose HLS segments are `seg_packets` TS packets (188 bytes each), so small
// fixtures still span several segments.
pub(super) fn memvod_hls_router(data: Vec<u8>, seg_packets: usize) -> Router {
    let mut r = ProviderRegistry::new();
    r.register(std::sync::Arc::new(MemVodProvider { data }));
    let hls = crate::config::HlsConfig {
        segment_packets: seg_packets,
        window_segments: 6,
        segment_duration_ms: 2000,
        ..crate::config::HlsConfig::default()
    };
    router(AppState {
        peer_policy: Default::default(),
        manager: StreamManager::with_config(r, 256, hls),
        networks: vec!["memvod".into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    })
}

#[tokio::test]
async fn vod_manifest_serves_a_terminated_vod_playlist() {
    // 1500 bytes over 564-byte (3-packet) segments => 3 segments.
    let resp = memvod_hls_router(vec![0u8; 1500], 3)
        .oneshot(get_request("/vod/memvod/x/manifest.m3u8", None))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()[header::CONTENT_TYPE],
        "application/vnd.apple.mpegurl"
    );
    let body = response_bytes(resp).await;
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("#EXT-X-PLAYLIST-TYPE:VOD"));
    let segments: Vec<String> = text
        .lines()
        .filter(|l| !l.starts_with('#'))
        .map(|uri| crate::test_url::resolve("/vod/memvod/x/manifest.m3u8", uri))
        .collect();
    assert_eq!(
        segments,
        [
            "/vod/memvod/x/seg/0.ts?segment_packets=3",
            "/vod/memvod/x/seg/1.ts?segment_packets=3",
            "/vod/memvod/x/seg/2.ts?segment_packets=3"
        ]
    );
    assert!(text.trim_end().ends_with("#EXT-X-ENDLIST"));
}

#[tokio::test]
async fn vod_hls_segment_serves_its_verified_byte_range_as_ts() {
    let data: Vec<u8> = (0..255u8).cycle().take(1500).collect();
    // Segment 1 covers bytes [564, 1128).
    let resp = memvod_hls_router(data.clone(), 3)
        .oneshot(get_request("/vod/memvod/x/seg/1.ts", None))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[header::CONTENT_TYPE], "video/mp2t");
    assert_eq!(resp.headers()[header::CONTENT_LENGTH], "564");
    let body = response_bytes(resp).await;
    assert_eq!(&body[..], &data[564..1128]);
}

#[tokio::test]
async fn vod_hls_final_segment_is_clamped_to_the_last_byte() {
    let data: Vec<u8> = (0..255u8).cycle().take(1500).collect();
    // 1500 bytes => final segment 2 covers [1128, 1500): 372 bytes.
    let resp = memvod_hls_router(data.clone(), 3)
        .oneshot(get_request("/vod/memvod/x/seg/2.ts", None))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[header::CONTENT_LENGTH], "372");
    let body = response_bytes(resp).await;
    assert_eq!(&body[..], &data[1128..1500]);
}

#[tokio::test]
async fn vod_hls_segment_past_the_end_404s() {
    let resp = memvod_hls_router(vec![0u8; 1500], 3)
        .oneshot(get_request("/vod/memvod/x/seg/99.ts", None))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

/// A VOD provider that refuses resolution with `no_space`, or (when `full_on_open`) resolves
/// and then reports `no_space` from every range open, as after a disk filled mid-download.
struct NoSpaceProvider {
    full_on_open: bool,
    resolutions: Arc<std::sync::atomic::AtomicUsize>,
}
struct NoSpaceVod;
#[async_trait]
impl VodContent for NoSpaceVod {
    fn content_length(&self) -> u64 {
        20
    }
    async fn open_range(&self, _: u64, _: u64) -> Result<Box<dyn VodByteSource>, ProviderError> {
        Err(ProviderError::NoSpace(
            "not enough free disk space: the disk filled during the download".into(),
        ))
    }
    fn files(&self) -> Option<&[ace_swarm::types::VodFile]> {
        None
    }
    async fn prepare_file(&self, _index: usize) -> Result<(), ProviderError> {
        Ok(())
    }
}
#[async_trait]
impl StreamProvider for NoSpaceProvider {
    fn network(&self) -> &'static str {
        "nospace"
    }
    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Err(ProviderError::NotFound)
    }
    async fn resolve_vod(&self, _id: &str) -> Result<Box<dyn VodContent>, ProviderError> {
        self.resolutions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.full_on_open {
            Ok(Box::new(NoSpaceVod))
        } else {
            Err(ProviderError::NoSpace(
                "not enough free disk space: 356 MiB required, 300 MiB available".into(),
            ))
        }
    }
}

fn nospace_router(full_on_open: bool) -> (Router, Arc<std::sync::atomic::AtomicUsize>) {
    let resolutions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut r = ProviderRegistry::new();
    r.register(Arc::new(NoSpaceProvider {
        full_on_open,
        resolutions: resolutions.clone(),
    }));
    let router = router(AppState {
        peer_policy: Default::default(),
        manager: StreamManager::new(r),
        networks: vec!["nospace".into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    });
    (router, resolutions)
}

async fn json_error(router: &Router, uri: &str) -> (StatusCode, serde_json::Value) {
    let resp = send_get(router, uri).await;
    let status = resp.status();
    (status, response_json(resp).await)
}

#[tokio::test]
async fn vod_start_without_disk_space_is_507_no_space_with_sizes() {
    let (router, _) = nospace_router(false);
    for uri in [
        "/vod/nospace/x",
        "/vod/nospace/x/manifest.m3u8",
        "/vod/nospace/x/seg/0.ts",
    ] {
        let (status, body) = json_error(&router, uri).await;
        assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE, "{uri}");
        assert_eq!(body["error"]["code"], "no_space", "{uri}");
        assert_eq!(
            body["error"]["message"],
            "not enough free disk space: 356 MiB required, 300 MiB available"
        );
    }
}

#[tokio::test]
async fn vod_disk_full_mid_download_is_507_and_drops_the_cached_handle() {
    let (router, resolutions) = nospace_router(true);
    for expected_resolutions in [1, 2] {
        let (status, body) = json_error(&router, "/vod/nospace/x").await;
        assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
        assert_eq!(body["error"]["code"], "no_space");
        // The failed handle is not reused: the next request resolves (and re-checks) again.
        assert_eq!(
            resolutions.load(std::sync::atomic::Ordering::SeqCst),
            expected_resolutions
        );
    }
}

// A multi-file torrent served from memory. `resolutions` proves every file of it shares the
// one manager-cached handle.
struct MultiVodProvider {
    resolutions: Arc<std::sync::atomic::AtomicUsize>,
}
struct MultiVod {
    data: Vec<u8>,
    files: Vec<ace_swarm::types::VodFile>,
}
#[async_trait]
impl VodContent for MultiVod {
    fn content_length(&self) -> u64 {
        self.data.len() as u64
    }
    async fn open_range(
        &self,
        start: u64,
        end: u64,
    ) -> Result<Box<dyn VodByteSource>, ProviderError> {
        let slice = self.data[start as usize..=end as usize].to_vec();
        let len = slice.len() as u64;
        Ok(Box::new(MemVodSource {
            chunk: Some(Bytes::from(slice)),
            len,
        }))
    }
    fn files(&self) -> Option<&[ace_swarm::types::VodFile]> {
        Some(&self.files)
    }
    async fn prepare_file(&self, _index: usize) -> Result<(), ProviderError> {
        Ok(())
    }
}
#[async_trait]
impl StreamProvider for MultiVodProvider {
    fn network(&self) -> &'static str {
        "multivod"
    }
    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Err(ProviderError::NotFound)
    }
    async fn resolve_vod(&self, _id: &str) -> Result<Box<dyn VodContent>, ProviderError> {
        self.resolutions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let file = |offset, length, padding| ace_swarm::types::VodFile {
            offset,
            length,
            padding,
        };
        Ok(Box::new(MultiVod {
            data: multi_data(),
            // 0: [0, 700); 1: padding [700, 752); 2: zero-length; 3: [752, 2252); 4: [2252, 3000).
            files: vec![
                file(0, 700, false),
                file(700, 52, true),
                file(752, 0, false),
                file(752, 1500, false),
                file(2252, 748, false),
            ],
        }))
    }
}

fn multi_data() -> Vec<u8> {
    (0..=250u8).cycle().take(3000).collect()
}

fn multivod_router() -> (Router, Arc<std::sync::atomic::AtomicUsize>) {
    let resolutions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut r = ProviderRegistry::new();
    r.register(std::sync::Arc::new(MultiVodProvider {
        resolutions: resolutions.clone(),
    }));
    let hls = crate::config::HlsConfig {
        segment_packets: 3,
        window_segments: 6,
        segment_duration_ms: 2000,
        ..crate::config::HlsConfig::default()
    };
    let app = router(AppState {
        peer_policy: Default::default(),
        manager: StreamManager::with_config(r, 256, hls),
        networks: vec!["multivod".into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    });
    (app, resolutions)
}

async fn get(app: &Router, uri: &str, range: Option<&str>) -> (StatusCode, HeaderMap, Bytes) {
    let mut request = Request::get(uri);
    if let Some(range) = range {
        request = request.header(header::RANGE, range);
    }
    let resp = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let (status, headers) = (resp.status(), resp.headers().clone());
    let body = response_bytes(resp).await;
    (status, headers, body)
}

#[tokio::test]
async fn selected_file_ranges_and_lengths_are_relative_to_that_file() {
    let (app, resolutions) = multivod_router();
    let data = multi_data();

    let (status, headers, body) = get(&app, "/vod/multivod/x?index=3", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_LENGTH], "1500");
    assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
    assert_eq!(&body[..], &data[752..2252]);

    let (status, headers, body) = get(&app, "/vod/multivod/x?index=3", Some("bytes=5-9")).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(headers[header::CONTENT_RANGE], "bytes 5-9/1500");
    assert_eq!(headers[header::CONTENT_LENGTH], "5");
    assert_eq!(&body[..], &data[757..=761]);

    let (status, headers, body) = get(&app, "/vod/multivod/x?index=3", Some("bytes=-4")).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(headers[header::CONTENT_RANGE], "bytes 1496-1499/1500");
    assert_eq!(&body[..], &data[2248..2252]);

    // A range valid for the torrent but past the file is unsatisfiable for the file.
    let (status, headers, _) = get(&app, "/vod/multivod/x?index=3", Some("bytes=1500-")).await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(headers[header::CONTENT_RANGE], "bytes */1500");

    let (status, headers, body) = get(&app, "/vod/multivod/x?index=4", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_LENGTH], "748");
    assert_eq!(&body[..], &data[2252..]);

    // A zero-length file keeps the existing empty response, even with a Range header.
    let (status, headers, body) = get(&app, "/vod/multivod/x?index=2", Some("bytes=0-")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_LENGTH], "0");
    assert!(body.is_empty());

    assert_eq!(
        resolutions.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "every file shares one resolved torrent handle"
    );
}

#[tokio::test]
async fn refused_file_selectors_get_typed_errors_and_no_media_bytes() {
    let (app, _) = multivod_router();
    for (uri, status, code) in [
        (
            "/vod/multivod/x",
            StatusCode::BAD_REQUEST,
            "file_index_required",
        ),
        (
            "/vod/multivod/x?index=abc",
            StatusCode::BAD_REQUEST,
            "invalid_file_index",
        ),
        (
            "/vod/multivod/x?index=-1",
            StatusCode::BAD_REQUEST,
            "invalid_file_index",
        ),
        (
            "/vod/multivod/x?index=3&index=3",
            StatusCode::BAD_REQUEST,
            "invalid_file_index",
        ),
        (
            "/vod/multivod/x?index=1",
            StatusCode::NOT_FOUND,
            "padding_file",
        ),
        (
            "/vod/multivod/x?index=5",
            StatusCode::NOT_FOUND,
            "file_index_out_of_range",
        ),
        (
            "/vod/multivod/x/manifest.m3u8",
            StatusCode::BAD_REQUEST,
            "file_index_required",
        ),
        (
            "/vod/multivod/x/manifest.m3u8?index=1",
            StatusCode::NOT_FOUND,
            "padding_file",
        ),
        (
            "/vod/multivod/x/seg/0.ts",
            StatusCode::BAD_REQUEST,
            "file_index_required",
        ),
        (
            "/vod/multivod/x/seg/0.ts?index=9",
            StatusCode::NOT_FOUND,
            "file_index_out_of_range",
        ),
    ] {
        let (got, headers, body) = get(&app, uri, None).await;
        assert_eq!(got, status, "{uri}");
        assert_eq!(headers[header::CONTENT_TYPE], "application/json", "{uri}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"], code, "{uri}");
    }
    // Single-file content only has file 0.
    let (status, _, body) = get(
        &memvod_router((0..20u8).collect()),
        "/vod/memvod/x?index=1",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"]["code"], "file_index_out_of_range");
}

#[tokio::test]
async fn vod_hls_selector_round_trips_from_manifest_into_every_segment() {
    let (app, _) = multivod_router();
    let (status, _, body) = get(&app, "/vod/multivod/x/manifest.m3u8?index=3", None).await;
    assert_eq!(status, StatusCode::OK);
    let text = std::str::from_utf8(&body).unwrap().to_owned();
    let segments: Vec<String> = text
        .lines()
        .filter(|l| !l.starts_with('#'))
        .map(|uri| crate::test_url::resolve("/vod/multivod/x/manifest.m3u8?index=3", uri))
        .collect();
    // 1500 file bytes over 564-byte segments: 3 segments, all selecting file 3.
    assert_eq!(
        segments,
        [
            "/vod/multivod/x/seg/0.ts?index=3&segment_packets=3",
            "/vod/multivod/x/seg/1.ts?index=3&segment_packets=3",
            "/vod/multivod/x/seg/2.ts?index=3&segment_packets=3",
        ]
    );
    let mut joined = Vec::new();
    for segment in &segments {
        let (status, headers, body) = get(&app, segment, None).await;
        assert_eq!(status, StatusCode::OK, "{segment}");
        assert_eq!(headers[header::CONTENT_TYPE], "video/mp2t");
        joined.extend_from_slice(&body);
    }
    assert_eq!(joined, multi_data()[752..2252]);
    assert_eq!(
        get(&app, "/vod/multivod/x/seg/3.ts?index=3", None).await.0,
        StatusCode::NOT_FOUND
    );

    // A zero-length file has an empty, terminated playlist.
    let (status, _, body) = get(&app, "/vod/multivod/x/manifest.m3u8?index=2", None).await;
    assert_eq!(status, StatusCode::OK);
    let text = std::str::from_utf8(&body).unwrap();
    assert!(!text.contains("/seg/"));
    assert!(text.trim_end().ends_with("#EXT-X-ENDLIST"));
}

#[tokio::test]
async fn single_file_hls_carries_no_selector_unless_given_and_index_zero_is_carried() {
    let data: Vec<u8> = (0..255u8).cycle().take(1500).collect();
    let app = memvod_hls_router(data.clone(), 3);
    let (status, _, body) = get(&app, "/vod/memvod/x/manifest.m3u8", None).await;
    assert_eq!(status, StatusCode::OK);
    let layout = crate::hls::VodHlsLayout::new(
        1500,
        crate::config::HlsConfig {
            segment_packets: 3,
            window_segments: 6,
            segment_duration_ms: 2000,
            ..crate::config::HlsConfig::default()
        },
    );
    assert_eq!(std::str::from_utf8(&body).unwrap(), layout.playlist());
    assert!(!layout.playlist().contains("index="));

    let (_, _, body) = get(&app, "/vod/memvod/x/manifest.m3u8?index=0", None).await;
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("\n./seg/1.ts?index=0&segment_packets=3\n"));
    let (status, _, body) = get(&app, "/vod/memvod/x/seg/1.ts?index=0", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], &data[564..1128]);
    let (status, _, body) = get(&app, "/vod/memvod/x?index=0", Some("bytes=5-9")).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(&body[..], &data[5..=9]);
}

/// A single-file router over `data` whose session policy the returned sender changes.
fn policy_vod_router(
    data: Vec<u8>,
    segment_packets: usize,
) -> (
    Router,
    Arc<StreamManager>,
    tokio::sync::watch::Sender<Arc<crate::session_policy::SessionPolicy>>,
) {
    let mut r = ProviderRegistry::new();
    r.register(Arc::new(MemVodProvider { data }));
    let (tx, rx) = tokio::sync::watch::channel(vod_policy(segment_packets));
    let manager = StreamManager::with_session_policy(r, rx, 0);
    let app = router(AppState {
        peer_policy: Default::default(),
        manager: manager.clone(),
        networks: vec!["memvod".into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    });
    (app, manager, tx)
}

fn vod_policy(segment_packets: usize) -> Arc<crate::session_policy::SessionPolicy> {
    Arc::new(crate::session_policy::SessionPolicy {
        hls: crate::config::HlsConfig {
            segment_packets,
            ..Default::default()
        },
        ..Default::default()
    })
}

async fn manifest_segments(app: &Router) -> Vec<String> {
    let (status, _, body) = get(app, "/vod/memvod/x/manifest.m3u8", None).await;
    assert_eq!(status, StatusCode::OK);
    std::str::from_utf8(&body)
        .unwrap()
        .lines()
        .filter(|l| !l.starts_with('#'))
        .map(|uri| crate::test_url::resolve("/vod/memvod/x/manifest.m3u8", uri))
        .collect()
}

/// A playlist keeps its layout when `stream.hls.segment_packets` changes, also after the VOD's
/// cache entry expired and a later request resolved it again under the new geometry.
#[tokio::test]
async fn a_vod_playlist_keeps_its_layout_after_expiry_and_a_geometry_change() {
    let data: Vec<u8> = (0..251u8).cycle().take(3000).collect();
    let (app, manager, policy) = policy_vod_router(data.clone(), 3);
    let segments = manifest_segments(&app).await;
    assert_eq!(segments.len(), 6);
    let read = |segments: Vec<String>| {
        let app = app.clone();
        async move {
            let mut joined = Vec::new();
            for segment in &segments {
                let (status, _, body) = get(&app, segment, None).await;
                assert_eq!(status, StatusCode::OK, "{segment}");
                joined.extend_from_slice(&body);
            }
            joined
        }
    };

    policy.send_replace(vod_policy(6));
    // Still cached: the entry keeps the geometry it was resolved under.
    assert_eq!(read(segments.clone()).await, data);
    assert_eq!(manifest_segments(&app).await, segments);

    manager
        .reap_idle_at(std::time::Instant::now() + std::time::Duration::from_secs(3600))
        .await;
    // Resolved again under the new geometry: a new playlist uses it, the old one still plays.
    let fresh = manifest_segments(&app).await;
    assert_eq!(fresh.len(), 3);
    assert!(
        fresh[0].ends_with("seg/0.ts?segment_packets=6"),
        "{fresh:?}"
    );
    assert_eq!(read(segments).await, data);
    assert_eq!(read(fresh).await, data);

    // A segment URL without a size, as older versions listed them, uses the cached geometry.
    let (status, _, body) = get(&app, "/vod/memvod/x/seg/1.ts", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], &data[6 * 188..12 * 188]);
}

/// The handle and its geometry come from one cache entry: one held across expiry and a
/// re-resolution keeps its own.
#[tokio::test]
async fn a_resolved_vod_keeps_the_geometry_of_its_own_cache_entry() {
    let (_, manager, policy) = policy_vod_router(vec![0; 3000], 3);
    let (held, held_hls) = manager.resolve_vod_with_hls("memvod", "x").await.unwrap();
    policy.send_replace(vod_policy(6));
    let (cached, cached_hls) = manager.resolve_vod_with_hls("memvod", "x").await.unwrap();
    assert!(Arc::ptr_eq(&held, &cached));
    assert_eq!(cached_hls, held_hls);
    manager
        .reap_idle_at(std::time::Instant::now() + std::time::Duration::from_secs(3600))
        .await;
    let (replaced, replaced_hls) = manager.resolve_vod_with_hls("memvod", "x").await.unwrap();
    assert!(!Arc::ptr_eq(&held, &replaced));
    assert_eq!(held_hls.segment_packets, 3);
    assert_eq!(replaced_hls.segment_packets, 6);
}

#[tokio::test]
async fn malformed_segment_sizes_are_refused_before_resolution() {
    let (app, resolutions) = multivod_router();
    for query in [
        "segment_packets=",
        "segment_packets",
        "segment_packets=abc",
        "segment_packets=-3",
        "segment_packets=+3",
        "segment_packets=3.0",
        "segment_packets=%33%",
        "segment_packets=0",
        // Below the smallest segment a configuration may set.
        "segment_packets=2",
        // A segment larger than any configuration may retain, then past `u32`.
        "segment_packets=4294967295",
        "segment_packets=18446744073709551615",
        "segment_packets=3&segment_packets=3",
        "segment_packets=3&%73egment_packets=6",
    ] {
        let uri = format!("/vod/multivod/x/seg/0.ts?index=3&{query}");
        let (status, _, body) = get(&app, &uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"], "invalid_segment_packets", "{uri}");
    }
    assert_eq!(resolutions.load(std::sync::atomic::Ordering::SeqCst), 0);

    // A valid size cuts the selected file, and its index is still checked against the length.
    let (status, _, body) = get(
        &app,
        "/vod/multivod/x/seg/1.ts?segment_packets=6&index=3",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], &multi_data()[752 + 6 * 188..2252]);
    for uri in [
        "/vod/multivod/x/seg/2.ts?index=3&segment_packets=6",
        "/vod/multivod/x/seg/18446744073709551615.ts?index=3&segment_packets=3",
    ] {
        assert_eq!(get(&app, uri, None).await.0, StatusCode::NOT_FOUND, "{uri}");
    }
}
