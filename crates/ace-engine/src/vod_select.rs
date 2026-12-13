//! Native VOD file selection: view one raw metainfo `info.files` entry on the shared,
//! already-resolved torrent handle.
//!
//! The selector is the zero-based index into the raw `info.files` list, padding entries
//! included, so it names exactly one entry of the descriptor's own order. Whether stock
//! engines number files the same way is not verified.
//!
//! The view adds the file's torrent-wide offset once per opened range and otherwise defers to
//! the torrent handle, which keeps one admission, one range lock and one piece store for every
//! file of a torrent. Covering pieces are verified whole by the torrent before the view's
//! range is sliced out of them, so only selected-file bytes are ever emitted.

use crate::provider::{ProviderError, VodByteSource, VodContent};
use std::sync::Arc;

/// Why a file selector was refused before any byte was served.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileSelectionError {
    /// Multi-file content was requested without an explicit file index.
    Required,
    /// The index is not one plain decimal `u32`, or was given more than once.
    Invalid,
    /// The index names no entry of the raw file list.
    OutOfRange,
    /// The index names a BEP 47 padding entry, which is not content.
    Padding,
}

impl FileSelectionError {
    /// Stable machine-readable code for the native JSON error body.
    pub fn code(self) -> &'static str {
        match self {
            Self::Required => "file_index_required",
            Self::Invalid => "invalid_file_index",
            Self::OutOfRange => "file_index_out_of_range",
            Self::Padding => "padding_file",
        }
    }

    /// Fixed user-facing text; never includes a file name.
    pub fn message(self) -> &'static str {
        match self {
            Self::Required => "multi-file content needs an explicit file index",
            Self::Invalid => "the file index must be one non-negative decimal integer",
            Self::OutOfRange => "the file index is past the last file",
            Self::Padding => "the file index names a padding entry",
        }
    }
}

impl std::fmt::Display for FileSelectionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}

/// A refused selection: either the selector itself, or the provider's preflight for it.
#[derive(Debug)]
pub enum SelectError {
    Selection(FileSelectionError),
    Provider(ProviderError),
}

impl std::fmt::Display for SelectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Selection(error) => error.fmt(f),
            Self::Provider(error) => error.fmt(f),
        }
    }
}

/// Parse a strict file index value: ASCII decimal digits that fit a `u32`.
pub fn parse_index(value: &str) -> Result<u32, FileSelectionError> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(FileSelectionError::Invalid);
    }
    value.parse().map_err(|_| FileSelectionError::Invalid)
}

/// The `index` selector of a raw native query string: `None` when absent. Keys are
/// percent-decoded before comparison, so an encoded duplicate is still a duplicate. Other
/// parameters are ignored, as they were before selection existed.
pub fn index_from_query(query: Option<&str>) -> Result<Option<u32>, FileSelectionError> {
    u32_from_query(query, "index").map_err(|InvalidParameter| FileSelectionError::Invalid)
}

/// A query parameter that is not one plain decimal `u32`, or is given more than once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InvalidParameter;

/// The strict `u32` query parameter `name`, under the rules of [`index_from_query`].
pub(crate) fn u32_from_query(
    query: Option<&str>,
    name: &str,
) -> Result<Option<u32>, InvalidParameter> {
    let mut found = None;
    for pair in query.unwrap_or_default().split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if percent_decode(key).as_deref() != Some(name) {
            continue;
        }
        let value = percent_decode(value).ok_or(InvalidParameter)?;
        let value = parse_index(&value).map_err(|_| InvalidParameter)?;
        if found.replace(value).is_some() {
            return Err(InvalidParameter);
        }
    }
    Ok(found)
}

/// Strict percent-decoding: a malformed escape or non-UTF-8 result is `None`.
fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            // `from_str_radix` alone would accept a sign (`%+1`), so check the digits first.
            if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// One selected file of a resolved VOD torrent. Lengths and ranges are file-relative.
pub struct SelectedVod {
    torrent: Arc<dyn VodContent>,
    offset: u64,
    length: u64,
}

impl std::fmt::Debug for SelectedVod {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SelectedVod")
            .field("offset", &self.offset)
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}

/// Select `index` of `torrent`. Single-file content accepts no index or index 0 and keeps its
/// whole length. Multi-file content requires an index naming a non-padding entry, and runs the
/// provider's preflight for that file before any range opens.
pub async fn select(
    torrent: Arc<dyn VodContent>,
    index: Option<u32>,
) -> Result<SelectedVod, SelectError> {
    let (offset, length) = match (torrent.files(), index) {
        (None, None | Some(0)) => (0, torrent.content_length()),
        (None, Some(_)) => return Err(SelectError::Selection(FileSelectionError::OutOfRange)),
        (Some(_), None) => return Err(SelectError::Selection(FileSelectionError::Required)),
        (Some(files), Some(index)) => {
            let file = usize::try_from(index)
                .ok()
                .and_then(|index| files.get(index))
                .ok_or(SelectError::Selection(FileSelectionError::OutOfRange))?;
            if file.padding {
                return Err(SelectError::Selection(FileSelectionError::Padding));
            }
            let span = (file.offset, file.length);
            torrent
                .prepare_file(index as usize)
                .await
                .map_err(SelectError::Provider)?;
            span
        }
    };
    Ok(SelectedVod {
        torrent,
        offset,
        length,
    })
}

impl SelectedVod {
    /// Byte length of the selected file.
    pub fn content_length(&self) -> u64 {
        self.length
    }

    /// The shared torrent handle this file is viewed on.
    pub fn torrent(&self) -> &Arc<dyn VodContent> {
        &self.torrent
    }

    /// Open the file-relative inclusive range `[start, end]`, which must satisfy
    /// `start <= end < content_length()`. The file offset is added once, here.
    pub async fn open_range(
        &self,
        start: u64,
        end: u64,
    ) -> Result<Box<dyn VodByteSource>, ProviderError> {
        if start > end || end >= self.length {
            return Err(ProviderError::Backend(format!(
                "vod range [{start}, {end}] out of bounds for {}-byte file",
                self.length
            )));
        }
        let (Some(start), Some(end)) =
            (self.offset.checked_add(start), self.offset.checked_add(end))
        else {
            return Err(ProviderError::Backend("vod file range overflow".into()));
        };
        self.torrent.open_range(start, end).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ace_swarm::types::VodFile;
    use async_trait::async_trait;
    use bytes::Bytes;
    use std::sync::Mutex;

    struct Bytewise {
        data: Vec<u8>,
        files: Option<Vec<VodFile>>,
        opened: Mutex<Vec<(u64, u64)>>,
        prepared: Mutex<Vec<usize>>,
    }

    struct Once(Option<Bytes>);

    #[async_trait]
    impl VodByteSource for Once {
        fn content_length(&self) -> u64 {
            self.0.as_ref().map_or(0, |b| b.len() as u64)
        }
        async fn next(&mut self) -> Option<Bytes> {
            self.0.take()
        }
    }

    #[async_trait]
    impl VodContent for Bytewise {
        fn content_length(&self) -> u64 {
            self.data.len() as u64
        }
        async fn open_range(
            &self,
            start: u64,
            end: u64,
        ) -> Result<Box<dyn VodByteSource>, ProviderError> {
            self.opened.lock().unwrap().push((start, end));
            Ok(Box::new(Once(Some(Bytes::copy_from_slice(
                &self.data[start as usize..=end as usize],
            )))))
        }
        fn files(&self) -> Option<&[VodFile]> {
            self.files.as_deref()
        }
        async fn prepare_file(&self, index: usize) -> Result<(), ProviderError> {
            self.prepared.lock().unwrap().push(index);
            if index == 4 {
                return Err(ProviderError::NoSpace("synthetic".into()));
            }
            Ok(())
        }
    }

    fn torrent(files: Option<Vec<VodFile>>) -> Arc<Bytewise> {
        Arc::new(Bytewise {
            data: (0..40u8).collect(),
            files,
            opened: Mutex::default(),
            prepared: Mutex::default(),
        })
    }

    fn file(offset: u64, length: u64, padding: bool) -> VodFile {
        VodFile {
            offset,
            length,
            padding,
        }
    }

    fn multi() -> Arc<Bytewise> {
        torrent(Some(vec![
            file(0, 10, false),
            file(10, 6, true),
            file(16, 0, false),
            file(16, 20, false),
            file(36, 4, false),
        ]))
    }

    async fn read(source: Box<dyn VodByteSource>) -> Vec<u8> {
        let mut source = source;
        let mut out = Vec::new();
        while let Some(chunk) = source.next().await {
            out.extend_from_slice(&chunk);
        }
        out
    }

    #[test]
    fn percent_decode_rejects_signed_escape() {
        assert_eq!(percent_decode("%69ndex").as_deref(), Some("index"));
        assert_eq!(percent_decode("%+1"), None);
        assert_eq!(percent_decode("%-1"), None);
    }

    #[test]
    fn index_parsing_is_strict_and_duplicate_aware() {
        assert_eq!(index_from_query(None), Ok(None));
        assert_eq!(index_from_query(Some("")), Ok(None));
        assert_eq!(index_from_query(Some("other=1")), Ok(None));
        assert_eq!(index_from_query(Some("index=0")), Ok(Some(0)));
        assert_eq!(index_from_query(Some("a=b&index=12&c")), Ok(Some(12)));
        assert_eq!(index_from_query(Some("%69ndex=3")), Ok(Some(3)));
        assert_eq!(
            index_from_query(Some("index=4294967295")),
            Ok(Some(u32::MAX))
        );
        for query in [
            "index=",
            "index",
            "index=-1",
            "index=+1",
            "index= 1",
            "index=1.0",
            "index=0x1",
            "index=4294967296",
            "index=%31%",
            "index=1&index=1",
            "index=1&%69ndex=2",
        ] {
            assert_eq!(
                index_from_query(Some(query)),
                Err(FileSelectionError::Invalid),
                "{query}"
            );
        }
    }

    #[tokio::test]
    async fn single_file_keeps_default_and_index_zero_and_rejects_others() {
        for index in [None, Some(0)] {
            let selected = select(torrent(None), index).await.unwrap();
            assert_eq!(selected.content_length(), 40);
            assert_eq!(
                read(selected.open_range(3, 5).await.unwrap()).await,
                [3, 4, 5]
            );
        }
        assert!(matches!(
            select(torrent(None), Some(1)).await,
            Err(SelectError::Selection(FileSelectionError::OutOfRange))
        ));
    }

    #[tokio::test]
    async fn multi_file_requires_a_content_index_and_offsets_each_range_once() {
        let torrent = multi();
        let dyn_torrent: Arc<dyn VodContent> = torrent.clone();
        for (index, error) in [
            (None, FileSelectionError::Required),
            (Some(1), FileSelectionError::Padding),
            (Some(5), FileSelectionError::OutOfRange),
            (Some(u32::MAX), FileSelectionError::OutOfRange),
        ] {
            assert!(matches!(
                select(dyn_torrent.clone(), index).await,
                Err(SelectError::Selection(e)) if e == error
            ));
        }
        assert!(torrent.prepared.lock().unwrap().is_empty());
        assert!(matches!(
            select(dyn_torrent.clone(), Some(4)).await,
            Err(SelectError::Provider(ProviderError::NoSpace(_)))
        ));

        let selected = select(dyn_torrent.clone(), Some(3)).await.unwrap();
        assert_eq!(selected.content_length(), 20);
        assert_eq!(
            read(selected.open_range(0, 19).await.unwrap()).await,
            (16..36).collect::<Vec<u8>>()
        );
        assert_eq!(read(selected.open_range(5, 5).await.unwrap()).await, [21]);
        for (start, end) in [(0, 20), (6, 5), (u64::MAX, u64::MAX)] {
            assert!(selected.open_range(start, end).await.is_err());
        }
        assert_eq!(*torrent.opened.lock().unwrap(), [(16, 35), (21, 21)]);
        assert_eq!(*torrent.prepared.lock().unwrap(), [4, 3]);

        let empty = select(dyn_torrent, Some(2)).await.unwrap();
        assert_eq!(empty.content_length(), 0);
        assert!(empty.open_range(0, 0).await.is_err());
    }
}
