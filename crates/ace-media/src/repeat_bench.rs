//! Bounded synthetic benchmark of the emitter repeat filter on the shared live output path.
//! Run: `cargo test --release --locked -p ace-media repeat_filter_measurement -- --ignored --nocapture`
use crate::mpegts::{TsResync, TS_PACKET_LEN};
use crate::repeat::{tests::Source, RepeatFilter};
use std::hint::black_box;
use std::time::Instant;

#[test]
#[ignore = "bounded synthetic repeat filter benchmark; run explicitly in release mode"]
fn repeat_filter_measurement() {
    // Timed video and audio frames, as new video and with the 50 s before the middle sent twice.
    let stream = Source::new(1).frames(0..5_000, 0);
    let half = stream.len() / 2 / TS_PACKET_LEN * TS_PACKET_LEN;
    let repeated = [&stream[..half], &stream[half / 2..]].concat();
    for (name, bytes, copies) in [("new", &stream, 0), ("repeated", &repeated, 1)] {
        for filtering in [false, true] {
            let mut best = f64::MAX;
            for _ in 0..100 {
                let (mut resync, mut filter) = (TsResync::new(), RepeatFilter::new());
                let mut skipped = 0;
                let start = Instant::now();
                for piece in bytes.chunks(1 << 20) {
                    let aligned = resync.push_report(black_box(piece));
                    if filtering {
                        skipped += black_box(filter.push(aligned, start)).skipped.len();
                    } else {
                        black_box(aligned);
                    }
                }
                best = best.min(start.elapsed().as_secs_f64());
                assert_eq!(skipped, if filtering { copies } else { 0 });
            }
            println!(
                "{{\"stream\":\"{name}\",\"filter\":{filtering},\"bytes\":{},\"ns_per_packet\":{:.2}}}",
                bytes.len(),
                best * 1e9 / (bytes.len() / TS_PACKET_LEN) as f64
            );
        }
    }
}
