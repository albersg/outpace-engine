//! Bounded synthetic benchmark of the emitter repeat filter on the shared live output path.
//! Run: `cargo test --release --locked -p ace-media repeat_filter_measurement -- --ignored --nocapture`
use crate::mpegts::TsResync;
use crate::repeat::RepeatFilter;
use crate::test_stream::stream;
use std::hint::black_box;
use std::time::Instant;

#[test]
#[ignore = "bounded synthetic repeat filter benchmark; run explicitly in release mode"]
fn repeat_filter_measurement() {
    // 60 s of synthetic media (~40 MB) in 1 MiB pieces, as the live session feeds it.
    let bytes = stream(1500);
    for filtering in [false, true] {
        let mut best = f64::MAX;
        for _ in 0..15 {
            let (mut resync, mut filter) = (TsResync::new(), RepeatFilter::new());
            let start = Instant::now();
            for piece in bytes.chunks(1 << 20) {
                let aligned = resync.push_report(black_box(piece));
                if filtering {
                    black_box(filter.push(aligned, start));
                } else {
                    black_box(aligned);
                }
            }
            best = best.min(start.elapsed().as_secs_f64());
        }
        println!(
            "{{\"filter\":{filtering},\"bytes\":{},\"best_s\":{best:.6},\"mib_per_s\":{:.0},\"ns_per_packet\":{:.2}}}",
            bytes.len(),
            bytes.len() as f64 / best / (1024.0 * 1024.0),
            best * 1e9 / (bytes.len() / 188) as f64
        );
    }
}
