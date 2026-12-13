//! Explicit synthetic benchmark of the per-connection and per-rechoke policy reads: the global
//! accept reservation (taken and released per inbound connection) and a coordinator rechoke.
use super::*;
use std::hint::black_box;
use std::time::Instant;

#[tokio::test]
#[ignore = "bounded synthetic admission benchmark; run explicitly in release mode"]
async fn inbound_admission_measurement() {
    let admission = InboundPolicy {
        max_inbound: 64,
        max_per_stream: 16,
        max_unchoked: 8,
    }
    .admission();
    let registry = SeedRegistry::new();
    let identity = Arc::new(Identity::from_seed([7; 32]));
    const ACCEPTS: usize = 20_000;
    for trial in 0..=3 {
        // Transports are created outside the timer; each accept reserves and releases a slot.
        let streams: Vec<_> = (0..ACCEPTS).map(|_| tokio::io::duplex(64).1).collect();
        let start = Instant::now();
        for stream in streams {
            let connection = admission.accept(
                stream,
                registry.clone(),
                [1; 20],
                [0; 8],
                identity.clone(),
                [127, 0, 0, 1],
            );
            black_box(connection.is_some());
        }
        let seconds = start.elapsed().as_secs_f64();
        if trial != 0 {
            println!("{{\"case\":\"accept\",\"trial\":{trial},\"ops\":{ACCEPTS},\"seconds\":{seconds:.9}}}");
        }
    }

    let coordinator = ServeCoordinator::new(8);
    let peers: Vec<_> = (0..32)
        .map(|_| {
            let (id, rx) = coordinator.join();
            coordinator.set_interested(id, true);
            rx
        })
        .collect();
    const RECHOKES: usize = 100_000;
    for trial in 0..=3 {
        let start = Instant::now();
        for _ in 0..RECHOKES {
            coordinator.rechoke();
        }
        let seconds = start.elapsed().as_secs_f64();
        if trial != 0 {
            println!("{{\"case\":\"rechoke\",\"trial\":{trial},\"ops\":{RECHOKES},\"seconds\":{seconds:.9}}}");
        }
    }
    drop(peers);
}
