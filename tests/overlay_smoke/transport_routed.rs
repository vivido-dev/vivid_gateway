//! Exercise concurrent loss on a routed control connection and its vector track.

// Rust guideline compliant 2026-10-07
use super::*;
use std::os::unix::net::UnixStream;

/// The driver acknowledges an outage only after the router has dropped both flows.
fn command(driver: &mut UnixStream, request: &str) -> io::Result<()> {
    writeln!(driver, "{request}")?;
    let mut reply = [0];
    driver.read_exact(&mut reply)?;
    assert_eq!(reply, *b"K", "unexpected router response");
    Ok(())
}

fn submit(window: &OverlayWindow, colour: u32) -> io::Result<()> {
    assert_eq!(
        window.submit(scene(colour))?.wait(Duration::from_secs(3))?,
        Some(vivid_sdk::overlay::PresentationOutcome::Presented)
    );
    Ok(())
}

/// Runs only under `tests/routed_loss.py`, which owns the router socket.
#[test]
#[ignore = "run via tests/routed_loss.py in two private Linux network namespaces"]
fn control_and_track_recover_together_or_cancel_with_an_independent_peer() -> io::Result<()> {
    let Some(path) = std::env::var_os("G01_ROUTER_SOCKET") else {
        eprintln!("skipping routed loss test: run via tests/routed_loss.py");
        return Ok(());
    };
    let mut driver = UnixStream::connect(path)?;
    driver.set_read_timeout(Some(Duration::from_secs(6)))?;
    let (inner, endpoint) = overlay_presenter()?;
    let producers = [
        overlay_producer(&endpoint, &pane(&inner, 1)?, "subject")?,
        overlay_producer(&endpoint, &pane(&inner, 2)?, "peer")?,
    ];
    let a = window_of(&producers[0], 0., 0.)?;
    let b = window_of(&producers[1], 260., 0.)?;
    submit(&a, 1)?;
    submit(&b, 1)?;
    let [ak, bk] = [1, 2].map(|p| snapshot(&inner, &[p]).sources[0].key);
    assert_ne!(ak.producer, bk.producer);
    assert_eq!(
        (ak.context, ak.surface, ak.track),
        (bk.context, bk.surface, bk.track)
    );

    // The router preserves the port as it forwards between its two veth links.
    let (outer, endpoint) = overlay_presenter()?;
    let (_, port) = endpoint.rsplit_once(':').unwrap();
    let route = format!("tcp:198.18.0.1:{port}");
    let carrier = Arc::new(Carrier::new(&route));
    let routed_bridge = |id, transport| {
        OuterBridge::builder(
            Secret32::from_hex(&pane(&outer, id)?).map_err(io::Error::other)?,
            DisplayMetrics::default(),
        )
        .connection_factory(transport)
        .build()
    };
    let mut subject = routed_bridge(9, Arc::<Carrier>::clone(&carrier))?;
    let mut peer = routed_bridge(10, Arc::new(Carrier::new(&route)))?;
    for (relay, pane) in [(&mut subject, 1), (&mut peer, 2)] {
        reconcile(&inner, relay, pane)?;
        frame(&inner, relay, pane)?;
        finish_delivery(&inner, relay, 0)?;
        relay.retry_pending_activation()?;
        outer_frame(&outer, pane + 8, |_, f| f.canvas == scene(1));
    }
    let (subject_key, _) = outer_frame(&outer, 9, |_, _| true);
    let (peer_key, _) = outer_frame(&outer, 10, |_, _| true);
    let ports = {
        let sockets = carrier.sockets.lock().unwrap();
        [ConnectionKind::Control, ConnectionKind::Track].map(|kind| {
            let mut matching = sockets.iter().filter(|(k, _)| *k == kind);
            let port = matching.next().unwrap().1.local_addr().unwrap().port();
            assert!(matching.next().is_none(), "ambiguous {kind:?} socket");
            port
        })
    };
    let session = subject.outer_session_id();
    let cancel = subject.cancel_handle();
    for (colour, restore) in [(2, true), (3, false)] {
        let before = hosted_window(&outer, &[9]);
        command(&mut driver, &format!("arm {} {}", ports[0], ports[1]))?;
        submit(&a, colour)?;
        frame(&inner, &mut subject, 1)?;
        a.set_bounds(Rect::new(f64::from(colour), 8., 240., 120.).unwrap())?;
        std::thread::scope(|scope| -> io::Result<()> {
            let (done, result) = std::sync::mpsc::sync_channel(1);
            let (inner_ref, subject_ref) = (&inner, &mut subject);
            scope.spawn(move || {
                let _ = done.send(reconcile(inner_ref, subject_ref, 1));
            });
            let mut pending = CancelPending(Some(&cancel));
            command(&mut driver, "observe")?;
            submit(&b, colour)?;
            frame(&inner, &mut peer, 2)?;
            finish_delivery(&inner, &mut peer, 0)?;
            assert_eq!(
                outer_frame(&outer, 10, |_, f| f.canvas == scene(colour)).0,
                peer_key
            );
            let (key, last) = outer_frame(&outer, 9, |_, _| true);
            assert_eq!(key, subject_key);
            assert_eq!(last.canvas, scene(colour - 1));
            let held = hosted_window(&outer, &[9]);
            assert_eq!(
                (held.x, held.y),
                (before.x, before.y),
                "layout moved during loss"
            );
            assert!(matches!(
                result.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ));
            let start = Instant::now();
            if restore {
                command(&mut driver, "restore")?;
            } else {
                cancel.cancel();
            }
            // Local cancellation wakes the reader directly. Restoring a route
            // leaves already-dropped segments on the kernel retransmission timer.
            let deadline = Duration::from_secs(if restore { 5 } else { 2 });
            let settled = result
                .recv_timeout(deadline)
                .expect("pending control request did not settle");
            if restore {
                settled?;
            } else {
                assert!(settled.is_err());
            }
            eprintln!(
                "routed restore={restore} settlement_us={}",
                start.elapsed().as_micros()
            );
            pending.0 = None;
            Ok(())
        })?;
        if restore {
            finish_delivery(&inner, &mut subject, 0)?;
            assert_eq!(subject.outer_session_id(), session);
            let moved = hosted_window(&outer, &[9]);
            assert_eq!((moved.x, moved.y), (i64::from(colour), 8));
            assert!(moved.revision > before.revision);
            assert_eq!(
                outer_frame(&outer, 9, |_, f| f.canvas == scene(colour)).0,
                subject_key
            );
        }
    }
    drop(subject);
    submit(&b, 4)?;
    frame(&inner, &mut peer, 2)?;
    finish_delivery(&inner, &mut peer, 0)?;
    assert_eq!(
        outer_frame(&outer, 10, |_, f| f.canvas == scene(4)).0,
        peer_key
    );
    command(&mut driver, "complete")
}
