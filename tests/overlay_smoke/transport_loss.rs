//! Test TCP retransmission and cancellation during kernel-enforced loss on one control socket.

// Rust guideline compliant 2026-10-07
use super::*;
use socket2::{SockFilter, SockRef};

// BPF_RET | BPF_K, with return value zero: discard every incoming packet on this socket.
const DROP_INCOMING: SockFilter = SockFilter::new(0x06, 0, 0, 0);

#[path = "transport_routed.rs"]
mod routed;

/// Wait for the remote endpoint to retransmit an unacknowledged TCP segment.
fn retransmissions(client: &TcpStream) -> io::Result<u32> {
    // /proc/net/tcp uses native-endian IPv4 addresses and hexadecimal ports.
    let endpoint = |port| format!("{:08X}:{port:04X}", u32::from_ne_bytes([127, 0, 0, 1]));
    let remote = endpoint(client.peer_addr()?.port());
    let local = endpoint(client.local_addr()?.port());
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        for line in std::fs::read_to_string("/proc/net/tcp")?.lines().skip(1) {
            let mut columns = line.split_whitespace().skip(1);
            if columns.next() == Some(remote.as_str())
                && columns.next() == Some(local.as_str())
                && columns.next() == Some("01") // TCP_ESTABLISHED
                && let Some(count) = columns.nth(2)
            // tx:rx queues, timer, retransmits
            {
                let count = u32::from_str_radix(count, 16).map_err(io::Error::other)?;
                if count > 0 {
                    return Ok(count);
                }
            }
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "no retransmission on the filtered control socket",
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

struct CancelPending<'a>(Option<&'a vivid_gateway::BridgeCancel>);

impl Drop for CancelPending<'_> {
    fn drop(&mut self) {
        if let Some(cancel) = self.0 {
            cancel.cancel();
        }
    }
}

#[test]
fn lost_control_packets_recover_or_cancel_while_a_same_id_peer_advances() -> io::Result<()> {
    let (inner, endpoint) = overlay_presenter()?;
    let first = overlay_producer(&endpoint, &pane(&inner, 1)?, "subject")?;
    let second = overlay_producer(&endpoint, &pane(&inner, 2)?, "peer")?;
    let a = window_of(&first, 0., 0.)?;
    let b = window_of(&second, 260., 0.)?;
    for window in [&a, &b] {
        assert_eq!(
            window.submit(scene(1))?.wait(Duration::from_secs(3))?,
            Some(vivid_sdk::overlay::PresentationOutcome::Presented)
        );
    }

    let (outer, endpoint) = overlay_presenter()?;
    let carrier = Arc::new(Carrier::new(&endpoint));
    let mut subject = OuterBridge::builder(
        Secret32::from_hex(&pane(&outer, 9)?).map_err(io::Error::other)?,
        DisplayMetrics::default(),
    )
    .connection_factory(Arc::<Carrier>::clone(&carrier))
    .build()?;
    let mut peer = bridge(&endpoint, &pane(&outer, 10)?)?;
    let [ak, bk] = [1, 2].map(|pane| snapshot(&inner, &[pane]).sources[0].key);
    assert_eq!(
        (ak.context, ak.surface, ak.track),
        (bk.context, bk.surface, bk.track)
    );
    assert_ne!(ak.producer, bk.producer);
    for (relay, pane) in [(&mut subject, 1), (&mut peer, 2)] {
        reconcile(&inner, relay, pane)?;
        frame(&inner, relay, pane)?;
        finish_delivery(&inner, relay, 0)?;
        relay.retry_pending_activation()?;
        outer_frame(&outer, pane + 8, |_, applied| applied.canvas == scene(1));
    }
    let stream = carrier
        .sockets
        .lock()
        .unwrap()
        .iter()
        .find(|(kind, _)| *kind == ConnectionKind::Control)
        .expect("subject opened a control socket")
        .1
        .try_clone()?;
    let cancel = subject.cancel_handle();
    let session = subject.outer_session_id();
    let (original_peer, _) = outer_frame(&outer, 10, |_, _| true);

    for (colour, restore) in [(2, true), (3, false)] {
        let filter = SockRef::from(&stream);
        filter.attach_filter(&[DROP_INCOMING])?;
        a.set_bounds(Rect::new(f64::from(colour), 8., 240., 120.).unwrap())?;
        std::thread::scope(|scope| -> io::Result<()> {
            let (done, completion) = std::sync::mpsc::sync_channel(1);
            let (inner_ref, subject_ref) = (&inner, &mut subject);
            let worker = scope.spawn(move || {
                let _ = done.send(reconcile(inner_ref, subject_ref, 1));
            });
            // Unwind the socket read before the scoped join, including on failed assertions.
            let mut pending = CancelPending(Some(&cancel));
            let retransmitted = retransmissions(&stream)?;
            assert_eq!(
                b.submit(scene(colour))?.wait(Duration::from_secs(3))?,
                Some(vivid_sdk::overlay::PresentationOutcome::Presented)
            );
            frame(&inner, &mut peer, 2)?;
            finish_delivery(&inner, &mut peer, 0)?;
            let (peer_key, _) = outer_frame(&outer, 10, |_, f| f.canvas == scene(colour));
            assert_eq!(peer_key, original_peer);
            assert!(matches!(
                completion.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ));
            let start = Instant::now();
            if restore {
                filter.detach_filter()?;
            } else {
                cancel.cancel();
            }
            let result = completion
                .recv_timeout(Duration::from_secs(2))
                .expect("blocked gateway RPC did not settle");
            if restore {
                result?;
            } else {
                assert!(result.is_err(), "cancelled RPC succeeded");
            }
            pending.0 = None;
            worker.join().unwrap();
            eprintln!(
                "control loss: restore={restore}, remote retransmissions={retransmitted}, settlement={:?}",
                start.elapsed()
            );
            Ok(())
        })?;
        if restore {
            assert_eq!(subject.outer_session_id(), session);
            assert_eq!(
                a.submit(scene(2))?.wait(Duration::from_secs(3))?,
                Some(vivid_sdk::overlay::PresentationOutcome::Presented)
            );
            frame(&inner, &mut subject, 1)?;
            finish_delivery(&inner, &mut subject, 0)?;
            outer_frame(&outer, 9, |_, f| f.canvas == scene(2));
        }
    }
    drop(subject);
    assert_eq!(
        b.submit(scene(4))?.wait(Duration::from_secs(3))?,
        Some(vivid_sdk::overlay::PresentationOutcome::Presented)
    );
    frame(&inner, &mut peer, 2)?;
    finish_delivery(&inner, &mut peer, 0)?;
    let (survivor, _) = outer_frame(&outer, 10, |_, f| f.canvas == scene(4));
    assert_eq!(survivor, original_peer);
    Ok(())
}
