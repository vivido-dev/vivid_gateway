//! Negotiated document routes and original receipts across a physical carrier cut.

// Rust guideline compliant 2026-10-07
use super::*;
use crate::transport::Carrier;
use vivid_sdk::presenter::NativeTextHost;

#[derive(Clone, Copy, Debug)]
enum PhysicalHost {
    Generic,
    Font,
    Vector,
}

#[test]
fn both_hops_negotiate_only_the_services_of_the_selected_host_and_route() -> io::Result<()> {
    use PhysicalHost::{Font, Generic, Vector};
    for (physical, documents, actions) in [
        (Generic, true, true),
        (Font, true, true),
        (Vector, true, true),
        (Vector, false, true),
        (Vector, true, false),
    ] {
        let (inner, _) = overlay_presenter()?;
        let inner = Arc::new(inner);
        inner.enable_overlay_host_relay();
        let listener = TcpPresenterListener::bind()?;
        let endpoint = listener.endpoint();
        let mut config = PresenterConfig::terminal_with_overlay(MediaConfig::default());
        config
            .supported_profiles
            .push(registry::OVERLAY_EDITOR.into());
        let outer = Arc::new(VirtualVivid::start_configured_eventless(listener, config)?);
        let _font = matches!(physical, Font)
            .then(|| NativeTextHost::attach(Arc::clone(&outer), ""))
            .transpose()?;
        let _vector = matches!(physical, Vector)
            .then(|| NativeVectorHost::attach(Arc::clone(&outer), ""))
            .transpose()?;
        let mut builder = OuterBridge::builder(
            Secret32::from_hex(&pane(&outer, 9)?).map_err(io::Error::other)?,
            DisplayMetrics::default(),
        )
        .control_endpoint(endpoint);
        if documents {
            builder = builder.overlay_document_editing(&inner);
        }
        if actions {
            builder = builder.overlay_action_forwarding(&inner);
        }
        let mut relay = builder.build()?;
        let outer_profiles = relay.overlay_host_profiles();
        inner.set_overlay_document_host_profiles(&outer_profiles);
        let mut offer = ProducerConfig {
            authentication: ProducerAuthentication::root_hex(&pane(&inner, 1)?)
                .map_err(io::Error::other)?,
            required_profiles: [
                registry::CORE_CONTROL,
                registry::LIVE_MEDIA,
                registry::TERMINAL_SURFACE,
                registry::TERMINAL_OVERLAY,
                registry::VECTOR_SCENE,
                registry::OVERLAY_INPUT,
            ]
            .map(str::to_owned)
            .to_vec(),
            optional_profiles: [
                registry::OVERLAY_TEXT,
                registry::OVERLAY_TEXT_LAYOUT,
                registry::OVERLAY_TYPOGRAPHY,
                registry::OVERLAY_EDITOR,
            ]
            .map(str::to_owned)
            .to_vec(),
            ..ProducerConfig::default()
        };
        offer.required_profiles.sort();
        offer.optional_profiles.sort();
        pin_endpoints(&mut offer, inner.endpoint());
        let session = Session::connect(offer)?;
        for (profile, expected) in [
            (registry::OVERLAY_INPUT, true),
            (registry::OVERLAY_TEXT, true),
            (registry::OVERLAY_TEXT_LAYOUT, true),
            (registry::OVERLAY_TYPOGRAPHY, !matches!(physical, Generic)),
            (
                registry::OVERLAY_EDITOR,
                documents && matches!(physical, Vector),
            ),
        ] {
            assert_eq!(
                outer_profiles.iter().any(|p| p == profile),
                expected,
                "outer {physical:?} {profile}"
            );
            assert_eq!(
                session.supports(profile),
                expected,
                "inner {physical:?} {profile}"
            );
        }
        let producer = OverlaySession::from_session(session)?;
        let window = window_of(&producer, 0., 0.)?;
        // Actions share the terminal-overlay profile. Observe the request on its actual route.
        if actions {
            crate::focus::focus(&inner, &mut relay, &window)?;
        } else {
            window.request_focus()?;
            assert!(inner.take_overlay_host_requests().is_empty());
        }
    }
    Ok(())
}

/// Interleave two halves from every current source, keeping all bodies pending at once.
/// The sum of admitted declared lengths is the gateway's reservation for this interval.
fn forward_fragments(inner: &VirtualVivid, relay: &mut OuterBridge) -> io::Result<usize> {
    let current = snapshot(inner, &[1, 2]);
    let projection = current.bridge_projection();
    relay.rebuild(&projection.surfaces, &projection.sources, &projection.nodes)?;
    let mut reserved = 0;
    for last in [false, true] {
        for source in &current.sources {
            let [(kind, body)] = source.retained_vector.as_slice() else {
                panic!("each source must have exactly one retained frame");
            };
            assert_eq!(*kind, vivid_protocol::messages::VECTOR_FRAME);
            let split = body.len() / 2;
            let (start, end) = if last {
                (split, body.len())
            } else {
                (0, split)
            };
            let delivery_id = source.key.producer;
            assert_eq!(
                relay.media_chunk(MediaChunk {
                    source: source.key,
                    record_type: *kind,
                    delivery_id,
                    offset: u32::try_from(start).unwrap(),
                    total: u32::try_from(body.len()).unwrap(),
                    bytes: body[start..end].to_vec(),
                    last,
                })?,
                last
            );
            if last {
                finish_delivery(inner, relay, delivery_id)?;
            } else {
                reserved += body.len();
            }
        }
    }
    Ok(reserved)
}

/// Admit physical frames until every expected original receipt acknowledges that exact revision.
fn admit(
    host: &mut NativeVectorHost,
    inner: &VirtualVivid,
    relay: &mut OuterBridge,
    receipts: &[vivid_sdk::OverlaySubmission],
    revision: u64,
) -> io::Result<VectorInputTarget> {
    let end = Instant::now() + Duration::from_secs(3);
    loop {
        relay.retry_pending_activation()?;
        let frame = host.prepare(9, 1.)?;
        if host.presented(&frame)? {
            input(inner, relay)?;
            let mut done = true;
            for receipt in receipts {
                assert_eq!(receipt.revision(), revision);
                if let Some(outcome) = receipt.wait(Duration::ZERO)? {
                    assert_eq!(outcome, vivid_sdk::overlay::PresentationOutcome::Presented);
                } else {
                    done = false;
                }
            }
            if done {
                return Ok(host.input_target(&frame).unwrap());
            }
        }
        assert!(
            Instant::now() < end,
            "unfinished original revision {revision}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn held_receipts_recover_on_fresh_display_and_peer_edits_continue_after_retirement()
-> io::Result<()> {
    const ROUNDS: u64 = 600;
    const CUT: u64 = ROUNDS / 2;
    let (inner, _) = overlay_presenter()?;
    let inner = Arc::new(inner);
    inner.enable_overlay_host_relay();
    let listener = TcpPresenterListener::bind()?;
    let carrier = Arc::new(Carrier::new(&listener.endpoint()));
    let mut config = PresenterConfig::terminal_with_overlay(MediaConfig::default());
    config
        .supported_profiles
        .push(registry::OVERLAY_EDITOR.into());
    let outer = Arc::new(VirtualVivid::start_configured_eventless(listener, config)?);
    let mut host = NativeVectorHost::attach(Arc::clone(&outer), "")?;
    let mut relay = OuterBridge::builder(
        Secret32::from_hex(&pane(&outer, 9)?).map_err(io::Error::other)?,
        DisplayMetrics::default(),
    )
    .connection_factory(Arc::clone(&carrier) as Arc<_>)
    .overlay_document_editing(&inner)
    .build()?;
    inner.set_overlay_document_host_profiles(&relay.overlay_host_profiles());
    let mut first = Some(connect(&inner, 1)?);
    let second = connect(&inner, 2)?;
    let a = window_of(first.as_ref().unwrap(), 0., 0.)?;
    let b = window_of(&second, 260., 0.)?;
    let [ak, bk] = [1, 2].map(|pane| snapshot(&inner, &[pane]).sources[0].key);
    assert_eq!(
        (ak.context, ak.surface, ak.track),
        (bk.context, bk.surface, bk.track)
    );
    assert_ne!(ak.producer, bk.producer);
    let mut drawing = canvas();
    // Exercise a multi-command display list on both owners while pointer and editor input runs.
    for x in 0..80 {
        drawing
            .fill(
                Path::rectangle(Rect::new(f64::from(x), 30., 1., 4.).unwrap()).unwrap(),
                Brush::Solid(Color(0x3388_44ff)),
            )
            .unwrap();
    }
    let frame_bytes = vivid_protocol::vector::Frame {
        epoch: 1,
        revision: 1,
        canvas: drawing.clone(),
    }
    .encode()
    .unwrap()
    .len();
    let mut peak = 0;
    let mut total_receipts = 0;
    let mut delayed: Option<vivid_gateway::DocumentInput> = None;
    for revision in 1..=ROUNDS {
        let mut receipts = Vec::new();
        if first.is_some() {
            receipts.push(a.submit(drawing.clone())?);
            accepted(&a, revision)?;
        }
        receipts.push(b.submit(drawing.clone())?);
        accepted(&b, revision)?;
        peak = peak.max(forward_fragments(&inner, &mut relay)?);
        for receipt in &receipts {
            assert_eq!(receipt.wait(Duration::ZERO)?, None);
        }
        if revision == CUT {
            let end = Instant::now() + Duration::from_secs(3);
            let stale = loop {
                relay.retry_pending_activation()?;
                let frame = host.prepare(9, 1.)?;
                if frame.drawings().len() == 2
                    && frame
                        .drawings()
                        .iter()
                        .all(|drawing| drawing.submission.revision == CUT)
                {
                    break frame;
                }
                assert!(
                    Instant::now() < end,
                    "pre-cut frame did not reach both physical windows"
                );
                std::thread::sleep(Duration::from_millis(1));
            };
            let old = relay.outer_session_id();
            carrier.disconnect()?;
            let end = Instant::now() + Duration::from_secs(3);
            while relay.service_session_events().is_ok() {
                assert!(Instant::now() < end, "carrier cut not observed");
                std::thread::sleep(Duration::from_millis(1));
            }
            let projection = snapshot(&inner, &[1, 2]).bridge_projection();
            relay.replace_session(&projection.surfaces, &projection.sources, &projection.nodes)?;
            assert_ne!(relay.outer_session_id(), old);
            peak = peak.max(forward_fragments(&inner, &mut relay)?);
            assert!(!host.presented(&stale)?);
            assert!(!delayed.take().unwrap().forward()?);
            for receipt in &receipts {
                assert_eq!(
                    receipt.wait(Duration::ZERO)?,
                    None,
                    "retired physical display settled an original"
                );
            }
        }
        let target = admit(&mut host, &inner, &mut relay, &receipts, revision)?;
        total_receipts += receipts.len();
        let (owner, window, x) = if revision < CUT {
            (first.as_ref().unwrap(), &a, 10.)
        } else {
            (&second, &b, 270.)
        };
        let target = click(&mut host, &target, x);
        clicked(&inner, &mut relay, owner)?;
        let text = host.text_target(&target).unwrap();
        publish(
            &inner,
            &mut relay,
            &mut host,
            window,
            revision,
            context(41, revision),
        )?;
        send(&mut host, &text, "文");
        assert!(pending(&inner, &mut relay).forward()?);
        let edit = received(owner);
        assert!(owner.editor_event_targets(&edit, window)?);
        assert_eq!(
            (edit.scene_revision, edit.commit.as_deref()),
            (revision, Some("文"))
        );
        if revision == CUT - 1 {
            publish(
                &inner,
                &mut relay,
                &mut host,
                window,
                revision,
                context(42, revision),
            )?;
            send(&mut host, &text, "retired");
            delayed = Some(pending(&inner, &mut relay));
        }
        if revision == CUT {
            a.close()?;
            first.take().unwrap().close()?;
            await_windows(&inner, &[1, 2], 1);
            assert_eq!(snapshot(&inner, &[2]).sources[0].key, bk);
        }
    }
    assert_eq!(b.reconcile()?.presented_revision, ROUNDS);
    assert_eq!(total_receipts, usize::try_from(ROUNDS + CUT).unwrap());
    assert_eq!(peak, frame_bytes * 2);
    eprintln!(
        "{ROUNDS} document edits, {total_receipts} ordered original receipts, {peak} peak reserved media assembly bytes"
    );
    Ok(())
}
