//! Native document events cross independent authenticated hops with opaque owner grants.

// Rust guideline compliant 2026-10-07
use super::*;
use std::sync::Arc;
use vivid_protocol::{
    overlay::wire::text::editor::{Context, Edit},
    registry,
};
use vivid_sdk::presenter::{
    NativeVectorHost, VectorDocumentEdit, VectorInputEvent, VectorInputResult, VectorInputTarget,
    VectorTextTarget,
};

#[path = "document_qualification.rs"]
mod qualification;

fn context(editor: u64, revision: u64) -> Context {
    Context {
        editor,
        revision,
        text: "a😀éz".into(),
        cursor: 7,
        anchor: 5,
        sensitive: false,
    }
}
fn canvas() -> Canvas {
    let mut canvas = scene(0xff22_4488);
    canvas
        .push(vivid_sdk::overlay::Command::Hit {
            id: 7,
            path: Path::rectangle(Rect::new(0., 0., 120., 60.).unwrap()).unwrap(),
            role: vivid_sdk::overlay::HitRole::Input,
            cursor: None,
        })
        .unwrap();
    canvas
}
fn connect(inner: &VirtualVivid, pane_id: u64) -> io::Result<OverlaySession> {
    let mut config = ProducerConfig {
        authentication: ProducerAuthentication::root_hex(&pane(inner, pane_id)?)
            .map_err(io::Error::other)?,
        optional_profiles: vec![registry::OVERLAY_EDITOR.into()],
        ..ProducerConfig::default()
    };
    pin_endpoints(&mut config, inner.endpoint());
    OverlaySession::connect(config)
}
fn input(inner: &VirtualVivid, relay: &mut OuterBridge) -> io::Result<()> {
    for (key, body) in relay.take_overlay_input()? {
        inner.relay_overlay_input(key, &body)?;
    }
    Ok(())
}
fn display(
    host: &mut NativeVectorHost,
    inner: &VirtualVivid,
    relay: &mut OuterBridge,
    drawings: usize,
) -> VectorInputTarget {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        relay.retry_pending_activation().unwrap();
        input(inner, relay).unwrap();
        let frame = host.prepare(9, 1.).unwrap();
        let count = frame.drawings().len();
        let presented = host.presented(&frame).unwrap();
        if count == drawings && presented {
            return host.input_target(&frame).unwrap();
        }
        assert!(
            Instant::now() < deadline,
            "relayed native scene was not displayed: drawings={count}, expected={drawings}, presented={presented}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}
fn click(host: &mut NativeVectorHost, target: &VectorInputTarget, x: f64) -> VectorInputTarget {
    for down in [true, false] {
        let result = host
            .dispatch_input(
                target,
                VectorInputEvent::Pointer {
                    position: [x, 10.],
                    button: Some((1, down)),
                    modifiers: 0,
                },
            )
            .unwrap();
        assert!(
            matches!(
                result,
                VectorInputResult::Delivered { .. } | VectorInputResult::Deferred
            ),
            "pointer x={x} down={down}: {result:?}"
        );
    }
    let frame = host.prepare(9, 1.).unwrap();
    assert!(host.presented(&frame).unwrap());
    let target = host.input_target(&frame).unwrap();
    host.flush_input();
    target
}
fn clicked(
    inner: &VirtualVivid,
    relay: &mut OuterBridge,
    producer: &OverlaySession,
) -> io::Result<()> {
    // The release follows all initial focus transitions on the same input lane.
    // A single nonblocking drain is not a round-trip barrier under load.
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        input(inner, relay)?;
        if let Some(vivid_sdk::OverlayLaneEvent::Input(event)) =
            producer.wait_event(Duration::from_millis(1))?
            && matches!(
                event.event,
                vivid_sdk::overlay::Event::Pointer {
                    button: Some((1, false)),
                    ..
                }
            )
        {
            return Ok(());
        }
        assert!(
            Instant::now() < deadline,
            "original pointer release stalled"
        );
    }
}
fn accepted(window: &OverlayWindow, revision: u64) -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(3);
    while window.reconcile()?.accepted_revision < revision {
        assert!(
            Instant::now() < deadline,
            "original frame acceptance stalled"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}
fn publish(
    inner: &VirtualVivid,
    relay: &mut OuterBridge,
    host: &mut NativeVectorHost,
    window: &OverlayWindow,
    scene: u64,
    context: impl Into<Option<Context>>,
) -> io::Result<()> {
    publish_around_input(inner, relay, host, window, scene, context, true)
}
/// Publishes a context, optionally leaving physical input unread at the bridge.
fn publish_around_input(
    inner: &VirtualVivid,
    relay: &mut OuterBridge,
    host: &mut NativeVectorHost,
    window: &OverlayWindow,
    scene: u64,
    context: impl Into<Option<Context>>,
    drain: bool,
) -> io::Result<()> {
    let context = context.into();
    std::thread::scope(|scope| {
        let job = scope.spawn(|| window.set_text_context(scene, context));
        let deadline = Instant::now() + Duration::from_secs(5);
        while !job.is_finished() {
            host.poll();
            if drain {
                input(inner, relay)?;
            }
            for request in inner.take_overlay_host_requests() {
                let id = request.id;
                let surface = request.surface;
                let mut foreign = surface;
                foreign.producer = 0;
                assert!(inner.take_overlay_document_target(id, foreign).is_none());
                relay.start_overlay_host_request(request)?;
                assert!(inner.take_overlay_document_target(id, surface).is_none());
            }
            for (id, result) in relay.take_overlay_host_replies() {
                if let Err(error) = &result {
                    eprintln!("document reply failure: {error:?}");
                }
                inner.complete_overlay_host_request(id, result.map_err(|error| error.to_string()));
            }
            assert!(Instant::now() < deadline, "document publication stalled");
            std::thread::sleep(Duration::from_millis(1));
        }
        job.join().unwrap()
    })
}
fn received(producer: &OverlaySession) -> Edit {
    let end = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(vivid_sdk::OverlayLaneEvent::EditorEdit(edit)) =
            producer.wait_event(Duration::from_millis(5)).unwrap()
        {
            return edit;
        }
        assert!(
            Instant::now() < end,
            "relayed edit did not reach original producer"
        );
    }
}
fn pending(inner: &VirtualVivid, relay: &mut OuterBridge) -> vivid_gateway::DocumentInput {
    let end = Instant::now() + Duration::from_secs(3);
    loop {
        input(inner, relay).unwrap();
        if let Some(edit) = relay.take_overlay_document_input().pop() {
            return edit;
        }
        assert!(
            Instant::now() < end,
            "outer document event did not reach bridge"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}
fn send(host: &mut NativeVectorHost, target: &VectorTextTarget, commit: &str) {
    let context = host.editor_state(target).unwrap().document.unwrap();
    assert_eq!(
        host.dispatch_document(
            target,
            &VectorDocumentEdit {
                editor: context.editor,
                revision: context.revision,
                commit: Some(commit.into()),
                ..Default::default()
            }
        )
        .unwrap(),
        VectorInputResult::Delivered { text: true }
    );
}
/// Holds a replacement of the whole test selection at the bridge.
fn pending_replacement(
    host: &mut NativeVectorHost,
    target: &VectorTextTarget,
    inner: &VirtualVivid,
    relay: &mut OuterBridge,
) -> vivid_gateway::DocumentInput {
    let context = host.editor_state(target).unwrap().document.unwrap();
    assert_eq!(
        host.dispatch_document(
            target,
            &VectorDocumentEdit {
                editor: context.editor,
                revision: context.revision,
                replacement: Some(0..u32::try_from(context.text.len()).unwrap()),
                commit: Some("range".into()),
                ..Default::default()
            }
        )
        .unwrap(),
        VectorInputResult::Delivered { text: true }
    );
    pending(inner, relay)
}
/// Checks that edits held across a repaint reach their producer in order.
fn follows_repaint(
    range: vivid_gateway::DocumentInput,
    typed: vivid_gateway::DocumentInput,
    producer: &OverlaySession,
    commit: &str,
    scene: u64,
) -> io::Result<()> {
    assert!(range.forward()?, "a replacement was lost to a repaint");
    let edit = received(producer);
    assert_eq!(
        (edit.commit.as_deref(), edit.scene_revision),
        (Some("range"), scene)
    );
    assert!(edit.replacement.is_some());
    assert!(typed.forward()?, "typed text was lost to a repaint");
    let edit = received(producer);
    assert_eq!(
        (edit.commit.as_deref(), edit.scene_revision),
        (Some(commit), scene)
    );
    Ok(())
}
fn project(inner: &VirtualVivid, relay: &mut OuterBridge) -> io::Result<()> {
    let current = snapshot(inner, &[1, 2]);
    let projection = current.bridge_projection();
    relay.rebuild(&projection.surfaces, &projection.sources, &projection.nodes)?;
    for source in current.sources {
        for (kind, body) in source.retained_vector {
            relay.media_chunk(MediaChunk {
                delivery_id: 0,
                source: source.key,
                record_type: kind,
                offset: 0,
                total: u32::try_from(body.len()).unwrap(),
                last: true,
                bytes: body.to_vec(),
            })?;
            finish_delivery(inner, relay, 0)?;
        }
    }
    Ok(())
}

#[test]
fn native_documents_reoriginate_revisions_and_revoke_delayed_input_without_harming_a_peer()
-> io::Result<()> {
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
    let mut host = NativeVectorHost::attach(Arc::clone(&outer), "")?;
    let mut relay = OuterBridge::builder(
        Secret32::from_hex(&pane(&outer, 9)?).map_err(io::Error::other)?,
        DisplayMetrics::default(),
    )
    .control_endpoint(endpoint)
    .overlay_document_editing(&inner)
    .build()?;
    assert!(
        relay
            .overlay_host_profiles()
            .iter()
            .any(|p| p == registry::OVERLAY_EDITOR)
    );
    inner.set_overlay_document_host_profiles(&relay.overlay_host_profiles());
    let first = connect(&inner, 1)?;
    let second = connect(&inner, 2)?;
    let a = window_of(&first, 0., 0.)?;
    let b = window_of(&second, 260., 0.)?;
    for window in [&a, &b] {
        // Source acceptance is not a physical display acknowledgement.
        window.present(canvas())?;
        window.present(canvas())?;
        accepted(window, 2)?;
    }
    project(&inner, &mut relay)?;
    let target = display(&mut host, &inner, &mut relay, 2);
    let target = click(&mut host, &target, 10.);
    clicked(&inner, &mut relay, &first)?;
    let text = host.text_target(&target).unwrap();
    let original = context(41, 73);
    publish(&inner, &mut relay, &mut host, &a, 2, original.clone())?;
    let mapped = host.editor_state(&text).unwrap().document.unwrap();
    assert_ne!(mapped.editor, original.editor);
    assert_ne!(mapped.revision, original.revision);
    assert_eq!(mapped.text, original.text);
    assert_eq!(
        host.dispatch_document(
            &text,
            &VectorDocumentEdit {
                editor: mapped.editor,
                revision: mapped.revision,
                replacement: Some(1..7),
                commit: Some("好".into()),
                ..Default::default()
            }
        )?,
        VectorInputResult::Delivered { text: true }
    );
    assert!(pending(&inner, &mut relay).forward()?);
    let edited = received(&first);
    assert_eq!(
        (edited.editor, edited.revision, edited.scene_revision),
        (41, 73, 2)
    );
    assert!(first.editor_event_targets(&edited, &a)?);
    assert!(!first.editor_event_targets(&edited, &b)?);
    edited.validate_context(&original).unwrap();
    let updated = Context {
        editor: 41,
        revision: 74,
        text: "a好z".into(),
        cursor: 4,
        anchor: 4,
        sensitive: false,
    };
    publish(&inner, &mut relay, &mut host, &a, 2, updated)?;
    send(&mut host, &text, "old");
    let delayed = pending(&inner, &mut relay);
    publish(&inner, &mut relay, &mut host, &a, 2, context(42, 1))?;
    assert!(
        !delayed.forward()?,
        "external editor replacement must revoke held input"
    );
    send(&mut host, &text, "scope-old");
    let old_scope = pending(&inner, &mut relay);
    let temporary = window_of(&first, 600., 0.)?;
    temporary.request_focus()?;
    a.request_focus()?;
    publish(&inner, &mut relay, &mut host, &a, 2, context(42, 2))?;
    assert!(
        !old_scope.forward()?,
        "republishing the same editor cannot lend a new inner focus grant"
    );
    temporary.close()?;
    send(&mut host, &text, "focus-old");
    let delayed = pending(&inner, &mut relay);
    let target = click(&mut host, &target, 270.);
    clicked(&inner, &mut relay, &second)?;
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        input(&inner, &mut relay)?;
        if !a.reconcile()?.focused {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "original focus revocation stalled"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        !delayed.forward()?,
        "focus loss must retire the bridge grant"
    );
    let peer_text = host.text_target(&target).unwrap();
    publish(&inner, &mut relay, &mut host, &b, 2, context(41, 73))?;
    send(&mut host, &peer_text, "peer");
    assert!(pending(&inner, &mut relay).forward()?);
    let peer = received(&second);
    assert_eq!(
        (peer.editor, peer.revision),
        (41, 73),
        "reused local editor IDs stay owner-scoped"
    );
    assert_eq!(peer.commit.as_deref(), Some("peer"));
    let mut peer_context = context(41, 74);
    peer_context.text = "a😀peerz".into();
    peer_context.cursor = 9;
    peer_context.anchor = 9;
    publish(&inner, &mut relay, &mut host, &b, 2, peer_context.clone())?;
    let masked = Context {
        editor: 43,
        revision: 1,
        text: String::new(),
        cursor: 0,
        anchor: 0,
        sensitive: true,
    };
    publish(&inner, &mut relay, &mut host, &b, 2, masked)?;
    let mapped = host.editor_state(&peer_text).unwrap().document.unwrap();
    assert!(mapped.sensitive && mapped.text.is_empty());
    assert_eq!(
        host.dispatch_document(
            &peer_text,
            &VectorDocumentEdit {
                editor: mapped.editor,
                revision: mapped.revision,
                selection: Some((0, 0)),
                ..Default::default()
            }
        )?,
        VectorInputResult::Rejected
    );
    send(&mut host, &peer_text, "masked");
    assert!(pending(&inner, &mut relay).forward()?);
    assert_eq!(received(&second).commit.as_deref(), Some("masked"));
    send(&mut host, &peer_text, "before-clear");
    let held = pending(&inner, &mut relay);
    publish(&inner, &mut relay, &mut host, &b, 2, None)?;
    assert!(host.editor_state(&peer_text).unwrap().document.is_none());
    assert!(!held.forward()?);
    peer_context.editor = 44;
    peer_context.revision = 1;
    publish(&inner, &mut relay, &mut host, &b, 2, peer_context.clone())?;
    // A request can sit in the mux queue while its original pane loses focus.
    // The delayed publication must fail before reaching the physical editor.
    std::thread::scope(|scope| -> io::Result<()> {
        let job = scope.spawn(|| b.set_text_context(2, Some(context(45, 1))));
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if let Some(request) = inner.take_overlay_host_requests().pop() {
                let id = request.id;
                inner.set_overlay_pane_focus(2, false);
                inner.set_overlay_pane_focus(2, true);
                let error = relay.start_overlay_host_request(request).unwrap_err();
                inner.complete_overlay_host_request(id, Err(error.to_string()));
                assert!(job.join().unwrap().is_err());
                break;
            }
            if job.is_finished() {
                return Err(io::Error::other(
                    "document request failed before reaching the relay",
                ));
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    })?;
    peer_context.editor = 46;
    a.close()?;
    first.close()?;
    await_windows(&inner, &[1, 2], 1);
    project(&inner, &mut relay)?;
    let target = display(&mut host, &inner, &mut relay, 1);
    let peer_text = host.text_target(&target).unwrap();
    publish(&inner, &mut relay, &mut host, &b, 2, peer_context.clone())?;
    send(&mut host, &peer_text, "after-close");
    assert!(pending(&inner, &mut relay).forward()?);
    assert_eq!(received(&second).commit.as_deref(), Some("after-close"));
    peer_context.revision += 1;
    publish(&inner, &mut relay, &mut host, &b, 2, peer_context.clone())?;
    send(&mut host, &peer_text, "old-session");
    let old_session = pending(&inner, &mut relay);
    let projection = snapshot(&inner, &[1, 2]).bridge_projection();
    relay.replace_session(&projection.surfaces, &projection.sources, &projection.nodes)?;
    assert!(
        !old_session.forward()?,
        "outer session replacement must retire drained input"
    );
    project(&inner, &mut relay)?;
    let target = display(&mut host, &inner, &mut relay, 1);
    let target = click(&mut host, &target, 270.);
    clicked(&inner, &mut relay, &second)?;
    let peer_text = host.text_target(&target).unwrap();
    peer_context.revision += 1;
    publish(&inner, &mut relay, &mut host, &b, 2, peer_context.clone())?;
    send(&mut host, &peer_text, "expired");
    let expired = pending(&inner, &mut relay);
    std::thread::sleep(Duration::from_millis(1100));
    assert!(
        !expired.forward()?,
        "a slow consumer cannot refresh the native input deadline"
    );
    peer_context.revision += 1;
    publish(&inner, &mut relay, &mut host, &b, 2, peer_context)?;
    send(&mut host, &peer_text, "after-cancel");
    let delayed = pending(&inner, &mut relay);
    relay.cancel_handle().cancel();
    assert!(
        !delayed.forward()?,
        "cancellation must revoke already drained input"
    );
    assert!(!format!("{edited:?}").contains("a😀éz"));
    Ok(())
}

#[test]
fn document_negotiation_requires_both_a_capable_physical_host_and_an_opted_in_bridge()
-> io::Result<()> {
    let (inner, _) = overlay_presenter()?;
    let inner = Arc::new(inner);
    inner.enable_overlay_host_relay();
    let (generic, endpoint) = overlay_presenter()?;
    let bridge = OuterBridge::builder(
        Secret32::from_hex(&pane(&generic, 9)?).map_err(io::Error::other)?,
        DisplayMetrics::default(),
    )
    .control_endpoint(endpoint)
    .overlay_document_editing(&inner)
    .build()?;
    assert!(
        !bridge
            .overlay_host_profiles()
            .iter()
            .any(|profile| profile == registry::OVERLAY_EDITOR)
    );
    inner.set_overlay_document_host_profiles(&bridge.overlay_host_profiles());
    inner.set_overlay_host_profiles(&[registry::OVERLAY_EDITOR.into()]);
    let producer = connect(&inner, 1)?;
    let window = window_of(&producer, 0., 0.)?;
    assert!(window.set_text_context(1, Some(context(1, 1))).is_err());
    let listener = TcpPresenterListener::bind()?;
    let endpoint = listener.endpoint();
    let mut config = PresenterConfig::terminal_with_overlay(MediaConfig::default());
    config
        .supported_profiles
        .push(registry::OVERLAY_EDITOR.into());
    let outer = Arc::new(VirtualVivid::start_configured_eventless(listener, config)?);
    let _host = NativeVectorHost::attach(Arc::clone(&outer), "")?;
    let bridge = super::bridge(&endpoint, &pane(&outer, 9)?)?;
    assert!(
        !bridge
            .overlay_host_profiles()
            .iter()
            .any(|profile| profile == registry::OVERLAY_EDITOR),
        "legacy mux consumers must not negotiate a typed channel they cannot carry"
    );
    Ok(())
}

#[test]
fn unicode_commit_uses_the_applied_context_before_its_publication_acknowledgement() -> io::Result<()>
{
    composition_before_ack(false)
}

#[test]
fn retained_relative_composition_keeps_its_original_grant_across_repaint() -> io::Result<()> {
    composition_before_ack(true)
}

fn composition_before_ack(retained_callback: bool) -> io::Result<()> {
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
    let mut host = NativeVectorHost::attach(Arc::clone(&outer), "")?;
    let mut relay = OuterBridge::builder(
        Secret32::from_hex(&pane(&outer, 9)?).map_err(io::Error::other)?,
        DisplayMetrics::default(),
    )
    .control_endpoint(endpoint)
    .overlay_document_editing(&inner)
    .build()?;
    inner.set_overlay_document_host_profiles(&relay.overlay_host_profiles());
    let first = connect(&inner, 1)?;
    let second = connect(&inner, 2)?;
    let a = window_of(&first, 0., 0.)?;
    let b = window_of(&second, 260., 0.)?;
    a.present(canvas())?;
    b.present(canvas())?;
    project(&inner, &mut relay)?;
    let target = display(&mut host, &inner, &mut relay, 2);
    let target = click(&mut host, &target, 10.);
    clicked(&inner, &mut relay, &first)?;
    let text = host.text_target(&target).unwrap();
    let original = context(41, 73);
    publish(&inner, &mut relay, &mut host, &a, 1, original.clone())?;
    let mapped = host.editor_state(&text).unwrap().document.unwrap();
    assert_eq!(
        host.dispatch_document(
            &text,
            &VectorDocumentEdit {
                editor: mapped.editor,
                revision: mapped.revision,
                preedit: Some(("é😀漢".into(), Some(2..6))),
                ..Default::default()
            }
        )?,
        VectorInputResult::Delivered { text: false }
    );
    assert!(pending(&inner, &mut relay).forward()?);
    assert_eq!(received(&first).preedit, Some(("é😀漢".into(), Some(2..6))));
    let stale_range = pending_replacement(&mut host, &text, &inner, &mut relay);
    send(&mut host, &text, "across repaint");
    let across_repaint = pending(&inner, &mut relay);
    // Repaint preedit while preserving the original editor and excerpt revision.
    let a_key = snapshot(&inner, &[1]).bridge_projection().surfaces[0].key;
    let a_id = relay.outer_surface_id(a_key).unwrap();
    let previous = host
        .prepare(9, 1.)?
        .drawings()
        .iter()
        .find(|drawing| drawing.window.surface_id() == a_id)
        .unwrap()
        .submission;
    let submitted = a.submit(canvas())?;
    accepted(&a, 2)?;
    project(&inner, &mut relay)?;
    let display_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let frame = host.prepare(9, 1.)?;
        let changed = frame
            .drawings()
            .iter()
            .any(|drawing| drawing.window.surface_id() == a_id && drawing.submission != previous);
        if changed && host.presented(&frame)? {
            break;
        }
        assert!(Instant::now() < display_deadline, "preedit repaint stalled");
        std::thread::sleep(Duration::from_millis(1));
    }
    let acknowledged = Instant::now() + Duration::from_secs(3);
    loop {
        input(&inner, &mut relay)?;
        if submitted.wait(Duration::ZERO)?.is_some() {
            break;
        }
        assert!(
            Instant::now() < acknowledged,
            "original presentation acknowledgement stalled"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    // The producer has not published context for scene 2 yet.
    follows_repaint(stale_range, across_repaint, &first, "across repaint", 2)?;
    let peer_surface =
        relay.outer_surface_id(snapshot(&inner, &[2]).bridge_projection().surfaces[0].key);
    let mut next = original.clone();
    if !retained_callback {
        next.revision += 1;
    }
    std::thread::scope(|scope| -> io::Result<()> {
        let publication = scope.spawn(|| a.set_text_context(2, Some(next.clone())));
        let deadline = Instant::now() + Duration::from_secs(3);
        let request = loop {
            if let Some(request) = inner.take_overlay_host_requests().pop() {
                break request;
            }
            assert!(Instant::now() < deadline, "inner context request stalled");
            std::thread::sleep(Duration::from_millis(1));
        };
        relay.start_overlay_host_request(request)?;
        // The control reader applies the context before the host callback replies.
        let physical = loop {
            input(&inner, &mut relay)?;
            if let Some((_, reply)) = relay.take_overlay_host_replies().into_iter().next() {
                panic!("physical publication failed before callback: {reply:?}");
            }
            if let Some(request) = outer.take_overlay_host_requests().pop() {
                break request;
            }
            assert!(
                Instant::now() < deadline,
                "physical context request stalled"
            );
            std::thread::sleep(Duration::from_millis(1));
        };
        assert_eq!(
            physical.record_type,
            vivid_protocol::messages::SET_OVERLAY_TEXT_CONTEXT
        );
        assert!(!publication.is_finished());
        if retained_callback {
            assert_eq!(
                host.dispatch_document(
                    &text,
                    &VectorDocumentEdit {
                        editor: mapped.editor,
                        revision: mapped.revision,
                        commit: Some("é文漢".into()),
                        ..Default::default()
                    }
                )?,
                VectorInputResult::Delivered { text: true }
            );
        } else {
            send(&mut host, &text, "é文漢");
        }
        let input_deadline = Instant::now() + Duration::from_secs(2);
        let mut delivered = false;
        loop {
            input(&inner, &mut relay)?;
            if let Some(edit) = relay.take_overlay_document_input().pop() {
                delivered = edit.forward()?;
                break;
            }
            if Instant::now() >= input_deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(b.bounds()?, Rect::new(260., 0., 240., 120.).unwrap());
        assert_eq!(
            peer_surface,
            relay.outer_surface_id(snapshot(&inner, &[2]).bridge_projection().surfaces[0].key)
        );
        outer.complete_overlay_host_request(
            physical.id,
            Ok(vivid_protocol::messages::Envelope::new(1, Vec::new()).encode()?),
        );
        while !publication.is_finished() {
            for (id, reply) in relay.take_overlay_host_replies() {
                inner.complete_overlay_host_request(id, reply.map_err(|error| error.to_string()));
            }
            assert!(Instant::now() < deadline, "context acknowledgement stalled");
            std::thread::sleep(Duration::from_millis(1));
        }
        publication.join().unwrap()?;
        assert!(
            delivered,
            "Unicode commit lost between physical context application and publication acknowledgement: retained={retained_callback}, original focused={}, physical context={:?}",
            a.reconcile()?.focused,
            host.editor_state(&text).and_then(|state| state.document)
        );
        let commit = received(&first);
        assert_eq!(commit.commit.as_deref(), Some("é文漢"));
        assert_eq!(
            (commit.editor, commit.revision, commit.scene_revision),
            (41, next.revision, 2)
        );
        assert!(first.editor_event_targets(&commit, &a)?);
        // Republishing the same editor after an original focus round trip must
        // not lend the fresh grant to an old physical callback revision.
        let prior = host.editor_state(&text).unwrap().document.unwrap();
        let temporary = window_of(&first, 600., 0.)?;
        temporary.request_focus()?;
        a.request_focus()?;
        publish(&inner, &mut relay, &mut host, &a, 2, next.clone())?;
        assert_eq!(
            host.dispatch_document(
                &text,
                &VectorDocumentEdit {
                    editor: prior.editor,
                    revision: prior.revision,
                    commit: Some("old focus".into()),
                    ..Default::default()
                }
            )?,
            VectorInputResult::Delivered { text: true }
        );
        assert!(
            !pending(&inner, &mut relay).forward()?,
            "old callback borrowed a republished focus grant"
        );
        send(&mut host, &text, "fresh");
        assert!(pending(&inner, &mut relay).forward()?);
        assert_eq!(received(&first).commit.as_deref(), Some("fresh"));
        let end = Instant::now() + Duration::from_millis(50);
        while Instant::now() < end {
            for producer in [&first, &second] {
                if let Some(event) = producer.wait_event(Duration::from_millis(1))? {
                    assert!(
                        !matches!(event, vivid_sdk::OverlayLaneEvent::EditorEdit(_)),
                        "extra or cross-owner commit"
                    );
                }
            }
        }
        temporary.close()?;
        Ok(())
    })
}

#[test]
fn an_accepted_undisplayed_repaint_keeps_the_physical_editor_scene_live() -> io::Result<()> {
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
    let mut host = NativeVectorHost::attach(Arc::clone(&outer), "")?;
    let mut relay = OuterBridge::builder(
        Secret32::from_hex(&pane(&outer, 9)?).map_err(io::Error::other)?,
        DisplayMetrics::default(),
    )
    .control_endpoint(endpoint)
    .overlay_document_editing(&inner)
    .build()?;
    inner.set_overlay_document_host_profiles(&relay.overlay_host_profiles());
    let first = connect(&inner, 1)?;
    let second = connect(&inner, 2)?;
    let a = window_of(&first, 0., 0.)?;
    let b = window_of(&second, 260., 0.)?;
    a.present(canvas())?;
    b.present(canvas())?;
    accepted(&a, 1)?;
    accepted(&b, 1)?;
    assert_eq!(
        a.reconcile()?.presented_revision,
        0,
        "source acceptance manufactured display proof"
    );
    project(&inner, &mut relay)?;
    let target = display(&mut host, &inner, &mut relay, 2);
    let target = click(&mut host, &target, 10.);
    clicked(&inner, &mut relay, &first)?;
    let text = host.text_target(&target).unwrap();
    publish(&inner, &mut relay, &mut host, &a, 1, context(41, 73))?;
    let original = host.editor_state(&text).unwrap().document.unwrap();
    assert_eq!(
        host.dispatch_document(
            &text,
            &VectorDocumentEdit {
                editor: original.editor,
                revision: original.revision,
                preedit: Some(("é😀漢".into(), Some(2..6))),
                ..Default::default()
            }
        )?,
        VectorInputResult::Delivered { text: false }
    );
    assert!(pending(&inner, &mut relay).forward()?);
    assert_eq!(received(&first).preedit, Some(("é😀漢".into(), Some(2..6))));
    let next = a.submit(canvas())?;
    accepted(&a, 2)?;
    assert_eq!(
        next.wait(Duration::ZERO)?,
        None,
        "undisplayed source repaint was acknowledged"
    );
    assert_eq!(a.reconcile()?.presented_revision, 1);
    // Deliberately do not send scene 2 downstream yet. The physical native
    // editor still owns scene 1 and must accept its immediate Unicode commit.
    send(&mut host, &text, "é文漢");
    assert!(
        pending(&inner, &mut relay).forward()?,
        "valid physical composition lost to an undisplayed source repaint"
    );
    let commit = received(&first);
    assert_eq!(
        (commit.editor, commit.revision, commit.scene_revision),
        (41, 73, 1)
    );
    assert_eq!(commit.commit.as_deref(), Some("é文漢"));
    let stale_range = pending_replacement(&mut host, &text, &inner, &mut relay);
    send(&mut host, &text, "across repaint");
    let across_repaint = pending(&inner, &mut relay);
    project(&inner, &mut relay)?;
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let frame = host.prepare(9, 1.)?;
        host.presented(&frame)?;
        input(&inner, &mut relay)?;
        if let Some(outcome) = next.wait(Duration::ZERO)? {
            assert_eq!(outcome, vivid_sdk::overlay::PresentationOutcome::Presented);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "downstream presentation did not reach the source"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(a.reconcile()?.presented_revision, 2);
    follows_repaint(stale_range, across_repaint, &first, "across repaint", 2)?;
    publish(
        &inner,
        &mut relay,
        &mut host,
        &a,
        2,
        Context {
            editor: 41,
            revision: 74,
            text: "a😀é文漢z".into(),
            cursor: 13,
            anchor: 13,
            sensitive: false,
        },
    )?;
    send(&mut host, &text, "fresh");
    assert!(pending(&inner, &mut relay).forward()?);
    let current = received(&first);
    assert_eq!(
        (
            current.revision,
            current.scene_revision,
            current.commit.as_deref()
        ),
        (74, 2, Some("fresh"))
    );
    // Replacing only the vector track must retire already-drained document
    // authority before its replacement reaches the physical presenter.
    send(&mut host, &text, "retired channel");
    let old_channel = pending(&inner, &mut relay);
    let replacement = a.replace_track(canvas())?;
    accepted(&a, 3)?;
    assert!(
        !old_channel.forward()?,
        "retired media channel retained document authority"
    );
    project(&inner, &mut relay)?;
    let deadline = Instant::now() + Duration::from_secs(3);
    let fresh = loop {
        relay.retry_pending_activation()?;
        let frame = host.prepare(9, 1.)?;
        if host.presented(&frame)? {
            input(&inner, &mut relay)?;
            if replacement.wait(Duration::ZERO)?.is_some() {
                break host.input_target(&frame).unwrap();
            }
        }
        assert!(
            Instant::now() < deadline,
            "replacement vector track did not present"
        );
        std::thread::sleep(Duration::from_millis(1));
    };
    assert_eq!(
        host.dispatch_document(
            &text,
            &VectorDocumentEdit {
                editor: original.editor,
                revision: original.revision,
                commit: Some("old target".into()),
                ..Default::default()
            }
        )?,
        VectorInputResult::Rejected
    );
    let fresh = host.text_target(&fresh).unwrap();
    publish(
        &inner,
        &mut relay,
        &mut host,
        &a,
        3,
        Context {
            editor: 41,
            revision: 75,
            text: "a😀é文漢z".into(),
            cursor: 13,
            anchor: 13,
            sensitive: false,
        },
    )?;
    send(&mut host, &fresh, "replacement");
    assert!(pending(&inner, &mut relay).forward()?);
    let changed = received(&first);
    assert_eq!(
        (changed.scene_revision, changed.commit.as_deref()),
        (3, Some("replacement"))
    );
    assert_eq!(b.reconcile()?.presented_revision, 1);
    while let Some(event) = second.wait_event(Duration::ZERO)? {
        assert!(
            !matches!(event, vivid_sdk::OverlayLaneEvent::EditorEdit(_)),
            "composition crossed same-ID owners"
        );
    }
    Ok(())
}

#[test]
fn document_offsets_follow_a_repaint_only_with_their_exact_source_revision() -> io::Result<()> {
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
    let mut host = NativeVectorHost::attach(Arc::clone(&outer), "")?;
    let mut relay = OuterBridge::builder(
        Secret32::from_hex(&pane(&outer, 9)?).map_err(io::Error::other)?,
        DisplayMetrics::default(),
    )
    .control_endpoint(endpoint)
    .overlay_document_editing(&inner)
    .build()?;
    inner.set_overlay_document_host_profiles(&relay.overlay_host_profiles());
    let first = connect(&inner, 1)?;
    let second = connect(&inner, 2)?;
    let a = window_of(&first, 0., 0.)?;
    let b = window_of(&second, 260., 0.)?;
    a.present(canvas())?;
    b.present(canvas())?;
    project(&inner, &mut relay)?;
    let target = display(&mut host, &inner, &mut relay, 2);
    let target = click(&mut host, &target, 10.);
    clicked(&inner, &mut relay, &first)?;
    let text = host.text_target(&target).unwrap();
    publish(&inner, &mut relay, &mut host, &a, 1, context(41, 73))?;
    let mapped = host.editor_state(&text).unwrap().document.unwrap();
    assert_eq!(
        host.dispatch_document(
            &text,
            &VectorDocumentEdit {
                editor: mapped.editor,
                revision: mapped.revision,
                selection: Some((1, 0)),
                ..Default::default()
            }
        )?,
        VectorInputResult::Delivered { text: false }
    );
    let selection = pending(&inner, &mut relay);
    let next = a.submit(canvas())?;
    accepted(&a, 2)?;
    project(&inner, &mut relay)?;
    let deadline = Instant::now() + Duration::from_secs(3);
    while next.wait(Duration::ZERO)?.is_none() {
        assert!(Instant::now() < deadline, "repaint was not displayed");
        let frame = host.prepare(9, 1.)?;
        host.presented(&frame)?;
        input(&inner, &mut relay)?;
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        selection.forward()?,
        "a selection raced a repaint of unchanged text and was lost"
    );
    let edit = received(&first);
    assert_eq!(
        (edit.selection, edit.revision, edit.scene_revision),
        (Some((1, 0)), 73, 2)
    );

    // Republishing unchanged text allocates a new outer revision while this edit
    // is still unread at the bridge.
    publish(&inner, &mut relay, &mut host, &a, 2, context(41, 73))?;
    let replace = |host: &mut NativeVectorHost| {
        let context = host.editor_state(&text).unwrap().document.unwrap();
        let edit = VectorDocumentEdit {
            editor: context.editor,
            revision: context.revision,
            replacement: Some(0..u32::try_from(context.text.len()).unwrap()),
            commit: Some("in flight".into()),
            ..Default::default()
        };
        assert_eq!(
            host.dispatch_document(&text, &edit).unwrap(),
            VectorInputResult::Delivered { text: true }
        );
    };
    replace(&mut host);
    publish_around_input(&inner, &mut relay, &mut host, &a, 2, context(41, 73), false)?;
    assert!(pending(&inner, &mut relay).forward()?);
    let edit = received(&first);
    assert_eq!(
        (edit.commit.as_deref(), edit.revision),
        (Some("in flight"), 73)
    );

    // Changed text retires the offsets, whether or not the bridge has read them.
    replace(&mut host);
    let held = pending(&inner, &mut relay);
    replace(&mut host);
    publish_around_input(&inner, &mut relay, &mut host, &a, 2, context(41, 74), false)?;
    assert!(!held.forward()?, "offsets outlived the text they named");
    let end = Instant::now() + Duration::from_millis(100);
    while Instant::now() < end {
        input(&inner, &mut relay)?;
        assert!(relay.take_overlay_document_input().is_empty());
        for producer in [&first, &second] {
            if let Some(event) = producer.wait_event(Duration::from_millis(1))? {
                assert!(!matches!(event, vivid_sdk::OverlayLaneEvent::EditorEdit(_)));
            }
        }
    }
    assert_eq!(b.reconcile()?.presented_revision, 1);
    Ok(())
}

#[test]
fn a_forwarded_scene_can_be_displayed_and_edited_after_newer_source_acceptance() -> io::Result<()> {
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
    let mut host = NativeVectorHost::attach(Arc::clone(&outer), "")?;
    let mut relay = OuterBridge::builder(
        Secret32::from_hex(&pane(&outer, 9)?).map_err(io::Error::other)?,
        DisplayMetrics::default(),
    )
    .control_endpoint(endpoint)
    .overlay_document_editing(&inner)
    .build()?;
    inner.set_overlay_document_host_profiles(&relay.overlay_host_profiles());
    let first = connect(&inner, 1)?;
    let second = connect(&inner, 2)?;
    let a = window_of(&first, 0., 0.)?;
    let b = window_of(&second, 260., 0.)?;
    let one = a.submit(canvas())?;
    let peer = b.submit(canvas())?;
    accepted(&a, 1)?;
    accepted(&b, 1)?;
    let keys = [1, 2].map(|pane| snapshot(&inner, &[pane]).sources[0].key);
    assert_eq!(
        (keys[0].context, keys[0].surface, keys[0].track),
        (keys[1].context, keys[1].surface, keys[1].track)
    );
    assert_ne!(keys[0].producer, keys[1].producer);
    // Both frames crossed the outer socket, but no physical scene is shown yet.
    project(&inner, &mut relay)?;
    for _ in 0..12 {
        let current = snapshot(&inner, &[1, 2]).bridge_projection();
        relay.replace_session(&current.surfaces, &current.sources, &current.nodes)?;
        project(&inner, &mut relay)?;
        assert_eq!(
            one.wait(Duration::ZERO)?,
            None,
            "attachment replacement invented a source outcome"
        );
        assert_eq!(peer.wait(Duration::ZERO)?, None);
    }
    let two = a.submit(canvas())?;
    accepted(&a, 2)?;
    assert_eq!(
        one.wait(Duration::ZERO)?,
        None,
        "new acceptance retired forwarded scene 1"
    );
    let target = display(&mut host, &inner, &mut relay, 2);
    let target = click(&mut host, &target, 10.);
    clicked(&inner, &mut relay, &first)?;
    assert_eq!(
        one.wait(Duration::from_secs(3))?,
        Some(vivid_sdk::overlay::PresentationOutcome::Presented)
    );
    assert_eq!(
        peer.wait(Duration::from_secs(3))?,
        Some(vivid_sdk::overlay::PresentationOutcome::Presented)
    );
    assert_eq!(a.reconcile()?.presented_revision, 1);
    assert_eq!(two.wait(Duration::ZERO)?, None);
    let text = host.text_target(&target).unwrap();
    publish(&inner, &mut relay, &mut host, &a, 1, context(41, 73))?;
    send(&mut host, &text, "é文漢");
    assert!(pending(&inner, &mut relay).forward()?);
    let edit = received(&first);
    assert_eq!(edit.scene_revision, 1);
    assert_eq!(edit.commit.as_deref(), Some("é文漢"));
    project(&inner, &mut relay)?;
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let frame = host.prepare(9, 1.)?;
        host.presented(&frame)?;
        input(&inner, &mut relay)?;
        if let Some(outcome) = two.wait(Duration::ZERO)? {
            assert_eq!(outcome, vivid_sdk::overlay::PresentationOutcome::Presented);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "newer physical scene did not acknowledge its original"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(a.reconcile()?.presented_revision, 2);
    assert_eq!(b.reconcile()?.presented_revision, 1);
    while let Some(event) = second.wait_event(Duration::ZERO)? {
        assert!(!matches!(event, vivid_sdk::OverlayLaneEvent::EditorEdit(_)));
    }
    Ok(())
}

#[test]
fn an_unforwarded_superseded_scene_is_coalesced_without_presentation_or_source_loss()
-> io::Result<()> {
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
    let mut host = NativeVectorHost::attach(Arc::clone(&outer), "")?;
    let mut relay = OuterBridge::builder(
        Secret32::from_hex(&pane(&outer, 9)?).map_err(io::Error::other)?,
        DisplayMetrics::default(),
    )
    .control_endpoint(endpoint)
    .overlay_document_editing(&inner)
    .build()?;
    inner.set_overlay_document_host_profiles(&relay.overlay_host_profiles());
    let first = connect(&inner, 1)?;
    let second = connect(&inner, 2)?;
    let a = window_of(&first, 0., 0.)?;
    let b = window_of(&second, 260., 0.)?;
    let one = a.submit(canvas())?;
    let peer = b.submit(canvas())?;
    accepted(&a, 1)?;
    accepted(&b, 1)?;
    let original = snapshot(&inner, &[1]).sources.remove(0);
    let (kind, body) = original.retained_vector.last().unwrap();
    let two = a.submit(canvas())?;
    accepted(&a, 2)?;
    assert_eq!(
        one.wait(Duration::from_secs(3))?,
        Some(vivid_sdk::overlay::PresentationOutcome::Superseded)
    );
    let current = snapshot(&inner, &[1, 2]).bridge_projection();
    relay.rebuild(&current.surfaces, &current.sources, &current.nodes)?;
    relay.media_chunk(MediaChunk {
        delivery_id: 0,
        source: original.key,
        record_type: *kind,
        offset: 0,
        total: u32::try_from(body.len()).unwrap(),
        last: true,
        bytes: body.to_vec(),
    })?;
    let deadline = Instant::now() + Duration::from_secs(3);
    let discarded = loop {
        if let Some(result) = relay.take_media_completions().into_iter().next() {
            break result;
        }
        assert!(
            Instant::now() < deadline,
            "obsolete frame did not release the writer"
        );
        std::thread::sleep(Duration::from_millis(1));
    };
    assert!(discarded.superseded);
    assert!(!discarded.delivered);
    assert_eq!(discarded.sequence, 0);
    assert!(relay.take_source_losses().is_empty());
    assert!(
        host.prepare(9, 1.)?.drawings().is_empty(),
        "obsolete source frame reached the physical host"
    );
    assert_eq!(a.reconcile()?.presented_revision, 0);
    assert_eq!(two.wait(Duration::ZERO)?, None);
    project(&inner, &mut relay)?;
    let _ = display(&mut host, &inner, &mut relay, 2);
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let frame = host.prepare(9, 1.)?;
        host.presented(&frame)?;
        input(&inner, &mut relay)?;
        if let Some(outcome) = two.wait(Duration::ZERO)? {
            assert_eq!(outcome, vivid_sdk::overlay::PresentationOutcome::Presented);
            if let Some(outcome) = peer.wait(Duration::ZERO)? {
                assert_eq!(outcome, vivid_sdk::overlay::PresentationOutcome::Presented);
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "fresh frame or peer did not progress after coalescing"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(a.reconcile()?.presented_revision, 2);
    assert_eq!(b.reconcile()?.presented_revision, 1);
    Ok(())
}
