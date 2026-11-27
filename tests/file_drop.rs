//! Grants and retained physical file transfers across a native two-owner projection.

// Rust guideline compliant 2026-10-07

use std::io;
use std::thread;
use std::time::{Duration, Instant};

use vivid_gateway::{ExternalFileDropEvent, OuterBridge};
use vivid_protocol::auth::Secret32;
use vivid_protocol::file_drop::{FileDropDestination, FileResultCode};
use vivid_protocol::registry::{FILE_DROP, FILE_DROP_PATH};
use vivid_protocol::revision::SurfaceGeneration;
use vivid_sdk::presenter::{
    BridgeSourceDescriptor, BridgeSurface, BridgeSurfaceKey, DisplayMetrics, MediaConfig,
    VirtualVivid,
};
use vivid_sdk::{
    CoordinateModel, FileDropBindingGuard, ProducerAuthentication, ProducerConfig, RequestMetadata,
    Session, SurfaceDefinition, SurfaceDescriptor, SurfaceRole,
};

mod common;
use common::{TcpPresenterListener, pin_endpoints};

fn receiver(presenter: &VirtualVivid, pane: u64) -> io::Result<Session> {
    presenter.update_metrics(pane, 80, 24, (8, 16));
    let mut config = ProducerConfig::default();
    pin_endpoints(&mut config, presenter.endpoint());
    config.authentication = ProducerAuthentication::Root {
        root_secret: Secret32::from_hex(&presenter.issue_pane_capability(pane)?)
            .map_err(io::Error::other)?,
    };
    config
        .optional_profiles
        .extend([FILE_DROP.into(), FILE_DROP_PATH.into()]);
    config.optional_profiles.sort();
    config.optional_profiles.dedup();
    let session = Session::connect(config)?;
    assert!(session.supports(FILE_DROP));
    assert!(!session.supports(FILE_DROP_PATH));
    let mut guard = FileDropBindingGuard::new();
    let b = guard.enable(
        session.info().root_context_id,
        0,
        SurfaceGeneration::ZERO,
        FileDropDestination::ShellCwd,
        1 << 20,
        1,
        1,
        65536,
        30_000_000,
        60_000_000,
    )?;
    guard.handle_bound(session.set_file_drop_binding(&b, &RequestMetadata::default())?)?;
    Ok(session)
}

fn physical_bridge(outer: &VirtualVivid) -> io::Result<OuterBridge> {
    outer.update_metrics(9, 80, 24, (8, 16));
    OuterBridge::builder(
        Secret32::from_hex(&outer.issue_pane_capability(9)?).map_err(io::Error::other)?,
        DisplayMetrics::default(),
    )
    .control_endpoint(outer.endpoint())
    .bulk_endpoint(outer.endpoint())
    .realtime_endpoint(outer.endpoint())
    .external_file_drops()
    .build()
}

fn until<T>(mut poll: impl FnMut() -> io::Result<Option<T>>) -> io::Result<T> {
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(value) = poll()? {
            return Ok(value);
        }
        assert!(Instant::now() < end, "timed out awaiting relay observation");
        thread::sleep(Duration::from_millis(5));
    }
}

fn event(bridge: &mut OuterBridge) -> io::Result<ExternalFileDropEvent> {
    until(|| {
        bridge.service_session_events()?;
        let mut events = bridge.take_file_drop_events();
        events.retain(|e| !matches!(e, ExternalFileDropEvent::Started { .. }));
        assert!(events.len() <= 1);
        Ok(events.pop())
    })
}

#[test]
fn captured_owner_survives_focus_and_a_peer_cancel_with_reused_local_ids() -> io::Result<()> {
    let inner = VirtualVivid::start(TcpPresenterListener::bind()?, MediaConfig::default())?;
    let outer = VirtualVivid::start(TcpPresenterListener::bind()?, MediaConfig::default())?;
    inner.enable_file_drop_relay(true);
    outer.enable_file_drop_relay(true);
    let _a = receiver(&inner, 7)?;
    let _b = receiver(&inner, 8)?;
    let bindings = inner.file_drop_bindings();
    assert_eq!(bindings.len(), 2);
    let a = bindings.iter().find(|b| b.pane == 7).unwrap();
    let b = bindings.iter().find(|b| b.pane == 8).unwrap();
    assert_ne!(a.producer, b.producer);
    assert_eq!((a.surface, a.producer_epoch), (b.surface, b.producer_epoch));
    let mut bridge = physical_bridge(&outer)?;
    assert!(bridge.file_drop_capable());
    bridge.sync_file_drop_bindings(&bindings, Some(7))?;
    let original = outer.file_drop_bindings().pop().unwrap();
    let data = vec![41; 200_001];
    let offer_a = outer.offer_file_drop(&original, "a.bin", data.clone())?;
    let ExternalFileDropEvent::Offer {
        id: id_a,
        binding,
        suggested_name,
        bytes,
    } = event(&mut bridge)?
    else {
        panic!("expected A offer");
    };
    assert_eq!(binding, *a);
    assert_eq!(bytes, data);
    assert_eq!(suggested_name, "a.bin");
    bridge.sync_file_drop_bindings(&bindings, Some(8))?;
    let current = outer.file_drop_bindings().pop().unwrap();
    assert_ne!(current.producer_epoch, original.producer_epoch);
    outer
        .offer_file_drop(&original, "stale.bin", vec![])
        .unwrap_err();
    let offer_b = outer.offer_file_drop(&current, "b.bin", vec![22])?;
    let ExternalFileDropEvent::Offer {
        id: id_b,
        binding,
        bytes,
        ..
    } = event(&mut bridge)?
    else {
        panic!("expected B offer");
    };
    assert_ne!(id_b, id_a);
    assert_eq!(binding, *b);
    assert_eq!(bytes, [22]);
    outer.cancel_file_drop(&offer_b);
    assert!(matches!(event(&mut bridge)?,ExternalFileDropEvent::Cancel{id} if id==id_b));
    bridge
        .finish_file_drop(id_b, FileResultCode::Committed, "b.bin".into())
        .unwrap_err();
    bridge.finish_file_drop(id_a, FileResultCode::Committed, "a.bin".into())?;
    let (code, name) = until(|| outer.file_drop_result(&offer_a))?;
    assert_eq!((code, name), (FileResultCode::Committed, "a.bin".into()));
    assert_eq!(
        outer.file_drop_result(&offer_a)?,
        Some((FileResultCode::Committed, "a.bin".into()))
    );
    Ok(())
}

fn project_receiver_surface(session: &mut Session, pane: u64) -> io::Result<BridgeSurface> {
    let context = session.info().root_context_id;
    // Both producers intentionally reuse this local surface ID.
    let surface = session.create_surface(
        SurfaceDefinition {
            context_id: context,
            surface_id: 9,
            semantic_profile: "generic-content-v1".into(),
            coordinate_model: CoordinateModel::CanvasLogicalUnits,
            logical_width: 64,
            logical_height: 48,
            scale_numerator: 1,
            scale_denominator: 1,
            rotation: 0,
            descriptor: SurfaceDescriptor {
                role: SurfaceRole::ApplicationCanvas,
                title: format!("receiver {pane}"),
                semantic_content_revision: 0,
                semantic_availability: 0,
                locator_hint: String::new(),
            },
            policy: 0,
            profile_parameters: Vec::new(),
        },
        &RequestMetadata::default(),
    )?;
    let mut guard = FileDropBindingGuard::new();
    let binding = guard.enable(
        context,
        surface.id(),
        surface.generation(),
        FileDropDestination::ShellCwd,
        1 << 20,
        1,
        1,
        65536,
        30_000_000,
        60_000_000,
    )?;
    guard.handle_bound(session.set_file_drop_binding(&binding, &RequestMetadata::default())?)?;
    Ok(BridgeSurface {
        key: BridgeSurfaceKey {
            producer: session.info().session_id,
            context,
            surface: surface.id(),
        },
        logical_width: 64,
        logical_height: 48,
        capture_policy: 0,
        descriptor: BridgeSourceDescriptor {
            role: SurfaceRole::ApplicationCanvas as u64,
            title: format!("receiver {pane}"),
            content_revision: 0,
            semantic_availability: 0,
            locator: String::new(),
        },
        overlay_window: None,
        overlay_layouts: Vec::new(),
    })
}

#[test]
fn projected_same_id_surfaces_have_separate_physical_grants_and_teardown() -> io::Result<()> {
    let inner = VirtualVivid::start(TcpPresenterListener::bind()?, MediaConfig::default())?;
    let outer = VirtualVivid::start(TcpPresenterListener::bind()?, MediaConfig::default())?;
    inner.enable_file_drop_relay(true);
    outer.enable_file_drop_relay(true);
    let mut a = receiver(&inner, 7)?;
    let mut b = receiver(&inner, 8)?;
    let surfaces = [
        project_receiver_surface(&mut a, 7)?,
        project_receiver_surface(&mut b, 8)?,
    ];
    let origins: Vec<_> = inner
        .file_drop_bindings()
        .into_iter()
        .filter(|grant| grant.surface != 0)
        .collect();
    assert_eq!(origins.len(), 2);
    assert_eq!(origins[0].surface, origins[1].surface);
    let mut bridge = physical_bridge(&outer)?;
    bridge.rebuild(&surfaces[..1], &[], &[])?;
    bridge.sync_file_drop_bindings(&origins, None)?;
    let first = outer.file_drop_bindings();
    assert_eq!(first.len(), 1);
    bridge.rebuild(&surfaces, &[], &[])?;
    bridge.sync_file_drop_bindings(&origins, None)?;
    let both = outer.file_drop_bindings();
    assert_eq!(both.len(), 2);
    let second = both
        .iter()
        .find(|grant| grant.surface != first[0].surface)
        .unwrap();
    let offer = outer.offer_file_drop(second, "surface.bin", vec![5])?;
    let ExternalFileDropEvent::Offer {
        id, binding, bytes, ..
    } = event(&mut bridge)?
    else {
        panic!("expected surface offer");
    };
    assert_eq!(
        binding,
        *origins.iter().find(|grant| grant.pane == 8).unwrap()
    );
    assert_eq!(bytes, [5]);
    bridge.rebuild(&surfaces[1..], &[], &[])?;
    bridge.sync_file_drop_bindings(&origins, None)?;
    assert_eq!(outer.file_drop_bindings(), vec![second.clone()]);
    outer
        .offer_file_drop(&first[0], "removed.bin", vec![])
        .unwrap_err();
    bridge.finish_file_drop(id, FileResultCode::Committed, "surface.bin".into())?;
    assert_eq!(
        until(|| outer.file_drop_result(&offer))?,
        (FileResultCode::Committed, "surface.bin".into())
    );
    Ok(())
}
