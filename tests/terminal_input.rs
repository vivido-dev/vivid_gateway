//! A gateway without independent PTY owners keeps terminal input on its compatibility route.

// Rust guideline compliant 2026-10-07

use std::io;

use vivid_gateway::OuterBridge;
use vivid_protocol::{auth::Secret32, registry::TERMINAL_INPUT};
use vivid_sdk::{
    ProducerAuthentication, ProducerConfig, Session,
    presenter::{DisplayMetrics, MediaConfig, VirtualVivid},
};

mod common;
use common::{TcpPresenterListener, pin_endpoints};

#[test]
fn two_inner_owners_decline_terminal_input_while_the_outer_session_connects() -> io::Result<()> {
    let inner = VirtualVivid::start(TcpPresenterListener::bind()?, MediaConfig::default())?;
    let outer = VirtualVivid::start(TcpPresenterListener::bind()?, MediaConfig::default())?;
    outer.update_metrics(1, 80, 24, (8, 16));
    let secret = Secret32::from_hex(&outer.issue_pane_capability(1)?).map_err(io::Error::other)?;
    let bridge = OuterBridge::builder(secret, DisplayMetrics::default())
        .control_endpoint(outer.endpoint())
        .build()?;
    assert_ne!(bridge.outer_session_id(), 0);
    let mut peers = Vec::new();
    for pane in [1, 2] {
        inner.update_metrics(pane, 80, 24, (8, 16));
        let mut config = ProducerConfig::default();
        pin_endpoints(&mut config, inner.endpoint());
        config.authentication =
            ProducerAuthentication::root_hex(&inner.issue_pane_capability(pane)?)?;
        config.optional_profiles.push(TERMINAL_INPUT.into());
        config.optional_profiles.sort();
        let session = Session::connect(config)?;
        assert!(!session.supports(TERMINAL_INPUT));
        peers.push(session);
    }
    assert_ne!(peers[0].info().session_id, peers[1].info().session_id);
    Ok(())
}
