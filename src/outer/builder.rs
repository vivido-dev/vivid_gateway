//! Configuration and connection of an [`OuterBridge`].

use std::io;
use std::sync::Arc;

use vivid_protocol::auth::Secret32;
use vivid_protocol::registry;
use vivid_sdk::ConnectionFactory;
use vivid_sdk::presenter::DisplayMetrics;

use super::{OuterBridge, Route};

/// Configures and connects an [`OuterBridge`].
///
/// Create one with [`OuterBridge::builder`]. A bridge reaches its outer presenter either through
/// native endpoints, starting with [`control_endpoint`](Self::control_endpoint), or through a
/// [`connection_factory`](Self::connection_factory), never both. The outer target profile defaults
/// to `terminal-surface-v1`.
pub struct OuterBridgeBuilder {
    file_drops: bool,
    authentication: Secret32,
    display: DisplayMetrics,
    control: Option<String>,
    realtime: Option<String>,
    bulk: Option<String>,
    factory: Option<Arc<dyn ConnectionFactory>>,
    target_profile: String,
    documents: super::document::DocumentRoute,
    actions: Option<std::sync::Weak<vivid_sdk::presenter::VirtualVivid>>,
    presentations: Option<std::sync::Weak<vivid_sdk::presenter::VirtualVivid>>,
}

impl OuterBridge {
    /// Starts configuring a bridge that authenticates to its outer presenter with `authentication`.
    ///
    /// `display` is the terminal geometry used until, and whenever, the outer presenter's target
    /// descriptor does not carry a complete one; a desktop target always uses it.
    #[must_use]
    pub fn builder(authentication: Secret32, display: DisplayMetrics) -> OuterBridgeBuilder {
        OuterBridgeBuilder {
            file_drops: false,
            authentication,
            display,
            control: None,
            realtime: None,
            bulk: None,
            factory: None,
            target_profile: registry::TERMINAL_SURFACE.into(),
            documents: super::document::DocumentRoute::Disabled,
            actions: None,
            presentations: None,
        }
    }
}

impl OuterBridgeBuilder {
    /// Connects the control lane to this native endpoint.
    ///
    /// Without [`bulk_endpoint`](Self::bulk_endpoint) the bulk lane uses this endpoint as well.
    #[must_use]
    pub fn control_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.control = Some(endpoint.into());
        self
    }

    /// Connects the realtime lane to this native endpoint instead of the bulk one.
    #[must_use]
    pub fn realtime_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.realtime = Some(endpoint.into());
        self
    }

    /// Connects the bulk lane to this native endpoint instead of the control one.
    #[must_use]
    pub fn bulk_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.bulk = Some(endpoint.into());
        self
    }

    /// Opens every outer connection through `factory` instead of native endpoints.
    ///
    /// Cancelling the bridge also cancels the factory.
    #[must_use]
    pub fn connection_factory(mut self, factory: Arc<dyn ConnectionFactory>) -> Self {
        self.factory = Some(factory);
        self
    }

    /// Selects the outer target profile: `terminal-surface-v1` or `desktop-surface-v1`.
    #[must_use]
    /// The outer target profile this bridge's session negotiated.
    pub fn target_profile(mut self, profile: impl Into<String>) -> Self {
        self.target_profile = profile.into();
        self
    }

    /// Opts into typed, owner-scoped document re-origination on terminal targets.
    ///
    /// Off by default. Build before inner producers authenticate; this also binds
    /// original presentation to downstream outcomes. Service host requests, drain ordinary input,
    /// then drain `take_overlay_document_input` and forward each opaque input to
    /// its original inner presenter. Install negotiated services with the SDK
    /// document-aware host-profile setter. Legacy mux clients cannot route this type and
    /// must leave this disabled. The outer native host must also negotiate the profile.
    #[must_use]
    pub fn overlay_document_editing(
        mut self,
        inner: &Arc<vivid_sdk::presenter::VirtualVivid>,
    ) -> Self {
        self.documents = super::document::DocumentRoute::Local(Arc::downgrade(inner));
        self.presentations = Some(Arc::downgrade(inner));
        self
    }

    /// Enables file-copy negotiation for a native route with an independent receiving presenter.
    #[must_use]
    pub fn external_file_drops(mut self) -> Self {
        self.file_drops = true;
        self
    }

    /// Negotiates document editing for a split-process presenter. The server must
    /// retain each original SDK target before sending its request, and validate
    /// attachment, publication and deadline when receiving the edit.
    #[must_use]
    pub fn external_overlay_document_editing(mut self) -> Self {
        self.documents = super::document::DocumentRoute::External;
        self
    }

    /// Forwards producer-requested window actions through its original terminating presenter.
    ///
    /// Off by default. Enable host relaying on `inner` before building; this
    /// attaches an exclusive SDK action route. Continue servicing bounded host
    /// requests and forward `take_overlay_routed_input` receipts immediately.
    /// Supports focus, raise, lower, center
    /// and close; center preserves the original pane viewport and placement offset.
    /// Legacy snapshot-only mux routes are unchanged.
    #[must_use]
    pub fn overlay_action_forwarding(
        mut self,
        inner: &Arc<vivid_sdk::presenter::VirtualVivid>,
    ) -> Self {
        self.actions = Some(Arc::downgrade(inner));
        self
    }

    /// Defers original scene publication until a matching physical display outcome.
    ///
    /// Attach before inner producers authenticate. Continue draining ordinary overlay
    /// input even when no user input arrives: it carries presentation outcomes too.
    /// This prevents an accepted but undisplayed source repaint from retiring the
    /// editor scene that still owns physical input. Legacy snapshot routes are unchanged.
    #[must_use]
    pub fn overlay_presentation_forwarding(
        mut self,
        inner: &Arc<vivid_sdk::presenter::VirtualVivid>,
    ) -> Self {
        self.presentations = Some(Arc::downgrade(inner));
        self
    }

    /// Connects the outer producer session and returns the bridge driving it.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] when neither or both of a control endpoint and a
    /// connection factory were given, when a realtime or bulk endpoint was given without a control
    /// endpoint, or when the target profile is not a supported outer target. Connection and
    /// authentication failures, and an outer target descriptor that carries no usable terminal
    /// geometry when `display` has none either, are returned as the outer session reports them.
    pub fn build(self) -> io::Result<OuterBridge> {
        if (!matches!(self.documents, super::document::DocumentRoute::Disabled)
            || self.actions.is_some()
            || self.presentations.is_some())
            && self.target_profile != registry::TERMINAL_SURFACE
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "window-action and document relays require a terminal overlay target",
            ));
        }
        let document_presenter = match &self.documents {
            super::document::DocumentRoute::Local(inner) => Some(inner),
            _ => None,
        };
        let origins: Vec<_> = [
            document_presenter,
            self.actions.as_ref(),
            self.presentations.as_ref(),
        ]
        .into_iter()
        .flatten()
        .collect();
        if origins
            .windows(2)
            .any(|pair| !std::sync::Weak::ptr_eq(pair[0], pair[1]))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "bound host services require the same original presenter",
            ));
        }
        let route = match (self.control, self.factory) {
            (Some(control), None) => Route::Native {
                control,
                realtime: self.realtime,
                bulk: self.bulk,
            },
            (None, Some(factory)) if self.realtime.is_none() && self.bulk.is_none() => {
                Route::Factory(factory)
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "an outer bridge needs exactly one of a control endpoint and a connection \
                     factory, and realtime or bulk endpoints only with a control endpoint",
                ));
            }
        };
        let session = route.connect(
            &self.authentication,
            &self.target_profile,
            !matches!(self.documents, super::document::DocumentRoute::Disabled),
            self.file_drops,
        )?;
        let mut bridge =
            OuterBridge::from_session(session, self.authentication, route, self.display)?;
        bridge.file_drops.enabled = self.file_drops;
        bridge.document_route = self.documents;
        if let Some(inner) = self.actions {
            if !bridge
                .overlay_host_profiles()
                .iter()
                .any(|profile| profile == registry::OVERLAY_INPUT)
            {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "window-action relay requires outer overlay input",
                ));
            }
            let actions = inner
                .upgrade()
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::NotFound, "original action presenter is gone")
                })?
                .attach_overlay_action_relay()?;
            bridge.cancellation.install_actions(&actions);
            bridge.action_relay = Some(actions);
        }
        if let Some(inner) = self.presentations {
            if !bridge
                .overlay_host_profiles()
                .iter()
                .any(|profile| profile == registry::OVERLAY_INPUT)
            {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "presentation relay requires outer overlay input",
                ));
            }
            let route = Arc::new(
                inner
                    .upgrade()
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::NotFound,
                            "original presentation presenter is gone",
                        )
                    })?
                    .attach_overlay_presentation_relay()?,
            );
            *bridge
                .cancellation
                .presentations
                .lock()
                .map_err(|_poison| {
                    io::Error::other("presentation cancellation mutex poisoned")
                })? = Some(route.cancel_handle());
            bridge.presentation_relay = Some(route);
        }
        Ok(bridge)
    }
}

impl std::fmt::Debug for OuterBridgeBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OuterBridgeBuilder")
            .field("authentication", &self.authentication)
            .field("display", &self.display)
            .field("control", &self.control)
            .field("realtime", &self.realtime)
            .field("bulk", &self.bulk)
            .field("factory", &self.factory.is_some())
            .field("file_drops", &self.file_drops)
            .field("target_profile", &self.target_profile)
            .field(
                "documents",
                &!matches!(self.documents, super::document::DocumentRoute::Disabled),
            )
            .field("actions", &self.actions.is_some())
            .field("presentations", &self.presentations.is_some())
            .finish()
    }
}
