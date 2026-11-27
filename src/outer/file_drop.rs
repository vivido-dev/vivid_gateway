//! Re-originate a physical file offer for its captured original receiver.

// Rust guideline compliant 2026-10-07

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use vivid_protocol::file_drop::{
    self, AcceptFileDrop, AdvanceFileTransfer, CancelFileDrop, FileDropBinding,
    FileDropDestination, FileDropGrant, FileDropOffer, FileDropTuple, FileResult, FileResultCode,
    QueryFileDrop,
};
use vivid_protocol::revision::{FileTransferGeneration, SurfaceGeneration};
use vivid_sdk::presenter::{BridgeFileDropBinding, BridgeSurfaceKey};
use vivid_sdk::{
    FileDropBindingGuard, FileDropReceiver, IncomingFileTransfer, IncomingFileTransferEvent,
    IncomingFileTransferRequest, RequestMetadata,
};

use super::OuterBridge;

/// Each worker retains at most one validated file. No owner can occupy two worker slots.
const FILE_LIMIT: u64 = 1 << 20;
const WORKERS: usize = 4;
const RECORD_BODY: u32 = 64 * 1024;
/// Bounds the life of a stalled authenticated source or awaiting inner result.
const LIFETIME: Duration = Duration::from_secs(60);

/// Events for the original split-process presenter. IDs are local to this bridge instance.
pub enum ExternalFileDropEvent {
    /// Reserve the captured destination before waiting on the physical file lane.
    Started {
        /// Correlation retained through verification and completion.
        id: u64,
        /// Exact original binding captured when the physical offer arrived.
        binding: BridgeFileDropBinding,
        /// Inert basename in that offer.
        suggested_name: String,
        /// Validated bounded length.
        length: u64,
    },
    /// Create one independent offer on exactly this authenticated inner binding.
    Offer {
        /// Correlation for the retained physical transfer.
        id: u64,
        /// Original receiver captured at admission.
        binding: BridgeFileDropBinding,
        /// Validated inert basename from the authenticated offer.
        suggested_name: String,
        /// Length- and SHA-256-verified contents, bounded to one MiB.
        bytes: Vec<u8>,
    },
    /// Retire a previously handed-off offer for this correlation.
    Cancel {
        /// Retired correlation.
        id: u64,
    },
}

impl std::fmt::Debug for ExternalFileDropEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Started { id, length, .. } => f
                .debug_struct("Started")
                .field("id", id)
                .field("length", length)
                .finish_non_exhaustive(),
            Self::Offer { id, bytes, .. } => f
                .debug_struct("Offer")
                .field("id", id)
                .field("length", &bytes.len())
                .finish_non_exhaustive(),
            Self::Cancel { id } => f.debug_struct("Cancel").field("id", id).finish(),
        }
    }
}

type Close = Arc<dyn Fn() -> io::Result<()> + Send + Sync>;
type Outcome = (FileResultCode, String);

#[derive(Default)]
struct Cancellation {
    stopped: AtomicBool,
    bulk: Mutex<Option<Close>>,
}

impl Cancellation {
    fn check(&self) -> io::Result<()> {
        if self.stopped.load(Ordering::Acquire) {
            Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "file relay retired",
            ))
        } else {
            Ok(())
        }
    }
    fn install(&self, channel: &IncomingFileTransfer) -> io::Result<()> {
        let mut bulk = self
            .bulk
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.check()?;
        *bulk = Some(channel.close_handle());
        Ok(())
    }
    fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        if let Some(close) = self
            .bulk
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            let _ = close();
        }
    }
}

struct Worker {
    origin: BridgeFileDropBinding,
    outer: FileDropTuple,
    cancel: Arc<Cancellation>,
    ready: mpsc::Receiver<Vec<u8>>,
    result: Option<mpsc::SyncSender<Outcome>>,
    name: String,
    length: u64,
    expires: Instant,
    started: bool,
    cancel_sent: bool,
    handed_off: bool,
    join: thread::JoinHandle<()>,
}
impl Worker {
    fn retire(&mut self) {
        self.cancel.stop();
        self.result.take();
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.retire();
    }
}

#[derive(Default)]
struct Slot {
    guard: FileDropBindingGuard,
    pending_withdrawal: Option<FileDropBinding>,
    origin: Option<BridgeFileDropBinding>,
}

#[derive(Default)]
pub(super) struct RouteState {
    pub(super) enabled: bool,
    slots: HashMap<(u64, u64), Slot>,
    workers: HashMap<u64, Worker>,
    next: u64,
    refusals: Option<mpsc::SyncSender<(FileDropReceiver, FileDropTuple)>>,
}

impl RouteState {
    // A saturated origin cannot hold up session events while the presenter acknowledges
    // cancellation. Once the small refusal queue fills, its own finite offer deadline applies.
    fn refuse(&mut self, receiver: FileDropReceiver, tuple: FileDropTuple) {
        if self.refusals.is_none() {
            let (send, receive) = mpsc::sync_channel::<(FileDropReceiver, FileDropTuple)>(WORKERS);
            if thread::Builder::new()
                .name("vivid-file-refusals".into())
                .spawn(move || {
                    for (session, binding) in receive {
                        let _ = session.cancel_file_drop(
                            CancelFileDrop { binding, reason: 1 },
                            &RequestMetadata::default(),
                        );
                    }
                })
                .is_ok()
            {
                self.refusals = Some(send);
            }
        }
        if let Some(refusals) = &self.refusals {
            let _ = refusals.try_send((receiver, tuple));
        }
    }

    pub(super) fn retire_session(&mut self) {
        self.slots.clear();
        for worker in self.workers.values_mut() {
            worker.retire();
        }
    }

    pub(super) fn cancel_tuple(&mut self, tuple: FileDropTuple) {
        for worker in self.workers.values_mut().filter(|w| w.outer == tuple) {
            worker.retire();
        }
    }
}

impl OuterBridge {
    /// Whether this opted-in physical session can accept relayed files.
    #[must_use]
    pub fn file_drop_capable(&self) -> bool {
        self.file_drops.enabled
            && self
                .session
                .supports(vivid_protocol::registry::FILE_DROP_WITHDRAW)
            && !self
                .session
                .supports(vivid_protocol::registry::FILE_DROP_PATH)
    }

    /// Publishes current original bindings. A target-wide offer addresses the focused pane.
    ///
    /// Pass all live bindings, including those on unfocused panes. An already accepted
    /// transfer keeps its original owner through a focus change.
    ///
    /// # Errors
    /// Returns failed or mismatched physical grants.
    pub fn sync_file_drop_bindings(
        &mut self,
        bindings: &[BridgeFileDropBinding],
        focused_pane: Option<u64>,
    ) -> io::Result<()> {
        if !self.file_drop_capable() {
            return Ok(());
        }
        let physical: HashMap<_, _> = self
            .surfaces
            .values()
            .map(|s| ((s.context_id(), s.id()), s.generation()))
            .collect();
        // The physical presenter already retired destroyed surfaces and their bindings.
        // Sending a disable to a destroyed object would disable unrelated file routes on error.
        self.file_drops
            .slots
            .retain(|key, _| key.1 == 0 || physical.contains_key(key));
        for worker in self.file_drops.workers.values_mut() {
            let tuple = worker.outer;
            if (!worker.handed_off && !bindings.contains(&worker.origin))
                || (tuple.surface_id != 0
                    && physical.get(&(tuple.context_id, tuple.surface_id))
                        != Some(&tuple.surface_generation))
            {
                worker.retire();
            }
        }
        let root = self.session.info().root_context_id;
        // Ambiguous inner candidates must not be resolved by enumeration order.
        let mut desired = HashMap::new();
        for binding in bindings {
            let (key, generation) = if binding.surface == 0 {
                if Some(binding.pane) != focused_pane {
                    continue;
                }
                ((root, 0), SurfaceGeneration::ZERO)
            } else {
                let key = BridgeSurfaceKey {
                    producer: binding.producer,
                    context: binding.context,
                    surface: binding.surface,
                };
                let Some(surface) = self.surfaces.get(&key) else {
                    continue;
                };
                ((surface.context_id(), surface.id()), surface.generation())
            };
            desired
                .entry(key)
                .and_modify(|entry| *entry = None)
                .or_insert(Some((binding, generation)));
        }
        let receiver = self.session.file_drop_receiver();
        for (key, slot) in &mut self.file_drops.slots {
            if slot.origin.is_some() && desired.get(key).is_none_or(Option::is_none) {
                slot.pending_withdrawal = Some(slot.guard.withdraw()?);
                slot.origin = None;
            }
            // A lost reply can be retried with the same operation and epoch.
            if let Some(request) = &slot.pending_withdrawal {
                let grant =
                    receiver.withdraw_file_drop_binding(request, &RequestMetadata::default())?;
                slot.guard.handle_bound(grant)?;
                slot.pending_withdrawal = None;
            }
        }
        for ((context, surface), entry) in desired {
            let Some((origin, generation)) = entry else {
                continue;
            };
            let slot = self.file_drops.slots.entry((context, surface)).or_default();
            if slot.origin.as_ref() == Some(origin)
                && slot
                    .guard
                    .grant()
                    .is_none_or(|g| g.surface_generation == generation)
            {
                continue;
            }
            slot.origin = None;
            let binding = slot.guard.enable(
                context,
                surface,
                generation,
                FileDropDestination::try_from(origin.destination)?,
                FILE_LIMIT.min(origin.maximum_file_bytes),
                WORKERS as u64,
                WORKERS as u64,
                RECORD_BODY,
                file_drop::DEFAULT_FILE_DROP_ACCEPTANCE_US,
                file_drop::DEFAULT_FILE_TRANSFER_IDLE_US,
            )?;
            let grant = receiver.set_file_drop_binding(&binding, &RequestMetadata::default())?;
            slot.guard.handle_bound(grant)?;
            slot.origin = Some(origin.clone());
        }
        Ok(())
    }

    pub(super) fn receive_file_offer(&mut self, offer: FileDropOffer) {
        let tuple = offer.binding;
        if !self.file_drop_capable() {
            return;
        }
        if self
            .file_drops
            .workers
            .values()
            .any(|w| w.outer == tuple && !w.cancel.stopped.load(Ordering::Acquire))
        {
            return;
        }
        let Some((origin, grant)) = self
            .file_drops
            .slots
            .get(&(tuple.context_id, tuple.surface_id))
            .and_then(|slot| Some((slot.origin.as_ref()?, slot.guard.grant()?)))
            .filter(|(_, g)| {
                matches_grant(tuple, *g)
                    && offer.declared_length <= g.maximum_file_bytes.min(FILE_LIMIT)
            })
        else {
            self.file_drops
                .refuse(self.session.file_drop_receiver(), tuple);
            return;
        };
        let receiver = self.session.file_drop_receiver();
        if self.file_drops.workers.len() >= WORKERS
            || self
                .file_drops
                .workers
                .values()
                .any(|w| w.origin.producer == origin.producer && w.origin.pane == origin.pane)
        {
            self.file_drops.refuse(receiver, tuple);
            return;
        }
        let Some(id) = self.file_drops.next.checked_add(1) else {
            return;
        };
        self.file_drops.next = id;
        let (ready_tx, ready) = mpsc::sync_channel(1);
        let (result, result_rx) = mpsc::sync_channel(1);
        let cancel = Arc::<Cancellation>::default();
        let task_cancel = Arc::clone(&cancel);
        let name = offer.suggested_name.clone();
        let length = offer.declared_length;
        let origin = origin.clone();
        let Ok(join) = thread::Builder::new()
            .name("vivid-file-relay".into())
            .spawn(move || {
                if relay(
                    &receiver,
                    &offer,
                    id,
                    grant,
                    &task_cancel,
                    &ready_tx,
                    &result_rx,
                )
                .is_err()
                {
                    let _ = receiver.cancel_file_drop(
                        CancelFileDrop {
                            binding: tuple,
                            reason: 1,
                        },
                        &RequestMetadata::default(),
                    );
                }
            })
        else {
            return;
        };
        self.file_drops.workers.insert(
            id,
            Worker {
                origin,
                outer: tuple,
                cancel,
                ready,
                result: Some(result),
                name,
                length,
                expires: Instant::now() + LIFETIME,
                started: false,
                cancel_sent: false,
                handed_off: false,
                join,
            },
        );
    }

    /// Drains verified offers and cancellations without waiting for file I/O.
    pub fn take_file_drop_events(&mut self) -> Vec<ExternalFileDropEvent> {
        let mut events = Vec::new();
        self.file_drops.workers.retain(|&id, w| {
            if Instant::now() >= w.expires {
                w.retire();
            }
            let done = w.join.is_finished();
            let live = w.cancel.check().is_ok();
            if !w.started && live && !done {
                w.started = true;
                events.push(ExternalFileDropEvent::Started {
                    id,
                    binding: w.origin.clone(),
                    suggested_name: w.name.clone(),
                    length: w.length,
                });
            }
            if w.started
                && live
                && !w.handed_off
                && let Ok(bytes) = w.ready.try_recv()
            {
                w.handed_off = true;
                events.push(ExternalFileDropEvent::Offer {
                    id,
                    binding: w.origin.clone(),
                    suggested_name: w.name.clone(),
                    bytes,
                });
            }
            if w.started && !w.cancel_sent && (!live || (done && w.result.is_some())) {
                w.cancel_sent = true;
                events.push(ExternalFileDropEvent::Cancel { id });
            }
            !done
        });
        events
    }

    /// Returns the original receiver's terminal status to its physical source.
    ///
    /// # Errors
    /// Returns an error for stale correlations, duplicate results or an invalid basename.
    pub fn finish_file_drop(
        &mut self,
        id: u64,
        code: FileResultCode,
        basename: String,
    ) -> io::Result<()> {
        if successful(code) {
            file_drop::validate_suggested_name(&basename)?;
        } else if !basename.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "failure carried a committed filename",
            ));
        }
        let w = self
            .file_drops
            .workers
            .get_mut(&id)
            .filter(|w| w.started && w.cancel.check().is_ok())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "file offer is no longer active")
            })?;
        if !w.handed_off {
            if successful(code) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "file bytes have not been verified",
                ));
            }
            w.retire();
            return Ok(());
        }
        let result = w.result.take().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "file outcome already supplied",
            )
        })?;
        result
            .try_send((code, basename))
            .map_err(|_closed| io::Error::new(io::ErrorKind::BrokenPipe, "file receiver retired"))
    }
}

fn matches_grant(tuple: FileDropTuple, g: FileDropGrant) -> bool {
    tuple.producer_epoch == g.producer_epoch
        && tuple.grant_generation == g.grant_generation
        && tuple.context_id == g.context_id
        && tuple.surface_id == g.surface_id
        && tuple.surface_generation == g.surface_generation
}

fn successful(code: FileResultCode) -> bool {
    matches!(
        code,
        FileResultCode::Committed | FileResultCode::AlreadyCommitted
    )
}

/// The bytes stay here until `FILE_FINISH` passes authentication, ordering, length and hash checks.
/// After handoff, retain only the digest and outcome for an exact post-commit replay.
#[derive(Default)]
struct Spool {
    bytes: Vec<u8>,
    digest: Option<[u8; 32]>,
    outcome: Option<Outcome>,
}

fn relay(
    receiver: &FileDropReceiver,
    offer: &FileDropOffer,
    id: u64,
    grant: FileDropGrant,
    cancel: &Cancellation,
    ready: &mpsc::SyncSender<Vec<u8>>,
    result: &mpsc::Receiver<Outcome>,
) -> io::Result<()> {
    let deadline = Instant::now() + LIFETIME;
    let binding = offer.binding;
    let meta = RequestMetadata::default();
    let mut request = IncomingFileTransferRequest {
        context_id: binding.context_id,
        surface_id: binding.surface_id,
        producer_epoch: binding.producer_epoch,
        grant_generation: binding.grant_generation,
        surface_generation: binding.surface_generation,
        drop_id: binding.drop_id,
        transfer_id: id,
        transfer_generation: FileTransferGeneration::ONE,
        resume_offset: 0,
        declared_length: offer.declared_length,
        maximum_record_body: grant.maximum_record_body.min(RECORD_BODY),
        maximum_body_bytes: 0,
        maximum_records: 0,
    };
    receiver.confirm_file_drop_acceptance(
        AcceptFileDrop {
            binding,
            transfer_id: id,
            transfer_generation: request.transfer_generation,
            maximum_record_body: request.maximum_record_body,
            initial_maximum_body_bytes: 0,
            initial_maximum_records: 0,
        },
        &meta,
        Duration::from_secs(2),
    )?;
    let mut spool = Spool::default();
    let length =
        usize::try_from(offer.declared_length.min(FILE_LIMIT)).map_err(io::Error::other)?;
    spool
        .bytes
        .try_reserve_exact(length)
        .map_err(io::Error::other)?;
    // Four physical generations bound replay even on repeated transport failures.
    for attempt in 0..4 {
        cancel.check()?;
        if Instant::now() >= deadline {
            break;
        }
        if attempt != 0 && reconcile(receiver, &mut request, &spool)? {
            return Ok(());
        }
        let run = (|| {
            let mut channel = receiver.open_incoming_file_transfer(request)?;
            cancel.install(&channel)?;
            channel.set_read_deadline(Some(
                deadline
                    .saturating_duration_since(Instant::now())
                    .max(Duration::from_millis(1)),
            ))?;
            let hash_matches = receive_generation(&mut channel, &mut spool, cancel, deadline)?;
            if !hash_matches
                && spool
                    .outcome
                    .as_ref()
                    .is_some_and(|(code, _)| successful(*code))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "committed replay changed its digest",
                ));
            }
            if !hash_matches {
                spool.outcome = Some((FileResultCode::HashMismatch, String::new()));
            } else if spool.outcome.is_none() {
                ready
                    .try_send(std::mem::take(&mut spool.bytes))
                    .map_err(|_closed| {
                        io::Error::new(io::ErrorKind::NotFound, "inner route unavailable")
                    })?;
                spool.outcome = Some(
                    result
                        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                        .map_err(|_closed| {
                            io::Error::new(io::ErrorKind::NotFound, "inner result unavailable")
                        })?,
                );
            }
            let (code, basename) = spool
                .outcome
                .as_ref()
                .expect("outcome assigned before sending");
            let result = FileResult {
                transfer_id: id,
                transfer_generation: request.transfer_generation,
                result: if request.resume_offset == request.declared_length
                    && attempt != 0
                    && successful(*code)
                {
                    FileResultCode::AlreadyCommitted
                } else {
                    *code
                },
                committed_length: if successful(*code) {
                    request.declared_length
                } else {
                    0
                },
                final_name: basename.clone(),
                committed_path: None,
            };
            channel.send_result(&result)
        })();
        if let Err(e) = run {
            if !matches!(
                e.kind(),
                io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::TimedOut
                    | io::ErrorKind::WouldBlock
            ) {
                return Err(e);
            }
        } else {
            // The result and its control-side status race on independent connections.
            for _ in 0..8 {
                cancel.check()?;
                let status = receiver.query_file_drop(
                    QueryFileDrop {
                        drop_id: request.drop_id,
                    },
                    &meta,
                )?;
                if terminal(&status, &request, &spool)? {
                    return Ok(());
                }
                thread::sleep(Duration::from_millis(10));
            }
        }
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        "file transfer retry limit reached",
    ))
}

fn receive_generation(
    channel: &mut IncomingFileTransfer,
    spool: &mut Spool,
    cancel: &Cancellation,
    deadline: Instant,
) -> io::Result<bool> {
    let request = channel.request();
    let mut body = u64::from(request.maximum_record_body);
    let mut records = 1_u64;
    // Open at zero credit, raising one record only while this worker owns a bounded spool.
    if request.resume_offset != request.declared_length {
        channel.grant(body, records)?;
    }
    loop {
        cancel.check()?;
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "file transfer expired",
            ));
        }
        match channel.read_event()? {
            IncomingFileTransferEvent::Data { bytes, offset } => {
                if spool.digest.is_some()
                    || offset != spool.bytes.len() as u64
                    || offset
                        .checked_add(bytes.len() as u64)
                        .is_none_or(|end| end > request.declared_length.min(FILE_LIMIT))
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid relay spool offset",
                    ));
                }
                spool.bytes.extend_from_slice(&bytes);
                if channel.next_offset() != request.declared_length {
                    body = body
                        .checked_add(u64::from(request.maximum_record_body))
                        .ok_or_else(|| io::Error::other("file credit exhausted"))?;
                    records = records
                        .checked_add(1)
                        .ok_or_else(|| io::Error::other("file record budget exhausted"))?;
                    channel.grant(body, records)?;
                }
            }
            IncomingFileTransferEvent::Finished(end) => {
                let actual = *spool
                    .digest
                    .get_or_insert_with(|| Sha256::digest(&spool.bytes).into());
                return Ok(end.sha256 == actual);
            }
            IncomingFileTransferEvent::Aborted(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "outer file source aborted",
                ));
            }
        }
    }
}

fn terminal(
    status: &file_drop::FileDropStatus,
    request: &IncomingFileTransferRequest,
    spool: &Spool,
) -> io::Result<bool> {
    if status.drop_id != request.drop_id || status.transfer_id != request.transfer_id {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "different transfer in file status",
        ));
    }
    let Some(code) = status.result else {
        return Ok(false);
    };
    if status.generation != request.transfer_generation {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "file outcome names another generation",
        ));
    }
    if let Some((expected, basename)) = &spool.outcome
        && status.final_name == *basename
        && ((successful(code)
            && successful(*expected)
            && status.committed_offset == request.declared_length)
            || code == *expected && !successful(code))
    {
        return Ok(true);
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "different outcome in file status",
    ))
}

fn reconcile(
    receiver: &FileDropReceiver,
    request: &mut IncomingFileTransferRequest,
    spool: &Spool,
) -> io::Result<bool> {
    let meta = RequestMetadata::default();
    let status = receiver.query_file_drop(
        QueryFileDrop {
            drop_id: request.drop_id,
        },
        &meta,
    )?;
    if terminal(&status, request, spool)? {
        return Ok(true);
    }
    let next = request.transfer_generation.advance()?;
    let offset = if spool.digest.is_some() {
        request.declared_length
    } else {
        spool.bytes.len() as u64
    };
    if status.generation == request.transfer_generation {
        let advance = receiver.advance_file_transfer(
            AdvanceFileTransfer {
                context_id: request.context_id,
                surface_id: request.surface_id,
                drop_id: request.drop_id,
                transfer_id: request.transfer_id,
                expected_generation: request.transfer_generation,
                new_generation: next,
                committed_offset: offset,
                maximum_body_bytes: 0,
                maximum_records: 0,
            },
            &meta,
        )?;
        if advance.generation != next
            || advance.committed_offset != offset
            || advance.transfer_id != request.transfer_id
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "file generation advance mismatch",
            ));
        }
    } else if status.generation != next || status.committed_offset != offset {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "stale physical file generation",
        ));
    }
    request.transfer_generation = next;
    request.resume_offset = offset;
    Ok(false)
}
