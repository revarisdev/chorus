use super::codec::{ChunkCodec, Unresolved, UnresolvedBlocks, actor_key, chunk_keys, chunk_position, decode_stored_actor, digp_key, is_chunk_key, player_key, unreadable_chunk_key};
use super::level_data::{LevelData, read_level_data, write_level_data};
use super::{EntitiesResult, EpochPressure, HoldState, LoadResult, PlayerRead, StorageError, StorageResult, StoredActors, WriteFailure, database_error, read_error};
use crate::chunk::Chunk;
use crate::dimension_definition::DimensionDefinition;
use crate::dimension_type::DimensionType;
use bevy_leveldb::{BatchOp, Drive, JobRunner, Lending, LevelDb, Property, ReadOptions, Ticket, TicketValue, WriteBatch, WriteOptions};
use bevy_tasks::{AsyncComputeTaskPool, IoTaskPool};
use crossbeam_channel::{Receiver, Sender};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};
use tracing::{error, info};

const BLOCKING_SLICE: Duration = Duration::from_millis(5);
const BLOCKING_POLL: Duration = Duration::from_micros(200);
const RECOVERY_INTERVAL: Duration = Duration::from_secs(10);
const FAILURE_REPORT_INTERVAL: Duration = Duration::from_secs(60);
const RECOVERY_SPACE: usize = 8 * 1024 * 1024;

pub(super) enum Request {
    Load {
        dimension: DimensionType,
        definition: DimensionDefinition,
        x: i32,
        z: i32,
        reply: Sender<LoadResult>,
    },
    Write(WriteBatch),
    CommitEpoch(Sender<StorageResult<()>>),
    Player {
        uuid: String,
        reply: Sender<PlayerRead>,
    },
    Entities {
        dimension: DimensionType,
        x: i32,
        z: i32,
        reply: Sender<EntitiesResult>,
    },
    BackupPlayer {
        key: Vec<u8>,
        bytes: Vec<u8>,
    },
    LevelData(Box<LevelData>),
}

type Values = Vec<Option<Vec<u8>>>;

struct Read {
    keys: Vec<Vec<u8>>,
    ticket: Ticket<Values>,
    held: Vec<(usize, Option<Vec<u8>>)>,
    db_revision: u64,
}

struct EpochCompletion {
    reply: Sender<StorageResult<()>>,
    metadata: Option<LevelData>,
}

struct Write {
    ticket: Ticket<()>,
    batch: WriteBatch,
    epoch: Option<EpochCompletion>,
}

pub(super) type Reopen = Box<dyn Fn() -> StorageResult<LevelDb> + Send + Sync>;

enum Recovery {
    Waiting,
    Closed,
    Opening(Ticket<Option<String>>),
    Writing,
}

struct Failure {
    error: String,
    recovery: Recovery,
    next_try: Instant,
    reported: Instant,
}

struct PlayerBackup {
    read: Read,
    key: Vec<u8>,
    bytes: Vec<u8>,
}

enum EntityStage {
    Ids(Read),
    Actors(Read),
    /// The normal path remains one batched read. Only a failed read needs this
    /// bounded salvage pass, so one damaged table does not hide healthy actors.
    Salvage { offset: usize, reads: Vec<Read>, actors: StoredActors },
}

const ACTOR_SALVAGE_WINDOW: usize = 16;

impl EntityStage {
    fn reads_mut(&mut self) -> &mut [Read] {
        match self {
            Self::Ids(read) | Self::Actors(read) => std::slice::from_mut(read),
            Self::Salvage { reads, .. } => reads,
        }
    }
}

struct EntityLoad {
    stage: EntityStage,
    ids: Vec<i64>,
    revision: u64,
    dimension: DimensionType,
    x: i32,
    z: i32,
    reply: Sender<EntitiesResult>,
}

struct UnreadableChunk {
    dimension: DimensionType,
    x: i32,
    z: i32,
    error: String,
    records: Vec<(Vec<u8>, Vec<u8>)>,
    lost: usize,
}

struct Decode {
    load: Load,
    values: Values,
}

impl Decode {
    fn run(self, codec: &ChunkCodec, unreadable: &Sender<UnreadableChunk>) {
        let Load {
            read,
            dimension,
            definition,
            x,
            z,
            reply,
        } = self.load;
        let result = codec.decode_chunk(definition, x, z, &self.values);
        if let Err(err) = &result {
            // Sent before the reply, so it is kept before the chunk can be generated and saved anew.
            let _ = unreadable.send(UnreadableChunk::new(dimension, x, z, err, read.keys, self.values));
        }
        let _ = reply.send((x, z, result));
    }
}

impl UnreadableChunk {
    fn new(dimension: DimensionType, x: i32, z: i32, error: &StorageError, keys: Vec<Vec<u8>>, values: Values) -> Self {
        Self {
            dimension,
            x,
            z,
            error: error.to_string(),
            records: keys.into_iter().zip(values).filter_map(|(key, value)| Some((key, value?))).collect(),
            lost: 0,
        }
    }
}

/// Reads the records of a damaged chunk one by one, to keep those that are still readable.
struct Salvage {
    load: Load,
    error: StorageError,
    reads: Vec<Read>,
    records: Vec<(Vec<u8>, Vec<u8>)>,
    lost: usize,
}

struct Load {
    read: Read,
    dimension: DimensionType,
    definition: DimensionDefinition,
    x: i32,
    z: i32,
    reply: Sender<LoadResult>,
}

enum Hold {
    Released,
    Settling { idle: Ticket<()>, failed: bool },
    Draining { failed: bool },
    Settled { failed: bool },
}

enum Compaction {
    Idle,
    Deferred,
    Running(Ticket<()>, Instant),
}

#[derive(Default)]
struct Overlay(HashMap<Vec<u8>, Option<Vec<u8>>>);

impl Overlay {
    fn apply(&mut self, batch: &WriteBatch) {
        self.apply_counted(batch);
    }

    fn apply_counted(&mut self, batch: &WriteBatch) -> (usize, usize) {
        let (mut removed, mut added) = (0, 0);
        for op in batch.iter() {
            let (key, value) = match op {
                BatchOp::Put { key, value } => (key, Some(value.to_vec())),
                BatchOp::Delete { key } => (key, None),
            };
            added += key.len() + value.as_ref().map_or(0, Vec::len);
            if let Some(old) = self.0.insert(key.to_vec(), value) {
                removed += key.len() + old.as_ref().map_or(0, Vec::len);
            }
        }
        (removed, added)
    }

    fn take_batch(&mut self) -> WriteBatch {
        let mut batch = WriteBatch::new();
        for (key, value) in std::mem::take(&mut self.0) {
            match value {
                Some(value) => batch.put(key, value),
                None => batch.delete(key),
            }
        }
        batch
    }
}

struct Store {
    db: LevelDb,
    /// Direct held writes or complete submitted epochs retained for recovery.
    overlay: Overlay,
    /// Gameplay data not yet included in a complete checkpoint. Never replayed
    /// by database retry, memtable flush, compaction, hold or close.
    staged: Overlay,
    gameplay: bool,
    db_revision: u64,
    logical_revision: u64,
}

impl Store {
    fn held(&self, keys: &[Vec<u8>]) -> Vec<(usize, Option<Vec<u8>>)> {
        if self.overlay.0.is_empty() && self.staged.0.is_empty() {
            return Vec::new();
        }
        keys.iter().enumerate().filter_map(|(index, key)| {
            // A staged deletion must override a prior committed/retry value.
            Some((index, self.staged.0.get(key).or_else(|| self.overlay.0.get(key))?.clone()))
        }).collect()
    }

    fn request(&mut self, keys: &[Vec<u8>]) -> Ticket<Values> {
        self.db.get_many_with(keys, ReadOptions::default().wait_for_pending_writes(true))
    }

    fn read(&mut self, keys: Vec<Vec<u8>>) -> Read {
        Read {
            held: self.held(&keys),
            ticket: self.request(&keys),
            keys,
            db_revision: self.db_revision,
        }
    }

    fn stage_changed(&mut self) {
        if self.gameplay {
            self.logical_revision = self.logical_revision.wrapping_add(1);
        }
    }

    fn db_view_changed(&mut self) {
        if self.gameplay {
            self.db_revision = self.db_revision.wrapping_add(1);
            self.stage_changed();
        }
    }

    /// Standalone direct reads preserve the prior retry-overlay semantics.
    /// Gameplay reads use only the overlay captured at the ordered request.
    fn patch(&self, held: Vec<(usize, Option<Vec<u8>>)>, keys: &[Vec<u8>], mut values: Values) -> Values {
        let later = if self.gameplay { Vec::new() } else { self.held(keys) };
        for (index, value) in held.into_iter().chain(later) {
            values[index] = value;
        }
        values
    }

    fn take(&mut self, read: &mut Read) -> Option<StorageResult<Values>> {
        let result = self.db.take(&mut read.ticket)?;
        if self.gameplay && read.db_revision != self.db_revision {
            // A newer submitted/failed/recovered DB batch may have been
            // applied after the original multiget was queued. Do not pair
            // its old DB response with later staged values.
            *read = self.read(std::mem::take(&mut read.keys));
            return None;
        }
        Some(result.map(|values| self.patch(std::mem::take(&mut read.held), &read.keys, values)).map_err(read_error))
    }
}

pub(super) struct Driver {
    store: Store,
    path: PathBuf,
    folder: Option<PathBuf>,
    reopen: Reopen,
    failure: Option<Failure>,
    closing: bool,
    held_level_data: Option<LevelData>,
    staged_level_data: Option<LevelData>,
    retry_level_data: Option<LevelData>,
    metadata_error: Option<String>,
    gameplay: Option<Arc<EpochPressure>>,
    codec: Arc<ChunkCodec>,
    queued_writes: Arc<AtomicUsize>,
    requests: Receiver<Request>,
    loads: Vec<Load>,
    decodes: VecDeque<Decode>,
    salvages: Vec<Salvage>,
    unreadable: (Sender<UnreadableChunk>, Receiver<UnreadableChunk>),
    kept: HashSet<(DimensionType, i32, i32)>,
    players: Vec<(Read, Sender<PlayerRead>)>,
    entities: Vec<EntityLoad>,
    backups: Vec<PlayerBackup>,
    writes: VecDeque<Write>,
    compaction: Compaction,
    flush: Option<Ticket<()>>,
    hold: Hold,
    reports: Receiver<Unresolved>,
    pub(super) unresolved: UnresolvedBlocks,
}

fn compute_pool() -> Option<&'static AsyncComputeTaskPool> {
    AsyncComputeTaskPool::try_get().filter(|pool| pool.thread_num() > 0)
}

fn lending_pools() -> Option<(&'static AsyncComputeTaskPool, &'static IoTaskPool)> {
    let io = IoTaskPool::try_get().filter(|pool| pool.thread_num() > 0)?;
    Some((compute_pool()?, io))
}

async fn step_job(mut runner: JobRunner) {
    while runner.step() {
        bevy_tasks::futures_lite::future::yield_now().await;
    }
}

fn first(values: Values) -> Option<Vec<u8>> {
    values.into_iter().next().flatten()
}

fn actor_ids(list: &[u8]) -> StorageResult<Vec<i64>> {
    let (ids, tail) = list.as_chunks::<8>();
    if !tail.is_empty() {
        return Err(StorageError::Malformed("actor ID list"));
    }
    Ok(ids.iter().map(|id| i64::from_le_bytes(*id)).collect())
}

fn actor_keys(ids: &[i64]) -> Vec<Vec<u8>> {
    ids.iter().map(|id| actor_key(&id.to_le_bytes())).collect()
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.keep_unreadable_chunks();
        while let Ok(request) = self.requests.try_recv() {
            match request {
                Request::Write(batch) => self.accept_write(batch),
                Request::CommitEpoch(reply) => self.commit_epoch(reply),
                Request::LevelData(data) => self.save_level_data(&data),
                _ => {}
            }
        }
        self.closing = true;
        self.release_held();
        self.wait_for_writes();
        self.recover_blocking();
        self.give_up();
    }
}

fn check_space(folder: &Path) -> std::io::Result<()> {
    use std::io::Write as _;
    static NEXT_PROBE: AtomicUsize = AtomicUsize::new(0);
    let path = folder.join("db").join(format!(".chorus-write-probe-{}-{}", std::process::id(), NEXT_PROBE.fetch_add(1, Ordering::Relaxed)));
    // Never truncate a pre-existing file, and keep the probe's memory cost small.
    let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path)?;
    let block = [0u8; 32 * 1024];
    let written = (0..RECOVERY_SPACE / block.len()).try_for_each(|_| file.write_all(&block)).and_then(|()| file.sync_data());
    drop(file);
    let removed = std::fs::remove_file(path);
    written.and(removed)
}

impl Driver {
    pub(super) fn new(
        db: LevelDb,
        path: PathBuf,
        in_memory: bool,
        reopen: Reopen,
        codec: Arc<ChunkCodec>,
        queued_writes: Arc<AtomicUsize>,
        requests: Receiver<Request>,
        reports: Receiver<Unresolved>,
        gameplay: Option<Arc<EpochPressure>>,
    ) -> Self {
        Self {
            store: Store {
                db,
                overlay: Overlay::default(),
                staged: Overlay::default(),
                gameplay: gameplay.is_some(),
                db_revision: 0,
                logical_revision: 0,
            },
            folder: (!in_memory).then(|| path.clone()),
            path,
            reopen,
            failure: None,
            closing: false,
            held_level_data: None,
            staged_level_data: None,
            retry_level_data: None,
            metadata_error: None,
            gameplay,
            codec,
            queued_writes,
            requests,
            loads: Vec::new(),
            decodes: VecDeque::new(),
            salvages: Vec::new(),
            unreadable: crossbeam_channel::unbounded(),
            kept: HashSet::new(),
            players: Vec::new(),
            entities: Vec::new(),
            backups: Vec::new(),
            writes: VecDeque::new(),
            compaction: Compaction::Idle,
            flush: None,
            hold: Hold::Released,
            reports,
            unresolved: UnresolvedBlocks::default(),
        }
    }

    pub(super) fn is_held(&self) -> bool {
        !matches!(self.hold, Hold::Released)
    }

    fn is_quiet(&self) -> bool {
        matches!(self.hold, Hold::Draining { .. } | Hold::Settled { .. })
    }

    pub(super) fn hold_state(&self) -> HoldState {
        match self.hold {
            Hold::Released => HoldState::Released,
            Hold::Settling { .. } | Hold::Draining { .. } => HoldState::Saving,
            Hold::Settled { failed: false } => HoldState::Ready,
            Hold::Settled { failed: true } => HoldState::Failed,
        }
    }

    pub(super) fn hold(&mut self) {
        if self.is_held() {
            return;
        }
        self.submit();
        let idle = self.store.db.wait_idle();
        let failed = self.failure.is_some() || self.has_uncommitted() || self.metadata_error.is_some();
        self.hold = Hold::Settling { idle, failed };
    }

    pub(super) fn release(&mut self) {
        if !self.is_held() {
            return;
        }
        self.submit();
        self.release_held();
        if matches!(self.compaction, Compaction::Deferred) {
            self.start_compaction();
        }
    }

    fn release_held(&mut self) {
        self.hold = Hold::Released;
        self.write_overlay();
        if let Some(data) = self.held_level_data.take() {
            self.save_level_data(&data);
        }
    }

    pub(super) fn read_level_data(&mut self) -> StorageResult<Option<LevelData>> {
        self.submit();
        let inflight = self.writes.iter().rev().find_map(|write| write.epoch.as_ref()?.metadata.as_ref());
        match self.staged_level_data.as_ref().or(inflight).or(self.held_level_data.as_ref()).or(self.retry_level_data.as_ref()) {
            Some(data) => Ok(Some(data.clone())),
            None => self.folder.as_deref().map_or(Ok(None), read_level_data),
        }
    }

    pub(super) fn write_level_data(&mut self, data: &LevelData) -> StorageResult<()> {
        if self.gameplay.is_some() {
            // Synchronous metadata is used before gameplay admission. An
            // accepted but pending epoch must not overwrite that new identity
            // later, and a held save cannot be modified.
            self.submit();
            if self.is_held() || self.has_uncommitted() || !self.writes.is_empty()
                || self.failure.is_some() || self.retry_level_data.is_some() || self.metadata_error.is_some() {
                return Err(StorageError::Database("cannot publish gameplay bootstrap metadata while an epoch or hold is outstanding".into()));
            }
        }
        if self.is_held() {
            self.held_level_data = Some(data.clone());
            return Ok(());
        }
        self.folder.as_deref().map_or(Ok(()), |folder| write_level_data(folder, data))
    }

    fn save_level_data(&mut self, data: &LevelData) {
        if self.gameplay.is_some() {
            self.staged_level_data = Some(data.clone());
        } else if let Err(err) = self.write_level_data(data) {
            error!("failed to write level metadata for {}: {err}", data.name);
        }
    }

    /// Filesystem metadata is not part of the database atomicity guarantee.
    /// Only a completed DB epoch makes its metadata eligible to write.
    fn flush_committed_metadata(&mut self) -> StorageResult<()> {
        let Some(data) = self.retry_level_data.as_ref() else { return Ok(()) };
        // A pre-hold epoch may finish while the hold is settling; it must
        // write metadata before Ready, not route it to post-hold staging.
        match self.folder.as_deref().map_or(Ok(()), |folder| write_level_data(folder, data)) {
            Ok(()) => {
                self.retry_level_data = None;
                self.metadata_error = None;
                Ok(())
            }
            Err(err) => {
                let message = format!("database epoch written, but level metadata was not saved: {err}");
                self.metadata_error = Some(message.clone());
                if let Hold::Settling { failed, .. } | Hold::Draining { failed } | Hold::Settled { failed } = &mut self.hold {
                    *failed = true;
                }
                error!("{}: {message}", self.path.display());
                Err(StorageError::Database(message))
            }
        }
    }

    pub(super) fn has_uncommitted(&self) -> bool {
        !self.store.staged.0.is_empty() || self.staged_level_data.is_some()
    }

    pub(super) fn has_pending_metadata(&self) -> bool {
        self.retry_level_data.is_some()
    }

    fn settle_hold(&mut self, drive: Drive) {
        if let Hold::Settling { idle, failed } = &mut self.hold
            && self.writes.is_empty()
            && let Some(result) = self.store.db.take(idle)
        {
            if let Err(err) = &result {
                error!("failed to write the database to disk before holding it: {err}");
            }
            self.hold = Hold::Draining { failed: *failed || result.is_err() };
        } else if let Hold::Draining { failed } = self.hold
            && drive == Drive::Idle
            && self.store.db.lent_jobs() == 0
            && self.store.db.lent_io() == 0
        {
            self.hold = Hold::Settled { failed };
        }
    }

    fn accept_write(&mut self, batch: WriteBatch) {
        self.queued_writes.fetch_sub(1, Ordering::Relaxed);
        if let Some(pressure) = &self.gameplay {
            pressure.queued.fetch_sub(batch.as_bytes().len(), Ordering::Relaxed);
        }
        self.write(batch);
    }

    fn write(&mut self, batch: WriteBatch) {
        if let Some(pressure) = &self.gameplay {
            let (removed, added) = self.store.staged.apply_counted(&batch);
            let before = pressure.staged.load(Ordering::Relaxed);
            pressure.staged.store(before.saturating_add(added).saturating_sub(removed), Ordering::Relaxed);
            self.store.stage_changed();
        } else if self.is_held() || self.failure.is_some() {
            self.store.overlay.apply(&batch);
        } else {
            self.submit_write(batch, None);
        }
    }

    fn commit_epoch(&mut self, reply: Sender<StorageResult<()>>) {
        let Some(pressure) = &self.gameplay else {
            let _ = reply.send(Err(StorageError::Database("gameplay epochs are not enabled".into())));
            return;
        };
        // Never mix an incomplete stage into an earlier checkpoint's retry.
        if self.is_held() || self.failure.is_some() {
            let _ = reply.send(Err(StorageError::Database("cannot commit gameplay epoch while storage is held or recovering".into())));
            return;
        }
        let batch = self.store.staged.take_batch();
        pressure.staged.store(0, Ordering::Relaxed);
        let metadata = self.staged_level_data.take();
        self.submit_write(batch, Some(EpochCompletion { reply, metadata }));
    }

    fn submit_write(&mut self, batch: WriteBatch, epoch: Option<EpochCompletion>) {
        self.store.db_view_changed();
        let ticket = if self.gameplay.is_some() {
            self.store.db.write_with(batch.clone(), WriteOptions::synced())
        } else {
            self.store.db.write(batch.clone())
        };
        self.writes.push_back(Write { ticket, batch, epoch });
    }

    fn finish_write(&mut self, result: StorageResult<()>, batch: WriteBatch, epoch: Option<EpochCompletion>) {
        match result {
            Err(err) => self.fail(err.to_string(), Some((batch, epoch))),
            Ok(()) => {
                if let Some(EpochCompletion { reply, metadata }) = epoch {
                    if let Some(metadata) = metadata {
                        self.retry_level_data = Some(metadata);
                    }
                    let _ = reply.send(self.flush_committed_metadata());
                }
            }
        }
    }

    fn write_overlay(&mut self) {
        if self.failure.as_ref().is_some_and(|failure| !matches!(failure.recovery, Recovery::Writing)) {
            return;
        }
        let batch = self.store.overlay.take_batch();
        if !batch.is_empty() {
            self.submit_write(batch, None);
        }
    }

    pub(super) fn pending_writes(&self) -> usize {
        self.writes.len() + self.store.overlay.0.len() + self.store.staged.0.len()
            + usize::from(self.staged_level_data.is_some()) + usize::from(self.retry_level_data.is_some())
    }

    pub(super) fn write_failure(&self) -> Option<WriteFailure> {
        let error = self.failure.as_ref().map(|failure| failure.error.clone()).or_else(|| self.metadata_error.clone())?;
        let mut unwritten = WriteFailure {
            error,
            chunks: 0,
            records: 0,
            bytes: 0,
        };
        let mut count = |key: &[u8], value: usize| {
            unwritten.chunks += usize::from(is_chunk_key(key));
            unwritten.records += 1;
            unwritten.bytes += key.len() + value;
        };
        for (key, value) in self.store.overlay.0.iter().chain(&self.store.staged.0) {
            count(key, value.as_ref().map_or(0, Vec::len));
        }
        for op in self.writes.iter().flat_map(|write| write.batch.iter()) {
            match op {
                BatchOp::Put { key, value } => count(key, value.len()),
                BatchOp::Delete { key } => count(key, 0),
            }
        }
        Some(unwritten)
    }

    /// Keeps `batch` and every write after it in the overlay, where reads find them, until the database accepts writes again.
    fn fail(&mut self, error: String, batch: Option<(WriteBatch, Option<EpochCompletion>)>) {
        self.store.db_view_changed();
        if let Hold::Settling { failed, .. } | Hold::Draining { failed } | Hold::Settled { failed } = &mut self.hold {
            *failed = true;
        }
        let mut unwritten = Overlay::default();
        for (batch, epoch) in batch.into_iter().chain(self.writes.drain(..).map(|write| (write.batch, write.epoch))) {
            unwritten.apply(&batch);
            if let Some(EpochCompletion { reply, metadata }) = epoch {
                if let Some(metadata) = metadata {
                    self.retry_level_data = Some(metadata);
                }
                let _ = reply.send(Err(StorageError::Database(error.clone())));
            }
        }
        unwritten.0.extend(std::mem::take(&mut self.store.overlay.0));
        self.store.overlay = unwritten;

        let now = Instant::now();
        let reported = self.failure.as_ref().map(|failure| failure.reported);
        self.failure = Some(Failure {
            error,
            recovery: Recovery::Waiting,
            next_try: now + RECOVERY_INTERVAL,
            reported: reported.unwrap_or(now),
        });
        if reported.is_none() {
            self.report_failure();
        }
    }

    fn report_failure(&self) {
        if let Some(failure) = self.write_failure() {
            error!(
                "{} is NOT being saved: {failure}. Trying again every {} seconds; what is only in memory is lost if the server stops first",
                self.path.display(),
                RECOVERY_INTERVAL.as_secs()
            );
        }
    }

    fn give_up(&mut self) {
        if let Some(failure) = self.write_failure().filter(|failure| failure.records > 0) {
            error!("{} was closed without saving everything: {failure} and lost now", self.path.display());
        }
        if self.has_uncommitted() {
            error!("{} closed with an incomplete gameplay epoch; pending gameplay changes were not committed", self.path.display());
        }
        if let Some(error) = &self.metadata_error {
            error!("{} closed with unsaved level metadata: {error}", self.path.display());
        }
        self.failure = None;
        self.store.overlay = Overlay::default();
        self.store.staged = Overlay::default();
        self.staged_level_data = None;
        self.retry_level_data = None;
        if let Some(pressure) = &self.gameplay {
            pressure.staged.store(0, Ordering::Relaxed);
        }
    }

    fn collect_writes(&mut self) {
        while let Some(write) = self.writes.front_mut() {
            let Some(result) = self.store.db.take(&mut write.ticket) else { break };
            let Write { batch, epoch, .. } = self.writes.pop_front().expect("front write");
            self.finish_write(result.map_err(database_error), batch, epoch);
        }
        if self.failure.as_ref().is_none_or(|failure| matches!(failure.recovery, Recovery::Writing))
            && let Some(err) = self.store.db.error().map(ToString::to_string)
        {
            self.fail(err, None);
        }
    }

    fn recover(&mut self) {
        let held = self.is_held();
        let now = Instant::now();
        let Some(failure) = &mut self.failure else { return };
        match &mut failure.recovery {
            Recovery::Opening(ticket) => match self.store.db.take(ticket) {
                None => {}
                Some(Ok(_)) => failure.recovery = Recovery::Writing,
                Some(Err(err)) => {
                    failure.error = err.to_string();
                    failure.recovery = Recovery::Closed;
                    failure.next_try = now + RECOVERY_INTERVAL;
                }
            },
            Recovery::Waiting | Recovery::Closed if !held && now >= failure.next_try => self.reopen(),
            _ => {}
        }
        if !held && self.writes.is_empty() && matches!(&self.failure, Some(Failure { recovery: Recovery::Writing, .. })) {
            if self.store.overlay.0.is_empty() {
                self.failure = None;
                if self.flush_committed_metadata().is_ok() {
                    info!("{} is being saved again, all complete failed writes were retried", self.path.display());
                }
            } else {
                self.write_overlay();
            }
        }
        if let Some(failure) = &mut self.failure
            && now.duration_since(failure.reported) >= FAILURE_REPORT_INTERVAL
        {
            failure.reported = now;
            self.report_failure();
        }
    }

    fn reopen(&mut self) {
        let Some(failure) = &mut self.failure else { return };
        let closed = matches!(failure.recovery, Recovery::Closed);
        if !closed && self.store.db.error().is_none() {
            failure.recovery = Recovery::Writing;
            return;
        }
        if self.store.db.lent_jobs() + self.store.db.lent_io() > 0 {
            return;
        }
        failure.next_try = Instant::now() + RECOVERY_INTERVAL;
        // A database that refuses writes still answers reads, one that fails to open does not. Nothing is read anymore while closing.
        if !self.closing
            && let Some(Err(err)) = self.folder.as_deref().map(check_space)
        {
            failure.error = err.to_string();
            return;
        }
        let ticket = self.store.db.close();
        let _ = self.store.db.wait(ticket);
        failure.recovery = match (self.reopen)() {
            Ok(mut db) => {
                db.set_queue_writes(true);
                let opened = db.property(Property::NumFilesAtLevel(0));
                self.store.db = db;
                Recovery::Opening(opened)
            }
            Err(err) => {
                failure.error = err.to_string();
                Recovery::Closed
            }
        };
        self.store.db_view_changed();
        let reads = (self.loads.iter_mut().map(|load| &mut load.read))
            .chain(self.players.iter_mut().map(|(read, _)| read))
            .chain(self.entities.iter_mut().flat_map(|load| load.stage.reads_mut()))
            .chain(self.backups.iter_mut().map(|backup| &mut backup.read))
            .chain(self.salvages.iter_mut().flat_map(|salvage| &mut salvage.reads));
        for read in reads {
            // What is held back may be written, and gone from the overlay, before the new answer arrives.
            if self.store.gameplay {
                *read = self.store.read(std::mem::take(&mut read.keys));
            } else {
                read.held.extend(self.store.held(&read.keys));
                read.ticket = self.store.request(&read.keys);
            }
        }
        self.flush = None;
        if matches!(self.compaction, Compaction::Running(..)) {
            self.start_compaction();
        }
    }

    fn recover_blocking(&mut self) {
        if self.is_held() || self.failure.is_none() {
            return;
        }
        self.store.db.set_lending(Lending::Off);
        while self.store.db.lent_jobs() + self.store.db.lent_io() > 0 {
            self.step_blocking();
        }
        // An attempt that is already under way can have begun before there was space again.
        for _ in 0..2 {
            if let Some(failure) = &mut self.failure {
                failure.next_try = Instant::now();
            }
            loop {
                self.recover();
                match self.failure.as_ref().map(|failure| &failure.recovery) {
                    Some(Recovery::Opening(_)) => self.step_blocking(),
                    Some(Recovery::Writing) => self.wait_for_writes(),
                    Some(Recovery::Waiting | Recovery::Closed) => break,
                    None => return,
                }
            }
        }
    }

    /// Leaves an attempt to open the database again that has failed, but hasn't been looked at yet.
    #[cfg(test)]
    pub(super) fn leave_failed_attempt(&mut self) {
        if let Some(failure) = &mut self.failure {
            failure.next_try = Instant::now();
        }
        self.recover();
        while self.store.db.error().is_none() {
            self.step_blocking();
        }
    }

    fn can_read(&self) -> bool {
        !matches!(
            &self.failure,
            Some(Failure {
                recovery: Recovery::Opening(_) | Recovery::Closed,
                ..
            })
        )
    }

    pub(super) fn has_work(&self) -> bool {
        let compacting = matches!(self.compaction, Compaction::Running(..));
        !self.requests.is_empty()
            || !self.loads.is_empty()
            || !self.decodes.is_empty()
            || !self.salvages.is_empty()
            || !self.unreadable.1.is_empty()
            || !self.players.is_empty()
            || !self.entities.is_empty()
            || !self.backups.is_empty()
            || !self.writes.is_empty()
            || compacting
            || self.failure.is_some()
            || self.flush.is_some()
            || !self.reports.is_empty()
            || matches!(self.hold, Hold::Settling { .. } | Hold::Draining { .. })
            || (self.store.db.wants_drive() && !matches!(self.hold, Hold::Settled { .. }))
    }

    pub(super) fn drive_requests(&mut self, deadline: Instant) -> Drive {
        self.decode(deadline);
        let drive = self.drive(deadline, LevelDb::drive_requests);
        self.settle_hold(drive);
        if self.requests.is_empty() && self.decodes.is_empty() { drive } else { Drive::Busy }
    }

    pub(super) fn drive_jobs(&mut self, deadline: Instant) -> Drive {
        if self.is_quiet() {
            return Drive::Idle;
        }
        self.drive(deadline, LevelDb::drive_jobs)
    }

    fn drive(&mut self, deadline: Instant, step: fn(&mut LevelDb, Instant) -> Drive) -> Drive {
        self.submit_until(Some(deadline));
        let pools = lending_pools();
        self.store.db.set_lending(match pools {
            None => Lending::Off,
            Some(_) if self.is_quiet() => Lending::JobsAndIo,
            Some(_) => Lending::Everything,
        });
        self.lend(pools);
        let drive = step(&mut self.store.db, deadline);
        self.lend(pools);
        self.collect();
        drive
    }

    fn decode(&mut self, deadline: Instant) {
        while Instant::now() < deadline {
            let Some(decode) = self.decodes.pop_front() else { return };
            decode.run(&self.codec, &self.unreadable.0);
        }
    }

    fn lend(&mut self, pools: Option<(&AsyncComputeTaskPool, &IoTaskPool)>) {
        let Some((compute, io)) = pools else { return };
        while !self.is_quiet()
            && let Some(runner) = self.store.db.lend_job()
        {
            compute.spawn(step_job(runner)).detach();
        }
        while let Some(runner) = self.store.db.lend_io() {
            io.spawn(async move { runner.run() }).detach();
        }
    }

    pub(super) fn submit(&mut self) {
        self.submit_until(None);
    }

    fn submit_until(&mut self, deadline: Option<Instant>) {
        while deadline.is_none_or(|deadline| Instant::now() < deadline)
            && let Ok(request) = self.requests.try_recv()
        {
            match request {
                Request::Load { dimension, definition, x, z, reply } => {
                    let read = self.store.read(chunk_keys(dimension.id(), x, z, definition));
                    self.loads.push(Load {
                        read,
                        dimension,
                        definition,
                        x,
                        z,
                        reply,
                    });
                }
                Request::Write(batch) => {
                    self.keep_unreadable_chunks();
                    self.accept_write(batch);
                }
                Request::CommitEpoch(reply) => {
                    self.keep_unreadable_chunks();
                    self.commit_epoch(reply);
                }
                Request::LevelData(data) => self.save_level_data(&data),
                Request::Player { uuid, reply } => {
                    let read = self.store.read(vec![player_key(&uuid)]);
                    self.players.push((read, reply));
                }
                Request::Entities { dimension, x, z, reply } => {
                    let stage = EntityStage::Ids(self.store.read(vec![digp_key(dimension.id(), x, z)]));
                    self.entities.push(EntityLoad {
                        stage,
                        ids: Vec::new(),
                        revision: self.store.logical_revision,
                        dimension,
                        x,
                        z,
                        reply,
                    });
                }
                Request::BackupPlayer { key, bytes } => {
                    let read = self.store.read(vec![key.clone()]);
                    self.backups.push(PlayerBackup { read, key, bytes });
                }
            }
        }
    }

    fn keep_unreadable_chunks(&mut self) {
        while let Ok(chunk) = self.unreadable.1.try_recv() {
            self.keep_unreadable(chunk);
        }
    }

    #[tracing::instrument(name = "level", skip_all)]
    fn keep_unreadable(&mut self, chunk: UnreadableChunk) {
        let UnreadableChunk {
            dimension,
            x,
            z,
            error,
            records,
            lost,
        } = chunk;
        if !self.kept.insert((dimension, x, z)) {
            return;
        }
        let mut batch = WriteBatch::new();
        for (key, value) in &records {
            batch.put(unreadable_chunk_key(key), value);
        }
        let lost = match lost {
            0 => String::new(),
            lost => format!(", {lost} more could not be read"),
        };
        error!(
            "chunk ({x}, {z}) in {} of {} is unreadable: {error}. Its {} stored records are kept in the database under their keys prefixed with \"unreadable_chunk_\"{lost}",
            dimension.name(),
            self.path.display(),
            records.len()
        );
        if !batch.is_empty() {
            self.write(batch);
        }
    }

    fn collect_loads(&mut self) {
        let pool = compute_pool();
        let mut results = Vec::new();
        let answered = |load: &mut Load| {
            let result = self.store.take(&mut load.read);
            let answered = result.is_some();
            results.extend(result);
            answered
        };
        let loads: Vec<Load> = self.loads.extract_if(.., answered).collect();
        for (load, result) in loads.into_iter().zip(results) {
            match (result, pool) {
                (Ok(values), Some(pool)) => {
                    let (codec, unreadable) = (self.codec.clone(), self.unreadable.0.clone());
                    pool.spawn(async move { Decode { load, values }.run(&codec, &unreadable) }).detach();
                }
                (Ok(values), None) => self.decodes.push_back(Decode { load, values }),
                (Err(error @ StorageError::Corrupted(_)), _) => {
                    let reads = load.read.keys.iter().map(|key| self.store.read(vec![key.clone()])).collect();
                    self.salvages.push(Salvage {
                        load,
                        error,
                        reads,
                        records: Vec::new(),
                        lost: 0,
                    });
                }
                (Err(err), _) => {
                    let _ = load.reply.send((load.x, load.z, Err(err)));
                }
            }
        }
    }

    fn collect_salvages(&mut self) {
        for index in (0..self.salvages.len()).rev() {
            let salvage = &mut self.salvages[index];
            salvage.reads.retain_mut(|read| {
                match self.store.take(read) {
                    None => return true,
                    Some(Ok(values)) => salvage.records.extend(first(values).map(|value| (std::mem::take(&mut read.keys[0]), value))),
                    Some(Err(_)) => salvage.lost += 1,
                }
                false
            });
            if salvage.reads.is_empty() {
                let Salvage { load, error, records, lost, .. } = self.salvages.swap_remove(index);
                self.keep_unreadable(UnreadableChunk {
                    dimension: load.dimension,
                    x: load.x,
                    z: load.z,
                    error: error.to_string(),
                    records,
                    lost,
                });
                let _ = load.reply.send((load.x, load.z, Err(error)));
            }
        }
    }

    #[tracing::instrument(name = "level", skip_all)]
    pub(super) fn collect(&mut self) {
        while let Ok(report) = self.reports.try_recv() {
            self.unresolved.report(report);
        }
        self.keep_unreadable_chunks();
        self.collect_writes();
        self.recover();
        if !self.can_read() {
            return;
        }
        self.collect_loads();
        self.collect_salvages();
        let store = &mut self.store;
        self.players.retain_mut(|(read, reply)| {
            let Some(result) = store.take(read) else { return true };
            let _ = reply.send(result.map(first));
            false
        });
        self.entities.retain_mut(|load| {
            let (dimension, x, z) = (load.dimension, load.x, load.z);
            // The list and the actor records are a single logical read even
            // though the codec uses two or more native requests.
            if store.gameplay && load.revision != store.logical_revision {
                load.stage = EntityStage::Ids(store.read(vec![digp_key(dimension.id(), x, z)]));
                load.ids.clear();
                load.revision = store.logical_revision;
                return true;
            }
            let result = match &mut load.stage {
                EntityStage::Ids(read) => match store.take(read).map(|result| result.map(first)) {
                    None => return true,
                    Some(Ok(Some(list))) => {
                        match actor_ids(&list) {
                            Err(err) => Err(err),
                            Ok(ids) => {
                                load.stage = EntityStage::Actors(store.read(actor_keys(&ids)));
                                load.ids = ids;
                                return true;
                            }
                        }
                    }
                    Some(Ok(None)) => Ok(StoredActors::default()),
                    Some(Err(err)) => Err(err),
                },
                EntityStage::Actors(read) => match store.take(read) {
                    None => return true,
                    Some(Ok(values)) => Ok(StoredActors {
                        actors: load.ids.iter().copied().zip(values).filter_map(|(id, data)| decode_stored_actor(id, data)).collect()
                    }),
                    Some(Err(err)) => {
                        error!("failed to read actors of chunk ({x}, {z}) in {} as a batch: {err}; reading individual records", dimension.name());
                        load.stage = EntityStage::Salvage { offset: 0, reads: Vec::new(), actors: StoredActors::default() };
                        return true;
                    }
                },
                EntityStage::Salvage { offset, reads, actors } => {
                    while let Some(read) = reads.last_mut() {
                        let Some(result) = store.take(read) else { return true };
                        let id = load.ids[*offset];
                        match result {
                            Ok(values) => actors.actors.extend(decode_stored_actor(id, first(values))),
                            Err(err) => {
                                error!("failed to read actor {id} of chunk ({x}, {z}) in {}, preserving its record: {err}", dimension.name());
                                actors.actors.push((id, None));
                            }
                        }
                        reads.pop();
                        *offset += 1;
                    }
                    if *offset == load.ids.len() {
                        Ok(std::mem::take(actors))
                    } else {
                        // Pop from the end while preserving the original order of actor IDs.
                        reads.extend(load.ids[*offset..].iter().take(ACTOR_SALVAGE_WINDOW).rev().map(|id| store.read(vec![actor_key(&id.to_le_bytes())])));
                        return true;
                    }
                }
            };
            let _ = load.reply.send((dimension, x, z, result));
            false
        });
        let mut backups = Vec::new();
        self.backups.retain_mut(|backup| {
            let Some(result) = store.take(&mut backup.read) else { return true };
            match result.map(first) {
                Ok(None) => {
                    let mut batch = WriteBatch::new();
                    batch.put(&backup.key, &backup.bytes);
                    backups.push(batch);
                }
                Ok(Some(_)) => {}
                Err(err) => error!("failed to check for a backup of an unreadable player record: {err}"),
            }
            false
        });
        for batch in backups {
            self.write(batch);
        }
        let db = &mut self.store.db;
        if let Compaction::Running(ticket, started) = &mut self.compaction
            && let Some(result) = db.take(ticket)
        {
            match result {
                Ok(()) => info!("compacted the database in {:.1}s", started.elapsed().as_secs_f64()),
                Err(err) => error!("failed to compact the database: {err}"),
            }
            self.compaction = Compaction::Idle;
        }
        if let Some(ticket) = &mut self.flush
            && let Some(result) = db.take(ticket)
        {
            if let Err(err) = result {
                error!("failed to flush the database: {err}");
            }
            self.flush = None;
        }
    }

    fn step_blocking(&mut self) {
        self.store.db.set_lending(Lending::Off);
        let deadline = Instant::now() + BLOCKING_SLICE;
        let drive = match self.is_quiet() {
            true => self.store.db.drive_requests(deadline),
            false => self.store.db.drive(deadline),
        };
        let lent = self.store.db.lent_jobs() + self.store.db.lent_io() > 0;
        if matches!(drive, Drive::At(_)) || (drive == Drive::Idle && lent) {
            std::thread::sleep(BLOCKING_POLL);
        }
    }

    fn wait<T: TicketValue>(&mut self, mut ticket: Ticket<T>) -> StorageResult<T> {
        if !self.is_quiet() {
            return self.store.db.wait(ticket).map_err(database_error);
        }
        loop {
            if let Some(result) = self.store.db.take(&mut ticket) {
                return result.map_err(database_error);
            }
            self.step_blocking();
        }
    }

    pub(super) fn get(&mut self, key: Vec<u8>) -> StorageResult<Option<Vec<u8>>> {
        self.get_many(vec![key]).map(first)
    }

    pub(super) fn get_many(&mut self, keys: Vec<Vec<u8>>) -> StorageResult<Values> {
        self.submit();
        loop {
            let Read { keys, ticket, held, db_revision } = self.store.read(keys.clone());
            let result = self.wait(ticket);
            self.collect_writes();
            if self.store.gameplay && db_revision != self.store.db_revision {
                // Failure may have moved a complete pending epoch into the
                // retry overlay while the read waited.
                continue;
            }
            return result.map(|values| self.store.patch(held, &keys, values));
        }
    }

    pub(super) fn load_chunk(&mut self, dimension: DimensionType, definition: DimensionDefinition, x: i32, z: i32) -> StorageResult<Option<Chunk>> {
        let keys = chunk_keys(dimension.id(), x, z, definition);
        let values = self.get_many(keys.clone())?;
        let result = self.codec.decode_chunk(definition, x, z, &values);
        if let Err(err) = &result {
            self.keep_unreadable(UnreadableChunk::new(dimension, x, z, err, keys, values));
        }
        result
    }

    pub(super) fn load_entities(&mut self, dimension: DimensionType, x: i32, z: i32) -> StorageResult<Vec<nbtx::Value>> {
        // The synchronous inspection path also joins actor IDs to a separate
        // multiget. Restart the whole logical read if its view changes.
        for _ in 0..8 {
            self.submit();
            let revision = self.store.logical_revision;
            let result = self.load_entities_once(dimension, x, z);
            if !self.store.gameplay || revision == self.store.logical_revision {
                return result;
            }
        }
        Err(StorageError::Database("actor state changed during the read; retry".into()))
    }

    fn load_entities_once(&mut self, dimension: DimensionType, x: i32, z: i32) -> StorageResult<Vec<nbtx::Value>> {
        let Some(list) = self.get(digp_key(dimension.id(), x, z))? else { return Ok(Vec::new()) };
        let ids = actor_ids(&list)?;
        let mut actors = Vec::new();
        match self.get_many(actor_keys(&ids)) {
            Ok(values) => actors.extend(ids.into_iter().zip(values).filter_map(|(id, data)| decode_stored_actor(id, data)?.1)),
            Err(batch_error) => {
                error!("failed to read actors of chunk ({x}, {z}) as a batch: {batch_error}; reading individual records");
                let mut any_answer = false;
                for id in ids {
                    match self.get(actor_key(&id.to_le_bytes())) {
                        Ok(data) => {
                            any_answer = true;
                            actors.extend(decode_stored_actor(id, data).and_then(|(_, nbt)| nbt));
                        }
                        Err(err) => error!("failed to read actor {id} of chunk ({x}, {z}): {err}"),
                    }
                }
                if !any_answer {
                    return Err(batch_error);
                }
            }
        }
        Ok(actors)
    }

    pub(super) fn chunk_positions(&mut self, dimension: DimensionType) -> StorageResult<Vec<(i32, i32)>> {
        self.submit();
        self.wait_for_writes();
        let id = dimension.id();
        let mut positions = HashSet::new();
        let mut entries = self.store.db.iter().read_options(ReadOptions::default().fill_cache(false));
        loop {
            match entries.poll(&mut self.store.db) {
                Poll::Ready(Some(entry)) => positions.extend(chunk_position(id, &entry.map_err(database_error)?.0)),
                Poll::Ready(None) => break,
                Poll::Pending => self.step_blocking(),
            }
        }
        for (key, value) in self.store.overlay.0.iter().chain(&self.store.staged.0) {
            let Some(position) = chunk_position(id, key) else { continue };
            match value {
                Some(_) => positions.insert(position),
                None => positions.remove(&position),
            };
        }
        Ok(positions.into_iter().collect())
    }

    pub(super) fn schedule_compaction(&mut self) -> bool {
        if self.is_compacting() {
            return false;
        }
        if self.is_held() {
            self.compaction = Compaction::Deferred;
        } else {
            self.submit();
            self.start_compaction();
        }
        true
    }

    fn start_compaction(&mut self) {
        info!("compacting the database");
        self.compaction = Compaction::Running(self.store.db.compact_all(), Instant::now());
    }

    pub(super) fn is_compacting(&self) -> bool {
        !matches!(self.compaction, Compaction::Idle)
    }

    pub(super) fn flush_memtable(&mut self) -> bool {
        if self.flush.is_some() || self.is_held() {
            return false;
        }
        self.submit();
        self.flush = Some(self.store.db.flush());
        true
    }

    fn wait_for_writes(&mut self) {
        while let Some(Write { ticket, batch, epoch }) = self.writes.pop_front() {
            let result = self.wait(ticket);
            self.finish_write(result, batch, epoch);
        }
    }

    pub(super) fn flush_blocking(&mut self) -> StorageResult<()> {
        self.submit();
        self.wait_for_writes();
        self.recover_blocking();
        if !self.is_held() && self.failure.is_none() {
            self.flush_committed_metadata()?;
        }
        if let Some(failure) = self.write_failure() {
            return Err(StorageError::Database(failure.to_string()));
        }
        if self.has_uncommitted() {
            return Err(StorageError::Database("gameplay epoch has uncommitted data; capture a complete checkpoint before flushing".into()));
        }
        Ok(())
    }

    #[tracing::instrument(name = "level", skip_all)]
    pub(super) fn compact_blocking(&mut self) -> StorageResult<()> {
        self.flush_blocking()?;
        if self.is_held() {
            return Ok(());
        }
        let started = Instant::now();
        let ticket = self.store.db.compact_all();
        self.wait(ticket)?;
        info!("compacted the database in {:.1}s", started.elapsed().as_secs_f64());
        Ok(())
    }

    pub(super) fn close(&mut self) -> StorageResult<()> {
        self.closing = true;
        let flushed = self.flush_blocking();
        let ticket = self.store.db.close();
        let closed = self.wait(ticket);
        self.give_up();
        flushed.and(closed)
    }
}

#[cfg(test)]
mod epoch_read_tests {
    use super::*;
    use crate::storage::LevelStorage;
    use crate::storage::test_support::{TempWorld, registry};

    fn drive_until_ready(storage: &mut LevelStorage, read: &Read) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !storage.driver.store.db.is_done(&read.ticket) {
            assert!(Instant::now() < deadline, "database read deadline");
            storage.drive_requests(Instant::now() + Duration::from_millis(5));
            storage.drive_jobs(Instant::now() + Duration::from_millis(5));
        }
    }

    fn read_values(storage: &mut LevelStorage, read: &mut Read) -> Values {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            drive_until_ready(storage, read);
            if let Some(result) = storage.driver.store.take(read) {
                return result.unwrap();
            }
            assert!(Instant::now() < deadline, "read revision never settled");
        }
    }

    #[test]
    fn gameplay_delayed_multiget_retries_a_complete_view_and_keeps_its_stage_cut() {
        let world = TempWorld::new("epoch-delayed-read");
        let mut storage = LevelStorage::open_gameplay(&world.0, &registry(), 4).unwrap();
        let a = b"epoch-a".to_vec();
        let b = b"epoch-b".to_vec();
        storage.put(a.clone(), vec![1]);
        storage.put(b.clone(), vec![1]);
        let receipt = storage.commit_epoch().unwrap();
        storage.flush_blocking().unwrap();
        receipt.try_recv().unwrap().unwrap();

        storage.put(a.clone(), vec![2]);
        storage.driver.submit();
        let mut read = storage.driver.store.read(vec![a.clone(), b.clone()]);
        drive_until_ready(&mut storage, &read);
        // Ready answer belongs to the old DB view (B=1). Later writes move
        // both A and B into a complete newer epoch, then stage A=3.
        storage.put(b.clone(), vec![2]);
        let receipt = storage.commit_epoch().unwrap();
        storage.put(a.clone(), vec![3]);
        storage.driver.submit();
        assert!(storage.driver.store.take(&mut read).is_none(), "old DB answer must be discarded");
        assert_eq!(read_values(&mut storage, &mut read), [Some(vec![3]), Some(vec![2])]);
        receipt.try_recv().unwrap().unwrap();

        let mut staged_cut = storage.driver.store.read(vec![a.clone(), b.clone()]);
        drive_until_ready(&mut storage, &staged_cut);
        // An uncommitted stage change alone does not modify the native DB.
        // The already-issued multiget must keep its captured stage cut.
        storage.put(b.clone(), vec![3]);
        storage.driver.submit();
        assert_eq!(read_values(&mut storage, &mut staged_cut), [Some(vec![3]), Some(vec![2])]);
        assert_eq!(storage.get(&b).unwrap(), Some(vec![3]));
        assert!(storage.close().is_err());
    }
}
