use crate::chunk::{BlockEntity, Chunk};
use crate::dimension_definition::DimensionDefinition;
use crate::dimension_type::DimensionType;
use crate::player_data::PlayerData;
use crate::tick::PendingTick;
use bevy_leveldb::compressor::{RawDeflateCompressor, ZlibCompressor};
use bevy_leveldb::{Drive, ErrorKind, Files, LevelDb, MemFiles, Options, Property, WriteBatch};
use bevy_tasks::AsyncComputeTaskPool;
use chorus_block::block_registry::BlockRegistry;
use crossbeam_channel::{Receiver, Sender, bounded, unbounded};
use driver::{Driver, Reopen, Request};
use std::collections::HashMap;
use std::fmt::{Display, Formatter};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use tracing::warn;

mod codec;
mod driver;
mod level_data;
#[cfg(test)]
mod test_support;

pub use codec::ChunkCodec;
use codec::{actor_key, corrupt_player_key, digp_key, player_key};
pub use level_data::{LevelData, UNSET_SPAWN_Y, WorldGenerator};

#[derive(Debug)]
pub enum StorageError {
    Database(String),
    /// What is stored is damaged, so reading it again won't help.
    Corrupted(String),
    Io(std::io::Error),
    Nbt(nbtx::Error),
    Malformed(&'static str),
}

impl Display for StorageError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Database(message) | Self::Corrupted(message) => write!(f, "database error: {message}"),
            Self::Io(error) => write!(f, "io error: {error}"),
            Self::Nbt(error) => write!(f, "nbt error: {error}"),
            Self::Malformed(what) => write!(f, "malformed {what}"),
        }
    }
}

impl std::error::Error for StorageError {}

impl From<std::io::Error> for StorageError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<nbtx::Error> for StorageError {
    fn from(error: nbtx::Error) -> Self {
        Self::Nbt(error)
    }
}

fn database_error(error: impl Display) -> StorageError {
    StorageError::Database(error.to_string())
}

fn read_error(error: bevy_leveldb::Error) -> StorageError {
    match error.kind() {
        ErrorKind::Corruption => StorageError::Corrupted(error.to_string()),
        _ => database_error(error),
    }
}

pub type StorageResult<T> = Result<T, StorageError>;

const BLOCK_SIZE: usize = 32 * 1024;
const MAX_PARALLEL_PARTS: usize = 4;
const BLOOM_BITS_PER_KEY: u32 = 10;
// Soft scheduling threshold: never discard data to stay under it.
const GAMEPLAY_CHECKPOINT_BYTES: usize = 32 * 1024 * 1024;

#[derive(Default)]
struct EpochPressure {
    queued: AtomicUsize,
    staged: AtomicUsize,
}

impl EpochPressure {
    fn needs_checkpoint(&self) -> bool {
        self.queued.load(Ordering::Relaxed).saturating_add(self.staged.load(Ordering::Relaxed)) >= GAMEPLAY_CHECKPOINT_BYTES
    }
}

pub struct StorageRequestsTask;

pub struct StorageJobsTask;

pub type LoadResult = (i32, i32, StorageResult<Option<Chunk>>);
pub type PlayerRead = StorageResult<Option<Vec<u8>>>;
pub type EntitiesResult = (DimensionType, i32, i32, StorageResult<StoredActors>);

#[derive(Debug, Default)]
pub struct StoredActors {
    pub actors: Vec<(i64, Option<nbtx::Value>)>,
}

#[derive(Debug, Default)]
pub struct ActorBatch {
    actors: HashMap<i64, Option<Vec<u8>>>,
    chunks: Vec<(Vec<u8>, Vec<u8>)>,
}

impl ActorBatch {
    pub fn put_actor(&mut self, id: i64, nbt: &nbtx::Value) -> StorageResult<()> {
        self.actors.insert(id, Some(nbtx::to_le_bytes(nbt)?));
        Ok(())
    }

    pub fn delete_actor(&mut self, id: i64) {
        self.actors.entry(id).or_insert(None);
    }

    pub fn put_chunk(&mut self, dimension: DimensionType, x: i32, z: i32, ids: &[i64]) {
        let ids = ids.iter().flat_map(|id| id.to_le_bytes()).collect();
        self.chunks.push((digp_key(dimension.id(), x, z), ids));
    }

    fn into_writes(self) -> WriteBatch {
        let mut batch = WriteBatch::new();
        for (id, nbt) in self.actors {
            let key = actor_key(&id.to_le_bytes());
            match nbt {
                Some(nbt) => batch.put(key, &nbt),
                None => batch.delete(key),
            };
        }
        for (key, ids) in self.chunks {
            if ids.is_empty() {
                batch.delete(&key);
            } else {
                batch.put(&key, &ids);
            }
        }
        batch
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HoldState {
    Released,
    Saving,
    Ready,
    Failed,
}

/// Why the database refuses writes, and how much is kept in memory until it accepts them again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteFailure {
    pub error: String,
    pub chunks: usize,
    pub records: usize,
    pub bytes: usize,
}

impl Display for WriteFailure {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mebibytes = self.bytes as f64 / (1024.0 * 1024.0);
        write!(f, "{}; {} chunks ({} records, {mebibytes:.1} MiB) are only in memory", self.error, self.chunks, self.records)
    }
}

fn parallel_parts() -> usize {
    AsyncComputeTaskPool::try_get().map_or(1, |pool| pool.thread_num().clamp(1, MAX_PARALLEL_PARTS))
}

fn options(compression_level: u8) -> Options {
    Options::default()
        .block_size(BLOCK_SIZE)
        .bloom_filter(BLOOM_BITS_PER_KEY)
        .flush_parts(parallel_parts())
        .compaction_parts(parallel_parts())
        .register_compressor(ZlibCompressor::new(compression_level))
        .compressor(RawDeflateCompressor::new(compression_level))
}

fn has_orphaned_tables(db_path: &Path) -> std::io::Result<bool> {
    if db_path.join("CURRENT").try_exists()? {
        return Ok(false);
    }
    for entry in std::fs::read_dir(db_path)? {
        if entry?.path().extension().is_some_and(|extension| extension == "ldb" || extension == "sst") {
            return Ok(true);
        }
    }
    Ok(false)
}

pub struct StorageHandle {
    path: PathBuf,
    in_memory: bool,
    codec: Arc<ChunkCodec>,
    requests: Mutex<Option<Sender<Request>>>,
    queued_writes: Arc<AtomicUsize>,
    gameplay: Option<Arc<EpochPressure>>,
}

impl StorageHandle {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn resolve_block_tag(&self, tag: &nbtx::Compound) -> Option<i32> {
        self.codec.resolve_block_tag(tag)
    }

    // Serializing enqueue against close ensures every accepted request is already
    // in the driver's queue when shutdown begins draining it.
    fn enqueue(&self, request: Request) -> StorageResult<()> {
        let requests = self.requests.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let closed = || StorageError::Database("the level database no longer accepts requests".into());
        requests.as_ref().ok_or_else(closed)?.send(request).map_err(|_| closed())
    }

    fn stop_requests(&self) {
        drop(self.requests.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take());
    }

    pub fn request_chunk(&self, dimension: DimensionType, definition: DimensionDefinition, x: i32, z: i32, reply: Sender<LoadResult>) {
        if let Err(err) = self.enqueue(Request::Load { dimension, definition, x, z, reply: reply.clone() }) {
            let _ = reply.send((x, z, Err(err)));
        }
    }

    pub fn request_player(&self, uuid: &str, reply: Sender<PlayerRead>) {
        if let Err(err) = self.enqueue(Request::Player { uuid: uuid.to_owned(), reply: reply.clone() }) {
            let _ = reply.send(Err(err));
        }
    }

    pub fn request_entities(&self, dimension: DimensionType, x: i32, z: i32, reply: Sender<EntitiesResult>) {
        if let Err(err) = self.enqueue(Request::Entities { dimension, x, z, reply: reply.clone() }) {
            let _ = reply.send((dimension, x, z, Err(err)));
        }
    }

    pub fn is_gameplay(&self) -> bool {
        self.gameplay.is_some()
    }

    /// Requests an earlier complete checkpoint when staged + queued data grows.
    /// This is not a hard limit and never drops pending writes.
    pub fn needs_checkpoint(&self) -> bool {
        self.gameplay.as_ref().is_some_and(|pressure| pressure.needs_checkpoint())
    }

    /// Place a marker after a coherent gameplay capture. Receipt resolves after
    /// the atomic batch's synced write and separate level metadata write, or
    /// reports an error. The caller must not commit a partially captured world.
    pub fn commit_epoch(&self) -> StorageResult<Receiver<StorageResult<()>>> {
        if !self.is_gameplay() {
            return Err(StorageError::Database("gameplay epochs are not enabled for this storage".into()));
        }
        let (reply, receipt) = bounded(1);
        self.enqueue(Request::CommitEpoch(reply))?;
        Ok(receipt)
    }

    /// A successful result means the batch is enqueued, not yet durable.
    pub fn write_actors(&self, batch: ActorBatch) -> StorageResult<()> {
        self.write(batch.into_writes())
    }

    pub fn save_player(&self, uuid: &str, data: &PlayerData) -> StorageResult<()> {
        let mut batch = WriteBatch::new();
        batch.put(player_key(uuid), &nbtx::to_le_bytes(&data.to_nbt())?);
        self.write(batch)
    }

    pub fn decode_player(&self, uuid: &str, bytes: Option<Vec<u8>>) -> StorageResult<Option<PlayerData>> {
        let Some(bytes) = bytes else { return Ok(None) };
        let decoded = nbtx::from_le_bytes::<nbtx::Value>(&mut bytes.as_slice())
            .map_err(StorageError::from)
            .and_then(|nbt| PlayerData::from_nbt(&nbt).ok_or(StorageError::Malformed("player data")));
        if decoded.is_err() {
            if let Err(err) = self.enqueue(Request::BackupPlayer { key: corrupt_player_key(uuid), bytes }) {
                warn!("could not queue backup of unreadable player {uuid}: {err}");
            }
        }
        decoded.map(Some)
    }

    fn write(&self, batch: WriteBatch) -> StorageResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let bytes = batch.as_bytes().len();
        if let Some(pressure) = &self.gameplay {
            pressure.queued.fetch_add(bytes, Ordering::Relaxed);
        }
        self.queued_writes.fetch_add(1, Ordering::Relaxed);
        let result = self.enqueue(Request::Write(batch));
        if result.is_err() {
            self.queued_writes.fetch_sub(1, Ordering::Relaxed);
            if let Some(pressure) = &self.gameplay {
                pressure.queued.fetch_sub(bytes, Ordering::Relaxed);
            }
        }
        result
    }

    pub fn save_chunk(&self, dimension: DimensionType, chunk: &Chunk, current_tick: i64) -> StorageResult<()> {
        self.save_chunk_with_ticks(dimension, chunk, &[], chunk.pending_ticks(), current_tick)
    }

    pub fn save_chunk_with_ticks(&self, dimension: DimensionType, chunk: &Chunk, live: &[BlockEntity], ticks: &[PendingTick], current_tick: i64) -> StorageResult<()> {
        self.write(self.codec.encode_chunk(dimension, chunk, live, ticks, current_tick)?)
    }

    pub fn files(&self) -> std::io::Result<Vec<(PathBuf, u64)>> {
        let mut files = Vec::new();
        if self.in_memory {
            return Ok(files);
        }
        for entry in std::fs::read_dir(self.path.join("db"))? {
            let path = entry?.path();
            let metadata = std::fs::metadata(&path)?;
            if metadata.is_file() && path.file_name().is_some_and(|name| name != "LOCK") {
                files.push((path, metadata.len()));
            }
        }
        for name in ["level.dat", "level.dat_old", "levelname.txt"] {
            let path = self.path.join(name);
            match std::fs::metadata(&path) {
                Ok(metadata) => files.push((path, metadata.len())),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
        files.sort();
        Ok(files)
    }

    pub fn disk_size(&self) -> u64 {
        if self.in_memory {
            return 0;
        }
        std::fs::read_dir(self.path.join("db"))
            .map(|entries| {
                entries
                    .filter_map(|entry| entry.ok()?.metadata().ok())
                    .filter(|metadata| metadata.is_file())
                    .map(|metadata| metadata.len())
                    .sum()
            })
            .unwrap_or(0)
    }

    pub fn save_level_data(&self, data: LevelData) -> StorageResult<()> {
        self.enqueue(Request::LevelData(Box::new(data)))
    }
}

pub struct LevelStorage {
    handle: Arc<StorageHandle>,
    driver: Driver,
}

impl Drop for LevelStorage {
    fn drop(&mut self) {
        self.handle.stop_requests();
    }
}

impl Deref for LevelStorage {
    type Target = Arc<StorageHandle>;

    fn deref(&self) -> &Self::Target {
        &self.handle
    }
}

impl LevelStorage {
    pub fn open(path: impl AsRef<Path>, registry: &BlockRegistry, compression_level: u8) -> StorageResult<Self> {
        Self::open_with_mode(path, registry, compression_level, false)
    }

    pub fn open_gameplay(path: impl AsRef<Path>, registry: &BlockRegistry, compression_level: u8) -> StorageResult<Self> {
        Self::open_with_mode(path, registry, compression_level, true)
    }

    fn open_with_mode(path: impl AsRef<Path>, registry: &BlockRegistry, compression_level: u8, gameplay: bool) -> StorageResult<Self> {
        let path = path.as_ref().to_path_buf();
        let db_path = path.join("db");
        std::fs::create_dir_all(&db_path)?;
        if has_orphaned_tables(&db_path)? {
            return Err(StorageError::Database(
                "the CURRENT file is missing and a new database would delete the existing tables, restore it from a backup".to_owned(),
            ));
        }
        let db = LevelDb::open(&db_path, options(compression_level).create_if_missing(true)).map_err(database_error)?;
        let reopen = Box::new(move || LevelDb::open(&db_path, options(compression_level)).map_err(database_error));
        Self::with_database_mode(db, path, false, reopen, registry, gameplay)
    }

    /// Opens a copy of the given database files, named as in a world's `db` folder. Nothing is read from or written to disk, and there is no level data.
    pub fn open_in_memory<N: AsRef<Path>>(name: impl Into<PathBuf>, files: impl IntoIterator<Item = (N, Vec<u8>)>, registry: &BlockRegistry, compression_level: u8) -> StorageResult<Self> {
        let files = MemFiles::from_named(files).map_err(database_error)?;
        let name = name.into();
        Self::open_files(name, files, registry, compression_level)
    }

    fn open_files(name: PathBuf, files: impl Files + Clone, registry: &BlockRegistry, compression_level: u8) -> StorageResult<Self> {
        let label = name.display().to_string();
        let reopen = Box::new(move || LevelDb::open_with(files.clone(), options(compression_level).label(label.clone())).map_err(database_error));
        Self::with_database(reopen()?, name, true, reopen, registry)
    }

    fn with_database(db: LevelDb, path: PathBuf, in_memory: bool, reopen: Reopen, registry: &BlockRegistry) -> StorageResult<Self> {
        Self::with_database_mode(db, path, in_memory, reopen, registry, false)
    }

    fn with_database_mode(mut db: LevelDb, path: PathBuf, in_memory: bool, reopen: Reopen, registry: &BlockRegistry, gameplay: bool) -> StorageResult<Self> {
        db.set_queue_writes(true);
        let opened = db.property(Property::NumFilesAtLevel(0));
        db.wait(opened).map_err(database_error)?;

        let (sink, reports) = unbounded();
        let (sender, requests) = unbounded();
        let codec = Arc::new(ChunkCodec::new(registry, sink));
        let queued_writes = Arc::new(AtomicUsize::new(0));
        let gameplay = gameplay.then(|| Arc::new(EpochPressure::default()));
        let driver = Driver::new(db, path.clone(), in_memory, reopen, codec.clone(), queued_writes.clone(), requests, reports, gameplay.clone());
        let handle = Arc::new(StorageHandle {
            path,
            in_memory,
            codec,
            requests: Mutex::new(Some(sender)),
            queued_writes,
            gameplay,
        });
        Ok(Self { handle, driver })
    }

    pub fn handle(&self) -> &Arc<StorageHandle> {
        &self.handle
    }

    pub fn is_abandoned(&self) -> bool {
        Arc::strong_count(&self.handle) == 1 && !self.has_work() && !self.driver.has_uncommitted() && !self.driver.has_pending_metadata()
    }

    pub fn load_chunk(&mut self, dimension: DimensionType, definition: DimensionDefinition, x: i32, z: i32) -> StorageResult<Option<Chunk>> {
        self.driver.load_chunk(dimension, definition, x, z)
    }

    pub fn load_entities(&mut self, dimension: DimensionType, x: i32, z: i32) -> StorageResult<Vec<nbtx::Value>> {
        self.driver.load_entities(dimension, x, z)
    }

    pub fn load_player(&mut self, uuid: &str) -> StorageResult<Option<PlayerData>> {
        let bytes = self.driver.get(player_key(uuid))?;
        self.decode_player(uuid, bytes)
    }

    pub fn chunk_positions(&mut self, dimension: DimensionType) -> StorageResult<Vec<(i32, i32)>> {
        self.driver.chunk_positions(dimension)
    }

    pub fn read_level_data(&mut self) -> StorageResult<Option<LevelData>> {
        self.driver.read_level_data()
    }

    pub fn write_level_data(&mut self, data: &LevelData) -> StorageResult<()> {
        self.driver.write_level_data(data)
    }

    pub fn pending_writes(&self) -> usize {
        self.queued_writes.load(Ordering::Relaxed) + self.driver.pending_writes()
    }

    pub fn write_failure(&self) -> Option<WriteFailure> {
        self.driver.write_failure()
    }

    pub fn has_work(&self) -> bool {
        self.driver.has_work()
    }

    pub fn drive_requests(&mut self, deadline: Instant) -> Drive {
        self.driver.drive_requests(deadline)
    }

    pub fn drive_jobs(&mut self, deadline: Instant) -> Drive {
        self.driver.drive_jobs(deadline)
    }

    pub fn hold(&mut self) {
        self.driver.hold();
    }

    pub fn release(&mut self) {
        self.driver.release();
    }

    pub fn is_held(&self) -> bool {
        self.driver.is_held()
    }

    pub fn hold_state(&self) -> HoldState {
        self.driver.hold_state()
    }

    pub fn schedule_compaction(&mut self) -> bool {
        self.driver.schedule_compaction()
    }

    pub fn is_compacting(&self) -> bool {
        self.driver.is_compacting()
    }

    pub fn flush_memtable(&mut self) -> bool {
        self.driver.flush_memtable()
    }

    pub fn flush_blocking(&mut self) -> StorageResult<()> {
        self.driver.flush_blocking()
    }

    pub fn compact_blocking(&mut self) -> StorageResult<()> {
        self.driver.compact_blocking()
    }

    pub fn close(&mut self) -> StorageResult<()> {
        self.handle.stop_requests();
        self.driver.release();
        self.driver.close()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::test_support::*;
    use crate::test_util::Lcg;
    use crate::world_state::WorldState;
    use glam::IVec3;
    use std::time::Duration;

    #[test]
    fn player_reads_answer_through_the_tasks_and_see_earlier_writes() {
        let world = TempWorld::new("player-read");
        let registry = registry();
        let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        let (reply, replies) = unbounded();
        storage.request_player("absent", reply.clone());
        let mut batch = WriteBatch::new();
        batch.put(player_key("present"), b"stored");
        storage.write(batch).unwrap();
        storage.request_player("present", reply);
        settle(&mut storage);
        assert_eq!(replies.try_recv().unwrap().unwrap(), None);
        assert_eq!(replies.try_recv().unwrap().unwrap(), Some(b"stored".to_vec()));
    }

    #[test]
    fn entity_loads_through_the_tasks_match_blocking_loads() {
        let world = TempWorld::new("entity-load");
        let registry = registry();
        let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        let actor = |id: i32| {
            let mut tag = nbtx::Compound::new();
            tag.insert("identifier".into(), nbtx::Value::String("minecraft:item".into()));
            tag.insert("Id".into(), nbtx::Value::Int(id));
            nbtx::Value::Compound(tag)
        };
        let entities = [(7, actor(7)), (9, actor(9))];
        let mut batch = ActorBatch::default();
        for (id, nbt) in &entities {
            batch.put_actor(*id, nbt).unwrap();
            batch.delete_actor(*id);
        }
        batch.put_chunk(DimensionType::Overworld, 1, -1, &[7, 9, 11]);
        storage.write_actors(batch).unwrap();
        let (reply, replies) = unbounded();
        storage.request_entities(DimensionType::Overworld, 1, -1, reply.clone());
        storage.request_entities(DimensionType::Overworld, 5, 5, reply);
        settle(&mut storage);
        let mut answers: Vec<EntitiesResult> = replies.try_iter().collect();
        answers.sort_by_key(|(_, x, ..)| *x);
        let [(first, 1, -1, loaded), (second, 5, 5, empty)] = <[EntitiesResult; 2]>::try_from(answers).unwrap() else {
            panic!("unexpected chunks");
        };
        assert_eq!((first, second), (DimensionType::Overworld, DimensionType::Overworld));
        let loaded = loaded.unwrap().actors;
        assert_eq!(loaded, entities.map(|(id, nbt)| (id, Some(nbt))), "an actor without data is left out");
        let blocking = storage.load_entities(DimensionType::Overworld, 1, -1).unwrap();
        assert_eq!(loaded.into_iter().filter_map(|(_, nbt)| nbt).collect::<Vec<_>>(), blocking);
        assert!(empty.unwrap().actors.is_empty());
    }

    #[test]
    fn closed_and_dropped_storage_handles_reject_nonempty_writes() {
        let registry = registry();
        for explicitly_closed in [true, false] {
            let world = TempWorld::new(if explicitly_closed { "closed-write" } else { "dropped-write" });
            let mut storage = Some(LevelStorage::open(&world.0, &registry, 4).unwrap());
            let handle = storage.as_ref().unwrap().handle().clone();
            let dimension = DimensionType::Overworld;
            let chunk = stone_chunk(&registry, 7);
            storage.as_ref().unwrap().put(player_key("queued-before-close"), b"before".to_vec());
            if explicitly_closed {
                storage.as_mut().unwrap().close().unwrap();
                // Unlike dropping the Driver, explicit close leaves its Receiver allocated.
            } else {
                drop(storage.take());
            }

            assert!(handle.save_chunk(dimension, &chunk, 0).is_err());
            assert!(handle.save_player("late", &sample_player()).is_err());
            let mut batch = ActorBatch::default();
            batch.put_chunk(dimension, 7, 0, &[1]);
            assert!(handle.write_actors(batch).is_err());
            assert_eq!(handle.queued_writes.load(Ordering::Relaxed), 0);
            let (reply, responses) = unbounded();
            handle.request_entities(dimension, 7, 0, reply);
            assert!(responses.try_recv().unwrap().3.is_err());

            drop(storage);
            let mut reopened = LevelStorage::open(&world.0, &registry, 4).unwrap();
            assert_eq!(reopened.get(&player_key("queued-before-close")).unwrap(), Some(b"before".to_vec()));
            assert!(reopened.get(&player_key("late")).unwrap().is_none());
            assert!(reopened.load_chunk(dimension, dimension.definition(), 7, 0).unwrap().is_none());
            assert!(reopened.load_entities(dimension, 7, 0).unwrap().is_empty());
        }
    }

    #[test]
    fn an_unreadable_actor_does_not_hide_the_others() {
        let world = TempWorld::new("unreadable-actor");
        let mut storage = LevelStorage::open(&world.0, &registry(), 4).unwrap();
        let actor = nbtx::Value::Compound(nbtx::Compound::new());
        let mut batch = ActorBatch::default();
        storage.put(actor_key(&7i64.to_le_bytes()), b"broken".to_vec());
        batch.put_actor(9, &actor).unwrap();
        batch.put_chunk(DimensionType::Overworld, 1, -1, &[7, 9]);
        storage.write_actors(batch).unwrap();
        let (reply, replies) = unbounded();
        storage.request_entities(DimensionType::Overworld, 1, -1, reply);
        settle(&mut storage);

        let loaded = replies.try_recv().unwrap().3.unwrap();
        assert_eq!(loaded.actors, [(7, None), (9, Some(actor.clone()))]);
        let mut save = ActorBatch::default();
        save.put_actor(9, &actor).unwrap();
        save.put_chunk(DimensionType::Overworld, 1, -1, &[7, 9]);
        storage.write_actors(save).unwrap();
        storage.flush_blocking().unwrap();
        assert_eq!(storage.get(&actor_key(&7i64.to_le_bytes())).unwrap(), Some(b"broken".to_vec()));
        assert_eq!(storage.get(&digp_key(0, 1, -1)).unwrap(), Some([7i64.to_le_bytes(), 9i64.to_le_bytes()].concat()));
    }

    #[test]
    fn six_healthy_actors_can_be_saved_without_replacing_two_unreadable_records() {
        let world = TempWorld::new("actor-salvage-reopen");
        let mut storage = LevelStorage::open(&world.0, &registry(), 4).unwrap();
        let dim = DimensionType::Overworld;
        let ids: Vec<i64> = (0..8).collect();
        let bad = [2i64, 6];
        let nbt = |v| nbtx::Value::Compound(nbtx::Compound::from_iter([("value".into(), nbtx::Value::Int(v))]));
        let mut batch = ActorBatch::default();
        for &id in &ids {
            if bad.contains(&id) {
                storage.put(actor_key(&id.to_le_bytes()), vec![0xff, id as u8]);
            } else {
                batch.put_actor(id, &nbt(id as i32)).unwrap();
            }
        }
        batch.put_chunk(dim, 1, -1, &ids);
        storage.write_actors(batch).unwrap();
        let (reply, replies) = unbounded();
        storage.request_entities(dim, 1, -1, reply);
        settle(&mut storage);
        let loaded = replies.try_recv().unwrap().3.unwrap();
        assert_eq!(loaded.actors.iter().filter(|(_, nbt)| nbt.is_some()).count(), 6);
        let mut updated = ActorBatch::default();
        for &(id, ref value) in &loaded.actors {
            assert_eq!(value.is_none(), bad.contains(&id));
            if value.is_some() {
                updated.put_actor(id, &nbt(19)).unwrap();
            }
        }
        updated.put_chunk(dim, 1, -1, &loaded.actors.iter().map(|(id, _)| *id).collect::<Vec<_>>());
        storage.write_actors(updated).unwrap();
        storage.close().unwrap();
        drop(storage);
        let mut reopened = LevelStorage::open(&world.0, &registry(), 4).unwrap();
        for id in bad {
            assert_eq!(reopened.get(&actor_key(&id.to_le_bytes())).unwrap(), Some(vec![0xff, id as u8]));
        }
        assert_eq!(reopened.get(&digp_key(dim.id(), 1, -1)).unwrap(), Some(ids.into_iter().flat_map(i64::to_le_bytes).collect()));
        assert_eq!(reopened.load_entities(dim, 1, -1).unwrap(), vec![nbt(19); 6]);
    }

    #[test]
    fn actors_in_a_damaged_table_do_not_hide_the_readable_ones() {
        let world = TempWorld::new("damaged-actors");
        let mut storage = LevelStorage::open(&world.0, &registry(), 4).unwrap();
        let mut random = Lcg::new(3);
        let mut batch = ActorBatch::default();
        for id in 0..8 {
            let noise = (0..20_000).map(|_| random.below(16) as u8).collect();
            batch
                .put_actor(id, &nbtx::Value::Compound(nbtx::Compound::from_iter([("noise".into(), nbtx::Value::ByteArray(noise))])))
                .unwrap();
        }
        batch.put_chunk(DimensionType::Overworld, 1, -1, &(0..8).collect::<Vec<_>>());
        storage.write_actors(batch).unwrap();
        storage.close().unwrap();
        drop(storage);
        damage_table(&world);

        let mut storage = LevelStorage::open(&world.0, &registry(), 4).unwrap();
        let (reply, replies) = unbounded();
        storage.request_entities(DimensionType::Overworld, 1, -1, reply);
        settle(&mut storage);

        let loaded = replies.try_recv().unwrap().3.unwrap();
        let readable = loaded.actors.iter().filter(|(_, nbt)| nbt.is_some()).count();
        assert!(readable > 0 && readable < 8, "the damaged table affects some but not all actors");
        assert_eq!(loaded.actors.iter().map(|(id, _)| *id).collect::<Vec<_>>(), (0..8).collect::<Vec<_>>());
        assert_eq!(storage.load_entities(DimensionType::Overworld, 1, -1).unwrap().len(), readable);
    }

    #[test]
    fn a_database_without_current_is_refused_unless_its_logs_hold_everything() {
        let world = TempWorld::new("no-current");
        let registry = registry();
        let (db, current) = (world.0.join("db"), world.0.join("db/CURRENT"));
        let storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        storage.put(player_key("someone"), b"stored".to_vec());
        drop(storage);

        std::fs::remove_file(&current).unwrap();
        let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        assert_eq!(storage.get(&player_key("someone")).unwrap(), Some(b"stored".to_vec()));
        storage.close().unwrap();
        drop(storage);

        let files = || {
            let mut names: Vec<_> = std::fs::read_dir(&db).unwrap().map(|entry| entry.unwrap().file_name()).collect();
            names.sort();
            names
        };
        let named = std::fs::read(&current).unwrap();
        std::fs::remove_file(&current).unwrap();
        let before = files();
        assert!(LevelStorage::open(&world.0, &registry, 4).is_err());
        assert_eq!(files(), before);

        std::fs::write(&current, named).unwrap();
        let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        assert_eq!(storage.get(&player_key("someone")).unwrap(), Some(b"stored".to_vec()));
    }

    #[test]
    fn flushing_the_memtable_writes_a_table_and_keeps_the_chunk() {
        let world = TempWorld::new("flush-memtable");
        let registry = registry();
        let stone = registry.get_block_id("minecraft:stone").unwrap();
        let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        let tables = |path: &Path| {
            std::fs::read_dir(path.join("db"))
                .unwrap()
                .filter(|entry| entry.as_ref().unwrap().path().extension().is_some_and(|extension| extension == "ldb"))
                .count()
        };
        let mut chunk = Chunk::new(0, 0, -4, 24, registry.air().raw(), 1);
        chunk.set_block(1, 2, 3, 0, stone.raw());
        storage.save_chunk(DimensionType::Overworld, &chunk, 0).unwrap();
        assert_eq!(tables(&world.0), 0);

        assert!(storage.flush_memtable());
        assert!(!storage.flush_memtable(), "one flush at a time");
        settle(&mut storage);
        assert_eq!(tables(&world.0), 1);
        let loaded = storage
            .load_chunk(DimensionType::Overworld, DimensionType::Overworld.definition(), 0, 0)
            .unwrap()
            .expect("chunk was saved");
        assert_eq!(loaded.get_block(1, 2, 3, 0), Some(stone.raw()));
    }

    fn reopened_reads(world: &TempWorld, registry: &BlockRegistry, chunks: &[Chunk], uuid: &str) {
        let mut storage = LevelStorage::open(&world.0, registry, 4).unwrap();
        for original in chunks {
            let loaded = storage
                .load_chunk(DimensionType::Overworld, DimensionType::Overworld.definition(), original.x, original.z)
                .unwrap()
                .expect("chunk survived the drop");
            assert_same(&loaded, original);
        }
        let (reply, replies) = unbounded();
        storage.request_player(uuid, reply);
        settle(&mut storage);
        assert!(replies.try_recv().unwrap().unwrap().is_some(), "player survived the drop");
    }

    fn sample_player() -> PlayerData {
        PlayerData::from_nbt(&nbtx::Value::Compound(nbtx::Compound::new())).unwrap()
    }

    fn sample_chunks(registry: &BlockRegistry) -> Vec<Chunk> {
        let blocks = pool(registry, 20);
        let mut rng = Lcg::new(11);
        (0..3).map(|i| filled_chunk(&mut rng, registry.air().raw(), &blocks, &[1, 2, 7], i, i + 1)).collect()
    }

    #[test]
    fn writes_that_were_driven_to_completion_survive_dropping_without_close() {
        let world = TempWorld::new("drop-driven");
        let registry = registry();
        let chunks = sample_chunks(&registry);
        {
            let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
            for chunk in &chunks {
                storage.save_chunk(DimensionType::Overworld, chunk, 0).unwrap();
            }
            storage.save_player("steve", &sample_player()).unwrap();
            while storage.pending_writes() > 0 {
                storage.drive_requests(Instant::now() + Duration::from_millis(5));
                storage.drive_jobs(Instant::now() + Duration::from_millis(5));
            }
        }
        reopened_reads(&world, &registry, &chunks, "steve");
    }

    #[test]
    fn writes_still_queued_are_submitted_when_the_storage_is_dropped() {
        let world = TempWorld::new("drop-queued");
        let registry = registry();
        let chunks = sample_chunks(&registry);
        {
            let storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
            for chunk in &chunks {
                storage.save_chunk(DimensionType::Overworld, chunk, 0).unwrap();
            }
            storage.save_player("steve", &sample_player()).unwrap();
            assert_eq!(storage.pending_writes(), 4);
        }
        reopened_reads(&world, &registry, &chunks, "steve");
    }

    #[test]
    fn an_unreadable_player_record_is_backed_up_before_it_can_be_overwritten() {
        let world = TempWorld::new("corrupt-player");
        let registry = registry();
        let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        let read_and_decode = |storage: &mut LevelStorage| {
            let (reply, replies) = unbounded();
            storage.request_player("someone", reply);
            settle(storage);
            storage.decode_player("someone", replies.try_recv().unwrap().unwrap())
        };
        storage.put(player_key("someone"), vec![1, 2, 3]);
        assert!(read_and_decode(&mut storage).is_err());
        storage.put(player_key("someone"), vec![4]);
        assert!(read_and_decode(&mut storage).is_err());
        settle(&mut storage);
        assert_eq!(storage.get(&corrupt_player_key("someone")).unwrap(), Some(vec![1, 2, 3]));
    }

    fn hold_settled(storage: &mut LevelStorage) -> HoldState {
        storage.hold();
        let deadline = Instant::now() + Duration::from_secs(10);
        while storage.hold_state() == HoldState::Saving && Instant::now() < deadline {
            storage.drive_requests(Instant::now() + Duration::from_millis(5));
            storage.drive_jobs(Instant::now() + Duration::from_millis(5));
        }
        storage.hold_state()
    }

    fn level_data(name: &str) -> LevelData {
        LevelData {
            name: name.into(),
            seed: 1,
            spawn: IVec3::ZERO,
            start_count: 0,
            generator: None,
            chorus: nbtx::Compound::new(),
            state: WorldState::default(),
        }
    }

    fn stone_chunk(registry: &BlockRegistry, x: i32) -> Chunk {
        let mut chunk = Chunk::new(x, 0, -4, 24, registry.air().raw(), 1);
        chunk.set_block(1, 10, 1, 0, registry.get_block_id("minecraft:stone").unwrap().raw());
        chunk
    }

    fn stone_at(storage: &mut LevelStorage, x: i32) -> bool {
        let overworld = DimensionType::Overworld;
        storage.load_chunk(overworld, overworld.definition(), x, 0).unwrap().is_some()
    }

    fn drive_until(storage: &mut LevelStorage, done: impl Fn(&LevelStorage) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !done(storage) {
            assert!(Instant::now() < deadline, "still waiting");
            settle_briefly(storage);
        }
    }

    fn on_full_disk(disk: &FullDisk) -> LevelStorage {
        LevelStorage::open_files("full-disk".into(), disk.clone(), &registry(), 4).unwrap()
    }

    #[test]
    fn writes_that_failed_are_kept_and_written_once_the_disk_has_space_again() {
        let registry = registry();
        let overworld = DimensionType::Overworld;
        let disk = FullDisk::default();
        LevelStorage::create_files(&disk);
        let mut storage = on_full_disk(&disk);
        storage.save_chunk(overworld, &stone_chunk(&registry, 0), 0).unwrap();
        storage.flush_blocking().unwrap();
        assert!(storage.write_failure().is_none());

        disk.set_full(true);
        storage.save_chunk(overworld, &stone_chunk(&registry, 1), 0).unwrap();
        let (reply, replies) = unbounded();
        storage.request_chunk(overworld, overworld.definition(), 1, 0, reply);
        drive_until(&mut storage, |_| !replies.is_empty());
        assert!(replies.try_recv().unwrap().2.unwrap().is_some(), "a read after the failed write sees it");
        storage.save_chunk(overworld, &stone_chunk(&registry, 2), 0).unwrap();
        drive_until(&mut storage, |storage| storage.write_failure().is_some_and(|failure| failure.chunks == 2));
        assert!(storage.flush_blocking().is_err(), "the failure is not forgotten");
        assert!(!storage.is_abandoned());

        disk.set_full(false);
        storage.flush_blocking().unwrap();
        assert!(storage.write_failure().is_none());
        assert_eq!(storage.pending_writes(), 0);
        assert!((0..3).all(|x| stone_at(&mut storage, x)));
        storage.close().unwrap();
        drop(storage);
        let mut reopened = on_full_disk(&disk);
        assert!((0..3).all(|x| stone_at(&mut reopened, x)));
    }

    #[test]
    fn a_read_from_before_a_failed_write_sees_it_after_the_database_was_opened_again() {
        let disk = FullDisk::default();
        LevelStorage::create_files(&disk);
        let mut storage = on_full_disk(&disk);
        storage.put(player_key("someone"), b"old".to_vec());
        storage.flush_blocking().unwrap();
        disk.set_full(true);
        storage.put(player_key("someone"), b"new".to_vec());
        let (reply, replies) = unbounded();
        storage.request_player("someone", reply);
        assert!(storage.flush_blocking().is_err());

        disk.set_full(false);
        storage.flush_blocking().unwrap();
        settle(&mut storage);
        assert_eq!(replies.try_recv().unwrap().unwrap(), Some(b"new".to_vec()));
    }

    #[test]
    fn actor_batches_recover_in_order_with_their_index_and_deletions() {
        let disk = FullDisk::default();
        LevelStorage::create_files(&disk);
        let mut storage = on_full_disk(&disk);
        let dim = DimensionType::Overworld;
        let nbt = |id| nbtx::Value::Compound(nbtx::Compound::from_iter([("id".into(), nbtx::Value::Int(id))]));
        let mut initial = ActorBatch::default();
        initial.put_actor(1, &nbt(1)).unwrap();
        initial.put_chunk(dim, 0, 0, &[1]);
        storage.write_actors(initial).unwrap();
        storage.flush_blocking().unwrap();
        disk.set_full(true);
        let mut first = ActorBatch::default();
        first.put_actor(1, &nbt(11)).unwrap();
        first.put_actor(2, &nbt(2)).unwrap();
        first.put_chunk(dim, 0, 0, &[1, 2]);
        storage.write_actors(first).unwrap();
        drive_until(&mut storage, |s| s.write_failure().is_some());
        let mut update = ActorBatch::default();
        update.delete_actor(1);
        update.put_actor(2, &nbt(22)).unwrap();
        update.put_chunk(dim, 0, 0, &[]);
        update.put_chunk(dim, 2, 2, &[2]);
        storage.write_actors(update).unwrap();
        let (reply, replies) = unbounded();
        storage.request_entities(dim, 2, 2, reply);
        drive_until(&mut storage, |_| !replies.is_empty());
        assert_eq!(replies.try_recv().unwrap().3.unwrap().actors, [(2, Some(nbt(22)))]);
        assert!(storage.flush_blocking().is_err(), "an in-memory actor is not a durable save");
        disk.set_full(false);
        storage.close().unwrap();
        drop(storage);
        let mut reopened = on_full_disk(&disk);
        assert_eq!(reopened.get(&actor_key(&1i64.to_le_bytes())).unwrap(), None);
        assert!(reopened.load_entities(dim, 0, 0).unwrap().is_empty());
        assert_eq!(reopened.load_entities(dim, 2, 2).unwrap(), [nbt(22)]);
    }

    #[test]
    fn permanent_failure_is_reported_by_close_and_never_recorded_as_durable() {
        let disk = FullDisk::default();
        LevelStorage::create_files(&disk);
        let mut storage = on_full_disk(&disk);
        disk.set_full(true);
        storage.put(player_key("unwritten"), b"pending".to_vec());
        assert!(storage.flush_blocking().is_err());
        assert!(storage.write_failure().is_some_and(|failure| failure.records == 1));
        assert!(storage.close().is_err(), "a permanent disk failure must not report a clean shutdown");
        drop(storage);
        disk.set_full(false);
        assert_eq!(on_full_disk(&disk).get(&player_key("unwritten")).unwrap(), None);
    }

    #[test]
    fn partial_actor_index_is_not_reinterpreted_as_a_complete_list() {
        let world = TempWorld::new("partial-actor-index");
        let mut storage = LevelStorage::open(&world.0, &registry(), 4).unwrap();
        let dim = DimensionType::Overworld;
        let key = digp_key(dim.id(), 1, -1);
        let index = [9i64.to_le_bytes().as_slice(), &[0xab]].concat();
        storage.put(key.clone(), index.clone());
        let (reply, replies) = unbounded();
        storage.request_entities(dim, 1, -1, reply);
        settle(&mut storage);
        assert!(matches!(replies.try_recv().unwrap().3, Err(StorageError::Malformed("actor ID list"))));
        assert!(storage.load_entities(dim, 1, -1).is_err());
        assert_eq!(storage.get(&key).unwrap(), Some(index));
    }

    #[test]
    fn closing_tries_again_after_an_attempt_that_failed_before_there_was_space() {
        let disk = FullDisk::default();
        LevelStorage::create_files(&disk);
        let mut storage = on_full_disk(&disk);
        disk.set_full(true);
        storage.put(player_key("someone"), b"stored".to_vec());
        assert!(storage.flush_blocking().is_err());
        storage.driver.leave_failed_attempt();

        disk.set_full(false);
        storage.close().unwrap();
        assert_eq!(on_full_disk(&disk).get(&player_key("someone")).unwrap(), Some(b"stored".to_vec()));
    }

    #[test]
    fn closing_writes_what_is_left_without_asking_for_spare_space() {
        let registry = registry();
        let disk = FullDisk::default();
        LevelStorage::create_files(&disk);
        let files = disk.clone();
        let reopen = Box::new(move || LevelDb::open_with(files.clone(), options(4)).map_err(database_error));
        let missing = std::env::temp_dir().join("chorus-level-test-no-spare-space");
        let mut storage = LevelStorage::with_database(reopen().unwrap(), missing, false, reopen, &registry).unwrap();
        disk.set_full(true);
        storage.save_chunk(DimensionType::Overworld, &stone_chunk(&registry, 0), 0).unwrap();
        assert!(storage.flush_blocking().is_err());

        disk.set_full(false);
        assert!(storage.flush_blocking().is_err(), "the test file can't be written");
        storage.close().unwrap();
        assert!(stone_at(&mut on_full_disk(&disk), 0));
    }

    #[test]
    fn a_chunk_load_waits_while_the_database_cannot_be_opened_again() {
        let registry = registry();
        let overworld = DimensionType::Overworld;
        let disk = FullDisk::default();
        LevelStorage::create_files(&disk);
        let mut storage = on_full_disk(&disk);
        storage.save_chunk(overworld, &stone_chunk(&registry, 0), 0).unwrap();
        storage.flush_blocking().unwrap();
        disk.set_full(true);
        storage.save_chunk(overworld, &stone_chunk(&registry, 1), 0).unwrap();
        assert!(storage.flush_blocking().is_err());

        let (reply, replies) = unbounded();
        storage.request_chunk(overworld, overworld.definition(), 0, 0, reply);
        settle_briefly(&mut storage);
        assert!(replies.is_empty(), "an error would have the chunk generated anew");
        disk.set_full(false);
        storage.flush_blocking().unwrap();
        drive_until(&mut storage, |_| !replies.is_empty());
        assert!(replies.try_recv().unwrap().2.unwrap().is_some());
        assert!(stone_at(&mut storage, 1));
    }

    #[test]
    fn listed_files_have_the_length_written_so_far_while_the_database_is_open() {
        let world = TempWorld::new("listed-lengths");
        let registry = registry();
        let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        storage.save_chunk(DimensionType::Overworld, &stone_chunk(&registry, 0), 0).unwrap();
        storage.flush_blocking().unwrap();
        for (path, length) in storage.files().unwrap() {
            assert_eq!(std::fs::read(&path).unwrap().len() as u64, length, "{}", path.display());
        }
    }

    #[test]
    fn a_held_storage_keeps_its_writes_in_memory_until_it_is_released() {
        let world = TempWorld::new("hold");
        let registry = registry();
        let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        storage.write_level_data(&level_data("before")).unwrap();
        storage.save_chunk(DimensionType::Overworld, &stone_chunk(&registry, 0), 0).unwrap();
        assert_eq!(storage.hold_state(), HoldState::Released);

        assert_eq!(hold_settled(&mut storage), HoldState::Ready);
        assert_eq!(storage.pending_writes(), 0);
        let files = storage.files().unwrap();
        assert!(files.iter().any(|(path, _)| path.ends_with("level.dat")));
        assert!(files.iter().all(|(path, _)| !path.ends_with("LOCK")));

        storage.save_chunk(DimensionType::Overworld, &stone_chunk(&registry, 1), 0).unwrap();
        settle_briefly(&mut storage);
        storage.flush_blocking().unwrap();
        storage.write_level_data(&level_data("during")).unwrap();
        assert!(storage.pending_writes() > 0);
        assert_eq!(storage.files().unwrap(), files);
        assert_eq!(storage.read_level_data().unwrap().unwrap().name, "during");
        assert!(storage.load_chunk(DimensionType::Overworld, DimensionType::Overworld.definition(), 1, 0).unwrap().is_some());

        storage.release();
        assert_eq!(storage.hold_state(), HoldState::Released);
        storage.flush_blocking().unwrap();
        assert_eq!(storage.pending_writes(), 0);
        assert_ne!(storage.files().unwrap(), files);
        drop(storage);
        let mut reopened = LevelStorage::open(&world.0, &registry, 4).unwrap();
        assert_eq!(reopened.read_level_data().unwrap().unwrap().name, "during");
        assert!(reopened.load_chunk(DimensionType::Overworld, DimensionType::Overworld.definition(), 1, 0).unwrap().is_some());
    }

    fn settle_briefly(storage: &mut LevelStorage) {
        for _ in 0..4 {
            storage.drive_requests(Instant::now() + Duration::from_millis(1));
            storage.drive_jobs(Instant::now() + Duration::from_millis(1));
        }
    }

    #[test]
    fn compaction_waits_until_the_hold_is_released() {
        let world = TempWorld::new("hold-compaction");
        let registry = registry();
        let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        storage.save_chunk(DimensionType::Overworld, &stone_chunk(&registry, 0), 0).unwrap();
        assert_eq!(hold_settled(&mut storage), HoldState::Ready);
        let files = storage.files().unwrap();

        assert!(storage.schedule_compaction());
        settle_briefly(&mut storage);
        storage.compact_blocking().unwrap();
        assert!(storage.is_compacting());
        assert_eq!(storage.hold_state(), HoldState::Ready);
        assert_eq!(storage.files().unwrap(), files);

        storage.release();
        settle(&mut storage);
        assert!(!storage.is_compacting());
        assert_ne!(storage.files().unwrap(), files);
    }

    #[test]
    fn a_hold_during_a_compaction_is_ready_once_the_files_stopped_changing() {
        let world = TempWorld::new("hold-running-compaction");
        let registry = registry();
        let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        for x in 0..8 {
            storage.save_chunk(DimensionType::Overworld, &stone_chunk(&registry, x), 0).unwrap();
        }
        storage.flush_blocking().unwrap();
        assert!(storage.schedule_compaction());
        storage.drive_requests(Instant::now() + Duration::from_millis(1));

        assert_eq!(hold_settled(&mut storage), HoldState::Ready);
        let files = storage.files().unwrap();
        for x in 0..200 {
            assert!(storage.load_chunk(DimensionType::Overworld, DimensionType::Overworld.definition(), x % 8, 0).unwrap().is_some());
        }
        settle_briefly(&mut storage);
        assert_eq!(storage.files().unwrap(), files);
    }

    #[test]
    fn a_storage_opens_from_file_contents_without_touching_the_disk() {
        let registry = registry();
        let world = TempWorld::new("in-memory");
        let overworld = DimensionType::Overworld;
        let mut stored = LevelStorage::open(&world.0, &registry, 6).unwrap();
        stored.save_chunk(overworld, &stone_chunk(&registry, 3), 0).unwrap();
        stored.close().unwrap();
        drop(stored);
        let files: Vec<_> = std::fs::read_dir(world.0.join("db"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .map(|path| (path.file_name().unwrap().to_owned(), std::fs::read(&path).unwrap()))
            .collect();
        std::fs::remove_dir_all(&world.0).unwrap();

        let mut opened = LevelStorage::open_in_memory(&world.0, files, &registry, 6).unwrap();
        let read = opened.load_chunk(overworld, overworld.definition(), 3, 0).unwrap().expect("the chunk");
        assert_same(&read, &stone_chunk(&registry, 3));
        opened.save_chunk(overworld, &stone_chunk(&registry, 4), 0).unwrap();
        opened.write_level_data(&level_data("memory")).unwrap();
        opened.flush_blocking().unwrap();
        let mut positions = opened.chunk_positions(overworld).unwrap();
        positions.sort_unstable();
        assert_eq!(positions, [(3, 0), (4, 0)]);
        assert!(opened.read_level_data().unwrap().is_none());
        assert!(opened.files().unwrap().is_empty());
        drop(opened);
        assert!(!world.0.exists());

        let empty: [(&str, Vec<u8>); 0] = [];
        assert!(LevelStorage::open_in_memory("empty", empty, &registry, 6).is_err());
    }

    #[test]
    fn chunk_positions_list_the_saved_chunks_of_one_dimension() {
        let world = TempWorld::new("chunk-positions");
        let registry = registry();
        let mut storage = LevelStorage::open(&world.0, &registry, 4).unwrap();
        let air = registry.air().raw();
        for (x, z) in [(0, 0), (-3, 7)] {
            storage.save_chunk(DimensionType::Overworld, &Chunk::new(x, z, -4, 24, air, 1), 0).unwrap();
        }
        storage.save_chunk(DimensionType::Nether, &Chunk::new(5, 5, 0, 8, air, 1), 0).unwrap();
        storage.flush_blocking().unwrap();
        storage.save_chunk(DimensionType::Overworld, &Chunk::new(1, -1, -4, 24, air, 1), 0).unwrap();
        let mut overworld = storage.chunk_positions(DimensionType::Overworld).unwrap();
        overworld.sort_unstable();
        assert_eq!(overworld, [(-3, 7), (0, 0), (1, -1)]);
        assert_eq!(storage.chunk_positions(DimensionType::Nether).unwrap(), [(5, 5)]);
    }

    fn epoch_actor(marker: i32) -> nbtx::Value {
        nbtx::Value::Compound(nbtx::Compound::from_iter([("marker".into(), nbtx::Value::Int(marker))]))
    }

    fn stage_epoch_state(storage: &LevelStorage, registry: &BlockRegistry, marker: u8) {
        let mut actor = ActorBatch::default();
        actor.put_actor(41, &epoch_actor(i32::from(marker))).unwrap();
        actor.put_chunk(DimensionType::Overworld, 0, 0, &[41]);
        storage.write_actors(actor).unwrap();
        let mut player = sample_player();
        player.selected_slot = marker;
        storage.save_player("epoch-player", &player).unwrap();
        let mut chunk = stone_chunk(registry, 0);
        let block = if marker == 1 { "minecraft:stone" } else { "minecraft:dirt" };
        chunk.set_block(1, 10, 1, 0, registry.get_block_id(block).unwrap().raw());
        storage.save_chunk(DimensionType::Overworld, &chunk, 0).unwrap();
    }

    fn assert_epoch_state(storage: &mut LevelStorage, registry: &BlockRegistry, marker: u8) {
        assert_eq!(storage.load_player("epoch-player").unwrap().unwrap().selected_slot, marker);
        assert_eq!(storage.load_entities(DimensionType::Overworld, 0, 0).unwrap(), [epoch_actor(i32::from(marker))]);
        let chunk = storage.load_chunk(DimensionType::Overworld, DimensionType::Overworld.definition(), 0, 0).unwrap().unwrap();
        let block = if marker == 1 { "minecraft:stone" } else { "minecraft:dirt" };
        assert_eq!(chunk.get_block(1, 10, 1, 0), Some(registry.get_block_id(block).unwrap().raw()));
    }

    fn commit_gameplay(storage: &mut LevelStorage) {
        let receipt = storage.commit_epoch().unwrap();
        storage.flush_blocking().unwrap();
        receipt.try_recv().unwrap().unwrap();
    }

    #[test]
    fn gameplay_staging_reads_latest_but_flush_and_close_do_not_publish_it() {
        let world = TempWorld::new("gameplay-stage-close");
        let registry = registry();
        let mut storage = LevelStorage::open_gameplay(&world.0, &registry, 4).unwrap();
        assert!(storage.is_gameplay());
        stage_epoch_state(&storage, &registry, 1);
        commit_gameplay(&mut storage);
        stage_epoch_state(&storage, &registry, 2);
        storage.flush_memtable();
        // Flush may drive committed DB jobs, never advance an incomplete epoch.
        assert_epoch_state(&mut storage, &registry, 2);
        assert!(storage.flush_blocking().is_err());
        assert!(storage.close().is_err());
        drop(storage);
        let mut reopened = LevelStorage::open(&world.0, &registry, 4).unwrap();
        assert!(!reopened.is_gameplay());
        assert!(reopened.commit_epoch().is_err());
        assert_epoch_state(&mut reopened, &registry, 1);
    }

    #[test]
    fn gameplay_hold_requires_complete_epoch_and_release_does_not_commit_staged_data() {
        let world = TempWorld::new("gameplay-hold");
        let registry = registry();
        let mut storage = LevelStorage::open_gameplay(&world.0, &registry, 4).unwrap();
        stage_epoch_state(&storage, &registry, 1);
        assert_eq!(hold_settled(&mut storage), HoldState::Failed);
        storage.release();
        let receipt = storage.commit_epoch().unwrap();
        assert_eq!(hold_settled(&mut storage), HoldState::Ready);
        receipt.try_recv().unwrap().unwrap();
        stage_epoch_state(&storage, &registry, 2);
        let rejected = storage.commit_epoch().unwrap();
        drive_until(&mut storage, |_| !rejected.is_empty());
        assert!(rejected.try_recv().unwrap().is_err());
        assert_epoch_state(&mut storage, &registry, 2);
        storage.release();
        assert!(storage.flush_blocking().is_err());
        assert!(storage.close().is_err());
        drop(storage);
        assert_epoch_state(&mut LevelStorage::open(&world.0, &registry, 4).unwrap(), &registry, 1);
    }

    #[test]
    fn gameplay_failed_complete_epoch_retries_without_later_stage() {
        let disk = FullDisk::default();
        LevelStorage::create_files(&disk);
        let files = disk.clone();
        let reopen = Box::new(move || LevelDb::open_with(files.clone(), options(4)).map_err(database_error));
        let registry = registry();
        let mut storage = LevelStorage::with_database_mode(reopen().unwrap(), "epoch-test".into(), true, reopen, &registry, true).unwrap();
        stage_epoch_state(&storage, &registry, 1);
        commit_gameplay(&mut storage);
        disk.set_full(true);
        stage_epoch_state(&storage, &registry, 2);
        let failed = storage.commit_epoch().unwrap();
        assert!(storage.flush_blocking().is_err());
        assert!(failed.try_recv().unwrap().is_err());
        // Later incomplete stage must survive in process and must never join
        // the earlier complete epoch's recovery transaction.
        stage_epoch_state(&storage, &registry, 3);
        disk.set_full(false);
        assert!(storage.flush_blocking().is_err(), "the later incomplete epoch must not be published by retry");
        assert!(storage.write_failure().is_none(), "the earlier complete epoch should have recovered");
        assert_epoch_state(&mut storage, &registry, 3);
        assert!(storage.close().is_err());
        drop(storage);
        assert_epoch_state(&mut on_full_disk(&disk), &registry, 2);
    }

    #[test]
    fn gameplay_metadata_failure_is_distinct_from_database_commit_and_can_retry() {
        let world = TempWorld::new("gameplay-meta");
        let registry = registry();
        let mut storage = LevelStorage::open_gameplay(&world.0, &registry, 4).unwrap();
        storage.write_level_data(&level_data("initial")).unwrap();
        stage_epoch_state(&storage, &registry, 1);
        storage.save_level_data(level_data("checkpoint")).unwrap();
        // A directory at the temporary metadata path makes just the separate
        // metadata write fail while the DB's native WAL can still succeed.
        let obstruction = world.0.join("level.dat.tmp");
        std::fs::create_dir(&obstruction).unwrap();
        let receipt = storage.commit_epoch().unwrap();
        assert!(storage.flush_blocking().is_err());
        assert!(receipt.try_recv().unwrap().is_err());
        assert!(storage.write_failure().is_some());
        assert_epoch_state(&mut storage, &registry, 1);
        std::fs::remove_dir(&obstruction).unwrap();
        storage.flush_blocking().unwrap();
        storage.close().unwrap();
        drop(storage);
        let mut reopened = LevelStorage::open(&world.0, &registry, 4).unwrap();
        assert_eq!(reopened.read_level_data().unwrap().unwrap().name, "checkpoint");
        assert_epoch_state(&mut reopened, &registry, 1);
    }

    #[test]
    fn gameplay_crash_reopens_only_complete_epochs() {
        // The same test binary runs this branch in a disposable child. A real
        // process kill skips Rust destructors and LevelStorage::close.
        const ENV: &str = "CHORUS_GAMEPLAY_EPOCH_TEST_CHILD";
        let registry = registry();
        if let Some(path) = std::env::var_os(ENV) {
            let path = PathBuf::from(path);
            let mut storage = LevelStorage::open_gameplay(&path, &registry, 4).unwrap();
            stage_epoch_state(&storage, &registry, 1);
            commit_gameplay(&mut storage);
            stage_epoch_state(&storage, &registry, 2);
            if std::env::var_os("CHORUS_GAMEPLAY_EPOCH_TEST_COMMIT").is_some() {
                commit_gameplay(&mut storage);
            } else {
                // Exercise arbitrary driver progress and reads without a
                // save marker; no incomplete state may reach the disk.
                storage.flush_memtable();
                assert_epoch_state(&mut storage, &registry, 2);
            }
            std::fs::write(path.join("ready"), b"ready").unwrap();
            loop {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        for commit in [false, true] {
            let world = TempWorld::new(if commit { "epoch-crash-after" } else { "epoch-crash-before" });
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command.args(["--exact", "storage::tests::gameplay_crash_reopens_only_complete_epochs", "--nocapture"]).env(ENV, &world.0);
            command.env_remove("CHORUS_GAMEPLAY_EPOCH_TEST_COMMIT");
            if commit {
                command.env("CHORUS_GAMEPLAY_EPOCH_TEST_COMMIT", "1");
            }
            let mut child = command.spawn().unwrap();
            let deadline = Instant::now() + Duration::from_secs(30);
            let ready = loop {
                if world.0.join("ready").is_file() {
                    break true;
                }
                if child.try_wait().unwrap().is_some() || Instant::now() >= deadline {
                    break false;
                }
                std::thread::sleep(Duration::from_millis(20));
            };
            let _ = child.kill();
            child.wait().unwrap();
            assert!(ready, "child failed to reach the controlled crash boundary");
            let mut reopened = LevelStorage::open(&world.0, &registry, 4).unwrap();
            assert_epoch_state(&mut reopened, &registry, if commit { 2 } else { 1 });
        }
    }

    #[test]
    fn gameplay_bootstrap_metadata_refuses_pending_or_held_epochs() {
        let world = TempWorld::new("epoch-bootstrap-barrier");
        let registry = registry();
        let mut storage = LevelStorage::open_gameplay(&world.0, &registry, 4).unwrap();
        storage.write_level_data(&level_data("bootstrap")).unwrap();
        storage.save_level_data(level_data("in-flight")).unwrap();
        let receipt = storage.commit_epoch().unwrap();
        // read_level_data submits queued requests but does not drive the DB.
        // The newest in-flight metadata must be visible without being called durable.
        assert_eq!(storage.read_level_data().unwrap().unwrap().name, "in-flight");
        assert_eq!(super::level_data::read_level_data(&world.0).unwrap().unwrap().name, "bootstrap");
        assert!(storage.write_level_data(&level_data("unsafe")).is_err());
        storage.flush_blocking().unwrap();
        receipt.try_recv().unwrap().unwrap();
        assert_eq!(hold_settled(&mut storage), HoldState::Ready);
        assert!(storage.write_level_data(&level_data("held-unsafe")).is_err());
        assert_eq!(storage.read_level_data().unwrap().unwrap().name, "in-flight");
        storage.release();
        storage.save_level_data(level_data("staged")).unwrap();
        assert!(storage.write_level_data(&level_data("stage-unsafe")).is_err());
        assert_eq!(storage.read_level_data().unwrap().unwrap().name, "staged");
        assert!(storage.close().is_err());
        drop(storage);
        let mut reopened = LevelStorage::open(&world.0, &registry, 4).unwrap();
        assert_eq!(reopened.read_level_data().unwrap().unwrap().name, "in-flight");
    }
}
