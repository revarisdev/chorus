use crate::level::storage::{HoldState, LevelStorage, StorageError, StorageHandle, StorageResult};
use crate::level::{DefaultLevel, OpenStorages, levels};
use bevy_ecs::prelude::{Event, Resource, World};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use crossbeam_channel::{Receiver, TryRecvError};
use tracing::{error, info, warn};
use crate::player::persistence::PlayerCapture;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SaveMode {
    Background,
    Blocking,
}

pub fn save_world(world: &mut World, mode: SaveMode) -> Option<usize> {
    save_world_with_timeout(world, mode, None)
}

pub(crate) fn save_world_with_timeout(world: &mut World, mode: SaveMode, timeout: Option<Duration>) -> Option<usize> {
    if gameplay_mode(world) {
        if world.get_resource::<CheckpointRequests>().is_some_and(|state| state.startup_failed) {
            error!("checkpoint refused: gameplay metadata bootstrap failed");
            return None;
        }
        if mode == SaveMode::Background {
            request_checkpoint(world);
            return None;
        }
        let actors_ready = match timeout {
            Some(timeout) => crate::actor::storage::finish_actor_loads_with_timeout(world, timeout),
            None => crate::actor::storage::finish_actor_loads(world),
        };
        if !actors_ready {
            error!("shutdown checkpoint incomplete: actor state unavailable; previous durable epoch retained");
            return None;
        }
        let result = capture_epoch(world).and_then(|mut epoch| {
            levels::flush_levels(world)?;
            match epoch.poll() {
                Some(Ok(())) => Ok(epoch.saved),
                Some(Err(err)) => Err(StorageError::Database(err)),
                None => Err(StorageError::Database("checkpoint completion not acknowledged".into())),
            }
        });
        return match result {
            Ok(saved) => Some(saved),
            Err(err) => {
                error!("shutdown checkpoint incomplete: {err}");
                None
            }
        };
    }
    // Legacy/direct storage, including isolated library tests, retains the
    // existing behavior. It does not advertise gameplay-epoch guarantees.
    let actor_save_ready = mode != SaveMode::Blocking || match timeout {
        Some(timeout) => crate::actor::storage::finish_actor_loads_with_timeout(world, timeout),
        None => crate::actor::storage::finish_actor_loads(world),
    };
    let actor_snapshot_ready = crate::actor::storage::save_all_actors(world);
    world.trigger(LevelSaving);
    world.get_resource::<DefaultLevel>()?;
    match mode {
        SaveMode::Background => Some(levels::save_levels(world)).filter(|saved| actor_snapshot_ready && *saved > 0),
        SaveMode::Blocking => {
            // Flush everything we can, but never report successful completion
            // if there are still unsaved actor lists.
            let saved = levels::save_levels_blocking(world);
            (actor_save_ready && actor_snapshot_ready).then_some(saved)
        }
    }
}

pub(crate) fn gameplay_mode(world: &World) -> bool {
    let Some(default) = world.get_resource::<DefaultLevel>() else { return false };
    world.get::<crate::level::Level>(default.0).and_then(|level| level.storage()).is_some_and(|storage| storage.is_gameplay())
}

struct EpochReceipt {
    path: PathBuf,
    reply: Receiver<StorageResult<()>>,
    result: Option<Result<(), String>>,
}

struct Epoch {
    saved: usize,
    receipts: Vec<EpochReceipt>,
}

impl Epoch {
    fn poll(&mut self) -> Option<Result<(), String>> {
        let mut complete = true;
        let mut failure = None;
        for receipt in &mut self.receipts {
            if receipt.result.is_none() {
                receipt.result = match receipt.reply.try_recv() {
                    Ok(result) => Some(result.map_err(|err| format!("{}: {err}", receipt.path.display()))),
                    Err(TryRecvError::Disconnected) => Some(Err(format!("{}: checkpoint acknowledgement lost", receipt.path.display()))),
                    Err(TryRecvError::Empty) => None,
                };
            }
            match &receipt.result {
                Some(Ok(())) => {}
                Some(Err(err)) => { failure.get_or_insert_with(|| err.clone()); }
                None => complete = false,
            }
        }
        if complete { Some(failure.map_or(Ok(()), Err)) } else { None }
    }
}

#[derive(Resource, Default)]
pub(crate) struct CheckpointRequests {
    wanted: bool,
    startup_failed: bool,
    retry_at: Option<Instant>,
    pending: Option<Epoch>,
}

pub(crate) fn prevent_gameplay_checkpoint(world: &mut World) {
    world.init_resource::<CheckpointRequests>();
    world.resource_mut::<CheckpointRequests>().startup_failed = true;
}

/// A panic may interrupt gameplay between the two halves of a transfer.
/// Drain only previously submitted complete commit markers. Never attempt to
/// manufacture a checkpoint from ECS state after an arbitrary tick panic.
/// Returns whether the gameplay-mode panic policy handled this world.
pub fn finish_gameplay_after_panic(world: &mut World) -> bool {
    if !gameplay_mode(world) { return false }
    resume_saves(world);
    warn!("gameplay stopped during an incomplete tick; not capturing a new epoch after panic");
    match levels::flush_levels(world) {
        Ok(()) => warn!("previously submitted complete checkpoints settled; later gameplay was not captured"),
        Err(err) => error!("previous checkpoint settlement incomplete: {err}; unsealed gameplay is not published"),
    }
    true
}

pub(crate) fn request_checkpoint(world: &mut World) {
    world.init_resource::<CheckpointRequests>();
    world.resource_mut::<CheckpointRequests>().wanted = true;
}

// All built-in gameplay writes on this storage are staged. Only this complete
// end-of-tick capture can publish them. No gameplay system runs between the
// actor, player and terrain captures and the commit marker.
fn capture_epoch(world: &mut World) -> StorageResult<Epoch> {
    if !crate::actor::storage::checkpoint_ready(world) {
        return Err(StorageError::Database("actor membership or retired actor state not ready".into()));
    }
    world.init_resource::<PlayerCapture>();
    {
        let mut capture = world.resource_mut::<PlayerCapture>();
        if !capture.retired_failed.is_empty() {
            return Err(StorageError::Database("unresolved disconnected player capture".into()));
        }
        capture.attempt_failed = false;
        capture.attempted = 0;
    }
    let expected_players = world.query_filtered::<bevy_ecs::prelude::Entity, (
        bevy_ecs::prelude::With<crate::player::Player>,
        bevy_ecs::prelude::With<crate::player::identity::PlayerIdentity>,
    )>().iter(world).count();
    let saved = levels::capture_levels(world)?;
    if !crate::actor::storage::save_all_actors(world) {
        return Err(StorageError::Database("actor snapshot incomplete".into()));
    }
    world.trigger(LevelSaving);
    if world.resource::<PlayerCapture>().attempt_failed || world.resource::<PlayerCapture>().attempted < expected_players {
        return Err(StorageError::Database("player snapshot incomplete".into()));
    }
    levels::capture_level_data(world)?;
    // Include retained storage handles for an unloaded world as well as
    // ordinary live levels. Atomicity applies to each database, not across
    // multiple worlds, external plugin storage or the separate metadata file.
    let handles: Vec<_> = world.get_resource::<OpenStorages>()
        .map(|open| open.iter().filter(|storage| storage.is_gameplay()).map(|storage| storage.handle().clone()).collect())
        .unwrap_or_default();
    if handles.is_empty() {
        return Err(StorageError::Malformed("gameplay storage"));
    }
    if handles.len() > 1 {
        warn!("checkpoint includes separate world databases; no cross-database transaction is guaranteed");
    }
    let mut receipts = Vec::new();
    for storage in handles {
        receipts.push(EpochReceipt { path: storage.path().to_owned(), reply: storage.commit_epoch()?, result: None });
    }
    Ok(Epoch { saved, receipts })
}

pub(crate) fn process_checkpoint_requests(world: &mut World) {
    if !gameplay_mode(world) { return }
    world.init_resource::<CheckpointRequests>();
    if world.resource::<CheckpointRequests>().startup_failed { return }
    if let Some(mut pending) = world.resource_mut::<CheckpointRequests>().pending.take() {
        match pending.poll() {
            Some(Ok(())) => info!("checkpoint committed: {} dirty chunks; actor and player capture complete", pending.saved),
            Some(Err(err)) => {
                error!("checkpoint failed: {err}");
                request_checkpoint(world);
            }
            None => {
                world.resource_mut::<CheckpointRequests>().pending = Some(pending);
                return;
            }
        }
    }
    if world.get_resource::<SaveHold>().is_some_and(|hold| hold.held.is_some()) {
        return;
    }
    let pressured = world.get_resource::<OpenStorages>().is_some_and(|open| open.iter().any(|storage| storage.handle().needs_checkpoint()));
    let hold_requested = world.get_resource::<SaveHold>().and_then(|hold| hold.requested);
    if !pressured && hold_requested.is_none() && !world.resource::<CheckpointRequests>().wanted {
        return;
    }
    let now = Instant::now();
    if world.resource::<CheckpointRequests>().retry_at.is_some_and(|at| now < at) {
        return;
    }
    world.resource_mut::<CheckpointRequests>().retry_at = Some(now + Duration::from_millis(250));
    match capture_epoch(world) {
        Ok(epoch) => {
            world.resource_mut::<CheckpointRequests>().wanted = false;
            if hold_requested.is_some() {
                begin_hold(world, Some(epoch));
            } else {
                world.resource_mut::<CheckpointRequests>().pending = Some(epoch);
            }
        }
        Err(err) => {
            // Keep staged data and retry only at bounded cadence; no marker
            // was submitted by a failed serialization/actor/player capture.
            if let Some(started) = hold_requested {
                if now.duration_since(started) >= Duration::from_secs(10) {
                    let mut hold = world.resource_mut::<SaveHold>();
                    hold.requested = None;
                    hold.failure = Some(err.to_string());
                    error!("checkpoint hold failed: {err}");
                }
            }
            if world.resource::<CheckpointRequests>().wanted {
                // Report each failure without flooding the tick log.
                warn!("checkpoint deferred: {err}");
                world.resource_mut::<CheckpointRequests>().retry_at = Some(now + Duration::from_secs(2));
            }
        }
    }
}

#[derive(Event, Clone, Copy, Debug)]
pub struct LevelSaving;

#[derive(Event, Clone, Copy, Debug)]
pub struct SaveHeld;

#[derive(Event, Clone, Copy, Debug)]
pub struct SaveResumed;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SaveTicket {
    hold: u64,
    index: usize,
}

pub type SavedFile = (PathBuf, u64);

#[derive(Debug, PartialEq, Eq)]
pub enum SaveQuery {
    NotHeld,
    Saving,
    Ready(Vec<SavedFile>),
    Failed(String),
}

#[derive(Resource, Default)]
pub struct SaveHold {
    holds: u64,
    requested: Option<Instant>,
    failure: Option<String>,
    held: Option<Hold>,
}

struct Hold {
    storages: Vec<Arc<StorageHandle>>,
    tickets: Vec<Option<Result<Vec<SavedFile>, String>>>,
    epoch: Option<Mutex<Epoch>>,
}

impl SaveHold {
    pub fn is_held(&self) -> bool {
        self.requested.is_some() || self.held.is_some()
    }

    pub fn defer(&mut self) -> Option<SaveTicket> {
        let hold = self.held.as_mut()?;
        hold.tickets.push(None);
        Some(SaveTicket {
            hold: self.holds,
            index: hold.tickets.len() - 1,
        })
    }

    pub fn complete(&mut self, ticket: SaveTicket, files: Vec<SavedFile>) {
        self.settle(ticket, Ok(files));
    }

    pub fn fail(&mut self, ticket: SaveTicket, error: impl Into<String>) {
        self.settle(ticket, Err(error.into()));
    }

    fn settle(&mut self, ticket: SaveTicket, result: Result<Vec<SavedFile>, String>) {
        if ticket.hold != self.holds {
            return;
        }
        if let Some(slot) = self.held.as_mut().and_then(|hold| hold.tickets.get_mut(ticket.index)) {
            *slot = Some(result);
        }
    }

    pub(crate) fn include(&mut self, storage: &mut LevelStorage) {
        let Some(hold) = self.held.as_mut() else { return };
        if !hold.storages.iter().any(|held| Arc::ptr_eq(held, storage.handle())) {
            storage.hold();
            hold.storages.push(storage.handle().clone());
        }
    }

    pub fn query(&self, open: &OpenStorages) -> SaveQuery {
        let Some(hold) = &self.held else {
            return if self.requested.is_some() { SaveQuery::Saving }
            else if let Some(error) = &self.failure { SaveQuery::Failed(error.clone()) }
            else { SaveQuery::NotHeld };
        };
        if let Some(epoch) = &hold.epoch {
            match epoch.lock().unwrap_or_else(std::sync::PoisonError::into_inner).poll() {
                Some(Ok(())) => {}
                Some(Err(err)) => return SaveQuery::Failed(err),
                None => return SaveQuery::Saving,
            }
        }
        for storage in &hold.storages {
            match open.get(storage.path()).map_or(HoldState::Failed, LevelStorage::hold_state) {
                HoldState::Ready => {}
                HoldState::Failed => return SaveQuery::Failed(format!("{} could not be written", storage.path().display())),
                HoldState::Saving | HoldState::Released => return SaveQuery::Saving,
            }
        }
        let mut extra = Vec::new();
        for ticket in &hold.tickets {
            match ticket {
                None => return SaveQuery::Saving,
                Some(Err(error)) => return SaveQuery::Failed(error.clone()),
                Some(Ok(files)) => extra.extend(files.iter().cloned()),
            }
        }
        let mut files = Vec::new();
        for storage in &hold.storages {
            match storage.files() {
                Ok(listed) => files.extend(listed),
                Err(err) => return SaveQuery::Failed(format!("{} could not be listed: {err}", storage.path().display())),
            }
        }
        files.extend(extra);
        SaveQuery::Ready(files)
    }
}

pub fn query_hold(world: &World) -> SaveQuery {
    match (world.get_resource::<SaveHold>(), world.get_resource::<OpenStorages>()) {
        (Some(hold), Some(open)) => hold.query(open),
        _ => SaveQuery::NotHeld,
    }
}

fn set_held(world: &mut World, storages: &[Arc<StorageHandle>], change: fn(&mut LevelStorage)) {
    let Some(mut open) = world.get_resource_mut::<OpenStorages>() else { return };
    for storage in storages {
        if let Some(storage) = open.get_mut(storage.path()) {
            change(storage);
        }
    }
}

pub fn hold_saves(world: &mut World) -> bool {
    hold_saves_with_timeout(world, None)
}

pub(crate) fn hold_saves_with_timeout(world: &mut World, timeout: Option<std::time::Duration>) -> bool {
    if world.get_resource::<SaveHold>().is_none_or(SaveHold::is_held) {
        return false;
    }
    if gameplay_mode(world) {
        let mut hold = world.resource_mut::<SaveHold>();
        hold.failure = None;
        hold.requested = Some(Instant::now());
        return true;
    }
    let actors_ready = match timeout {
        Some(timeout) => crate::actor::storage::finish_actor_loads_with_timeout(world, timeout),
        None => crate::actor::storage::finish_actor_loads(world),
    };
    if !actors_ready {
        return false;
    }
    if !crate::actor::storage::save_all_actors(world) {
        return false;
    }
    world.trigger(LevelSaving);
    levels::save_levels(world);
    begin_hold(world, None);
    true
}

fn begin_hold(world: &mut World, epoch: Option<Epoch>) {
    let storages = if gameplay_mode(world) {
        world.get_resource::<OpenStorages>().map(|open| open.iter().map(|storage| storage.handle().clone()).collect()).unwrap_or_default()
    } else {
        levels::level_storages(world)
    };
    set_held(world, &storages, LevelStorage::hold);
    let mut hold = world.resource_mut::<SaveHold>();
    hold.holds += 1;
    hold.requested = None;
    hold.held = Some(Hold { storages, tickets: Vec::new(), epoch: epoch.map(Mutex::new) });
    world.trigger(SaveHeld);
}

pub fn resume_saves(world: &mut World) -> bool {
    if let Some(mut hold) = world.get_resource_mut::<SaveHold>() {
        let requested = hold.requested.take().is_some();
        let failed = hold.failure.take().is_some();
        if hold.held.is_none() && (requested || failed) {
            return true;
        }
    }
    let Some(hold) = world.get_resource_mut::<SaveHold>().and_then(|mut hold| hold.held.take()) else {
        return false;
    };
    set_held(world, &hold.storages, LevelStorage::release);
    world.trigger(SaveResumed);
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::level::Level;
    use crate::level::chunk::Chunk;
    use crate::level::dimension_type::DimensionType;
    use crate::registry::block_registry::BlockRegistry;
    use bevy_ecs::observer::On;
    use bevy_ecs::prelude::ResMut;
    use chorus_vanilla_data::VanillaBlocks;
    use std::time::{Duration, Instant};

    #[derive(Resource, Default)]
    struct Deferred(Option<SaveTicket>);

    fn wait_until(world: &mut World, done: impl Fn(&LevelStorage) -> bool) {
        let storage = levels::default_storage_mut(world).unwrap();
        let started = Instant::now();
        while !done(storage) {
            assert!(started.elapsed() < Duration::from_secs(10), "timed out");
            storage.drive_requests(Instant::now() + Duration::from_millis(1));
            storage.drive_jobs(Instant::now() + Duration::from_millis(1));
        }
    }

    #[test]
    fn a_background_save_writes_the_level_data_without_unsaved_chunks() {
        let folder = std::env::temp_dir().join(format!("chorus_save_state_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        let mut world = World::new();
        world.insert_resource(BlockRegistry::vanilla());
        let (level, state) = Level::open(&folder, "state", 0, world.resource::<BlockRegistry>(), 1);
        let level = world.spawn((level, state)).id();
        world.insert_resource(DefaultLevel(level));
        levels::default_state_mut(&mut world).time = 6000;

        assert_eq!(save_world(&mut world, SaveMode::Background), None, "no chunk was saved");
        let saved = levels::default_storage_mut(&mut world).unwrap().read_level_data().unwrap().expect("the level data was written");
        assert_eq!(saved.state.time, 6000);

        drop(world);
        let _ = std::fs::remove_dir_all(&folder);
    }

    #[test]
    fn a_held_save_lists_its_files_once_everything_is_written_and_resume_writes_what_was_held() {
        let folder = std::env::temp_dir().join(format!("chorus_save_hold_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        let mut world = World::new();
        world.insert_resource(BlockRegistry::vanilla());
        let (level, _) = Level::open(&folder, "held", 0, world.resource::<BlockRegistry>(), 1);
        let level = world.spawn(level).id();
        world.insert_resource(DefaultLevel(level));
        world.init_resource::<SaveHold>();
        world.init_resource::<Deferred>();
        world.add_observer(|_: On<SaveHeld>, mut hold: ResMut<SaveHold>, mut deferred: ResMut<Deferred>| deferred.0 = hold.defer());
        let storage = levels::default_level(&world).storage().cloned().unwrap();
        let air = world.resource::<BlockRegistry>().air().raw();

        assert_eq!(query_hold(&world), SaveQuery::NotHeld);
        assert!(hold_saves(&mut world));
        assert!(!hold_saves(&mut world));
        wait_until(&mut world, |storage| storage.hold_state() == HoldState::Ready);
        assert_eq!(query_hold(&world), SaveQuery::Saving);

        let chunk = Chunk::new(4, 4, DimensionType::Overworld.min_sub_chunk_y(), DimensionType::Overworld.sub_chunk_count(), air, 1);
        storage.save_chunk(DimensionType::Overworld, &chunk, 0).unwrap();
        let database = levels::default_storage_mut(&mut world).unwrap();
        assert!(database.schedule_compaction());
        database.drive_requests(Instant::now() + Duration::from_millis(1));
        database.drive_jobs(Instant::now() + Duration::from_millis(1));
        levels::default_level(&world).save_level_data(levels::default_state(&world)).unwrap();

        let ticket = world.resource::<Deferred>().0.expect("the observer deferred the query");
        world.resource_mut::<SaveHold>().complete(ticket, vec![(PathBuf::from("plugin.db"), 7)]);
        let SaveQuery::Ready(files) = query_hold(&world) else { panic!("the hold is ready") };
        assert_eq!(files.last(), Some(&(PathBuf::from("plugin.db"), 7)));
        assert!(files.iter().any(|(path, _)| *path == folder.join("level.dat")));
        let mut listed = storage.files().unwrap();
        listed.push((PathBuf::from("plugin.db"), 7));
        assert_eq!(listed, files);
        let database = levels::default_storage_mut(&mut world).unwrap();
        assert!(database.pending_writes() > 0);
        assert!(database.is_compacting());

        assert!(resume_saves(&mut world));
        assert!(!resume_saves(&mut world));
        assert_eq!(query_hold(&world), SaveQuery::NotHeld);
        world.resource_mut::<SaveHold>().complete(ticket, Vec::new());
        assert!(!world.resource::<SaveHold>().is_held());
        wait_until(&mut world, |storage| storage.pending_writes() == 0 && !storage.is_compacting());
        assert_ne!(storage.files().unwrap(), files[..files.len() - 1]);

        drop(world);
        drop(storage);
        let _ = std::fs::remove_dir_all(&folder);
    }

    fn gameplay_world(name: &str) -> (World, PathBuf) {
        let folder = std::env::temp_dir().join(format!("chorus_gameplay_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        let mut world = World::new();
        world.insert_resource(BlockRegistry::vanilla());
        let (level, state) = Level::try_open_gameplay(&folder, "state", 0, world.resource::<BlockRegistry>(), 1).unwrap();
        let level = world.spawn((level, state)).id();
        world.insert_resource(DefaultLevel(level));
        world.init_resource::<SaveHold>();
        (world, folder)
    }

    #[test]
    fn failed_complete_capture_does_not_publish_staged_player_data() {
        use crate::level::player_data::PlayerData;
        let (mut world, folder) = gameplay_world("refused_capture");
        let mut data = PlayerData::from_nbt(&nbtx::Value::Compound(nbtx::Compound::new())).unwrap();
        data.selected_slot = 1;
        let storage = levels::default_level(&world).storage().cloned().unwrap();
        storage.save_player("fixture", &data).unwrap();
        assert!(save_world(&mut world, SaveMode::Blocking).is_some());
        data.selected_slot = 2;
        storage.save_player("fixture", &data).unwrap();
        world.add_observer(|_: On<LevelSaving>, mut capture: ResMut<PlayerCapture>| capture.attempt_failed = true);
        assert!(save_world(&mut world, SaveMode::Blocking).is_none());
        assert!(levels::default_storage_mut(&mut world).unwrap().close().is_err());
        drop(storage);
        drop(world);
        let blocks = BlockRegistry::vanilla();
        let mut reopened = LevelStorage::open(&folder, &blocks, 1).unwrap();
        assert_eq!(reopened.load_player("fixture").unwrap().unwrap().selected_slot, 1);
        reopened.close().unwrap();
        drop(reopened);
        let _ = std::fs::remove_dir_all(folder);
    }

    #[test]
    fn gameplay_hold_waits_for_epoch_acknowledgement_before_copying() {
        let (mut world, folder) = gameplay_world("hold");
        assert!(hold_saves(&mut world));
        assert_eq!(query_hold(&world), SaveQuery::Saving);
        process_checkpoint_requests(&mut world);
        wait_until(&mut world, |storage| storage.hold_state() == HoldState::Ready);
        assert!(matches!(query_hold(&world), SaveQuery::Ready(_)));
        assert!(resume_saves(&mut world));
        assert_eq!(query_hold(&world), SaveQuery::NotHeld);
        drop(world);
        let _ = std::fs::remove_dir_all(folder);
    }

    #[test]
    fn panic_recovery_does_not_capture_or_publish_an_incomplete_gameplay_tick() {
        use crate::level::player_data::PlayerData;
        let (mut world, folder) = gameplay_world("panic");
        let mut data = PlayerData::from_nbt(&nbtx::Value::Compound(nbtx::Compound::new())).unwrap();
        data.selected_slot = 1;
        let storage = levels::default_level(&world).storage().cloned().unwrap();
        storage.save_player("fixture", &data).unwrap();
        assert!(save_world(&mut world, SaveMode::Blocking).is_some());
        data.selected_slot = 2;
        storage.save_player("fixture", &data).unwrap();
        world.add_observer(|_: On<LevelSaving>| panic!("a new snapshot must not begin after a gameplay panic"));
        assert!(finish_gameplay_after_panic(&mut world));
        assert!(levels::default_storage_mut(&mut world).unwrap().close().is_err());
        drop(storage);
        drop(world);
        let blocks = BlockRegistry::vanilla();
        let mut reopened = LevelStorage::open(&folder, &blocks, 1).unwrap();
        assert_eq!(reopened.load_player("fixture").unwrap().unwrap().selected_slot, 1);
        reopened.close().unwrap();
        drop(reopened);
        let _ = std::fs::remove_dir_all(folder);
    }
}
