use crate::generator::dimension::Dimension;
use crate::level::Level;
use crate::light::Light;
use crate::storage::{LevelStorage, StorageError, StorageHandle, StorageJobsTask, StorageRequestsTask, StorageResult, WriteFailure};
use crate::world_state::WorldState;
use crate::{BlockUpdated, DimensionId};
use bevy_ecs::prelude::{Component, Entity, In, MessageWriter, Query, Res, ResMut, Resource, World};
use bevy_ecs::system::SystemParam;
use bevy_ecs::world::Mut;
use bevy_leveldb::Drive;
use chorus_block::BlockId;
use chorus_core::math::BlockPos;
use chorus_core::schedule::{Budget, Priority, Scheduler, Wake};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use tracing::error;

#[derive(Resource, Clone, Copy, Debug, PartialEq, Eq)]
pub struct DefaultLevel(pub Entity);

#[derive(Component, Clone, Copy, Debug, PartialEq, Eq)]
#[relationship(relationship_target = LevelDimensions)]
pub struct InLevel(pub Entity);

#[derive(Component, Debug, Default)]
#[relationship_target(relationship = InLevel, linked_spawn)]
pub struct LevelDimensions(Vec<Entity>);

impl LevelDimensions {
    pub fn entities(&self) -> &[Entity] {
        &self.0
    }
}

#[derive(Resource, Debug, Default)]
pub struct DimensionIndex(HashMap<DimensionId, Entity>);

impl DimensionIndex {
    pub fn get(&self, id: DimensionId) -> Option<Entity> {
        self.0.get(&id).copied()
    }

    pub(crate) fn insert(&mut self, id: DimensionId, entity: Entity) -> Option<Entity> {
        self.0.insert(id, entity).filter(|replaced| *replaced != entity)
    }

    pub(crate) fn remove(&mut self, id: DimensionId, entity: Entity) {
        if self.0.get(&id) == Some(&entity) {
            self.0.remove(&id);
        }
    }
}

pub trait DimensionAccess {
    fn dimension(&self, id: DimensionId) -> Option<&Dimension>;

    fn has_dimension(&self, id: DimensionId) -> bool {
        self.dimension(id).is_some()
    }

    fn get_block(&self, dim: DimensionId, pos: BlockPos, layer: usize) -> Option<BlockId> {
        self.dimension(dim)?.get_block(pos, layer)
    }

    fn light(&self, dim: DimensionId, pos: BlockPos) -> Option<Light> {
        self.dimension(dim)?.light(pos.into())
    }

    fn resolve_block_tag(&self, dim: DimensionId, tag: &nbtx::Compound) -> Option<i32> {
        self.dimension(dim)?.resolve_block_tag(tag)
    }

    fn network_id(&self, dim: DimensionId) -> Option<i32> {
        self.dimension(dim).map(Dimension::network_id)
    }

    fn network_ids(&self, dim: DimensionId) -> Option<&[i32]> {
        self.dimension(dim).map(Dimension::network_ids)
    }
}

pub trait DimensionAccessMut: DimensionAccess {
    fn dimension_mut(&mut self, id: DimensionId) -> Option<&mut Dimension>;

    fn set_block(&mut self, dim: DimensionId, pos: BlockPos, layer: usize, block: BlockId, writer: &mut MessageWriter<BlockUpdated>) -> bool {
        let changed = self.dimension_mut(dim).is_some_and(|dimension| dimension.set_block(pos, layer, block));
        if changed {
            writer.write(BlockUpdated { dimension: dim, pos, layer, block });
        }
        changed
    }
}

impl DimensionAccess for Dimension {
    fn dimension(&self, id: DimensionId) -> Option<&Dimension> {
        (self.id() == id).then_some(self)
    }
}

impl DimensionAccessMut for Dimension {
    fn dimension_mut(&mut self, id: DimensionId) -> Option<&mut Dimension> {
        (self.id() == id).then_some(self)
    }
}

#[derive(SystemParam)]
pub struct Dimensions<'w, 's> {
    index: Res<'w, DimensionIndex>,
    query: Query<'w, 's, &'static Dimension>,
}

impl Dimensions<'_, '_> {
    pub fn entity(&self, id: DimensionId) -> Option<Entity> {
        self.index.get(id)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Dimension> {
        self.query.iter()
    }
}

impl DimensionAccess for Dimensions<'_, '_> {
    fn dimension(&self, id: DimensionId) -> Option<&Dimension> {
        self.query.get(self.index.get(id)?).ok()
    }
}

#[derive(SystemParam)]
pub struct DimensionsMut<'w, 's> {
    index: Res<'w, DimensionIndex>,
    query: Query<'w, 's, &'static mut Dimension>,
}

impl DimensionsMut<'_, '_> {
    pub fn entity(&self, id: DimensionId) -> Option<Entity> {
        self.index.get(id)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Dimension> {
        self.query.iter()
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut Dimension> {
        self.query.iter_mut().map(|dimension| dimension.into_inner())
    }
}

impl DimensionAccess for DimensionsMut<'_, '_> {
    fn dimension(&self, id: DimensionId) -> Option<&Dimension> {
        self.query.get(self.index.get(id)?).ok()
    }
}

impl DimensionAccessMut for DimensionsMut<'_, '_> {
    fn dimension_mut(&mut self, id: DimensionId) -> Option<&mut Dimension> {
        self.query.get_mut(self.index.get(id)?).ok().map(|dimension| dimension.into_inner())
    }
}

#[derive(SystemParam)]
pub struct Levels<'w, 's> {
    default: Res<'w, DefaultLevel>,
    query: Query<'w, 's, &'static Level>,
}

impl Levels<'_, '_> {
    pub fn default_entity(&self) -> Entity {
        self.default.0
    }

    pub fn default(&self) -> &Level {
        self.query.get(self.default.0).expect("the default level exists")
    }

    pub fn get(&self, entity: Entity) -> Option<&Level> {
        self.query.get(entity).ok()
    }

    pub fn iter(&self) -> impl Iterator<Item = &Level> {
        self.query.iter()
    }
}

#[derive(SystemParam)]
pub struct LevelsMut<'w, 's> {
    default: Res<'w, DefaultLevel>,
    query: Query<'w, 's, &'static mut Level>,
}

impl LevelsMut<'_, '_> {
    pub fn default_entity(&self) -> Entity {
        self.default.0
    }

    pub fn default(&self) -> &Level {
        self.query.get(self.default.0).expect("the default level exists")
    }

    pub fn default_mut(&mut self) -> &mut Level {
        self.query.get_mut(self.default.0).expect("the default level exists").into_inner()
    }

    pub fn get(&self, entity: Entity) -> Option<&Level> {
        self.query.get(entity).ok()
    }

    pub fn get_mut(&mut self, entity: Entity) -> Option<&mut Level> {
        self.query.get_mut(entity).ok().map(|level| level.into_inner())
    }

    pub fn iter(&self) -> impl Iterator<Item = &Level> {
        self.query.iter()
    }
}

#[derive(SystemParam)]
pub struct LevelOf<'w, 's> {
    index: Res<'w, DimensionIndex>,
    in_level: Query<'w, 's, &'static InLevel>,
}

impl LevelOf<'_, '_> {
    pub fn get(&self, dim: DimensionId) -> Option<Entity> {
        Some(self.in_level.get(self.index.get(dim)?).ok()?.0)
    }
}

#[derive(SystemParam)]
pub struct LevelStates<'w, 's> {
    default: Res<'w, DefaultLevel>,
    level_of: LevelOf<'w, 's>,
    states: Query<'w, 's, &'static WorldState>,
}

impl LevelStates<'_, '_> {
    pub fn level_of(&self, dim: DimensionId) -> Option<Entity> {
        self.level_of.get(dim)
    }

    pub fn state(&self, dim: DimensionId) -> Option<&WorldState> {
        self.states.get(self.level_of.get(dim)?).ok()
    }

    pub fn default(&self) -> &WorldState {
        self.states.get(self.default.0).expect("the default level exists")
    }

    pub fn state_or_default(&self, dim: DimensionId) -> &WorldState {
        self.state(dim).unwrap_or_else(|| self.default())
    }

    pub fn of_level(&self, level: Entity) -> Option<&WorldState> {
        self.states.get(level).ok()
    }
}

#[derive(SystemParam)]
pub struct LevelStatesMut<'w, 's> {
    default: Res<'w, DefaultLevel>,
    level_of: LevelOf<'w, 's>,
    states: Query<'w, 's, &'static mut WorldState>,
}

impl LevelStatesMut<'_, '_> {
    pub fn level_of(&self, dim: DimensionId) -> Option<Entity> {
        self.level_of.get(dim)
    }

    pub fn state(&self, dim: DimensionId) -> Option<&WorldState> {
        self.states.get(self.level_of.get(dim)?).ok()
    }

    pub fn state_mut(&mut self, dim: DimensionId) -> Option<&mut WorldState> {
        let level = self.level_of.get(dim)?;
        self.states.get_mut(level).ok().map(|state| state.into_inner())
    }

    pub fn default(&self) -> &WorldState {
        self.states.get(self.default.0).expect("the default level exists")
    }

    pub fn state_or_default(&self, dim: DimensionId) -> &WorldState {
        self.state(dim).unwrap_or_else(|| self.default())
    }

    pub fn default_mut(&mut self) -> &mut WorldState {
        self.states.get_mut(self.default.0).expect("the default level exists").into_inner()
    }

    pub fn of_level(&self, level: Entity) -> Option<&WorldState> {
        self.states.get(level).ok()
    }

    pub fn of_level_mut(&mut self, level: Entity) -> Option<&mut WorldState> {
        self.states.get_mut(level).ok().map(|state| state.into_inner())
    }
}

pub fn level_of(world: &World, dim: DimensionId) -> Option<Entity> {
    let entity = world.get_resource::<DimensionIndex>()?.get(dim)?;
    Some(world.get::<InLevel>(entity)?.0)
}

pub fn state(world: &World, dim: DimensionId) -> Option<&WorldState> {
    world.get::<WorldState>(level_of(world, dim)?)
}

pub fn state_mut(world: &mut World, dim: DimensionId) -> Option<Mut<'_, WorldState>> {
    let level = level_of(world, dim)?;
    world.get_mut::<WorldState>(level)
}

pub fn default_state(world: &World) -> &WorldState {
    world.get::<WorldState>(world.resource::<DefaultLevel>().0).expect("the default level exists")
}

pub fn default_state_mut(world: &mut World) -> Mut<'_, WorldState> {
    let entity = world.resource::<DefaultLevel>().0;
    world.get_mut::<WorldState>(entity).expect("the default level exists")
}

pub fn default_level(world: &World) -> &Level {
    world.get::<Level>(world.resource::<DefaultLevel>().0).expect("the default level exists")
}

pub fn default_level_mut(world: &mut World) -> Mut<'_, Level> {
    let entity = world.resource::<DefaultLevel>().0;
    world.get_mut::<Level>(entity).expect("the default level exists")
}

pub fn dimension(world: &World, id: DimensionId) -> Option<&Dimension> {
    world.get::<Dimension>(world.get_resource::<DimensionIndex>()?.get(id)?)
}

pub fn dimension_mut(world: &mut World, id: DimensionId) -> Option<Mut<'_, Dimension>> {
    let entity = world.get_resource::<DimensionIndex>()?.get(id)?;
    world.get_mut::<Dimension>(entity)
}

pub fn dimensions(world: &World) -> Vec<&Dimension> {
    world.try_query::<&Dimension>().map(|mut query| query.iter(world).collect()).unwrap_or_default()
}

pub fn save_dimension(world: &mut World, entity: Entity) -> usize {
    let dirty: std::collections::HashSet<crate::tick::ChunkPos> = world.get::<Dimension>(entity).map(|dimension| dimension.dirty_chunks().collect()).unwrap_or_default();
    let stored = crate::block_entity::stored_block_entities(world, entity, |chunk| dirty.contains(&chunk));
    world.get_mut::<Dimension>(entity).map_or(0, |mut dimension| dimension.save(&stored))
}

/// Stages terrain, associated block entities and pending ticks. This never seals a
/// gameplay epoch; the caller must first capture actor and player state as well.
pub fn capture_levels(world: &mut World) -> StorageResult<usize> {
    // The normal Reconcile/Track/Refresh stages are authoritative. A pending
    // block swap can cause a drop/entity transfer during reconciliation; never
    // invoke it here and then commit before those gameplay effects have settled.
    if world.query::<&Dimension>().iter(world).any(|dimension| dimension.is_persistent() && dimension.has_pending_block_entity_swaps()) {
        return Err(StorageError::Malformed("block entity gameplay changes not yet reconciled"));
    }
    // Fresh generation may have finished after Track without a block edit.
    crate::block_entity::track_block_entity_chunks(world);
    crate::block_entity::refresh_block_entities(world);
    let dimensions: Vec<Entity> = world.query_filtered::<Entity, bevy_ecs::prelude::With<Dimension>>().iter(world).collect();
    let mut captured = 0;
    let mut failure = None;
    for entity in dimensions {
        let dimension = world.get::<Dimension>(entity).ok_or(StorageError::Malformed("missing dimension during capture"))?;
        if !dimension.is_persistent() {
            continue;
        }
        let dirty: std::collections::HashSet<_> = dimension.dirty_chunks().collect();
        let stored = crate::block_entity::stored_block_entities(world, entity, |chunk| dirty.contains(&chunk));
        if let Some(index) = world.get::<crate::block_entity::BlockEntityIndex>(entity)
            && dirty.iter().any(|&chunk| index.in_chunk(chunk).count() != stored.get(&chunk).map_or(0, Vec::len))
        {
            let err = StorageError::Malformed("block entity snapshot incomplete");
            error!("failed to capture level dimension {entity:?}: {err}");
            failure.get_or_insert(err);
            continue;
        }
        match world.get_mut::<Dimension>(entity).ok_or(StorageError::Malformed("missing dimension during capture"))?.capture_dirty_chunks(&stored) {
            Ok(count) => captured += count,
            Err(err) => { failure.get_or_insert(err); }
        }
    }
    failure.map_or(Ok(captured), Err)
}

/// Queues metadata independently of terrain capture so the gameplay caller can
/// refuse the entire epoch if any capture failed. The .dat file is separate
/// from the LevelDB transaction; metadata write failures have their own result.
pub fn capture_level_data(world: &mut World) -> StorageResult<()> {
    let mut failure = None;
    for (level, state) in world.query::<(&Level, &WorldState)>().iter(world) {
        if let Err(err) = level.save_level_data(state) {
            error!("failed to queue metadata for level {}: {err}", level.name);
            failure.get_or_insert(err);
        }
    }
    failure.map_or(Ok(()), Err)
}

/// Startup, after selecting generator and spawn, must reserve the identity base
/// on disk before gameplay can create or save actors. No epoch commit is implied.
pub fn save_level_data_blocking(world: &mut World, entity: Entity) -> StorageResult<()> {
    let level = world.get::<Level>(entity).ok_or(StorageError::Malformed("missing level during metadata save"))?;
    let Some(handle) = level.storage().cloned() else { return Ok(()) };
    let state = world.get::<WorldState>(entity).ok_or(StorageError::Malformed("missing world state during metadata save"))?;
    let data = level.metadata_snapshot(state);
    let mut open = world.get_resource_mut::<OpenStorages>().ok_or(StorageError::Malformed("missing open level storage"))?;
    let storage = open.get_mut(handle.path()).filter(|storage| Arc::ptr_eq(storage.handle(), &handle)).ok_or(StorageError::Malformed("level metadata storage mismatch"))?;
    storage.write_level_data(&data)
}

/// A legacy direct-mode save for importers/tests. In gameplay mode it only stages
/// data, and must never be used as evidence that an epoch has been committed.
pub fn save_levels(world: &mut World) -> usize {
    let dimensions: Vec<Entity> = world.query_filtered::<Entity, bevy_ecs::prelude::With<Dimension>>().iter(world).collect();
    let mut saved = 0;
    for entity in dimensions {
        saved += save_dimension(world, entity);
    }
    if let Err(err) = capture_level_data(world) {
        error!("level metadata capture was incomplete: {err}");
    }
    saved
}

/// Wait for accepted writes. A gameplay driver must refuse to flush unsealed
/// staged work rather than turning a partial capture into a committed epoch.
pub fn flush_levels(world: &mut World) -> StorageResult<()> {
    if world.get_resource::<OpenStorages>().is_none() {
        let persistent = world.query::<&Level>().iter(world).any(|level| level.storage().is_some());
        return if persistent { Err(StorageError::Malformed("missing open level storage")) } else { Ok(()) };
    }
    let mut open = world.resource_mut::<OpenStorages>();
    let mut failure = None;
    for storage in open.iter_mut() {
        if let Err(err) = storage.flush_blocking() {
            error!("failed to write {} to disk: {err}", storage.path().display());
            failure.get_or_insert(err);
        }
    }
    failure.map_or(Ok(()), Err)
}

pub fn save_levels_blocking(world: &mut World) -> usize {
    let saved = save_levels(world);
    if flush_levels(world).is_err() {
        return 0;
    }
    saved
}

pub fn unsaved_chunks(world: &mut World) -> usize {
    world.query::<&Dimension>().iter(world).map(Dimension::unsaved_count).sum()
}

pub fn write_failures(world: &World) -> Vec<WriteFailure> {
    world
        .get_resource::<OpenStorages>()
        .map(|open| open.iter().filter_map(LevelStorage::write_failure).collect())
        .unwrap_or_default()
}

pub fn default_storage_mut(world: &mut World) -> Option<&mut LevelStorage> {
    let storage = default_level(world).storage()?.clone();
    world.get_resource_mut::<OpenStorages>()?.into_inner().get_mut(storage.path())
}

pub fn level_storages(world: &mut World) -> Vec<Arc<StorageHandle>> {
    world.query::<&Level>().iter(world).filter_map(Level::storage).cloned().collect()
}

#[derive(Resource, Default)]
pub struct OpenStorages(HashMap<PathBuf, LevelStorage>);

impl OpenStorages {
    pub fn get(&self, path: &Path) -> Option<&LevelStorage> {
        self.0.get(path)
    }

    pub fn get_mut(&mut self, path: &Path) -> Option<&mut LevelStorage> {
        self.0.get_mut(path)
    }

    pub fn insert(&mut self, storage: LevelStorage) {
        self.0.insert(storage.path().to_path_buf(), storage);
    }

    pub fn iter(&self) -> impl Iterator<Item = &LevelStorage> {
        self.0.values()
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut LevelStorage> {
        self.0.values_mut()
    }

    pub fn drive_requests(&mut self, deadline: Instant) -> Drive {
        self.drive(deadline, LevelStorage::drive_requests)
    }

    pub fn drive_jobs(&mut self, deadline: Instant) -> Drive {
        self.drive(deadline, LevelStorage::drive_jobs)
    }

    fn drive(&mut self, deadline: Instant, step: fn(&mut LevelStorage, Instant) -> Drive) -> Drive {
        let mut busy: Vec<&mut LevelStorage> = self.iter_mut().filter(|storage| storage.has_work()).collect();
        let count = busy.len();
        let mut next = Drive::Idle;
        for (index, storage) in busy.iter_mut().enumerate() {
            let now = Instant::now();
            let share = deadline.saturating_duration_since(now) / (count - index) as u32;
            next = match (next, step(storage, now + share)) {
                (Drive::Busy, _) | (_, Drive::Busy) => Drive::Busy,
                (Drive::At(first), Drive::At(second)) => Drive::At(first.min(second)),
                (Drive::At(at), Drive::Idle) | (Drive::Idle, Drive::At(at)) => Drive::At(at),
                (Drive::Idle, Drive::Idle) => Drive::Idle,
            };
        }
        self.0.retain(|_, storage| !storage.is_abandoned());
        next
    }

    pub fn register_tasks(world: &mut World) {
        world.init_resource::<Self>();
        Scheduler::register::<StorageRequestsTask, _>(world, Priority::Io, |budget: In<Budget>, mut open: ResMut<Self>| wake(open.drive_requests(budget.deadline())));
        Scheduler::register::<StorageJobsTask, _>(world, Priority::Background, |budget: In<Budget>, mut open: ResMut<Self>| wake(open.drive_jobs(budget.deadline())));
    }

    pub fn wake_tasks(open: Res<Self>, mut scheduler: ResMut<Scheduler>) {
        if open.iter().any(|storage| storage.has_work() || storage.is_abandoned()) {
            scheduler.wake::<StorageRequestsTask>();
            scheduler.wake::<StorageJobsTask>();
        }
    }
}

fn wake(drive: Drive) -> Wake {
    match drive {
        Drive::Idle => Wake::Done,
        Drive::Busy => Wake::Now,
        Drive::At(at) => Wake::At(at),
    }
}
