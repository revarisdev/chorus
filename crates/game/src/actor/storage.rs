use crate::actor::kind::ActorRegistry;
use crate::actor::viewers::Despawn;
use crate::entity::components::actor_id::ActorId;
use crate::entity::components::transform::Transform;
use crate::level::DimensionId;
use crate::level::dimension_type::DimensionType;
use crate::level::generator::dimension::Dimension;
use crate::level::{Dimensions, levels};
use crate::player::health::Dead;
use bevy_ecs::prelude::{Component, Entity, IntoScheduleConfigs, Local, QueryState, Res, Resource, Without, World};
use bevy_ecs::schedule::ScheduleConfigs;
use bevy_ecs::system::ScheduleSystem;
use chorus_level::storage::{ActorBatch, EntitiesResult};
use crossbeam_channel::{Receiver, Sender, unbounded};
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};
use tracing::error;

pub type SaveActor = fn(&World, Entity) -> Option<nbtx::Value>;
pub type LoadActor = fn(&mut World, &nbtx::Value, DimensionId) -> Option<Entity>;

#[derive(Component, Clone, Copy, Debug)]
pub struct ActorIdentifier(pub &'static str);

/// Tags that describe the moment an actor was saved and would be wrong by the next save.
const MOMENTARY_TAGS: [&str; 7] = ["Air", "AttackTime", "DeathTime", "FallDistance", "Fire", "HurtTime", "PortalCooldown"];

/// What an actor was loaded from. The id is not its unique id in worlds from other servers,
/// and `extra` holds the tags its kind doesn't save itself.
#[derive(Component, Clone, Debug)]
struct StoredActor {
    id: i64,
    extra: nbtx::Compound,
}

impl StoredActor {
    fn new(id: i64, stored: nbtx::Value, saved: Option<nbtx::Value>) -> Self {
        let (nbtx::Value::Compound(mut extra), Some(nbtx::Value::Compound(saved))) = (stored, saved) else {
            return Self { id, extra: nbtx::Compound::new() };
        };
        extra.retain(|key, _| !saved.contains_key(key) && !MOMENTARY_TAGS.iter().any(|tag| key == tag));
        Self { id, extra }
    }

    fn complete(&self, saved: &mut nbtx::Value) {
        let nbtx::Value::Compound(saved) = saved else { return };
        for (key, value) in &self.extra {
            if !saved.contains_key(key) {
                saved.insert(key.clone(), value.clone());
            }
        }
    }
}

/// The actors stored in a chunk. The dormant ones have no entity, so what is stored of them stays untouched.
/// A list that couldn't be read is not written over while its chunk stays loaded.
#[derive(Clone, Default)]
struct StoredList {
    live: Vec<i64>,
    dormant: Vec<i64>,
    unreadable: bool,
}

impl StoredList {
    fn is_empty(&self) -> bool {
        self.live.is_empty() && self.dormant.is_empty()
    }

    fn ids(&self) -> impl Iterator<Item = i64> {
        self.live.iter().chain(&self.dormant).copied()
    }
}

#[derive(Resource, Default)]
struct StoredActorChunks(HashMap<ActorChunk, StoredList>);

/// The chunks whose list is still to be read, so writing one would drop what is stored.
fn unread_chunks(world: &World) -> HashSet<ActorChunk> {
    let stored = &world.resource::<StoredActorChunks>().0;
    let available = levels::dimensions(world).into_iter().filter(|dimension| DimensionType::from_id(dimension.id().0).is_some());
    let available = available.flat_map(|dimension| dimension.available().iter().map(|&(x, z)| (dimension.id(), x, z)));
    let queued = world.resource::<ActorLoadQueue>().queued.iter().copied();
    let unlisted = available.chain(queued).filter(|chunk| !stored.contains_key(chunk));
    world.resource::<ActorLoads>().pending.iter().copied().chain(unlisted).collect()
}

#[derive(Resource, Default)]
pub struct DeferredActorSaves(HashMap<ActorChunk, bool>);

impl DeferredActorSaves {
    fn add(&mut self, chunk: ActorChunk, despawn: bool) {
        *self.0.entry(chunk).or_default() |= despawn;
    }

    fn is_despawning(&self, chunk: &ActorChunk) -> bool {
        self.0.get(chunk).copied().unwrap_or(false)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn take_ready(&mut self, unread: &HashSet<ActorChunk>) -> (HashSet<ActorChunk>, HashSet<ActorChunk>) {
        let (mut despawn, mut keep) = (HashSet::new(), HashSet::new());
        self.0.retain(|chunk, with_despawn| {
            if unread.contains(chunk) {
                return true;
            }
            if *with_despawn {
                despawn.insert(*chunk)
            } else {
                keep.insert(*chunk)
            };
            false
        });
        (despawn, keep)
    }
}

fn identifier(nbt: &nbtx::Value) -> Option<String> {
    match nbt {
        nbtx::Value::Compound(tag) => match tag.get("identifier".as_bytes()) {
            Some(nbtx::Value::String(identifier)) => Some(identifier.to_string()),
            _ => None,
        },
        _ => None,
    }
}

pub const ACTOR_LOADS_PER_TICK: usize = 24;

type ActorChunk = (DimensionId, i32, i32);
type SavedActor = (Entity, &'static str, i64, ActorChunk);
type ActorQuery = (Entity, &'static ActorIdentifier, &'static ActorId, &'static Transform, &'static DimensionId);
pub type ActorScan = QueryState<ActorQuery, Without<Despawn>>;

#[derive(Resource, Default)]
pub struct ActorLoadQueue {
    queue: VecDeque<ActorChunk>,
    queued: HashSet<ActorChunk>,
}

impl ActorLoadQueue {
    pub fn push(&mut self, chunk: ActorChunk) {
        if self.queued.insert(chunk) {
            self.queue.push_back(chunk);
        }
    }

    pub fn is_pending(&self, dimension: DimensionId, x: i32, z: i32) -> bool {
        self.queued.contains(&(dimension, x, z))
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    fn take(&mut self, limit: usize) -> Vec<ActorChunk> {
        let count = limit.min(self.queue.len());
        let taken: Vec<ActorChunk> = self.queue.drain(..count).collect();
        for chunk in &taken {
            self.queued.remove(chunk);
        }
        taken
    }
}

#[derive(Resource)]
pub struct ActorLoads {
    pending: HashSet<ActorChunk>,
    sink: Sender<EntitiesResult>,
    replies: Receiver<EntitiesResult>,
}

impl Default for ActorLoads {
    fn default() -> Self {
        let (sink, replies) = unbounded();
        Self {
            pending: HashSet::new(),
            sink,
            replies,
        }
    }
}

impl ActorLoads {
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
}

const FINISH_LOADS_TIMEOUT: Duration = Duration::from_secs(10);

pub fn has_available_chunks(level: Option<Dimensions>, queue: Option<Res<ActorLoadQueue>>, loads: Option<Res<ActorLoads>>) -> bool {
    queue.is_some_and(|queue| !queue.is_empty()) || loads.is_some_and(|loads| !loads.is_empty()) || level.is_some_and(|level| level.iter().any(Dimension::has_available))
}

pub fn has_unloaded_chunks(level: Option<Dimensions>, deferred: Option<Res<DeferredActorSaves>>) -> bool {
    deferred.is_some_and(|deferred| !deferred.is_empty()) || level.is_some_and(|level| level.iter().any(Dimension::has_unloaded))
}

fn init_resources(world: &mut World) {
    world.init_resource::<StoredActorChunks>();
    world.init_resource::<ActorLoadQueue>();
    world.init_resource::<ActorLoads>();
    world.init_resource::<DeferredActorSaves>();
}

pub fn load_chunk_actors(world: &mut World) {
    init_resources(world);
    let available: Vec<ActorChunk> = world
        .query::<&mut Dimension>()
        .iter_mut(world)
        .flat_map(|mut dimension| {
            let id = dimension.id();
            dimension.take_available().into_iter().map(move |(x, z)| (id, x, z))
        })
        .collect();
    let Some(storage) = levels::default_level(world).storage().cloned() else { return };

    let mut queue = world.resource_mut::<ActorLoadQueue>();
    for chunk in available {
        queue.push(chunk);
    }
    let batch = queue.take(ACTOR_LOADS_PER_TICK);

    for chunk @ (dimension_id, x, z) in batch {
        let Some(dimension) = DimensionType::from_id(dimension_id.0) else { continue };
        let still_loaded = is_loaded(world, &chunk);
        if !still_loaded && !world.resource::<DeferredActorSaves>().0.contains_key(&chunk) {
            continue;
        }
        let mut loads = world.resource_mut::<ActorLoads>();
        if loads.pending.insert(chunk) {
            storage.request_entities(dimension, x, z, loads.sink.clone());
        }
    }
    spawn_loaded_actors(world);
}

fn spawn_loaded_actors(world: &mut World) {
    let replies: Vec<EntitiesResult> = world.resource::<ActorLoads>().replies.try_iter().collect();
    if replies.is_empty() {
        return;
    }
    let mut live: HashSet<i64> = world
        .query_filtered::<(&ActorId, Option<&StoredActor>), Without<Despawn>>()
        .iter(world)
        .map(|(actor, stored)| stored.map_or(actor.unique_id, |stored| stored.id))
        .collect();
    for (dimension, x, z, loaded) in replies {
        let dimension_id = DimensionId(dimension.id());
        let chunk = (dimension_id, x, z);
        world.resource_mut::<ActorLoads>().pending.remove(&chunk);
        let stored = match loaded {
            Ok(stored) => stored,
            Err(err) => {
                error!("failed to load the actors of chunk ({x}, {z}) in {}, leaving them as they are stored: {err}", dimension.name());
                world.resource_mut::<StoredActorChunks>().0.entry(chunk).or_insert(StoredList {
                    unreadable: true,
                    ..StoredList::default()
                });
                continue;
            }
        };
        // A chunk can be listed before its actors are loaded. That list is newer than what was read if there was a save in between.
        let known = world.resource::<StoredActorChunks>().0.get(&chunk).filter(|list| !list.unreadable).cloned();
        let still_loaded = is_loaded(world, &chunk);
        if !still_loaded || world.resource::<DeferredActorSaves>().is_despawning(&chunk) {
            let list = StoredList {
                dormant: stored.ids.into_iter().chain(stored.unreadable).collect(),
                ..StoredList::default()
            };
            if known.is_none() {
                world.resource_mut::<StoredActorChunks>().0.insert(chunk, list);
            }
            if still_loaded {
                world.resource_mut::<ActorLoadQueue>().push(chunk);
            }
            continue;
        }
        // Unread until every actor is spawned, so a save after a panic in here leaves the chunk alone.
        world.resource_mut::<ActorLoads>().pending.insert(chunk);
        let listed = |id: &i64| known.as_ref().is_none_or(|known| known.ids().any(|listed| listed == *id));
        let gone = |id: &i64| known.as_ref().is_some_and(|known| known.live.contains(id));
        let mut list = StoredList {
            dormant: stored.unreadable.into_iter().filter(|id| listed(id)).collect(),
            ..StoredList::default()
        };
        for (id, nbt) in stored.ids.into_iter().zip(stored.entities).filter(|(id, _)| listed(id)) {
            if !live.contains(&id) && !gone(&id) {
                let kind = identifier(&nbt).and_then(|identifier| world.resource::<ActorRegistry>().get(identifier.as_str()).copied());
                let Some((kind, entity)) = kind.and_then(|kind| Some((kind, (kind.load)(world, &nbt, dimension_id)?))) else {
                    list.dormant.push(id);
                    continue;
                };
                let actor = StoredActor::new(id, nbt, (kind.save)(world, entity));
                world.entity_mut(entity).insert(actor);
                live.insert(id);
            }
            list.live.push(id);
        }
        world.resource_mut::<StoredActorChunks>().0.insert(chunk, list);
        world.resource_mut::<ActorLoads>().pending.remove(&chunk);
    }
}

fn chunk_of(transform: &Transform, dimension: DimensionId) -> ActorChunk {
    (dimension, (transform.position.x.floor() as i32) >> 4, (transform.position.z.floor() as i32) >> 4)
}

fn is_loaded(world: &World, chunk: &ActorChunk) -> bool {
    levels::dimension(world, chunk.0).is_some_and(|dimension| dimension.get_chunk(chunk.1, chunk.2).is_some())
}

fn stored_id(world: &World, entity: Entity, actor: &ActorId) -> i64 {
    world.get::<StoredActor>(entity).map_or(actor.unique_id, |stored| stored.id)
}

/// Queues the chunks that an actor to save was moved to while they aren't loaded, as their lists have to be read before they are written.
fn queue_unloaded_homes(world: &mut World, scan: &mut ActorScan, only: Option<&HashSet<ActorChunk>>) {
    let lists = &world.resource::<StoredActorChunks>().0;
    let listed = only.map(|only| only.iter().filter_map(|chunk| lists.get(chunk)).flat_map(|list| &list.live).copied().collect::<HashSet<i64>>());
    let homes: HashSet<ActorChunk> = scan
        .iter(world)
        .filter(|(entity, _, actor, ..)| listed.as_ref().is_none_or(|listed| listed.contains(&stored_id(world, *entity, actor))))
        .map(|(.., transform, dimension)| chunk_of(transform, *dimension))
        .collect();
    let unknown = |chunk: &ActorChunk| {
        DimensionType::from_id(chunk.0.0).is_some()
            && !lists.contains_key(chunk)
            && only.is_none_or(|only| !only.contains(chunk))
            && levels::dimension(world, chunk.0).is_some_and(|dimension| dimension.get_chunk(chunk.1, chunk.2).is_none())
    };
    let unloaded: Vec<ActorChunk> = homes.into_iter().filter(unknown).collect();
    for chunk in unloaded {
        world.resource_mut::<ActorLoadQueue>().push(chunk);
        world.resource_mut::<DeferredActorSaves>().add(chunk, false);
    }
}

pub fn finish_actor_loads(world: &mut World) {
    init_resources(world);
    let mut scan = ActorScan::new(world);
    queue_unloaded_homes(world, &mut scan, None);
    let started = Instant::now();
    loop {
        save_ready_chunks(world, &mut scan);
        load_chunk_actors(world);
        if unread_chunks(world).is_empty() && world.resource::<DeferredActorSaves>().is_empty() {
            return;
        }
        if started.elapsed() > FINISH_LOADS_TIMEOUT {
            error!("gave up waiting for the actors of {} chunks before saving", unread_chunks(world).len());
            return;
        }
        let Some(storage) = levels::default_storage_mut(world) else { return };
        let deadline = Instant::now() + Duration::from_millis(1);
        storage.drive_requests(deadline);
        if !storage.has_work() {
            std::thread::yield_now();
        }
    }
}

fn save_actors(world: &mut World, scan: &mut ActorScan, only: Option<&HashSet<ActorChunk>>, despawn: bool) {
    init_resources(world);
    let Some(storage) = levels::default_level(world).storage().cloned() else { return };

    queue_unloaded_homes(world, scan, only);
    let unread = unread_chunks(world);
    let included = |chunk: &ActorChunk| only.is_none_or(|only| only.contains(chunk));
    let selected = |chunk: &ActorChunk| included(chunk) && !unread.contains(chunk);
    let mut deferred = world.resource_mut::<DeferredActorSaves>();
    for chunk in unread.iter().filter(|chunk| included(chunk)) {
        deferred.add(*chunk, despawn);
    }

    let lists = &world.resource::<StoredActorChunks>().0;
    let unreadable: HashSet<ActorChunk> = lists.iter().filter(|(_, list)| list.unreadable).map(|(chunk, _)| *chunk).collect();
    let listed: HashSet<i64> = lists.iter().filter(|(chunk, _)| selected(chunk)).flat_map(|(_, list)| &list.live).copied().collect();
    let actors: Vec<SavedActor> = scan
        .iter(world)
        .filter_map(|(entity, kind, actor, transform, dimension)| {
            let chunk = chunk_of(transform, *dimension);
            let id = stored_id(world, entity, actor);
            (selected(&chunk) || listed.contains(&id)).then_some((entity, kind.0, id, chunk))
        })
        .collect();

    let mut batch = ActorBatch::default();
    // None keeps an actor on the list it is on, for when the list of its own chunk isn't known.
    let mut homes: HashMap<i64, Option<ActorChunk>> = HashMap::new();
    for &(entity, kind, id, chunk) in &actors {
        if world.get::<Dead>(entity).is_some() || DimensionType::from_id(chunk.0.0).is_none() {
            continue;
        }
        let save = world.resource::<ActorRegistry>().get(kind).map(|kind| kind.save);
        let Some(mut nbt) = save.and_then(|save| save(world, entity)) else { continue };
        if let Some(actor) = world.get::<StoredActor>(entity) {
            actor.complete(&mut nbt);
        }
        let written = batch.put(id, &nbt).inspect_err(|err| error!("failed to save a {kind}: {err}")).is_ok();
        homes.insert(id, (written && !unread.contains(&chunk) && !unreadable.contains(&chunk)).then_some(chunk));
    }

    // Not taken earlier, so a panic in a kind's save function leaves the lists in place.
    let mut stored = std::mem::take(&mut world.resource_mut::<StoredActorChunks>().0);
    let mut changed: HashSet<ActorChunk> = homes.values().flatten().copied().collect();
    for (chunk, list) in &mut stored {
        let before = list.live.len();
        list.live.retain(|id| match homes.get(id) {
            Some(home) => home.is_none_or(|home| home == *chunk),
            None if selected(chunk) => {
                batch.delete(*id);
                false
            }
            None => true,
        });
        if list.live.len() != before {
            changed.insert(*chunk);
        }
    }
    for (id, home) in &homes {
        if let Some(chunk) = home {
            let list = stored.entry(*chunk).or_default();
            if !list.live.contains(id) {
                list.live.push(*id);
            }
        }
    }
    for chunk @ (dimension, x, z) in changed {
        if let Some(dimension) = DimensionType::from_id(dimension.0) {
            batch.list(dimension, x, z, stored[&chunk].ids());
        }
    }
    storage.save_actors(batch);

    if despawn {
        let mut gone = HashSet::new();
        for (entity, _, id, _) in actors.into_iter().filter(|(.., chunk)| selected(chunk)) {
            world.entity_mut(entity).insert(Despawn);
            if homes.contains_key(&id) {
                gone.insert(id);
            }
        }
        for (chunk, list) in &mut stored {
            list.dormant.extend(list.live.extract_if(.., |id| gone.contains(id)));
            if selected(chunk) && list.live.is_empty() {
                list.dormant.clear();
            }
        }
    }
    stored.retain(|chunk, list| !list.is_empty() || !selected(chunk) || (list.unreadable && is_loaded(world, chunk)));
    world.resource_mut::<StoredActorChunks>().0 = stored;
}

pub fn save_unloaded_chunk_actors(world: &mut World, mut scan: Local<Option<ActorScan>>) {
    let scan = scan.get_or_insert_with(|| QueryState::new(world));
    save_ready_chunks(world, scan);
}

fn save_ready_chunks(world: &mut World, scan: &mut ActorScan) {
    init_resources(world);
    let unloaded: Vec<ActorChunk> = world
        .query::<&mut Dimension>()
        .iter_mut(world)
        .flat_map(|mut dimension| {
            let id = dimension.id();
            dimension.take_unloaded().into_iter().map(move |(x, z)| (id, x, z))
        })
        .collect();
    let mut deferred = world.resource_mut::<DeferredActorSaves>();
    for chunk in unloaded {
        deferred.add(chunk, true);
    }
    let unread = unread_chunks(world);
    let (despawn, keep) = world.resource_mut::<DeferredActorSaves>().take_ready(&unread);
    for (chunks, despawn) in [(despawn, true), (keep, false)] {
        if !chunks.is_empty() {
            save_actors(world, scan, Some(&chunks), despawn);
        }
    }
}

pub fn chunk_actor_systems() -> ScheduleConfigs<ScheduleSystem> {
    (save_unloaded_chunk_actors.run_if(has_unloaded_chunks), load_chunk_actors.run_if(has_available_chunks)).chain()
}

pub fn save_all_actors(world: &mut World) {
    let mut scan = ActorScan::new(world);
    save_actors(world, &mut scan, None, false);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actor::kind::ActorKind;
    use crate::actor::kind::SpawnContext;
    use crate::level::{DefaultLevel, InLevel, Level, levels};
    use crate::registry::block_registry::BlockRegistry;
    use crate::server::ServerState;
    use crate::worldgen::void::VoidGenerator;
    use bevy_ecs::prelude::With;
    use bevy_ecs::schedule::Schedule;
    use bevy_ecs::system::RunSystemOnce;
    use chorus_level::storage::StorageError;
    use chorus_vanilla_data::VanillaBlocks;
    use glam::{Vec2, Vec3};
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    const MOB: ActorKind = ActorKind::new("test:mob", 0.9, 0.9).physics(0.08, 0.02).mob(0.25, 0.0).health(10.0);

    fn overworld(world: &mut World) -> bevy_ecs::world::Mut<'_, Dimension> {
        levels::dimension_mut(world, DimensionId(0)).expect("overworld dimension not initialised")
    }

    fn load(world: &mut World, x: i32, z: i32) {
        overworld(world).request_chunk(x, z);
        while overworld(world).get_chunk(x, z).is_none() {
            levels::default_storage_mut(world).unwrap().drive_requests(Instant::now() + Duration::from_millis(1));
            overworld(world).tick();
            std::thread::yield_now();
        }
    }

    fn pig(world: &mut World, id: i64) -> Entity {
        MOB.spawn_in_world(
            world,
            SpawnContext {
                actor: ActorId { unique_id: id, runtime_id: id as u64 },
                position: Vec3::new(20.5, 64.0, -3.25),
                rotation: Vec2::ZERO,
                velocity: Vec3::ZERO,
                dimension: DimensionId(0),
            },
        )
    }

    fn unload(world: &mut World, x: i32, z: i32) {
        overworld(world).unload_candidates(&mut HashSet::from([(x, z)]), |_, _| false, 8, &mut Default::default());
        world.run_system_once(save_unloaded_chunk_actors).unwrap();
        let despawned: Vec<Entity> = world.query_filtered::<Entity, With<Despawn>>().iter(world).collect();
        for entity in despawned {
            world.despawn(entity);
        }
    }

    fn stored(world: &mut World, x: i32, z: i32) -> Vec<nbtx::Value> {
        levels::default_storage_mut(world).unwrap().load_entities(DimensionType::Overworld, x, z).unwrap()
    }

    fn world_with_level(name: &str) -> (World, PathBuf) {
        bevy_tasks::ComputeTaskPool::get_or_init(bevy_tasks::TaskPool::default);
        bevy_tasks::AsyncComputeTaskPool::get_or_init(bevy_tasks::TaskPool::default);
        bevy_tasks::IoTaskPool::get_or_init(bevy_tasks::TaskPool::default);
        let directory = std::env::temp_dir().join(format!("chorus_actor_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut world = World::new();
        world.run_system_once(BlockRegistry::init).unwrap();
        world.insert_resource(ServerState::new());
        let mut kinds = ActorRegistry::default();
        kinds.register(MOB);
        world.insert_resource(kinds);
        let (level, _) = Level::open(&directory, "test", 0, world.resource::<BlockRegistry>(), 1);
        let air_id = world.resource::<BlockRegistry>().air().raw();
        let level = {
            let level = world.spawn(level).id();
            world.insert_resource(DefaultLevel(level));
            level
        };
        world.spawn((
            Dimension::new(
                DimensionType::Overworld,
                VoidGenerator {
                    biome: 1,
                    air_id,
                    min_sub_chunk_y: DimensionType::Overworld.min_sub_chunk_y(),
                    sub_chunk_count: DimensionType::Overworld.sub_chunk_count(),
                },
            ),
            InLevel(level),
        ));
        load(&mut world, 1, -1);
        overworld(&mut world).take_available();
        (world, directory)
    }

    #[test]
    fn a_save_while_actors_are_loading_is_deferred_until_they_land_and_keeps_them() {
        let (mut world, directory) = world_with_level("pending");
        let first = pig(&mut world, 7);
        save_all_actors(&mut world);
        world.despawn(first);
        world.resource_mut::<StoredActorChunks>().0.clear();
        world.init_resource::<DeferredActorSaves>();
        world.init_resource::<ActorLoadQueue>();
        world.resource_mut::<ActorLoadQueue>().push((DimensionId(0), 1, -1));
        world.run_system_once(load_chunk_actors).unwrap();
        assert!(!world.resource::<ActorLoads>().is_empty());

        save_all_actors(&mut world);

        assert!(!world.resource::<DeferredActorSaves>().is_empty());
        assert_eq!(world.query::<&ActorId>().iter(&world).count(), 0);
        assert!(
            levels::default_storage_mut(&mut world).unwrap().load_entities(DimensionType::Overworld, 1, -1).unwrap().len() == 1,
            "the stored actor is untouched"
        );
        let started = Instant::now();
        while !world.resource::<DeferredActorSaves>().is_empty() || !world.resource::<ActorLoads>().is_empty() {
            assert!(started.elapsed() < Duration::from_secs(10), "the actor load never answered");
            levels::default_storage_mut(&mut world).unwrap().drive_requests(Instant::now() + Duration::from_millis(1));
            world.run_system_once(load_chunk_actors).unwrap();
            world.run_system_once(save_unloaded_chunk_actors).unwrap();
        }
        assert_eq!(world.query::<&ActorId>().iter(&world).count(), 1);
        assert_eq!(levels::default_storage_mut(&mut world).unwrap().load_entities(DimensionType::Overworld, 1, -1).unwrap().len(), 1);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn actors_whose_load_lands_after_their_chunk_unloaded_stay_stored() {
        let (mut world, directory) = world_with_level("late");
        let first = pig(&mut world, 7);
        save_all_actors(&mut world);
        world.despawn(first);
        world.resource_mut::<StoredActorChunks>().0.clear();
        world.init_resource::<ActorLoadQueue>();
        world.resource_mut::<ActorLoadQueue>().push((DimensionId(0), 1, -1));
        world.run_system_once(load_chunk_actors).unwrap();
        overworld(&mut world).unload_candidates(&mut HashSet::from([(1, -1)]), |_, _| false, 8, &mut Default::default());
        assert!(levels::dimension(&world, DimensionId(0)).unwrap().get_chunk(1, -1).is_none());

        let started = Instant::now();
        while !world.resource::<ActorLoads>().is_empty() {
            assert!(started.elapsed() < Duration::from_secs(10), "the actor load never answered");
            levels::default_storage_mut(&mut world).unwrap().drive_requests(Instant::now() + Duration::from_millis(1));
            world.run_system_once(load_chunk_actors).unwrap();
        }
        save_all_actors(&mut world);

        assert_eq!(world.query::<&ActorId>().iter(&world).count(), 0);
        assert_eq!(levels::default_storage_mut(&mut world).unwrap().load_entities(DimensionType::Overworld, 1, -1).unwrap().len(), 1);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn a_full_save_keeps_the_actors_of_unloaded_chunks() {
        let (mut world, directory) = world_with_level("unloaded");
        pig(&mut world, 7);
        unload(&mut world, 1, -1);
        assert_eq!(stored(&mut world, 1, -1).len(), 1);

        save_all_actors(&mut world);

        assert_eq!(stored(&mut world, 1, -1).len(), 1);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn an_actor_that_crossed_a_border_survives_both_unloads() {
        let (mut world, directory) = world_with_level("border");
        let mob = pig(&mut world, 7);
        load(&mut world, 2, -1);
        load_actors(&mut world);
        save_all_actors(&mut world);
        world.get_mut::<Transform>(mob).unwrap().position.x = 36.5;

        unload(&mut world, 2, -1);
        unload(&mut world, 1, -1);

        assert_eq!((stored(&mut world, 1, -1).len(), stored(&mut world, 2, -1).len()), (0, 1));
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn an_actor_that_crossed_a_border_stays_stored_when_its_old_chunk_unloads_first() {
        let (mut world, directory) = world_with_level("old_first");
        let mob = pig(&mut world, 7);
        pig(&mut world, 8);
        load(&mut world, 2, -1);
        load_actors(&mut world);
        save_all_actors(&mut world);
        world.get_mut::<Transform>(mob).unwrap().position.x = 36.5;

        unload(&mut world, 1, -1);

        assert_eq!((stored(&mut world, 1, -1).len(), stored(&mut world, 2, -1).len()), (1, 1));
        assert!(world.get_entity(mob).is_ok());
        unload(&mut world, 2, -1);
        assert_eq!((stored(&mut world, 1, -1).len(), stored(&mut world, 2, -1).len()), (1, 1));
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn an_actor_that_crossed_into_a_chunk_that_is_still_loading_stays_stored() {
        let (mut world, directory) = world_with_level("into_loading");
        load_actors(&mut world);
        let mob = pig(&mut world, 7);
        save_all_actors(&mut world);
        load(&mut world, 2, -1);
        world.run_system_once(load_chunk_actors).unwrap();
        world.get_mut::<Transform>(mob).unwrap().position.x = 36.5;

        unload(&mut world, 1, -1);
        assert_eq!(stored(&mut world, 1, -1).len(), 1);

        finish_actor_loads(&mut world);
        save_all_actors(&mut world);
        assert_eq!((stored(&mut world, 1, -1).len(), stored(&mut world, 2, -1).len()), (0, 1));
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn an_actor_listed_by_two_chunks_is_loaded_once() {
        let (mut world, directory) = world_with_level("listed_twice");
        let mob = pig(&mut world, 7);
        let nbt = (world.resource::<ActorRegistry>().get("test:mob").unwrap().save)(&world, mob).unwrap();
        world.despawn(mob);
        let storage = levels::default_level(&world).storage().cloned().unwrap();
        for x in [1, 2] {
            storage.save_entities(DimensionType::Overworld, x, -1, &[(7, nbt.clone())], &HashSet::new(), &[]).unwrap();
        }
        load(&mut world, 2, -1);
        load_actors(&mut world);
        assert_eq!(world.query::<&ActorId>().iter(&world).count(), 1);

        save_all_actors(&mut world);

        assert_eq!((stored(&mut world, 1, -1).len(), stored(&mut world, 2, -1).len()), (1, 0));
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    fn stored_tag(identifier: &str, unique_id: i64) -> nbtx::Value {
        let mut tag = crate::actor::kind::base_tag("test:mob", &ActorId { unique_id, runtime_id: 0 }, &Transform::at(Vec3::new(20.5, 64.0, -3.25)), true, 0.0);
        tag.insert("identifier".into(), nbtx::Value::String(identifier.into()));
        tag.insert("CustomName".into(), nbtx::Value::String("Bessie".into()));
        nbtx::Value::Compound(tag)
    }

    fn store(world: &World, x: i32, z: i32, entities: &[(i64, nbtx::Value)]) {
        let storage = levels::default_level(world).storage().unwrap();
        storage.save_entities(DimensionType::Overworld, x, z, entities, &HashSet::new(), &[]).unwrap();
    }

    fn load_actors(world: &mut World) {
        world.init_resource::<ActorLoadQueue>();
        world.resource_mut::<ActorLoadQueue>().push((DimensionId(0), 1, -1));
        world.run_system_once(load_chunk_actors).unwrap();
        finish_actor_loads(world);
    }

    #[test]
    fn actors_of_unknown_kinds_stay_stored_as_they_are() {
        let (mut world, directory) = world_with_level("unknown");
        let cow = stored_tag("test:cow", 5);
        store(&world, 1, -1, &[(5, cow.clone()), (7, stored_tag("test:mob", 7))]);
        load_actors(&mut world);
        let mob = world.query_filtered::<Entity, With<ActorId>>().single(&world).unwrap();

        save_all_actors(&mut world);
        assert_eq!(stored(&mut world, 1, -1).len(), 2);
        world.despawn(mob);
        save_all_actors(&mut world);
        assert_eq!(stored(&mut world, 1, -1), std::slice::from_ref(&cow));
        unload(&mut world, 1, -1);
        save_all_actors(&mut world);

        assert_eq!(stored(&mut world, 1, -1), [cow]);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn a_save_after_a_panic_while_loading_a_chunk_leaves_its_actors_stored() {
        let (mut world, directory) = world_with_level("load_panic");
        world
            .resource_mut::<ActorRegistry>()
            .register(ActorKind::new("test:broken", 0.9, 0.9).storage(|_, _| None, |_, _, _| panic!("broken actor")));
        store(&world, 1, -1, &[(7, stored_tag("test:mob", 7)), (8, stored_tag("test:broken", 8)), (9, stored_tag("test:mob", 9))]);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| load_actors(&mut world)));
        assert!(outcome.is_err());

        save_all_actors(&mut world);

        assert_eq!(stored(&mut world, 1, -1).len(), 3);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn an_actor_keeps_the_tags_its_kind_does_not_save() {
        let (mut world, directory) = world_with_level("extra_tags");
        let nbtx::Value::Compound(mut tag) = stored_tag("test:mob", 7) else { unreachable!() };
        tag.insert("Fire".into(), nbtx::Value::Short(80));
        store(&world, 1, -1, &[(7, nbtx::Value::Compound(tag))]);
        load_actors(&mut world);
        let mob = world.query_filtered::<Entity, With<ActorId>>().single(&world).unwrap();
        world.get_mut::<Transform>(mob).unwrap().position.x = 21.5;

        unload(&mut world, 1, -1);

        let saved = stored(&mut world, 1, -1);
        let nbtx::Value::Compound(saved) = &saved[0] else { unreachable!() };
        assert_eq!(saved.get("CustomName".as_bytes()), Some(&nbtx::Value::String("Bessie".into())));
        assert_eq!(saved.get("Pos".as_bytes()), Some(&nbtx::Value::List(nbtx::ValueList::Float(vec![21.5, 64.0, -3.25]))));
        assert!(!saved.contains_key("Fire".as_bytes()));
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn an_actor_stored_under_another_id_is_not_stored_twice() {
        let (mut world, directory) = world_with_level("other_id");
        store(&world, 1, -1, &[(5, stored_tag("test:mob", 7))]);
        load_actors(&mut world);
        assert_eq!(world.query::<&ActorId>().single(&world).unwrap().unique_id, 7);

        save_all_actors(&mut world);
        assert_eq!(stored(&mut world, 1, -1).len(), 1);
        let mob = world.query_filtered::<Entity, With<ActorId>>().single(&world).unwrap();
        world.despawn(mob);
        save_all_actors(&mut world);

        assert!(stored(&mut world, 1, -1).is_empty());
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn a_save_before_the_stored_actors_of_a_chunk_are_requested_keeps_them() {
        let (mut world, directory) = world_with_level("queued");
        store(&world, 1, -1, &[(5, stored_tag("test:mob", 5))]);
        world.init_resource::<ActorLoadQueue>();
        world.resource_mut::<ActorLoadQueue>().push((DimensionId(0), 1, -1));
        pig(&mut world, 7);

        save_all_actors(&mut world);
        assert_eq!(stored(&mut world, 1, -1).len(), 1);

        finish_actor_loads(&mut world);
        save_all_actors(&mut world);
        assert_eq!(stored(&mut world, 1, -1).len(), 2);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn an_actor_in_a_chunk_that_unloads_before_its_stored_ones_land_is_added_to_them() {
        for requested in [false, true] {
            let (mut world, directory) = world_with_level("unread");
            store(&world, 1, -1, &[(5, stored_tag("test:mob", 5))]);
            world.init_resource::<ActorLoadQueue>();
            world.resource_mut::<ActorLoadQueue>().push((DimensionId(0), 1, -1));
            pig(&mut world, 7);
            if requested {
                world.run_system_once(load_chunk_actors).unwrap();
            }

            unload(&mut world, 1, -1);
            finish_actor_loads(&mut world);

            assert_eq!(stored(&mut world, 1, -1).len(), 2);
            assert_eq!(world.query_filtered::<&ActorId, Without<Despawn>>().iter(&world).count(), 0);
            save_all_actors(&mut world);
            assert_eq!(stored(&mut world, 1, -1).len(), 2);
            drop(world);
            let _ = std::fs::remove_dir_all(directory);
        }
    }

    #[test]
    fn a_save_after_a_panic_while_saving_keeps_the_actors_without_an_entity() {
        static BROKEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);
        let (mut world, directory) = world_with_level("save_panic");
        world.resource_mut::<ActorRegistry>().register(MOB.storage(
            |world, entity| {
                assert!(!BROKEN.swap(false, std::sync::atomic::Ordering::SeqCst), "broken actor");
                crate::actor::kind::save_actor(world, entity)
            },
            crate::actor::kind::load_actor,
        ));
        store(&world, 1, -1, &[(5, stored_tag("test:cow", 5))]);
        load_actors(&mut world);
        pig(&mut world, 7);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| save_all_actors(&mut world)));
        assert!(outcome.is_err());

        save_all_actors(&mut world);

        assert_eq!(stored(&mut world, 1, -1).len(), 2);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn an_actor_in_a_chunk_that_is_not_loaded_is_added_to_its_stored_ones() {
        let (mut world, directory) = world_with_level("stray");
        load_actors(&mut world);
        let mob = pig(&mut world, 7);
        store(&world, 2, -1, &[(5, stored_tag("test:cow", 5)), (6, stored_tag("test:mob", 6))]);
        save_all_actors(&mut world);
        world.get_mut::<Transform>(mob).unwrap().position.x = 36.5;

        unload(&mut world, 1, -1);
        assert_eq!((stored(&mut world, 1, -1).len() + stored(&mut world, 2, -1).len()), 3);

        finish_actor_loads(&mut world);
        save_all_actors(&mut world);
        assert_eq!((stored(&mut world, 1, -1).len(), stored(&mut world, 2, -1).len()), (0, 3));
        load(&mut world, 2, -1);
        load_actors(&mut world);
        save_all_actors(&mut world);
        assert_eq!((stored(&mut world, 1, -1).len(), stored(&mut world, 2, -1).len()), (0, 3));
        assert_eq!(world.query_filtered::<&ActorId, Without<Despawn>>().iter(&world).count(), 2);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn an_actor_that_is_gone_does_not_come_back_with_the_chunk_it_left() {
        let (mut world, directory) = world_with_level("comes_back");
        load_actors(&mut world);
        let mob = pig(&mut world, 7);
        save_all_actors(&mut world);
        load(&mut world, 2, -1);
        world.run_system_once(load_chunk_actors).unwrap();
        world.get_mut::<Transform>(mob).unwrap().position.x = 36.5;
        unload(&mut world, 1, -1);
        let mut schedule = Schedule::default();
        schedule.add_systems(chunk_actor_systems());
        let started = Instant::now();
        while !world.resource::<ActorLoads>().is_empty() || started.elapsed() < Duration::from_millis(100) {
            levels::default_storage_mut(&mut world).unwrap().drive_requests(Instant::now() + Duration::from_millis(1));
            schedule.run(&mut world);
        }
        world.despawn(mob);
        load(&mut world, 1, -1);
        load_actors(&mut world);

        assert_eq!(world.query_filtered::<&ActorId, Without<Despawn>>().iter(&world).count(), 0);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn the_actors_of_a_chunk_whose_list_cannot_be_read_stay_stored() {
        let (mut world, directory) = world_with_level("unreadable_list");
        load(&mut world, 2, -1);
        load_actors(&mut world);
        let guest = pig(&mut world, 8);
        world.get_mut::<Transform>(guest).unwrap().position.x = 36.5;
        save_all_actors(&mut world);
        store(&world, 1, -1, &[(5, stored_tag("test:mob", 5))]);
        let error = StorageError::Database("too many open files".to_owned());
        world.resource::<ActorLoads>().sink.send((DimensionType::Overworld, 1, -1, Err(error))).unwrap();
        world.resource_mut::<ActorLoads>().pending.insert((DimensionId(0), 1, -1));
        world.run_system_once(load_chunk_actors).unwrap();
        pig(&mut world, 7);
        world.get_mut::<Transform>(guest).unwrap().position.x = 20.5;

        save_all_actors(&mut world);
        unload(&mut world, 1, -1);
        save_all_actors(&mut world);

        assert_eq!((stored(&mut world, 1, -1).len(), stored(&mut world, 2, -1).len()), (1, 1));
        load(&mut world, 1, -1);
        load_actors(&mut world);
        let ids: Vec<i64> = world.query::<&ActorId>().iter(&world).map(|actor| actor.unique_id).collect();
        assert_eq!(ids, [5]);
        save_all_actors(&mut world);
        assert_eq!((stored(&mut world, 1, -1).len(), stored(&mut world, 2, -1).len()), (1, 1));
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn an_actor_saved_elsewhere_while_a_chunk_is_read_does_not_come_back() {
        let (mut world, directory) = world_with_level("stale_read");
        load_actors(&mut world);
        let mob = pig(&mut world, 7);
        world.get_mut::<Transform>(mob).unwrap().position.x = 36.5;
        finish_actor_loads(&mut world);
        save_all_actors(&mut world);
        assert_eq!((stored(&mut world, 1, -1).len(), stored(&mut world, 2, -1).len()), (0, 1));
        load(&mut world, 2, -1);
        world.run_system_once(load_chunk_actors).unwrap();
        world.get_mut::<Transform>(mob).unwrap().position.x = 20.5;

        unload(&mut world, 1, -1);
        finish_actor_loads(&mut world);

        assert_eq!(world.query_filtered::<&ActorId, Without<Despawn>>().iter(&world).count(), 0);
        assert_eq!((stored(&mut world, 1, -1).len(), stored(&mut world, 2, -1).len()), (1, 0));
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn chunks_of_a_level_without_storage_do_not_pile_up() {
        let (mut world, directory) = world_with_level("no_storage");
        load(&mut world, 2, -1);
        let level = world.spawn(Level::in_memory("memory", 0)).id();
        world.insert_resource(DefaultLevel(level));
        let mut schedule = Schedule::default();
        schedule.add_systems(chunk_actor_systems());
        schedule.run(&mut world);
        overworld(&mut world).unload_candidates(&mut HashSet::from([(2, -1)]), |_, _| false, 8, &mut Default::default());
        schedule.run(&mut world);

        assert!(!overworld(&mut world).has_available());
        assert!(world.resource::<DeferredActorSaves>().is_empty());
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn dead_actors_are_not_saved() {
        let (mut world, directory) = world_with_level("dead");
        pig(&mut world, 7);
        let dying = pig(&mut world, 8);
        world.entity_mut(dying).insert(Dead);
        save_all_actors(&mut world);
        assert_eq!(levels::default_storage_mut(&mut world).unwrap().load_entities(DimensionType::Overworld, 1, -1).unwrap().len(), 1);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn a_chunk_unloaded_and_loaded_again_in_one_tick_keeps_one_copy_of_its_actors() {
        let (mut world, directory) = world_with_level("reload");
        pig(&mut world, 7);
        save_all_actors(&mut world);

        overworld(&mut world).unload_candidates(&mut HashSet::from([(1, -1)]), |_, _| false, 8, &mut Default::default());
        load(&mut world, 1, -1);
        let dimension = overworld(&mut world);
        assert!(dimension.has_available() && dimension.has_unloaded());

        let mut schedule = Schedule::default();
        schedule.add_systems(chunk_actor_systems());
        schedule.run(&mut world);
        let started = Instant::now();
        while !world.resource::<ActorLoads>().is_empty() {
            assert!(started.elapsed() < Duration::from_secs(10), "the actor load never answered");
            levels::default_storage_mut(&mut world).unwrap().drive_requests(Instant::now() + Duration::from_millis(1));
            schedule.run(&mut world);
        }

        let live = world.query_filtered::<&ActorId, Without<Despawn>>().iter(&world).count();
        assert_eq!(live, 1);
        assert_eq!(levels::default_storage_mut(&mut world).unwrap().load_entities(DimensionType::Overworld, 1, -1).unwrap().len(), 1);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }
}
