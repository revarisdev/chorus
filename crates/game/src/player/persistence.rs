use crate::block::BlockId;
use crate::entity::components::transform::Transform;
use crate::inventory::{EnderChest, Inventory, MAIN_SIZE, PlayerInventory, UI_CRAFTING, UI_CURSOR};
use crate::item::item_data::ItemData;
use crate::item::item_stack::ItemStack;
use crate::level::DimensionId;
use crate::level::player_data::{PlayerData, StoredItem, StoredSlot, StoredSpawn, StoredVitals};
use crate::level::storage::{PlayerRead, StorageError, StorageHandle, StorageResult};
use crate::level::{DefaultLevel, DimensionAccess, Dimensions, Level, LevelStates, Levels};
use crate::network::handler::play::PlayerConnectionChanged;
use crate::network::handler::setup::on_enter_setup;
use crate::network::session::state::{SessionState, SessionStateChanged};
use crate::player::PLAYER_EYE_HEIGHT;
use crate::player::effect::Effects;
use crate::player::enchant_seed::{ENCHANT_SEED_KEY, EnchantSeed};
use crate::player::experience::Experience;
use crate::player::gamemode::Gamemode;
use crate::player::health::{Dead, Health};
use crate::player::hunger::Hunger;
use crate::player::identity::PlayerIdentity;
use crate::player::spawn::{SpawnPoint, respawn_target};
use crate::player::{Player, PlayerCommandsExt};
use crate::registry::block_registry::BlockRegistry;
use crate::registry::item_registry::ItemRegistry;
use crate::save::LevelSaving;
use crate::schedule::{Finish, FinishStage, Receive, ReceiveStage};
use bevy_app::{App, Plugin};
use bevy_ecs::message::MessageReader;
use bevy_ecs::prelude::{Add, Commands, Component, Entity, EntityRef, Has, Local, On, Query, Res, ResMut, Resource};
use bevy_ecs::schedule::IntoScheduleConfigs;
use bevy_ecs::system::{EntityCommands, ParamSet};

use crossbeam_channel::{Receiver, TryRecvError, unbounded};
use facet::Facet;
use glam::{Vec2, Vec3};
use tracing::{error, warn};

struct PersistentComponent {
    key: &'static str,
    save: fn(EntityRef) -> StorageResult<Option<nbtx::Value>>,
    load: fn(&mut EntityCommands, nbtx::Value),
}

#[derive(Resource, Default)]
pub struct PersistentComponents(Vec<PersistentComponent>);

impl PersistentComponents {
    fn save_checked(&self, entity: EntityRef) -> StorageResult<nbtx::Compound> {
        // Keep plugin data belonging to components not registered on this boot.
        let mut out = entity.get::<JoinData>().and_then(|data| data.0.as_ref()).map(|data| data.components.clone()).unwrap_or_default();
        for component in &self.0 {
            out.shift_remove(component.key.as_bytes());
            if let Some(value) = (component.save)(entity)? {
                out.insert(component.key.into(), value);
            }
        }
        Ok(out)
    }

    #[cfg(test)]
    fn save(&self, entity: EntityRef) -> nbtx::Compound {
        self.save_checked(entity).unwrap()
    }
}

fn save_component<C: Component + for<'f> Facet<'f>>(entity: EntityRef) -> StorageResult<Option<nbtx::Value>> {
    let Some(component) = entity.get::<C>() else { return Ok(None) };
    nbtx::to_value(component).map(Some).map_err(|err| StorageError::Database(format!("failed to encode {}: {err}", std::any::type_name::<C>())))
}

fn load_component<C: Component + for<'f> Facet<'f>>(commands: &mut EntityCommands, value: nbtx::Value) {
    match nbtx::from_value::<C>(value) {
        Ok(component) => {
            commands.insert(component);
        }
        Err(err) => warn!("failed to load {}: {err}", std::any::type_name::<C>()),
    }
}

fn restore_components(trigger: On<Add<Player>>, joined: Query<&JoinData>, registered: Res<PersistentComponents>, mut commands: Commands) {
    let Ok(JoinData(Some(data))) = joined.get(trigger.entity) else { return };
    let mut entity = commands.entity(trigger.entity);
    for component in &registered.0 {
        if let Some(value) = data.components.get(component.key.as_bytes()) {
            (component.load)(&mut entity, value.clone());
        }
    }
}

pub trait AppPersistenceExt {
    fn register_persistent<C: Component + for<'f> Facet<'f>>(&mut self, key: &'static str) -> &mut Self;
}

impl AppPersistenceExt for App {
    fn register_persistent<C: Component + for<'f> Facet<'f>>(&mut self, key: &'static str) -> &mut Self {
        if !self.world().contains_resource::<PersistentComponents>() {
            self.init_resource::<PersistentComponents>().add_observer(restore_components);
        }
        self.world_mut().resource_mut::<PersistentComponents>().0.push(PersistentComponent {
            key,
            save: save_component::<C>,
            load: load_component::<C>,
        });
        self
    }
}

#[derive(Component, Default)]
pub struct JoinData(pub Option<PlayerData>);

impl JoinData {
    pub fn stored<C: for<'f> Facet<'f>>(&self, key: &str) -> Option<C> {
        let value = self.0.as_ref()?.components.get(key.as_bytes())?;
        nbtx::from_value::<C>(value.clone())
            .inspect_err(|err| warn!("failed to load {}: {err}", std::any::type_name::<C>()))
            .ok()
    }
}

#[derive(Component)]
pub struct JoinState {
    pub position: Vec3,
    pub rotation: Vec2,
    pub dimension: DimensionId,
    pub gamemode: Gamemode,
    pub inventory: PlayerInventory,
    pub ender_chest: EnderChest,
    pub health: Health,
    pub spawn: Option<SpawnPoint>,
    pub effects: Effects,
    pub experience: Experience,
    pub data: JoinData,
}

const UNREADABLE_DATA_MESSAGE: &str = "Your player data could not be read, please try again later.";

#[derive(Component)]
pub struct PlayerPrefetch(Option<Receiver<PlayerRead>>);

impl PlayerPrefetch {
    pub fn start(storage: &StorageHandle, identity: &PlayerIdentity) -> Self {
        let (reply, read) = unbounded();
        storage.request_player(&identity.uuid().to_string(), reply);
        Self(Some(read))
    }

    pub fn poll(&self) -> Option<PlayerRead> {
        match self.0.as_ref()?.try_recv() {
            Ok(read) => Some(read),
            Err(TryRecvError::Empty) => None,
            Err(TryRecvError::Disconnected) => Some(Err(StorageError::Database("the level database closed before answering".to_owned()))),
        }
    }
}

impl JoinState {
    pub fn for_player(identity: &PlayerIdentity, read: Option<PlayerRead>, level: &Level, dimensions: &dyn DimensionAccess, items: &ItemRegistry, default_gamemode: Gamemode) -> StorageResult<Self> {
        let stored = stored_data(level, identity, read)?;
        if let Some(data) = &stored
            && level.storage().is_some_and(|storage| storage.is_gameplay())
        {
            for slot in data.inventory.iter().chain(&data.armor).chain(&data.offhand).chain(&data.ender_chest) {
                if items.get(&slot.item.name).is_none() {
                    return Err(StorageError::Database(format!("unregistered saved item {}; refusing to replace player data", slot.item.name)));
                }
            }
        }
        let mut state = stored
            .as_ref()
            .map_or_else(|| Self::fresh(level, default_gamemode), |data| Self::restore(data, items, level, dimensions));
        state.data = JoinData(stored);
        Ok(state)
    }

    fn world_spawn(level: &Level) -> Vec3 {
        level.spawn.as_vec3() + Vec3::new(0.5, PLAYER_EYE_HEIGHT, 0.5)
    }

    pub fn fresh(level: &Level, default_gamemode: Gamemode) -> Self {
        Self {
            position: Self::world_spawn(level),
            rotation: Vec2::ZERO,
            dimension: DimensionId(0),
            gamemode: default_gamemode,
            inventory: PlayerInventory::new(),
            ender_chest: EnderChest::new(),
            health: Health::default(),
            spawn: None,
            effects: Effects::default(),
            experience: Experience::default(),
            data: JoinData::default(),
        }
    }

    fn restore(data: &PlayerData, items: &ItemRegistry, level: &Level, dimensions: &dyn DimensionAccess) -> Self {
        let resolve = |tag: &nbtx::Compound| level.resolve_block_tag(tag);
        let mut inventory = PlayerInventory::new();
        restore_main(&data.inventory, &mut inventory, items, &resolve);
        restore_slots(&data.armor, inventory.armor_mut(), items, &resolve);
        restore_slots(&data.offhand, inventory.offhand_mut(), items, &resolve);
        inventory.set_held_slot(data.selected_slot);
        let mut ender_chest = EnderChest::new();
        restore_slots(&data.ender_chest, &mut ender_chest.0, items, &resolve);
        let (position, dimension) = match data.position {
            Some(position) if dimensions.has_dimension(DimensionId(data.dimension)) => (position, DimensionId(data.dimension)),
            _ => (Self::world_spawn(level), DimensionId(0)),
        };
        Self {
            position,
            rotation: data.rotation,
            dimension,
            gamemode: Gamemode::from_id(data.gamemode).unwrap_or_default(),
            inventory,
            ender_chest,
            health: data.vitals.health.map_or_else(Health::default, Health::with_current),
            spawn: data.spawn.map(SpawnPoint::from),
            effects: Effects::restore(&data.effects),
            experience: Experience::restored(&data.experience),
            data: JoinData::default(),
        }
    }
}

fn stored_data(level: &Level, identity: &PlayerIdentity, read: Option<PlayerRead>) -> StorageResult<Option<PlayerData>> {
    let Some(storage) = level.storage() else { return Ok(None) };
    let read = read.ok_or(StorageError::Malformed("missing player read"))?;
    storage.decode_player(&identity.uuid().to_string(), read?)
}

pub fn restore_slots(slots: &[StoredSlot], inventory: &mut Inventory, items: &ItemRegistry, resolve: &dyn Fn(&nbtx::Compound) -> Option<i32>) {
    for StoredSlot { slot, item } in slots {
        if let Some(stack) = item_stack(item, items, resolve) {
            inventory.set(*slot as usize, stack);
        }
    }
}

pub fn item_stack(item: &StoredItem, items: &ItemRegistry, resolve: &dyn Fn(&nbtx::Compound) -> Option<i32>) -> Option<ItemStack> {
    let Some(id) = items.get(&item.name) else {
        warn!("dropping {} x {}: the item is not registered", item.count, item.name);
        return None;
    };
    let block_runtime_id = match item.block.as_ref() {
        Some(block) => resolve(block).unwrap_or_else(|| {
            warn!("the block state of a stored {} could not be resolved, using air", item.name);
            0
        }),
        None => 0,
    };
    let data = item.tag.as_ref().map(ItemData::from_tag);
    Some(
        ItemStack {
            id,
            count: item.count as u16,
            meta: item.damage.max(0) as u32,
            block_runtime_id,
            data: None,
        }
        .with_data(data),
    )
}

pub fn stored_item(stack: &ItemStack, items: &ItemRegistry, blocks: &BlockRegistry) -> Option<StoredItem> {
    if stack.is_empty() {
        return None;
    }
    let block = match blocks.get_permutation(BlockId(stack.block_runtime_id)).map(|permutation| permutation.to_nbt()) {
        Some(nbtx::Value::Compound(block)) if stack.block_runtime_id != 0 => Some(block),
        _ => None,
    };
    Some(StoredItem {
        name: items.identifier(stack.id)?.to_owned(),
        count: stack.count.min(i8::MAX as u16) as u8,
        damage: stack.meta as i16,
        block,
        tag: stack.data.as_ref().map(|data| data.to_tag()),
    })
}

pub fn stored_slots(inventory: &Inventory, items: &ItemRegistry, blocks: &BlockRegistry) -> Vec<StoredSlot> {
    inventory
        .slots()
        .iter()
        .enumerate()
        .filter_map(|(slot, stack)| {
            Some(StoredSlot {
                slot: slot as u8,
                item: stored_item(stack, items, blocks)?,
            })
        })
        .collect()
}

type Snapshotted<'a> = (
    &'a Transform,
    &'a DimensionId,
    &'a Gamemode,
    &'a PlayerInventory,
    Option<&'a EnderChest>,
    &'a Health,
    Option<&'a Hunger>,
    &'a Effects,
    &'a Experience,
    Option<&'a SpawnPoint>,
);

type Persisted = (
    EntityRef<'static>,
    &'static PlayerIdentity,
    Has<Dead>,
    &'static Transform,
    &'static DimensionId,
    &'static Gamemode,
    &'static PlayerInventory,
    Option<&'static EnderChest>,
    &'static Health,
    Option<&'static Hunger>,
    &'static Effects,
    &'static Experience,
    Option<&'static SpawnPoint>,
);

fn main_with_pending(inventory: &PlayerInventory, items: &ItemRegistry) -> (Inventory, Vec<ItemStack>) {
    let mut main = inventory.main().clone();
    let mut overflow = Vec::new();
    let pending = inventory.ui().slots().iter().filter(|stack| !stack.is_empty());
    for stack in pending {
        if !main.add(stack.clone(), items.max_stack_size(stack.id)) {
            overflow.push(stack.clone());
        }
    }
    (main, overflow)
}

fn stored_main(inventory: &PlayerInventory, items: &ItemRegistry, blocks: &BlockRegistry) -> Vec<StoredSlot> {
    let (main, overflow) = main_with_pending(inventory, items);
    let mut slots = stored_slots(&main, items, blocks);
    let overflow_slots = overflow.iter().enumerate().filter_map(|(index, stack)| {
        Some(StoredSlot {
            slot: (MAIN_SIZE + index) as u8,
            item: stored_item(stack, items, blocks)?,
        })
    });
    slots.extend(overflow_slots);
    slots
}

fn restore_main(slots: &[StoredSlot], inventory: &mut PlayerInventory, items: &ItemRegistry, resolve: &dyn Fn(&nbtx::Compound) -> Option<i32>) {
    let (main, overflow): (Vec<StoredSlot>, Vec<StoredSlot>) = slots.iter().cloned().partition(|stored| (stored.slot as usize) < MAIN_SIZE);
    restore_slots(&main, inventory.main_mut(), items, resolve);
    let spilled: Vec<ItemStack> = overflow.iter().filter_map(|stored| item_stack(&stored.item, items, resolve)).collect();
    for stack in spilled {
        let max = items.max_stack_size(stack.id);
        if !inventory.main_mut().add(stack.clone(), max) {
            let free = inventory.ui().slots()[UI_CRAFTING].iter().position(ItemStack::is_empty).map(|index| UI_CRAFTING.start + index);
            inventory.ui_mut().set(free.unwrap_or(UI_CURSOR), stack);
        }
    }
}

struct Context<'a> {
    items: &'a ItemRegistry,
    blocks: &'a BlockRegistry,
    level: &'a Level,
    dimensions: &'a dyn DimensionAccess,
    components: Option<&'a PersistentComponents>,
}

fn snapshot(entity: EntityRef, dead: bool, (transform, dimension, gamemode, inventory, ender_chest, health, hunger, effects, experience, spawn): Snapshotted, context: &Context) -> StorageResult<PlayerData> {
    let Context {
        items,
        blocks,
        level,
        dimensions,
        components,
    } = *context;
    for stack in inventory.main().slots().iter().chain(inventory.armor().slots()).chain(inventory.offhand().slots()).chain(inventory.ui().slots()).chain(ender_chest.into_iter().flat_map(|chest| chest.0.slots())) {
        if !stack.is_empty() && (items.identifier(stack.id).is_none() || stack.count > i8::MAX as u16) {
            return Err(StorageError::Malformed("unserializable player inventory"));
        }
    }
    let persisted_components = if let Some(registered) = components {
        registered.save_checked(entity)?
    } else {
        entity.get::<JoinData>().and_then(|data| data.0.as_ref()).map(|data| data.components.clone()).unwrap_or_default()
    };
    let respawned = Hunger::default();
    let hunger = if dead { Some(&respawned) } else { hunger };
    let (position, dimension) = if dead {
        let target = respawn_target(spawn, level, dimensions, blocks);
        (target.feet + Vec3::new(0.0, PLAYER_EYE_HEIGHT, 0.0), target.dimension)
    } else {
        (transform.position, *dimension)
    };
    Ok(PlayerData {
        position: Some(position),
        rotation: transform.rotation,
        dimension: dimension.0,
        gamemode: gamemode.id(),
        selected_slot: inventory.held_slot(),
        inventory: stored_main(inventory, items, blocks),
        armor: stored_slots(inventory.armor(), items, blocks),
        offhand: stored_slots(inventory.offhand(), items, blocks),
        ender_chest: ender_chest.map(|chest| stored_slots(&chest.0, items, blocks)).unwrap_or_default(),
        vitals: StoredVitals {
            health: Some(if dead { health.max() } else { health.current() }),
            food: hunger.map(|hunger| hunger.food),
            saturation: hunger.map(|hunger| hunger.saturation),
            exhaustion: hunger.map(|hunger| hunger.exhaustion),
        },
        spawn: spawn.copied().map(StoredSpawn::from),
        effects: effects.to_stored(),
        experience: experience.to_stored(),
        components: persisted_components,
    })
}

#[derive(Resource, Default)]
pub struct PlayerCapture {
    pub(crate) attempt_failed: bool,
    pub(crate) attempted: usize,
    // A disconnected snapshot cannot be reconstructed from a despawned entity.
    // Block publication and re-admission instead of replacing it with stale data.
    pub(crate) retired_failed: std::collections::HashSet<uuid::Uuid>,
}

fn store(storage: &StorageHandle, identity: &PlayerIdentity, data: StorageResult<PlayerData>) -> bool {
    match data.and_then(|data| storage.save_player(&identity.uuid().to_string(), &data)) {
        Ok(()) => true,
        Err(err) => {
            error!("failed to save the data of {}: {err}", identity.name());
            false
        }
    }
}

pub fn save_players(
    _: On<LevelSaving>,
    mut persistence: ParamSet<(Query<Persisted>, Option<ResMut<PlayerCapture>>)>,
    live: Query<Entity, (bevy_ecs::prelude::With<Player>, bevy_ecs::prelude::With<PlayerIdentity>)>,
    levels: Levels,
    dimensions: Dimensions,
    items: Res<ItemRegistry>,
    blocks: Res<BlockRegistry>,
    components: Option<Res<PersistentComponents>>,
) {
    let Some(storage) = levels.default().storage() else { return };
    let context = Context {
        items: &items,
        blocks: &blocks,
        level: levels.default(),
        dimensions: &dimensions,
        components: components.as_deref(),
    };
    let mut attempted = 0;
    let mut failed = false;
    {
        let players = persistence.p0();
        if live.iter().any(|entity| players.get(entity).is_err()) {
            error!("a live player could not be captured");
            failed = true;
        }
        for (entity, identity, dead, transform, dimension, gamemode, inventory, ender_chest, health, hunger, effects, experience, spawn) in &players {
            attempted += 1;
            failed |= !store(
                storage,
                identity,
                snapshot(
                    entity,
                    dead,
                    (transform, dimension, gamemode, inventory, ender_chest, health, hunger, effects, experience, spawn),
                    &context,
                ),
            );
        }
    }
    // EntityRef can read arbitrary plugin components, including the resource
    // entity in Bevy 0.20. Release that query before mutating capture state.
    if let Some(mut capture) = persistence.p1() {
        capture.attempted += attempted;
        capture.attempt_failed |= failed;
    }
}

pub struct PlayerPersistencePlugin;

impl Plugin for PlayerPersistencePlugin {
    fn build(&self, app: &mut App) {
        app.register_persistent::<EnchantSeed>(ENCHANT_SEED_KEY);
        app.init_resource::<PlayerCapture>();
        app.add_observer(save_players)
            .add_observer(prefetch_player)
            .add_systems(Receive, restore_joining_players.in_set(ReceiveStage::Connect).before(on_enter_setup));
        app.add_systems(Finish, save_quitting_players.in_set(FinishStage::Cleanup));
    }
}

fn prefetch_player(added: On<Add<PlayerIdentity>>, identities: Query<(Entity, &PlayerIdentity)>, default: Option<Res<DefaultLevel>>, levels: Query<&Level>, mut commands: Commands) {
    let Some(storage) = default.and_then(|default| levels.get(default.0).ok()).and_then(Level::storage) else {
        return;
    };
    let Ok((joining, identity)) = identities.get(added.entity) else { return };
    let still_online = identities.iter().any(|(entity, other)| entity != joining && other.uuid() == identity.uuid());
    if !still_online {
        commands.entity(joining).insert(PlayerPrefetch::start(storage, identity));
    }
}

fn restore_joining_players(
    mut changes: MessageReader<SessionStateChanged>,
    mut waiting: Local<Vec<Entity>>,
    joining: Query<(&PlayerIdentity, Option<&PlayerPrefetch>)>,
    live: Query<(Entity, &PlayerIdentity), bevy_ecs::prelude::With<Player>>,
    levels: Levels,
    dimensions: Dimensions,
    items: Res<ItemRegistry>,
    states: LevelStates,
    capture: Option<Res<PlayerCapture>>,
    mut commands: Commands,
) {
    let default_gamemode = Gamemode::from_id(states.default().default_gamemode).unwrap_or_default();
    waiting.extend(changes.read().filter(|change| change.to == SessionState::Setup).map(|change| change.entity));
    waiting.retain(|&entity| {
        let Ok((identity, prefetch)) = joining.get(entity) else { return false };
        if capture.as_ref().is_some_and(|capture| capture.retired_failed.contains(&identity.uuid())) {
            commands.entity(entity).kick(UNREADABLE_DATA_MESSAGE);
            return false;
        }
        // A duplicate login can reach Setup before the earlier connection's
        // quit snapshot. In gameplay mode discard any prefetched stale read
        // and keep the setup barrier until the older player retires.
        if levels.default().storage().is_some_and(|storage| storage.is_gameplay())
            && live.iter().any(|(other, previous)| other != entity && previous.uuid() == identity.uuid())
        {
            commands.entity(entity).insert(PlayerPrefetch(None));
            return true;
        }
        let read = match (levels.default().storage(), prefetch) {
            (None, _) => None,
            (Some(storage), prefetch) if prefetch.is_none_or(|value| value.0.is_none()) => {
                commands.entity(entity).insert(PlayerPrefetch::start(storage, identity));
                return true;
            }
            (Some(storage), None) => {
                commands.entity(entity).insert(PlayerPrefetch::start(storage, identity));
                return true;
            }
            (Some(_), Some(prefetch)) => match prefetch.poll() {
                None => return true,
                Some(Err(err)) => {
                    error!("turning {} away, their data could not be read: {err}", identity.name());
                    commands.entity(entity).kick(UNREADABLE_DATA_MESSAGE);
                    return false;
                }
                read => read,
            },
        };
        match JoinState::for_player(identity, read, levels.default(), &dimensions, &items, default_gamemode) {
            Ok(state) => { commands.entity(entity).remove::<PlayerPrefetch>().insert(state); }
            Err(err) => {
                error!("turning {} away, their data could not be decoded: {err}", identity.name());
                commands.entity(entity).kick(UNREADABLE_DATA_MESSAGE);
            }
        }
        false
    });
}

pub fn save_quitting_players(
    mut quits: MessageReader<PlayerConnectionChanged>,
    mut persistence: ParamSet<(Query<Persisted>, Option<ResMut<PlayerCapture>>)>,
    identities: Query<&PlayerIdentity>,
    levels: Levels,
    dimensions: Dimensions,
    items: Res<ItemRegistry>,
    blocks: Res<BlockRegistry>,
    components: Option<Res<PersistentComponents>>,
) {
    let Some(storage) = levels.default().storage() else { return };
    let context = Context {
        items: &items,
        blocks: &blocks,
        level: levels.default(),
        dimensions: &dimensions,
        components: components.as_deref(),
    };
    let mut failed = Vec::new();
    {
        let players = persistence.p0();
        for message in quits.read() {
            let PlayerConnectionChanged::Quit { entity, .. } = message else { continue };
            if let Ok((entity, identity, dead, transform, dimension, gamemode, inventory, ender_chest, health, hunger, effects, experience, spawn)) = players.get(*entity) {
                if !store(
                    storage,
                    identity,
                    snapshot(
                        entity,
                        dead,
                        (transform, dimension, gamemode, inventory, ender_chest, health, hunger, effects, experience, spawn),
                        &context,
                    ),
                ) {
                    failed.push(identity.uuid());
                }
            } else if let Ok(identity) = identities.get(*entity) {
                error!("quitting player {} was missing required snapshot state", identity.name());
                failed.push(identity.uuid());
            }
        }
    }
    if let Some(mut capture) = persistence.p1() {
        capture.retired_failed.extend(failed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inventory::{UI_LARGE_GRID, UI_SMALL_GRID};
    use crate::level::dimension_type::DimensionType;
    use crate::level::level::resolve_block_tag;
    use crate::level::player_data::StoredEffect;
    use crate::level::{DefaultLevel, Dimension, InLevel, Level, levels};
    use crate::player::Player;
    use crate::worldgen::void::VoidGenerator;
    use bevy_ecs::system::RunSystemOnce;
    use bevy_ecs::world::World;
    use chorus_vanilla_data::VanillaBlocks;

    #[derive(Component, Facet, Debug, PartialEq)]
    struct Coins(i64);

    #[test]
    fn registered_components_are_saved_and_restored_with_the_player() {
        let mut app = App::new();
        app.register_persistent::<Coins>("game:coins");
        let world = app.world_mut();
        let player = world.spawn(Coins(40)).id();
        let saved = world.resource::<PersistentComponents>().save(world.entity(player));
        assert_eq!(saved.len(), 1);
        let mut data = PlayerData::from_nbt(&nbtx::Value::Compound(nbtx::Compound::new())).unwrap();
        data.components = saved;
        let data = PlayerData::from_nbt(&data.to_nbt()).unwrap();
        let joined = world.spawn((JoinData(Some(data)), Player)).id();
        world.flush();
        assert_eq!(world.get::<Coins>(joined), Some(&Coins(40)));
    }

    #[test]
    fn the_enchant_seed_is_saved_and_read_back_at_join() {
        let mut app = App::new();
        app.register_persistent::<EnchantSeed>(ENCHANT_SEED_KEY);
        let world = app.world_mut();
        let player = world.spawn(EnchantSeed(5)).id();
        let saved = world.resource::<PersistentComponents>().save(world.entity(player));
        let mut data = PlayerData::from_nbt(&nbtx::Value::Compound(nbtx::Compound::new())).unwrap();
        data.components = saved;
        let data = PlayerData::from_nbt(&data.to_nbt()).unwrap();
        assert_eq!(JoinData(Some(data)).stored::<EnchantSeed>(ENCHANT_SEED_KEY), Some(EnchantSeed(5)));
        assert_eq!(JoinData(None).stored::<EnchantSeed>(ENCHANT_SEED_KEY), None);
    }

    #[test]
    fn cursor_and_crafting_grid_items_are_saved_in_the_main_inventory() {
        let mut world = World::new();
        world.run_system_once(ItemRegistry::init).unwrap();
        let items = world.resource::<ItemRegistry>();
        let stack = |name: &str, count: u16| ItemStack {
            id: items.get(name).unwrap(),
            count,
            meta: 0,
            block_runtime_id: 0,
            data: None,
        };
        let mut inventory = PlayerInventory::new();
        inventory.main_mut().set(0, stack("minecraft:apple", 60));
        inventory.ui_mut().set(UI_SMALL_GRID.start + 1, stack("minecraft:apple", 10));
        inventory.ui_mut().set(UI_LARGE_GRID.start + 4, stack("minecraft:stick", 3));
        inventory.ui_mut().set(UI_CURSOR, stack("minecraft:coal", 5));

        let (main, overflow) = main_with_pending(&inventory, items);
        assert!(overflow.is_empty());

        let total = |name: &str| {
            main.slots()
                .iter()
                .filter(|slot| slot.id == items.get(name).unwrap() && !slot.is_empty())
                .map(|slot| slot.count)
                .sum::<u16>()
        };
        assert_eq!(total("minecraft:apple"), 70);
        assert_eq!(total("minecraft:stick"), 3);
        assert_eq!(total("minecraft:coal"), 5);
        assert_eq!(inventory.main().slots().iter().filter(|slot| !slot.is_empty()).count(), 1);
    }

    fn fetch(world: &mut World, identity: &PlayerIdentity) -> PlayerRead {
        let storage = levels::default_storage_mut(world).unwrap();
        let prefetch = PlayerPrefetch::start(storage, identity);
        loop {
            storage.drive_requests(std::time::Instant::now() + std::time::Duration::from_millis(1));
            if let Some(read) = prefetch.poll() {
                return read;
            }
        }
    }

    fn join(world: &mut World, identity: &PlayerIdentity, gamemode: Gamemode) -> JoinState {
        let read = fetch(world, identity);
        let (level, dimension) = (levels::default_level(world), levels::dimension(world, DimensionId(0)).unwrap());
        JoinState::for_player(identity, Some(read), level, dimension, world.resource::<ItemRegistry>(), gamemode).unwrap()
    }

    #[test]
    fn a_joining_player_waits_for_its_stored_data_without_blocking() {
        let directory = std::env::temp_dir().join(format!("chorus_player_prefetch_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut world = World::new();
        world.run_system_once(ItemRegistry::init).unwrap();
        world.run_system_once(BlockRegistry::init).unwrap();
        world.init_resource::<bevy_ecs::message::Messages<SessionStateChanged>>();
        let (level, state) = Level::open(&directory, "test", 0, world.resource::<BlockRegistry>(), 1);
        let storage = level.storage().cloned().expect("storage opens");
        let level = world.spawn((level, state)).id();
        world.insert_resource(DefaultLevel(level));
        world.add_observer(prefetch_player);
        let restore = world.register_system(restore_joining_players);
        let identity = || PlayerIdentity::new("Steve".into(), String::new(), None);
        let mut data = PlayerData::from_nbt(&nbtx::Value::Compound(nbtx::Compound::new())).unwrap();
        data.selected_slot = 4;
        storage.save_player(&identity().uuid().to_string(), &data).unwrap();

        let player = world.spawn(identity()).id();
        let duplicate = world.spawn(identity()).id();
        assert!(world.get::<PlayerPrefetch>(player).is_some());
        assert!(world.get::<PlayerPrefetch>(duplicate).is_none(), "the earlier session still has to save");
        for entity in [player, duplicate] {
            world.write_message(SessionStateChanged {
                entity,
                from: SessionState::Resource,
                to: SessionState::Setup,
            });
        }
        world.run_system(restore).unwrap();
        for entity in [player, duplicate] {
            assert!(world.get::<JoinState>(entity).is_none());
            assert!(world.get::<PlayerPrefetch>(entity).is_some());
        }

        let database = levels::default_storage_mut(&mut world).unwrap();
        while database.has_work() {
            database.drive_requests(std::time::Instant::now() + std::time::Duration::from_millis(1));
        }
        world.run_system(restore).unwrap();
        for entity in [player, duplicate] {
            assert_eq!(world.get::<JoinState>(entity).unwrap().inventory.held_slot(), 4);
            assert!(world.get::<PlayerPrefetch>(entity).is_none());
        }
        drop(world);
        drop(storage);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn a_player_whose_data_cannot_be_read_is_turned_away() {
        let directory = std::env::temp_dir().join(format!("chorus_player_unreadable_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut world = World::new();
        world.run_system_once(ItemRegistry::init).unwrap();
        world.run_system_once(BlockRegistry::init).unwrap();
        world.init_resource::<bevy_ecs::message::Messages<SessionStateChanged>>();
        let (level, state) = Level::open(&directory, "test", 0, world.resource::<BlockRegistry>(), 1);
        let level = world.spawn((level, state)).id();
        world.insert_resource(DefaultLevel(level));
        let restore = world.register_system(restore_joining_players);

        let (reply, read) = unbounded();
        reply.send(Err(StorageError::Database("bad entry in block".to_owned()))).unwrap();
        let player = crate::world::test_levels::play_session(&mut world, DimensionId(0));
        world.entity_mut(player).insert((PlayerIdentity::new("Steve".into(), String::new(), None), PlayerPrefetch(Some(read))));
        world.write_message(SessionStateChanged {
            entity: player,
            from: SessionState::Resource,
            to: SessionState::Setup,
        });
        world.run_system(restore).unwrap();

        assert!(world.get::<crate::network::session::Session>(player).unwrap().is_closed());
        assert!(world.get::<JoinState>(player).is_none());
        assert!(world.get::<PlayerPrefetch>(player).is_some(), "setup waits instead of starting with an empty inventory");
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn players_round_trip_through_storage() {
        let directory = std::env::temp_dir().join(format!("chorus_player_storage_{}", std::process::id()));
        let mut world = World::new();
        world.run_system_once(ItemRegistry::init).unwrap();
        world.run_system_once(BlockRegistry::init).unwrap();
        let (level, _) = Level::open(&directory, "test", 0, world.resource::<BlockRegistry>(), 1);
        let air_id = world.resource::<BlockRegistry>().air().raw();
        let storage = level.storage().cloned().expect("storage opens");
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
        world.add_observer(save_players);

        let identity = PlayerIdentity::new("Steve".into(), String::new(), None);
        let stone = world.resource::<BlockRegistry>().get_block_id("minecraft:stone").unwrap();
        let stone_stack = ItemStack {
            id: world.resource::<ItemRegistry>().get("minecraft:stone").unwrap(),
            count: 12,
            meta: 0,
            block_runtime_id: stone.raw(),
            data: None,
        };
        let apple_stack = ItemStack {
            id: world.resource::<ItemRegistry>().get("minecraft:apple").unwrap(),
            count: 3,
            meta: 0,
            block_runtime_id: 0,
            data: Some(Box::new(ItemData {
                damage: 9,
                enchantments: vec![(17, 3)],
                ..ItemData::default()
            })),
        };
        let mut inventory = PlayerInventory::new();
        inventory.main_mut().set(2, stone_stack.clone());
        inventory.main_mut().set(20, apple_stack.clone());
        inventory.offhand_mut().set(0, apple_stack.clone());
        let chestplate = ItemStack {
            id: world.resource::<ItemRegistry>().get("minecraft:leather_chestplate").unwrap(),
            count: 1,
            data: Some(Box::new(ItemData::default().dyed(0xB02E26))),
            ..ItemStack::default()
        };
        inventory.armor_mut().set(1, chestplate.clone());
        inventory.armor_mut().set(2, apple_stack.clone());
        inventory.set_held_slot(2);
        let transform = Transform {
            position: Vec3::new(10.5, 80.62, -4.5),
            rotation: Vec2::new(12.0, 90.0),
            ..Transform::default()
        };
        let hunger = Hunger::restored(Some(9.0), Some(2.5), Some(1.25));
        let mut experience = Experience::default();
        experience.add_points(500);
        let spawn = SpawnPoint {
            dimension: DimensionId(0),
            position: glam::IVec3::new(7, 65, -9),
            forced: true,
        };
        world.spawn((
            Player,
            identity.clone(),
            transform,
            DimensionId(0),
            Gamemode::Creative,
            inventory,
            Health::with_current(7.5),
            hunger,
            spawn,
            Effects::restore(&[StoredEffect {
                id: 10,
                amplifier: 1,
                duration: 400,
                show_particles: false,
                ambient: true,
            }]),
            experience,
        ));

        assert!(levels::default_storage_mut(&mut world).unwrap().load_player(&identity.uuid().to_string()).unwrap().is_none());
        world.trigger(LevelSaving);
        levels::default_storage_mut(&mut world).unwrap().flush_blocking().unwrap();

        let joined = join(&mut world, &identity, Gamemode::Survival);
        assert_eq!(joined.position, transform.position);
        assert_eq!(joined.rotation, transform.rotation);
        assert_eq!(joined.gamemode, Gamemode::Creative);
        assert_eq!(joined.inventory.held_slot(), 2);
        assert_eq!(joined.inventory.main().get(2), Some(&stone_stack));
        assert_eq!(joined.inventory.main().get(20), Some(&apple_stack));
        assert_eq!(joined.inventory.offhand().get(0), Some(&apple_stack));
        assert_eq!(joined.inventory.armor().get(1), Some(&chestplate));
        assert_eq!(joined.inventory.armor().get(1).and_then(ItemStack::color), Some(0xB02E26));
        assert_eq!(joined.inventory.armor().get(2), Some(&apple_stack));
        assert!(joined.inventory.main().get(0).unwrap().is_empty());
        assert_eq!(joined.health.current(), 7.5);
        assert_eq!(joined.spawn, Some(spawn));
        assert_eq!(
            (joined.experience.level(), joined.experience.points_in_level(), joined.experience.total()),
            (experience.level(), experience.points_in_level(), 500)
        );
        assert_eq!(
            joined.effects.to_stored(),
            vec![StoredEffect {
                id: 10,
                amplifier: 1,
                duration: 400,
                show_particles: false,
                ambient: true,
            }]
        );
        let joined_hunger = Hunger::from_join(&joined.data);
        assert_eq!((joined_hunger.food, joined_hunger.saturation, joined_hunger.exhaustion), (9.0, 2.5, 1.25));

        let other = PlayerIdentity::new("Alex".into(), String::new(), None);
        let fresh = join(&mut world, &other, Gamemode::Adventure);
        assert_eq!(fresh.gamemode, Gamemode::Adventure);
        assert_eq!(fresh.spawn, None);
        let returning = join(&mut world, &identity, Gamemode::Adventure);
        assert_eq!(returning.gamemode, Gamemode::Creative);
        assert_eq!((fresh.health, Hunger::from_join(&fresh.data).food), (Health::default(), 20.0));
        assert!(fresh.inventory.main().slots().iter().all(ItemStack::is_empty));
        assert!(fresh.effects.is_empty());
        assert_eq!(fresh.experience, Experience::default());

        let player = world.query_filtered::<bevy_ecs::entity::Entity, bevy_ecs::query::With<Player>>().single(&world).unwrap();
        world.entity_mut(player).insert(crate::player::health::Dead);
        world.trigger(LevelSaving);
        levels::default_storage_mut(&mut world).unwrap().flush_blocking().unwrap();
        let respawning = join(&mut world, &identity, Gamemode::Survival);
        assert_eq!(respawning.health.current(), respawning.health.max());
        let respawning_hunger = Hunger::from_join(&respawning.data);
        assert_eq!((respawning_hunger.food, respawning_hunger.saturation, respawning_hunger.exhaustion), (20.0, 5.0, 0.0));

        let uuid = identity.uuid().to_string();
        let mut stored = levels::default_storage_mut(&mut world).unwrap().load_player(&uuid).unwrap().unwrap();
        stored.dimension = 1;
        storage.save_player(&uuid, &stored).unwrap();
        let displaced = join(&mut world, &identity, Gamemode::Survival);
        assert_eq!(displaced.dimension, DimensionId(0));
        assert_eq!(displaced.position, levels::default_level(&world).spawn.as_vec3() + Vec3::new(0.5, PLAYER_EYE_HEIGHT, 0.5));
        assert_eq!(displaced.inventory.main().get(2), Some(&stone_stack));
        assert_eq!(displaced.gamemode, Gamemode::Creative);

        drop(world);
        drop(storage);
        let _ = std::fs::remove_dir_all(directory);
    }

    fn saved_after_a_level_save(plugin: bool) -> bool {
        let directory = std::env::temp_dir().join(format!("chorus_player_plugin_{plugin}_{}", std::process::id()));
        let mut app = App::new();
        app.world_mut().run_system_once(ItemRegistry::init).unwrap();
        app.world_mut().run_system_once(BlockRegistry::init).unwrap();
        let (level, _) = Level::open(&directory, "test", 0, app.world().resource::<BlockRegistry>(), 1);
        let level = app.world_mut().spawn(level).id();
        app.world_mut().insert_resource(DefaultLevel(level));
        if plugin {
            app.add_plugins(PlayerPersistencePlugin);
        }
        let identity = PlayerIdentity::new("Steve".into(), String::new(), None);
        app.world_mut().spawn((
            Player,
            identity.clone(),
            Transform::at(Vec3::ZERO),
            DimensionId(0),
            Gamemode::Survival,
            PlayerInventory::new(),
            Health::default(),
            Effects::default(),
            Experience::default(),
        ));
        app.world_mut().trigger(LevelSaving);
        let storage = levels::default_storage_mut(app.world_mut()).unwrap();
        storage.flush_blocking().unwrap();
        let saved = storage.load_player(&identity.uuid().to_string()).unwrap().is_some();
        drop(app);
        let _ = std::fs::remove_dir_all(directory);
        saved
    }

    #[test]
    fn players_are_saved_on_a_level_save_only_with_the_plugin() {
        assert!(saved_after_a_level_save(true));
        assert!(!saved_after_a_level_save(false));
    }

    #[test]
    fn stored_item_blocks_go_through_the_block_state_upgrader() {
        let directory = std::env::temp_dir().join(format!("chorus_item_upgrader_{}", std::process::id()));
        let mut world = World::new();
        world.run_system_once(ItemRegistry::init).unwrap();
        world.run_system_once(BlockRegistry::init).unwrap();
        let (level, _) = Level::open(&directory, "test", 0, world.resource::<BlockRegistry>(), 1);

        let mut block = nbtx::Compound::new();
        block.insert("name".into(), nbtx::Value::String("minecraft:wool".into()));
        let mut states = nbtx::Compound::new();
        states.insert("color".into(), nbtx::Value::String("silver".into()));
        block.insert("states".into(), nbtx::Value::Compound(states));
        block.insert("version".into(), nbtx::Value::Int((1 << 24) | (19 << 16) | (60 << 8)));
        let item = StoredItem {
            name: "minecraft:stone".to_owned(),
            count: 1,
            damage: 0,
            block: Some(block),
            tag: None,
        };
        let stack = item_stack(&item, world.resource::<ItemRegistry>(), &|tag| level.resolve_block_tag(tag)).unwrap();
        assert_eq!(
            Some(stack.block_runtime_id),
            (world.resource::<BlockRegistry>().get_block_id("minecraft:light_gray_wool")).map(BlockId::raw)
        );

        drop(level);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn unknown_items_and_bad_slots_are_skipped() {
        let mut world = World::new();
        world.run_system_once(ItemRegistry::init).unwrap();
        let items = world.resource::<ItemRegistry>();
        let stored = |name: &str, slot: u8| StoredSlot {
            slot,
            item: StoredItem {
                name: name.to_string(),
                count: 1,
                damage: 0,
                block: None,
                tag: None,
            },
        };
        let mut inventory = Inventory::new(4);
        restore_slots(
            &[stored("minecraft:nonexistent_item", 0), stored("minecraft:apple", 99), stored("minecraft:apple", 1)],
            &mut inventory,
            items,
            &|tag| resolve_block_tag(None, tag),
        );
        assert!(inventory.get(0).unwrap().is_empty());
        assert!(!inventory.get(1).unwrap().is_empty());
    }

    #[test]
    fn pending_items_that_do_not_fit_survive_a_save_and_restore() {
        let mut world = World::new();
        world.run_system_once(ItemRegistry::init).unwrap();
        world.run_system_once(BlockRegistry::init).unwrap();
        let items = world.resource::<ItemRegistry>();
        let blocks = world.resource::<BlockRegistry>();
        let stack = |name: &str, count: u16| ItemStack {
            id: items.get(name).unwrap(),
            count,
            meta: 0,
            block_runtime_id: 0,
            data: None,
        };
        let mut inventory = PlayerInventory::new();
        for slot in 0..MAIN_SIZE {
            inventory.main_mut().set(slot, stack("minecraft:diamond", 64));
        }
        inventory.ui_mut().set(UI_CURSOR, stack("minecraft:coal", 5));

        let stored = stored_main(&inventory, items, blocks);
        let mut restored = PlayerInventory::new();
        restore_main(&stored, &mut restored, items, &|tag| resolve_block_tag(None, tag));

        let coal = items.get("minecraft:coal").unwrap();
        let held: u16 = restored.ui().slots().iter().filter(|slot| slot.id == coal && !slot.is_empty()).map(|slot| slot.count).sum();
        assert_eq!(held, 5);
    }

    #[test]
    fn a_dead_player_is_saved_at_the_respawn_point_with_full_health() {
        let mut world = World::new();
        world.run_system_once(ItemRegistry::init).unwrap();
        world.run_system_once(BlockRegistry::init).unwrap();
        let player = world.spawn_empty().id();
        let player = world.entity(player);
        let items = world.resource::<ItemRegistry>();
        let blocks = world.resource::<BlockRegistry>();
        let level = Level::in_memory("dead_snapshot_test", 0);
        let dimension = Dimension::new(
            DimensionType::Overworld,
            VoidGenerator {
                biome: 1,
                air_id: 0,
                min_sub_chunk_y: DimensionType::Overworld.min_sub_chunk_y(),
                sub_chunk_count: DimensionType::Overworld.sub_chunk_count(),
            },
        );
        let context = Context {
            items,
            blocks,
            level: &level,
            dimensions: &dimension,
            components: None,
        };
        let transform = Transform {
            position: Vec3::new(5.0, -200.0, 5.0),
            ..Transform::default()
        };
        let components = (
            &transform,
            &DimensionId(0),
            &Gamemode::Survival,
            &PlayerInventory::new(),
            None,
            &Health::with_current(0.0),
            Some(&Hunger::default()),
            &Effects::default(),
            &Experience::default(),
            None,
        );

        let alive = snapshot(player, false, components, &context).unwrap();
        let dead = snapshot(player, true, components, &context).unwrap();

        assert_eq!(alive.position, Some(transform.position));
        assert!(dead.position.is_some_and(|position| position.y > 0.0));
        assert_eq!(dead.vitals.health, Some(Health::default().max()));
    }

    #[test]
    fn malformed_player_nbt_does_not_admit_a_fresh_player() {
        let directory = std::env::temp_dir().join(format!("chorus_player_bad_nbt_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut world = World::new();
        world.run_system_once(ItemRegistry::init).unwrap();
        world.run_system_once(BlockRegistry::init).unwrap();
        world.init_resource::<bevy_ecs::message::Messages<SessionStateChanged>>();
        let (level, state) = Level::open(&directory, "test", 0, world.resource::<BlockRegistry>(), 1);
        let level = world.spawn((level, state)).id();
        world.insert_resource(DefaultLevel(level));
        let restore = world.register_system(restore_joining_players);
        let (reply, read) = unbounded();
        reply.send(Ok(Some(vec![0xff, 0, 1]))).unwrap();
        let player = crate::world::test_levels::play_session(&mut world, DimensionId(0));
        world.entity_mut(player).insert((PlayerIdentity::new("Steve".into(), String::new(), None), PlayerPrefetch(Some(read))));
        world.write_message(SessionStateChanged { entity: player, from: SessionState::Resource, to: SessionState::Setup });
        world.run_system(restore).unwrap();
        assert!(world.get::<crate::network::session::Session>(player).unwrap().is_closed());
        assert!(world.get::<JoinState>(player).is_none());
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn gameplay_rejoin_waits_for_the_earlier_player_and_reads_its_staged_snapshot() {
        let directory = std::env::temp_dir().join(format!("chorus_player_rejoin_epoch_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut world = World::new();
        world.run_system_once(ItemRegistry::init).unwrap();
        world.run_system_once(BlockRegistry::init).unwrap();
        world.init_resource::<bevy_ecs::message::Messages<SessionStateChanged>>();
        let (level, state) = Level::try_open_gameplay(&directory, "test", 0, world.resource::<BlockRegistry>(), 1).unwrap();
        let level = world.spawn((level, state)).id();
        world.insert_resource(DefaultLevel(level));
        let identity = PlayerIdentity::new("Steve".into(), String::new(), None);
        let earlier = world.spawn((Player, identity.clone())).id();
        let player = crate::world::test_levels::play_session(&mut world, DimensionId(0));
        // A prefetch from before the quit must not be accepted.
        let mut data = PlayerData::from_nbt(&nbtx::Value::Compound(nbtx::Compound::new())).unwrap();
        data.selected_slot = 1;
        let (reply, read) = unbounded();
        reply.send(Ok(Some(nbtx::to_le_bytes(&data.to_nbt()).unwrap()))).unwrap();
        world.entity_mut(player).insert((identity.clone(), PlayerPrefetch(Some(read))));
        let restore = world.register_system(restore_joining_players);
        world.write_message(SessionStateChanged { entity: player, from: SessionState::Resource, to: SessionState::Setup });
        world.run_system(restore).unwrap();
        assert!(world.get::<JoinState>(player).is_none());
        assert!(world.get::<PlayerPrefetch>(player).is_some_and(|prefetch| prefetch.0.is_none()));
        data.selected_slot = 5;
        let storage = levels::default_level(&world).storage().cloned().unwrap();
        storage.save_player(&identity.uuid().to_string(), &data).unwrap();
        world.despawn(earlier);
        world.run_system(restore).unwrap();
        let database = levels::default_storage_mut(&mut world).unwrap();
        let started = std::time::Instant::now();
        while database.has_work() {
            assert!(started.elapsed() < std::time::Duration::from_secs(10));
            database.drive_requests(std::time::Instant::now() + std::time::Duration::from_millis(1));
        }
        world.run_system(restore).unwrap();
        assert_eq!(world.get::<JoinState>(player).unwrap().inventory.held_slot(), 5);
        drop(storage);
        drop(world);
        let _ = std::fs::remove_dir_all(directory);
    }
}
