use crate::core::config::NetworkConfig;
use crate::entity::components::actor_id::ActorId;
use crate::entity::components::transform::Transform;
use crate::level::DimensionId;
use crate::level::generator::dimension::Dimension;
use crate::level::heightmap::{self, Heights, SubChunkHeights};
use crate::level::{DimensionAccess, Dimensions};
use crate::network::session::{NetworkLoad, Session, SessionLatency};
use crate::player::chunk_view::ChunkView;
use crate::player::movement::AuthoritativeMovement;
use crate::player::{PLAYER_EYE_HEIGHT, PendingTeleport};
use crate::protocol::{BedrockProtocol, PacketReceived};
use crate::server::ServerState;
use crate::world::chunks::blob_cache::{ClientBlobCache, blob_id};
use crate::world::chunks::{ChunkSendTask, DimensionSwitched, SCAN_WINDOW, ViewChanged, take_ready};
use bedrock::protocol::v662::packets::{NetworkChunkPublisherUpdatePacket, NetworkStackLatencyPacket};
use bedrock::protocol::v662::types::ActorRuntimeID;
use bedrock::protocol::v662::types::BlockPos;
use bedrock::protocol::v662::types::ChunkPos;
use bedrock::protocol::v662::types::SubChunkPosOffset;
use bedrock::protocol::v712::packets::ChangeDimensionPacket;
use bedrock::protocol::v712::packets::{ServerBoundLoadingScreenPacket, ServerBoundLoadingScreenPacketType};
use bedrock::protocol::v944::types::NetworkBlockPosition;
use bedrock::protocol::v1001::packets::SubChunkRequestPacket;
use bedrock::protocol::v2168::types::SubChunkPos;
use bedrock::protocol::v2193::packets::HeightMapData;
use bedrock::protocol::v2193::packets::HeightMapDataType;
use bedrock::protocol::v2193::packets::SubChunkDataEntry;
use bedrock::protocol::v2193::packets::SubChunkPacket;
use bedrock::protocol::v2193::packets::SubChunkRequestResult;
use bedrock::protocol::v2225::packets::LevelChunkPacket;
use bedrock::protocol::v2259::enums::PlayerActionType;
use bedrock::protocol::v2259::packets::PlayerActionPacket;
use bevy_ecs::message::MessageReader;
use bevy_ecs::observer::On;
use bevy_ecs::prelude::*;
use bevy_ecs::system::{In, SystemParam};
use chorus_core::schedule::{Budget, Scheduler, Wake};
use chorus_level::block_entity::{BlockEntityIndex, ClientNbt};
use chorus_level::chunk::Chunk;
use glam::Vec3;
use std::cmp::Reverse;
use std::sync::Arc;
use std::time::Instant;
use tracing::debug;

mod pacing;

const NO_BORDER_BLOCKS: u8 = 0;
const MAX_SUB_CHUNKS_PER_REQUEST: usize = 256;

type HeightMap = (HeightMapDataType, Option<HeightMapData>);

type Blob = (u64, Arc<[u8]>);

fn column_blobs(chunk: &Chunk) -> Vec<Blob> {
    let mut biomes = Vec::new();
    for sub_chunk in chunk.sub_chunks() {
        sub_chunk.write_biomes(&mut biomes);
    }
    chunk
        .sub_chunks()
        .iter()
        .enumerate()
        .map(|(i, sub_chunk)| sub_chunk.serialize_network(chunk.min_sub_chunk_y().wrapping_add(i as i8)))
        .chain([biomes])
        .map(|blob| (blob_id(&blob), Arc::from(blob)))
        .collect()
}

fn border_and_block_entities(chunk: &Chunk) -> Vec<u8> {
    let mut data = vec![NO_BORDER_BLOCKS];
    data.extend(chunk.serialize_block_entities(None));
    data
}

fn level_chunk_packet(chunk: &Chunk, position: ChunkPos, dimension_id: i32, sub_chunk_requests: bool, cache: Option<&mut ClientBlobCache>, block_entities: &[u8]) -> LevelChunkPacket<BedrockProtocol> {
    let (cache_blobs, mut serialized_chunk_data) = match cache.filter(|cache| cache.has_room(chunk.sub_chunk_count() + 1)) {
        Some(cache) => {
            let blobs = column_blobs(chunk);
            cache.track(&blobs);
            (blobs.iter().map(|(id, _)| *id).collect(), border_and_block_entities(chunk))
        }
        None if sub_chunk_requests => (Vec::new(), border_and_block_entities(chunk)),
        None => (Vec::new(), chunk.serialize()),
    };
    serialized_chunk_data.extend_from_slice(block_entities);

    LevelChunkPacket {
        chunk_position: position,
        dimension_id,
        sub_chunk_count: if sub_chunk_requests { 0 } else { chunk.sub_chunk_count() as u32 },
        client_request_sub_chunk_limit: sub_chunk_requests.then(|| i32::from(chunk.highest_non_air_sub_chunk_y() as u16)),
        cache_enabled: !cache_blobs.is_empty(),
        cache_blobs,
        serialized_chunk_data,
        is_client_biome_update: false,
    }
}

const LOADING_SCREEN_TIMEOUT_TICKS: i64 = 200;

#[derive(Component, Default)]
pub struct ClientWorldState {
    network_dimension: i32,
    loading_screens: i32,
    open_loading_screen: Option<(i32, i64)>,
    finished: bool,
}

impl ClientWorldState {
    pub fn network_dimension(&self) -> i32 {
        self.network_dimension
    }

    pub fn is_loading(&self, tick: i64) -> bool {
        self.open_loading_screen.is_some_and(|(_, opened)| tick - opened < LOADING_SCREEN_TIMEOUT_TICKS)
    }

    #[cfg(test)]
    pub(crate) fn loading_since(tick: i64) -> Self {
        Self {
            open_loading_screen: Some((1, tick)),
            ..Self::default()
        }
    }

    pub fn take_finished(&mut self, tick: i64) -> bool {
        if self.open_loading_screen.is_some() && !self.is_loading(tick) {
            self.open_loading_screen = None;
            self.finished = true;
        }
        std::mem::take(&mut self.finished)
    }
}

pub fn handle_loading_screens(mut reader: MessageReader<PacketReceived<ServerBoundLoadingScreenPacket>>, mut states: Query<&mut ClientWorldState>) {
    for message in reader.read() {
        if !matches!(message.packet.packet_type, ServerBoundLoadingScreenPacketType::EndLoadingScreen) {
            continue;
        }
        let Ok(mut state) = states.get_mut(message.entity) else { continue };
        if state.open_loading_screen.is_some_and(|(id, _)| message.packet.loading_screen_id.is_none_or(|ended| ended >= id)) {
            state.open_loading_screen = None;
            state.finished = true;
        }
    }
}

#[derive(Component, Default)]
pub struct ChunkDelivery {
    tick: i64,
    sent_this_tick: usize,
    sub_chunk_requests: Vec<SubChunkRequest>,
    pacing: pacing::Pacing,
}

impl ChunkDelivery {
    fn left_this_tick(&mut self, tick: i64, budget: usize) -> usize {
        if self.tick != tick {
            self.tick = tick;
            self.sent_this_tick = 0;
        }
        budget.saturating_sub(self.sent_this_tick)
    }

    fn takes_a_share(&self, tick: i64, now: Instant, load: NetworkLoad, view: &ChunkView, dimension: Option<&Dimension>) -> bool {
        // The scheduler may run more than once in one tick. Keep successful sends in the
        // denominator so repeated wakes do not hand out the same share a second time.
        if self.tick == tick && self.sent_this_tick > 0 {
            return true;
        }
        let Some(dimension) = dimension else { return false };
        load != NetworkLoad::High
            && self.pacing.allowance(now) != 0
            && (self.sub_chunk_requests.iter().any(|request| request.visible_in(view)) || view.pending.iter().take(SCAN_WINDOW).any(|&(x, z)| dimension.get_chunk(x, z).is_some()))
    }
}

pub fn handle_chunk_marker_answers(mut reader: MessageReader<PacketReceived<NetworkStackLatencyPacket>>, mut deliveries: Query<&mut ChunkDelivery>) {
    let now = Instant::now();
    for message in reader.read() {
        if let Ok(mut delivery) = deliveries.get_mut(message.entity) {
            delivery.pacing.answer(message.packet.creation_time, now);
        }
    }
}

struct SubChunkRequest {
    dimension: DimensionId,
    dimension_type: i32,
    center: (i32, i32, i32),
    offsets: Vec<SubChunkPosOffset>,
}

impl SubChunkRequest {
    fn column(&self) -> (i32, i32) {
        (self.center.0, self.center.2)
    }

    fn visible_in(&self, view: &ChunkView) -> bool {
        self.dimension == view.dimension && view.sent.contains(&self.column())
    }
}

pub fn track_world_state(trigger: On<Add<ChunkView>>, views: Query<&ChunkView>, level: Option<Dimensions>, mut commands: Commands) {
    let network_dimension = views.get(trigger.entity).map_or(0, |view| {
        level
            .as_ref()
            .map(|level| level as &dyn DimensionAccess)
            .and_then(|level| level.network_id(view.dimension))
            .unwrap_or(view.dimension.0)
    });
    commands.entity(trigger.entity).insert((
        ClientWorldState {
            network_dimension,
            ..ClientWorldState::default()
        },
        ChunkDelivery::default(),
    ));
}

fn send_change_dimension(session: &mut Session, feet: Vec3, state: &mut ClientWorldState, network_id: i32, tick: i64) {
    state.loading_screens += 1;
    state.open_loading_screen = Some((state.loading_screens, tick));
    session.send(BedrockProtocol::ChangeDimensionPacket(
        ChangeDimensionPacket {
            dimension_id: network_id,
            position: (feet.x, feet.y, feet.z),
            respawn: false,
            loading_screen_id: Some(state.loading_screens),
        }
        .into(),
    ));
}

fn feet(transform: &Transform, movement: Option<&AuthoritativeMovement>) -> Vec3 {
    let eye_height = movement.map_or(PLAYER_EYE_HEIGHT, |movement| movement.state.dimensions.eye_height);
    transform.position - Vec3::Y * eye_height
}

fn enter_dimension(session: &mut Session, feet: Vec3, state: &mut ClientWorldState, actor: &ActorId, network_id: i32, tick: i64) {
    state.network_dimension = network_id;
    send_change_dimension(session, feet, state, network_id, tick);
    let origin = || NetworkBlockPosition { x: 0, y: 0, z: 0 };
    session.send(BedrockProtocol::PlayerActionPacket(
        PlayerActionPacket {
            player_runtime_id: ActorRuntimeID(actor.runtime_id),
            action: PlayerActionType::ChangeDimensionAck,
            block_position: origin(),
            result_pos: origin(),
            face: 0,
        }
        .into(),
    ));
}

fn entry_network_id(level: &dyn DimensionAccess, world: DimensionId, current: i32) -> Option<i32> {
    match level.network_ids(world) {
        Some(ids) => ids.iter().copied().find(|id| *id != current),
        None => Some(world.0).filter(|id| *id != current),
    }
}

pub fn send_dimension_switches(
    server: Res<ServerState>,
    level: Dimensions,
    mut reader: MessageReader<DimensionSwitched>,
    mut players: Query<(&mut Session, &Transform, Option<&AuthoritativeMovement>, &ActorId, &mut ClientWorldState, Option<&mut PendingTeleport>)>,
) {
    let tick = server.tick();
    for message in reader.read() {
        let Ok((mut session, transform, movement, actor, mut state, pending)) = players.get_mut(message.entity) else {
            continue;
        };
        let Some(network_id) = entry_network_id(&level, message.world, state.network_dimension) else {
            continue;
        };
        if let Some(mut pending) = pending {
            pending.clear();
        }
        enter_dimension(&mut session, feet(transform, movement), &mut state, actor, network_id, tick);
    }
}

pub fn send_view_updates(mut reader: MessageReader<ViewChanged>, mut players: Query<(&mut Session, &Transform, &ChunkView)>) {
    for message in reader.read() {
        if let Ok((mut session, transform, view)) = players.get_mut(message.entity) {
            send_publisher_update(&mut session, transform.position, view.radius, view.sent.iter());
        }
    }
}

fn send_publisher_update<'a>(session: &mut Session, position: Vec3, radius: i32, built: impl Iterator<Item = &'a (i32, i32)>) {
    session.send(BedrockProtocol::NetworkChunkPublisherUpdatePacket(
        NetworkChunkPublisherUpdatePacket {
            new_view_position: BlockPos {
                x: position.x.floor() as i32,
                y: position.y.floor() as i32,
                z: position.z.floor() as i32,
            },
            new_view_radius: (radius as u32) << 4,
            server_built_chunks: built.map(|&(x, z)| ChunkPos { x, z }).collect(),
        }
        .into(),
    ));
}

fn chunk_budget(load: NetworkLoad, sharing: usize) -> usize {
    let budget = match load {
        NetworkLoad::Unrestricted => 40,
        NetworkLoad::Low => 20,
        NetworkLoad::Medium => 8,
        NetworkLoad::High => return 0,
    };
    (budget / sharing.max(1)).max(1)
}

fn chunk_column(position: Vec3) -> (i32, i32) {
    (position.x.floor() as i32 >> 4, position.z.floor() as i32 >> 4)
}

#[derive(SystemParam)]
pub struct ClientBlockEntities<'w, 's> {
    indices: Query<'w, 's, &'static BlockEntityIndex>,
    client: Query<'w, 's, &'static ClientNbt>,
}

impl ClientBlockEntities<'_, '_> {
    pub fn bytes(&self, dimension: Option<Entity>, chunk: (i32, i32), sub_y: Option<i8>) -> Vec<u8> {
        let mut bytes = Vec::new();
        let Some(index) = dimension.and_then(|dimension| self.indices.get(dimension).ok()) else {
            return bytes;
        };
        for (pos, entity) in index.in_chunk(chunk) {
            if sub_y.is_none_or(|sub_y| pos.y >> 4 == i32::from(sub_y))
                && let Ok(client) = self.client.get(entity)
            {
                bytes.extend_from_slice(client.bytes());
            }
        }
        bytes
    }
}

pub fn transmit_pending_chunks(
    _budget: In<Budget>,
    network: Res<NetworkConfig>,
    server: Res<ServerState>,
    level: Dimensions,
    block_entities: ClientBlockEntities,
    mut players: Query<(&mut Session, &Transform, &mut ChunkView, Option<&mut ClientBlobCache>, &mut ChunkDelivery, &ClientWorldState, Option<&SessionLatency>)>,
) -> Wake {
    let config = &network.chunks;
    let now = Instant::now();
    let tick = server.tick();
    let sharing = players
        .iter()
        .filter(|(session, _, view, _, delivery, ..)| delivery.takes_a_share(tick, now, session.network_load(), view, level.dimension(view.dimension)))
        .count();

    for (mut session, transform, mut view, cache, mut delivery, state, latency) in players.iter_mut() {
        let Some(dimension) = level.dimension(view.dimension) else {
            continue;
        };
        let mut cache = cache.filter(|_| config.cache);
        if let Some(rtt) = latency.and_then(|latency| latency.round_trip) {
            delivery.pacing.observe_round_trip(rtt);
        }
        let budget = delivery.left_this_tick(tick, chunk_budget(session.network_load(), sharing)).min(delivery.pacing.allowance(now));

        order_sub_chunk_requests(&mut delivery.sub_chunk_requests, &view, chunk_column(transform.position));
        let dimension_entity = level.entity(view.dimension);
        let entity_bytes = |chunk: (i32, i32), sub_y: Option<i8>| block_entities.bytes(dimension_entity, chunk, sub_y);
        let released = release_sub_chunks(&mut session, dimension, cache.as_deref_mut(), &mut delivery.sub_chunk_requests, budget, &entity_bytes);

        let network_dimension = state.network_dimension;
        let mut sent = Vec::new();
        for (x, z) in take_ready(&view.pending, budget - released, |(x, z)| dimension.get_chunk(x, z).is_some()) {
            let Some(chunk) = dimension.get_chunk(x, z) else { continue };
            let packet = level_chunk_packet(chunk, ChunkPos { x, z }, network_dimension, config.subchunks, cache.as_deref_mut(), &entity_bytes((x, z), None));
            session.send(BedrockProtocol::LevelChunkPacket(packet.into()));
            sent.push((x, z));
        }

        delivery.sent_this_tick += released + sent.len();
        if !sent.is_empty() {
            view.commit_sent(&sent);
            send_publisher_update(&mut session, transform.position, view.radius, sent.iter());
        }
        if let Some(creation_time) = delivery.pacing.record(released + sent.len(), now) {
            session.send(BedrockProtocol::NetworkStackLatencyPacket(
                NetworkStackLatencyPacket { creation_time, is_from_server: true }.into(),
            ));
        }
    }

    Wake::Done
}

pub fn handle_sub_chunk_request(
    mut reader: MessageReader<PacketReceived<SubChunkRequestPacket<BedrockProtocol>>>,
    mut query: Query<(&ChunkView, &mut ChunkDelivery)>,
    network: Res<NetworkConfig>,
    mut scheduler: ResMut<Scheduler>,
) {
    for ev in reader.read() {
        let packet = &ev.packet;

        if !network.chunks.subchunks {
            debug!("sub chunk request dropped: player={:?} sub chunk delivery is disabled", ev.entity);
            continue;
        }

        let Ok((view, mut delivery)) = query.get_mut(ev.entity) else {
            debug!("sub chunk request dropped: player={:?} has no view", ev.entity);
            continue;
        };

        if packet.sub_chunk_pos_offsets.len() > MAX_SUB_CHUNKS_PER_REQUEST {
            debug!(
                "sub chunk request truncated: player={:?} center={:?} requested={}",
                ev.entity,
                packet.center_pos,
                packet.sub_chunk_pos_offsets.len()
            );
        }

        delivery.sub_chunk_requests.push(SubChunkRequest {
            dimension: view.dimension,
            dimension_type: packet.dimension_type,
            center: packet.center_pos,
            offsets: packet.sub_chunk_pos_offsets.iter().take(MAX_SUB_CHUNKS_PER_REQUEST).cloned().collect(),
        });
        scheduler.wake::<ChunkSendTask>();
    }
}

fn order_sub_chunk_requests(requests: &mut Vec<SubChunkRequest>, view: &ChunkView, player: (i32, i32)) {
    requests.retain(|request| request.visible_in(view));
    requests.sort_by_key(|request| {
        let (x, z) = request.column();
        Reverse((x - player.0).pow(2) + (z - player.1).pow(2))
    });
}

type EntityBytes<'a> = &'a dyn Fn((i32, i32), Option<i8>) -> Vec<u8>;

fn release_sub_chunks(
    session: &mut Session,
    dimension: &Dimension,
    mut cache: Option<&mut ClientBlobCache>,
    requests: &mut Vec<SubChunkRequest>,
    budget: usize,
    entity_bytes: EntityBytes,
) -> usize {
    let mut released = 0;
    while released < budget
        && let Some(request) = requests.pop()
    {
        let mut entries = sub_chunk_entries(&request, dimension, entity_bytes);
        let cache_enabled = cache_sub_chunk_entries(&mut entries, cache.as_deref_mut());
        session.send(BedrockProtocol::SubChunkPacket(
            SubChunkPacket {
                cache_enabled,
                dimension_type: request.dimension_type,
                center_pos: SubChunkPos {
                    x: request.center.0,
                    y: request.center.1,
                    z: request.center.2,
                },
                sub_chunk_data: entries,
            }
            .into(),
        ));
        released += 1;
    }
    released
}

fn sub_chunk_entries(request: &SubChunkRequest, dimension: &Dimension, entity_bytes: EntityBytes) -> Vec<SubChunkDataEntry<BedrockProtocol>> {
    let entries: Vec<_> = request
        .offsets
        .iter()
        .map(|offset| sub_chunk_entry(request.center, offset, dimension, entity_bytes))
        .collect();

    let refused = entries
        .iter()
        .filter(|entry| !matches!(entry.sub_chunk_request_result, SubChunkRequestResult::Success | SubChunkRequestResult::SuccessAllAir))
        .count();
    if refused > 0 {
        debug!("sub chunk request: center={:?} answered={} refused={}", request.center, entries.len(), refused);
    }
    entries
}

/// Choose one representation for the whole response, after checking that every new blob fits.
/// Inline fallback must leave previously advertised blobs available to the client's miss reports.
fn cache_sub_chunk_entries(entries: &mut [SubChunkDataEntry<BedrockProtocol>], cache: Option<&mut ClientBlobCache>) -> bool {
    let Some(cache) = cache else { return false };
    let ids: Vec<_> = entries.iter().map(|entry| entry.serialized_sub_chunk.as_deref().map(blob_id)).collect();
    if !cache.has_room_for(ids.iter().flatten().copied()) {
        return false;
    }

    for (entry, id) in entries.iter_mut().zip(ids) {
        if let (Some(id), Some(data)) = (id, entry.serialized_sub_chunk.take()) {
            cache.track(&[(id, Arc::from(data))]);
            entry.blob_id = Some(id);
        }
    }
    true
}

fn sub_chunk_entry(center: (i32, i32, i32), offset: &SubChunkPosOffset, dimension: &Dimension, entity_bytes: EntityBytes) -> SubChunkDataEntry<BedrockProtocol> {
    let (result, data, ((height_map_type, height_map), (render_height_map_type, render_height_map))) = look_up_sub_chunk(center, offset, dimension, entity_bytes);

    SubChunkDataEntry {
        sub_chunk_pos_offset: offset.clone(),
        sub_chunk_request_result: result,
        serialized_sub_chunk: data,
        height_map_data_type: height_map_type,
        height_map_data: height_map,
        render_height_map_data_type: render_height_map_type,
        render_height_map_data: render_height_map,
        blob_id: None,
    }
}

fn look_up_sub_chunk(center: (i32, i32, i32), offset: &SubChunkPosOffset, dimension: &Dimension, entity_bytes: EntityBytes) -> (SubChunkRequestResult, Option<Vec<u8>>, (HeightMap, HeightMap)) {
    let no_height_map = || ((HeightMapDataType::NoData, None), (HeightMapDataType::NoData, None));
    let Some((x, y, z)) = resolve_sub_chunk_position(center, (offset.offset_x as i32, offset.offset_y as i32, offset.offset_z as i32)) else {
        return (SubChunkRequestResult::IndexOutOfBounds, None, no_height_map());
    };
    let Some(chunk) = dimension.get_chunk(x, z) else {
        return (SubChunkRequestResult::LevelChunkDoesntExist, None, no_height_map());
    };
    let Some(sub_chunk) = chunk.get_sub_chunk(y) else {
        return (SubChunkRequestResult::IndexOutOfBounds, None, no_height_map());
    };

    let heights = dimension.light_table().map(|table| chunk.heights(table));
    let height_map = sub_chunk_height_maps(heights.as_ref(), chunk.min_y(), y);
    if sub_chunk.is_all_air() {
        return (SubChunkRequestResult::SuccessAllAir, None, height_map);
    }

    let mut data = sub_chunk.serialize_network(y);
    data.extend(chunk.serialize_block_entities(Some(y)));
    data.extend(entity_bytes((x, z), Some(y)));
    (SubChunkRequestResult::Success, Some(data), height_map)
}

fn resolve_sub_chunk_position(center: (i32, i32, i32), offset: (i32, i32, i32)) -> Option<(i32, i8, i32)> {
    let x = center.0.checked_add(offset.0)?;
    let y = i8::try_from(center.1.checked_add(offset.1)?).ok()?;
    let z = center.2.checked_add(offset.2)?;
    Some((x, y, z))
}

fn sub_chunk_height_maps(heights: Option<&(Heights, Heights)>, min_y: i32, sub_y: i8) -> (HeightMap, HeightMap) {
    let Some((light, render)) = heights else {
        return ((HeightMapDataType::NoData, None), (HeightMapDataType::NoData, None));
    };
    let height_map = sub_chunk_height_map(Some(light), min_y, sub_y);
    let render_height_map = sub_chunk_height_map(Some(render), min_y, sub_y);
    let copied = match (&height_map.1, &render_height_map.1) {
        (Some(light), Some(render)) => light.runs == render.runs,
        _ => false,
    };
    if height_map.0 == HeightMapDataType::HasData && render_height_map.0 == HeightMapDataType::HasData && copied {
        return (height_map, (HeightMapDataType::Copied, None));
    }
    (height_map, render_height_map)
}

fn sub_chunk_height_map(heights: Option<&Heights>, min_y: i32, sub_y: i8) -> HeightMap {
    let Some(heights) = heights else {
        return (HeightMapDataType::NoData, None);
    };
    match heightmap::for_sub_chunk(heights, min_y, sub_y) {
        SubChunkHeights::TooHigh => (HeightMapDataType::AllTooHigh, None),
        SubChunkHeights::TooLow => (HeightMapDataType::AllTooLow, None),
        SubChunkHeights::Data(values) => {
            let mut runs = [[0i8; HeightMapData::RUN_LENGTH]; HeightMapData::RUN_COUNT];
            for (run, row) in runs.iter_mut().zip(values.as_chunks::<{ HeightMapData::RUN_LENGTH }>().0) {
                *run = *row;
            }
            (HeightMapDataType::HasData, Some(HeightMapData { runs }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::level::{DefaultLevel, InLevel, Level};
    use crate::network::session::state::SessionState;

    fn packet(chunk: &Chunk, sub_chunk_requests: bool, cache: Option<&mut ClientBlobCache>) -> LevelChunkPacket<BedrockProtocol> {
        level_chunk_packet(chunk, ChunkPos { x: 0, z: 0 }, 0, sub_chunk_requests, cache, &[7, 8])
    }

    #[test]
    fn a_plain_chunk_packet_carries_the_whole_column_and_its_block_entities() {
        let chunk = Column::with_ground(4).chunk;
        let packet = packet(&chunk, false, None);
        assert_eq!(packet.sub_chunk_count, 24);
        assert!(!packet.cache_enabled);
        assert_eq!(packet.client_request_sub_chunk_limit, None);
        assert_eq!(packet.serialized_chunk_data, [chunk.serialize(), vec![7, 8]].concat());
    }

    #[test]
    fn a_cached_chunk_packet_names_blobs_that_add_up_to_the_plain_one() {
        let chunk = Column::with_ground(4).chunk;
        let mut cache = ClientBlobCache::default();
        let packet = packet(&chunk, false, Some(&mut cache));
        assert!(packet.cache_enabled);
        assert_eq!(packet.cache_blobs.len(), 25);
        assert_eq!(packet.serialized_chunk_data, vec![NO_BORDER_BLOCKS, 7, 8]);
        let mut data: Vec<u8> = column_blobs(&chunk).iter().flat_map(|(_, blob)| blob.to_vec()).collect();
        data.extend(border_and_block_entities(&chunk));
        assert_eq!(data, chunk.serialize());
    }

    #[test]
    fn a_chunk_packet_for_sub_chunk_requests_carries_no_blocks() {
        let chunk = Column::with_ground(4).chunk;
        let packet = packet(&chunk, true, None);
        assert_eq!(packet.sub_chunk_count, 0);
        assert_eq!(packet.client_request_sub_chunk_limit, Some(5));
        assert_eq!(packet.serialized_chunk_data, vec![NO_BORDER_BLOCKS, 7, 8]);
    }

    struct Column {
        blocks: crate::block::block_registry::BlockRegistry,
        table: crate::level::light::LightTable,
        chunk: Chunk,
    }

    impl Column {
        fn with_ground(top: i32) -> Self {
            let mut blocks = crate::block::block_registry::BlockRegistry::new();
            blocks.register_all(chorus_vanilla_data::DEFINITIONS.iter().copied());
            let table = crate::level::light::LightTable::from_registry(&blocks);
            let air = blocks.air();
            let stone = blocks.get_block_id("minecraft:stone").unwrap();
            let mut chunk = Chunk::new(0, 0, -4, 24, air.raw(), 1);
            for x in 0..16 {
                for z in 0..16 {
                    for y in -64..top {
                        chunk.set_block(x, y, z, 0, stone.raw());
                    }
                }
            }
            Self { blocks, table, chunk }
        }

        fn set(&mut self, x: u8, y: i32, z: u8, identifier: &str) {
            let id = self.blocks.get_block_id(identifier).unwrap();
            self.chunk.set_block(x, y, z, 0, id.raw());
        }

        fn sub_chunk(&self, sub_y: i8) -> (HeightMapDataType, Option<HeightMapData>) {
            sub_chunk_height_map(Some(&heightmap::compute(&self.chunk, &self.table)), self.chunk.min_y(), sub_y)
        }
    }

    #[test]
    fn sub_chunk_heightmaps_mark_the_ground_and_the_sub_chunks_above_and_below_it() {
        let column = Column::with_ground(4);
        let (kind, data) = column.sub_chunk(0);
        assert_eq!(kind, HeightMapDataType::HasData);
        assert!(data.unwrap().runs.iter().flatten().all(|value| *value == 4));

        let (above, data) = column.sub_chunk(1);
        assert_eq!(above, HeightMapDataType::AllTooLow);
        assert!(data.is_none());

        let (below, data) = column.sub_chunk(-1);
        assert_eq!(below, HeightMapDataType::AllTooHigh);
        assert!(data.is_none());

        let (missing, data) = sub_chunk_height_map(None, -64, 0);
        assert_eq!(missing, HeightMapDataType::NoData);
        assert!(data.is_none());
    }

    #[test]
    fn sub_chunk_heightmaps_follow_block_edits() {
        let mut column = Column::with_ground(4);
        column.set(3, 20, 5, "minecraft:stone");
        let (kind, data) = column.sub_chunk(1);
        assert_eq!(kind, HeightMapDataType::HasData);
        let runs = data.unwrap().runs;
        assert_eq!(runs[5][3], 5);
        assert_eq!(runs[5][4], -1);
        assert_eq!(column.sub_chunk(0).1.unwrap().runs[5][3], 16);

        column.set(3, 20, 5, "minecraft:air");
        column.set(3, 3, 5, "minecraft:air");
        assert_eq!(column.sub_chunk(1).0, HeightMapDataType::AllTooLow);
        assert_eq!(column.sub_chunk(0).1.unwrap().runs[5][3], 3);
    }

    fn sub_chunk_request(dimension: i32, x: i32, z: i32) -> SubChunkRequest {
        SubChunkRequest {
            dimension: DimensionId(dimension),
            dimension_type: 0,
            center: (x, 0, z),
            offsets: Vec::new(),
        }
    }

    #[test]
    fn sub_chunk_requests_go_nearest_first_and_drop_what_left_the_view() {
        let view = ChunkView {
            dimension: DimensionId(3),
            sent: [(0, 0), (1, 0), (5, 5), (-2, 0)].into_iter().collect(),
            ..ChunkView::default()
        };
        let mut requests = vec![
            sub_chunk_request(3, 5, 5),
            sub_chunk_request(3, 1, 0),
            sub_chunk_request(0, 0, 0),
            sub_chunk_request(3, 9, 9),
            sub_chunk_request(3, -2, 0),
            sub_chunk_request(3, 0, 0),
        ];
        order_sub_chunk_requests(&mut requests, &view, (0, 0));
        let released: Vec<(i32, i32)> = requests.iter().rev().map(SubChunkRequest::column).collect();
        assert_eq!(released, vec![(0, 0), (1, 0), (-2, 0), (5, 5)]);
    }

    #[test]
    fn the_chunk_budget_follows_the_network_load() {
        assert_eq!(chunk_budget(NetworkLoad::Unrestricted, 1), 40);
        assert_eq!(chunk_budget(NetworkLoad::Low, 1), 20);
        assert_eq!(chunk_budget(NetworkLoad::Medium, 1), 8);
        assert_eq!(chunk_budget(NetworkLoad::High, 1), 0);
    }

    #[test]
    fn the_chunk_budget_is_shared_between_players_and_never_below_one() {
        assert_eq!(chunk_budget(NetworkLoad::Low, 0), 20);
        assert_eq!(chunk_budget(NetworkLoad::Low, 4), 5);
        assert_eq!(chunk_budget(NetworkLoad::Unrestricted, 3), 13);
        assert_eq!(chunk_budget(NetworkLoad::Medium, 9), 1);
        assert_eq!(chunk_budget(NetworkLoad::Low, 100), 1);
        assert_eq!(chunk_budget(NetworkLoad::High, 100), 0);
    }

    fn streaming_app(loaded: &[(i32, i32)]) -> bevy_app::App {
        let (mut app, _) = joining_app();
        app.init_resource::<NetworkConfig>().add_message::<PacketReceived<NetworkStackLatencyPacket>>();
        let world = app.world_mut();
        for mut dimension in world.query::<&mut Dimension>().iter_mut(world) {
            for &(x, z) in loaded {
                dimension.insert_chunk(x, z, Chunk::new(x, z, 0, 1, 0, 1));
            }
        }
        app
    }

    fn stream_player(world: &mut World, pending: &[(i32, i32)], use_markers: bool) -> Entity {
        let mut delivery = ChunkDelivery::default();
        if !use_markers {
            // Exercise the full tick budget on clients not echoing markers.
            delivery.pacing.record(1, Instant::now() - std::time::Duration::from_secs(60));
        }
        let view = ChunkView {
            dimension: ALTERNATING,
            radius: 8,
            pending: pending.iter().copied().collect(),
            ..ChunkView::default()
        };
        world.spawn((session(), Transform::at(Vec3::ZERO), view, delivery, ClientWorldState::default())).id()
    }

    fn transmit(world: &mut World) {
        use bevy_ecs::system::RunSystemOnce;
        world.run_system_once_with(transmit_pending_chunks, Budget::until(Instant::now())).unwrap();
    }

    fn sent(world: &World, id: Entity) -> usize {
        world.get::<ChunkView>(id).unwrap().sent.len()
    }

    fn queue_ground_subchunks(world: &mut World, player: Entity) {
        world.get_mut::<ChunkView>(player).unwrap().sent.insert((0, 0));
        let mut request = sub_chunk_request(ALTERNATING.0, 0, 0);
        for offset_y in [0, -1, 1] {
            request.offsets.push(SubChunkPosOffset { offset_x: 0, offset_y, offset_z: 0 });
        }
        world.get_mut::<ChunkDelivery>(player).unwrap().sub_chunk_requests.push(request);
    }

    fn sent_subchunks(world: &World, player: Entity) -> &SubChunkPacket<BedrockProtocol> {
        world
            .get::<Session>(player)
            .unwrap()
            .queued()
            .iter()
            .find_map(|packet| match packet {
                BedrockProtocol::SubChunkPacket(packet) => Some(packet.as_ref()),
                _ => None,
            })
            .expect("subchunk response")
    }

    #[test]
    fn subchunk_response_uses_the_negotiated_cache_and_server_config() {
        use crate::world::chunks::blob_cache::handle_cache_status;
        use bedrock::protocol::v662::packets::ClientCacheStatusPacket;
        use bevy_ecs::system::RunSystemOnce;

        for server_cache in [false, true] {
            let mut app = streaming_app(&[]);
            app.add_message::<PacketReceived<ClientCacheStatusPacket>>();
            let world = app.world_mut();
            for mut dimension in world.query::<&mut Dimension>().iter_mut(world) {
                dimension.insert_chunk(0, 0, Column::with_ground(4).chunk);
            }
            world.resource_mut::<NetworkConfig>().chunks.cache = server_cache;
            world.resource_mut::<NetworkConfig>().chunks.subchunks = true;
            let opted_in = stream_player(world, &[], false);
            let opted_out = stream_player(world, &[], false);
            for (entity, is_cache_supported) in [(opted_in, true), (opted_out, false)] {
                world.write_message(PacketReceived {
                    entity,
                    sequence: 1,
                    packet: ClientCacheStatusPacket { is_cache_supported },
                });
                queue_ground_subchunks(world, entity);
            }
            world.run_system_once(handle_cache_status).unwrap();
            assert!(world.get::<ClientBlobCache>(opted_in).is_some());
            assert!(world.get::<ClientBlobCache>(opted_out).is_none());
            transmit(world);

            let cached = sent_subchunks(world, opted_in);
            let plain = sent_subchunks(world, opted_out);
            assert_eq!(cached.cache_enabled, server_cache);
            assert!(!plain.cache_enabled);
            assert_eq!(cached.sub_chunk_data.len(), 3);
            assert_eq!(plain.sub_chunk_data.len(), 3);
            for (a, b) in cached.sub_chunk_data.iter().zip(&plain.sub_chunk_data) {
                assert_eq!(a.sub_chunk_request_result, b.sub_chunk_request_result);
                assert!(b.blob_id.is_none());
                if let Some(data) = &b.serialized_sub_chunk {
                    if server_cache {
                        assert_eq!(a.blob_id, Some(blob_id(data)));
                        assert!(a.serialized_sub_chunk.is_none());
                    } else {
                        assert!(a.blob_id.is_none());
                        assert_eq!(a.serialized_sub_chunk.as_ref(), Some(data));
                    }
                } else {
                    assert!(a.blob_id.is_none());
                    assert!(a.serialized_sub_chunk.is_none());
                }
            }
            assert_eq!(plain.sub_chunk_data[0].sub_chunk_request_result, SubChunkRequestResult::Success);
            assert_eq!(plain.sub_chunk_data[1].sub_chunk_request_result, SubChunkRequestResult::Success);
            assert_eq!(plain.sub_chunk_data[2].sub_chunk_request_result, SubChunkRequestResult::SuccessAllAir);
        }
    }

    #[test]
    fn subchunk_response_falls_back_as_a_whole_when_cache_room_is_insufficient() {
        use crate::world::chunks::blob_cache::handle_blob_status;
        use bedrock::protocol::v1001::packets::ClientCacheBlobStatusPacket;
        use bevy_ecs::system::RunSystemOnce;

        let mut app = streaming_app(&[]);
        app.add_message::<PacketReceived<ClientCacheBlobStatusPacket>>();
        let world = app.world_mut();
        for mut dimension in world.query::<&mut Dimension>().iter_mut(world) {
            dimension.insert_chunk(0, 0, Column::with_ground(4).chunk);
        }
        world.resource_mut::<NetworkConfig>().chunks.cache = true;
        world.resource_mut::<NetworkConfig>().chunks.subchunks = true;
        let player = stream_player(world, &[], false);
        let mut cache = ClientBlobCache::default();
        let prior: Arc<[u8]> = Arc::from(b"previously advertised blob".as_slice());
        let prior_id = blob_id(&prior);
        cache.track(&[(prior_id, prior.clone())]);
        let mut counter = 0u64;
        while cache.has_room(2) {
            let data: Arc<[u8]> = Arc::from(counter.to_le_bytes());
            cache.track(&[(blob_id(&data), data)]);
            counter += 1;
        }
        assert!(cache.has_room(1));
        world.entity_mut(player).insert(cache);
        queue_ground_subchunks(world, player);
        transmit(world);

        let packet = sent_subchunks(world, player);
        assert!(!packet.cache_enabled);
        assert_eq!(packet.sub_chunk_data.len(), 3);
        assert!(packet.sub_chunk_data.iter().all(|entry| entry.blob_id.is_none()));
        let first = packet.sub_chunk_data[0].serialized_sub_chunk.as_ref().unwrap();
        let second = packet.sub_chunk_data[1].serialized_sub_chunk.as_ref().unwrap();
        assert_ne!(blob_id(first), blob_id(second));
        assert!(packet.sub_chunk_data[2].serialized_sub_chunk.is_none());
        assert!(world.get::<ClientBlobCache>(player).unwrap().has_room(1), "inline fallback must reserve no slots");

        world.write_message(PacketReceived {
            entity: player,
            sequence: 1,
            packet: ClientCacheBlobStatusPacket { missing_blobs: vec![prior_id], obtained_blobs: Vec::new() },
        });
        world.run_system_once(handle_blob_status).unwrap();
        assert!(world.get::<Session>(player).unwrap().queued().iter().any(|packet| {
            matches!(packet, BedrockProtocol::ClientCacheMissResponsePacket(packet)
                if packet.missing_blobs.iter().any(|blob| blob.blob_id == prior_id && blob.blob_data.as_slice() == prior.as_ref()))
        }));
    }

    #[test]
    fn only_clients_with_deliverable_work_share_the_tick_budget() {
        let row: Vec<_> = (0..100).map(|x| (x, 0)).collect();
        let mut app = streaming_app(&row);
        let world = app.world_mut();
        let mover = stream_player(world, &row, false);
        let idle = stream_player(world, &[], false);
        let loading = stream_player(world, &[(0, 400)], false);
        let overload = stream_player(world, &row, false);
        world.get_mut::<Session>(overload).unwrap().set_network_load(NetworkLoad::High);
        world.get_mut::<ChunkDelivery>(idle).unwrap().sub_chunk_requests.push(sub_chunk_request(ALTERNATING.0, 1, 0)); // outside sent view
        transmit(world);
        assert_eq!([sent(world, mover), sent(world, idle), sent(world, loading), sent(world, overload)], [40, 0, 0, 0]);
        transmit(world);
        assert_eq!(sent(world, mover), 40, "second wake in the same tick");
        world.resource_mut::<ServerState>().advance_tick();
        let second = stream_player(world, &row, false);
        transmit(world);
        assert_eq!([sent(world, mover), sent(world, second)], [60, 20]);
    }

    #[test]
    fn a_valid_subchunk_only_request_takes_a_share() {
        let row: Vec<_> = (0..80).map(|x| (x, 0)).collect();
        let mut app = streaming_app(&row);
        let world = app.world_mut();
        world.resource_mut::<NetworkConfig>().chunks.subchunks = true;
        let mover = stream_player(world, &row, false);
        let subscriber = stream_player(world, &[], false);
        world.get_mut::<ChunkView>(subscriber).unwrap().sent.insert((0, 0));
        let mut request = sub_chunk_request(ALTERNATING.0, 0, 0);
        request.offsets.push(SubChunkPosOffset { offset_x: 0, offset_y: 0, offset_z: 0 });
        world.get_mut::<ChunkDelivery>(subscriber).unwrap().sub_chunk_requests.push(request);
        transmit(world);
        assert_eq!(sent(world, mover), 20);
        let queue = world.get::<Session>(subscriber).unwrap().queued();
        assert!(queue.iter().any(|packet| matches!(packet, BedrockProtocol::SubChunkPacket(p) if p.sub_chunk_data.len() == 1)));
        transmit(world);
        assert_eq!(sent(world, mover), 20, "subscriber already served in this tick retains its share");
        world.resource_mut::<ServerState>().advance_tick();
        transmit(world);
        assert_eq!(sent(world, mover), 60, "idle subscriber no longer takes a share");
    }

    #[test]
    fn only_the_answering_client_resumes_and_markers_follow_columns_and_subchunks() {
        use bevy_ecs::system::RunSystemOnce;
        let row: Vec<_> = (0..100).map(|x| (x, 0)).collect();
        let mut app = streaming_app(&row);
        let world = app.world_mut();
        world.resource_mut::<NetworkConfig>().chunks.subchunks = true;
        let slow = stream_player(world, &row, true);
        let responsive = stream_player(world, &row, true);
        for _ in 0..5 {
            world.resource_mut::<ServerState>().advance_tick();
            transmit(world);
        }
        assert_eq!([sent(world, slow), sent(world, responsive)], [32, 32]);
        let still_receiving = stream_player(world, &row, false);
        world.resource_mut::<ServerState>().advance_tick();
        transmit(world);
        assert_eq!(sent(world, still_receiving), 40, "two backpressured sessions consume no share");
        let queue = world.get::<Session>(responsive).unwrap().queued();
        let marker = match queue.last().unwrap() {
            BedrockProtocol::NetworkStackLatencyPacket(p) => p.creation_time,
            _ => panic!("expected a marker after the columns"),
        };
        world.write_message(PacketReceived {
            entity: responsive,
            sequence: 1,
            packet: NetworkStackLatencyPacket { creation_time: marker * 1000, is_from_server: false },
        });
        world.run_system_once(handle_chunk_marker_answers).unwrap();
        for id in [slow, responsive] {
            let mut request = sub_chunk_request(ALTERNATING.0, 0, 0);
            request.offsets.push(SubChunkPosOffset { offset_x: 0, offset_y: 0, offset_z: 0 });
            world.get_mut::<ChunkDelivery>(id).unwrap().sub_chunk_requests.push(request);
        }
        world.resource_mut::<ServerState>().advance_tick();
        transmit(world);
        assert_eq!(sent(world, slow), 32);
        assert_eq!(world.get::<ChunkDelivery>(slow).unwrap().sub_chunk_requests.len(), 1);
        assert!(sent(world, responsive) > 32);
        assert!(world.get::<ChunkDelivery>(responsive).unwrap().sub_chunk_requests.is_empty());
        assert!(world.get::<Session>(responsive).unwrap().queued().iter().any(|p| matches!(p, BedrockProtocol::SubChunkPacket(_))));
    }

    #[test]
    fn the_budget_is_spent_once_per_tick() {
        let mut delivery = ChunkDelivery::default();
        assert_eq!(delivery.left_this_tick(1, 20), 20);
        delivery.sent_this_tick += 15;
        assert_eq!(delivery.left_this_tick(1, 20), 5);
        delivery.sent_this_tick += 5;
        assert_eq!(delivery.left_this_tick(1, 20), 0);
        assert_eq!(delivery.left_this_tick(2, 20), 20);
    }

    #[test]
    fn resolves_in_range_positions() {
        assert_eq!(resolve_sub_chunk_position((10, 0, -3), (1, -4, 2)), Some((11, -4, -1)));
    }

    #[test]
    fn rejects_overflow_and_out_of_range_y() {
        assert_eq!(resolve_sub_chunk_position((i32::MAX, 0, 0), (1, 0, 0)), None);
        assert_eq!(resolve_sub_chunk_position((0, 0, i32::MIN), (0, 0, -1)), None);
        assert_eq!(resolve_sub_chunk_position((0, 256, 0), (0, 0, 0)), None);
        assert_eq!(resolve_sub_chunk_position((0, 100, 0), (0, 100, 0)), None);
    }

    fn playing_app() -> (bevy_app::App, Entity) {
        use bevy_ecs::system::RunSystemOnce;
        let (mut app, player) = joining_app();
        app.world_mut()
            .run_system_once(|mut sessions: Query<&mut Session>, mut writer: MessageWriter<crate::network::session::state::SessionStateChanged>| {
                for mut session in &mut sessions {
                    session.set_state(SessionState::Play, &mut writer);
                }
            })
            .unwrap();
        app.world_mut().get_mut::<Session>(player).unwrap().take_outgoing();
        (app, player)
    }

    const ALTERNATING: DimensionId = DimensionId(1000);

    fn switch(app: &mut bevy_app::App, player: Entity, world: DimensionId) {
        use bevy_ecs::system::RunSystemOnce;
        app.world_mut().write_message(DimensionSwitched { entity: player, world });
        app.world_mut().run_system_once(send_dimension_switches).unwrap();
    }

    fn session() -> Session {
        Session::new(
            Entity::PLACEHOLDER,
            crate::network::transport::SessionId {
                transport: "test",
                key: Arc::from("switching"),
                encryption: false,
            },
            crate::network::session::login::LoginConfig {
                options: bedrock::network::login::LoginOptions::default(),
                settings: bedrock::network::login::NetworkSettings::default(),
                encryption: false,
            },
            &crate::core::config::NetworkLimitsConfig::default(),
        )
    }

    fn joining_app() -> (bevy_app::App, Entity) {
        let mut app = bevy_app::App::new();
        let mut blocks = crate::block::block_registry::BlockRegistry::new();
        blocks.register_all(chorus_vanilla_data::DEFINITIONS.iter().copied());
        let level = Level::in_memory("switching", 0);
        let instance = level.derive("alternating", None).0;
        let generator = crate::level::generator::stock::void::VoidGenerator {
            biome: 1,
            air_id: blocks.air().raw(),
            min_sub_chunk_y: -4,
            sub_chunk_count: 24,
        };
        let world = app.world_mut();
        let level = world.spawn(level).id();
        world.insert_resource(DefaultLevel(level));
        let instance = world.spawn(instance).id();
        world.spawn((
            Dimension::new(crate::level::dimension_type::DimensionType::Overworld, generator)
                .with_network_ids([1000, 1001])
                .with_world_id(ALTERNATING),
            InLevel(instance),
        ));
        app.insert_resource(ServerState::new())
            .insert_resource(blocks)
            .add_message::<DimensionSwitched>()
            .add_message::<crate::network::session::state::SessionStateChanged>();
        let player = app
            .world_mut()
            .spawn((session(), ActorId { unique_id: 1, runtime_id: 1 }, Transform::at(Vec3::new(8.0, 65.62, 8.0)), ClientWorldState::default()))
            .id();
        (app, player)
    }

    #[test]
    fn a_switch_before_the_client_spawned_needs_no_dimension_change() {
        let (mut app, player) = joining_app();
        app.world_mut().get_mut::<Session>(player).unwrap().take_outgoing();
        switch(&mut app, player, DimensionId(0));
        let state = app.world().get::<ClientWorldState>(player).unwrap();
        assert_eq!((state.network_dimension, state.loading_screens), (0, 0));
        assert!(app.world().get::<Session>(player).unwrap().queued().is_empty());
    }

    #[test]
    fn a_switch_to_the_same_network_id_sends_nothing_and_opens_no_loading_screen() {
        let (mut app, player) = playing_app();
        switch(&mut app, player, DimensionId(0));
        let state = app.world().get::<ClientWorldState>(player).unwrap();
        assert_eq!((state.network_dimension, state.loading_screens), (0, 0));
        assert!(!state.is_loading(0));
        assert!(app.world().get::<Session>(player).unwrap().queued().is_empty());
    }

    #[test]
    fn a_switch_to_another_network_id_changes_dimension_and_opens_a_loading_screen() {
        let (mut app, player) = playing_app();
        switch(&mut app, player, ALTERNATING);
        let state = app.world().get::<ClientWorldState>(player).unwrap();
        assert_eq!((state.network_dimension, state.loading_screens), (1000, 1));
        assert!(state.is_loading(0));
        assert!(!app.world().get::<Session>(player).unwrap().queued().is_empty());
    }

    fn pending_teleport(app: &mut bevy_app::App, player: Entity) {
        let mut pending = PendingTeleport::default();
        pending.announce(Vec3::new(8.0, 65.62, 8.0), glam::Vec2::ZERO);
        app.world_mut().entity_mut(player).insert(pending);
    }

    #[test]
    fn a_switch_to_another_network_id_supersedes_a_pending_teleport() {
        let (mut app, player) = playing_app();
        pending_teleport(&mut app, player);
        switch(&mut app, player, ALTERNATING);
        let mut pending = app.world_mut().get_mut::<PendingTeleport>(player).unwrap();
        assert!(!pending.is_pending());
        assert_eq!(pending.drain_outgoing().count(), 0);
        assert!(pending.admits(false));
        assert!(!pending.take_resend());
    }

    #[test]
    fn a_switch_that_sends_no_dimension_change_keeps_a_pending_teleport() {
        let (mut app, player) = playing_app();
        pending_teleport(&mut app, player);
        switch(&mut app, player, DimensionId(0));
        assert!(app.world().get::<PendingTeleport>(player).unwrap().is_pending());
    }

    #[test]
    fn a_world_with_several_network_ids_is_entered_under_one_the_client_is_not_in() {
        let (mut app, player) = playing_app();
        app.world_mut().get_mut::<ClientWorldState>(player).unwrap().network_dimension = 1000;
        switch(&mut app, player, ALTERNATING);
        let state = app.world().get::<ClientWorldState>(player).unwrap();
        assert_eq!((state.network_dimension, state.loading_screens), (1001, 1));
    }
}
