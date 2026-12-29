use crate::network::session::Session;
use crate::protocol::BedrockProtocol;
use crate::protocol::PacketReceived;
use bedrock::protocol::v662::packets::ClientCacheMissResponsePacket;
use bedrock::protocol::v662::packets::ClientCacheStatusPacket;
use bedrock::protocol::v662::packets::MissingBlobEntry;
use bedrock::protocol::v1001::packets::ClientCacheBlobStatusPacket;
use bevy_ecs::message::MessageReader;
use bevy_ecs::prelude::{Commands, Component, Query};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tracing::debug;
use xxhash_rust::xxh64::xxh64;

/// Past this many unanswered blobs the session gets plain chunks until the client catches up,
/// so a client that never answers can't make us hold its whole view in memory.
const MAX_PENDING_BLOBS: usize = 16384;

/// Hashes a blob the way vanilla does. The client keeps its cache on disk across servers,
/// so the id has to be the real content hash and not something we made up.
pub fn blob_id(data: &[u8]) -> u64 {
    xxh64(data, 0)
}

/// Blobs a session was told about by id and may still ask for. Only sessions whose client
/// said it supports the cache have this component.
#[derive(Component, Default)]
pub struct ClientBlobCache {
    pending: HashMap<u64, Arc<[u8]>>,
}

impl ClientBlobCache {
    /// Whether another chunk's worth of blobs fits. When it doesn't, send that chunk the old way.
    pub fn has_room(&self, blobs: usize) -> bool {
        self.pending.len() + blobs <= MAX_PENDING_BLOBS
    }

    /// Capacity for a complete response; duplicates and already advertised ids need no new slots.
    pub(super) fn has_room_for(&self, ids: impl Iterator<Item = u64>) -> bool {
        let new_ids: HashSet<_> = ids.filter(|id| !self.pending.contains_key(id)).collect();
        self.has_room(new_ids.len())
    }

    /// Remembers the blobs of one chunk until the client says it has them.
    pub fn track(&mut self, blobs: &[(u64, Arc<[u8]>)]) {
        for (id, data) in blobs {
            self.pending.entry(*id).or_insert_with(|| data.clone());
        }
    }

    // a miss doesn't free the blob, the client can ask for the same one again before it
    // has it, and only its obtained list says it's really done with it
    fn get(&self, id: u64) -> Option<Arc<[u8]>> {
        self.pending.get(&id).cloned()
    }

    fn obtained(&mut self, id: u64) {
        self.pending.remove(&id);
    }
}

/// The client says whether it has a blob cache right after logging in. Chunks only go out
/// by id to sessions that said yes.
pub fn handle_cache_status(mut reader: MessageReader<PacketReceived<ClientCacheStatusPacket>>, mut commands: Commands) {
    for ev in reader.read() {
        let packet = &ev.packet;

        debug!("client blob cache supported: {}", packet.is_cache_supported);
        if packet.is_cache_supported {
            commands.entity(ev.entity).insert(ClientBlobCache::default());
        } else {
            commands.entity(ev.entity).remove::<ClientBlobCache>();
        }
    }
}

/// Answers the client's report of which blobs it already had and which it needs.
pub fn handle_blob_status(mut reader: MessageReader<PacketReceived<ClientCacheBlobStatusPacket>>, mut query: Query<(&mut Session, &mut ClientBlobCache)>) {
    for ev in reader.read() {
        let packet = &ev.packet;
        let Ok((mut session, mut cache)) = query.get_mut(ev.entity) else {
            continue;
        };

        for id in &packet.obtained_blobs {
            cache.obtained(*id);
        }

        // ids we never sent or the client already confirmed are skipped
        let missing_blobs: Vec<MissingBlobEntry> = packet
            .missing_blobs
            .iter()
            .filter_map(|&blob_id| {
                Some(MissingBlobEntry {
                    blob_id,
                    blob_data: cache.get(blob_id)?.to_vec(),
                })
            })
            .collect();

        if !missing_blobs.is_empty() {
            session.send(BedrockProtocol::ClientCacheMissResponsePacket(ClientCacheMissResponsePacket { missing_blobs }.into()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blob(byte: u8) -> (u64, Arc<[u8]>) {
        let data: Arc<[u8]> = Arc::from(vec![byte; 4]);
        (blob_id(&data), data)
    }

    #[test]
    fn missed_blob_stays_until_obtained() {
        let mut cache = ClientBlobCache::default();
        let shared = blob(1);
        cache.track(&[shared.clone(), blob(2)]);
        cache.track(std::slice::from_ref(&shared));

        assert!(cache.get(shared.0).is_some());
        assert!(cache.get(shared.0).is_some());
        cache.obtained(shared.0);
        assert!(cache.get(shared.0).is_none());
        assert_eq!(cache.pending.len(), 1);
    }

    #[test]
    fn room_for_a_response_counts_only_unique_new_ids_and_recovers() {
        let mut cache = ClientBlobCache::default();
        let data: Arc<[u8]> = Arc::from([0u8]);
        let last = (MAX_PENDING_BLOBS - 1) as u64;
        for id in 0..last {
            cache.track(&[(id, data.clone())]);
        }
        assert!(cache.has_room_for([0, last, last].into_iter()));
        assert!(!cache.has_room_for([last, last + 1].into_iter()));
        cache.track(&[(last, data.clone())]);
        assert!(cache.has_room_for([0, last].into_iter()));
        assert!(!cache.has_room_for([last + 1].into_iter()));
        cache.obtained(0);
        assert!(cache.has_room_for([last + 1, last + 1].into_iter()));
        assert!(cache.get(last).is_some(), "releasing another id preserves the previous blob");
    }

    #[test]
    fn room_is_capped() {
        let mut cache = ClientBlobCache::default();
        assert!(cache.has_room(MAX_PENDING_BLOBS));
        cache.track(&[blob(1)]);
        assert!(!cache.has_room(MAX_PENDING_BLOBS));
    }
}
