use crate::core::config::ServerConfig;
use crate::network::handler::RawPacketReceived;
use crate::network::handler::play::PlayerConnectionChanged;
use crate::network::session::Session;
use crate::network::session::state::{SessionState, SessionStateChanged};
use crate::player::device::PlayerDevice;
use crate::player::identity::PlayerIdentity;
use crate::player::skin::PlayerAppearance;
use crate::protocol::SupportedVersions;
use bedrock::protocol::v2259::enums::ConnectionFailReason;
use bevy_ecs::message::MessageReader;
use bevy_ecs::prelude::{Commands, Entity, MessageWriter, Query, Res, ResMut};
use chorus_network::login::auth::AuthKeys;
use tracing::{error, info};
use uuid::Uuid;

const LOGGED_IN_ELSEWHERE: &str = "disconnectionScreen.loggedinOtherLocation";
const SERVER_FULL: &str = "disconnectionScreen.serverFull";

/// Whether `uuid` fits under the limit. Their own earlier session doesn't count, since it makes way for the new one; a limit of 0 or less lets nobody in.
fn has_room(max_players: i32, uuid: Uuid, logged_in: &[(Entity, Uuid)], open: impl Fn(Entity) -> bool) -> bool {
    let others = logged_in.iter().filter(|(entity, id)| *id != uuid && open(*entity)).count();
    usize::try_from(max_players).is_ok_and(|limit| others < limit)
}

pub fn handle_login(
    mut reader: MessageReader<RawPacketReceived>,
    mut writer: MessageWriter<SessionStateChanged>,
    mut connection_writer: MessageWriter<PlayerConnectionChanged>,
    mut sessions: Query<(Entity, &mut Session)>,
    server: Res<ServerConfig>,
    supported: Res<SupportedVersions>,
    mut keys: ResMut<AuthKeys>,
    online: Query<(Entity, &PlayerIdentity)>,
    mut commands: Commands,
) {
    let mut attempts = Vec::new();
    for ev in reader.read() {
        let Ok((_, mut session)) = sessions.get_mut(ev.entity) else {
            error!("received RawPacketReceived from entity without a Session!");
            continue;
        };

        if session.get_state() != SessionState::Negotiating || session.is_closed() {
            continue;
        }

        match session.advance_login(ev.packet.clone(), &supported, &mut keys) {
            Ok(progress) => attempts.push((ev.entity, progress)),
            Err(failure) => session.fail_login(failure),
        }
    }
    for (entity, mut session) in &mut sessions {
        if session.is_closed() {
            continue;
        }
        match session.resume_login(&mut keys) {
            Some(Ok(progress)) => attempts.push((entity, progress)),
            Some(Err(failure)) => session.fail_login(failure),
            None => {}
        }
    }

    let mut logged_in: Vec<(Entity, Uuid)> = online.iter().map(|(entity, identity)| (entity, identity.uuid())).collect();
    for (entity, progress) in attempts {
        if progress.settings_accepted {
            connection_writer.write(PlayerConnectionChanged::PreLogin { entity });
        }

        let Some(login) = progress.completed else { continue };
        if !sessions.get(entity).is_ok_and(|(_, session)| !session.is_closed()) {
            continue;
        }

        let identity = login.authentication.identity();
        let player = PlayerIdentity::new(identity.display_name.clone(), identity.xuid.clone(), identity.identity.as_deref());
        let uuid = player.uuid();

        let open = |entity| sessions.get(entity).is_ok_and(|(_, session)| session.is_logged_in());
        if !has_room(server.max_players, uuid, &logged_in, open) {
            info!("{} was turned away, the server is full", identity.display_name);
            if let Ok((_, mut session)) = sessions.get_mut(entity) {
                session.close_as(ConnectionFailReason::ServerFull, Some(SERVER_FULL));
            }
            continue;
        }

        let appearance = PlayerAppearance::from_client_data(&identity.display_name, &login.client_data);
        commands.entity(entity).insert((player, appearance, PlayerDevice::from_client_data(&login.client_data)));
        if let Ok((_, mut session)) = sessions.get_mut(entity) {
            session.set_state(SessionState::Resource, &mut writer);
        }

        let earlier: Vec<Entity> = logged_in.iter().filter(|(other, id)| *id == uuid && *other != entity).map(|(other, _)| *other).collect();
        logged_in.retain(|(_, id)| *id != uuid);
        logged_in.push((entity, uuid));
        for earlier in earlier {
            if let Ok((_, mut earlier)) = sessions.get_mut(earlier) {
                info!("{} logged in again, closing the earlier session", identity.display_name);
                earlier.close(Some(LOGGED_IN_ELSEWHERE));
            }
        }

        connection_writer.write(PlayerConnectionChanged::Login {
            entity,
            name: identity.display_name.clone(),
            xuid: identity.xuid.clone(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_player_limit_counts_other_open_sessions_only() {
        let [anna, bert, carl] = [1, 2, 3].map(Uuid::from_u128);
        let [first, second] = [1, 2].map(|index| Entity::from_raw_u32(index).unwrap());
        let logged_in = [(first, anna), (second, bert)];

        assert!(has_room(3, carl, &logged_in, |_| true));
        assert!(!has_room(2, carl, &logged_in, |_| true));
        assert!(has_room(2, anna, &logged_in, |_| true));
        assert!(has_room(2, carl, &logged_in, |entity| entity != first));
        assert!(has_room(1, carl, &[], |_| true));
        for limit in [0, -1, i32::MIN] {
            assert!(!has_room(limit, carl, &[], |_| true));
        }
    }
}
