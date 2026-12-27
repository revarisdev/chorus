use crate::bandwidth::BandwidthTracker;
use crate::login::auth::LoginAuthOIDC;
use crate::protocol::ProtoVersion;
use crate::protocol::routing::packet_router;
use crate::protocol::{BedrockProtocol, SupportedVersions};
use crate::session::state::{SessionState, SessionStateChanged};
use crate::session::{LoginConfig, Session, SessionLatency};
use crate::transport::{DisconnectRequest, SendBatchRequest, SessionId};
use bedrock::network::info::MINECRAFT_EDITION_MOTD;
use bedrock::network::motd::BedrockMOTD;
use bedrock::protocol::v2259::enums::ConnectionFailReason;
use bevy_app::{App, AppExit, Plugin, PostUpdate, PreUpdate};
use bevy_ecs::prelude::*;
use chorus_core::config::{NetworkLimitsConfig, ServerConfig};
use chorus_core::schedule::Receive;
use std::collections::HashMap;
use tracing::{debug, info};

#[derive(Message)]
pub struct RawPacketReceived {
    pub entity: Entity,
    pub packet: BedrockProtocol,
}

#[derive(SystemSet, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NetworkSystems {
    Route,
    Flush,
    /// In `Last` of the update that writes an `AppExit`, after the world is saved: transports deliver what they still hold.
    Drain,
}

const SERVER_CLOSED: &str = "Server closed";

pub struct NetworkPlugin;

impl Plugin for NetworkPlugin {
    fn build(&self, app: &mut App) {
        app.add_plugins(LoginAuthOIDC)
            .init_resource::<BandwidthTracker>()
            .init_resource::<NetworkState>()
            .init_resource::<SupportedVersions>()
            .add_message::<SendBatchRequest>()
            .add_message::<DisconnectRequest>()
            .add_message::<RawPacketReceived>()
            .add_message::<SessionStateChanged>()
            .add_systems(PreUpdate, enforce_timeouts)
            .add_systems(PostUpdate, close_on_exit.before(NetworkSystems::Flush));
    }

    fn finish(&self, app: &mut App) {
        let router = packet_router(app.world_mut());
        app.add_systems(Receive, router.in_set(NetworkSystems::Route));
    }
}

#[derive(Resource, Default)]
pub struct NetworkState {
    sessions: HashMap<SessionId, Entity>,
}

impl NetworkState {
    pub fn entity(&self, id: &SessionId) -> Option<Entity> {
        self.sessions.get(id).copied()
    }

    pub fn forget(&mut self, id: &SessionId) {
        self.sessions.remove(id);
    }

    #[tracing::instrument(name = "network", skip_all)]
    pub fn connect(&mut self, commands: &mut Commands, id: SessionId, options: &dyn Fn(&SessionId) -> LoginConfig, limits: &NetworkLimitsConfig) {
        let entity = commands.spawn_empty().id();
        let session = Session::new(entity, id.clone(), options(&id), limits);

        commands.entity(entity).insert((session, SessionLatency::default()));

        info!(transport = id.transport, key = %id.key, "connection opened");

        self.sessions.insert(id, entity);
    }

    pub fn disconnect(&mut self, commands: &mut Commands, sessions: &mut Query<&mut Session>, id: &SessionId) {
        let Some(entity) = self.sessions.remove(id) else { return };
        info!(transport = id.transport, key = %id.key, "connection closed");
        match sessions.get_mut(entity) {
            Ok(mut session) if session.get_state() == SessionState::Play => session.close(None),
            _ => commands.entity(entity).despawn(),
        }
    }
}

pub fn motd(server: &ServerConfig, guid: u64, port: u16) -> BedrockMOTD {
    BedrockMOTD {
        edition: MINECRAFT_EDITION_MOTD.to_owned(),
        name: server.name.clone(),
        sub_name: server.description.clone(),
        protocol: BedrockProtocol::PROTOCOL_VERSION,
        version: BedrockProtocol::GAME_VERSION.to_string(),
        player_count: 0,
        player_max: server.max_players,
        guid,
        game_mode: "Survival".to_string(),
        nintendo_limited: Some(false),
        port_v4: Some(port),
        port_v6: Some(port),
    }
}

fn enforce_timeouts(mut sessions: Query<&mut Session>) {
    let now = std::time::Instant::now();
    for mut session in &mut sessions {
        if session.is_closed() {
            continue;
        }
        if let Some(expiry) = session.expired(now) {
            debug!(transport = session.id.transport, key = %session.id.key, ?expiry, "closing expired session");
            session.close(Some(expiry.reason()));
        }
    }
}

fn close_on_exit(mut exits: MessageReader<AppExit>, mut sessions: Query<&mut Session>) {
    if exits.read().next().is_none() {
        return;
    }
    for mut session in &mut sessions {
        session.close_as(ConnectionFailReason::Shutdown, Some(SERVER_CLOSED));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::login::login_config;
    use bevy_ecs::system::RunSystemOnce;
    use chorus_core::config::{NetworkConfig, ServerConfig};

    #[test]
    fn a_connect_and_disconnect_in_one_frame_leaves_no_session() {
        let mut world = World::new();
        world.init_resource::<NetworkState>();
        let (server, network) = (ServerConfig::default(), NetworkConfig::default());
        world
            .run_system_once(move |mut state: ResMut<NetworkState>, mut sessions: Query<&mut Session>, mut commands: Commands| {
                let id = SessionId::new("test", "7", false);
                let options = |id: &SessionId| login_config(&server, &network, id);
                state.connect(&mut commands, id.clone(), &options, &network.limits);
                state.disconnect(&mut commands, &mut sessions, &id);
            })
            .unwrap();
        assert_eq!(world.query::<&Session>().iter(&world).count(), 0);
        assert!(state_is_empty(&world));
    }

    #[test]
    fn stopping_the_server_tells_every_session_why() {
        let mut app = App::new();
        app.add_systems(PostUpdate, close_on_exit);
        let (server, network) = (ServerConfig::default(), NetworkConfig::default());
        let session = app.world_mut().spawn_empty().id();
        let id = SessionId::new("test", "7", false);
        let login = login_config(&server, &network, &id);
        app.world_mut().entity_mut(session).insert(Session::new(session, id, login, &network.limits));
        app.update();
        assert!(!app.world().get::<Session>(session).unwrap().is_closed());

        app.world_mut().write_message(AppExit::Success);
        app.update();
        let mut session = app.world_mut().get_mut::<Session>(session).unwrap();
        assert!(session.is_closed());
        let sent = session.take_outgoing();
        assert!(sent.iter().any(|batch| batch.data.windows(SERVER_CLOSED.len()).any(|window| window == SERVER_CLOSED.as_bytes())));
    }

    fn state_is_empty(world: &World) -> bool {
        world.resource::<NetworkState>().sessions.is_empty()
    }
}
