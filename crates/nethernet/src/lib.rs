use bedrock::network::nethernet::IdentityStore;
use bevy_app::{App, AppExit, Last, Plugin, PostUpdate, PreUpdate, Startup};
use bevy_ecs::change_detection::DetectChangesMut;
use bevy_ecs::prelude::*;
use bevy_ecs::system::SystemParam;
use bevy_nethernet::prelude::*;
use chorus_core::config::{AppConfigExt, ConfigSection, LevelConfig, NetworkConfig, ServerConfig};
use chorus_core::schedule::{Budget, Finish, Priority, Scheduler, Wake};
use chorus_network::bandwidth::BandwidthTracker;
use chorus_network::login::login_config;
use chorus_network::protocol::codec::PacketDirection;
use chorus_network::session::{NetworkLoad, Session, SessionLatency};
use chorus_network::transport::{DisconnectRequest, SendBatchRequest, SessionId};
use chorus_network::{NetworkPlugin, NetworkState, NetworkSystems, RawPacketReceived, motd};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};
use tracing::{error, info, warn};

const LAN_DISCOVERY_PORT: u16 = 7551;
const IDENTITY_PATH: &str = "nethernet.pem";
const IDENTITY_RENEWAL: Duration = Duration::from_secs(12 * 60 * 60);
const LAN: &str = "nethernet-lan";
const HTTP: &str = "nethernet-http";
/// How long a closed session stays on the wire, unless its client hangs up first. The transport can't tell what has arrived; this leaves room to send a lost packet again twice.
const LINGER: Duration = Duration::from_secs(4);
/// The same for the sessions of a server that stops: room to send a lost packet again once.
const EXIT_LINGER: Duration = Duration::from_secs(2);
const DRAIN_INTERVAL: Duration = Duration::from_millis(5);

struct NetherNetTask;

pub struct NetherNetPlugin;

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Debug, Default)]
#[serde(rename_all = "lowercase")]
pub enum Signaler {
    #[default]
    Http,
    Lan,
    Both,
}

impl Signaler {
    pub fn lan(self) -> bool {
        matches!(self, Self::Lan | Self::Both)
    }

    pub fn http(self) -> bool {
        matches!(self, Self::Http | Self::Both)
    }
}

#[derive(Resource, Serialize, Deserialize, Clone, Debug, Default)]
#[serde(default, deny_unknown_fields)]
pub struct NetherNetConfig {
    pub signaler: Signaler,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media_port: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_ip: Option<IpAddr>,
}

impl NetherNetConfig {
    fn media(&self, signaling: SocketAddr) -> MediaConfig {
        MediaConfig {
            media_addr: Some(SocketAddr::new(signaling.ip(), self.media_port.unwrap_or(signaling.port()))),
            advertised_ip: self.public_ip,
        }
    }
}

impl ConfigSection for NetherNetConfig {
    const NAME: &'static str = "nethernet";
}

#[derive(Resource)]
struct NetherIdentity(IdentityStore);

/// What the server list shows.
#[derive(Resource)]
struct Listing(ServerData);

/// Sessions the server has closed, and when each leaves the wire.
#[derive(Resource, Default)]
struct Closing(HashMap<SessionId, Instant>);

#[derive(SystemParam)]
struct Servers<'w> {
    lan: Option<ResMut<'w, NetherServer>>,
    http: Option<ResMut<'w, NetherHttpServer>>,
}

impl Servers<'_> {
    fn update(&mut self) {
        if let Some(lan) = &mut self.lan {
            lan.update();
        }
        if let Some(http) = &mut self.http {
            http.update();
        }
    }

    fn next_timeout(&self) -> Option<Duration> {
        let lan = self.lan.as_ref().and_then(|lan| lan.next_timeout());
        let http = self.http.as_ref().and_then(|http| http.next_timeout());
        lan.into_iter().chain(http).min()
    }

    fn send(&mut self, id: &SessionId, data: &[u8]) -> Result<(), String> {
        let session = nether_id(id).ok_or_else(|| "invalid session id".to_owned())?;
        match (id.transport, &mut self.lan, &mut self.http) {
            (LAN, Some(lan), _) => lan.send(&session, data).map_err(|error| error.to_string()),
            (HTTP, _, Some(http)) => http.send(&session, data).map_err(|error| error.to_string()),
            _ => Err("transport unavailable".to_owned()),
        }
    }

    fn disconnect(&mut self, id: &SessionId) {
        let Some(session) = nether_id(id) else { return };
        match (id.transport, &mut self.lan, &mut self.http) {
            (LAN, Some(lan), _) => lan.disconnect(&session),
            (HTTP, _, Some(http)) => http.disconnect(&session),
            _ => {}
        }
    }

    fn set_server_data(&mut self, data: &ServerData) {
        if let Some(lan) = &mut self.lan {
            lan.set_server_data(data.clone());
        }
        if let Some(http) = &mut self.http {
            http.set_server_data(data.clone());
        }
    }

    fn has_sessions(&self) -> bool {
        self.lan.as_ref().is_some_and(|lan| lan.sessions().next().is_some()) || self.http.as_ref().is_some_and(|http| http.sessions().next().is_some())
    }
}

impl Plugin for NetherNetPlugin {
    fn build(&self, app: &mut App) {
        Scheduler::register::<NetherNetTask, _>(app.world_mut(), Priority::Io, pump);

        if !app.is_plugin_added::<NetworkPlugin>() {
            app.add_plugins(NetworkPlugin);
        }

        app.init_config::<NetherNetConfig>()
            .init_resource::<Closing>()
            .add_plugins((NetherServerPlugin, NetherHttpServerPlugin))
            .add_systems(Startup, bind)
            .add_systems(
                PreUpdate,
                (accept, mark_connected, receive, update_latency, wake_pump).chain().after(NetherServerSet).after(NetherHttpServerSet),
            )
            .add_systems(PostUpdate, (send, update_listing.run_if(resource_exists::<Listing>)).after(NetworkSystems::Flush))
            .add_systems(Last, drain.in_set(NetworkSystems::Drain))
            .add_systems(Finish, renew_identity);
    }
}

fn wake_pump(mut scheduler: ResMut<Scheduler>) {
    scheduler.wake::<NetherNetTask>();
}

fn pump(_budget: In<Budget>, mut servers: Servers) -> Wake {
    servers.update();
    servers.next_timeout().map_or(Wake::Done, Wake::after)
}

fn mark_connected(mut sessions: Query<&mut Session, Added<Session>>) {
    for mut session in &mut sessions {
        if matches!(session.id.transport, LAN | HTTP) {
            session.set_network_load(NetworkLoad::Low);
        }
    }
}

fn update_latency(lan: Option<Res<NetherServer>>, http: Option<Res<NetherHttpServer>>, mut sessions: Query<(&Session, &mut SessionLatency)>) {
    for (session, mut latency) in &mut sessions {
        let Some(id) = nether_id(&session.id) else { continue };
        let round_trip = match session.id.transport {
            LAN => lan.as_ref().and_then(|server| server.rtt(&id)),
            HTTP => http.as_ref().and_then(|server| server.rtt(&id)),
            _ => continue,
        };
        latency.set_if_neq(SessionLatency { round_trip });
    }
}

fn session_id(transport: &'static str, id: &NetherSessionId) -> SessionId {
    SessionId::new(transport, format!("{}/{}", id.network_id, id.connection_id), false)
}

fn nether_id(id: &SessionId) -> Option<NetherSessionId> {
    let (network_id, connection_id) = id.key.rsplit_once('/')?;
    Some(NetherSessionId {
        network_id: network_id.to_owned(),
        connection_id: connection_id.parse().ok()?,
    })
}

fn bind_address(network: &NetworkConfig) -> Result<SocketAddr, String> {
    let ip = &network.ip;
    match ip.parse() {
        Ok(IpAddr::V4(address)) => Ok(SocketAddr::from((address, network.port))),
        Ok(IpAddr::V6(_)) => Err(format!("network.ip is \"{ip}\", but only IPv4 addresses are supported")),
        Err(_) => Err(format!("network.ip is \"{ip}\", which is not an IP address")),
    }
}

#[tracing::instrument(name = "network", skip_all)]
fn bind(server: Res<ServerConfig>, network: Res<NetworkConfig>, level: Res<LevelConfig>, nethernet: Res<NetherNetConfig>, mut commands: Commands, mut exits: MessageWriter<AppExit>) {
    if let Err(error) = bind_address(&network).and_then(|address| listen(address, &server, &level, &nethernet, &mut commands)) {
        error!("cannot start the server: {error}");
        exits.write(AppExit::error());
    }
}

fn listen(bind_addr: SocketAddr, server: &ServerConfig, level: &LevelConfig, nethernet: &NetherNetConfig, commands: &mut Commands) -> Result<(), String> {
    let network_id = rand::random::<u64>();

    let mut data = ServerData::from(&motd(server, network_id, bind_addr.port()));
    data.level_name = level.name.clone();

    let signaler = nethernet.signaler;
    if signaler.lan() {
        let lan_addr = SocketAddr::new(bind_addr.ip(), LAN_DISCOVERY_PORT);
        let mut lan = NetherServer::new(network_id, lan_addr, |_| {}).map_err(|error| format!("cannot listen on {lan_addr} (UDP): {error}"))?;
        lan.set_server_data(data.clone());
        info!("listening for nethernet lan connections on {lan_addr}");
        commands.insert_resource(lan);
    }
    if signaler.http() {
        let media = nethernet.media(bind_addr);
        let ports = media
            .media_addr
            .filter(|media| *media != bind_addr)
            .map_or("TCP and UDP".to_owned(), |media| format!("TCP, and UDP on {media}"));
        let mut http = NetherHttpServer::bind_with(bind_addr, media, |_| {}).map_err(|error| format!("cannot listen on {bind_addr} ({ports}): {error}"))?;
        http.set_server_data(data.clone());
        let store = IdentityStore::load_or_generate(IDENTITY_PATH).map_err(|error| format!("cannot prepare {IDENTITY_PATH}: {error}"))?;
        http.set_identity(store.identity().map_err(|error| format!("cannot use {IDENTITY_PATH}: {error}"))?);
        commands.insert_resource(NetherIdentity(store));
        info!("listening for nethernet http signaling on {bind_addr}");
        if let Ok(media_addr) = http.media_addr() {
            match nethernet.public_ip {
                Some(public_ip) => info!("nethernet media on udp {media_addr}, advertised as {public_ip}"),
                None => info!("nethernet media on udp {media_addr}"),
            }
        }
        commands.insert_resource(http);
    }
    commands.insert_resource(Listing(data));
    Ok(())
}

fn update_listing(sessions: Query<&Session>, mut listing: ResMut<Listing>, mut servers: Servers) {
    let players = sessions.iter().filter(|session| session.is_logged_in()).count() as i32;
    if listing.0.player_count != players {
        listing.0.player_count = players;
        servers.set_server_data(&listing.0);
    }
}

#[derive(SystemParam)]
struct Accept<'w, 's> {
    server: Res<'w, ServerConfig>,
    network: Res<'w, NetworkConfig>,
    state: ResMut<'w, NetworkState>,
    closing: ResMut<'w, Closing>,
    commands: Commands<'w, 's>,
    sessions: Query<'w, 's, &'static mut Session>,
}

fn accept(mut lan_events: MessageReader<NetherServerEvent>, mut http_events: MessageReader<NetherHttpServerEvent>, accept: Accept) {
    let Accept {
        server,
        network,
        mut state,
        mut closing,
        mut commands,
        mut sessions,
    } = accept;
    let options = |id: &SessionId| login_config(&server, &network, id);

    let lan_events = lan_events.read().map(|event| match event {
        NetherServerEvent::SessionConnected(id) => (session_id(LAN, id), true),
        NetherServerEvent::SessionDisconnected(id) => (session_id(LAN, id), false),
    });
    let http_events = http_events.read().map(|event| match event {
        NetherHttpServerEvent::SessionConnected(id) => (session_id(HTTP, id), true),
        NetherHttpServerEvent::SessionDisconnected(id) => (session_id(HTTP, id), false),
    });
    for (id, connected) in lan_events.chain(http_events) {
        closing.0.remove(&id);
        if connected {
            state.connect(&mut commands, id, &options, &network.limits);
        } else {
            state.disconnect(&mut commands, &mut sessions, &id);
        }
    }
}

fn receive(
    lan: Option<ResMut<NetherServer>>,
    http: Option<ResMut<NetherHttpServer>>,
    network: Res<NetworkConfig>,
    state: Res<NetworkState>,
    bandwidth: Res<BandwidthTracker>,
    mut sessions: Query<&mut Session>,
    mut packets: MessageWriter<RawPacketReceived>,
) {
    let mut received: Vec<(SessionId, Box<[u8]>)> = Vec::new();
    if let Some(mut lan) = lan {
        while let Some((id, data)) = lan.recv() {
            received.push((session_id(LAN, &id), data));
        }
    }
    if let Some(mut http) = http {
        while let Some((id, data)) = http.recv() {
            received.push((session_id(HTTP, &id), data));
        }
    }

    let max_batch_size = network.max_batch_size;
    let now = std::time::Instant::now();
    for (id, data) in received {
        bandwidth.counters().add_received(data.len() as u64);

        let Some(entity) = state.entity(&id) else { continue };
        let Ok(mut session) = sessions.get_mut(entity) else { continue };

        for packet in session.receive(data.into_vec(), max_batch_size, now) {
            if packet.as_ref().meta().direction == Some(PacketDirection::ServerToClient) {
                continue;
            }
            packets.write(RawPacketReceived { entity, packet });
        }
    }
}

/// A reliable submission can fail after writing some of its segments. Do not retry that
/// batch or submit later batches on the same stream. Other transports and sessions are unaffected.
fn submit_batches<'a>(batches: impl IntoIterator<Item = &'a SendBatchRequest>, mut submit: impl FnMut(&SessionId, &[u8]) -> Result<(), String>) -> HashMap<SessionId, String> {
    let mut rejected = HashMap::new();
    for message in batches {
        if !matches!(message.id.transport, LAN | HTTP) || rejected.contains_key(&message.id) {
            continue;
        }
        if let Err(reason) = submit(&message.id, &message.batch.data) {
            rejected.insert(message.id.clone(), reason);
        }
    }
    rejected
}

fn send(
    mut servers: Servers,
    mut closing: ResMut<Closing>,
    mut batches: MessageReader<SendBatchRequest>,
    mut disconnects: MessageReader<DisconnectRequest>,
    mut exits: MessageReader<AppExit>,
    mut state: ResMut<NetworkState>,
    mut commands: Commands,
    mut sessions: Query<&mut Session>,
) {
    let rejected = submit_batches(batches.read(), |id, data| servers.send(id, data));
    for (id, reason) in &rejected {
        warn!(transport = id.transport, key = %id.key, error = %reason, "reliable submission rejected; closing session");
        servers.disconnect(id);
        closing.0.remove(id);
        // The transport may already have gone away and so emit no new event. Use the existing
        // ECS disconnect path: playing sessions close and follow the normal quit/save lifecycle.
        state.disconnect(&mut commands, &mut sessions, id);
    }

    let now = Instant::now();
    for message in disconnects.read() {
        if matches!(message.id.transport, LAN | HTTP) && !rejected.contains_key(&message.id) {
            closing.0.entry(message.id.clone()).or_insert(now + LINGER);
        }
    }
    closing.0.retain(|id, close_at| {
        let open = now < *close_at;
        if !open {
            servers.disconnect(id);
        }
        open
    });

    if exits.read().next().is_some() {
        servers.update();
    }
}

fn drain(mut exits: MessageReader<AppExit>, mut servers: Servers) {
    if exits.read().next().is_none() {
        return;
    }
    let deadline = Instant::now() + EXIT_LINGER;
    servers.update();
    while servers.has_sessions() && Instant::now() < deadline {
        std::thread::sleep(DRAIN_INTERVAL);
        servers.update();
    }
}

fn renew_identity(identity: Option<ResMut<NetherIdentity>>, http: Option<ResMut<NetherHttpServer>>) {
    let (Some(mut identity), Some(mut http)) = (identity, http) else { return };
    match identity.0.renew(IDENTITY_RENEWAL) {
        Some(Ok(renewed)) => http.set_identity(renewed),
        Some(Err(error)) => {
            let _tag = tracing::info_span!("network").entered();
            error!("failed to renew nethernet identity: {error}");
        }
        None => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chorus_core::config::Config;
    use std::net::Ipv4Addr;

    #[test]
    fn the_signaler_defaults_to_http_and_is_read_from_the_plugin_section() {
        assert_eq!(NetherNetConfig::default().signaler, Signaler::Http);
        let config = Config::from_table(
            toml::from_str(
                "[nethernet]
signaler = \"lan\"",
            )
            .unwrap(),
        );
        let section = config.get::<NetherNetConfig>();

        assert!(section.signaler.lan() && !section.signaler.http());
    }

    #[test]
    fn media_shares_the_signaling_port_unless_configured() {
        let signaling = SocketAddr::from((Ipv4Addr::UNSPECIFIED, 19132));
        let media = NetherNetConfig::default().media(signaling);

        assert_eq!(media.media_addr, Some(signaling));
        assert_eq!(media.advertised_ip, None);
    }

    #[test]
    fn the_media_port_and_public_ip_are_read_from_the_plugin_section() {
        let config = Config::from_table(
            toml::from_str(
                "[nethernet]
media_port = 19133
public_ip = \"203.0.113.7\"",
            )
            .unwrap(),
        );
        let media = config.get::<NetherNetConfig>().media(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 19132)));

        assert_eq!(media.media_addr, Some(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 19133))));
        assert_eq!(media.advertised_ip, Some(IpAddr::from([203, 0, 113, 7])));
    }

    #[test]
    fn a_section_without_the_media_keys_still_loads() {
        let config = Config::from_table(
            toml::from_str(
                "[nethernet]
signaler = \"both\"",
            )
            .unwrap(),
        );
        let section = config.get::<NetherNetConfig>();

        assert_eq!((section.media_port, section.public_ip), (None, None));
        assert_eq!(
            toml::to_string(&section).unwrap(),
            "signaler = \"both\"
"
        );
    }

    fn exit_of_a_start_on(ip: &str, port: u16) -> Vec<AppExit> {
        let mut app = App::new();
        app.insert_resource(NetworkConfig {
            ip: ip.to_owned(),
            port,
            ..NetworkConfig::default()
        })
        .init_resource::<ServerConfig>()
        .init_resource::<LevelConfig>()
        .init_resource::<NetherNetConfig>()
        .add_systems(Startup, bind);
        app.update();
        assert!(!app.world().contains_resource::<NetherHttpServer>());
        app.world_mut().resource_mut::<Messages<AppExit>>().drain().collect()
    }

    #[test]
    fn a_server_whose_port_is_taken_exits_with_an_error() {
        let tcp = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        assert_eq!(exit_of_a_start_on("127.0.0.1", tcp.local_addr().unwrap().port()), [AppExit::error()]);
        let udp = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        assert_eq!(exit_of_a_start_on("127.0.0.1", udp.local_addr().unwrap().port()), [AppExit::error()]);
    }

    #[test]
    fn a_server_whose_address_cannot_be_used_exits_with_an_error() {
        for ip in ["0.0.0.0.1", "localhost", "", "::1", "192.0.2.1"] {
            assert_eq!(exit_of_a_start_on(ip, 0), [AppExit::error()], "{ip}");
        }
    }

    use chorus_network::session::Batch;

    const REASON: &[u8] = b"the reason";
    const NETWORK_ID: u64 = 1234;

    enum Client {
        Lan(Box<NetherClient>),
        Http(Box<NetherHttpClient>),
    }

    impl Client {
        fn update(&mut self) {
            match self {
                Self::Lan(client) => client.update(),
                Self::Http(client) => client.update(),
            }
        }

        fn recv(&mut self) -> Option<Box<[u8]>> {
            self.update();
            match self {
                Self::Lan(client) => client.recv(),
                Self::Http(client) => client.recv(),
            }
        }
    }

    fn until<T>(mut step: impl FnMut() -> Option<T>) -> T {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(value) = step() {
                return value;
            }
            assert!(Instant::now() < deadline, "timed out");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn servers(app: &mut App, work: impl FnOnce(&mut Servers) -> bool) -> bool {
        let mut state = bevy_ecs::system::SystemState::<Servers>::new(app.world_mut());
        work(&mut state.get_mut(app.world_mut()).unwrap())
    }

    fn app() -> App {
        let mut app = App::new();
        app.init_resource::<Closing>()
            .init_resource::<NetworkState>()
            .add_message::<SendBatchRequest>()
            .add_message::<DisconnectRequest>()
            .add_systems(PostUpdate, send)
            .add_systems(Last, drain);
        app
    }

    fn connected(app: &mut App, mut client: Client) -> (Client, SessionId) {
        until(|| {
            client.update();
            servers(app, |servers| {
                servers.update();
                servers.has_sessions()
            })
            .then_some(())
        });
        let world = app.world();
        let lan = world.get_resource::<NetherServer>().and_then(|lan| lan.sessions().next()).map(|id| session_id(LAN, id));
        let http = world.get_resource::<NetherHttpServer>().and_then(|http| http.sessions().next()).map(|id| session_id(HTTP, id));
        (client, lan.or(http).unwrap())
    }

    fn over_http() -> (App, Client, SessionId) {
        let mut app = app();
        let mut server = NetherHttpServer::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), |config| config.token_trust = None).unwrap();
        server.allow_unsigned_answers(true);
        let mut client = NetherHttpClient::new();
        client.connect("5678".to_owned(), format!("http://{}", server.local_addr().unwrap())).unwrap();
        app.insert_resource(server);
        let (client, id) = connected(&mut app, Client::Http(Box::new(client)));
        (app, client, id)
    }

    fn over_lan() -> (App, Client, SessionId) {
        let mut app = app();
        let mut server = NetherServer::new(NETWORK_ID, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), |_| {}).unwrap();
        server.set_server_data(ServerData::new("server".into(), "world".into()));
        let address = server.local_addr().unwrap();
        let mut client = NetherClient::new(5678, |config| {
            config.broadcast_address = Some(address);
            config.broadcast_interval = Duration::from_millis(20);
        })
        .unwrap();
        until(|| {
            server.update();
            client.update();
            client.discovered().contains_key(&NETWORK_ID).then_some(())
        });
        client.connect(NETWORK_ID).unwrap();
        app.insert_resource(server);
        let (client, id) = connected(&mut app, Client::Lan(Box::new(client)));
        (app, client, id)
    }

    #[test]
    fn the_server_list_counts_the_players_who_are_on() {
        use chorus_network::session::state::{SessionState, SessionStateChanged};

        let mut app = app();
        let server = NetherHttpServer::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), |_| {}).unwrap();
        let url = format!("http://{}", server.local_addr().unwrap());
        app.insert_resource(server)
            .insert_resource(Listing(ServerData::new("server".into(), "world".into())))
            .add_message::<SessionStateChanged>()
            .add_systems(PostUpdate, update_listing);
        let listed = |app: &mut App| {
            app.update();
            let mut client = NetherHttpClient::new();
            client.query_server_data(&url).unwrap();
            until(|| {
                app.world_mut().resource_mut::<NetherHttpServer>().update();
                client.update();
                match client.next_event()? {
                    NetherHttpClientEvent::ServerData(data) => Some(data.player_count),
                    other => panic!("{other:?}"),
                }
            })
        };
        let open = |app: &mut App, key: &str| {
            let (id, network) = (SessionId::new(HTTP, key, false), NetworkConfig::default());
            let entity = app.world_mut().spawn_empty().id();
            let session = Session::new(entity, id.clone(), login_config(&ServerConfig::default(), &network, &id), &network.limits);
            app.world_mut().entity_mut(entity).insert(session);
            entity
        };
        assert_eq!(listed(&mut app), 0);

        let (first, _) = (open(&mut app, "1/1"), open(&mut app, "2/2"));
        assert_eq!(listed(&mut app), 0);

        app.add_systems(PreUpdate, move |mut sessions: Query<&mut Session>, mut changes: MessageWriter<SessionStateChanged>| {
            sessions.get_mut(first).unwrap().set_state(SessionState::Resource, &mut changes);
        });
        assert_eq!(listed(&mut app), 1);

        app.world_mut().get_mut::<Session>(first).unwrap().close(None);
        assert_eq!(listed(&mut app), 0);
    }

    #[test]
    fn a_rejection_stops_only_the_affected_ordered_stream() {
        let failed = SessionId::new(LAN, "1/1", false);
        let live = SessionId::new(HTTP, "2/2", false);
        let unrelated = SessionId::new("another-transport", "3/3", false);
        let messages: Vec<_> = [(&failed, 1), (&live, 2), (&failed, 3), (&unrelated, 4), (&live, 5)]
            .into_iter()
            .map(|(id, byte)| SendBatchRequest { id: id.clone(), batch: Batch { data: vec![byte], immediate: false } })
            .collect();
        let mut attempted = Vec::new();
        let rejected = submit_batches(&messages, |id, data| {
            attempted.push((id.clone(), data[0]));
            if id == &failed { Err("session closed".to_owned()) } else { Ok(()) }
        });
        assert_eq!(attempted, [(failed.clone(), 1), (live.clone(), 2), (live, 5)]);
        assert_eq!(rejected, HashMap::from([(failed, "session closed".to_owned())]));
    }

    #[test]
    fn a_gone_transport_closes_the_play_session_without_despawning_it() {
        use bevy_ecs::system::RunSystemOnce;
        use chorus_network::session::state::{SessionState, SessionStateChanged};

        let mut app = app();
        app.add_message::<SessionStateChanged>();
        let target = SessionId::new(LAN, "1/1", false);
        let other = SessionId::new(HTTP, "2/2", false);
        let ids = [target.clone(), other.clone()];
        app.world_mut()
            .run_system_once(move |mut state: ResMut<NetworkState>, mut commands: Commands| {
                let network = NetworkConfig::default();
                let server = ServerConfig::default();
                for id in &ids {
                    state.connect(&mut commands, id.clone(), &|id| login_config(&server, &network, id), &network.limits);
                }
            })
            .unwrap();
        let target_entity = app.world().resource::<NetworkState>().entity(&target).unwrap();
        let other_entity = app.world().resource::<NetworkState>().entity(&other).unwrap();
        app.world_mut()
            .run_system_once(move |mut sessions: Query<&mut Session>, mut changes: MessageWriter<SessionStateChanged>| {
                sessions.get_mut(target_entity).unwrap().set_state(SessionState::Play, &mut changes);
                sessions.get_mut(other_entity).unwrap().set_state(SessionState::Play, &mut changes);
            })
            .unwrap();

        send_reason(&mut app, &target);
        app.update();
        assert!(app.world().get::<Session>(target_entity).unwrap().is_closed(), "closed session must be available for quit/save");
        assert!(!app.world().get::<Session>(other_entity).unwrap().is_closed());
        assert_eq!(app.world().resource::<NetworkState>().entity(&target), None);
        assert_eq!(app.world().resource::<NetworkState>().entity(&other), Some(other_entity));
        assert!(app.world().resource::<Closing>().0.is_empty());
    }

    fn send_reason(app: &mut App, id: &SessionId) {
        let batch = Batch {
            data: REASON.to_vec(),
            immediate: true,
        };
        app.world_mut().write_message(SendBatchRequest { id: id.clone(), batch });
    }

    fn assert_a_closed_session_gets_its_last_packets((mut app, mut client, id): (App, Client, SessionId)) {
        send_reason(&mut app, &id);
        app.world_mut().write_message(DisconnectRequest { id: id.clone() });
        app.update();
        let received = until(|| {
            servers(&mut app, |servers| {
                servers.update();
                true
            });
            client.recv()
        });
        assert_eq!(&*received, REASON);

        let close_at = app.world().resource::<Closing>().0[&id];
        assert!(close_at <= Instant::now() + LINGER);
        app.world_mut().resource_mut::<Closing>().0.insert(id, Instant::now());
        app.update();
        assert!(!servers(&mut app, |servers| servers.has_sessions()));
        assert!(app.world().resource::<Closing>().0.is_empty());
    }

    #[test]
    fn a_closed_http_session_gets_its_last_packets_and_then_leaves() {
        assert_a_closed_session_gets_its_last_packets(over_http());
    }

    #[test]
    fn a_closed_lan_session_gets_its_last_packets_and_then_leaves() {
        assert_a_closed_session_gets_its_last_packets(over_lan());
    }

    fn assert_a_stopping_server_sends_its_last_packets((mut app, mut client, id): (App, Client, SessionId)) {
        send_reason(&mut app, &id);
        app.world_mut().write_message(AppExit::Success);
        let started = Instant::now();
        app.update();
        assert!(started.elapsed() < EXIT_LINGER + Duration::from_secs(2));
        assert_eq!(&*until(|| client.recv()), REASON);
    }

    #[test]
    fn a_stopping_server_sends_its_last_packets_to_a_silent_client() {
        assert_a_stopping_server_sends_its_last_packets(over_http());
        assert_a_stopping_server_sends_its_last_packets(over_lan());
    }
}
