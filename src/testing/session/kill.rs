use super::*;
use crate::actor::storage::ActorIdentifier;
use crate::player::health::{DEATH_BODY_TICKS, Dead};
use bevy_ecs::prelude::Entity;

fn summon(client: &mut Client, name: &str, position: &str) {
    client.command(&format!("/summon {name} {position}"));
    client.step(2);
}

fn mob(client: &Client, identifier: &str) -> Option<Entity> {
    let mobs = client
        .app
        .world()
        .iter_entities()
        .filter(|entity| entity.get::<ActorIdentifier>().is_some_and(|own| own.0 == identifier));
    mobs.map(|entity| entity.id()).next()
}

fn is_dead(client: &Client, entity: Entity) -> bool {
    client.app.world().get::<Dead>(entity).is_some()
}

#[test]
fn kill_reaches_the_mobs_a_selector_names_and_nothing_else() {
    let mut client = join(TestApp::new());
    client.command("/gamemode creative");
    summon(&mut client, "zombie", "~4 ~ ~");
    summon(&mut client, "pig", "~-3 ~ ~");
    let (zombie, pig) = (mob(&client, "minecraft:zombie").expect("a zombie"), mob(&client, "minecraft:pig").expect("a pig"));

    client.command("/kill @e[type=zombie]");
    client.step(3);
    assert!(is_dead(&client, zombie));
    assert!(!is_dead(&client, pig) && !is_dead(&client, client.app.session));

    client.step(DEATH_BODY_TICKS as usize + 5);
    assert!(mob(&client, "minecraft:zombie").is_none(), "the body stayed");

    client.command("/kill @e");
    client.step(3);
    assert!(is_dead(&client, pig) && is_dead(&client, client.app.session));
}

#[test]
fn kill_leaves_dropped_items_alone() {
    let mut client = join(TestApp::new());
    summon(&mut client, "pig", "~3 ~ ~");
    client.command("/kill @e[type=pig]");
    client.step(DEATH_BODY_TICKS as usize + 5);
    let item = mob(&client, "minecraft:item").expect("the pig drops something");
    client.command("/kill @e[type=item]");
    client.step(3);
    assert!(client.app.world().get_entity(item).is_ok() && !is_dead(&client, item));
}
