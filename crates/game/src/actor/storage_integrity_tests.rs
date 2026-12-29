// Regression fixtures ported from REVARIS’s 57c8792 comparison; exercise the
// public save/load boundary against disposable worlds, never a running server.
fn stored_tag(identifier: &str, unique_id: i64) -> nbtx::Value {
    stored_tag_at(identifier, unique_id, FIRST)
}

fn stored_tag_at(identifier: &str, unique_id: i64, x: f32) -> nbtx::Value {
    let mut tag = crate::actor::kind::base_tag("test:mob", &ActorId { unique_id, runtime_id: 0 }, &Transform::at(Vec3::new(x, 64.0, -3.25)), true, 0.0);
    tag.insert("identifier".into(), nbtx::Value::String(identifier.into()));
    tag.insert("CustomName".into(), nbtx::Value::String("Bessie".into()));
    nbtx::Value::Compound(tag)
}

fn store(world: &World, x: i32, actors: &[(i64, nbtx::Value)]) {
    let mut batch = ActorBatch::default();
    for (id, nbt) in actors {
        batch.put_actor(*id, nbt).unwrap();
    }
    batch.put_chunk(DimensionType::Overworld, x, -1, &actors.iter().map(|(id, _)| *id).collect::<Vec<_>>());
    default_storage(world).unwrap().write_actors(batch).unwrap();
}

fn tags(world: &mut World, x: i32) -> Vec<nbtx::Value> {
    levels::default_storage_mut(world).unwrap().load_entities(DimensionType::Overworld, x, -1).unwrap()
}

#[test]
fn cmp_0d94c360_an_actor_listed_by_two_chunks_is_loaded_once() {
    let (mut world, directory) = world_with_level("0d94c");
    for x in [1, 2] {
        store(&world, x, &[(7, stored_tag("test:mob", 7))]);
    }
    load(&mut world, 2, -1);
    finish_loading(&mut world);
    assert_eq!(live(&mut world), 1, "copies of one mob");
    save_all_actors(&mut world);
    assert_eq!((stored(&mut world, 1), stored(&mut world, 2)), (vec![7], vec![]));
    finish(world, directory);
}

#[test]
fn cmp_3d275b43_an_actor_stored_under_another_id_is_not_stored_twice() {
    let (mut world, directory) = world_with_level("3d27b");
    store(&world, 1, &[(5, stored_tag("test:mob", 7))]);
    finish_loading(&mut world);
    assert_eq!(world.query::<&ActorId>().single(&world).unwrap().unique_id, 7);
    save_all_actors(&mut world);
    assert_eq!(tags(&mut world, 1).len(), 1);
    let mob = world.query_filtered::<Entity, With<ActorId>>().single(&world).unwrap();
    world.despawn(mob);
    save_all_actors(&mut world);
    assert!(tags(&mut world, 1).is_empty());
    finish(world, directory);
}

#[test]
fn cmp_new_a_blocking_save_right_after_a_chunk_arrived_keeps_a_new_mob() {
    let (mut world, directory) = world_with_level("arrived");
    store(&world, 1, &[(5, stored_tag("test:mob", 5))]);
    mob_at(&mut world, 7, FIRST);
    assert!(overworld(&mut world).has_available(), "the chunk is not queued yet");
    finish_actor_loads(&mut world);
    save_all_actors(&mut world);
    assert_eq!(stored(&mut world, 1), [5, 7]);
    finish(world, directory);
}

#[test]
fn cmp_0f57a483_a_save_before_the_stored_actors_of_a_chunk_are_requested_keeps_them() {
    let (mut world, directory) = world_with_level("0f57a");
    store(&world, 1, &[(5, stored_tag("test:mob", 5))]);
    mob_at(&mut world, 7, FIRST);
    save_all_actors(&mut world);
    assert_eq!(stored(&mut world, 1), [5]);
    overworld(&mut world).take_available();
    world.init_resource::<ActorLoading>();
    world.resource_mut::<ActorLoading>().push(ChunkAddress { dimension: DimensionId(0), x: 1, z: -1 });
    save_all_actors(&mut world);
    assert_eq!(stored(&mut world, 1), [5]);
    finish_actor_loads(&mut world);
    save_all_actors(&mut world);
    assert_eq!(stored(&mut world, 1), [5, 7]);
    finish(world, directory);
}

#[test]
fn cmp_81d1c077_an_actor_keeps_the_tags_its_kind_does_not_save() {
    let (mut world, directory) = world_with_level("81d1");
    store(&world, 1, &[(7, stored_tag("test:mob", 7))]);
    assert!(tags(&mut world, 1)[0].as_compound().unwrap().contains_key("CustomName".as_bytes()), "stored before");
    finish_loading(&mut world);
    let mob = world.query_filtered::<Entity, With<ActorId>>().single(&world).unwrap();
    world.get_mut::<Transform>(mob).unwrap().position.x = 21.5;
    unload(&mut world, 1);
    let saved = tags(&mut world, 1);
    let saved = saved[0].as_compound().unwrap();
    assert_eq!(saved.get("Pos".as_bytes()), Some(&nbtx::Value::List(nbtx::ValueList::Float(vec![21.5, 64.0, -3.25]))));
    assert_eq!(saved.get("CustomName".as_bytes()), Some(&nbtx::Value::String("Bessie".into())));
    finish(world, directory);
}

fn panicking_save(name: &str, broken: &'static std::sync::atomic::AtomicBool, save: SaveActor) -> (World, PathBuf) {
    let (mut world, directory) = world_with_level(name);
    world.resource_mut::<ActorRegistry>().register(MOB.storage(save, crate::actor::kind::load_actor));
    store(&world, 1, &[(5, stored_tag("test:cow", 5))]);
    finish_loading(&mut world);
    mob_at(&mut world, 7, FIRST);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| save_all_actors(&mut world)));
    assert!(outcome.is_err() && !broken.load(std::sync::atomic::Ordering::SeqCst));
    save_all_actors(&mut world);
    (world, directory)
}

#[test]
fn cmp_e4440b22_a_save_after_a_panic_while_saving_also_writes_the_live_actor() {
    static BROKEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);
    let save: SaveActor = |world, entity| {
        assert!(!BROKEN.swap(false, std::sync::atomic::Ordering::SeqCst), "broken actor");
        crate::actor::kind::save_actor(world, entity)
    };
    let (mut world, directory) = panicking_save("e444b", &BROKEN, save);
    assert_eq!(stored(&mut world, 1), [5, 7]);
    finish(world, directory);
}

#[test]
fn cmp_3d275b43_actors_of_unknown_kinds_stay_stored_as_they_are() {
    let (mut world, directory) = world_with_level("3d27a");
    let cow = stored_tag("test:cow", 5);
    store(&world, 1, &[(5, cow.clone()), (7, stored_tag("test:mob", 7))]);
    finish_loading(&mut world);
    let mob = world.query_filtered::<Entity, With<ActorId>>().single(&world).unwrap();
    save_all_actors(&mut world);
    assert_eq!(stored(&mut world, 1), [5, 7]);
    world.despawn(mob);
    save_all_actors(&mut world);
    assert_eq!(tags(&mut world, 1), std::slice::from_ref(&cow));
    unload(&mut world, 1);
    save_all_actors(&mut world);
    assert_eq!(tags(&mut world, 1), [cow]);
    finish(world, directory);
}

#[test]
fn redteam_2_a_mob_of_the_last_tick_in_a_chunk_whose_actors_are_still_queued_is_saved_at_the_stop() {
    let (mut world, directory) = world_with_level("stop_queue");
    finish_loading(&mut world);
    for x in 2..2 + 2 * ACTOR_LOADS_PER_TICK as i32 {
        load(&mut world, x, -1);
    }
    run_systems(&mut world);
    let last = 1 + 2 * ACTOR_LOADS_PER_TICK as i32;
    assert!(world.resource::<ActorLoading>().queued.contains(&ChunkAddress { dimension: DimensionId(0), x: last, z: -1 }));
    mob_at(&mut world, 7, last as f32 * 16.0 + 4.5);
    finish_actor_loads(&mut world);
    save_all_actors(&mut world);
    assert_eq!(stored(&mut world, last), [7]);
    finish(world, directory);
}

#[test]
fn redteam_3a_a_mob_on_two_lists_of_an_old_world_is_loaded_once() {
    let (mut world, directory) = world_with_level("old_two_lists");
    finish_loading(&mut world);
    mob_at(&mut world, 7, SECOND - 16.0);
    save_all_actors(&mut world);
    unload(&mut world, 1);
    let mut batch = ActorBatch::default();
    batch.put_chunk(DimensionType::Overworld, 2, -1, &[7]);
    default_storage(&world).unwrap().write_actors(batch).unwrap();
    assert_eq!((stored(&mut world, 1), stored(&mut world, 2)), (vec![7], vec![7]));
    load_with_actors(&mut world, 1);
    load_with_actors(&mut world, 2);
    let live = live(&mut world);
    for _ in 0..3 {
        run_systems(&mut world);
    }
    save_all_actors(&mut world);
    assert_eq!((live, stored(&mut world, 1).len() + stored(&mut world, 2).len()), (1, 1), "(entities, times stored after a save)");
    finish(world, directory);
}

#[test]
fn redteam_3b_a_mob_twice_on_one_list_of_an_old_world_is_loaded_once() {
    let (mut world, directory) = world_with_level("old_one_list");
    finish_loading(&mut world);
    mob_at(&mut world, 7, FIRST);
    save_all_actors(&mut world);
    unload(&mut world, 1);
    let mut batch = ActorBatch::default();
    batch.put_chunk(DimensionType::Overworld, 1, -1, &[7, 7]);
    default_storage(&world).unwrap().write_actors(batch).unwrap();
    load_with_actors(&mut world, 1);
    save_all_actors(&mut world);
    assert_eq!((live(&mut world), stored(&mut world, 1)), (1, vec![7]));
    finish(world, directory);
}

#[test]
fn redteam_5_new_mobs_are_saved_after_one_failed_read_of_their_chunks_list() {
    let (mut world, directory) = world_with_level("failed_read");
    finish_loading(&mut world);
    mob_at(&mut world, 7, FIRST);
    save_all_actors(&mut world);
    unload(&mut world, 1);
    load(&mut world, 1, -1);
    let failed = chorus_level::storage::StorageError::Database("one failed read".into());
    let chunk = ChunkAddress { dimension: DimensionId(0), x: 1, z: -1 };
    list_actors(&mut world);
    overworld(&mut world).take_available();
    world.resource_mut::<ActorLoading>().requested.insert(chunk);
    world.resource::<ActorLoading>().sink.send((DimensionType::Overworld, 1, -1, Err(failed))).unwrap();
    run_systems(&mut world);
    mob_at(&mut world, 8, FIRST);
    for _ in 0..3 {
        finish_loading(&mut world);
        save_all_actors(&mut world);
    }
    finish_actor_loads(&mut world);
    save_all_actors(&mut world);
    assert_eq!(stored(&mut world, 1), [7, 8]);
    finish(world, directory);
}

#[test]
fn redteam_6_merged_items_are_not_doubled_by_a_crash() {
    use crate::actor::item::ITEM_KIND;
    use crate::item::item_entity::ItemEntity;
    use crate::item::item_stack::ItemStack;
    use crate::registry::item_registry::ItemRegistry;
    let (mut world, directory) = world_with_level("merge_crash");
    world.resource_mut::<ActorRegistry>().register(ITEM_KIND);
    load_with_actors(&mut world, 2);
    load_with_actors(&mut world, 3);
    world.run_system_once(ItemRegistry::init).unwrap();
    let diamond = world.resource::<ItemRegistry>().get("minecraft:diamond").unwrap();
    let stack = |count: u16| ItemStack {
        id: diamond,
        count,
        meta: 0,
        block_runtime_id: 0,
        data: None,
    };
    let item = |world: &mut World, id: i64, count: u16| {
        let context = SpawnContext {
            actor: ActorId { unique_id: id, runtime_id: id as u64 },
            position: Vec3::new(FIRST, 64.0, -3.25),
            rotation: Vec2::ZERO,
            velocity: Vec3::ZERO,
            dimension: DimensionId(0),
        };
        let entity = ITEM_KIND.spawn_in_world(world, context);
        world.entity_mut(entity).insert(ItemEntity::restore(stack(count), 0, 0));
        entity
    };
    let (kept, merged) = (item(&mut world, 7, 32), item(&mut world, 8, 32));
    let walker = mob_at(&mut world, 9, FIRST);
    run_systems(&mut world);
    save_all_actors(&mut world);

    world.entity_mut(kept).insert(ItemEntity::restore(stack(64), 0, 0));
    world.despawn(merged);
    walk(&mut world, walker, SECOND);
    unload(&mut world, 3);

    let on_disk = levels::default_storage_mut(&mut world).unwrap().load_entities(DimensionType::Overworld, 1, -1).unwrap();
    let count: i32 = on_disk
        .iter()
        .filter_map(|nbt| nbt.as_compound()?.get("Item".as_bytes())?.as_compound()?.get("Count".as_bytes()).cloned())
        .map(|count| match count {
            nbtx::Value::Byte(count) => i32::from(count),
            other => panic!("no count: {other:?}"),
        })
        .sum();
    assert_eq!(count, 64, "diamonds on disk if the server is killed now");
    finish(world, directory);
}

#[test]
fn imported_fields_keep_nested_values_without_overwriting_authoritative_or_transient_data() {
    let mut tag = nbtx::Compound::new();
    tag.insert("Fire".into(), nbtx::Value::Short(80));
    tag.insert("Pos".into(), nbtx::Value::Long(1));
    let mut plugin = nbtx::Compound::new();
    plugin.insert("visits".into(), nbtx::Value::Long(17));
    tag.insert("plugin:state".into(), nbtx::Value::Compound(plugin.clone()));
    let mut output = nbtx::Compound::new();
    output.insert("Pos".into(), nbtx::Value::Long(2));
    let mut output = nbtx::Value::Compound(output);
    let imported = ImportedActor::new(5, nbtx::Value::Compound(tag), Some(output.clone()));
    imported.complete(&mut output);
    let result = output.as_compound().unwrap();
    assert_eq!(result.get("plugin:state".as_bytes()), Some(&nbtx::Value::Compound(plugin)));
    assert_eq!(result.get("Pos".as_bytes()), Some(&nbtx::Value::Long(2)));
    assert!(!result.contains_key("Fire".as_bytes()));
}

#[test]
fn saving_without_a_default_level_does_not_mask_a_startup_failure() {
    let mut world = World::new();
    finish_actor_loads(&mut world);
    save_all_actors(&mut world);
    assert_eq!(crate::save::save_world(&mut world, crate::save::SaveMode::Blocking), None);
}

#[test]
fn both_sides_of_a_ground_stack_merge_are_persisted_together_when_either_chunk_unloads() {
    for (name, x) in [("survivor_unloads", 1), ("consumed_unloads", 2)] {
        use crate::actor::item::ITEM_KIND;
        use crate::item::item_entity::ItemEntity;
        use crate::item::item_stack::ItemStack;
        use crate::registry::item_registry::ItemRegistry;
        let (mut world, directory) = world_with_level(name);
        world.resource_mut::<ActorRegistry>().register(ITEM_KIND);
        load_with_actors(&mut world, 2);
        load_with_actors(&mut world, 3);
        world.run_system_once(ItemRegistry::init).unwrap();
        let diamond = world.resource::<ItemRegistry>().get("minecraft:diamond").unwrap();
        let stack = |count: u16| ItemStack {
            id: diamond,
            count,
            meta: 0,
            block_runtime_id: 0,
            data: None,
        };
        let item = |world: &mut World, id: i64, count: u16, x: f32| {
            let context = SpawnContext {
                actor: ActorId { unique_id: id, runtime_id: id as u64 },
                position: Vec3::new(x, 64.0, -3.25),
                rotation: Vec2::ZERO,
                velocity: Vec3::ZERO,
                dimension: DimensionId(0),
            };
            let entity = ITEM_KIND.spawn_in_world(world, context);
            world.entity_mut(entity).insert(ItemEntity::restore(stack(count), 0, 0));
            entity
        };
        let (kept, merged) = (item(&mut world, 7, 32, 31.9), item(&mut world, 8, 32, 32.1));
        run_systems(&mut world);
        save_all_actors(&mut world);

        world.entity_mut(kept).insert(ItemEntity::restore(stack(64), 0, 0));
        world.despawn(merged);
        unload(&mut world, x);

        let mut on_disk = tags(&mut world, 1);
        on_disk.extend(tags(&mut world, 2));
        let count: i32 = on_disk
            .iter()
            .filter_map(|nbt| nbt.as_compound()?.get("Item".as_bytes())?.as_compound()?.get("Count".as_bytes()).cloned())
            .map(|count| match count {
                nbtx::Value::Byte(count) => i32::from(count),
                other => panic!("no count: {other:?}"),
            })
            .sum();
        assert_eq!(count, 64, "diamonds on disk if the server is killed now");
        finish(world, directory);
    }
}

#[test]
fn transient_chunk_read_failure_does_not_drop_actors_staged_after_unload() {
    let (mut world, directory) = world_with_level("staged_retry");
    store(&world, 1, &[(5, stored_tag("test:mob", 5))]);
    mob_at(&mut world, 7, FIRST);
    let key = ChunkAddress { dimension: DimensionId(0), x: 1, z: -1 };
    list_actors(&mut world);
    overworld(&mut world).take_available();
    world.init_resource::<ActorLoading>();
    world.resource_mut::<ActorLoading>().requested.insert(key);
    leave_view(&mut world, 1);
    save_unloaded_actors(&mut world);
    assert!(world.resource::<ActorLoading>().waiting_saves.contains_key(&key));
    let error = StorageError::Database("one unavailable read".to_owned());
    world.resource::<ActorLoading>().sink.send((DimensionType::Overworld, 1, -1, Err(error))).unwrap();
    let storage = default_storage(&world).unwrap();
    spawn_stored_actors(&mut world, &storage);
    assert!(world.resource::<ActorLoading>().waiting_saves.contains_key(&key));
    assert_eq!(stored(&mut world, 1), [5]);
    finish_actor_loads(&mut world);
    assert_eq!(stored(&mut world, 1), [5, 7]);
    assert!(world.resource::<ActorLoading>().waiting_saves.is_empty());
    finish(world, directory);
}

#[test]
fn a_ground_merge_waits_for_a_pending_actor_read_and_then_resumes() {
    use crate::actor::item::{ITEM_KIND, ItemStackChanged, merge_item_entities};
    use crate::actor::ticking::Active;
    use crate::item::item_entity::ItemEntity;
    use crate::item::item_stack::ItemStack;
    use crate::registry::item_registry::ItemRegistry;
    let (mut world, directory) = world_with_level("merge_pending");
    world.resource_mut::<ActorRegistry>().register(ITEM_KIND);
    world.run_system_once(ItemRegistry::init).unwrap();
    world.init_resource::<bevy_ecs::message::Messages<ItemStackChanged>>();
    finish_loading(&mut world);
    let diamond = world.resource::<ItemRegistry>().get("minecraft:diamond").unwrap();
    let item = |world: &mut World, id: i64, x: f32| {
        let context = SpawnContext {
            actor: ActorId { unique_id: id, runtime_id: id as u64 },
            position: Vec3::new(x, 64.0, -3.25),
            rotation: Vec2::ZERO,
            velocity: Vec3::ZERO,
            dimension: DimensionId(0),
        };
        let entity = ITEM_KIND.spawn_in_world(world, context);
        let stack = ItemStack { id: diamond, count: 32, ..ItemStack::default() };
        world.entity_mut(entity).insert((Active, ItemEntity::restore(stack, 0, 0)));
        entity
    };
    let first = item(&mut world, 7, 31.9);
    save_all_actors(&mut world);
    load(&mut world, 2, -1);
    let second = item(&mut world, 8, 32.1);
    list_actors(&mut world);
    // Request without driving the storage executor. Chunk terrain is present
    // but its actor-list reply has not been consumed.
    load_chunk_actors(&mut world);
    assert!(world.resource::<ActorLoading>().is_pending(DimensionId(0), 2, -1));
    assert!(!overworld(&mut world).get_chunk(2, -1).unwrap().actors().is_loaded());
    let mut schedule = Schedule::default();
    schedule.add_systems(merge_item_entities);
    for _ in 0..10 {
        schedule.run(&mut world);
    }
    assert_eq!(world.get::<ItemEntity>(first).unwrap().stack().count, 32);
    assert_eq!(world.get::<ItemEntity>(second).unwrap().stack().count, 32);
    assert!(!world.entity(first).contains::<Despawn>() && !world.entity(second).contains::<Despawn>());
    // Ordinary autosave must not commit a new quantity against the old list.
    save_all_actors(&mut world);
    assert_eq!(stored(&mut world, 1), [7]);
    assert!(stored(&mut world, 2).is_empty());
    finish_loading(&mut world);
    for _ in 0..10 {
        schedule.run(&mut world);
    }
    assert_eq!([first, second].into_iter().filter(|&entity| !world.entity(entity).contains::<Despawn>()).count(), 1);
    save_all_actors(&mut world);
    let mut saved_tags = tags(&mut world, 1);
    saved_tags.extend(tags(&mut world, 2));
    let count: i32 = saved_tags.iter().filter_map(|nbt| {
        match nbt.as_compound()?.get("Item".as_bytes())?.as_compound()?.get("Count".as_bytes()) {
            Some(nbtx::Value::Byte(count)) => Some(i32::from(*count)),
            _ => None,
        }
    }).sum();
    assert_eq!(count, 64);
    finish(world, directory);
}

#[test]
fn an_unsettled_actor_list_is_not_a_successful_shutdown_or_backup_hold() {
    let (mut world, directory) = world_with_level("pending_hold");
    store(&world, 1, &[(5, stored_tag("test:mob", 5))]);
    mob_at(&mut world, 7, FIRST);
    let key = ChunkAddress { dimension: DimensionId(0), x: 1, z: -1 };
    list_actors(&mut world);
    overworld(&mut world).take_available();
    world.init_resource::<ActorLoading>();
    world.init_resource::<crate::save::SaveHold>();
    world.resource_mut::<ActorLoading>().requested.insert(key);
    leave_view(&mut world, 1);
    save_unloaded_actors(&mut world);
    assert!(world.resource::<ActorLoading>().waiting_saves.contains_key(&key));
    assert!(!finish_actor_loads_with_timeout(&mut world, Duration::ZERO));
    assert!(!crate::save::hold_saves_with_timeout(&mut world, Some(Duration::ZERO)));
    assert_eq!(crate::save::query_hold(&world), crate::save::SaveQuery::NotHeld);
    assert_eq!(crate::save::save_world_with_timeout(&mut world, crate::save::SaveMode::Blocking, Some(Duration::ZERO)), None);
    assert_eq!(stored(&mut world, 1), [5]);
    let failed = StorageError::Database("one unavailable read".to_owned());
    world.resource::<ActorLoading>().sink.send((DimensionType::Overworld, 1, -1, Err(failed))).unwrap();
    let storage = default_storage(&world).unwrap();
    spawn_stored_actors(&mut world, &storage);
    assert!(finish_actor_loads(&mut world));
    assert_eq!(stored(&mut world, 1), [5, 7]);
    assert!(crate::save::hold_saves(&mut world));
    assert!(crate::save::resume_saves(&mut world));
    finish(world, directory);
}


#[test]
fn a_retired_actor_database_cannot_report_a_successful_save() {
    let (mut world, directory) = world_with_level("closed_actor_write");
    finish_loading(&mut world);
    mob_at(&mut world, 7, FIRST);
    world.init_resource::<crate::save::SaveHold>();
    levels::default_storage_mut(&mut world).unwrap().close().unwrap();
    assert!(!save_all_actors(&mut world));
    assert!(world.resource::<ActorLoading>().write_refused);
    assert!(!finish_actor_loads(&mut world));
    assert!(!crate::save::hold_saves(&mut world));
    assert_eq!(crate::save::query_hold(&world), crate::save::SaveQuery::NotHeld);
    finish(world, directory);
}

#[test]
fn gameplay_pickup_quit_and_unload_publish_one_consistent_epoch_on_reopen() {
    use crate::actor::item::{ITEM_KIND, handle_item_pickup};
    use crate::inventory::PlayerInventory;
    use crate::item::ItemTaken;
    use crate::item::item_entity::ItemEntity;
    use crate::item::item_stack::ItemStack;
    use crate::level::storage::LevelStorage;
    use crate::network::handler::play::PlayerConnectionChanged;
    use crate::player::Player;
    use crate::player::chunk_view::ChunkView;
    use crate::player::effect::Effects;
    use crate::player::experience::Experience;
    use crate::player::gamemode::Gamemode;
    use crate::player::health::Health;
    use crate::player::identity::PlayerIdentity;
    use crate::player::persistence::{save_players, save_quitting_players};
    use crate::registry::item_registry::ItemRegistry;
    use crate::save::{SaveMode, save_world};
    let (mut world, directory) = world_with_level_mode("gameplay_pickup", true);
    world.run_system_once(ItemRegistry::init).unwrap();
    world.init_resource::<bevy_ecs::message::Messages<ItemTaken>>();
    world.init_resource::<bevy_ecs::message::Messages<PlayerConnectionChanged>>();
    world.add_observer(save_players);
    world.resource_mut::<ActorRegistry>().register(ITEM_KIND);
    finish_loading(&mut world);
    let stick = world.resource::<ItemRegistry>().get("minecraft:stick").unwrap();
    let identity = PlayerIdentity::new("Sorter".into(), String::new(), None);
    let uuid = identity.uuid().to_string();
    let player = world.spawn((
        Player, identity, ActorId { unique_id: 100, runtime_id: 100 },
        Transform::at(Vec3::new(FIRST, 64.0 + crate::player::PLAYER_EYE_HEIGHT, -3.25)),
        DimensionId(0), ChunkView::default(), Gamemode::Survival, PlayerInventory::new(),
        Health::default(), Effects::default(), Experience::default(),
    )).id();
    let item = ITEM_KIND.spawn_in_world(&mut world, SpawnContext {
        actor: ActorId { unique_id: 7, runtime_id: 7 },
        position: Vec3::new(FIRST, 64.0, -3.25),
        rotation: Vec2::ZERO,
        velocity: Vec3::ZERO,
        dimension: DimensionId(0),
    });
    world.entity_mut(item).insert(ItemEntity::restore(ItemStack { id: stick, count: 12, ..ItemStack::default() }, 0, 0));
    assert!(save_world(&mut world, SaveMode::Blocking).is_some());
    assert_eq!(stored(&mut world, 1), [7]);
    assert!(levels::default_storage_mut(&mut world).unwrap().load_player(&uuid).unwrap().unwrap().inventory.is_empty());
    world.run_system_once(handle_item_pickup).unwrap();
    assert!(world.entity(item).contains::<Despawn>());
    world.write_message(PlayerConnectionChanged::Quit { entity: player, name: "Sorter".into() });
    world.run_system_once(save_quitting_players).unwrap();
    world.despawn(player);
    unload(&mut world, 1);
    // The departed player's captured record is visible before publication.
    assert_eq!(levels::default_storage_mut(&mut world).unwrap().load_player(&uuid).unwrap().unwrap().inventory[0].item.count, 12);
    assert!(save_world(&mut world, SaveMode::Blocking).is_some());
    let blocks = BlockRegistry::vanilla();
    levels::default_storage_mut(&mut world).unwrap().close().unwrap();
    drop(world);
    let mut reopened = LevelStorage::open(&directory, &blocks, 1).unwrap();
    let data = reopened.load_player(&uuid).unwrap().unwrap();
    assert_eq!(data.inventory.iter().filter(|slot| slot.item.name == "minecraft:stick").map(|slot| u32::from(slot.item.count)).sum::<u32>(), 12);
    assert!(reopened.load_entities(DimensionType::Overworld, 1, -1).unwrap().is_empty());
    reopened.close().unwrap();
    drop(reopened);
    let _ = std::fs::remove_dir_all(directory);
}
