use bevy_ecs::prelude::World;
use bevy_ecs::related;
use chorus_block::block_registry::BlockRegistry;
use chorus_level::dimension_type::DimensionType;
use chorus_level::generator::stock::void::VoidGenerator;
use chorus_level::level::Level;
use chorus_level::{DefaultLevel, Dimension, DimensionId, DimensionIndex, InLevel, LevelDimensions, levels};

fn void() -> VoidGenerator {
    VoidGenerator {
        biome: 1,
        air_id: 0,
        min_sub_chunk_y: DimensionType::Overworld.min_sub_chunk_y(),
        sub_chunk_count: DimensionType::Overworld.sub_chunk_count(),
    }
}

fn world(id: DimensionId) -> Dimension {
    Dimension::new(DimensionType::Overworld, void()).with_world_id(id)
}

fn ecs() -> World {
    let mut ecs = World::new();
    ecs.init_resource::<DimensionIndex>();
    let level = ecs.spawn(Level::in_memory("test", 0)).id();
    ecs.insert_resource(DefaultLevel(level));
    ecs
}

#[test]
fn a_world_has_an_id_of_its_own_but_looks_like_its_dimension_type() {
    let mut ecs = ecs();
    let level = ecs.resource::<DefaultLevel>().0;
    ecs.spawn((world(DimensionId(1000)), InLevel(level)));
    let world = levels::dimension(&ecs, DimensionId(1000)).expect("the world exists");
    assert_eq!(world.id(), DimensionId(1000));
    assert_eq!(world.network_id(), DimensionType::Overworld.id());
    assert!(!world.is_persistent());
}

#[test]
fn levels_hold_their_own_dimensions_side_by_side() {
    let mut ecs = ecs();
    let main = ecs.resource::<DefaultLevel>().0;
    ecs.spawn((Dimension::new(DimensionType::Overworld, void()), InLevel(main)));
    let first = ecs.spawn((Level::in_memory("first", 0), related!(LevelDimensions[world(DimensionId(1000))]))).id();
    ecs.spawn((Level::in_memory("second", 0), related!(LevelDimensions[world(DimensionId(1001))])));
    assert!([0, 1000, 1001].into_iter().all(|id| levels::dimension(&ecs, DimensionId(id)).is_some()));
    assert_eq!(ecs.get::<LevelDimensions>(first).map(|dimensions| dimensions.entities().len()), Some(1));
    ecs.despawn(first);
    assert!(levels::dimension(&ecs, DimensionId(1000)).is_none());
    assert!(levels::dimension(&ecs, DimensionId(0)).is_some() && levels::dimension(&ecs, DimensionId(1001)).is_some());
}

#[test]
fn spawning_a_dimension_again_replaces_it() {
    let mut ecs = ecs();
    let level = ecs.resource::<DefaultLevel>().0;
    ecs.spawn((world(DimensionId(1000)), InLevel(level)));
    let second = ecs.spawn((world(DimensionId(1000)), InLevel(level))).id();
    assert_eq!(ecs.query::<&Dimension>().iter(&ecs).filter(|dimension| dimension.id() == DimensionId(1000)).count(), 1);
    assert_eq!(ecs.resource::<DimensionIndex>().get(DimensionId(1000)), Some(second));
}

#[test]
fn a_dimension_takes_the_settings_of_the_level_it_joins() {
    let mut ecs = ecs();
    let main = ecs.resource::<DefaultLevel>().0;
    let instance = ecs.get::<Level>(main).unwrap().derive("instance", None).0;
    ecs.spawn((instance, related!(LevelDimensions[world(DimensionId(1000))])));
    let mut world = levels::dimension_mut(&mut ecs, DimensionId(1000)).unwrap();
    assert_eq!(world.unload_chunks(|_, _| false, &mut Default::default()), 0);
}

#[test]
fn a_level_that_cannot_be_opened_is_an_error_or_stays_in_memory() {
    let path = std::env::temp_dir().join(format!("chorus_level_locked_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let registry = BlockRegistry::new();
    let (first, _) = Level::try_open(&path, "first", 0, &registry, 1).expect("a new level is created");
    assert!(first.storage().is_some());
    assert!(Level::try_open(&path, "second", 0, &registry, 1).is_err(), "the first level holds the lock");
    assert!(Level::open(&path, "second", 0, &registry, 1).0.storage().is_none());
    drop(first);
    assert!(Level::try_open(&path, "third", 0, &registry, 1).is_ok());

    std::fs::write(path.join("level.dat"), b"damaged").unwrap();
    assert!(Level::try_open(&path, "fourth", 0, &registry, 1).is_err(), "another seed would not fit the saved chunks");
    let _ = std::fs::remove_dir_all(path);
}


#[test]
fn gameplay_bootstrap_reserves_identity_and_child_storage_inherits_mode() {
    let path = std::env::temp_dir().join(format!("chorus_level_gameplay_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let registry = BlockRegistry::new();
    let (main, state) = Level::try_open_gameplay(path.join("main"), "main", 0, &registry, 1).unwrap();
    assert!(main.storage().unwrap().is_gameplay());
    assert!(main.is_new());
    assert!(!path.join("main/level.dat").exists(), "generator and spawn not chosen yet");
    let child = main.open_storage(path.join("child"), &registry).unwrap();
    assert!(child.is_gameplay());
    let mut ecs = World::new();
    let main = ecs.spawn((main, state)).id();
    levels::save_level_data_blocking(&mut ecs, main).unwrap();
    assert!(path.join("main/level.dat").exists());
    let start_count = ecs.get::<Level>(main).unwrap().start_count;
    assert_eq!(start_count, 1);
    drop(child);
    drop(ecs);
    let (reopened, _) = Level::try_open_gameplay(path.join("main"), "main", 0, &registry, 1).unwrap();
    assert_eq!(reopened.start_count, start_count + 1);
    assert!(!reopened.is_new());
    drop(reopened);
    let _ = std::fs::remove_dir_all(path);
}
