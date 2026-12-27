use bevy_ecs::prelude::World;
use bevy_tasks::{AsyncComputeTaskPool, TaskPoolBuilder};
use chorus_core::schedule::{Budget, Priority, Scheduler};
use chorus_level::DimensionId;
use chorus_level::chunk::Chunk;
use chorus_level::dimension_type::DimensionType;
use chorus_level::generator::dimension::{Dimension, Generator};
use chorus_level::generator::error::PhaseError;
use chorus_level::generator::phase::{Phase, PhaseContext};
use chorus_level::level::{Level, LightTask, ReleaseGenerationTask};
use chorus_level::levels::InLevel;
use glam::IVec2;
use std::time::{Duration, Instant};

const DIMENSIONS: usize = 5;

struct Slow;

impl Generator for Slow {
    type Terminal = SlowChunk;
}

struct SlowChunk;

impl Phase<Slow> for SlowChunk {
    type Output = Chunk;

    fn run(_: &Slow, cell: IVec2, _: &mut PhaseContext<Slow>) -> Result<Chunk, PhaseError> {
        std::thread::sleep(Duration::from_millis(1));
        Ok(Chunk::new(cell.x, cell.y, -4, 24, 0, 1))
    }
}

/// A pool without worker threads, as `threads = 1` gives.
#[test]
fn a_poll_without_worker_threads_ends_with_its_budget_and_leaves_no_dimension_out() {
    AsyncComputeTaskPool::get_or_init(|| TaskPoolBuilder::new().num_threads(0).build());
    let mut world = World::new();
    Scheduler::register::<ReleaseGenerationTask, _>(&mut world, Priority::Background, Level::release_generation);
    Scheduler::register::<LightTask, _>(&mut world, Priority::Background, Level::light_chunks);
    for id in 0..DIMENSIONS {
        let mut dimension = Dimension::new(DimensionType::Overworld, Slow).with_world_id(DimensionId(id as i32));
        dimension.request_chunks(&(0..20).map(|x| (x, 0)).collect::<Vec<_>>());
        let level = world.spawn(Level::in_memory("test", 0)).id();
        world.spawn((dimension, InLevel(level)));
    }

    let poll = world.register_system(Level::poll_generation);
    let reached = |world: &mut World| -> usize {
        world.run_system_with(poll, Budget::until(Instant::now())).unwrap();
        world.query::<&Dimension>().iter(world).filter(|dimension| dimension.chunk_count() > 0).count()
    };
    assert_eq!(reached(&mut world), 1, "the time was up after the first dimension");
    for polled in 2..=DIMENSIONS {
        assert_eq!(reached(&mut world), polled);
    }
}
