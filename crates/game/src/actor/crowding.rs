use crate::actor::locomotion::MobMovement;
use crate::actor::query::ActorView;
use crate::actor::ticking::Active;
use crate::entity::components::transform::Transform;
use crate::level::DimensionId;
use crate::math::Aabb;
use crate::movement::Bounds;
use crate::player::Player;
use crate::player::health::Dead;
use bevy_ecs::prelude::{Entity, Query, With, Without};
use glam::{Vec2, Vec3};

const PUSH_FORCE: f32 = 0.05;
const MIN_SEPARATION: f32 = 0.1;
const CELL_SIZE: f32 = 2.0;

pub fn push_apart(offset: Vec2, push_through: f32) -> Option<Vec2> {
    let separation = offset.x.abs().max(offset.y.abs());
    if separation < MIN_SEPARATION {
        return None;
    }
    let inverse = 1.0 / separation.sqrt();
    let force = PUSH_FORCE * inverse.min(1.0);
    Some(offset * inverse * force * (1.0 - push_through))
}

type Cell = (DimensionId, i32, i32);

struct Body {
    entity: Entity,
    dimension: DimensionId,
    feet: Vec3,
    bounds: Bounds,
    pushable: bool,
}

impl Body {
    fn area(&self) -> Aabb {
        self.bounds.at_feet(self.feet)
    }

    fn cells(&self) -> impl Iterator<Item = Cell> {
        let area = self.area();
        let cell = |position: f32| (position / CELL_SIZE).floor() as i32;
        let (columns, rows) = (cell(area.min.x)..=cell(area.max.x), cell(area.min.z)..=cell(area.max.z));
        columns.flat_map(move |x| rows.clone().map(move |z| (self.dimension, x, z)))
    }

    fn push_on(&self, other: &Self) -> Option<Vec2> {
        if other.entity == self.entity || !other.pushable || other.dimension != self.dimension || !self.area().intersects(&other.area()) {
            return None;
        }
        push_apart(Vec2::new(other.feet.x - self.feet.x, other.feet.z - self.feet.z), 0.0)
    }
}

/// The bodies that can be pushed, by the cells they stand in, so that each body is compared only with those next to it.
struct Grid(Vec<(Cell, usize)>);

impl Grid {
    fn new(bodies: &[Body]) -> Self {
        let pushable = bodies.iter().enumerate().filter(|(_, body)| body.pushable);
        let mut cells: Vec<(Cell, usize)> = pushable.flat_map(|(index, body)| body.cells().map(move |cell| (cell, index))).collect();
        cells.sort_unstable();
        Self(cells)
    }

    /// Fills `near` with the indices of the bodies in the cells of `body`, in ascending order.
    fn near(&self, body: &Body, near: &mut Vec<usize>) {
        near.clear();
        for cell in body.cells() {
            let start = self.0.partition_point(|(own, _)| *own < cell);
            near.extend(self.0[start..].iter().take_while(|(own, _)| *own == cell).map(|(_, index)| *index));
        }
        near.sort_unstable();
        near.dedup();
    }
}

fn find_pushes(bodies: &[Body]) -> Vec<(Entity, Vec2)> {
    let grid = Grid::new(bodies);
    let mut near = Vec::new();
    let mut pushes = Vec::new();
    for pusher in bodies {
        grid.near(pusher, &mut near);
        for other in near.iter().map(|index| &bodies[*index]) {
            let Some(push) = pusher.push_on(other) else { continue };
            if pusher.pushable {
                pushes.push((pusher.entity, -push));
            }
            pushes.push((other.entity, push));
        }
    }
    pushes
}

pub fn push_crowds(
    players: Query<(Entity, ActorView, &DimensionId), (With<Player>, Without<Dead>)>,
    mut mobs: Query<(Entity, &MobMovement, &mut Transform, &DimensionId), (Without<Player>, Without<Dead>, With<Active>)>,
) {
    let mut bodies: Vec<Body> = players
        .iter()
        .map(|(entity, actor, dimension)| Body {
            entity,
            dimension: *dimension,
            feet: actor.feet(),
            bounds: actor.dimensions().unwrap_or_default().bounds(),
            pushable: false,
        })
        .collect();
    bodies.extend(mobs.iter().map(|(entity, mob, transform, dimension)| Body {
        entity,
        dimension: *dimension,
        feet: transform.position,
        bounds: Bounds {
            half_width: mob.width * 0.5,
            height: mob.height,
        },
        pushable: true,
    }));
    if bodies.len() < 2 {
        return;
    }
    for (entity, push) in find_pushes(&bodies) {
        if let Ok((_, _, mut transform, _)) = mobs.get_mut(entity) {
            transform.velocity += Vec3::new(push.x, 0.0, push.y);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bevy_ecs::prelude::World;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    #[test]
    fn overlapping_bodies_are_pushed_apart_along_the_offset() {
        let push = push_apart(Vec2::new(0.25, 0.0), 0.0).unwrap();
        assert!((push.x - 0.025).abs() < 1e-6 && push.y == 0.0, "{push}");
        let far = push_apart(Vec2::new(4.0, 0.0), 0.0).unwrap();
        assert!((far.x - 0.05).abs() < 1e-6, "{far}");
    }

    #[test]
    fn stacked_bodies_are_not_pushed() {
        assert!(push_apart(Vec2::new(0.05, -0.05), 0.0).is_none());
    }

    fn compare_all(bodies: &[Body]) -> Vec<(Entity, Vec2)> {
        let mut pushes = Vec::new();
        for pusher in bodies {
            for other in bodies {
                let Some(push) = pusher.push_on(other) else { continue };
                if pusher.pushable {
                    pushes.push((pusher.entity, -push));
                }
                pushes.push((other.entity, push));
            }
        }
        pushes
    }

    #[test]
    fn looking_only_at_neighbours_finds_the_same_pushes_as_comparing_everyone() {
        let mut world = World::new();
        let mut rng = StdRng::seed_from_u64(7);
        for (count, area) in [(2, 1.0), (60, 3.0), (300, 12.0), (400, 60.0)] {
            for center in [Vec3::ZERO, Vec3::new(-2.0, -60.0, 1_000.0), Vec3::new(3_000_000.0, 64.0, -3_000_000.0)] {
                let bodies: Vec<Body> = (0..count)
                    .map(|_| Body {
                        entity: world.spawn_empty().id(),
                        dimension: DimensionId(rng.random_range(0..2)),
                        feet: center + Vec3::new(rng.random_range(-area..area), rng.random_range(0.0..3.0), rng.random_range(-area..area)),
                        bounds: Bounds {
                            half_width: [0.1, 0.3, 0.45, 2.0, 8.0][rng.random_range(0..5)],
                            height: rng.random_range(0.2..3.0),
                        },
                        pushable: rng.random_range(0..8) > 0,
                    })
                    .collect();
                let pushes = find_pushes(&bodies);
                assert!(count == 2 || !pushes.is_empty());
                assert_eq!(pushes, compare_all(&bodies), "{count} bodies within {area} blocks of {center}");
            }
        }
    }
}
