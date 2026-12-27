use rustc_hash::{FxHashMap, FxHashSet};

use crate::generator::dimension::Generator;
use crate::generator::footprint::Footprints;
use crate::generator::phase::{PhaseHandle, PhaseId};

/// How far from a chunk the cells of each phase lie that the chunk is made from.
pub(super) fn phase_reach(footprints: &Footprints) -> FxHashMap<PhaseId, f64> {
    let mut reach = FxHashMap::default();
    for (&(phase, _), cells) in footprints {
        let furthest = reach.entry(phase).or_insert(0.0);
        *furthest = cells.iter().map(|&(dx, dz)| ((dx * dx + dz * dz) as f64).sqrt()).fold(*furthest, f64::max);
    }
    reach
}

pub(super) fn hop_limits<G: Generator>() -> FxHashMap<PhaseId, u32> {
    let mut limits = FxHashMap::default();
    let mut seen = FxHashSet::default();
    let mut stack = vec![PhaseHandle::of::<G::Terminal>()];
    while let Some(handle) = stack.pop() {
        if !seen.insert(handle.phase) {
            continue;
        }
        let dependencies = (handle.dependencies)();
        let own = dependencies.iter().filter(|dependency| dependency.handle.phase == handle.phase);
        limits.insert(handle.phase, own.map(|dependency| dependency.max_hops.unwrap_or(0)).max().unwrap_or(0));
        stack.extend(dependencies.iter().map(|dependency| dependency.handle));
    }
    limits
}
