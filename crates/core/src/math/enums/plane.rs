use crate::math::enums::block_face::BlockFace;
use rand::RngExt;
use strum_macros::{Display, EnumString, VariantNames};

#[derive(Clone, Debug, PartialEq, EnumString, VariantNames, Display)]
#[strum(serialize_all = "snake_case")]
pub enum Plane {
    Horizontal,
    Vertical,
}

impl Plane {
    pub fn get_faces(&self) -> Vec<BlockFace> {
        match self {
            Plane::Horizontal => vec![BlockFace::North, BlockFace::East, BlockFace::South, BlockFace::West],
            Plane::Vertical => vec![BlockFace::Up, BlockFace::Down],
        }
    }

    pub fn get_random_face(&self) -> BlockFace {
        let faces = self.get_faces();
        faces[rand::rng().random_range(0..faces.len())]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_random_face_can_be_any_face_of_the_plane() {
        for plane in [Plane::Horizontal, Plane::Vertical] {
            let drawn: Vec<BlockFace> = (0..500).map(|_| plane.get_random_face()).collect();
            for face in plane.get_faces() {
                assert!(drawn.contains(&face), "{plane} never gave {face}");
            }
        }
    }
}
