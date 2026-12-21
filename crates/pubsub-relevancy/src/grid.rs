//! Uniform 3D spatial hash: each entity sits in the cell containing its position.
//! Only occupied cells are stored, keyed by `(world, cell x, cell y, cell z)`.

use std::collections::HashMap;
use std::hash::Hash;

use pubsub_proto::Position;

/// Cell key: world id plus integer cell coordinates.
pub(crate) type CellKey = (u32, i32, i32, i32);

#[derive(Debug)]
pub(crate) struct Grid<K> {
    cell_size: f32,
    cells: HashMap<CellKey, Vec<K>>,
}

impl<K: Copy + Eq + Hash> Grid<K> {
    pub(crate) fn new(cell_size: f32) -> Self {
        Self {
            cell_size,
            cells: HashMap::new(),
        }
    }

    // Saturating float-to-int casts: coordinates beyond i32 cells all land in the edge cell,
    // which only costs extra distance checks, never wrong answers.
    #[allow(clippy::cast_possible_truncation)]
    fn coord(&self, v: f32) -> i32 {
        (v / self.cell_size).floor() as i32
    }

    pub(crate) fn key(&self, p: &Position) -> CellKey {
        (p.world, self.coord(p.x), self.coord(p.y), self.coord(p.z))
    }

    pub(crate) fn insert(&mut self, key: CellKey, k: K) {
        self.cells.entry(key).or_default().push(k);
    }

    pub(crate) fn remove(&mut self, key: CellKey, k: K) {
        if let Some(v) = self.cells.get_mut(&key) {
            if let Some(i) = v.iter().position(|&x| x == k) {
                v.swap_remove(i);
            }
            if v.is_empty() {
                self.cells.remove(&key);
            }
        }
    }

    /// Calls `f` for every entity in a cell that intersects the cube of half-size `radius`
    /// around `center`. A superset of the entities within `radius`: callers check distance.
    pub(crate) fn query(&self, center: &Position, radius: f32, mut f: impl FnMut(K)) {
        let (lo, hi) = (
            |v: f32| self.coord(v - radius),
            |v: f32| self.coord(v + radius),
        );
        let cells = |a: f32| i64::from(hi(a)) - i64::from(lo(a)) + 1;
        let scanned = cells(center.x)
            .saturating_mul(cells(center.y))
            .saturating_mul(cells(center.z));
        // Large radius vs. cell size: walking every occupied cell is cheaper than probing
        // mostly-empty cells.
        if scanned > i64::try_from(self.cells.len()).unwrap_or(i64::MAX) {
            let (x0, x1) = (lo(center.x), hi(center.x));
            let (y0, y1) = (lo(center.y), hi(center.y));
            let (z0, z1) = (lo(center.z), hi(center.z));
            for (&(w, x, y, z), v) in &self.cells {
                if w == center.world
                    && (x0..=x1).contains(&x)
                    && (y0..=y1).contains(&y)
                    && (z0..=z1).contains(&z)
                {
                    v.iter().copied().for_each(&mut f);
                }
            }
            return;
        }
        for x in lo(center.x)..=hi(center.x) {
            for y in lo(center.y)..=hi(center.y) {
                for z in lo(center.z)..=hi(center.z) {
                    if let Some(v) = self.cells.get(&(center.world, x, y, z)) {
                        v.iter().copied().for_each(&mut f);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pos(world: u32, x: f32, y: f32, z: f32) -> Position {
        Position { world, x, y, z }
    }

    fn found(g: &Grid<u32>, c: &Position, r: f32) -> Vec<u32> {
        let mut v = Vec::new();
        g.query(c, r, |k| v.push(k));
        v.sort_unstable();
        v
    }

    #[test]
    fn query_finds_neighbors_in_same_world_only() {
        let mut g = Grid::new(10.0);
        for (k, p) in [
            (1, pos(0, 0.0, 0.0, 0.0)),
            (2, pos(0, 15.0, 0.0, 0.0)),
            (3, pos(0, -15.0, 0.0, 0.0)),
            (4, pos(0, 100.0, 0.0, 0.0)),
            (5, pos(1, 0.0, 0.0, 0.0)),
        ] {
            g.insert(g.key(&p), k);
        }
        assert_eq!(found(&g, &pos(0, 0.0, 0.0, 0.0), 16.0), [1, 2, 3]);
        // Huge radius: takes the occupied-cells path, same answer shape.
        assert_eq!(found(&g, &pos(0, 0.0, 0.0, 0.0), 1.0e6), [1, 2, 3, 4]);

        g.remove(g.key(&pos(0, 15.0, 0.0, 0.0)), 2);
        assert_eq!(found(&g, &pos(0, 0.0, 0.0, 0.0), 16.0), [1, 3]);
    }

    #[test]
    fn extreme_coordinates_do_not_panic() {
        let mut g = Grid::new(1.0);
        let p = pos(0, f32::MAX, f32::MIN, 0.0);
        g.insert(g.key(&p), 1);
        assert_eq!(found(&g, &p, f32::MAX), [1]);
    }
}
