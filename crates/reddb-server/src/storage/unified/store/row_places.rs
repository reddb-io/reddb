//! Where the WAL has the last record of each changed row of one collection.
//!
//! An entry takes 24 bytes and there is one for each row, however often the row
//! changes. The rows are spread over many small tables that are split one at a
//! time, so no commit ever waits for the whole list to be copied or cleaned.
use super::checkpoint_wal::WalRowReference;
use super::EntityId;
use std::collections::hash_map::Entry;
use std::collections::HashMap;

/// Rows a part has on average when the next one is split. A part then has
/// between half and twice as many, and just before a split and after it these
/// fill 83% of a table of 1,024, 2,048 or 4,096 places.
const PART_ROWS: usize = 1_700;

const OFFSET_BITS: u32 = 51;
const LANE_BITS: u32 = 4;
const PLAIN_RECORD: u64 = 1 << (OFFSET_BITS + LANE_BITS);
const GENERATION_SHIFT: u32 = OFFSET_BITS + LANE_BITS + 1;
const GENERATIONS_MAX: usize = 1 << (u64::BITS - GENERATION_SHIFT);

const _: () = assert!(reddb_file::MAX_WAL_LANES <= 1 << LANE_BITS);
const _: () = assert!(std::mem::size_of::<(EntityId, Place)>() == 24);

/// A `WalRowReference` with the offset, the lane, the kind of record and the
/// number of its generation in one word.
#[derive(Clone, Copy)]
struct Place {
    position: u64,
    length: u32,
    checksum: u32,
}

#[derive(Default)]
struct Part {
    rows: HashMap<EntityId, Place>,
    bytes: usize,
}

impl Part {
    fn with_capacity(rows: usize) -> Self {
        let rows = HashMap::with_capacity(rows);
        let bytes = table_bytes(rows.capacity());
        Self { rows, bytes }
    }
}

/// Bytes of a hash table that has room for `capacity` rows, free places
/// included: seven eighths of the places may be taken, and each has one byte
/// besides its entry.
fn table_bytes(capacity: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    let places = (capacity * 8 / 7).next_power_of_two();
    places * (std::mem::size_of::<(EntityId, Place)>() + 1) + 16
}

#[derive(Default)]
pub(super) struct RowPlaces {
    parts: Vec<Part>,
    rows: usize,
    part_bytes: usize,
    /// The WAL generations of the entries. Each entry has the number of its
    /// own, so one that was logged before a cut of the WAL never reads as if
    /// it were logged after it, whatever arrives late.
    generations: Vec<u64>,
}

impl RowPlaces {
    pub(super) fn len(&self) -> usize {
        self.rows
    }

    /// Memory of the list, free places included.
    pub(super) fn memory_bytes(&self) -> usize {
        self.part_bytes
            + self.parts.capacity() * std::mem::size_of::<Part>()
            + self.generations.capacity() * std::mem::size_of::<u64>()
    }

    pub(super) fn get(&self, id: EntityId) -> Option<WalRowReference> {
        let place = self.parts.get(self.part_of(id))?.rows.get(&id)?;
        Some(unpack(&self.generations, *place))
    }

    /// Record where the row was logged, unless a later record of it is known.
    /// Two commits can deliver their records in the wrong order. `false` when
    /// the list cannot hold the reference: it then forgets every row, and the
    /// next checkpoint copies the collection.
    pub(super) fn keep_newest(&mut self, id: EntityId, reference: WalRowReference) -> bool {
        let Some(place) = self.pack(reference) else {
            *self = Self::default();
            return false;
        };
        if self.parts.is_empty() {
            self.parts.push(Part::default());
        }
        let number = self.part_of(id);
        let part = &mut self.parts[number];
        match part.rows.entry(id) {
            Entry::Occupied(mut kept) => {
                let existing = unpack(&self.generations, *kept.get());
                if !logged_before(&reference, &existing) {
                    kept.insert(place);
                }
                return true;
            }
            Entry::Vacant(free) => {
                free.insert(place);
            }
        }
        self.rows += 1;
        // Removals lower the capacity of a table, not its size.
        let bytes = table_bytes(part.rows.capacity());
        if bytes > part.bytes {
            self.part_bytes += bytes - part.bytes;
            part.bytes = bytes;
        }
        if self.rows > self.parts.len() * PART_ROWS {
            self.split_next();
        }
        true
    }

    /// Take one row out. A part that is less than a third full gives the free
    /// half of its table back at once.
    #[cfg(test)]
    pub(super) fn remove(&mut self, id: EntityId) -> bool {
        let number = self.part_of(id);
        let Some(part) = self.parts.get_mut(number) else {
            return false;
        };
        if part.rows.remove(&id).is_none() {
            return false;
        }
        self.rows -= 1;
        if part.rows.len() * 75 < part.bytes {
            part.rows.shrink_to_fit();
            let bytes = table_bytes(part.rows.capacity());
            self.part_bytes = self.part_bytes - part.bytes + bytes;
            part.bytes = bytes;
        }
        true
    }

    /// Change or drop every entry, as `change` says. For a cut of the WAL that
    /// keeps the rows' records.
    pub(super) fn change_all(
        &mut self,
        mut change: impl FnMut(EntityId, WalRowReference) -> Option<WalRowReference>,
    ) {
        let before = std::mem::take(self);
        for part in before.parts {
            for (id, place) in part.rows {
                if let Some(changed) = change(id, unpack(&before.generations, place)) {
                    if !self.keep_newest(id, changed) {
                        return;
                    }
                }
            }
        }
    }

    /// The part of a row while there are `parts.len()` of them. Parts are split
    /// in order: when there are 5, only the first of the first 4 is split.
    fn part_of(&self, id: EntityId) -> usize {
        let parts = self.parts.len().max(1);
        let round = parts.next_power_of_two();
        let part = spread(id) as usize & (round - 1);
        if part < parts {
            part
        } else {
            part - round / 2
        }
    }

    /// Move about half of the rows of one part into a new one. This is all the
    /// work the list ever does at once: up to about 4,000 rows.
    fn split_next(&mut self) {
        let new = self.parts.len();
        let source = new - (new + 1).next_power_of_two() / 2;
        let before = std::mem::take(&mut self.parts[source]);
        let half = before.rows.len() / 2;
        self.parts[source] = Part::with_capacity(half);
        self.parts.push(Part::with_capacity(half));
        for (id, place) in before.rows {
            let part = self.part_of(id);
            self.parts[part].rows.insert(id, place);
        }
        self.part_bytes -= before.bytes;
        for part in [source, new] {
            let part = &mut self.parts[part];
            part.bytes = table_bytes(part.rows.capacity());
            self.part_bytes += part.bytes;
        }
    }

    fn pack(&mut self, reference: WalRowReference) -> Option<Place> {
        if reference.offset >> OFFSET_BITS != 0 || reference.lane >> LANE_BITS != 0 {
            return None;
        }
        let generation = reference.generation;
        let number = match self.generations.iter().rposition(|&g| g == generation) {
            Some(number) => number,
            None if self.generations.len() == GENERATIONS_MAX => return None,
            None => {
                self.generations.push(generation);
                self.generations.len() - 1
            }
        };
        let plain = if reference.plain_record {
            PLAIN_RECORD
        } else {
            0
        };
        Some(Place {
            position: reference.offset
                | (u64::from(reference.lane) << OFFSET_BITS)
                | plain
                | ((number as u64) << GENERATION_SHIFT),
            length: reference.length,
            checksum: reference.checksum,
        })
    }
}

fn unpack(generations: &[u64], place: Place) -> WalRowReference {
    WalRowReference {
        generation: generations[(place.position >> GENERATION_SHIFT) as usize],
        lane: (place.position >> OFFSET_BITS) as u8 & ((1 << LANE_BITS) - 1),
        offset: place.position & ((1 << OFFSET_BITS) - 1),
        length: place.length,
        checksum: place.checksum,
        plain_record: place.position & PLAIN_RECORD != 0,
    }
}

/// Offsets only tell the order within one lane of one generation. Commits to
/// different lanes that change the same row arrive in their order.
fn logged_before(incoming: &WalRowReference, existing: &WalRowReference) -> bool {
    existing.generation > incoming.generation
        || (existing.generation == incoming.generation
            && existing.lane == incoming.lane
            && incoming.offset < existing.offset)
}

/// IDs count up, and a part must get as many rows from a run of them as from
/// any others (the last step of SplitMix64).
fn spread(id: EntityId) -> u64 {
    let mut bits = id.raw();
    bits = (bits ^ (bits >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    bits = (bits ^ (bits >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    bits ^ (bits >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The list as it was: one table, one whole reference for each row.
    #[derive(Default)]
    struct Whole(HashMap<EntityId, WalRowReference>);

    impl Whole {
        fn keep_newest(&mut self, id: EntityId, incoming: WalRowReference) {
            if let Some(existing) = self.0.get(&id) {
                if existing.generation > incoming.generation
                    || (existing.generation == incoming.generation
                        && existing.lane == incoming.lane
                        && incoming.offset < existing.offset)
                {
                    return;
                }
            }
            self.0.insert(id, incoming);
        }
    }

    fn fields(reference: WalRowReference) -> (u64, u8, u64, u32, u32, bool) {
        (
            reference.generation,
            reference.lane,
            reference.offset,
            reference.length,
            reference.checksum,
            reference.plain_record,
        )
    }

    fn assert_same(compact: &RowPlaces, whole: &Whole, ids: u64, context: &str) {
        assert_eq!(compact.len(), whole.0.len(), "{context}");
        for id in (0..ids).map(EntityId::new) {
            assert_eq!(
                compact.get(id).map(fields),
                whole.0.get(&id).copied().map(fields),
                "{context}: row {}",
                id.raw()
            );
        }
        let bytes: usize = compact.parts.iter().map(|part| part.bytes).sum();
        assert_eq!(compact.part_bytes, bytes, "{context}");
        for part in &compact.parts {
            assert!(part.bytes >= table_bytes(part.rows.capacity()), "{context}");
        }
    }

    struct Random(u64);

    impl Random {
        fn below(&mut self, end: u64) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            spread(EntityId::new(self.0)) % end
        }
    }

    #[test]
    fn answers_like_the_whole_list_over_random_changes_and_cuts() {
        const IDS: u64 = 20_000;
        for seed in 0..4 {
            let mut random = Random(seed);
            let mut compact = RowPlaces::default();
            let mut whole = Whole::default();
            let mut generation = 1;
            let mut ends = [0_u64; reddb_file::MAX_WAL_LANES];
            let mut late: Vec<Vec<(EntityId, WalRowReference)>> = Vec::new();
            for round in 0..400 {
                // One commit: rows are inserted, changed, deleted and changed
                // again. A deletion leaves the reference as it is, and a
                // commit that is rolled back only moves the end of its lane.
                let lane = random.below(ends.len() as u64) as usize;
                let commit: Vec<_> = (0..=random.below(300))
                    .map(|_| {
                        let length = 40 + random.below(2_000) as u32;
                        let reference = WalRowReference {
                            generation,
                            lane: lane as u8,
                            offset: ends[lane],
                            length,
                            checksum: random.below(1 << 32) as u32,
                            plain_record: random.below(2) == 0,
                        };
                        ends[lane] += u64::from(length);
                        (EntityId::new(random.below(IDS)), reference)
                    })
                    .collect();
                match random.below(10) {
                    0 => {}
                    // Overtaken by the commits that follow it.
                    1 | 2 => late.push(commit),
                    _ => late.insert(0, commit),
                }
                // The first of them is this round's commit, or an older one.
                if !late.is_empty() && random.below(4) != 0 {
                    for (id, reference) in late.remove(0) {
                        assert!(compact.keep_newest(id, reference));
                        whole.keep_newest(id, reference);
                    }
                }
                // A save wrote these rows while others were changed.
                if round % 7 == 0 {
                    for _ in 0..200 {
                        let id = EntityId::new(random.below(IDS));
                        assert_eq!(compact.remove(id), whole.0.remove(&id).is_some());
                    }
                }
                match round {
                    // The WAL starts again at 0 and keeps no record.
                    150 => {
                        generation += 1;
                        ends = [0; reddb_file::MAX_WAL_LANES];
                        compact = RowPlaces::default();
                        whole = Whole::default();
                    }
                    // The WAL starts again and keeps the records behind the
                    // boundary, which move to its start.
                    250 => {
                        let cut = ends.map(|end| end / 2);
                        generation += 1;
                        let moved = |mut reference: WalRowReference| {
                            if reference.generation + 1 != generation {
                                return None;
                            }
                            reference.generation = generation;
                            reference.offset =
                                reference.offset.checked_sub(cut[reference.lane as usize])?;
                            Some(reference)
                        };
                        compact.change_all(|_, reference| moved(reference));
                        whole.0 = std::mem::take(&mut whole.0)
                            .into_iter()
                            .filter_map(|(id, reference)| Some((id, moved(reference)?)))
                            .collect();
                        for (end, cut) in ends.iter_mut().zip(cut) {
                            *end -= cut;
                        }
                    }
                    _ => {}
                }
                if round % 25 == 0 {
                    assert_same(&compact, &whole, IDS, &format!("seed {seed} round {round}"));
                }
            }
            assert!(whole.0.len() > 5_000, "{}", whole.0.len());
            assert_same(&compact, &whole, IDS, &format!("seed {seed} at the end"));
        }
    }

    fn reference(generation: u64, offset: u64) -> WalRowReference {
        WalRowReference {
            generation,
            lane: 3,
            offset,
            length: u32::MAX,
            checksum: u32::MAX,
            plain_record: true,
        }
    }

    #[test]
    fn stays_small_and_never_moves_many_rows_at_once() {
        const ROWS: u64 = 300_000;
        // IDs in order, and the same number spread over a large table.
        for step in [1, 7_919] {
            let mut places = RowPlaces::default();
            for row in 0..ROWS {
                assert!(places.keep_newest(EntityId::new(row * step), reference(1, row)));
            }
            assert_eq!(places.len(), ROWS as usize);
            let bytes = places.memory_bytes() as u64;
            assert!((24 * ROWS..=48 * ROWS).contains(&bytes), "{bytes}");
            let largest = places.parts.iter().map(|part| part.rows.len()).max();
            assert!(largest < Some(PART_ROWS * 5 / 2), "{largest:?}");
            // A row that changes again needs no more room.
            for row in 0..ROWS {
                assert!(places.keep_newest(EntityId::new(row * step), reference(1, ROWS + row)));
            }
            assert_eq!(places.memory_bytes() as u64, bytes);
            assert_eq!(places.len(), ROWS as usize);
        }
    }

    #[test]
    fn gives_the_room_of_removed_rows_back() {
        const ROWS: u64 = 100_000;
        let mut places = RowPlaces::default();
        for row in 0..ROWS {
            assert!(places.keep_newest(EntityId::new(row), reference(1, row)));
        }
        let full = places.memory_bytes();
        for row in 0..ROWS {
            assert!(places.remove(EntityId::new(row)));
            assert!(!places.remove(EntityId::new(row)));
            let left = (ROWS - row - 1) as usize;
            // Three places for each row that is left, and what each part has.
            let bound = left * 75 + places.parts.capacity() * 256;
            assert!(
                places.memory_bytes() <= bound.max(full * 9 / 10),
                "{left} rows left"
            );
            if left < 60_000 {
                assert!(places.memory_bytes() <= bound, "{left} rows left");
            }
        }
        assert_eq!(places.len(), 0);
        assert!(
            places.memory_bytes() < 32 * 1024,
            "{}",
            places.memory_bytes()
        );
        // And the list goes on as before.
        for row in 0..ROWS {
            assert!(places.keep_newest(EntityId::new(row), reference(2, row)));
        }
        assert_eq!(places.len(), ROWS as usize);
        assert!(places.memory_bytes() <= full * 11 / 10);
    }

    #[test]
    fn keeps_the_generation_of_each_row() {
        let mut places = RowPlaces::default();
        let row = EntityId::new(7);
        assert!(places.keep_newest(row, reference(5, 10)));
        // The record of a commit from before the cut arrives after it.
        assert!(places.keep_newest(EntityId::new(8), reference(4, 900)));
        assert!(places.keep_newest(row, reference(4, 900)));
        assert_eq!(places.get(row).map(fields), Some(fields(reference(5, 10))));
        assert_eq!(
            places.get(EntityId::new(8)).map(fields),
            Some(fields(reference(4, 900)))
        );
        let largest = (1 << OFFSET_BITS) - 1;
        assert!(places.keep_newest(row, reference(6, largest)));
        assert_eq!(
            places.get(row).map(fields),
            Some(fields(reference(6, largest)))
        );
    }

    #[test]
    fn forgets_every_row_when_it_cannot_hold_one() {
        let mut places = RowPlaces::default();
        let row = EntityId::new(7);
        assert!(places.keep_newest(row, reference(1, 10)));
        assert!(!places.keep_newest(row, reference(1, 1 << OFFSET_BITS)));
        assert!(places.get(row).is_none());
        assert_eq!((places.len(), places.memory_bytes()), (0, 0));

        for generation in 0..GENERATIONS_MAX as u64 {
            assert!(places.keep_newest(EntityId::new(generation), reference(generation, 10)));
        }
        assert!(!places.keep_newest(row, reference(u64::MAX, 10)));
        assert_eq!(places.len(), 0);
        assert!(places.keep_newest(row, reference(u64::MAX, 10)));
        assert_eq!(places.len(), 1);
    }
}
