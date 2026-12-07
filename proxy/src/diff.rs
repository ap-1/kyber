use serde::de::{self, SeqAccess, Visitor};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::HashMap;
use std::fmt;

/// A single result row: column values as text (`None` for SQL NULL).
pub type Row = Vec<Option<String>>;

/// A result column descriptor: `(name, type_oid)`.
pub type ColumnDef = (String, u32);

/// Compact row edit operation matching Kyber's wire edit semantics:
/// - `["r", idx]` — remove row at `idx`
/// - `["a", idx, row]` — insert `row` at `idx`
/// - `["m", from, to]` — move row from `from` to `to`
///
/// Each index is relative to the list as left by all earlier edits in the batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Edit {
    Remove(usize),
    Add(usize, Row),
    Move(usize, usize),
}

impl Serialize for Edit {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Edit::Remove(idx) => {
                let mut seq = serializer.serialize_seq(Some(2))?;
                seq.serialize_element("r")?;
                seq.serialize_element(idx)?;
                seq.end()
            }
            Edit::Add(idx, row) => {
                let mut seq = serializer.serialize_seq(Some(3))?;
                seq.serialize_element("a")?;
                seq.serialize_element(idx)?;
                seq.serialize_element(row)?;
                seq.end()
            }
            Edit::Move(from, to) => {
                let mut seq = serializer.serialize_seq(Some(3))?;
                seq.serialize_element("m")?;
                seq.serialize_element(from)?;
                seq.serialize_element(to)?;
                seq.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for Edit {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EditVisitor;

        impl<'de> Visitor<'de> for EditVisitor {
            type Value = Edit;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a Kyber edit tuple [\"r\", idx], [\"a\", idx, row], or [\"m\", from, to]")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Edit, A::Error> {
                let kind: String = seq
                    .next_element()?
                    .ok_or_else(|| de::Error::invalid_length(0, &self))?;
                match kind.as_str() {
                    "r" => {
                        let idx: usize = seq
                            .next_element()?
                            .ok_or_else(|| de::Error::invalid_length(1, &self))?;
                        Ok(Edit::Remove(idx))
                    }
                    "a" => {
                        let idx: usize = seq
                            .next_element()?
                            .ok_or_else(|| de::Error::invalid_length(1, &self))?;
                        let row: Row = seq
                            .next_element()?
                            .ok_or_else(|| de::Error::invalid_length(2, &self))?;
                        Ok(Edit::Add(idx, row))
                    }
                    "m" => {
                        let from: usize = seq
                            .next_element()?
                            .ok_or_else(|| de::Error::invalid_length(1, &self))?;
                        let to: usize = seq
                            .next_element()?
                            .ok_or_else(|| de::Error::invalid_length(2, &self))?;
                        Ok(Edit::Move(from, to))
                    }
                    other => Err(de::Error::unknown_variant(other, &["r", "a", "m"])),
                }
            }
        }

        deserializer.deserialize_seq(EditVisitor)
    }
}

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

#[inline]
fn fnv1a_update(mut h: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(FNV_PRIME);
    }
    h
}

/// FNV-1a 64-bit row hash matching Kyber's C worker and TypeScript digest:
/// each column is encoded as 4-byte little-endian length + UTF-8 bytes,
/// with SQL NULL encoded as `0xFFFFFFFF` alone.
pub fn hash_row(row: &[Option<String>]) -> u64 {
    let mut h = FNV_OFFSET_BASIS;
    for col in row {
        match col {
            Some(s) => {
                let bytes = s.as_bytes();
                let len = bytes.len() as u32;
                h = fnv1a_update(h, &len.to_le_bytes());
                h = fnv1a_update(h, bytes);
            }
            None => {
                h = fnv1a_update(h, &u32::MAX.to_le_bytes());
            }
        }
    }
    h
}

/// Hash every row in a result set.
pub fn hash_rows(rows: &[Row]) -> Vec<u64> {
    rows.iter().map(|r| hash_row(r)).collect()
}

/// Result digest matching Kyber's format: `<count>:<xor>:<first>:<last>`.
pub fn compute_digest(hashes: &[u64]) -> String {
    let mut xor_all: u64 = 0;
    for &h in hashes {
        xor_all ^= h;
    }
    let first = hashes.first().copied().unwrap_or(0);
    let last = hashes.last().copied().unwrap_or(0);
    format!("{}:{:016x}:{:016x}:{:016x}", hashes.len(), xor_all, first, last)
}

/// Longest strictly increasing subsequence indices (returns a boolean mask of
/// positions in `seq` that stay in place).
fn rising(seq: &[usize]) -> Vec<bool> {
    let n = seq.len();
    if n == 0 {
        return Vec::new();
    }
    let mut tails: Vec<usize> = Vec::new();
    let mut prev: Vec<Option<usize>> = vec![None; n];

    for (i, &val) in seq.iter().enumerate() {
        let mut lo = 0usize;
        let mut hi = tails.len();
        while lo < hi {
            let mid = (lo + hi) >> 1;
            if seq[tails[mid]] < val {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo > 0 {
            prev[i] = Some(tails[lo - 1]);
        }
        if lo == tails.len() {
            tails.push(i);
        } else {
            tails[lo] = i;
        }
    }

    let mut kept = vec![false; n];
    let mut cur = tails.last().copied();
    while let Some(idx) = cur {
        kept[idx] = true;
        cur = prev[idx];
    }
    kept
}

/// Collision-safe row identity with occurrence index for duplicate rows.
#[derive(PartialEq, Eq, Hash)]
struct RowOcc<'a> {
    hash: u64,
    row: &'a [Option<String>],
    occ: usize,
}

/// Compute minimal sequential edits (`["r", i]`, `["a", i, row]`, `["m", from, to]`)
/// turning `old_rows` into `new_rows`.
///
/// Matches Kyber's LIS-based edit semantics:
/// 1. Fast-path returns empty if hashes and rows are identical.
/// 2. Repeated identical rows are matched by occurrence (1st old <-> 1st new, etc.).
/// 3. Removals are emitted from the end so indices stay valid.
/// 4. The longest increasing subsequence of surviving rows stays in place,
///    minimizing `["m", from, to]` move operations.
/// 5. Additions and moves are emitted in target order.
pub fn compute_edits(
    old_rows: &[Row],
    old_hashes: &[u64],
    new_rows: &[Row],
    new_hashes: &[u64],
) -> Vec<Edit> {
    debug_assert_eq!(old_rows.len(), old_hashes.len());
    debug_assert_eq!(new_rows.len(), new_hashes.len());

    // Fast path: identical result set.
    if old_hashes == new_hashes && old_rows == new_rows {
        return Vec::new();
    }

    // Fast path: everything removed.
    if new_rows.is_empty() {
        return (0..old_rows.len()).rev().map(Edit::Remove).collect();
    }

    // Fast path: starting from empty.
    if old_rows.is_empty() {
        return new_rows
            .iter()
            .enumerate()
            .map(|(i, r)| Edit::Add(i, r.clone()))
            .collect();
    }

    // Assign occurrence numbers to old and new rows.
    let mut old_seen: HashMap<(u64, &[Option<String>]), usize> = HashMap::with_capacity(old_rows.len());
    let mut old_occs: Vec<RowOcc<'_>> = Vec::with_capacity(old_rows.len());
    for (row, &hash) in old_rows.iter().zip(old_hashes.iter()) {
        let entry = old_seen.entry((hash, row.as_slice())).or_insert(0);
        let occ = *entry;
        *entry += 1;
        old_occs.push(RowOcc {
            hash,
            row: row.as_slice(),
            occ,
        });
    }

    let mut new_seen: HashMap<(u64, &[Option<String>]), usize> = HashMap::with_capacity(new_rows.len());
    let mut in_new: HashMap<RowOcc<'_>, usize> = HashMap::with_capacity(new_rows.len());
    for (idx, (row, &hash)) in new_rows.iter().zip(new_hashes.iter()).enumerate() {
        let entry = new_seen.entry((hash, row.as_slice())).or_insert(0);
        let occ = *entry;
        *entry += 1;
        in_new.insert(
            RowOcc {
                hash,
                row: row.as_slice(),
                occ,
            },
            idx,
        );
    }

    let mut edits: Vec<Edit> = Vec::new();

    // 1. Removals from the end so earlier indices remain unchanged.
    for i in (0..old_occs.len()).rev() {
        if !in_new.contains_key(&old_occs[i]) {
            edits.push(Edit::Remove(i));
        }
    }

    // 2. Build the list of surviving rows as their target new indices.
    let mut cur: Vec<usize> = Vec::with_capacity(new_rows.len());
    let mut has_old: Vec<bool> = vec![false; new_rows.len()];
    for occ in &old_occs {
        if let Some(&new_idx) = in_new.get(occ) {
            cur.push(new_idx);
            has_old[new_idx] = true;
        }
    }

    // 3. Mark the longest increasing subsequence of surviving rows as already placed.
    let mut placed = vec![false; new_rows.len()];
    let lis = rising(&cur);
    for (pos, &stays) in lis.iter().enumerate() {
        if stays {
            placed[cur[pos]] = true;
        }
    }

    // 4. Walk each new position in order: add, pull moved row here, or push unplaced rows past.
    for i in 0..new_rows.len() {
        if !has_old[i] {
            cur.insert(i, i);
            placed[i] = true;
            edits.push(Edit::Add(i, new_rows[i].clone()));
            continue;
        }
        if !placed[i] {
            placed[i] = true;
            if cur[i] != i {
                let j = cur[i + 1..]
                    .iter()
                    .position(|&x| x == i)
                    .expect("surviving row must exist in cur")
                    + (i + 1);
                cur.remove(j);
                cur.insert(i, i);
                edits.push(Edit::Move(j, i));
                continue;
            }
        }
        while cur[i] != i {
            let other = cur.remove(i);
            let mut to = i;
            while to < cur.len() && !(placed[cur[to]] && cur[to] > other) {
                to += 1;
            }
            cur.insert(to, other);
            placed[other] = true;
            edits.push(Edit::Move(i, to));
        }
    }

    edits
}

/// Apply a sequence of Kyber edits to `rows` in place (mirrors `kybersql/src/live.ts`).
pub fn apply_edits(rows: &mut Vec<Row>, edits: &[Edit]) -> Result<(), String> {
    for edit in edits {
        match edit {
            Edit::Remove(idx) => {
                if *idx >= rows.len() {
                    return Err(format!("remove index {} out of bounds (len {})", idx, rows.len()));
                }
                rows.remove(*idx);
            }
            Edit::Add(idx, row) => {
                if *idx > rows.len() {
                    return Err(format!("add index {} out of bounds (len {})", idx, rows.len()));
                }
                rows.insert(*idx, row.clone());
            }
            Edit::Move(from, to) => {
                if *from >= rows.len() || *to >= rows.len() {
                    return Err(format!(
                        "move ({} -> {}) out of bounds (len {})",
                        from,
                        to,
                        rows.len()
                    ));
                }
                let item = rows.remove(*from);
                rows.insert(*to, item);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(vals: &[Option<&str>]) -> Row {
        vals.iter().map(|v| v.map(|s| s.to_string())).collect()
    }

    fn verify(old: &[Row], new: &[Row]) -> Vec<Edit> {
        let oh = hash_rows(old);
        let nh = hash_rows(new);
        let edits = compute_edits(old, &oh, new, &nh);
        let mut rebuilt = old.to_vec();
        apply_edits(&mut rebuilt, &edits).expect("edits must apply cleanly");
        assert_eq!(rebuilt, new, "rebuilt rows did not match target; edits={edits:?}");
        edits
    }

    #[test]
    fn unchanged_produces_no_edits() {
        let rows = vec![r(&[Some("1"), Some("a")]), r(&[Some("2"), None])];
        let edits = verify(&rows, &rows);
        assert!(edits.is_empty());
    }

    #[test]
    fn add_and_remove_rows() {
        let old = vec![
            r(&[Some("1"), Some("alice")]),
            r(&[Some("2"), Some("bob")]),
            r(&[Some("3"), Some("carol")]),
        ];
        let new = vec![
            r(&[Some("1"), Some("alice")]),
            r(&[Some("3"), Some("carol")]),
            r(&[Some("4"), Some("dave")]),
        ];
        let edits = verify(&old, &new);
        assert_eq!(
            edits,
            vec![
                Edit::Remove(1),
                Edit::Add(2, r(&[Some("4"), Some("dave")])),
            ]
        );
    }

    #[test]
    fn single_move_to_front_or_back_is_one_edit() {
        let rows: Vec<Row> = (0..6).map(|i| r(&[Some(&i.to_string())])).collect();
        // Move last to front
        let mut to_front = rows.clone();
        let last = to_front.pop().unwrap();
        to_front.insert(0, last);
        let edits = verify(&rows, &to_front);
        assert_eq!(edits, vec![Edit::Move(5, 0)]);

        // Move first to back
        let mut to_back = rows.clone();
        let first = to_back.remove(0);
        to_back.push(first);
        let edits = verify(&rows, &to_back);
        assert_eq!(edits, vec![Edit::Move(0, 5)]);
    }

    #[test]
    fn duplicate_rows_handled_accurately() {
        let a = r(&[Some("dup"), Some("x")]);
        let b = r(&[Some("other"), None]);
        let c = r(&[Some("dup"), Some("x")]);

        // [A, B, A] -> [A, A, A] (adds one A, removes B)
        let old = vec![a.clone(), b.clone(), a.clone()];
        let new = vec![a.clone(), c.clone(), a.clone()];
        let edits = verify(&old, &new);
        assert_eq!(edits.len(), 2);

        // [A, A, B] -> [B, A] (removes one A, keeps one A and moves or keeps order)
        let old2 = vec![a.clone(), a.clone(), b.clone()];
        let new2 = vec![b.clone(), a.clone()];
        verify(&old2, &new2);
    }

    #[test]
    fn null_differs_from_empty_string() {
        let null_row = r(&[None]);
        let empty_row = r(&[Some("")]);
        assert_ne!(hash_row(&null_row), hash_row(&empty_row));
        let edits = verify(&[null_row], &[empty_row.clone()]);
        assert_eq!(edits, vec![Edit::Remove(0), Edit::Add(0, empty_row)]);
    }

    #[test]
    fn edit_json_wire_format_matches_kyber() {
        let edits = vec![
            Edit::Remove(2),
            Edit::Add(0, r(&[Some("hi"), None])),
            Edit::Move(3, 1),
        ];
        let json = serde_json::to_string(&edits).unwrap();
        assert_eq!(json, r#"[["r",2],["a",0,["hi",null]],["m",3,1]]"#);
        let parsed: Vec<Edit> = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, edits);
    }

    #[test]
    fn deterministic_fuzz_permutations_and_mutations() {
        // Simple xorshift64 PRNG so no extra crate is needed.
        let mut seed: u64 = 0x1234_5678_9abc_def0;
        let mut next = || -> usize {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as usize
        };

        let vocab: Vec<Row> = vec![
            r(&[Some("a"), Some("1")]),
            r(&[Some("b"), None]),
            r(&[Some("c"), Some("")]),
            r(&[Some("d"), Some("4")]),
            r(&[Some("e"), Some("5")]),
            r(&[None, None]),
        ];

        for _ in 0..300 {
            let old_len = next() % 14;
            let new_len = next() % 14;
            let old: Vec<Row> = (0..old_len).map(|_| vocab[next() % vocab.len()].clone()).collect();
            let new: Vec<Row> = (0..new_len).map(|_| vocab[next() % vocab.len()].clone()).collect();
            verify(&old, &new);
        }
    }
}
