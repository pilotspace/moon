//! Inverted index for sparse vectors: one posting list per dimension.
//!
//! A document occupies a slot. Removing it only marks the slot, and its
//! entries stay in the posting lists until enough of a list is stale for that
//! list to be swept. So a removal costs the same however long the lists are
//! (amortised), where taking each entry out would shift every list the
//! document is in. A slot is reused only once no list mentions it.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::mem::size_of;

/// Marks a slot whose document is live. Any other value is the number of
/// stale entries the lists still hold for it.
const LIVE: u32 = u32::MAX;

#[derive(Default)]
struct PostingList {
    /// (slot, weight), in insertion order.
    entries: Vec<(u32, f32)>,
    /// How many of them belong to removed documents.
    stale: usize,
}

impl PostingList {
    /// Whether to sweep: when a quarter to a half is stale. The share depends
    /// on the dimension so that dimensions most documents have, whose lists
    /// age together, are not all swept by the same write.
    fn is_due(&self, dim: u32) -> bool {
        self.stale * 64 >= self.entries.len() * (16 + 2 * (dim % 16) as usize)
    }
}

/// Maps dimensions to the documents that have them.
#[derive(Default)]
pub struct InvertedIndex {
    postings: HashMap<u32, PostingList>,
    /// [`LIVE`], or the stale entries left, per slot.
    slots: Vec<u32>,
    /// Slots that no posting list mentions.
    free: Vec<u32>,
    /// Bytes allocated for posting entries.
    entry_bytes: usize,
}

impl InvertedIndex {
    /// Create an empty inverted index.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a document and return its slot and the dimensions it is posted
    /// under. If a dimension is given twice, the last weight counts.
    pub fn insert(&mut self, pairs: &[(u32, f32)]) -> (u32, Box<[u32]>) {
        let slot = self.free.pop().unwrap_or_else(|| {
            self.slots.push(LIVE);
            (self.slots.len() - 1) as u32
        });
        self.slots[slot as usize] = LIVE;
        let mut dims = Vec::with_capacity(pairs.len());
        for &(dim, weight) in pairs {
            let entries = &mut self.postings.entry(dim).or_default().entries;
            // Nothing mentioned the slot before, so an entry for it is the
            // last one.
            match entries.last_mut() {
                Some(last) if last.0 == slot => last.1 = weight,
                _ => {
                    let before = entries.capacity();
                    entries.push((slot, weight));
                    self.entry_bytes += (entries.capacity() - before) * size_of::<(u32, f32)>();
                    dims.push(dim);
                }
            }
        }
        (slot, dims.into_boxed_slice())
    }

    /// Remove the live document in `slot`. `dims` is what
    /// [`insert`](Self::insert) returned for it.
    pub fn remove(&mut self, slot: u32, dims: &[u32]) {
        self.slots[slot as usize] = dims.len() as u32;
        if dims.is_empty() {
            self.free.push(slot);
        }
        for &dim in dims {
            let Some(list) = self.postings.get_mut(&dim) else {
                continue;
            };
            list.stale += 1;
            if !list.is_due(dim) {
                continue;
            }
            let before = list.entries.capacity();
            let (slots, free) = (&mut self.slots, &mut self.free);
            list.entries.retain(|&(slot, _)| {
                let left = &mut slots[slot as usize];
                if *left == LIVE {
                    return true;
                }
                *left -= 1;
                if *left == 0 {
                    free.push(slot);
                }
                false
            });
            list.stale = 0;
            if list.entries.len() < before / 4 {
                list.entries.shrink_to(list.entries.len() * 2);
            }
            let mut kept = list.entries.capacity();
            if list.entries.is_empty() {
                self.postings.remove(&dim);
                kept = 0;
            }
            self.entry_bytes -= (before - kept) * size_of::<(u32, f32)>();
        }
    }

    /// The `top_k` slots with the highest dot product among those `keep`
    /// accepts, best first, equal scores in the order `tie` gives. `keep` is
    /// also asked about removed documents; `tie` is not.
    pub fn dot_product_search(
        &self,
        query: &[(u32, f32)],
        top_k: usize,
        keep: impl Fn(u32) -> bool,
        tie: impl Fn(u32, u32) -> Ordering,
    ) -> Vec<(u32, f32)> {
        if top_k == 0 {
            return Vec::new();
        }
        let mut scores = vec![0.0f32; self.slots.len()];
        let mut seen = vec![false; self.slots.len()];
        let mut touched: Vec<u32> = Vec::new();
        for (dim, query_weight) in query {
            let Some(list) = self.postings.get(dim) else {
                continue;
            };
            for &(slot, weight) in &list.entries {
                let at = slot as usize;
                scores[at] += query_weight * weight;
                if !seen[at] {
                    seen[at] = true;
                    touched.push(slot);
                }
            }
        }

        let mut scored: Vec<(u32, f32)> = touched
            .into_iter()
            .filter(|&slot| keep(slot))
            .map(|slot| (slot, scores[slot as usize]))
            .collect();
        let best_first =
            |a: &(u32, f32), b: &(u32, f32)| b.1.total_cmp(&a.1).then_with(|| tie(a.0, b.0));
        if scored.len() > top_k {
            scored.select_nth_unstable_by(top_k, best_first);
            scored.truncate(top_k);
        }
        scored.sort_unstable_by(best_first);
        scored
    }

    /// Bytes this index has allocated, without walking the lists.
    pub fn resident_bytes(&self) -> usize {
        self.entry_bytes
            + self.postings.capacity() * size_of::<(u32, PostingList)>()
            + (self.slots.capacity() + self.free.capacity()) * size_of::<u32>()
    }

    #[cfg(test)]
    pub(super) fn entry_bytes(&self) -> usize {
        self.entry_bytes
    }

    #[cfg(test)]
    pub(super) fn slot_count(&self) -> usize {
        self.slots.len()
    }

    #[cfg(test)]
    pub(super) fn entry_count(&self) -> usize {
        self.postings.values().map(|p| p.entries.len()).sum()
    }
}
