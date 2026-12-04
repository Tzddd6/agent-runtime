use std::collections::HashMap;

/// An indexed min-heap. Updating a hot note never leaves stale heap entries.
#[derive(Default)]
pub(crate) struct EvictionHeap {
    entries: Vec<(u64, u64, String)>,
    positions: HashMap<String, usize>,
}

impl EvictionHeap {
    fn swap(&mut self, a: usize, b: usize) {
        self.entries.swap(a, b);
        *self.positions.get_mut(&self.entries[a].2).unwrap() = a;
        *self.positions.get_mut(&self.entries[b].2).unwrap() = b;
    }

    fn fix(&mut self, mut i: usize) {
        while i > 0 && self.entries[i] < self.entries[(i - 1) / 2] {
            self.swap(i, (i - 1) / 2);
            i = (i - 1) / 2;
        }
        loop {
            let left = 2 * i + 1;
            if left >= self.entries.len() {
                break;
            }
            let right = left + 1;
            let child = if right < self.entries.len() && self.entries[right] < self.entries[left] {
                right
            } else {
                left
            };
            if self.entries[i] <= self.entries[child] {
                break;
            }
            self.swap(i, child);
            i = child;
        }
    }

    pub fn set(&mut self, id: &str, score: u64, order: u64) {
        if let Some(&i) = self.positions.get(id) {
            self.entries[i].0 = score;
            self.fix(i);
        } else {
            let i = self.entries.len();
            self.entries.push((score, order, id.to_owned()));
            self.positions.insert(id.to_owned(), i);
            self.fix(i);
        }
    }

    pub fn first(&self) -> Option<&str> {
        self.entries.first().map(|entry| entry.2.as_str())
    }

    pub fn remove(&mut self, id: &str) {
        if let Some(i) = self.positions.remove(id) {
            self.entries.swap_remove(i);
            if i < self.entries.len() {
                *self.positions.get_mut(&self.entries[i].2).unwrap() = i;
                self.fix(i);
            }
        }
    }
}
