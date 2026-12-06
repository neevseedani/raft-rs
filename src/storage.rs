//! In-memory Raft log with optional snapshot prefix.

use crate::types::{Entry, LogIndex, Term};

#[derive(Debug, Clone, Default)]
pub struct LogStore {
    /// Entries after the snapshot. First entry index is `last_included_index + 1`.
    entries: Vec<Entry>,
    last_included_index: LogIndex,
    last_included_term: Term,
    /// Opaque state-machine snapshot bytes.
    snapshot: Vec<u8>,
}

impl LogStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn last_included_index(&self) -> LogIndex {
        self.last_included_index
    }

    pub fn last_included_term(&self) -> Term {
        self.last_included_term
    }

    pub fn snapshot_data(&self) -> &[u8] {
        &self.snapshot
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn last_index(&self) -> LogIndex {
        self.entries
            .last()
            .map(|e| e.index)
            .unwrap_or(self.last_included_index)
    }

    pub fn last_term(&self) -> Term {
        self.entries
            .last()
            .map(|e| e.term)
            .unwrap_or(self.last_included_term)
    }

    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        if index == self.last_included_index {
            return Some(self.last_included_term);
        }
        if index < self.last_included_index {
            return None;
        }
        let offset = (index - self.last_included_index - 1) as usize;
        self.entries.get(offset).map(|e| e.term)
    }

    pub fn entry_at(&self, index: LogIndex) -> Option<&Entry> {
        if index <= self.last_included_index {
            return None;
        }
        let offset = (index - self.last_included_index - 1) as usize;
        self.entries.get(offset)
    }

    pub fn append(&mut self, entry: Entry) {
        debug_assert_eq!(entry.index, self.last_index() + 1);
        self.entries.push(entry);
    }

    /// Truncate conflicting suffix starting at `from_index`, then append `entries`.
    pub fn truncate_and_append(&mut self, from_index: LogIndex, entries: &[Entry]) {
        if from_index <= self.last_included_index {
            // Should not overwrite snapshotted prefix via AppendEntries; snapshot path handles that.
            return;
        }
        let offset = (from_index - self.last_included_index - 1) as usize;
        if offset < self.entries.len() {
            self.entries.truncate(offset);
        }
        for e in entries {
            self.entries.push(e.clone());
        }
    }

    pub fn entries_from(&self, from_index: LogIndex, limit: usize) -> Vec<Entry> {
        if from_index <= self.last_included_index {
            return Vec::new();
        }
        let offset = (from_index - self.last_included_index - 1) as usize;
        if offset >= self.entries.len() {
            return Vec::new();
        }
        self.entries[offset..].iter().take(limit).cloned().collect()
    }

    /// Compact: drop entries through `last_included_index` and store snapshot bytes.
    pub fn install_snapshot(
        &mut self,
        last_included_index: LogIndex,
        last_included_term: Term,
        data: Vec<u8>,
    ) {
        if last_included_index < self.last_included_index {
            return;
        }
        // Drop entries covered by the snapshot.
        if last_included_index >= self.last_index() {
            self.entries.clear();
        } else if last_included_index > self.last_included_index {
            let drop_count = (last_included_index - self.last_included_index) as usize;
            if drop_count <= self.entries.len() {
                self.entries.drain(..drop_count);
            } else {
                self.entries.clear();
            }
        }
        self.last_included_index = last_included_index;
        self.last_included_term = last_included_term;
        self.snapshot = data;
    }

    /// Compact our own log after applying up to `index` with snapshot bytes.
    pub fn compact_to(&mut self, index: LogIndex, term: Term, data: Vec<u8>) {
        self.install_snapshot(index, term, data);
    }

    /// First index of a given term in the remaining log, if any.
    pub fn first_index_of_term(&self, term: Term) -> Option<LogIndex> {
        self.entries
            .iter()
            .find(|e| e.term == term)
            .map(|e| e.index)
    }
}
