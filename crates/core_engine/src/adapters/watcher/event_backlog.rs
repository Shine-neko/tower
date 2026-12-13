//! Worker-side queue that lets the watcher drop redundant `Modify` events.
//!
//! # Decision: absorb queued duplicates into the modification being processed
//!
//! Processing a `Modify` reads and hashes the whole file. Writers emit one
//! notification per `write()` call, so a file written in N chunks queues N
//! modifications and costs N full reads: O(size²) for one file. A build that
//! writes large artifacts under the workspace keeps the watcher busy for
//! minutes after it finished.
//!
//! When the worker processes a `Modify`, every `Modify` of the same path
//! already queued behind it reports a write that happened before the file was
//! read, so the read covered it. Those duplicates are absorbed: dropped from
//! the queue once the processed one succeeded. The processed event keeps its
//! place, so the order in which different files are published is unchanged.
//!
//! # Trade-off
//!
//! Absorption stops at the first queued control message (barrier, catch-up,
//! shutdown) and at the first create, delete or rename of the path or of one
//! of its ancestors: past those, events keep their one-at-a-time processing.
#![forbid(unsafe_code)]

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};

use super::event_processor::WatchEvent;

/// Most messages moved from the channel into the backlog per processed event,
/// so a writer faster than the worker cannot keep it draining forever.
pub(super) const MAX_DRAIN: usize = 1024;

/// A queued worker message, seen through the event it carries, if any.
pub(super) trait BacklogItem {
    fn event(&self) -> Option<&WatchEvent>;
}

struct Entry<M> {
    message: M,
    absorbed: bool,
}

pub(super) struct EventBacklog<M> {
    queue: VecDeque<Entry<M>>,
    /// Live (not absorbed) queued `Modify` events per path.
    modifies: HashMap<PathBuf, usize>,
}

impl<M> Default for EventBacklog<M> {
    fn default() -> Self {
        Self {
            queue: VecDeque::new(),
            modifies: HashMap::new(),
        }
    }
}

impl<M: BacklogItem> EventBacklog<M> {
    pub(super) fn extend(&mut self, messages: impl IntoIterator<Item = M>) {
        for message in messages {
            if let Some(WatchEvent::Modify(path)) = message.event() {
                *self.modifies.entry(path.clone()).or_default() += 1;
            }
            self.queue.push_back(Entry {
                message,
                absorbed: false,
            });
        }
    }

    /// The next live message, skipping absorbed ones.
    pub(super) fn pop(&mut self) -> Option<M> {
        while let Some(entry) = self.queue.pop_front() {
            if entry.absorbed {
                continue;
            }
            if let Some(WatchEvent::Modify(path)) = entry.message.event() {
                release(&mut self.modifies, path, 1);
            }
            return Some(entry.message);
        }
        None
    }

    /// After a `Modify` of `path` was processed, drop the queued `Modify`
    /// events of that path its read already covered. Returns how many.
    pub(super) fn absorb_duplicates(&mut self, path: &Path) -> usize {
        if !self.modifies.contains_key(path) {
            return 0;
        }
        let mut absorbed = 0;
        for entry in self.queue.iter_mut().filter(|entry| !entry.absorbed) {
            match entry.message.event() {
                None => break,
                Some(WatchEvent::Modify(queued)) => {
                    if queued == path {
                        entry.absorbed = true;
                        absorbed += 1;
                    }
                }
                Some(WatchEvent::Create(other) | WatchEvent::Delete(other)) => {
                    if path.starts_with(other) {
                        break;
                    }
                }
                Some(WatchEvent::Rename { from, to }) => {
                    if path.starts_with(from) || path.starts_with(to) {
                        break;
                    }
                }
            }
        }
        release(&mut self.modifies, path, absorbed);
        absorbed
    }
}

fn release(counts: &mut HashMap<PathBuf, usize>, path: &Path, by: usize) {
    if by == 0 {
        return;
    }
    if let Some(count) = counts.get_mut(path) {
        *count -= by;
        if *count == 0 {
            counts.remove(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq)]
    enum Message {
        Event(WatchEvent),
        Barrier,
    }

    impl BacklogItem for Message {
        fn event(&self) -> Option<&WatchEvent> {
            match self {
                Self::Event(event) => Some(event),
                Self::Barrier => None,
            }
        }
    }

    fn modify(path: &str) -> Message {
        Message::Event(WatchEvent::Modify(PathBuf::from(path)))
    }

    fn create(path: &str) -> Message {
        Message::Event(WatchEvent::Create(PathBuf::from(path)))
    }

    fn delete(path: &str) -> Message {
        Message::Event(WatchEvent::Delete(PathBuf::from(path)))
    }

    fn rename(from: &str, to: &str) -> Message {
        Message::Event(WatchEvent::Rename {
            from: PathBuf::from(from),
            to: PathBuf::from(to),
        })
    }

    fn backlog(messages: Vec<Message>) -> EventBacklog<Message> {
        let mut backlog = EventBacklog::default();
        backlog.extend(messages);
        backlog
    }

    fn drain(backlog: &mut EventBacklog<Message>) -> Vec<Message> {
        std::iter::from_fn(|| backlog.pop()).collect()
    }

    #[test]
    fn queued_duplicates_are_absorbed_and_other_files_keep_their_order() {
        // `a` was just processed; `b` must still come before anything else.
        let mut queued = backlog(vec![modify("/w/a"), modify("/w/b"), modify("/w/a")]);
        assert_eq!(queued.absorb_duplicates(Path::new("/w/a")), 2);
        assert_eq!(drain(&mut queued), vec![modify("/w/b")]);
    }

    #[test]
    fn nothing_is_absorbed_past_a_control_message() {
        let mut queued = backlog(vec![modify("/w/a"), Message::Barrier, modify("/w/a")]);
        assert_eq!(queued.absorb_duplicates(Path::new("/w/a")), 1);
        assert_eq!(drain(&mut queued), vec![Message::Barrier, modify("/w/a")]);
    }

    #[test]
    fn nothing_is_absorbed_past_a_structural_event_on_the_path_or_an_ancestor() {
        for structural in [
            create("/w/a"),
            delete("/w/a"),
            delete("/w"),
            rename("/w/a", "/w/b"),
            rename("/w/b", "/w/a"),
            rename("/w", "/x"),
        ] {
            let mut queued = backlog(vec![modify("/w/a"), structural, modify("/w/a")]);
            assert_eq!(queued.absorb_duplicates(Path::new("/w/a")), 1);
            assert_eq!(drain(&mut queued).len(), 2);
        }
    }

    #[test]
    fn structural_events_on_unrelated_paths_do_not_stop_absorption() {
        let mut queued = backlog(vec![
            create("/w/ab"),
            rename("/w/c", "/w/d"),
            delete("/w/a/b"),
            modify("/w/a"),
        ]);
        assert_eq!(queued.absorb_duplicates(Path::new("/w/a")), 1);
        assert_eq!(drain(&mut queued).len(), 3);
    }

    #[test]
    fn absorbed_entries_are_not_absorbed_twice_and_counts_stay_consistent() {
        let mut queued = backlog(vec![modify("/w/a"), modify("/w/a")]);
        assert_eq!(queued.absorb_duplicates(Path::new("/w/a")), 2);
        assert_eq!(queued.absorb_duplicates(Path::new("/w/a")), 0);
        queued.extend(vec![modify("/w/a")]);
        assert_eq!(queued.absorb_duplicates(Path::new("/w/a")), 1);
        assert!(queued.pop().is_none());
        assert!(queued.modifies.is_empty());
    }

    #[test]
    fn popping_a_live_modify_releases_its_count() {
        let mut queued = backlog(vec![modify("/w/a")]);
        assert_eq!(queued.pop(), Some(modify("/w/a")));
        assert_eq!(queued.absorb_duplicates(Path::new("/w/a")), 0);
        assert!(queued.modifies.is_empty());
    }
}
