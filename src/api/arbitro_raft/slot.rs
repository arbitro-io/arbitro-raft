//! Slots — where a writer waits for its entry to be committed.
//!
//! Like `oneshot::channel`, without an allocation per write: the raft task
//! stores the answer in an atomic and wakes the writer.
//!
//! A slot is of one writer from [`SlotRegistry::lease`] until that writer
//! calls [`SlotRegistry::release`]. The top two bits of `state` say how far it
//! is, the rest belongs to them:
//!
//! | tag             | rest       |                                          |
//! |-----------------|------------|------------------------------------------|
//! | `WAITING` (0)   | generation | the writer waits                         |
//! | `COMMITTED`     | `LogIndex` | answered                                 |
//! | `NOT_LEADER`    |            | answered: it was not committed           |
//! | `FREE`          | generation | nobody's                                 |
//!
//! A writer that gave up leaves its proposal behind. The generation tells that
//! one from the writer that has the slot next.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use futures::task::AtomicWaker;

use crate::{LogIndex, RaftError};

const COMMITTED: u64 = 1 << 62;
const NOT_LEADER: u64 = 2 << 62;
const FREE: u64 = 3 << 62;
const TAG: u64 = 3 << 62;

#[repr(C, align(64))]
struct Slot {
    state: AtomicU64,
    waker: AtomicWaker,
}

/// Opaque identifier for a leased notification slot: the arena index, and
/// which of its leases this is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotId(u64);

impl SlotId {
    #[inline]
    fn new(index: u32, generation: u32) -> Self {
        Self(((generation as u64) << 32) | index as u64)
    }

    #[inline]
    fn index(self) -> usize {
        (self.0 as u32) as usize
    }

    #[inline]
    fn generation(self) -> u32 {
        (self.0 >> 32) as u32
    }

    /// Encode as a raw u64, e.g. for storing alongside other wire data.
    #[allow(dead_code)] // symmetric public codec kept alongside `from_u64`
    pub fn to_u64(self) -> u64 {
        self.0
    }

    /// Decode a `SlotId` previously produced by [`SlotId::to_u64`].
    #[allow(dead_code)] // symmetric public codec kept alongside `to_u64`
    pub fn from_u64(v: u64) -> Self {
        Self(v)
    }

    /// The state of the slot while its writer waits.
    #[inline]
    fn waiting(self) -> u64 {
        self.generation() as u64
    }
}

#[repr(align(64))]
struct AlignedCursor {
    value: AtomicU64,
}

pub(crate) struct SlotRegistry {
    arena: Box<[Slot]>,
    cursor: AlignedCursor,
}

impl SlotRegistry {
    pub fn new(capacity: usize) -> Arc<Self> {
        let free = || Slot {
            state: AtomicU64::new(FREE),
            waker: AtomicWaker::new(),
        };
        Arc::new(Self {
            arena: std::iter::repeat_with(free).take(capacity).collect(),
            cursor: AlignedCursor {
                value: AtomicU64::new(0),
            },
        })
    }

    /// `None`: every slot has a writer.
    #[inline]
    pub fn lease(&self) -> Option<SlotId> {
        let cap = self.arena.len() as u64;
        let start = self.cursor.value.fetch_add(1, Ordering::Relaxed);
        (0..cap).find_map(|i| {
            let index = (start.wrapping_add(i) % cap) as u32;
            let state = &self.arena[index as usize].state;
            let free = state.load(Ordering::Relaxed);
            if free & TAG != FREE {
                return None;
            }
            let id = SlotId::new(index, (free as u32).wrapping_add(1));
            state
                .compare_exchange(free, id.waiting(), Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
                .then_some(id)
        })
    }

    /// Give a slot back, once, by the writer that leased it.
    #[inline]
    pub fn release(&self, id: SlotId) {
        let state = &self.arena[id.index()].state;
        state.store(FREE | id.waiting(), Ordering::Release);
    }

    /// The answer, if there is one. Only for the writer that has the slot.
    #[inline]
    pub(super) fn answer(&self, id: SlotId) -> Option<Result<LogIndex, RaftError>> {
        let state = self.arena[id.index()].state.load(Ordering::Acquire);
        match state & TAG {
            COMMITTED => Some(Ok(LogIndex(state & !TAG))),
            NOT_LEADER => Some(Err(RaftError::NotLeader { leader_hint: None })),
            _ => None,
        }
    }

    #[inline]
    pub(super) fn waker(&self, id: SlotId) -> &AtomicWaker {
        &self.arena[id.index()].waker
    }

    /// Whether the writer still waits, or gave up.
    #[inline]
    pub(super) fn is_waiting(&self, id: SlotId) -> bool {
        self.arena[id.index()].state.load(Ordering::Acquire) == id.waiting()
    }

    #[inline]
    pub(super) fn notify_committed(&self, id: SlotId, index: LogIndex) {
        debug_assert!(index.0 & TAG == 0, "LogIndex exceeds encodable range");
        self.notify(id, COMMITTED | (index.0 & !TAG));
    }

    #[inline]
    pub(super) fn notify_error(&self, id: SlotId) {
        self.notify(id, NOT_LEADER);
    }

    #[inline]
    fn notify(&self, id: SlotId, answer: u64) {
        let slot = &self.arena[id.index()];
        let told =
            slot.state
                .compare_exchange(id.waiting(), answer, Ordering::AcqRel, Ordering::Relaxed);
        if told.is_ok() {
            slot.waker.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slot_is_taken_until_its_writer_has_read_the_answer() {
        let slots = SlotRegistry::new(1);
        let first = slots.lease().expect("it is free");
        slots.notify_committed(first, LogIndex(7));
        assert!(
            slots.lease().is_none(),
            "the next one would get the answer of the first"
        );
        assert!(matches!(slots.answer(first), Some(Ok(LogIndex(7)))));
        slots.release(first);
        assert!(slots.lease().is_some());
    }

    #[test]
    fn an_answer_does_not_reach_the_next_writer() {
        let slots = SlotRegistry::new(1);
        let gone = slots.lease().expect("it is free");
        slots.release(gone);
        slots.notify_committed(gone, LogIndex(7));
        let next = slots.lease().expect("it is free again");
        slots.notify_error(gone);
        assert!(slots.answer(next).is_none());
        assert_eq!(
            (slots.is_waiting(gone), slots.is_waiting(next)),
            (false, true)
        );
    }
}
