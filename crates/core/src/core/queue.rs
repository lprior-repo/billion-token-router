use super::{Hasher, RequestId, SessionId};
use hashlink::LinkedHashMap;
use std::collections::VecDeque;

/// Where a waiter could run: bit 0 is the cloud, then one bit per card. It
/// stays fixed while the request waits, so a wake skips whole lanes at once.
pub(super) type Class = u8;
const LANES: usize = 8;
const EVERY_LANE: [bool; LANES] = [true; LANES];

// A worker is a cache identity, not an extra turn. Unattributed clients
// share one bucket. Only a successful grant moves a root to the back.
// Inside a root, `seq` restores arrival order across the lanes.
#[derive(Debug, Default)]
struct Lanes([VecDeque<(u64, RequestId)>; LANES]);

impl Lanes {
    fn is_empty(&self) -> bool {
        self.0.iter().all(VecDeque::is_empty)
    }

    // Arrival order across the chosen lanes, without visiting any other lane.
    fn ordered(&self, pick: [bool; LANES]) -> impl Iterator<Item = (usize, usize, RequestId)> {
        let mut live = [0usize; LANES];
        let mut n = 0;
        for (lane, q) in self.0.iter().enumerate() {
            if pick[lane] && !q.is_empty() {
                live[n] = lane;
                n += 1;
            }
        }
        let mut at = [0usize; LANES];
        std::iter::from_fn(move || {
            let lane = live[..n]
                .iter()
                .copied()
                .filter_map(|l| Some((l, self.0[l].get(at[l])?.0)))
                .min_by_key(|&(_, seq)| seq)?
                .0;
            let index = at[lane];
            at[lane] += 1;
            Some((lane, index, self.0[lane][index].1))
        })
    }

    fn oldest(&self) -> Option<(usize, RequestId)> {
        self.ordered(EVERY_LANE)
            .next()
            .map(|(lane, _, id)| (lane, id))
    }
}

fn serving(free: Class) -> [bool; LANES] {
    std::array::from_fn(|lane| lane as Class & free != 0)
}

#[derive(Debug, Default)]
pub(super) struct Queue {
    roots: LinkedHashMap<Option<SessionId>, Lanes, Hasher>,
    len: usize,
    seq: u64,
}

pub(super) struct Grant<T> {
    pub(super) root: Option<SessionId>,
    pub(super) id: RequestId,
    pub(super) value: T,
    lane: usize,
    index: usize,
}

impl Queue {
    pub(super) fn len(&self) -> usize {
        self.len
    }
    pub(super) fn roots(&self) -> usize {
        self.roots.len()
    }
    pub(super) fn iter(&self) -> impl Iterator<Item = &RequestId> {
        self.roots
            .values()
            .flat_map(|l| l.0.iter().flatten().map(|(_, id)| id))
    }

    // The oldest waiter of each lane: the only ones a wait limit reaches next.
    pub(super) fn fronts(&self) -> impl Iterator<Item = RequestId> + '_ {
        self.roots
            .values()
            .flat_map(|l| l.0.iter().filter_map(|q| q.front().map(|&(_, id)| id)))
    }

    pub(super) fn push(&mut self, root: &Option<SessionId>, class: Class, id: RequestId) {
        self.seq += 1;
        let entry = (self.seq, id);
        let lane = usize::from(class) % LANES;
        // Entry::or_insert would move an existing root on every arrival.
        if let Some(lanes) = self.roots.get_mut(root) {
            lanes.0[lane].push_back(entry);
        } else {
            let mut lanes = Lanes::default();
            lanes.0[lane].push_back(entry);
            self.roots.insert(root.clone(), lanes);
        }
        self.len += 1;
    }

    pub(super) fn cancel(&mut self, root: &Option<SessionId>, id: RequestId) {
        let Some(lanes) = self.roots.get_mut(root) else {
            return;
        };
        for lane in &mut lanes.0 {
            if let Some(i) = lane.iter().position(|&(_, job)| job == id) {
                lane.remove(i);
                self.len -= 1;
                break;
            }
        }
        if lanes.is_empty() {
            self.roots.remove(root);
        }
    }

    pub(super) fn expire(&mut self, mut expired: impl FnMut(RequestId) -> bool) {
        self.roots.retain_with_order(|_, lanes| {
            // Each enqueue starts a new wait. Stop at the oldest survivor.
            while let Some((lane, id)) = lanes.oldest()
                && expired(id)
            {
                lanes.0[lane].pop_front();
                self.len -= 1;
            }
            !lanes.is_empty()
        });
    }

    // FIFO among the waiters `free` could serve. Others are never visited.
    pub(super) fn select<T>(
        &self,
        free: Class,
        choose: impl Fn(RequestId) -> Option<T>,
    ) -> Option<Grant<T>> {
        let pick = serving(free);
        self.roots.iter().find_map(|(root, lanes)| {
            lanes.ordered(pick).find_map(|(lane, index, id)| {
                choose(id).map(|value| Grant {
                    root: root.clone(),
                    id,
                    value,
                    lane,
                    index,
                })
            })
        })
    }

    pub(super) fn grant<T>(&mut self, grant: &Grant<T>) {
        if let Some(lanes) = self.roots.to_back(&grant.root) {
            let removed = lanes.0[grant.lane].remove(grant.index);
            debug_assert_eq!(removed.map(|(_, id)| id), Some(grant.id));
            self.len -= 1;
            if lanes.is_empty() {
                self.roots.remove(&grant.root);
            }
        }
    }
}
