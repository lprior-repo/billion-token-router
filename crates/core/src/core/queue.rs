use super::{Hasher, RequestId, SessionId};
use hashlink::LinkedHashMap;
use indexmap::IndexMap;

/// Where a waiter could run: bit 0 is the cloud, then one bit per card. It
/// stays fixed while the request waits, so a wake skips whole lanes at once.
pub(super) type Class = u8;
/// Only the cloud: what a permit can start.
pub(super) const CLOUD: Class = 1;
const LANES: usize = 8;
const END: usize = usize::MAX;

/// What `expire` learns about a waiter. A lane is in wait order, so a
/// `Young` one ends its lane.
pub(super) enum Age {
    Expired,
    Young,
    /// Keeps its place but waits on no clock, such as a granted request.
    Held,
}

#[derive(Debug, Clone, Copy)]
struct List {
    first: usize,
    last: usize,
    swept: u64,
    resume: usize,
}

impl List {
    const EMPTY: Self = Self {
        first: END,
        last: END,
        swept: 0,
        resume: END,
    };
}

// A worker is a cache identity, not an extra turn. Unattributed clients
// share one bucket. Only a successful grant moves a root to the back.
// Inside a root, `seq` restores arrival order across the lanes.
#[derive(Debug)]
struct Bucket([List; LANES]);

type SweepResult<T> = Option<(
    Option<SessionId>,
    RequestId,
    usize,
    T,
    [usize; LANES],
    Class,
)>;

impl Bucket {
    fn is_empty(&self) -> bool {
        self.0.iter().all(|l| l.first == END)
    }
}

#[derive(Debug, Clone, Copy)]
struct Node {
    id: RequestId,
    seq: u64,
    lane: usize,
    prev: usize,
    next: usize,
}

#[derive(Debug, Default)]
pub(super) struct Queue {
    roots: LinkedHashMap<Option<SessionId>, Bucket, Hasher>,
    slots: Vec<Node>,
    index: IndexMap<RequestId, usize, Hasher>,
    free: Option<usize>,
    seq: u64,
    epoch: u64,
}

// The lane whose cursor has waited longest.
fn oldest(slots: &[Node], at: &[usize; LANES]) -> Option<usize> {
    (0..LANES)
        .filter(|&lane| at[lane] != END)
        .min_by_key(|&lane| slots[at[lane]].seq)
}

fn unlink(slots: &mut [Node], free: &mut Option<usize>, bucket: &mut Bucket, i: usize) {
    let Node {
        lane, prev, next, ..
    } = slots[i];
    let list = &mut bucket.0[lane];
    if prev == END {
        list.first = next;
    } else {
        slots[prev].next = next;
    }
    if next == END {
        list.last = prev;
    } else {
        slots[next].prev = prev;
    }
    slots[i].next = free.replace(i).unwrap_or(END);
}

impl Queue {
    pub(super) fn len(&self) -> usize {
        self.index.len()
    }

    pub(super) fn roots(&self) -> usize {
        self.roots.len()
    }

    fn lane(&self, first: usize) -> impl Iterator<Item = &RequestId> {
        std::iter::successors((first != END).then_some(first), |&i| {
            let next = self.slots[i].next;
            (next != END).then_some(next)
        })
        .map(|i| &self.slots[i].id)
    }

    // Arrival order across the lanes under these cursors.
    fn merged(&self, mut at: [usize; LANES]) -> impl Iterator<Item = (usize, &RequestId)> {
        std::iter::from_fn(move || {
            let lane = oldest(&self.slots, &at)?;
            let i = at[lane];
            at[lane] = self.slots[i].next;
            Some((i, &self.slots[i].id))
        })
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &RequestId> {
        self.roots
            .values()
            .flat_map(|b| b.0.iter().flat_map(|l| self.lane(l.first)))
    }

    /// Each lane apart, oldest first: only its oldest can hit a wait limit next.
    pub(super) fn lanes(&self) -> impl Iterator<Item = impl Iterator<Item = &RequestId>> {
        self.roots.values().flat_map(|b| {
            b.0.iter()
                .filter(|l| l.first != END)
                .map(|l| self.lane(l.first))
        })
    }

    pub(super) fn push(&mut self, root: &Option<SessionId>, class: Class, id: RequestId) {
        self.seq += 1;
        let i = self.free.unwrap_or(self.slots.len());
        let lane = usize::from(class) % LANES;
        let mut node = Node {
            id,
            seq: self.seq,
            lane,
            prev: END,
            next: END,
        };
        // Entry::or_insert would move an existing root on every arrival.
        if let Some(bucket) = self.roots.get_mut(root) {
            let list = &mut bucket.0[lane];
            if list.last == END {
                list.first = i;
            } else {
                node.prev = list.last;
                self.slots[list.last].next = i;
            }
            list.last = i;
        } else {
            let mut bucket = Bucket([List::EMPTY; LANES]);
            bucket.0[lane] = List {
                first: i,
                last: i,
                swept: self.epoch.wrapping_sub(1),
                resume: END,
            };
            self.roots.insert(root.clone(), bucket);
        }
        if i == self.slots.len() {
            self.slots.push(node);
        } else {
            let next = self.slots[i].next;
            self.free = (next != END).then_some(next);
            self.slots[i] = node;
        }
        self.index.insert(id, i);
    }

    pub(super) fn cancel(&mut self, root: &Option<SessionId>, id: RequestId) {
        if let Some(i) = self.index.swap_remove(&id) {
            let Some(bucket) = self.roots.get_mut(root) else {
                return;
            };
            unlink(&mut self.slots, &mut self.free, bucket, i);
            if bucket.is_empty() {
                self.roots.remove(root);
            }
        }
    }

    /// Visits waiters oldest first within each root, never past the first
    /// `Young` one of a lane.
    pub(super) fn expire(&mut self, mut age: impl FnMut(RequestId) -> Age) {
        let Self {
            roots,
            slots,
            index,
            free,
            ..
        } = self;
        roots.retain_with_order(|_, bucket| {
            let mut at = bucket.0.map(|l| l.first);
            while let Some(lane) = oldest(slots, &at) {
                let i = at[lane];
                let Node { id, next, .. } = slots[i];
                match age(id) {
                    Age::Expired => {
                        index.swap_remove(&id);
                        unlink(slots, free, bucket, i);
                        at[lane] = next;
                    }
                    Age::Young => at[lane] = END,
                    Age::Held => at[lane] = next,
                }
            }
            !bucket.is_empty()
        });
    }

    /// FIFO among the waiters `free` could serve. Others are never visited.
    pub(super) fn select<T>(
        &self,
        free: Class,
        choose: impl Fn(RequestId) -> Option<T>,
    ) -> Option<(RequestId, usize, T)> {
        self.roots.values().find_map(|bucket| {
            let at = std::array::from_fn(|lane| {
                if lane as Class & free != 0 {
                    bucket.0[lane].first
                } else {
                    END
                }
            });
            self.merged(at)
                .find_map(|(i, &id)| choose(id).map(|t| (id, i, t)))
        })
    }

    pub(super) fn start(&mut self, root: &Option<SessionId>, id: RequestId) {
        if let Some(&i) = self.index.get(&id) {
            self.grant(root, i);
        }
    }

    pub(super) fn grant(&mut self, root: &Option<SessionId>, i: usize) {
        if let Some(bucket) = self.roots.to_back(root) {
            self.index.swap_remove(&self.slots[i].id);
            unlink(&mut self.slots, &mut self.free, bucket, i);
            if bucket.is_empty() {
                self.roots.remove(root);
            }
        }
    }

    pub(super) fn begin_sweep(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
    }

    pub(super) fn sweep_select<T>(
        &self,
        dead_roots: usize,
        free: Class,
        choose: impl Fn(RequestId) -> Option<T>,
    ) -> (SweepResult<T>, usize) {
        let mut dead = dead_roots;
        for (root, bucket) in self.roots.iter().skip(dead_roots) {
            let mut at = std::array::from_fn(|lane| {
                let cursor = &bucket.0[lane];
                if lane as Class & free == 0 {
                    END
                } else if cursor.swept == self.epoch {
                    cursor.resume
                } else {
                    cursor.first
                }
            });
            let mut scanned = 0;
            while let Some(lane) = oldest(&self.slots, &at) {
                let i = at[lane];
                let id = self.slots[i].id;
                scanned |= (1 << lane) as Class;
                at[lane] = self.slots[i].next;
                if let Some(value) = choose(id) {
                    return (Some((root.clone(), id, i, value, at, scanned)), dead);
                }
            }
            dead += 1;
        }
        (None, dead)
    }

    pub(super) fn sweep_resume(
        &mut self,
        root: &Option<SessionId>,
        at: [usize; LANES],
        scanned: Class,
    ) {
        if let Some(bucket) = self.roots.get_mut(root) {
            for (lane, resume) in at.into_iter().enumerate() {
                if lane as Class & scanned != 0 {
                    bucket.0[lane].swept = self.epoch;
                    bucket.0[lane].resume = resume;
                }
            }
        }
    }

    pub(super) fn sweep_grant(&mut self, root: &Option<SessionId>, i: usize) {
        self.grant(root, i);
    }
}
