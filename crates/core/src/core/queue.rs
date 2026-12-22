use super::{Hasher, RequestId, SessionId};
use hashlink::LinkedHashMap;
use indexmap::IndexMap;

const END: usize = usize::MAX;

#[derive(Debug)]
struct Bucket {
    first: usize,
    last: usize,
}

#[derive(Debug)]
struct Node {
    id: RequestId,
    prev: usize,
    next: usize,
}

#[derive(Debug, Default)]
pub(super) struct Queue {
    roots: LinkedHashMap<Option<SessionId>, Bucket, Hasher>,
    slots: Vec<Node>,
    index: IndexMap<RequestId, usize, Hasher>,
    free: Option<usize>,
}

impl Queue {
    pub(super) fn len(&self) -> usize {
        self.index.len()
    }

    pub(super) fn roots(&self) -> usize {
        self.roots.len()
    }

    fn jobs(&self, bucket: &Bucket) -> impl Iterator<Item = (usize, &RequestId)> {
        std::iter::successors(Some(bucket.first), |&i| {
            let next = self.slots[i].next;
            (next != END).then_some(next)
        })
        .map(|i| (i, &self.slots[i].id))
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &RequestId> {
        self.roots
            .values()
            .flat_map(|b| self.jobs(b).map(|(_, id)| id))
    }

    pub(super) fn push(&mut self, root: &Option<SessionId>, id: RequestId) {
        let i = self.free.unwrap_or(self.slots.len());
        let mut node = Node {
            id,
            prev: END,
            next: END,
        };
        if let Some(bucket) = self.roots.get_mut(root) {
            node.prev = bucket.last;
            self.slots[bucket.last].next = i;
            bucket.last = i;
        } else {
            self.roots
                .insert(root.clone(), Bucket { first: i, last: i });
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

    fn unlink(slots: &mut [Node], free: &mut Option<usize>, bucket: &mut Bucket, i: usize) {
        let Node { prev, next, .. } = slots[i];
        if prev == END {
            bucket.first = next;
        } else {
            slots[prev].next = next;
        }
        if next == END {
            bucket.last = prev;
        } else {
            slots[next].prev = prev;
        }
        slots[i].next = free.replace(i).unwrap_or(END);
    }

    pub(super) fn cancel(&mut self, root: &Option<SessionId>, id: RequestId) {
        if let Some(i) = self.index.swap_remove(&id) {
            let Some(bucket) = self.roots.get_mut(root) else {
                return;
            };
            Self::unlink(&mut self.slots, &mut self.free, bucket, i);
            if bucket.first == END {
                self.roots.remove(root);
            }
        }
    }

    pub(super) fn expire(&mut self, mut expired: impl FnMut(RequestId) -> bool) {
        self.roots.retain_with_order(|_, bucket| {
            let mut i = bucket.first;
            while i != END {
                let Node { id, next, .. } = self.slots[i];
                if expired(id) {
                    self.index.swap_remove(&id);
                    Self::unlink(&mut self.slots, &mut self.free, bucket, i);
                }
                i = next;
            }
            bucket.first != END
        });
    }

    pub(super) fn select<T>(
        &self,
        choose: impl Fn(RequestId) -> Option<T>,
    ) -> Option<(RequestId, usize, T)> {
        self.roots.values().find_map(|bucket| {
            self.jobs(bucket)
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
            Self::unlink(&mut self.slots, &mut self.free, bucket, i);
            if bucket.first == END {
                self.roots.remove(root);
            }
        }
    }
}
