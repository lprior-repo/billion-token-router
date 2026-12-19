use super::{RequestId, SessionId};
use std::collections::VecDeque;

// A worker is a cache identity, not an extra scheduling turn. Unattributed
// callers share one bucket. A blocked pin never blocks a different lane.
#[derive(Debug)]
struct Bucket {
    root: Option<SessionId>,
    jobs: VecDeque<RequestId>,
}

#[derive(Debug, Default)]
pub(super) struct Queue {
    ring: VecDeque<Bucket>,
    len: usize,
}

pub(super) struct Grant<T> {
    bucket: usize,
    index: usize,
    id: RequestId,
    value: T,
}

impl Queue {
    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn roots(&self) -> usize {
        self.ring.len()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &RequestId> {
        self.ring.iter().flat_map(|b| &b.jobs)
    }

    pub(super) fn push(&mut self, root: Option<&SessionId>, id: RequestId) {
        if let Some(bucket) = self.ring.iter_mut().find(|b| b.root.as_ref() == root) {
            bucket.jobs.push_back(id);
        } else {
            self.ring.push_back(Bucket {
                root: root.cloned(),
                jobs: VecDeque::from([id]),
            });
        }
        self.len += 1;
    }

    pub(super) fn cancel(&mut self, root: Option<&SessionId>, id: RequestId) {
        let Some(pos) = self.ring.iter().position(|b| b.root.as_ref() == root) else {
            return;
        };
        let jobs = &mut self.ring[pos].jobs;
        if let Some(i) = jobs.iter().position(|&job| job == id) {
            jobs.remove(i);
            self.len -= 1;
        }
        if jobs.is_empty() {
            self.ring.remove(pos);
        }
    }

    pub(super) fn expire(&mut self, mut expired: impl FnMut(RequestId) -> bool) {
        self.ring.retain_mut(|b| {
            // Each enqueue starts a new wait. Later items cannot expire first.
            while b.jobs.front().is_some_and(|&id| expired(id)) {
                b.jobs.pop_front();
                self.len -= 1;
            }
            !b.jobs.is_empty()
        });
    }

    pub(super) fn select<T>(&self, choose: impl Fn(RequestId) -> Option<T>) -> Option<Grant<T>> {
        self.ring.iter().enumerate().find_map(|(bucket, b)| {
            b.jobs.iter().enumerate().find_map(|(index, &id)| {
                choose(id).map(|value| Grant { bucket, index, id, value })
            })
        })
    }

    pub(super) fn apply<T>(&mut self, grant: Grant<T>) -> (RequestId, T) {
        let jobs = &mut self.ring[grant.bucket].jobs;
        let removed = jobs.remove(grant.index);
        debug_assert_eq!(removed, Some(grant.id));
        self.len -= 1;
        if jobs.is_empty() {
            self.ring.remove(grant.bucket);
            self.ring.rotate_left(grant.bucket);
        } else {
            self.ring.rotate_left(grant.bucket + 1);
        }
        (grant.id, grant.value)
    }
}
