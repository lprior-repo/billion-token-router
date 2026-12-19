use super::{Hasher, RequestId, SessionId};
use hashlink::LinkedHashMap;
use std::collections::VecDeque;

// A worker is a cache identity, not an extra turn. Unattributed clients
// share one bucket. Only a successful grant moves a root to the back.
#[derive(Debug, Default)]
pub(super) struct Queue {
    roots: LinkedHashMap<Option<SessionId>, VecDeque<RequestId>, Hasher>,
    len: usize,
}

impl Queue {
    pub(super) fn len(&self) -> usize {
        self.len
    }
    pub(super) fn roots(&self) -> usize {
        self.roots.len()
    }
    pub(super) fn iter(&self) -> impl Iterator<Item = &RequestId> {
        self.roots.values().flatten()
    }

    pub(super) fn push(&mut self, root: &Option<SessionId>, id: RequestId) {
        // Entry::or_insert would move an existing root on every arrival.
        if let Some(jobs) = self.roots.get_mut(root) {
            jobs.push_back(id);
        } else {
            self.roots.insert(root.clone(), VecDeque::from([id]));
        }
        self.len += 1;
    }

    pub(super) fn cancel(&mut self, root: &Option<SessionId>, id: RequestId) {
        let Some(jobs) = self.roots.get_mut(root) else {
            return;
        };
        if let Some(i) = jobs.iter().position(|&job| job == id) {
            jobs.remove(i);
            self.len -= 1;
        }
        if jobs.is_empty() {
            self.roots.remove(root);
        }
    }

    pub(super) fn expire(&mut self, mut expired: impl FnMut(RequestId) -> bool) {
        self.roots.retain_with_order(|_, jobs| {
            let before = jobs.len();
            jobs.retain(|&id| !expired(id));
            self.len -= before - jobs.len();
            !jobs.is_empty()
        });
    }

    // Preserve FIFO among eligible jobs; skip a blocked pin within its root.
    pub(super) fn select<T>(
        &self,
        choose: impl Fn(RequestId) -> Option<T>,
    ) -> Option<(RequestId, usize, T)> {
        self.roots.values().find_map(|jobs| {
            jobs.iter()
                .enumerate()
                .find_map(|(i, &id)| choose(id).map(|t| (id, i, t)))
        })
    }

    pub(super) fn start(&mut self, root: &Option<SessionId>, id: RequestId) {
        if let Some(index) = self
            .roots
            .get(root)
            .and_then(|jobs| jobs.iter().position(|&job| job == id))
        {
            self.grant(root, index);
        }
    }

    pub(super) fn grant(&mut self, root: &Option<SessionId>, index: usize) {
        if let Some(jobs) = self.roots.to_back(root) {
            jobs.remove(index);
            self.len -= 1;
            if jobs.is_empty() {
                self.roots.remove(root);
            }
        }
    }
}
