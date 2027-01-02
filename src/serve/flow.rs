use ai_deals_core::domain::Millis;

#[derive(Default, Clone, Copy)]
struct Bucket {
    second: i64,
    arrived: u64,
    completed: u64,
}

#[derive(Default)]
pub(super) struct Flow {
    buckets: [Bucket; 11],
    delays: std::collections::VecDeque<u64>,
}

impl Flow {
    pub(super) fn dispatched(&mut self, delay: std::time::Duration) {
        if self.delays.len() == 1024 {
            self.delays.pop_front();
        }
        self.delays
            .push_back(delay.as_millis().min(u128::from(u64::MAX)) as u64);
    }

    pub(super) fn percentiles(&self) -> Option<[u64; 3]> {
        let mut delays = self.delays.iter().copied().collect::<Vec<_>>();
        if delays.is_empty() {
            return None;
        }
        delays.sort_unstable();
        Some([50, 95, 99].map(|p| delays[(delays.len() * p).div_ceil(100) - 1]))
    }

    pub(super) fn record(&mut self, at: Millis, completed: bool) {
        let second = at.get().div_euclid(1000);
        let index = second.rem_euclid(self.buckets.len() as i64) as usize;
        let bucket = &mut self.buckets[index];
        if bucket.second != second {
            *bucket = Bucket {
                second,
                ..Bucket::default()
            };
        }
        let counter = if completed {
            &mut bucket.completed
        } else {
            &mut bucket.arrived
        };
        *counter = counter.saturating_add(1);
    }

    pub(super) fn rates(&self, at: Millis) -> (f64, f64) {
        let second = at.get().div_euclid(1000);
        let mut incoming = 0.0;
        let mut completed = 0.0;
        for bucket in &self.buckets {
            if (1..=10).contains(&(second - bucket.second)) {
                incoming += bucket.arrived as f64;
                completed += bucket.completed as f64;
            }
        }
        (incoming / 10.0, completed / 10.0)
    }
}

#[test]
fn only_complete_seconds_in_the_last_ten_count() {
    let mut flow = Flow::default();
    assert_eq!(flow.percentiles(), None);
    for i in 1..=1025 {
        flow.dispatched(std::time::Duration::from_millis(i));
    }
    assert_eq!(flow.percentiles(), Some([513, 974, 1015]));
    flow.record(Millis::new(999), false);
    flow.record(Millis::new(1000), true);
    assert_eq!(flow.rates(Millis::new(1000)), (0.1, 0.0));
    assert_eq!(flow.rates(Millis::new(10000)), (0.1, 0.1));
    flow.record(Millis::new(11000), false);
    assert_eq!(flow.rates(Millis::new(11000)), (0.0, 0.1));
    assert_eq!(flow.rates(Millis::new(22000)), (0.0, 0.0));
}
