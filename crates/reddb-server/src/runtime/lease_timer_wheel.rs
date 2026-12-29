use std::collections::{BTreeMap, HashMap};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

pub type LeaseId = String;

struct WheelState {
    schedule: BTreeMap<Instant, Vec<LeaseId>>,
    id_to_fire: HashMap<LeaseId, Instant>,
    shutdown: bool,
}

pub struct LeaseTimerWheel {
    state: Mutex<WheelState>,
    cvar: Condvar,
    granularity: Duration,
}

impl LeaseTimerWheel {
    pub fn new(granularity_ms: u64) -> Self {
        Self {
            state: Mutex::new(WheelState {
                schedule: BTreeMap::new(),
                id_to_fire: HashMap::new(),
                shutdown: false,
            }),
            cvar: Condvar::new(),
            granularity: Duration::from_millis(granularity_ms.max(1)),
        }
    }

    pub fn schedule(&self, id: LeaseId, expiry: Instant) {
        let fire_time = self.snap(expiry);
        let mut state = self.state.lock().expect("wheel mutex poisoned");
        self.remove_existing(&mut state, &id);
        state
            .schedule
            .entry(fire_time)
            .or_default()
            .push(id.clone());
        state.id_to_fire.insert(id, fire_time);
        self.cvar.notify_one();
    }

    pub fn cancel(&self, id: &str) {
        let mut state = self.state.lock().expect("wheel mutex poisoned");
        self.remove_existing(&mut state, id);
    }

    pub fn shutdown(&self) {
        let mut state = self.state.lock().expect("wheel mutex poisoned");
        state.shutdown = true;
        self.cvar.notify_all();
    }

    pub fn run_until_shutdown(&self, mut handler: impl FnMut(LeaseId) -> bool + Send) {
        loop {
            let fired: Vec<LeaseId> = {
                let state = self.state.lock().expect("wheel mutex poisoned");
                if state.shutdown {
                    return;
                }

                let sleep_for = match state.schedule.keys().next().copied() {
                    Some(t) => {
                        let now = Instant::now();
                        if t <= now {
                            Duration::ZERO
                        } else {
                            t - now
                        }
                    }
                    None => Duration::from_secs(3600),
                };

                let mut state = if sleep_for > Duration::ZERO {
                    let (guard, _) = self
                        .cvar
                        .wait_timeout(state, sleep_for)
                        .expect("condvar wait_timeout failed");
                    if guard.shutdown {
                        return;
                    }
                    guard
                } else {
                    state
                };

                let now = Instant::now();
                let mut ids = Vec::new();
                while let Some((&fire_time, _)) = state.schedule.iter().next() {
                    if fire_time > now {
                        break;
                    }
                    let bucket = state.schedule.remove(&fire_time).unwrap_or_default();
                    for id in &bucket {
                        state.id_to_fire.remove(id.as_str());
                    }
                    ids.extend(bucket);
                }
                ids
            };

            for id in fired {
                if !handler(id) {
                    return;
                }
            }
        }
    }

    fn snap(&self, expiry: Instant) -> Instant {
        let now = Instant::now();
        let base = expiry.max(now);
        let nanos_from_now = (base - now).as_nanos() as u64;
        let gran_nanos = self.granularity.as_nanos() as u64;
        let snapped = nanos_from_now.div_ceil(gran_nanos) * gran_nanos;
        now + Duration::from_nanos(snapped)
    }

    fn remove_existing(&self, state: &mut WheelState, id: &str) {
        if let Some(old_time) = state.id_to_fire.remove(id) {
            if let Some(v) = state.schedule.get_mut(&old_time) {
                v.retain(|x| x != id);
                if v.is_empty() {
                    state.schedule.remove(&old_time);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn single_lease_fires_within_granularity() {
        let wheel = Arc::new(LeaseTimerWheel::new(50));
        let fired = Arc::new(AtomicUsize::new(0));
        let fired_clone = Arc::clone(&fired);
        let wheel_clone = Arc::clone(&wheel);

        wheel.schedule("lease-1".to_string(), Instant::now() + ms(50));

        let t = thread::spawn(move || {
            wheel_clone.run_until_shutdown(move |_id| {
                fired_clone.fetch_add(1, Ordering::SeqCst);
                false
            });
        });

        t.join().unwrap();
        assert_eq!(fired.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn fires_at_roughly_the_right_time() {
        let wheel = Arc::new(LeaseTimerWheel::new(50));
        let start = Instant::now();
        let fired_at = Arc::new(Mutex::new(None::<Instant>));
        let fired_at_clone = Arc::clone(&fired_at);
        let wheel_clone = Arc::clone(&wheel);

        wheel.schedule("t".to_string(), start + ms(100));

        let t = thread::spawn(move || {
            wheel_clone.run_until_shutdown(move |_id| {
                *fired_at_clone.lock().unwrap() = Some(Instant::now());
                false
            });
        });
        t.join().unwrap();

        let elapsed = fired_at.lock().unwrap().unwrap() - start;
        assert!(elapsed >= ms(100), "fired too early: {elapsed:?}");
        assert!(
            elapsed < ms(400),
            "fired too late (CI slowness?): {elapsed:?}"
        );
    }

    #[test]
    fn coalesces_multiple_leases_in_same_bucket() {
        let wheel = Arc::new(LeaseTimerWheel::new(100));
        let fired = Arc::new(AtomicUsize::new(0));
        let fired_clone = Arc::clone(&fired);
        let wheel_clone = Arc::clone(&wheel);
        let total = Arc::new(AtomicUsize::new(0));
        let total_clone = Arc::clone(&total);

        let deadline = Instant::now() + ms(100);
        wheel.schedule("a".to_string(), deadline);
        wheel.schedule("b".to_string(), deadline);
        wheel.schedule("c".to_string(), deadline);

        let t = thread::spawn(move || {
            wheel_clone.run_until_shutdown(move |_id| {
                let n = fired_clone.fetch_add(1, Ordering::SeqCst) + 1;
                total_clone.store(n, Ordering::SeqCst);
                n < 3
            });
        });
        t.join().unwrap();
        assert_eq!(total.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn cancel_prevents_fire() {
        let wheel = Arc::new(LeaseTimerWheel::new(50));
        let fired = Arc::new(AtomicUsize::new(0));
        let fired_clone = Arc::clone(&fired);
        let wheel_clone = Arc::clone(&wheel);

        wheel.schedule("doomed".to_string(), Instant::now() + ms(200));
        wheel.schedule("survivor".to_string(), Instant::now() + ms(100));
        wheel.cancel("doomed");

        let t = thread::spawn(move || {
            wheel_clone.run_until_shutdown(move |id| {
                fired_clone.fetch_add(1, Ordering::SeqCst);
                assert_eq!(id, "survivor", "cancelled lease must not fire");
                false
            });
        });
        t.join().unwrap();
        assert_eq!(fired.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn reschedule_replaces_prior_entry() {
        let wheel = Arc::new(LeaseTimerWheel::new(50));
        let fire_times = Arc::new(Mutex::new(Vec::<Instant>::new()));
        let fire_times_clone = Arc::clone(&fire_times);
        let wheel_clone = Arc::clone(&wheel);

        let start = Instant::now();
        wheel.schedule("x".to_string(), start + ms(50));
        wheel.schedule("x".to_string(), start + ms(150));

        let t = thread::spawn(move || {
            wheel_clone.run_until_shutdown(move |_id| {
                fire_times_clone.lock().unwrap().push(Instant::now());
                false
            });
        });
        t.join().unwrap();

        let times = fire_times.lock().unwrap();
        assert_eq!(times.len(), 1, "only one fire expected after reschedule");
        assert!(
            times[0] - start >= ms(150),
            "fired at wrong time: {:?}",
            times[0] - start
        );
    }

    #[test]
    fn shutdown_stops_worker_with_no_scheduled_leases() {
        let wheel = Arc::new(LeaseTimerWheel::new(100));
        let wheel_clone = Arc::clone(&wheel);

        let t = thread::spawn(move || {
            wheel_clone.run_until_shutdown(|_| true);
        });

        thread::sleep(ms(20));
        wheel.shutdown();
        t.join().unwrap();
    }

    #[test]
    fn idle_10k_leases_do_not_spin() {
        let wheel = Arc::new(LeaseTimerWheel::new(100));
        let far_future = Instant::now() + Duration::from_secs(60);
        for i in 0..10_000usize {
            wheel.schedule(format!("lease-{i}"), far_future);
        }

        let fired = Arc::new(AtomicUsize::new(0));
        let fired_clone = Arc::clone(&fired);
        let wheel_clone = Arc::clone(&wheel);

        thread::spawn(move || {
            wheel_clone.run_until_shutdown(move |_| {
                fired_clone.fetch_add(1, Ordering::SeqCst);
                true
            });
        });

        thread::sleep(ms(50));
        assert_eq!(
            fired.load(Ordering::SeqCst),
            0,
            "no leases should fire during idle period"
        );
        wheel.shutdown();
    }
}
