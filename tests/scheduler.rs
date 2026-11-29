/*
 * Copyright 2025-2026 EventFlux.io
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use eventflux::core::util::{ExecutorService, Schedulable, Scheduler};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct Counter {
    count: Arc<Mutex<i32>>,
}

impl Schedulable for Counter {
    fn on_time(&self, _timestamp: i64) {
        let mut c = self.count.lock().unwrap();
        *c += 1;
    }
}

#[test]
fn test_periodic_scheduler() {
    let exec = Arc::new(ExecutorService::new("test", 2));
    let scheduler = Scheduler::new(Arc::clone(&exec));
    let counter = Counter {
        count: Arc::new(Mutex::new(0)),
    };
    let count_arc = Arc::clone(&counter.count);
    scheduler.schedule_periodic(50, Arc::new(counter), Some(3), None);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(*count_arc.lock().unwrap(), 3);
}

#[test]
fn test_cron_scheduler() {
    let exec = Arc::new(ExecutorService::new("cron", 1));
    let scheduler = Scheduler::new(Arc::clone(&exec));
    let counter = Counter {
        count: Arc::new(Mutex::new(0)),
    };
    let count_arc = Arc::clone(&counter.count);
    scheduler
        .schedule_cron("*/1 * * * * *", Arc::new(counter), Some(2), None)
        .unwrap();
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(*count_arc.lock().unwrap(), 2);
}

/// Counts calls, and tracks how many calls run at once.
#[derive(Default)]
struct Probe {
    calls: std::sync::atomic::AtomicUsize,
    running: std::sync::atomic::AtomicUsize,
    max_running: std::sync::atomic::AtomicUsize,
    sleep_ms: u64,
}

impl Schedulable for Probe {
    fn on_time(&self, _timestamp: i64) {
        use std::sync::atomic::Ordering::SeqCst;
        let now_running = self.running.fetch_add(1, SeqCst) + 1;
        self.max_running.fetch_max(now_running, SeqCst);
        std::thread::sleep(Duration::from_millis(self.sleep_ms));
        self.running.fetch_sub(1, SeqCst);
        self.calls.fetch_add(1, SeqCst);
    }
}

fn calls(probe: &Probe) -> usize {
    probe.calls.load(std::sync::atomic::Ordering::SeqCst)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// Waiting timers hold no pool thread, so periodic timers cannot starve each other or a
/// one shot timer, even with a single pool thread (#74).
#[test]
fn test_waiting_timers_do_not_starve_a_small_pool() {
    let scheduler = Scheduler::new(Arc::new(ExecutorService::new("one", 1)));
    let periodic_a = Arc::new(Probe::default());
    let periodic_b = Arc::new(Probe::default());
    let once = Arc::new(Probe::default());
    scheduler.schedule_periodic(20, periodic_a.clone(), None, None);
    scheduler.schedule_periodic(20, periodic_b.clone(), None, None);
    scheduler.notify_at(now_ms() + 50, once.clone());

    std::thread::sleep(Duration::from_millis(300));
    scheduler.shutdown();
    assert!(calls(&periodic_a) >= 5, "a: {}", calls(&periodic_a));
    assert!(calls(&periodic_b) >= 5, "b: {}", calls(&periodic_b));
    assert_eq!(calls(&once), 1);
}

/// The runs of one periodic timer never overlap, even when a run takes longer than the
/// period.
#[test]
fn test_periodic_runs_do_not_overlap() {
    let scheduler = Scheduler::new(Arc::new(ExecutorService::new("pool", 4)));
    let slow = Arc::new(Probe {
        sleep_ms: 30,
        ..Probe::default()
    });
    scheduler.schedule_periodic(10, slow.clone(), Some(4), None);

    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(calls(&slow), 4);
    assert_eq!(
        slow.max_running.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

/// Pause stops timers firing. Resume fires the ones that came due while paused.
#[test]
fn test_pause_holds_timers_until_resume() {
    let scheduler = Scheduler::new(Arc::new(ExecutorService::new("pool", 2)));
    let probe = Arc::new(Probe::default());
    scheduler.pause();
    scheduler.notify_at(now_ms() + 20, probe.clone());

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(calls(&probe), 0, "a paused scheduler must not fire");

    scheduler.resume();
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(calls(&probe), 1, "resume fires the overdue timer");
}

/// Pause waits for a running callback, so nothing fires after it returns.
#[test]
fn test_pause_waits_for_running_callbacks() {
    let scheduler = Scheduler::new(Arc::new(ExecutorService::new("pool", 2)));
    let slow = Arc::new(Probe {
        sleep_ms: 100,
        ..Probe::default()
    });
    scheduler.notify_at(0, slow.clone());
    std::thread::sleep(Duration::from_millis(20)); // let the callback start
    scheduler.pause();
    assert_eq!(calls(&slow), 1, "pause must wait for the running callback");
}

/// Shutdown drops pending timers and ignores timers added after it, so their targets
/// are released and never called (#75).
#[test]
fn test_shutdown_drops_pending_and_later_timers() {
    let scheduler = Scheduler::new(Arc::new(ExecutorService::new("pool", 2)));
    let pending = Arc::new(Probe::default());
    let periodic_running = Arc::new(std::sync::atomic::AtomicBool::new(true));
    scheduler.notify_at(now_ms() + 50, pending.clone());
    scheduler.schedule_periodic(10, pending.clone(), None, Some(periodic_running));

    scheduler.shutdown();
    let late = Arc::new(Probe::default());
    scheduler.notify_at(0, late.clone());

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(calls(&pending), 0);
    assert_eq!(calls(&late), 0);
    assert_eq!(
        Arc::strong_count(&pending),
        1,
        "shutdown must release pending targets"
    );
    assert_eq!(
        Arc::strong_count(&late),
        1,
        "a timer added after shutdown is dropped"
    );
}

/// A timer whose running flag is turned off makes no more calls.
#[test]
fn test_running_flag_stops_a_periodic_timer() {
    let scheduler = Scheduler::new(Arc::new(ExecutorService::new("pool", 2)));
    let probe = Arc::new(Probe::default());
    let running = Arc::new(std::sync::atomic::AtomicBool::new(true));
    scheduler.schedule_periodic(10, probe.clone(), None, Some(running.clone()));

    std::thread::sleep(Duration::from_millis(60));
    running.store(false, std::sync::atomic::Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(20)); // let a run in progress finish
    let after_stop = calls(&probe);
    std::thread::sleep(Duration::from_millis(60));
    assert!(after_stop > 0);
    assert_eq!(calls(&probe), after_stop);
}

/// Calls `pause` on its own scheduler from inside the callback.
struct PausesItself {
    scheduler: Mutex<Option<Arc<Scheduler>>>,
    returned: Arc<std::sync::atomic::AtomicBool>,
}

impl Schedulable for PausesItself {
    fn on_time(&self, _timestamp: i64) {
        let scheduler = self.scheduler.lock().unwrap().take();
        if let Some(scheduler) = scheduler {
            scheduler.pause();
            self.returned
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

/// Pause called from inside a callback does not wait for that callback, so it returns
/// instead of waiting for itself forever.
#[test]
fn test_pause_from_inside_a_callback_returns() {
    let scheduler = Arc::new(Scheduler::new(Arc::new(ExecutorService::new("pool", 2))));
    let returned = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let target = Arc::new(PausesItself {
        scheduler: Mutex::new(Some(Arc::clone(&scheduler))),
        returned: Arc::clone(&returned),
    });
    scheduler.notify_at(0, target);

    std::thread::sleep(Duration::from_millis(300));
    assert!(
        returned.load(std::sync::atomic::Ordering::SeqCst),
        "pause inside a callback must return"
    );
    scheduler.shutdown();
}

/// Records each call and calls `pause` on its scheduler on the first one.
struct PauseOnFirstCall {
    scheduler: Arc<Scheduler>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
    pause_returned: Arc<std::sync::atomic::AtomicBool>,
}

impl Schedulable for PauseOnFirstCall {
    fn on_time(&self, _timestamp: i64) {
        use std::sync::atomic::Ordering::SeqCst;
        if self.calls.fetch_add(1, SeqCst) == 0 {
            self.scheduler.pause();
            self.pause_returned.store(true, SeqCst);
        }
    }
}

/// On a one thread pool with two timers due at once, the second waits in the pool
/// queue while the first runs. A pause from the first must not wait for the queued one,
/// and the queued one must not fire until resume.
#[test]
fn test_pause_from_callback_does_not_wait_for_queued_timers() {
    use std::sync::atomic::Ordering::SeqCst;
    let scheduler = Arc::new(Scheduler::new(Arc::new(ExecutorService::new("one", 1))));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pause_returned = Arc::new(std::sync::atomic::AtomicBool::new(false));
    for _ in 0..2 {
        scheduler.notify_at(
            0,
            Arc::new(PauseOnFirstCall {
                scheduler: Arc::clone(&scheduler),
                calls: Arc::clone(&calls),
                pause_returned: Arc::clone(&pause_returned),
            }),
        );
    }

    std::thread::sleep(Duration::from_millis(200));
    assert!(
        pause_returned.load(SeqCst),
        "pause must not wait for a queued timer"
    );
    assert_eq!(
        calls.load(SeqCst),
        1,
        "the queued timer must not fire while paused"
    );

    scheduler.resume();
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(calls.load(SeqCst), 2, "resume fires the queued timer");
    scheduler.shutdown();
}

/// Waits until both callbacks run, then each calls `pause`.
struct PauseTogether {
    scheduler: Arc<Scheduler>,
    both_running: Arc<std::sync::Barrier>,
    returned: Arc<std::sync::atomic::AtomicUsize>,
}

impl Schedulable for PauseTogether {
    fn on_time(&self, _timestamp: i64) {
        self.both_running.wait();
        self.scheduler.pause();
        self.returned
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Two callbacks that pause at the same time do not wait for each other.
#[test]
fn test_two_callbacks_pausing_together_both_return() {
    let scheduler = Arc::new(Scheduler::new(Arc::new(ExecutorService::new("two", 2))));
    let both_running = Arc::new(std::sync::Barrier::new(2));
    let returned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    for _ in 0..2 {
        scheduler.notify_at(
            0,
            Arc::new(PauseTogether {
                scheduler: Arc::clone(&scheduler),
                both_running: Arc::clone(&both_running),
                returned: Arc::clone(&returned),
            }),
        );
    }

    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(returned.load(std::sync::atomic::Ordering::SeqCst), 2);
    scheduler.shutdown();
}

/// Sends on its channel when dropped.
struct SignalOnDrop(std::sync::mpsc::Sender<()>);

impl Drop for SignalOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

/// Holds the last handle to its scheduler. The fields are only kept for how they drop.
/// Fields drop in order, so `_dropped` only signals after dropping `_scheduler` has
/// returned.
struct HoldsLastHandle {
    _scheduler: Arc<Scheduler>,
    _dropped: SignalOnDrop,
}

impl Schedulable for HoldsLastHandle {
    fn on_time(&self, _timestamp: i64) {}
}

/// When the timer thread drops a stopped timer whose target holds the last handle to
/// the scheduler, the scheduler shuts down on the timer thread. It must not try to join
/// its own thread, which would hang.
#[test]
fn test_timer_thread_dropping_the_last_handle_does_not_hang() {
    // Joining its own thread panics on some platforms instead of hanging, so also
    // check that nothing panicked on a timer thread.
    static TIMER_THREAD_PANICKED: std::sync::atomic::AtomicBool =
        std::sync::atomic::AtomicBool::new(false);
    let previous_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if std::thread::current().name() == Some("eventflux-scheduler") {
            TIMER_THREAD_PANICKED.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        previous_hook(info);
    }));

    let scheduler = Arc::new(Scheduler::new(Arc::new(ExecutorService::new("pool", 1))));
    let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
    let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    scheduler.schedule_periodic(
        20,
        Arc::new(HoldsLastHandle {
            _scheduler: Arc::clone(&scheduler),
            _dropped: SignalOnDrop(dropped_tx),
        }),
        None,
        Some(stopped),
    );
    drop(scheduler); // the timer now holds the last handle

    assert!(
        dropped_rx.recv_timeout(Duration::from_secs(5)).is_ok(),
        "shutdown on the timer thread must return"
    );
    std::thread::sleep(Duration::from_millis(50)); // let the timer thread finish
    assert!(
        !TIMER_THREAD_PANICKED.load(std::sync::atomic::Ordering::SeqCst),
        "the timer thread must not try to join itself"
    );
}

/// A periodic timer with a limit of zero never runs.
#[test]
fn test_periodic_limit_zero_never_runs() {
    let scheduler = Scheduler::new(Arc::new(ExecutorService::new("pool", 1)));
    let probe = Arc::new(Probe::default());
    scheduler.schedule_periodic(10, probe.clone(), Some(0), None);
    std::thread::sleep(Duration::from_millis(60));
    assert_eq!(calls(&probe), 0);
    assert_eq!(Arc::strong_count(&probe), 1, "the timer must not be kept");
}
