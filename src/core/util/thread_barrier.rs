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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};

/// Gate that can stop threads from entering, like the Java ThreadBarrier.
///
/// Threads hold the guard from `enter_guard` around their work. While the barrier is
/// locked, `enter_guard` blocks.
/// Locking does not wait for threads already inside, so callers check
/// `get_active_threads` for that.
#[derive(Debug)]
pub struct ThreadBarrier {
    locked: Mutex<bool>,
    cvar: Condvar,
    counter: AtomicUsize,
}

impl ThreadBarrier {
    pub fn new() -> Self {
        Self {
            locked: Mutex::new(false),
            cvar: Condvar::new(),
            counter: AtomicUsize::new(0),
        }
    }

    /// Blocks while the barrier is locked, then counts this thread as active. Private so
    /// callers use `enter_guard`, which cannot forget the matching `exit`.
    fn enter(&self) {
        let mut locked = self.locked.lock().unwrap();
        while *locked {
            locked = self.cvar.wait(locked).unwrap();
        }
        self.counter.fetch_add(1, Ordering::SeqCst);
    }

    /// Counts this thread as no longer active. Called once per `enter`, by
    /// `BarrierGuard::drop`.
    fn exit(&self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
    }

    /// Blocks while the barrier is locked, then counts this thread as active until the
    /// returned guard is dropped. The count goes back down even on an early return or a
    /// panic, so `restore_revision`, which waits for the count to reach 0, cannot hang.
    pub fn enter_guard(&self) -> BarrierGuard<'_> {
        self.enter();
        BarrierGuard { barrier: self }
    }

    /// Number of active threads inside the barrier.
    pub fn get_active_threads(&self) -> usize {
        self.counter.load(Ordering::SeqCst)
    }

    /// Locks the barrier so new threads block in `enter`.
    pub fn lock(&self) {
        let mut locked = self.locked.lock().unwrap();
        *locked = true;
    }

    /// Unlocks the barrier and wakes all waiting threads.
    pub fn unlock(&self) {
        let mut locked = self.locked.lock().unwrap();
        *locked = false;
        self.cvar.notify_all();
    }
}

impl Default for ThreadBarrier {
    fn default() -> Self {
        Self::new()
    }
}

/// Counts a thread as active inside a `ThreadBarrier` until dropped. Made by
/// `ThreadBarrier::enter_guard`.
#[must_use = "the thread leaves the barrier as soon as the guard is dropped"]
#[derive(Debug)]
pub struct BarrierGuard<'a> {
    barrier: &'a ThreadBarrier,
}

impl Drop for BarrierGuard<'_> {
    fn drop(&mut self) {
        self.barrier.exit();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_exits_on_early_return() {
        fn fails(barrier: &ThreadBarrier) -> Result<(), String> {
            let _guard = barrier.enter_guard();
            assert_eq!(barrier.get_active_threads(), 1);
            Err("early return".to_string())
        }
        let barrier = ThreadBarrier::new();
        assert!(fails(&barrier).is_err());
        assert_eq!(barrier.get_active_threads(), 0);
    }

    #[test]
    fn guard_exits_on_panic() {
        let barrier = ThreadBarrier::new();
        let result = std::panic::catch_unwind(|| {
            let _guard = barrier.enter_guard();
            panic!("boom");
        });
        assert!(result.is_err());
        assert_eq!(barrier.get_active_threads(), 0);
    }
}
