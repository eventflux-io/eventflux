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

//! Hand off an EVERY loop back to a pre processor without locking it.
//!
//! ## Why
//!
//! In `EVERY (A -> B)`, a match on B goes back to A so the pattern can start again.
//! PostB runs while PreB is locked. PostA runs while PreA is locked and locks PreB to
//! pass its match on. If PostB locked PreA for the loop back, A and B handled on two
//! threads at once would each wait for the other forever.
//!
//! So PostB puts the loop back in PreA's `EveryLoopBack` slot instead. PreA picks it up
//! in its next `update_state`, which runs before PreA handles its next event.
//!
//! ## One slot
//!
//! A loop back means "a match finished, start again". A newer one replaces any that is
//! still waiting, so the slot never holds more than one StateEvent however many
//! matches finish before PreA's next event.

use crate::core::event::state::state_event::StateEvent;
use crate::core::util::pipeline::ArrayQueue;

/// Holds at most one EVERY loop back StateEvent for a pre processor. Lock free, so any
/// thread can use it.
#[derive(Debug)]
pub struct EveryLoopBack {
    /// Capacity 1. `force_push` replaces the waiting state.
    slot: ArrayQueue<StateEvent>,
}

impl EveryLoopBack {
    /// Create an empty slot
    pub fn new() -> Self {
        Self {
            slot: ArrayQueue::new(1),
        }
    }

    /// Leave a loop back for the pre processor's next `update_state`. Replaces and drops
    /// any loop back still waiting.
    pub fn put(&self, state_event: StateEvent) {
        self.slot.force_push(state_event);
    }

    /// Take the waiting loop back, or None when nothing is waiting. Checks the slot
    /// without a write first, since it is called for every event.
    pub fn take(&self) -> Option<StateEvent> {
        if self.slot.is_empty() {
            None
        } else {
            self.slot.pop()
        }
    }
}

impl Default for EveryLoopBack {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_empty_slot_has_nothing_waiting() {
        assert!(EveryLoopBack::new().take().is_none());
    }

    #[test]
    fn test_newer_loop_back_replaces_waiting_one() {
        let loop_back = EveryLoopBack::new();
        let older = StateEvent::new(1, 0);
        let newer = StateEvent::new(1, 0);
        let newer_id = newer.id;

        loop_back.put(older);
        loop_back.put(newer);

        assert_eq!(loop_back.take().map(|s| s.id), Some(newer_id));
        assert!(loop_back.take().is_none());
    }
}
