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

// src/core/query/input/stream/state/logical_pre_state_processor.rs
// LogicalPreStateProcessor for AND and OR patterns

use crate::core::config::eventflux_app_context::EventFluxAppContext;
use crate::core::config::eventflux_query_context::EventFluxQueryContext;
use crate::core::event::complex_event::ComplexEvent;
use crate::core::event::state::state_event::StateEvent;
use crate::core::query::input::stream::state::every_loop_back::EveryLoopBack;
use crate::core::query::input::stream::state::pre_state_processor::PreStateProcessor;
use crate::core::query::input::stream::state::stream_pre_state_processor::{
    StateType, StreamPreStateProcessor,
};
use std::fmt::Debug;
use std::sync::{Arc, Mutex};

/// Empty every slot of `state_event` from position `from` to the end
fn clear_slots_from(state_event: &mut StateEvent, from: usize) {
    for slot in state_event.stream_events.iter_mut().skip(from) {
        *slot = None;
    }
}

/// How the two sides of a logical pattern combine
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogicalType {
    /// Both sides must match (A and B)
    And,
    /// Either side is enough (A or B)
    Or,
}

/// Pre processor for one side of a logical pattern such as "A and B" or "A or B".
///
/// Two of these are built, one per side, and linked with `set_partner_processor`.
/// After linking they hold a reference to each other in `partner_processor` and use
/// the same `shared_lock`, so state changes on one side are mirrored to the other.
///
/// **State sharing**:
/// - `add_state` adds the StateEvent to this side and also to the partner's new list.
///   At a start state or in a sequence, the partner gets it only when its new list is
///   empty.
/// - `add_every_state` gives both sides a copy with their own position onward reset.
/// - `update_state` moves new states to pending on both sides.
///
/// **AND**: this side fills its position and passes the StateEvent on. The paired
/// LogicalPostStateProcessor forwards it only once the partner's position is filled too.
///
/// **OR**: a pending StateEvent whose partner position is already filled is dropped,
/// because the other side has already satisfied the OR.
///
/// The step condition is not checked here yet. Every pending StateEvent counts as a
/// match.
pub struct LogicalPreStateProcessor {
    /// Wrapped stream pre processor that holds the state lists
    base_processor: StreamPreStateProcessor,

    logical_type: LogicalType,

    /// Processor for the other side of the AND or OR
    partner_processor: Option<Arc<Mutex<LogicalPreStateProcessor>>>,

    /// Lock held by both partners around every state change, so the two sides stay
    /// in step across threads
    shared_lock: Arc<Mutex<()>>,

    /// This side's own 'every' loop back slot, not the wrapped processor's, so a loop
    /// back goes through this side's add_every_state, which also mirrors it to the
    /// partner
    every_loop_back: Arc<EveryLoopBack>,
}

impl LogicalPreStateProcessor {
    /// Create one side of a logical pattern.
    ///
    /// # Arguments
    /// * `state_id` - Position of this side in the StateEvent
    /// * `is_start_state` - Whether this is the first step of the pattern
    /// * `logical_type` - AND or OR
    /// * `state_type` - Pattern or Sequence rules
    /// * `app_ctx` - Application context
    /// * `query_ctx` - Query context
    pub fn new(
        state_id: usize,
        is_start_state: bool,
        logical_type: LogicalType,
        state_type: StateType,
        app_ctx: Arc<EventFluxAppContext>,
        query_ctx: Arc<EventFluxQueryContext>,
    ) -> Self {
        Self {
            base_processor: StreamPreStateProcessor::new(
                state_id,
                is_start_state,
                state_type,
                app_ctx,
                query_ctx,
            ),
            logical_type,
            partner_processor: None,
            shared_lock: Arc::new(Mutex::new(())),
            every_loop_back: Arc::new(EveryLoopBack::new()),
        }
    }

    /// Set the positions whose events WITHIN is measured from. See
    /// `StreamPreStateProcessor::set_start_state_ids`.
    pub fn set_start_state_ids(&mut self, ids: Vec<usize>) {
        self.base_processor.set_start_state_ids(ids);
    }

    /// Link this side to the other side of the logical pattern.
    ///
    /// Call it on both sides. It replaces the partner's lock with this side's lock, so
    /// afterwards both use the same `shared_lock`.
    pub fn set_partner_processor(&mut self, partner: Arc<Mutex<LogicalPreStateProcessor>>) {
        let lock_to_share = Arc::clone(&self.shared_lock);

        self.partner_processor = Some(partner.clone());

        if let Ok(mut partner_guard) = partner.lock() {
            partner_guard.shared_lock = lock_to_share;
        }
    }

    pub fn logical_type(&self) -> LogicalType {
        self.logical_type
    }

    pub fn partner_processor(&self) -> Option<Arc<Mutex<LogicalPreStateProcessor>>> {
        self.partner_processor.clone()
    }

    // The methods below pass through to the base processor. Tests and the partner use them.
    pub fn new_count(&self) -> usize {
        self.base_processor.new_count()
    }

    pub fn pending_count(&self) -> usize {
        self.base_processor.pending_count()
    }

    pub fn init(&mut self) {
        self.base_processor.init();
    }

    /// True when the new list is empty. The partner calls this from `add_state`.
    pub fn is_new_and_every_list_empty(&self) -> bool {
        self.base_processor.new_count() == 0
    }

    /// Add a StateEvent straight to the new list. The partner calls this to mirror its
    /// states. Unlike `add_state`, it does not mark the state as changed. With WITHIN,
    /// expired states at the front of the new list are dropped first, so a side whose
    /// stream is quiet does not keep every mirrored state.
    pub fn add_event_to_new_list(&mut self, state_event: StateEvent) {
        let mut state = self.base_processor.state.lock().unwrap();
        self.base_processor.push_new_state(&mut state, state_event);
    }

    /// Clear the pending list. The partner calls this from `reset_state`.
    pub fn clear_pending_for_partner(&mut self) {
        let mut state = self.base_processor.state.lock().unwrap();
        state.clear_pending();
    }
}

impl Debug for LogicalPreStateProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogicalPreStateProcessor")
            .field("state_id", &self.base_processor.state_id())
            .field("is_start_state", &self.base_processor.is_start_state())
            .field("logical_type", &self.logical_type)
            .field("state_type", &self.base_processor.state_type())
            .field("has_partner", &self.partner_processor.is_some())
            .finish()
    }
}

impl PreStateProcessor for LogicalPreStateProcessor {
    fn init(&mut self) {
        self.base_processor.init();
    }

    fn process(&mut self, chunk: Option<Box<dyn ComplexEvent>>) -> Option<Box<dyn ComplexEvent>> {
        self.process_and_return(chunk)
    }

    fn add_state(&mut self, state_event: StateEvent) {
        let _lock = self.shared_lock.lock().unwrap();

        self.base_processor.add_state(state_event.clone());

        // Mirror the state to the partner
        if let Some(ref partner) = self.partner_processor {
            if let Ok(mut partner_guard) = partner.lock() {
                // At a start state or in a sequence, the partner gets the state only if its
                // new list is empty
                if self.base_processor.is_start_state()
                    || self.base_processor.state_type() == StateType::Sequence
                {
                    if partner_guard.is_new_and_every_list_empty() {
                        partner_guard.add_event_to_new_list(state_event);
                    }
                } else {
                    partner_guard.add_event_to_new_list(state_event);
                }
            }
        }
    }

    fn add_every_state(&mut self, state_event: StateEvent) {
        let _lock = self.shared_lock.lock().unwrap();

        // Empty the group's positions and every later one, from whichever side comes
        // first, so both sides get the same state. Empty slots, not blank events, so the
        // OR check does not see the partner as filled and WITHIN does not read a
        // timestamp of 0 from them.
        // The partner's lock is held only inside the `if let`, not while this side is
        // updated.
        let own_id = self.base_processor.state_id();
        let mut state_event = state_event;
        if let Some(mut partner) = self
            .partner_processor
            .as_ref()
            .and_then(|partner| partner.lock().ok())
        {
            let group_start = own_id.min(partner.base_processor.state_id());
            clear_slots_from(&mut state_event, group_start);
            partner.add_event_to_new_list(state_event.clone());
        } else {
            clear_slots_from(&mut state_event, own_id);
        }
        self.base_processor.add_every_state(state_event);
    }

    fn every_loop_back(&self) -> &Arc<EveryLoopBack> {
        &self.every_loop_back
    }

    fn move_new_to_pending(&mut self) {
        let _lock = self.shared_lock.lock().unwrap();

        // Move new states to pending on both sides
        self.base_processor.move_new_to_pending();

        if let Some(ref partner) = self.partner_processor {
            if let Ok(mut partner_guard) = partner.lock() {
                partner_guard.base_processor.move_new_to_pending();
            }
        }
    }

    fn clear_state(&mut self) {
        let _lock = self.shared_lock.lock().unwrap();

        // OR always clears both sides. AND clears only when both sides have the same
        // pending count, or when there is no partner.
        let should_clear = match self.logical_type {
            LogicalType::Or => true,
            LogicalType::And => {
                if let Some(ref partner) = self.partner_processor {
                    if let Ok(partner_guard) = partner.lock() {
                        self.pending_count() == partner_guard.pending_count()
                    } else {
                        false
                    }
                } else {
                    true
                }
            }
        };

        if should_clear {
            self.base_processor.clear_state();

            if let Some(ref partner) = self.partner_processor {
                if let Ok(mut partner_guard) = partner.lock() {
                    partner_guard.clear_pending_for_partner();

                    // A start state with nothing new needs init again to accept new matches
                    if partner_guard.base_processor.is_start_state()
                        && partner_guard.base_processor.new_count() == 0
                    {
                        partner_guard.init();
                    }
                }
            }
        }
    }

    fn process_and_return(
        &mut self,
        chunk: Option<Box<dyn ComplexEvent>>,
    ) -> Option<Box<dyn ComplexEvent>> {
        let _lock = self.shared_lock.lock().unwrap();

        let stream_event = match chunk {
            Some(event) => {
                match event
                    .as_any()
                    .downcast_ref::<crate::core::event::stream::stream_event::StreamEvent>()
                {
                    Some(se) => se.clone(),
                    None => return None,
                }
            }
            None => return None,
        };

        let state_id = self.base_processor.state_id();
        let state = self.base_processor.state.lock().unwrap();
        let pending_states: Vec<StateEvent> = state.get_pending_list().iter().cloned().collect();
        drop(state); // release the state lock before the loop takes it again

        let mut return_events: Vec<StateEvent> = Vec::new();
        let mut indices_to_remove: Vec<usize> = Vec::new();

        for (idx, mut pending_state) in pending_states.into_iter().enumerate() {
            // A state past the WITHIN limit can never complete, so drop it unmatched
            if self
                .base_processor
                .is_expired(&pending_state, stream_event.timestamp)
            {
                indices_to_remove.push(idx);
                continue;
            }

            // OR: the partner already filled its position, so drop this state
            if self.logical_type == LogicalType::Or {
                if let Some(ref partner) = self.partner_processor {
                    if let Ok(partner_guard) = partner.lock() {
                        let partner_state_id = partner_guard.base_processor.state_id();
                        if pending_state.get_stream_event(partner_state_id).is_some() {
                            indices_to_remove.push(idx);
                            continue;
                        }
                    }
                }
            }

            // An event more than WITHIN before the start does not match. A pattern keeps
            // the state waiting. A sequence must match each event in turn, so it is broken.
            if !self
                .base_processor
                .is_within(&pending_state, stream_event.timestamp)
            {
                if self.base_processor.state_type() == StateType::Sequence {
                    indices_to_remove.push(idx);
                }
                continue;
            }

            // No step condition is checked here, so every other state matches
            pending_state.set_event(state_id, stream_event.clone());
            return_events.push(pending_state);
            indices_to_remove.push(idx);
        }

        // Remove in reverse so earlier indices stay valid
        if !indices_to_remove.is_empty() {
            let mut state = self.base_processor.state.lock().unwrap();
            let pending_list = state.get_pending_list_mut();
            for &idx in indices_to_remove.iter().rev() {
                if idx < pending_list.len() {
                    pending_list.remove(idx);
                }
            }
        }

        // Only the first matched state is returned. Any others are removed from pending
        // but not returned.
        if return_events.is_empty() {
            None
        } else {
            Some(Box::new(return_events.into_iter().next().unwrap()))
        }
    }

    fn set_within_time(&mut self, within_time: i64) {
        self.base_processor.set_within_time(within_time);
    }

    fn expire_events(&mut self, timestamp: i64) {
        self.base_processor.expire_events(timestamp);
    }

    fn state_id(&self) -> usize {
        self.base_processor.state_id()
    }

    fn is_start_state(&self) -> bool {
        self.base_processor.is_start_state()
    }

    fn get_shared_state(
        &self,
    ) -> Arc<crate::core::query::input::stream::state::shared_processor_state::ProcessorSharedState>
    {
        self.base_processor.get_shared_state()
    }

    fn this_state_post_processor(&self) -> Option<Arc<Mutex<dyn crate::core::query::input::stream::state::post_state_processor::PostStateProcessor>>>{
        self.base_processor.this_state_post_processor()
    }

    fn state_changed(&self) {
        self.base_processor.state_changed();
    }

    fn has_state_changed(&self) -> bool {
        self.base_processor.has_state_changed()
    }
}

// ===== Tests =====

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::event::stream::stream_event::StreamEvent;

    fn create_test_context() -> (Arc<EventFluxAppContext>, Arc<EventFluxQueryContext>) {
        use crate::core::config::eventflux_context::EventFluxContext;
        use crate::query_api::eventflux_app::EventFluxApp;

        let eventflux_context = Arc::new(EventFluxContext::new());
        let app = Arc::new(EventFluxApp::new("TestApp".to_string()));
        let app_ctx = Arc::new(EventFluxAppContext::new(
            eventflux_context,
            "test_app".to_string(),
            app,
            String::new(),
        ));
        let query_ctx = Arc::new(EventFluxQueryContext::new(
            app_ctx.clone(),
            "test_query".to_string(),
            None,
        ));
        (app_ctx, query_ctx)
    }

    // ===== Constructor Tests =====

    #[test]
    fn test_new_and_processor() {
        let (app_ctx, query_ctx) = create_test_context();
        let processor = LogicalPreStateProcessor::new(
            0,
            true,
            LogicalType::And,
            StateType::Pattern,
            app_ctx,
            query_ctx,
        );

        assert_eq!(processor.logical_type(), LogicalType::And);
        assert_eq!(processor.state_id(), 0);
        assert!(processor.is_start_state());
        assert!(processor.partner_processor().is_none());
    }

    #[test]
    fn test_new_or_processor() {
        let (app_ctx, query_ctx) = create_test_context();
        let processor = LogicalPreStateProcessor::new(
            1,
            false,
            LogicalType::Or,
            StateType::Sequence,
            app_ctx,
            query_ctx,
        );

        assert_eq!(processor.logical_type(), LogicalType::Or);
        assert_eq!(processor.state_id(), 1);
        assert!(!processor.is_start_state());
    }

    // ===== Partner Coordination Tests =====

    #[test]
    fn test_set_partner_processor() {
        let (app_ctx, query_ctx) = create_test_context();
        let mut processor_a = LogicalPreStateProcessor::new(
            0,
            true,
            LogicalType::And,
            StateType::Pattern,
            app_ctx.clone(),
            query_ctx.clone(),
        );
        let processor_b = Arc::new(Mutex::new(LogicalPreStateProcessor::new(
            1,
            false,
            LogicalType::And,
            StateType::Pattern,
            app_ctx,
            query_ctx,
        )));

        processor_a.set_partner_processor(processor_b.clone());

        assert!(processor_a.partner_processor().is_some());

        // Verify shared lock
        let partner = processor_a.partner_processor().unwrap();
        let partner_guard = partner.lock().unwrap();
        assert!(Arc::ptr_eq(
            &processor_a.shared_lock,
            &partner_guard.shared_lock
        ));
    }

    #[test]
    fn test_partner_bidirectional() {
        let (app_ctx, query_ctx) = create_test_context();
        let processor_a = Arc::new(Mutex::new(LogicalPreStateProcessor::new(
            0,
            true,
            LogicalType::And,
            StateType::Pattern,
            app_ctx.clone(),
            query_ctx.clone(),
        )));
        let processor_b = Arc::new(Mutex::new(LogicalPreStateProcessor::new(
            1,
            false,
            LogicalType::And,
            StateType::Pattern,
            app_ctx,
            query_ctx,
        )));

        // Wire together
        processor_a
            .lock()
            .unwrap()
            .set_partner_processor(processor_b.clone());
        processor_b
            .lock()
            .unwrap()
            .set_partner_processor(processor_a.clone());

        // Verify both have partners
        assert!(processor_a.lock().unwrap().partner_processor().is_some());
        assert!(processor_b.lock().unwrap().partner_processor().is_some());
    }

    // ===== Debug Implementation Test =====

    #[test]
    fn test_debug_impl() {
        let (app_ctx, query_ctx) = create_test_context();
        let processor = LogicalPreStateProcessor::new(
            0,
            true,
            LogicalType::And,
            StateType::Pattern,
            app_ctx,
            query_ctx,
        );

        let debug_str = format!("{:?}", processor);
        assert!(debug_str.contains("LogicalPreStateProcessor"));
        assert!(debug_str.contains("logical_type"));
    }

    // ===== Functional Tests =====

    #[test]
    fn test_and_processor_initialization() {
        let (app_ctx, query_ctx) = create_test_context();

        let proc_a = Arc::new(Mutex::new(LogicalPreStateProcessor::new(
            0,
            true,
            LogicalType::And,
            StateType::Pattern,
            app_ctx.clone(),
            query_ctx.clone(),
        )));
        let proc_b = Arc::new(Mutex::new(LogicalPreStateProcessor::new(
            1,
            false,
            LogicalType::And,
            StateType::Pattern,
            app_ctx,
            query_ctx,
        )));

        proc_a.lock().unwrap().set_partner_processor(proc_b.clone());
        proc_b.lock().unwrap().set_partner_processor(proc_a.clone());

        proc_a.lock().unwrap().init();
        proc_b.lock().unwrap().init();

        assert_eq!(proc_a.lock().unwrap().new_count(), 1);
        assert_eq!(proc_b.lock().unwrap().new_count(), 0);
    }

    /// Two linked start sides of an AND group, at positions 0 and 1
    fn linked_and_group() -> (
        Arc<Mutex<LogicalPreStateProcessor>>,
        Arc<Mutex<LogicalPreStateProcessor>>,
    ) {
        let (app_ctx, query_ctx) = create_test_context();
        let new_side = |state_id: usize| {
            Arc::new(Mutex::new(LogicalPreStateProcessor::new(
                state_id,
                true,
                LogicalType::And,
                StateType::Pattern,
                app_ctx.clone(),
                query_ctx.clone(),
            )))
        };
        let left = new_side(0);
        let right = new_side(1);
        left.lock().unwrap().set_partner_processor(right.clone());
        right.lock().unwrap().set_partner_processor(left.clone());
        (left, right)
    }

    /// An EVERY loop back empties the group's positions on both sides, whichever side
    /// it comes through, instead of writing blank events with timestamp 0, which WITHIN
    /// would read as a very old start
    #[test]
    fn test_add_every_state_leaves_group_positions_empty() {
        for caller_is_left in [true, false] {
            let (left, right) = linked_and_group();
            let mut finished = StateEvent::new(2, 0);
            finished.set_event(0, StreamEvent::new(1_700_000_000_000, 0, 0, 0));
            finished.set_event(1, StreamEvent::new(1_700_000_000_500, 0, 0, 0));
            let caller = if caller_is_left { &left } else { &right };
            caller.lock().unwrap().add_every_state(finished);

            for side in [&left, &right] {
                let guard = side.lock().unwrap();
                let state = guard.base_processor.state.lock().unwrap();
                let looped_back = state.get_new_list().back().expect("loop back state");
                assert!(
                    looped_back.stream_events.iter().all(Option::is_none),
                    "caller_is_left={caller_is_left}"
                );
            }
        }
    }

    /// Mirroring a state to the partner drops expired states at the front of its new
    /// list, so a quiet side stays bounded
    #[test]
    fn test_add_event_to_new_list_drops_expired_front() {
        let (_left, right) = linked_and_group();
        let mut right = right.lock().unwrap();
        right.set_within_time(5000);
        right.add_event_to_new_list(state_started_at(1000));
        right.add_event_to_new_list(state_started_at(7000));
        assert_eq!(right.new_count(), 1);
    }

    /// One filled position, 0, with an event at `timestamp`
    fn state_started_at(timestamp: i64) -> StateEvent {
        let mut state = StateEvent::new(2, 0);
        state.set_event(0, StreamEvent::new(timestamp, 0, 0, 0));
        state
    }

    /// A non start AND side at position 1 with WITHIN 5 s and one pending state that
    /// started at 10000
    fn side_waiting_on_state(state_type: StateType) -> LogicalPreStateProcessor {
        let (app_ctx, query_ctx) = create_test_context();
        let mut side = LogicalPreStateProcessor::new(
            1,
            false,
            LogicalType::And,
            state_type,
            app_ctx,
            query_ctx,
        );
        side.set_within_time(5000);
        side.add_state(state_started_at(10_000));
        side.update_state();
        side
    }

    /// Match an event at `timestamp` through the trait, as the runtime does
    fn match_event(side: &mut LogicalPreStateProcessor, timestamp: i64) -> bool {
        let side: &mut dyn PreStateProcessor = side;
        side.process_and_return(Some(Box::new(StreamEvent::new(timestamp, 0, 0, 0))))
            .is_some()
    }

    #[test]
    fn test_within_boundary_event_matches() {
        let mut side = side_waiting_on_state(StateType::Pattern);
        assert!(match_event(&mut side, 15_000));
        assert_eq!(side.pending_count(), 0);
    }

    #[test]
    fn test_expired_state_dropped_without_match() {
        let mut side = side_waiting_on_state(StateType::Pattern);
        assert!(!match_event(&mut side, 15_001));
        assert_eq!(side.pending_count(), 0);
    }

    /// An event more than WITHIN before the start does not match. A pattern keeps the
    /// state, a sequence is broken by it.
    #[test]
    fn test_too_early_event_kept_in_pattern_dropped_in_sequence() {
        let mut pattern_side = side_waiting_on_state(StateType::Pattern);
        assert!(!match_event(&mut pattern_side, 4_000));
        assert_eq!(pattern_side.pending_count(), 1);

        let mut sequence_side = side_waiting_on_state(StateType::Sequence);
        assert!(!match_event(&mut sequence_side, 4_000));
        assert_eq!(sequence_side.pending_count(), 0);
    }

    /// The trait's process() goes through the logical matching, which takes a matched
    /// state out of pending. The base processor in PATTERN mode would keep it.
    #[test]
    fn test_process_uses_logical_matching() {
        let mut side = side_waiting_on_state(StateType::Pattern);
        let side_dyn: &mut dyn PreStateProcessor = &mut side;
        let result = side_dyn.process(Some(Box::new(StreamEvent::new(12_000, 0, 0, 0))));
        assert!(result.is_some());
        assert_eq!(side.pending_count(), 0);
    }
}
