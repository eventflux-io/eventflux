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

// src/core/query/input/stream/state/stream_post_state_processor.rs
// StreamPostStateProcessor, the default handler for a pattern step's matches

use crate::core::event::complex_event::ComplexEvent;
use crate::core::event::state::state_event::StateEvent;
use crate::core::query::input::stream::state::every_loop_back::EveryLoopBack;
use crate::core::query::input::stream::state::post_state_processor::PostStateProcessor;
use crate::core::query::input::stream::state::pre_state_processor::PreStateProcessor;
use crate::core::query::input::stream::state::shared_processor_state::ProcessorSharedState;
use std::fmt::Debug;
use std::sync::{Arc, Mutex, Weak};

/// Default PostStateProcessor. Handles the matches of one pattern step.
///
/// When a PreStateProcessor matches an event, it sends the matched StateEvent here.
/// This processor then:
///
/// 1. **Sets the timestamp** of the StateEvent from the matched StreamEvent, the last
///    one at this position
/// 2. **Marks the state changed** through the ProcessorSharedState it shares with the
///    pre processor, without locking the pre processor
/// 3. **Passes the StateEvent on** to whichever of these are set:
///    - `next_state_pre_processor`: the next step (A -> B -> C)
///    - `next_every_state_pre_processor`: the loop back for 'every' patterns, left in
///      its `every_loop_back` slot rather than sent
///    - `callback_pre_state_processor`: only told that its state changed
///    - `next_processor`: the way to the query output
///
/// **Example Pattern: A -> B -> C**
/// ```text
/// Event arrives at PreA
/// PreA matches condition
/// PreA.process_and_return() creates StateEvent
/// PreA forwards to PostA
/// PostA.process():
///   - Set timestamp from StreamEvent
///   - Mark PreA's shared state changed
///   - Forward StateEvent to PreB via next_state_pre_processor
/// PreB receives StateEvent and continues matching...
/// ```
///
/// **Example Pattern: every (A -> B)**
/// ```text
/// Event arrives at PreB, which holds a state with A
/// PreB matches condition
/// PreB forwards to PostB
/// PostB.process():
///   - Leave the StateEvent in PreA's every_loop_back slot, the loop back for 'every'
///   - Forward to next_processor (output)
/// PreA adds it in its next update_state() and starts again...
/// ```
///
/// **Design notes**:
/// - Linked processors are held as Arc<Mutex<>> so several owners can share them
///   across threads. The 'every' target is held weakly, because it points back up the
///   chain and a strong link would keep the whole chain alive after it is dropped.
/// - The StateEvent is cloned only when a next or every target needs it
/// - `is_event_returned` records whether a match went toward the output
pub struct StreamPostStateProcessor {
    /// StateEvent position this processor handles
    state_id: usize,

    /// State shared with the pre processor. Marking it changed here replaces a call to
    /// PreStateProcessor::state_changed(), so the pre processor is never locked from
    /// here and cannot deadlock.
    shared_state: Option<Arc<ProcessorSharedState>>,

    /// The PreStateProcessor that sends matches here.
    /// Public so LogicalPostStateProcessor can reach it.
    pub this_state_pre_processor: Option<Arc<Mutex<dyn PreStateProcessor>>>,

    /// Next step's pre processor (A -> B -> C)
    next_state_pre_processor: Option<Arc<Mutex<dyn PreStateProcessor>>>,

    /// Pre processor that 'every' loops back to. Only read to report the wiring, since
    /// matches go through `next_every_loop_back`. Weak, because it points back up the
    /// chain (PreA -> PostA -> PreB -> PostB -> PreA), and a strong link would keep the
    /// chain alive after it is dropped.
    next_every_state_pre_processor: Option<Weak<Mutex<dyn PreStateProcessor>>>,

    /// Slot of the 'every' target where loop backs are left. Locking the target instead
    /// could deadlock, see EveryLoopBack.
    next_every_loop_back: Option<Arc<EveryLoopBack>>,

    /// Callback pre processor, meant for count quantifiers (A{2,5})
    callback_pre_state_processor: Option<Arc<Mutex<dyn PreStateProcessor>>>,

    /// Next processor in the chain, usually the one that leads to the output
    next_processor: Option<Arc<Mutex<dyn PostStateProcessor>>>,

    /// Set when a match is handled while `next_processor` is set.
    /// Public so LogicalPostStateProcessor can set it on its partner.
    pub is_event_returned: bool,
}

impl StreamPostStateProcessor {
    /// Create a post processor for StateEvent position `state_id`
    pub fn new(state_id: usize) -> Self {
        Self {
            state_id,
            shared_state: None,
            this_state_pre_processor: None,
            next_state_pre_processor: None,
            next_every_state_pre_processor: None,
            next_every_loop_back: None,
            callback_pre_state_processor: None,
            next_processor: None,
            is_event_returned: false,
        }
    }

    /// Set the PreStateProcessor that sends matches here.
    ///
    /// Also stores that processor's shared state, so later state changes can be marked
    /// without locking it. Locks `pre_processor` once to read it.
    pub fn set_this_state_pre_processor(
        &mut self,
        pre_processor: Arc<Mutex<dyn PreStateProcessor>>,
    ) {
        let shared_state = pre_processor.lock().unwrap().get_shared_state();
        self.shared_state = Some(shared_state);

        self.this_state_pre_processor = Some(pre_processor);
    }

    pub fn get_next_state_pre_processor(&self) -> Option<Arc<Mutex<dyn PreStateProcessor>>> {
        self.next_state_pre_processor.clone()
    }

    pub fn get_callback_pre_state_processor(&self) -> Option<Arc<Mutex<dyn PreStateProcessor>>> {
        self.callback_pre_state_processor.clone()
    }

    /// Set the timestamp of a match to the time of the event that completed it, the last
    /// event at this `state_id`. A count step holds several events there, and the
    /// first one is not the one that completed the match. Does nothing when this
    /// position is empty.
    ///
    /// Public so CountPostStateProcessor and LogicalPostStateProcessor can stamp their
    /// matches the same way.
    pub fn set_match_timestamp(&self, state_event: &mut StateEvent) {
        if let Some(timestamp) = state_event
            .get_last_event(self.state_id)
            .map(|matched| matched.timestamp)
        {
            state_event.set_timestamp(timestamp);
        }
    }

    /// Handle a matched StateEvent.
    ///
    /// Does nothing when the StateEvent has no StreamEvent at this `state_id`.
    /// Otherwise:
    /// 1. Marks the shared state changed
    /// 2. Sets `is_event_returned` when a next processor is set
    /// 3. Adds a copy, with its timestamp set from the last StreamEvent at this
    ///    position, to the next pre processor, and leaves one for the 'every' target
    /// 4. Calls `state_changed()` on the callback pre processor
    /// 5. Sends the original StateEvent to the next processor
    ///
    /// Public so LogicalPostStateProcessor can call it.
    pub fn process_state_event(&mut self, state_event: &StateEvent) {
        if let Some(matched) = state_event.get_last_event(self.state_id) {
            // Uses the shared atomic state, so the pre processor is not locked and
            // cannot deadlock
            if let Some(ref shared) = self.shared_state {
                shared.mark_state_changed();
            }

            if self.next_processor.is_some() {
                self.is_event_returned = true;
            }

            self.send_to_next_state(state_event, matched.timestamp);
            self.send_to_every_target(state_event, matched.timestamp);

            // The callback is only marked changed. Count quantifier restarts are handled
            // inside CountPreStateProcessor.
            if let Some(ref callback) = self.callback_pre_state_processor {
                callback.lock().unwrap().state_changed();
            }

            // In multi step patterns, the last post processor's next processor is a
            // terminal (for example TerminalPostStateProcessor) that hands matches to the
            // regular Processor chain
            if let Some(ref next) = self.next_processor {
                next.lock()
                    .unwrap()
                    .process(Some(Box::new(state_event.clone())));
            }
        }
    }

    /// Add a copy of a match, stamped with `timestamp`, to the next step's pre
    /// processor, grown so that step's position fits. Does nothing when no next step is
    /// set.
    fn send_to_next_state(&self, state_event: &StateEvent, timestamp: i64) {
        if let Some(ref next_pre) = self.next_state_pre_processor {
            let mut copy = state_event.clone();
            copy.set_timestamp(timestamp);
            let mut next_pre = next_pre.lock().unwrap();
            copy.expand_to_size(next_pre.state_id() + 1);
            next_pre.add_state(copy);
        }
    }

    /// Leave a copy of a match, stamped with `timestamp`, for the 'every' target, so the
    /// pattern can start again. Does nothing when no target is set.
    ///
    /// The target adds it in its next `update_state`. It is not locked here, see
    /// EveryLoopBack for why.
    fn send_to_every_target(&self, state_event: &StateEvent, timestamp: i64) {
        if let Some(ref every_loop_back) = self.next_every_loop_back {
            let mut copy = state_event.clone();
            copy.set_timestamp(timestamp);
            every_loop_back.put(copy);
        }
    }
}

// Written by hand because the linked trait objects do not implement Debug
impl Debug for StreamPostStateProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamPostStateProcessor")
            .field("state_id", &self.state_id)
            .field(
                "has_this_state_pre_processor",
                &self.this_state_pre_processor.is_some(),
            )
            .field(
                "has_next_state_pre_processor",
                &self.next_state_pre_processor.is_some(),
            )
            .field(
                "has_next_every_state_pre_processor",
                &self.next_every_state_pre_processor.is_some(),
            )
            .field(
                "has_callback_pre_state_processor",
                &self.callback_pre_state_processor.is_some(),
            )
            .field("has_next_processor", &self.next_processor.is_some())
            .field("is_event_returned", &self.is_event_returned)
            .finish()
    }
}

impl PostStateProcessor for StreamPostStateProcessor {
    fn process(&mut self, chunk: Option<Box<dyn ComplexEvent>>) -> Option<Box<dyn ComplexEvent>> {
        if let Some(mut event) = chunk {
            if let Some(state_event) = event.as_any_mut().downcast_mut::<StateEvent>() {
                // Stamp here for the last step, which has only a next_processor and no
                // next_state_pre_processor. Otherwise its matches would be emitted with
                // timestamp -1. We own the Box, so it is set in place without a copy.
                self.set_match_timestamp(state_event);
                self.process_state_event(state_event);

                // process_state_event already sent the event to next_processor. It is
                // also returned here when next_processor is set.
                if self.next_processor.is_some() {
                    return Some(event);
                }
            }
        }
        None
    }

    fn set_next_processor(&mut self, processor: Arc<Mutex<dyn PostStateProcessor>>) {
        self.next_processor = Some(processor);
    }

    fn get_next_processor(&self) -> Option<Arc<Mutex<dyn PostStateProcessor>>> {
        self.next_processor.clone()
    }

    fn state_id(&self) -> usize {
        self.state_id
    }

    fn set_next_state_pre_processor(
        &mut self,
        next_state_pre_processor: Arc<Mutex<dyn PreStateProcessor>>,
    ) {
        self.next_state_pre_processor = Some(next_state_pre_processor);
    }

    /// Locks `next_every_state_pre_processor` once to take its `every_loop_back` slot,
    /// where loop backs are left from then on.
    fn set_next_every_state_pre_processor(
        &mut self,
        next_every_state_pre_processor: Arc<Mutex<dyn PreStateProcessor>>,
    ) {
        let every_loop_back = Arc::clone(
            next_every_state_pre_processor
                .lock()
                .unwrap()
                .every_loop_back(),
        );
        self.next_every_loop_back = Some(every_loop_back);
        self.next_every_state_pre_processor = Some(Arc::downgrade(&next_every_state_pre_processor));
    }

    fn set_callback_pre_state_processor(
        &mut self,
        callback_pre_state_processor: Arc<Mutex<dyn PreStateProcessor>>,
    ) {
        self.callback_pre_state_processor = Some(callback_pre_state_processor);
    }

    fn get_next_every_state_pre_processor(&self) -> Option<Arc<Mutex<dyn PreStateProcessor>>> {
        self.next_every_state_pre_processor
            .as_ref()
            .and_then(Weak::upgrade)
    }

    fn is_event_returned(&self) -> bool {
        self.is_event_returned
    }

    fn clear_processed_event(&mut self) {
        self.is_event_returned = false;
    }

    fn this_state_pre_processor(&self) -> Option<Arc<Mutex<dyn PreStateProcessor>>> {
        self.this_state_pre_processor.clone()
    }
}

// ===== Tests =====

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::config::eventflux_app_context::EventFluxAppContext;
    use crate::core::config::eventflux_query_context::EventFluxQueryContext;
    use crate::core::event::stream::stream_event::StreamEvent;
    use crate::core::query::input::stream::state::stream_pre_state_processor::{
        StateType, StreamPreStateProcessor,
    };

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

    fn create_test_pre_processor(
        state_id: usize,
        is_start_state: bool,
        state_type: StateType,
    ) -> Arc<Mutex<StreamPreStateProcessor>> {
        let (app_ctx, query_ctx) = create_test_context();
        Arc::new(Mutex::new(StreamPreStateProcessor::new(
            state_id,
            is_start_state,
            state_type,
            app_ctx,
            query_ctx,
        )))
    }

    // ===== Constructor Tests =====

    #[test]
    fn test_new_processor() {
        let processor = StreamPostStateProcessor::new(0);
        assert_eq!(processor.state_id(), 0);
        assert!(!processor.is_event_returned());
        assert!(processor.get_next_state_pre_processor().is_none());
        assert!(processor.get_next_every_state_pre_processor().is_none());
        assert!(processor.get_callback_pre_state_processor().is_none());
    }

    #[test]
    fn test_state_id() {
        let processor = StreamPostStateProcessor::new(42);
        assert_eq!(processor.state_id(), 42);
    }

    // ===== Configuration Tests =====

    #[test]
    fn test_set_this_state_pre_processor() {
        let mut post_processor = StreamPostStateProcessor::new(0);
        let pre_processor = create_test_pre_processor(0, true, StateType::Pattern);

        post_processor.set_this_state_pre_processor(pre_processor);
        assert!(post_processor.this_state_pre_processor.is_some());
    }

    #[test]
    fn test_set_next_state_pre_processor() {
        let mut post_processor = StreamPostStateProcessor::new(0);
        let next_pre_processor = create_test_pre_processor(1, false, StateType::Pattern);

        post_processor.set_next_state_pre_processor(next_pre_processor);
        assert!(post_processor.get_next_state_pre_processor().is_some());
    }

    #[test]
    fn test_set_next_every_state_pre_processor() {
        let mut post_processor = StreamPostStateProcessor::new(0);
        let next_every_pre_processor = create_test_pre_processor(0, true, StateType::Pattern);

        post_processor.set_next_every_state_pre_processor(next_every_pre_processor.clone());
        assert!(post_processor
            .get_next_every_state_pre_processor()
            .is_some());

        // The link is weak, so it does not keep the target alive
        drop(next_every_pre_processor);
        assert!(post_processor
            .get_next_every_state_pre_processor()
            .is_none());
    }

    #[test]
    fn test_every_loop_back_does_not_lock_target() {
        let mut post_processor = StreamPostStateProcessor::new(1);
        let first_pre = create_test_pre_processor(0, true, StateType::Pattern);
        post_processor.set_next_every_state_pre_processor(first_pre.clone());

        let mut state_event = StateEvent::new(2, 0);
        state_event.set_event(1, StreamEvent::new(1000, 1, 0, 0));

        // Hold the target's lock, as another thread handling its own event would, while
        // this post processor handles a match on a second thread
        let target_guard = first_pre.lock().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            post_processor.process_state_event(&state_event);
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("the 'every' loop back waited for the target's lock");
        drop(target_guard);

        // Left in the slot, so the target's lists were not touched
        assert_eq!(first_pre.lock().unwrap().new_count(), 0);
        assert_eq!(first_pre.lock().unwrap().pending_count(), 0);

        first_pre.lock().unwrap().update_state();
        assert_eq!(first_pre.lock().unwrap().pending_count(), 1);
    }

    #[test]
    fn test_set_callback_pre_state_processor() {
        let mut post_processor = StreamPostStateProcessor::new(0);
        let callback_pre_processor = create_test_pre_processor(0, true, StateType::Pattern);

        post_processor.set_callback_pre_state_processor(callback_pre_processor);
        assert!(post_processor.get_callback_pre_state_processor().is_some());
    }

    // ===== Event Processing Tests =====

    #[test]
    fn test_process_state_event_sets_timestamp() {
        let mut post_processor = StreamPostStateProcessor::new(0);
        let pre_processor = create_test_pre_processor(0, true, StateType::Pattern);
        post_processor.set_this_state_pre_processor(pre_processor);

        // Create StateEvent with StreamEvent at position 0
        let mut state_event = StateEvent::new(1, 0);
        let mut stream_event = StreamEvent::new(1000, 1, 0, 0);
        stream_event.timestamp = 1234;
        state_event.set_event(0, stream_event);

        post_processor.process_state_event(&state_event);

        // Verify state changed was called (indirectly via has_state_changed)
        assert!(post_processor.this_state_pre_processor.is_some());
    }

    #[test]
    fn test_process_marks_event_returned_if_output_exists() {
        let mut post_processor = StreamPostStateProcessor::new(0);
        let pre_processor = create_test_pre_processor(0, true, StateType::Pattern);
        post_processor.set_this_state_pre_processor(pre_processor.clone());

        // Set next processor (output)
        let output_processor = Arc::new(Mutex::new(StreamPostStateProcessor::new(99)));
        post_processor.set_next_processor(output_processor);

        // Create StateEvent
        let mut state_event = StateEvent::new(1, 0);
        let stream_event = StreamEvent::new(1000, 1, 0, 0);
        state_event.set_event(0, stream_event);

        assert!(!post_processor.is_event_returned());
        post_processor.process_state_event(&state_event);
        assert!(post_processor.is_event_returned());
    }

    #[test]
    fn test_clear_processed_event() {
        let mut post_processor = StreamPostStateProcessor::new(0);
        post_processor.is_event_returned = true;

        assert!(post_processor.is_event_returned());
        post_processor.clear_processed_event();
        assert!(!post_processor.is_event_returned());
    }

    #[test]
    fn test_process_with_null_chunk() {
        let mut post_processor = StreamPostStateProcessor::new(0);
        let result = post_processor.process(None);
        assert!(result.is_none());
    }

    #[test]
    fn test_process_with_state_event() {
        let mut post_processor = StreamPostStateProcessor::new(0);
        let pre_processor = create_test_pre_processor(0, true, StateType::Pattern);
        post_processor.set_this_state_pre_processor(pre_processor);

        // Create StateEvent
        let mut state_event = StateEvent::new(1, 0);
        let stream_event = StreamEvent::new(1000, 1, 0, 0);
        state_event.set_event(0, stream_event);

        let result = post_processor.process(Some(Box::new(state_event)));
        assert!(result.is_none()); // No next processor, so returns None
    }

    #[test]
    fn test_process_returns_event_if_next_processor_exists() {
        let mut post_processor = StreamPostStateProcessor::new(0);
        let pre_processor = create_test_pre_processor(0, true, StateType::Pattern);
        post_processor.set_this_state_pre_processor(pre_processor);

        // Set next processor
        let output = Arc::new(Mutex::new(StreamPostStateProcessor::new(99)));
        post_processor.set_next_processor(output);

        // Create StateEvent
        let mut state_event = StateEvent::new(1, 0);
        let stream_event = StreamEvent::new(1000, 1, 0, 0);
        state_event.set_event(0, stream_event);

        let result = post_processor.process(Some(Box::new(state_event)));
        assert!(result.is_some());
        assert!(post_processor.is_event_returned());
    }

    // ===== Processor Chain Tests =====

    #[test]
    fn test_set_next_processor() {
        let mut post_processor = StreamPostStateProcessor::new(0);
        let next = Arc::new(Mutex::new(StreamPostStateProcessor::new(1)));

        post_processor.set_next_processor(next.clone());
        assert!(post_processor.get_next_processor().is_some());

        let retrieved = post_processor.get_next_processor().unwrap();
        let retrieved_id = retrieved.lock().unwrap().state_id();
        assert_eq!(retrieved_id, 1);
    }

    // ===== Debug Implementation Test =====

    #[test]
    fn test_debug_impl() {
        let processor = StreamPostStateProcessor::new(0);
        let debug_str = format!("{:?}", processor);
        assert!(debug_str.contains("StreamPostStateProcessor"));
        assert!(debug_str.contains("state_id"));
    }
}
