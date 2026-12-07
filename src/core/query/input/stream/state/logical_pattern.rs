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

// logical_pattern.rs - runtime for SQL `A AND B` and `A OR B` patterns

use crate::core::config::eventflux_app_context::EventFluxAppContext;
use crate::core::config::eventflux_query_context::EventFluxQueryContext;
use crate::core::event::complex_event::ComplexEvent;
use crate::core::event::stream::stream_event::{for_each_stream_event, StreamEvent};
use crate::core::event::stream::stream_event_factory::StreamEventFactory;
use crate::core::event::value::AttributeValue;
use crate::core::executor::expression_executor::ExpressionExecutor;
use crate::core::query::input::stream::state::stream_pre_state_processor::{
    is_past_within, is_within_reach,
};
use crate::core::query::processor::{ProcessingMode, Processor};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// State shared by both sides of a SQL `A AND B` or `A OR B` pattern.
///
/// Each side's filter runs before an event is kept. OR emits each event at once with
/// NULLs for the other side. AND pairs an arriving event with the oldest waiting event
/// that fits the other side. A match joins the first side's attributes, then the second
/// side's, and takes the timestamp of the event that completed it.
pub struct LogicalPatternState {
    is_and: bool,
    /// False without EVERY. The pattern then has a single instance and stops after it
    /// matches or expires.
    is_every: bool,
    /// True once a pattern without EVERY has matched or expired
    finished: bool,
    /// WITHIN in milliseconds of event time. None means no limit.
    within: Option<i64>,
    /// AND only. Waiting events that fit only the first side, only the second side, or
    /// both, each in arrival order. Usually at most one of the three holds events,
    /// because an arriving event pairs with a waiting one whenever it can. With EVERY
    /// and WITHIN, an out of order event too early to pair also waits, so more than
    /// one can.
    first_only: VecDeque<StreamEvent>,
    second_only: VecDeque<StreamEvent>,
    either: VecDeque<StreamEvent>,
    first_len: usize,
    second_len: usize,
    first_filter: Option<Arc<dyn ExpressionExecutor>>,
    second_filter: Option<Arc<dyn ExpressionExecutor>>,
    factory: StreamEventFactory,
    next_processor: Option<Arc<Mutex<dyn Processor>>>,
}

impl LogicalPatternState {
    /// Create the state for one logical pattern.
    ///
    /// **Parameters**:
    /// - `is_and`: true for AND, false for OR
    /// - `is_every`: true when EVERY wraps the pattern
    /// - `within`: WITHIN in milliseconds of event time. None, 0 or less means no limit.
    /// - `first_len`, `second_len`: attribute count of each side's stream
    /// - `first_filter`, `second_filter`: each side's filter, which may read only that
    ///   side's own event. None takes every event.
    pub fn new(
        is_and: bool,
        is_every: bool,
        within: Option<i64>,
        first_len: usize,
        second_len: usize,
        first_filter: Option<Arc<dyn ExpressionExecutor>>,
        second_filter: Option<Arc<dyn ExpressionExecutor>>,
    ) -> Self {
        Self {
            is_and,
            is_every,
            finished: false,
            within: within.filter(|w| *w > 0),
            first_only: VecDeque::new(),
            second_only: VecDeque::new(),
            either: VecDeque::new(),
            first_len,
            second_len,
            first_filter,
            second_filter,
            factory: StreamEventFactory::new(first_len + second_len, 0, 0),
            next_processor: None,
        }
    }

    /// True when the event passes that side's filter, or the side has none. NULL
    /// counts as false.
    fn passes(&self, is_first: bool, event: &StreamEvent) -> bool {
        let filter = if is_first {
            &self.first_filter
        } else {
            &self.second_filter
        };
        filter.as_ref().is_none_or(|f| {
            matches!(
                f.execute(Some(event as &dyn ComplexEvent)),
                Some(AttributeValue::Bool(true))
            )
        })
    }

    /// True when an AND event is waiting for a partner
    fn has_waiting(&self) -> bool {
        !(self.first_only.is_empty() && self.second_only.is_empty() && self.either.is_empty())
    }

    /// Drops the waiting AND events more than WITHIN before `now`, so they cannot pair
    /// with a later event. A gap of exactly WITHIN is kept. Does nothing without WITHIN.
    ///
    /// Each queue is in arrival order, so this stops at the first event still valid and
    /// costs little per event. `take_partner` drops expired events behind a valid one.
    /// Without EVERY only the event that started the single instance waits, so once it
    /// expires the pattern is finished.
    fn expire(&mut self, now: i64) {
        let Some(within) = self.within else {
            return;
        };
        let mut dropped = false;
        for queue in [
            &mut self.first_only,
            &mut self.second_only,
            &mut self.either,
        ] {
            while queue
                .front()
                .is_some_and(|e| is_past_within(e.timestamp, now, within))
            {
                queue.pop_front();
                dropped = true;
            }
        }
        if dropped && !self.is_every {
            self.finish();
        }
    }

    /// Removes and returns the oldest event in `queue` that may pair with an event at
    /// `now`, meaning it is no more than `within` before or after `now`.
    ///
    /// Expired events met on the way are dropped. Events more than `within` after `now`
    /// stay, since a later event may still pair with them. With in order input the
    /// oldest event fits, so this looks at one event. Without a limit it takes the
    /// oldest event.
    fn take_partner(
        queue: &mut VecDeque<StreamEvent>,
        now: i64,
        within: Option<i64>,
    ) -> Option<StreamEvent> {
        let Some(within) = within else {
            return queue.pop_front();
        };
        let mut idx = 0;
        while let Some(waiting) = queue.get(idx) {
            if is_past_within(waiting.timestamp, now, within) {
                queue.remove(idx);
            } else if is_within_reach(waiting.timestamp, now, within) {
                return queue.remove(idx);
            } else {
                idx += 1;
            }
        }
        None
    }

    /// Takes one event that may fill the first side, the second side, or both, and
    /// returns the match it completes, if any. Each event fills at most one side.
    ///
    /// OR gives the event to the first side it fits. AND pairs it with the oldest
    /// waiting event that fits the other side, and keeps it waiting when there is none.
    /// An event that fits both sides waits undecided, so a later event can take either
    /// side against it. For `e1=S[v > 0] AND e2=S[v > 100]`, 200 then 50 gives
    /// [50, 200].
    ///
    /// With WITHIN, expired waiting events are dropped first, and two events more than
    /// WITHIN apart never pair. Without EVERY the first waiting event starts the single
    /// instance, so an event that cannot pair with it is ignored rather than kept.
    pub fn route(
        &mut self,
        fits_first: bool,
        fits_second: bool,
        event: &StreamEvent,
    ) -> Option<StreamEvent> {
        self.expire(event.timestamp);
        if self.finished {
            return None;
        }
        if !self.is_and {
            return match (fits_first, fits_second) {
                (true, _) => Some(self.complete(Some(event), None, event.timestamp)),
                (false, true) => Some(self.complete(None, Some(event), event.timestamp)),
                (false, false) => None,
            };
        }
        let now = event.timestamp;
        if fits_second {
            let waiting = Self::take_partner(&mut self.first_only, now, self.within)
                .or_else(|| Self::take_partner(&mut self.either, now, self.within));
            if let Some(first) = waiting {
                return Some(self.complete(Some(&first), Some(event), now));
            }
        }
        if fits_first {
            let waiting = Self::take_partner(&mut self.second_only, now, self.within)
                .or_else(|| Self::take_partner(&mut self.either, now, self.within));
            if let Some(second) = waiting {
                return Some(self.complete(Some(event), Some(&second), now));
            }
        }
        if !self.is_every && self.has_waiting() {
            return None;
        }
        let wait_on = match (fits_first, fits_second) {
            (true, true) => &mut self.either,
            (true, false) => &mut self.first_only,
            (false, true) => &mut self.second_only,
            (false, false) => return None,
        };
        wait_on.push_back(event.clone());
        None
    }

    /// Builds one match, with NULLs for a missing side. Without EVERY this is the last
    /// match, so the pattern is finished.
    fn complete(
        &mut self,
        first: Option<&StreamEvent>,
        second: Option<&StreamEvent>,
        timestamp: i64,
    ) -> StreamEvent {
        let mut event = self.factory.new_instance();
        event.timestamp = timestamp;
        for i in 0..self.first_len {
            event.before_window_data[i] = first
                .and_then(|f| f.before_window_data.get(i).cloned())
                .unwrap_or(AttributeValue::Null);
        }
        for j in 0..self.second_len {
            event.before_window_data[self.first_len + j] = second
                .and_then(|s| s.before_window_data.get(j).cloned())
                .unwrap_or(AttributeValue::Null);
        }
        if !self.is_every {
            self.finish();
        }
        event
    }

    /// Ends a pattern without EVERY. It ignores every later event and drops the events
    /// it was holding.
    fn finish(&mut self) {
        self.finished = true;
        self.first_only.clear();
        self.second_only.clear();
        self.either.clear();
    }
}

/// Which side a LogicalSideProcessor feeds
#[derive(Debug, Clone, Copy)]
pub enum LogicalSide {
    First,
    Second,
    /// Both sides read this stream. Each event is routed to one.
    SameStream,
}

/// Subscribes to one stream of a logical pattern and hands each of its StreamEvents to
/// the shared LogicalPatternState.
///
/// Matches are sent to the next processor after the state lock is released, so a
/// query whose output feeds one of its own input streams does not lock it twice.
pub struct LogicalSideProcessor {
    shared: Arc<Mutex<LogicalPatternState>>,
    side: LogicalSide,
    app_ctx: Arc<EventFluxAppContext>,
    query_ctx: Arc<EventFluxQueryContext>,
}

impl LogicalSideProcessor {
    pub const fn new(
        shared: Arc<Mutex<LogicalPatternState>>,
        side: LogicalSide,
        app_ctx: Arc<EventFluxAppContext>,
        query_ctx: Arc<EventFluxQueryContext>,
    ) -> Self {
        Self {
            shared,
            side,
            app_ctx,
            query_ctx,
        }
    }
}

impl std::fmt::Debug for LogicalSideProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogicalSideProcessor")
            .field("side", &self.side)
            .finish()
    }
}

impl Processor for LogicalSideProcessor {
    fn process(&self, chunk: Option<Box<dyn ComplexEvent>>) {
        let (matches, next) = {
            let Ok(mut state) = self.shared.lock() else {
                return;
            };
            let mut matches = Vec::new();
            for_each_stream_event(chunk, |se| {
                let (fits_first, fits_second) = match self.side {
                    LogicalSide::First => (state.passes(true, se), false),
                    LogicalSide::Second => (false, state.passes(false, se)),
                    LogicalSide::SameStream => (state.passes(true, se), state.passes(false, se)),
                };
                matches.extend(state.route(fits_first, fits_second, se));
            });
            (matches, state.next_processor.clone())
        };
        let Some(next) = next else {
            return;
        };
        for matched in matches {
            if let Ok(proc) = next.lock() {
                proc.process(Some(Box::new(matched)));
            }
        }
    }

    fn next_processor(&self) -> Option<Arc<Mutex<dyn Processor>>> {
        self.shared
            .lock()
            .ok()
            .and_then(|s| s.next_processor.clone())
    }

    fn set_next_processor(&mut self, next: Option<Arc<Mutex<dyn Processor>>>) {
        if let Ok(mut state) = self.shared.lock() {
            state.next_processor = next;
        }
    }

    fn clone_processor(&self, _ctx: &Arc<EventFluxQueryContext>) -> Box<dyn Processor> {
        Box::new(Self {
            shared: Arc::clone(&self.shared),
            side: self.side,
            app_ctx: Arc::clone(&self.app_ctx),
            query_ctx: Arc::clone(&self.query_ctx),
        })
    }

    fn get_eventflux_app_context(&self) -> Arc<EventFluxAppContext> {
        Arc::clone(&self.app_ctx)
    }

    fn get_eventflux_query_context(&self) -> Arc<EventFluxQueryContext> {
        Arc::clone(&self.query_ctx)
    }

    fn get_processing_mode(&self) -> ProcessingMode {
        ProcessingMode::DEFAULT
    }

    fn is_stateful(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One INT attribute event at `timestamp`
    fn event(timestamp: i64, id: i32) -> StreamEvent {
        let mut e = StreamEvent::new(timestamp, 1, 0, 0);
        e.before_window_data = vec![AttributeValue::Int(id)];
        e
    }

    /// AND state over two one INT streams with no filters
    fn and_state(is_every: bool, within: Option<i64>) -> LogicalPatternState {
        LogicalPatternState::new(true, is_every, within, 1, 1, None, None)
    }

    /// Ids of a match, first side then second
    fn ids(matched: Option<StreamEvent>) -> Option<Vec<AttributeValue>> {
        matched.map(|m| m.before_window_data)
    }

    fn pair(a: i32, b: i32) -> Option<Vec<AttributeValue>> {
        Some(vec![AttributeValue::Int(a), AttributeValue::Int(b)])
    }

    #[test]
    fn test_and_pairs_within_and_on_boundary() {
        let mut state = and_state(true, Some(5000));
        assert_eq!(ids(state.route(true, false, &event(100_000, 1))), None);
        assert_eq!(
            ids(state.route(false, true, &event(105_000, 2))),
            pair(1, 2)
        );
    }

    #[test]
    fn test_and_drops_expired_partner() {
        let mut state = and_state(true, Some(5000));
        state.route(true, false, &event(100_000, 1));
        assert_eq!(ids(state.route(false, true, &event(105_001, 2))), None);
        // The late B now waits for an A of its own
        assert_eq!(
            ids(state.route(true, false, &event(106_000, 3))),
            pair(3, 2)
        );
    }

    /// Without EVERY, an out of order event too early to pair is ignored. It neither
    /// waits nor ends the instance when it would have expired.
    #[test]
    fn test_and_without_every_ignores_too_early_event() {
        let mut state = and_state(false, Some(5000));
        state.route(true, false, &event(100_000, 1));
        assert_eq!(ids(state.route(false, true, &event(90_000, 9))), None);
        assert_eq!(
            ids(state.route(false, true, &event(101_000, 20))),
            pair(1, 20)
        );
    }

    /// With EVERY, a partner behind a too early front event is still found
    #[test]
    fn test_and_every_pairs_partner_behind_front() {
        let mut state = and_state(true, Some(5000));
        state.route(true, false, &event(100_000, 1));
        state.route(true, false, &event(90_000, 9));
        assert_eq!(ids(state.route(false, true, &event(91_000, 2))), pair(9, 2));
        // A(1) still waits and pairs with an on time B
        assert_eq!(
            ids(state.route(false, true, &event(101_000, 3))),
            pair(1, 3)
        );
    }

    /// An expired event behind a too early front event is dropped while looking for a
    /// partner, so a later out of order event cannot pair with it
    #[test]
    fn test_and_every_drops_expired_event_behind_front() {
        let mut state = and_state(true, Some(5000));
        state.route(true, false, &event(106_000, 1));
        state.route(true, false, &event(90_000, 9));
        // Too early for A(1), and 9 s after A(9), which expires
        assert_eq!(ids(state.route(false, true, &event(99_000, 2))), None);
        // Only 2 s after A(9), but A(9) is gone
        assert_eq!(ids(state.route(false, true, &event(92_000, 3))), None);
    }

    #[test]
    fn test_within_arithmetic_is_exact_at_the_extremes() {
        // A start far below zero with the largest limit. A saturating subtraction would
        // call this inside the limit.
        assert!(is_past_within(-10, i64::MAX, i64::MAX));
        assert!(!is_within_reach(-10, i64::MAX, i64::MAX));
        // Exactly the limit apart, and a now before the start
        assert!(!is_past_within(i64::MIN, -1, i64::MAX));
        assert!(is_within_reach(i64::MIN, -1, i64::MAX));
        assert!(!is_past_within(0, i64::MIN, 1));
    }

    #[test]
    fn test_and_without_every_finishes_on_expiry() {
        let mut state = and_state(false, Some(5000));
        state.route(true, false, &event(0, 1));
        assert_eq!(ids(state.route(false, true, &event(6000, 2))), None);
        assert_eq!(ids(state.route(true, false, &event(7000, 3))), None);
        assert_eq!(ids(state.route(false, true, &event(7500, 4))), None);
    }

    #[test]
    fn test_and_without_every_matches_once() {
        let mut state = and_state(false, None);
        state.route(true, false, &event(0, 1));
        state.route(true, false, &event(1, 3));
        assert_eq!(ids(state.route(false, true, &event(2, 2))), pair(1, 2));
        assert_eq!(ids(state.route(false, true, &event(3, 4))), None);
    }

    #[test]
    fn test_within_zero_is_no_limit() {
        let mut state = and_state(true, Some(0));
        state.route(true, false, &event(0, 1));
        assert_eq!(ids(state.route(false, true, &event(60_000, 2))), pair(1, 2));
    }

    #[test]
    fn test_or_emits_each_event_with_null_other_side() {
        let mut state = LogicalPatternState::new(false, true, Some(5000), 1, 1, None, None);
        assert_eq!(
            ids(state.route(false, true, &event(0, 2))),
            Some(vec![AttributeValue::Null, AttributeValue::Int(2)])
        );
        assert_eq!(ids(state.route(false, false, &event(1, 3))), None);
    }
}
