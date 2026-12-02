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

//! Error handling for a `StreamJunction`: reporting errors as its `OnErrorAction` says,
//! and running subscribers so that a panic in one cannot break the stream.

use crate::core::config::eventflux_app_context::EventFluxAppContext;
use crate::core::event::complex_event::ComplexEvent;
use crate::core::event::event::Event;
use crate::core::event::value::AttributeValue;
use crate::core::exception::EventFluxError;
use crate::core::query::processor::Processor;
use crate::core::stream::stream_junction::{OnErrorAction, StreamJunction};
use crate::core::util::panic::panic_message;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, TryLockError};

impl OnErrorAction {
    fn to_u8(self) -> u8 {
        match self {
            OnErrorAction::LOG => 0,
            OnErrorAction::STREAM => 1,
            OnErrorAction::STORE => 2,
            OnErrorAction::DROP => 3,
        }
    }

    fn from_u8(value: u8) -> Self {
        match value {
            1 => OnErrorAction::STREAM,
            2 => OnErrorAction::STORE,
            3 => OnErrorAction::DROP,
            _ => OnErrorAction::LOG,
        }
    }
}

/// Reports a junction error as its `OnErrorAction` says. The junction and its async
/// consumer threads share one router. Consumers can start before `set_on_error_action`
/// is called, so the action is atomic and a later change still reaches them.
pub(crate) struct ErrorRouter {
    stream_id: String,
    eventflux_app_context: Arc<EventFluxAppContext>,
    action: AtomicU8,
    fault_stream_junction: Option<Arc<Mutex<StreamJunction>>>,
}

impl ErrorRouter {
    /// Creates a router with the default action, LOG.
    pub(crate) fn new(
        stream_id: String,
        eventflux_app_context: Arc<EventFluxAppContext>,
        fault_stream_junction: Option<Arc<Mutex<StreamJunction>>>,
    ) -> Self {
        Self {
            stream_id,
            eventflux_app_context,
            action: AtomicU8::new(OnErrorAction::default().to_u8()),
            fault_stream_junction,
        }
    }

    pub(crate) fn action(&self) -> OnErrorAction {
        OnErrorAction::from_u8(self.action.load(Ordering::Relaxed))
    }

    pub(crate) fn set_action(&self, action: OnErrorAction) {
        self.action.store(action.to_u8(), Ordering::Relaxed);
    }

    /// Reports a send that failed because the pipeline was full or the junction was
    /// shutting down. LOG logs a warning.
    pub(crate) fn route_backpressure(&self, message: &str) {
        self.route(
            log::Level::Warn,
            "Backpressure",
            message,
            EventFluxError::SendError {
                message: message.to_string(),
            },
        );
    }

    /// Reports a subscriber (a query or callback) that failed on an event, for example
    /// by panicking. The event is dropped for that subscriber. LOG logs an error.
    pub(crate) fn route_processing_failure(&self, message: &str) {
        self.route(
            log::Level::Error,
            "Processing failed",
            message,
            EventFluxError::QueryRuntime {
                message: message.to_string(),
                query_name: None,
            },
        );
    }

    /// LOG logs `message` at `level`, DROP does nothing, STREAM sends a
    /// (stream id, message) event to the fault stream, and STORE saves `error` in the
    /// app's error store. STREAM and STORE only log a warning when that target is not set
    /// up or, for STREAM, when the fault stream's lock is poisoned.
    fn route(&self, level: log::Level, label: &str, message: &str, error: EventFluxError) {
        match self.action() {
            OnErrorAction::LOG => {
                log::log!(level, "[{}] {}: {}", self.stream_id, label, message);
            }
            OnErrorAction::DROP => {}
            OnErrorAction::STREAM => {
                let Some(fault_junction) = &self.fault_stream_junction else {
                    log::warn!(
                        "[{}] Fault stream not configured: {}",
                        self.stream_id,
                        message
                    );
                    return;
                };
                // The error event is timestamped now. Its send result is ignored.
                let error_event = Event::new_with_data(
                    chrono::Utc::now().timestamp_millis(),
                    vec![
                        AttributeValue::String(self.stream_id.clone()),
                        AttributeValue::String(message.to_string()),
                    ],
                );
                match fault_junction.lock() {
                    Ok(junction) => {
                        let _ = junction.send_event(error_event);
                    }
                    Err(_) => log::warn!(
                        "[{}] Fault stream lock is poisoned, error not sent: {}",
                        self.stream_id,
                        message
                    ),
                }
            }
            OnErrorAction::STORE => {
                if let Some(store) = self
                    .eventflux_app_context
                    .get_eventflux_context()
                    .get_error_store()
                {
                    store.store(&self.stream_id, error);
                } else {
                    log::warn!(
                        "[{}] Error store not configured: {}",
                        self.stream_id,
                        message
                    );
                }
            }
        }
    }
}

/// Runs one subscriber on an event chain and catches any panic, so a bad event cannot
/// unwind through the junction and the send path above it.
///
/// Without this, a panic in a query (for example from a bad value in an expression)
/// unwinds through the input handler, entry valve, distributor, publisher and junction.
/// Every lock held there is poisoned, so every later send to any stream of the app fails.
///
/// The subscriber's own lock is held while the panic is caught, so it is not poisoned.
/// Locks further down the query, which were dropped while unwinding, are. The
/// subscriber's lock stays held until `clear_chain_poison` has cleared them. Otherwise
/// another thread waiting on the subscriber (async pool mode) could run the next event
/// into a lock that is still poisoned and lose that event too.
///
/// # Errors
///
/// Returns a message when the subscriber's lock is poisoned or the subscriber panicked.
/// The event is lost for this subscriber only.
pub(crate) fn process_guarded(
    subscriber: &Arc<Mutex<dyn Processor>>,
    chunk: Option<Box<dyn ComplexEvent>>,
) -> Result<(), String> {
    let processor = subscriber
        .lock()
        .map_err(|_| "subscriber processor lock is poisoned".to_string())?;
    // AssertUnwindSafe is sound here: after a panic, the only state reused is what
    // clear_chain_poison makes usable again, and stateful locks stay poisoned.
    let outcome = catch_unwind(AssertUnwindSafe(|| processor.process(chunk)));
    outcome.map_err(|payload| {
        if let Some(next) = processor.next_processor() {
            clear_chain_poison(&next);
        }
        drop(processor);
        format!(
            "subscriber panicked while processing an event: {}",
            panic_message(&*payload)
        )
    })
}

/// Clears the poison on the processor locks of a query chain after a caught panic,
/// following `next_processor` from `head`.
///
/// This is safe because `Processor::process` takes `&self`. A processor lock only stops
/// two threads running the same processor at once, and guards no data that a panic could
/// leave half changed. A processor's state (window buffers, aggregator and group state,
/// tables) has locks of its own. Those that were held when the panic unwound, such as
/// the select processor's group state while it evaluates expressions, are left poisoned
/// on purpose: that state may be half updated, so the query keeps failing on each event,
/// and each failure is reported, rather than running on broken state. State locks that
/// were already released, such as a window buffer released before the window passes
/// events on, are not poisoned. A stateless query, such as a filter and select, is fully
/// usable again.
///
/// The walk uses `try_lock` and stops at a lock that is busy. This thread may already hold
/// one of these locks further up the stack (a query that inserts into its own input
/// stream), and a blocking `lock` would then deadlock. If the walk stops early, the
/// poisoned lock further down fails the next event, that failure is caught here too, and
/// the walk runs again.
fn clear_chain_poison(head: &Arc<Mutex<dyn Processor>>) {
    let mut current = Some(Arc::clone(head));
    // A chain is short. The bound only guards against a chain that loops back on itself.
    for _ in 0..1024 {
        let Some(processor) = current else {
            return;
        };
        processor.clear_poison();
        current = match processor.try_lock() {
            Ok(guard) => guard.next_processor(),
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner().next_processor(),
            Err(TryLockError::WouldBlock) => None,
        };
    }
}
