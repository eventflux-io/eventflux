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

//! A panic in a query while it processes one event must not stop the stream (issue #244).
//!
//! The query calls `failIf(v)`, a test function that returns `v` and panics when `v` is
//! -1. Custom functions are not reachable from SQL, so the app is built with the query
//! API.

#[path = "common/mod.rs"]
mod common;
use common::AppRunner;
use eventflux::core::config::eventflux_app_context::EventFluxAppContext;
use eventflux::core::config::ConfigManager;
use eventflux::core::event::complex_event::ComplexEvent;
use eventflux::core::event::event::Event;
use eventflux::core::event::value::AttributeValue;
use eventflux::core::eventflux_manager::EventFluxManager;
use eventflux::core::executor::expression_executor::ExpressionExecutor;
use eventflux::core::executor::function::scalar_function_executor::ScalarFunctionExecutor;
use eventflux::core::persistence::{InMemoryPersistenceStore, PersistenceStore};
use eventflux::core::stream::output::stream_callback::StreamCallback;
use eventflux::query_api::definition::{attribute::Type as AttrType, StreamDefinition};
use eventflux::query_api::eventflux_app::EventFluxApp;
use eventflux::query_api::execution::query::input::stream::SingleInputStream;
use eventflux::query_api::execution::query::input::InputStream;
use eventflux::query_api::execution::query::output::output_stream::{
    InsertIntoStreamAction, OutputStream, OutputStreamAction,
};
use eventflux::query_api::execution::query::selection::Selector;
use eventflux::query_api::execution::query::Query;
use eventflux::query_api::execution::ExecutionElement;
use eventflux::query_api::expression::condition::compare::Operator as CompareOperator;
use eventflux::query_api::expression::Expression;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// `failIf(v)`: returns the INT `v`, and panics when it is -1.
#[derive(Debug, Default)]
struct FailIfFn {
    arg: Option<Box<dyn ExpressionExecutor>>,
}

impl Clone for FailIfFn {
    fn clone(&self) -> Self {
        Self { arg: None }
    }
}

impl ExpressionExecutor for FailIfFn {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        match self.arg.as_ref()?.execute(event)? {
            AttributeValue::Int(-1) => panic!("failIf: bad value -1"),
            v => Some(v),
        }
    }

    fn get_return_type(&self) -> AttrType {
        AttrType::INT
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(Self {
            arg: self.arg.as_ref().map(|a| a.clone_executor(ctx)),
        })
    }
}

impl ScalarFunctionExecutor for FailIfFn {
    fn init(
        &mut self,
        args: &[Box<dyn ExpressionExecutor>],
        ctx: &Arc<EventFluxAppContext>,
    ) -> Result<(), String> {
        if args.len() != 1 {
            return Err("failIf expects one argument".to_string());
        }
        self.arg = Some(args[0].clone_executor(ctx));
        Ok(())
    }
    fn destroy(&mut self) {}
    fn get_name(&self) -> String {
        "failIf".to_string()
    }
    fn clone_scalar_function(&self) -> Box<dyn ScalarFunctionExecutor> {
        Box::new(self.clone())
    }
}

/// Collects the INT in the first column of every event it receives.
#[derive(Debug, Clone, Default)]
struct Collect(Arc<Mutex<Vec<i32>>>);

impl StreamCallback for Collect {
    fn receive_events(&self, events: &[Event]) {
        for e in events {
            if let Some(AttributeValue::Int(v)) = e.data.first() {
                self.0.lock().unwrap().push(*v);
            }
        }
    }
}

/// Builds `INSERT INTO <into> SELECT <select> AS v FROM <from>[<filter>]`.
fn query(
    from: &str,
    filter: Option<Expression>,
    select: Expression,
    into: &str,
) -> ExecutionElement {
    let mut input = SingleInputStream::new_basic(from.to_string(), false, false, None, Vec::new());
    if let Some(filter) = filter {
        input = input.filter(filter);
    }
    let out = OutputStream::new(
        OutputStreamAction::InsertInto(InsertIntoStreamAction {
            target_id: into.to_string(),
            is_inner_stream: false,
            is_fault_stream: false,
        }),
        None,
    );
    ExecutionElement::Query(
        Query::query()
            .from(InputStream::Single(input))
            .select(Selector::new().select("v".to_string(), select))
            .out_stream(out),
    )
}

/// Streams `In`, `Other`, `Out` and `Copy`, all with one INT column `v`.
/// - `INSERT INTO Out SELECT failIf(v) AS v FROM In[v > -100]` panics on -1. The filter
///   puts the panicking select after the head of the query, so the select's lock is
///   poisoned by the panic and has to be cleared.
/// - `INSERT INTO Copy SELECT v FROM In` is a second subscriber of `In`.
/// - `INSERT INTO Out SELECT v FROM Other` uses a different input stream.
fn make_app() -> EventFluxApp {
    let mut app = EventFluxApp::new("PanicApp".to_string());
    for name in ["In", "Other", "Out", "Copy"] {
        app.add_stream_definition(
            StreamDefinition::new(name.to_string()).attribute("v".to_string(), AttrType::INT),
        );
    }
    let v = || Expression::variable("v".to_string());
    let filter = Expression::compare(
        v(),
        CompareOperator::GreaterThan,
        Expression::value_int(-100),
    );
    app.add_execution_element(query(
        "In",
        Some(filter),
        Expression::function_no_ns("failIf".to_string(), vec![v()]),
        "Out",
    ));
    app.add_execution_element(query("In", None, v(), "Copy"));
    app.add_execution_element(query("Other", None, v(), "Out"));
    app
}

fn manager_with_fail_if(manager: EventFluxManager) -> EventFluxManager {
    manager.add_scalar_function_factory("failIf".to_string(), Box::new(FailIfFn::default()));
    manager
}

fn ints(out: &[Vec<AttributeValue>]) -> Vec<i32> {
    out.iter()
        .map(|row| match row.first() {
            Some(AttributeValue::Int(v)) => *v,
            other => panic!("unexpected output {other:?}"),
        })
        .collect()
}

fn wait_for(len: usize, values: &Arc<Mutex<Vec<i32>>>) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while values.lock().unwrap().len() < len && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[tokio::test]
async fn stream_keeps_working_after_a_query_panics() {
    let manager = manager_with_fail_if(EventFluxManager::new());
    let runner = AppRunner::new_from_api_with_manager(manager, make_app(), "Out").await;
    let copy = Collect::default();
    runner
        .runtime()
        .add_callback("Copy", Box::new(copy.clone()))
        .unwrap();

    // AppRunner::send unwraps the send result, so these also check that the sender
    // gets Ok and that the input handler lock is not poisoned.
    runner.send("In", vec![AttributeValue::Int(1)]);
    runner.send("In", vec![AttributeValue::Int(-1)]);
    runner.send("In", vec![AttributeValue::Int(2)]);
    // A handler fetched again from the runtime also still works
    let handler = runner.runtime().get_input_handler("In").unwrap();
    assert!(!handler.is_poisoned());
    handler
        .lock()
        .unwrap()
        .send_event_with_timestamp(0, vec![AttributeValue::Int(3)])
        .unwrap();
    // Another input stream of the same app still works
    runner.send("Other", vec![AttributeValue::Int(100)]);

    let out = runner.shutdown();
    assert_eq!(ints(&out), vec![1, 2, 3, 100]);
    // The other subscriber of `In` got every event, including the one that panicked
    assert_eq!(*copy.0.lock().unwrap(), vec![1, -1, 2, 3]);
}

#[tokio::test]
async fn async_stream_keeps_working_after_a_query_panics() {
    let config_manager = ConfigManager::from_file("tests/fixtures/app-async-enabled.yaml");
    let manager = manager_with_fail_if(EventFluxManager::new_with_config_manager(config_manager));
    let runner = AppRunner::new_from_api_with_manager(manager, make_app(), "Out").await;
    let copy = Collect::default();
    runner
        .runtime()
        .add_callback("Copy", Box::new(copy.clone()))
        .unwrap();

    for v in [1, -1, 2, -1, 3] {
        runner.send("In", vec![AttributeValue::Int(v)]);
    }
    wait_for(5, &copy.0);

    let mut out = ints(&runner.shutdown());
    out.sort_unstable();
    assert_eq!(out, vec![1, 2, 3]);
    let mut copied = copy.0.lock().unwrap().clone();
    copied.sort_unstable();
    assert_eq!(copied, vec![-1, -1, 1, 2, 3]);
}

#[tokio::test]
async fn persist_and_restore_work_after_a_query_panics() {
    // restore_revision waits until no thread is inside the ThreadBarrier. A panic
    // used to skip the barrier exit, so the restore waited forever.
    let store: Arc<dyn PersistenceStore> = Arc::new(InMemoryPersistenceStore::new());
    let manager = manager_with_fail_if(EventFluxManager::new());
    manager.set_persistence_store(store).unwrap();
    let runner = AppRunner::new_from_api_with_manager(manager, make_app(), "Out").await;

    runner.send("In", vec![AttributeValue::Int(-1)]);
    let rev = runner.persist();
    runner.restore_revision(&rev);
    runner.send("In", vec![AttributeValue::Int(5)]);

    assert_eq!(ints(&runner.shutdown()), vec![5]);
}
