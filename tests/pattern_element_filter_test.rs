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

// Element filters such as e1=A[v > 10] in PATTERN, SEQUENCE and logical patterns,
// and same stream logical routing.

#[path = "common/mod.rs"]
mod common;
use common::AppRunner;
use eventflux::core::event::value::AttributeValue;
use eventflux::core::eventflux_manager::EventFluxManager;

const AB: &str = "\
    CREATE STREAM A (v INT);\n\
    CREATE STREAM B (v INT);\n";

fn int(v: i32) -> AttributeValue {
    AttributeValue::Int(v)
}

fn row(a: Option<i32>, b: Option<i32>) -> Vec<AttributeValue> {
    let cell = |x: Option<i32>| x.map_or(AttributeValue::Null, AttributeValue::Int);
    vec![cell(a), cell(b)]
}

/// Builds an app over streams A and B with one INSERT INTO Out query
fn ab_app(select_from: &str) -> String {
    format!("{AB}INSERT INTO Out SELECT e1.v AS a, e2.v AS b FROM {select_from};\n")
}

async fn compile_error(app: &str) -> String {
    let manager = EventFluxManager::new();
    match manager.create_eventflux_app_runtime_from_string(app).await {
        Ok(_) => panic!("app should not compile:\n{app}"),
        Err(e) => e.to_string(),
    }
}

// ---------------------------------------------------------------------------
// Sequence shaped patterns (#289)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn pattern_filter_skips_failing_first_event() {
    let runner = AppRunner::new(&ab_app("PATTERN (e1=A[v > 10] -> e2=B)"), "Out").await;
    runner.send("A", vec![int(5)]);
    runner.send("A", vec![int(15)]);
    runner.send("B", vec![int(1)]);
    assert_eq!(runner.shutdown(), vec![row(Some(15), Some(1))]);
}

#[tokio::test]
async fn pattern_filter_no_passing_event_gives_no_match() {
    let runner = AppRunner::new(&ab_app("PATTERN (e1=A[v > 10] -> e2=B)"), "Out").await;
    runner.send("A", vec![int(5)]);
    runner.send("B", vec![int(1)]);
    assert!(runner.shutdown().is_empty());
}

#[tokio::test]
async fn every_pattern_filter() {
    let runner = AppRunner::new(&ab_app("PATTERN (EVERY (e1=A[v > 10] -> e2=B))"), "Out").await;
    runner.send("A", vec![int(5)]);
    runner.send("B", vec![int(1)]);
    runner.send("A", vec![int(15)]);
    runner.send("B", vec![int(2)]);
    runner.send("A", vec![int(7)]);
    runner.send("B", vec![int(3)]);
    assert_eq!(runner.shutdown(), vec![row(Some(15), Some(2))]);
}

#[tokio::test]
async fn sequence_filter_no_passing_event_gives_no_match() {
    let runner = AppRunner::new(&ab_app("SEQUENCE (e1=A[v > 10] -> e2=B)"), "Out").await;
    runner.send("A", vec![int(5)]);
    runner.send("B", vec![int(1)]);
    assert!(runner.shutdown().is_empty());
}

#[tokio::test]
async fn sequence_filter_takes_passing_event() {
    let runner = AppRunner::new(&ab_app("SEQUENCE (e1=A[v > 10] -> e2=B)"), "Out").await;
    runner.send("A", vec![int(5)]);
    runner.send("A", vec![int(15)]);
    runner.send("B", vec![int(1)]);
    assert_eq!(runner.shutdown(), vec![row(Some(15), Some(1))]);
}

#[tokio::test]
async fn filter_on_second_element() {
    let runner = AppRunner::new(&ab_app("PATTERN (e1=A -> e2=B[v < 0])"), "Out").await;
    runner.send("A", vec![int(1)]);
    runner.send("B", vec![int(2)]);
    runner.send("B", vec![int(-3)]);
    assert_eq!(runner.shutdown(), vec![row(Some(1), Some(-3))]);
}

#[tokio::test]
async fn filter_reads_earlier_element() {
    let runner = AppRunner::new(&ab_app("PATTERN (e1=A -> e2=B[v > e1.v])"), "Out").await;
    runner.send("A", vec![int(10)]);
    runner.send("B", vec![int(5)]);
    runner.send("B", vec![int(10)]);
    runner.send("B", vec![int(11)]);
    assert_eq!(runner.shutdown(), vec![row(Some(10), Some(11))]);
}

#[tokio::test]
async fn filter_qualified_with_own_alias() {
    let runner = AppRunner::new(&ab_app("PATTERN (e1=A[e1.v > 10] -> e2=B)"), "Out").await;
    runner.send("A", vec![int(5)]);
    runner.send("A", vec![int(20)]);
    runner.send("B", vec![int(1)]);
    assert_eq!(runner.shutdown(), vec![row(Some(20), Some(1))]);
}

#[tokio::test]
async fn filter_on_count_step_checks_each_event() {
    // Only events above 10 count towards e1{2}
    let app = format!(
        "{AB}INSERT INTO Out SELECT e2.v AS b \
         FROM PATTERN (e1=A{{2}}[v > 10] -> e2=B);\n"
    );
    let runner = AppRunner::new(&app, "Out").await;
    runner.send("A", vec![int(11)]);
    runner.send("A", vec![int(1)]);
    runner.send("B", vec![int(100)]);
    runner.send("A", vec![int(12)]);
    runner.send("B", vec![int(200)]);
    assert_eq!(runner.shutdown(), vec![vec![int(200)]]);
}

#[tokio::test]
async fn is_not_null_filter_picks_next_event() {
    // Unlike WHERE, an element filter changes which event the pattern takes
    let app = "\
        CREATE STREAM Event (id INT, value FLOAT);\n\
        INSERT INTO Out SELECT e1.id AS id \
        FROM PATTERN (e1=Event[value IS NOT NULL]);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("Event", vec![int(1), AttributeValue::Null]);
    runner.send("Event", vec![int(2), AttributeValue::Float(50.0)]);
    assert_eq!(runner.shutdown(), vec![vec![int(2)]]);
}

#[tokio::test]
async fn null_comparison_in_filter_does_not_match() {
    let app = "\
        CREATE STREAM Event (id INT, value FLOAT);\n\
        INSERT INTO Out SELECT e1.id AS id \
        FROM PATTERN (e1=Event[value > 10.0]);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("Event", vec![int(1), AttributeValue::Null]);
    runner.send("Event", vec![int(2), AttributeValue::Float(50.0)]);
    assert_eq!(runner.shutdown(), vec![vec![int(2)]]);
}

#[tokio::test]
async fn same_stream_elements_with_filters() {
    let app = "\
        CREATE STREAM Trades (symbol STRING, price DOUBLE);\n\
        INSERT INTO Out SELECT e1.price AS buy, e2.price AS sell \
        FROM PATTERN (e1=Trades[symbol = 'AAPL'] -> \
                      e2=Trades[symbol = 'AAPL' AND price > e1.price]);\n";
    let runner = AppRunner::new(app, "Out").await;
    let trade = |s: &str, p: f64| {
        vec![
            AttributeValue::String(s.to_string()),
            AttributeValue::Double(p),
        ]
    };
    runner.send("Trades", trade("MSFT", 50.0));
    runner.send("Trades", trade("AAPL", 100.0));
    runner.send("Trades", trade("MSFT", 500.0));
    runner.send("Trades", trade("AAPL", 90.0));
    runner.send("Trades", trade("AAPL", 110.0));
    assert_eq!(
        runner.shutdown(),
        vec![vec![
            AttributeValue::Double(100.0),
            AttributeValue::Double(110.0)
        ]]
    );
}

// ---------------------------------------------------------------------------
// Logical patterns (#243)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn or_pattern_filters() {
    let runner = AppRunner::new(&ab_app("PATTERN (e1=A[v > 5] OR e2=B[v > 5])"), "Out").await;
    runner.send("A", vec![int(1)]);
    runner.send("B", vec![int(2)]);
    runner.send("A", vec![int(6)]);
    runner.send("B", vec![int(7)]);
    assert_eq!(
        runner.shutdown(),
        vec![row(Some(6), None), row(None, Some(7))]
    );
}

#[tokio::test]
async fn and_pattern_filters() {
    let runner = AppRunner::new(&ab_app("PATTERN (e1=A[v > 5] AND e2=B[v > 5])"), "Out").await;
    runner.send("A", vec![int(1)]);
    runner.send("B", vec![int(2)]);
    runner.send("A", vec![int(6)]);
    runner.send("B", vec![int(3)]);
    runner.send("B", vec![int(7)]);
    assert_eq!(runner.shutdown(), vec![row(Some(6), Some(7))]);
}

const S_APP: &str = "CREATE STREAM S (v INT);\n";

fn s_app(pattern: &str) -> String {
    format!("{S_APP}INSERT INTO Out SELECT e1.v AS a, e2.v AS b FROM PATTERN ({pattern});\n")
}

#[tokio::test]
async fn same_stream_or_uses_each_event_once() {
    let runner = AppRunner::new(&s_app("e1=S OR e2=S"), "Out").await;
    for v in 1..=3 {
        runner.send("S", vec![int(v)]);
    }
    assert_eq!(
        runner.shutdown(),
        vec![row(Some(1), None), row(Some(2), None), row(Some(3), None)]
    );
}

#[tokio::test]
async fn same_stream_and_uses_each_event_once() {
    let runner = AppRunner::new(&s_app("e1=S AND e2=S"), "Out").await;
    for v in 1..=4 {
        runner.send("S", vec![int(v)]);
    }
    assert_eq!(
        runner.shutdown(),
        vec![row(Some(1), Some(2)), row(Some(3), Some(4))]
    );
}

#[tokio::test]
async fn same_stream_or_routes_by_filter() {
    let runner = AppRunner::new(&s_app("e1=S[v > 10] OR e2=S[v < 0]"), "Out").await;
    for v in [5, 20, -1, 0] {
        runner.send("S", vec![int(v)]);
    }
    assert_eq!(
        runner.shutdown(),
        vec![row(Some(20), None), row(None, Some(-1))]
    );
}

#[tokio::test]
async fn same_stream_and_routes_by_filter() {
    let runner = AppRunner::new(&s_app("e1=S[v > 10] AND e2=S[v < 0]"), "Out").await;
    for v in [20, 30, 5, -1, -2] {
        runner.send("S", vec![int(v)]);
    }
    assert_eq!(
        runner.shutdown(),
        vec![row(Some(20), Some(-1)), row(Some(30), Some(-2))]
    );
}

// ---------------------------------------------------------------------------
// Compile time checks (#261 and filter scoping)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn non_bool_pattern_filter_is_rejected() {
    let err = compile_error(&ab_app("PATTERN (e1=A[v] -> e2=B)")).await;
    assert!(err.contains("BOOL"), "unexpected error: {err}");
}

#[tokio::test]
async fn non_bool_logical_filter_is_rejected() {
    let err = compile_error(&ab_app("PATTERN (e1=A[v + 1] OR e2=B)")).await;
    assert!(err.contains("BOOL"), "unexpected error: {err}");
}

#[tokio::test]
async fn filter_reading_later_element_is_rejected() {
    let err = compile_error(&ab_app("PATTERN (e1=A[v > e2.v] -> e2=B)")).await;
    assert!(err.contains("e2"), "unexpected error: {err}");
}

#[tokio::test]
async fn logical_filter_reading_other_side_is_rejected() {
    let err = compile_error(&ab_app("PATTERN (e1=A AND e2=B[v > e1.v])")).await;
    assert!(err.contains("e1"), "unexpected error: {err}");
}

#[tokio::test]
async fn non_bool_join_on_is_rejected() {
    let app = "\
        CREATE STREAM L (id INT);\n\
        CREATE STREAM R (id INT);\n\
        INSERT INTO Out SELECT L.id AS a FROM L JOIN R ON L.id;\n";
    let err = compile_error(app).await;
    assert!(err.contains("BOOL"), "unexpected error: {err}");
}
