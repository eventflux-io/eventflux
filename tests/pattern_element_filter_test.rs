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
async fn filter_on_grouped_count_step() {
    // The filter after (e1=A){2} filters A like e1=A{2}[v > 10]
    let app = format!(
        "{AB}INSERT INTO Out SELECT e2.v AS b \
         FROM PATTERN ((e1=A){{2}}[v > 10] -> e2=B);\n"
    );
    let runner = AppRunner::new(&app, "Out").await;
    runner.send("A", vec![int(1)]);
    runner.send("A", vec![int(2)]);
    runner.send("B", vec![int(9)]);
    assert!(runner.shutdown().is_empty());
}

#[tokio::test]
async fn last_in_own_count_filter_is_previous_event() {
    // Inside e1's own filter, e1[last] is the event e1 took before the one checked
    let app = format!(
        "{AB}INSERT INTO Out SELECT e2.v AS b \
         FROM PATTERN (e1=A{{3}}[e1[last].v IS NULL OR v > e1[last].v] -> e2=B);\n"
    );
    let rising = AppRunner::new(&app, "Out").await;
    for v in [1, 2, 3] {
        rising.send("A", vec![int(v)]);
    }
    rising.send("B", vec![int(9)]);
    assert_eq!(rising.shutdown(), vec![vec![int(9)]]);

    let falling = AppRunner::new(&app, "Out").await;
    for v in [3, 2, 1] {
        falling.send("A", vec![int(v)]);
    }
    falling.send("B", vec![int(9)]);
    assert!(falling.shutdown().is_empty());
}

#[tokio::test]
async fn event_timestamp_in_filter_reads_incoming_event() {
    let runner = AppRunner::new(
        &ab_app("PATTERN (e1=A[eventTimestamp() > 0] -> e2=B[eventTimestamp() > e1.v])"),
        "Out",
    )
    .await;
    runner.send_with_ts("A", 1000, vec![int(1500)]);
    runner.send_with_ts("B", 1200, vec![int(1)]);
    runner.send_with_ts("B", 2000, vec![int(2)]);
    assert_eq!(runner.shutdown(), vec![row(Some(1500), Some(2))]);
}

#[tokio::test]
async fn filter_checks_every_event_of_a_batch() {
    let runner = AppRunner::new(&ab_app("PATTERN (e1=A[v > 10] -> e2=B)"), "Out").await;
    runner.send_batch("A", vec![vec![int(5)], vec![int(15)]]);
    runner.send("B", vec![int(1)]);
    assert_eq!(runner.shutdown(), vec![row(Some(15), Some(1))]);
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
    let runner = AppRunner::new(
        &ab_app("PATTERN (EVERY (e1=A[v > 5] OR e2=B[v > 5]))"),
        "Out",
    )
    .await;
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

#[tokio::test]
async fn logical_pattern_without_every_matches_once() {
    let and = AppRunner::new(&ab_app("PATTERN (e1=A AND e2=B)"), "Out").await;
    for (stream, v) in [("A", 1), ("B", 2), ("A", 3), ("B", 4)] {
        and.send(stream, vec![int(v)]);
    }
    assert_eq!(and.shutdown(), vec![row(Some(1), Some(2))]);

    let or = AppRunner::new(&ab_app("PATTERN (e1=A OR e2=B)"), "Out").await;
    or.send("B", vec![int(1)]);
    or.send("A", vec![int(2)]);
    assert_eq!(or.shutdown(), vec![row(None, Some(1))]);
}

#[tokio::test]
async fn logical_pattern_reads_every_event_of_a_batch() {
    let runner = AppRunner::new(&s_app("EVERY (e1=S AND e2=S)"), "Out").await;
    runner.send_batch("S", (1..=4).map(|v| vec![int(v)]).collect());
    assert_eq!(
        runner.shutdown(),
        vec![row(Some(1), Some(2)), row(Some(3), Some(4))]
    );
}

const S_APP: &str = "CREATE STREAM S (v INT);\n";

fn s_app(pattern: &str) -> String {
    format!("{S_APP}INSERT INTO Out SELECT e1.v AS a, e2.v AS b FROM PATTERN ({pattern});\n")
}

#[tokio::test]
async fn same_stream_or_uses_each_event_once() {
    let runner = AppRunner::new(&s_app("EVERY (e1=S OR e2=S)"), "Out").await;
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
    let runner = AppRunner::new(&s_app("EVERY (e1=S AND e2=S)"), "Out").await;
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
    let runner = AppRunner::new(&s_app("EVERY (e1=S[v > 10] OR e2=S[v < 0])"), "Out").await;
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
    // Each side's events pair in arrival order
    let runner = AppRunner::new(&s_app("EVERY (e1=S[v > 10] AND e2=S[v < 0])"), "Out").await;
    for v in [20, 30, 5, -1, -2] {
        runner.send("S", vec![int(v)]);
    }
    assert_eq!(
        runner.shutdown(),
        vec![row(Some(20), Some(-1)), row(Some(30), Some(-2))]
    );
}

#[tokio::test]
async fn same_stream_and_with_overlapping_filters_ignores_order() {
    // 200 fits both sides, so it waits undecided and 50 takes e1 against it
    for order in [[200, 50], [50, 200]] {
        let runner = AppRunner::new(&s_app("e1=S[v > 0] AND e2=S[v > 100]"), "Out").await;
        for v in order {
            runner.send("S", vec![int(v)]);
        }
        assert_eq!(
            runner.shutdown(),
            vec![row(Some(50), Some(200))],
            "order {order:?}"
        );
    }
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
async fn indexed_access_in_logical_filter_is_rejected() {
    let err = compile_error(&ab_app("PATTERN (e1=A[e1[0].v > 5] OR e2=B)")).await;
    assert!(err.contains("Indexed access"), "unexpected error: {err}");
}

#[tokio::test]
async fn aggregate_in_pattern_filter_is_rejected() {
    let err = compile_error(&ab_app("PATTERN (EVERY (e1=A -> e2=B[count() >= 2]))")).await;
    assert!(err.contains("aggregate"), "unexpected error: {err}");
}

#[tokio::test]
async fn filter_on_multi_stream_group_is_rejected() {
    let err = compile_error(&ab_app("PATTERN ((e1=A -> e2=B){2}[v > 1])")).await;
    assert!(err.contains("single stream"), "unexpected error: {err}");
}

#[tokio::test]
async fn count_inside_logical_is_rejected_not_panicking() {
    let err = compile_error(&ab_app("PATTERN (e1=A{2} AND e2=B)")).await;
    assert!(err.contains("single stream"), "unexpected error: {err}");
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
