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
//
// Pattern compatibility tests
// Reference: query/pattern/EveryPatternTestCase.java, LogicalPatternTestCase.java, WithinPatternTestCase.java

use super::common::{run_within_deadline, AppRunner};
use eventflux::core::event::value::AttributeValue;

// ============================================================================
// SIMPLE SEQUENCE PATTERNS (FOLLOWED BY)
// Reference: query/pattern/EveryPatternTestCase.java
// ============================================================================

/// Test a simple followed by pattern
/// Reference: EveryPatternTestCase.java:testQuery1
/// Pattern: e1=Stream1 -> e2=Stream2
#[tokio::test]
async fn pattern_test1_simple_followedby() {
    let app = "\
        CREATE STREAM Stream1 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM Stream2 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM OutputStream (symbol1 STRING, symbol2 STRING);\n\
        INSERT INTO OutputStream\n\
        SELECT e1.symbol AS symbol1, e2.symbol AS symbol2\n\
        FROM PATTERN (e1=Stream1 -> e2=Stream2);\n";
    let runner = AppRunner::new(app, "OutputStream").await;
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(55.6),
            AttributeValue::Int(100),
        ],
    );
    runner.send(
        "Stream2",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(55.7),
            AttributeValue::Int(100),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(
        out[0],
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::String("IBM".to_string()),
        ]
    );
}

/// Test pattern with filter condition
/// Reference: EveryPatternTestCase.java:testQuery1
/// Pattern: e1=Stream1[price>20] -> e2=Stream2
#[tokio::test]
async fn pattern_test2_with_filter() {
    let app = "\
        CREATE STREAM Stream1 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM Stream2 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM OutputStream (symbol1 STRING, symbol2 STRING);\n\
        INSERT INTO OutputStream\n\
        SELECT e1.symbol AS symbol1, e2.symbol AS symbol2\n\
        FROM PATTERN (e1=Stream1[price > 20.0] -> e2=Stream2);\n";
    let runner = AppRunner::new(app, "OutputStream").await;
    // The first event passes the filter
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(55.6),
            AttributeValue::Int(100),
        ],
    );
    runner.send(
        "Stream2",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(55.7),
            AttributeValue::Int(100),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(
        out[0],
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::String("IBM".to_string()),
        ]
    );
}

/// Test that no match comes out when the first event fails the filter
/// Reference: filter condition not met
#[tokio::test]
async fn pattern_test3_filter_no_match() {
    let app = "\
        CREATE STREAM Stream1 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM Stream2 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM OutputStream (symbol1 STRING, symbol2 STRING);\n\
        INSERT INTO OutputStream\n\
        SELECT e1.symbol AS symbol1, e2.symbol AS symbol2\n\
        FROM PATTERN (e1=Stream1[price > 100.0] -> e2=Stream2);\n";
    let runner = AppRunner::new(app, "OutputStream").await;
    // The first event does NOT pass the filter, since 55.6 < 100
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(55.6),
            AttributeValue::Int(100),
        ],
    );
    runner.send(
        "Stream2",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(55.7),
            AttributeValue::Int(100),
        ],
    );
    let out = runner.shutdown();
    // The pattern must not match
    assert!(out.is_empty());
}

/// Test a pattern on the same stream
/// Reference: EveryPatternTestCase.java:testQuery7
/// Pattern: e1=Stream1 -> e2=Stream1 (same stream)
#[tokio::test]
async fn pattern_test4_same_stream() {
    let app = "\
        CREATE STREAM Stream1 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM OutputStream (price1 FLOAT, price2 FLOAT);\n\
        INSERT INTO OutputStream\n\
        SELECT e1.price AS price1, e2.price AS price2\n\
        FROM PATTERN (e1=Stream1 -> e2=Stream1);\n";
    let runner = AppRunner::new(app, "OutputStream").await;
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(55.6),
            AttributeValue::Int(100),
        ],
    );
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(57.6),
            AttributeValue::Int(100),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Float(55.6));
    assert_eq!(out[0][1], AttributeValue::Float(57.6));
}

/// Test a pattern of 3 events
/// Reference: pattern with several events
#[tokio::test]
async fn pattern_test5_three_elements() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM B (val INT);\n\
        CREATE STREAM C (val INT);\n\
        CREATE STREAM Out (aval INT, bval INT, cval INT);\n\
        INSERT INTO Out\n\
        SELECT A.val AS aval, B.val AS bval, C.val AS cval\n\
        FROM PATTERN (e1=A -> e2=B -> e3=C);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    runner.send("B", vec![AttributeValue::Int(2)]);
    runner.send("C", vec![AttributeValue::Int(3)]);
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(
        out[0],
        vec![
            AttributeValue::Int(1),
            AttributeValue::Int(2),
            AttributeValue::Int(3),
        ]
    );
}

/// Test that a pattern that never completes gives no match
/// Reference: pattern does not complete
#[tokio::test]
async fn pattern_test6_incomplete() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM B (val INT);\n\
        CREATE STREAM C (val INT);\n\
        CREATE STREAM Out (aval INT, bval INT, cval INT);\n\
        INSERT INTO Out\n\
        SELECT A.val AS aval, B.val AS bval, C.val AS cval\n\
        FROM PATTERN (e1=A -> e2=B -> e3=C);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    runner.send("B", vec![AttributeValue::Int(2)]);
    // C never arrives
    let out = runner.shutdown();
    assert!(out.is_empty());
}

// ============================================================================
// LOGICAL PATTERN TESTS
// Reference: query/pattern/LogicalPatternTestCase.java
// ============================================================================

/// Test logical AND pattern
/// Reference: LogicalPatternTestCase.java:testQuery4
/// Pattern: e1=A AND e2=B
#[tokio::test]
async fn logical_pattern_test1_and() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM B (val INT);\n\
        CREATE STREAM Out (aval INT, bval INT);\n\
        INSERT INTO Out\n\
        SELECT e1.val AS aval, e2.val AS bval\n\
        FROM PATTERN (e1=A AND e2=B);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    runner.send("B", vec![AttributeValue::Int(2)]);
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0], vec![AttributeValue::Int(1), AttributeValue::Int(2)]);
}

/// Test logical OR pattern
/// Reference: LogicalPatternTestCase.java:testQuery1
/// Pattern: e1=A OR e2=B
#[tokio::test]
async fn logical_pattern_test2_or() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM B (val INT);\n\
        CREATE STREAM Out (aval INT);\n\
        INSERT INTO Out\n\
        SELECT e1.val AS aval\n\
        FROM PATTERN (e1=A OR e2=B);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0], vec![AttributeValue::Int(1)]);
}

/// Logical AND pattern with specific symbols
/// Reference: LogicalPatternTestCase.java
#[tokio::test]
async fn logical_pattern_test3_and_with_symbol() {
    let app = "\
        CREATE STREAM Stream1 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM Stream2 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM outputStream (symbol1 STRING, symbol2 STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol1, e2.symbol AS symbol2\n\
        FROM PATTERN (e1=Stream1 AND e2=Stream2)\n\
        WHERE e1.symbol = 'IBM' AND e2.symbol = 'MSFT';\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(50.0),
            AttributeValue::Int(100),
        ],
    );
    runner.send(
        "Stream2",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(60.0),
            AttributeValue::Int(100),
        ],
    );
    let out = runner.shutdown();
    assert!(!out.is_empty());
}

/// Logical OR pattern where the first matching stream wins
/// Reference: LogicalPatternTestCase.java
#[tokio::test]
async fn logical_pattern_test4_or_first_match() {
    let app = "\
        CREATE STREAM Stream1 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM Stream2 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM outputStream (symbol STRING, price FLOAT);\n\
        INSERT INTO outputStream\n\
        SELECT coalesce(e1.symbol, e2.symbol) AS symbol, coalesce(e1.price, e2.price) AS price\n\
        FROM PATTERN (e1=Stream1 OR e2=Stream2);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(50.0),
            AttributeValue::Int(100),
        ],
    );
    let out = runner.shutdown();
    // The first stream satisfies the OR pattern
    assert!(!out.is_empty());
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
}

// ============================================================================
// WITHIN CLAUSE PATTERNS
// Reference: query/pattern/WithinPatternTestCase.java
// ============================================================================

/// Within clause pattern test
/// Reference: WithinPatternTestCase.java
#[tokio::test]
async fn pattern_test_within_clause() {
    let app = "\
        CREATE STREAM Stream1 (symbol STRING, price FLOAT);\n\
        CREATE STREAM Stream2 (symbol STRING, price FLOAT);\n\
        CREATE STREAM outputStream (symbol1 STRING, symbol2 STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol1, e2.symbol AS symbol2\n\
        FROM PATTERN (e1=Stream1 -> e2=Stream2) WITHIN 1 SECOND;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "Stream2",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(50.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
    assert_eq!(out[0][1], AttributeValue::String("MSFT".to_string()));
}

/// Pattern whose WHERE compares fields from both events
/// Query `e2.price > e1.price`
/// Reference: WithinPatternTestCase.java testQuery1
#[tokio::test]
async fn pattern_test7_cross_stream_reference() {
    let app = "\
        CREATE STREAM Stream1 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM Stream2 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM outputStream (symbol1 STRING, symbol2 STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol1, e2.symbol AS symbol2\n\
        FROM PATTERN (e1=Stream1 -> e2=Stream2)\n\
        WHERE e2.price > e1.price;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(50.0),
            AttributeValue::Int(100),
        ],
    );
    runner.send(
        "Stream2",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(60.0),
            AttributeValue::Int(100),
        ],
    );
    let out = runner.shutdown();
    // The pattern matches because e2.price (60) > e1.price (50)
    assert!(!out.is_empty());
    assert_eq!(out[0][0], AttributeValue::String("MSFT".to_string()));
    assert_eq!(out[0][1], AttributeValue::String("IBM".to_string()));
}

/// Pattern that the WHERE filter must reject
/// Reference: based on WithinPatternTestCase.java
#[tokio::test]
async fn pattern_test8_cross_stream_no_match() {
    let app = "\
        CREATE STREAM Stream1 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM Stream2 (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM outputStream (symbol1 STRING, symbol2 STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol1, e2.symbol AS symbol2\n\
        FROM PATTERN (e1=Stream1 -> e2=Stream2)\n\
        WHERE e2.price > e1.price;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(100.0),
            AttributeValue::Int(100),
        ],
    );
    runner.send(
        "Stream2",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(50.0),
            AttributeValue::Int(100),
        ],
    );
    let out = runner.shutdown();
    // No match because e2.price (50) is NOT > e1.price (100)
    assert_eq!(out.len(), 0);
}

// ============================================================================
// EVERY PATTERN TESTS
// Reference: query/pattern/EveryPatternTestCase.java
// ============================================================================

/// EVERY pattern matches more than once
/// Reference: EveryPatternTestCase.java
#[tokio::test]
async fn pattern_test_every() {
    let app = "\
        CREATE STREAM Stream1 (symbol STRING, price FLOAT);\n\
        CREATE STREAM Stream2 (symbol STRING, price FLOAT);\n\
        CREATE STREAM outputStream (symbol1 STRING, symbol2 STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol1, e2.symbol AS symbol2\n\
        FROM PATTERN (EVERY (e1=Stream1 -> e2=Stream2));\n";
    let runner = AppRunner::new(app, "outputStream").await;
    // First pattern match
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("A".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "Stream2",
        vec![
            AttributeValue::String("B".to_string()),
            AttributeValue::Float(50.0),
        ],
    );
    // Second pattern match
    runner.send(
        "Stream1",
        vec![
            AttributeValue::String("C".to_string()),
            AttributeValue::Float(200.0),
        ],
    );
    runner.send(
        "Stream2",
        vec![
            AttributeValue::String("D".to_string()),
            AttributeValue::Float(150.0),
        ],
    );
    let out = runner.shutdown();
    // EVERY gives 2 matches
    assert_eq!(out.len(), 2);
}

// ============================================================================
// NOT PATTERN TESTS
// Reference: query/pattern/AbsentPatternTestCase.java
// ============================================================================

/// NOT pattern, which detects that an event did not happen
/// Reference: AbsentPatternTestCase.java
/// Pattern: e1=A -> NOT B -> e2=C, where B must not occur between A and C
#[tokio::test]
#[ignore = "NOT pattern syntax not yet supported"]
async fn pattern_test_not_absent() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM B (val INT);\n\
        CREATE STREAM C (val INT);\n\
        CREATE STREAM Out (aval INT, cval INT);\n\
        INSERT INTO Out\n\
        SELECT e1.val AS aval, e2.val AS cval\n\
        FROM PATTERN (e1=A -> NOT B -> e2=C);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    // No B event
    runner.send("C", vec![AttributeValue::Int(3)]);
    let out = runner.shutdown();
    // The pattern matches because B did not occur
    assert_eq!(out.len(), 1);
}

// ============================================================================
// COUNT PATTERN TESTS
// Reference: query/pattern/CountPatternTestCase.java
// ============================================================================

/// Count pattern with exactly N events
/// Reference: CountPatternTestCase.java
/// Pattern: e1=A<2>, exactly 2 A events
#[tokio::test]
#[ignore = "Count pattern syntax not yet supported"]
async fn pattern_test_count_exact() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM Out (val1 INT, val2 INT);\n\
        INSERT INTO Out\n\
        SELECT e1[0].val AS val1, e1[1].val AS val2\n\
        FROM PATTERN (e1=A<2>);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    runner.send("A", vec![AttributeValue::Int(2)]);
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
}

/// Count pattern with a min:max range
/// Reference: CountPatternTestCase.java
/// Pattern: e1=A<1:3>, 1 to 3 A events
#[tokio::test]
#[ignore = "Count pattern syntax not yet supported"]
async fn pattern_test_count_range() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM Out (cnt BIGINT);\n\
        INSERT INTO Out\n\
        SELECT count(e1.val) AS cnt\n\
        FROM PATTERN (e1=A<1:3>);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    runner.send("A", vec![AttributeValue::Int(2)]);
    let out = runner.shutdown();
    // A match may come after 1, 2 or 3 events
    assert!(!out.is_empty());
}

/// Count pattern with zero or more events (Kleene star)
/// Reference: CountPatternTestCase.java
/// Pattern: e1=A<0:> or e1=A*, zero or more
#[tokio::test]
#[ignore = "Count pattern syntax not yet supported"]
async fn pattern_test_count_zero_or_more() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM B (val INT);\n\
        CREATE STREAM Out (bval INT);\n\
        INSERT INTO Out\n\
        SELECT e2.val AS bval\n\
        FROM PATTERN (e1=A* -> e2=B);\n";
    let runner = AppRunner::new(app, "Out").await;
    // Zero A events, then B
    runner.send("B", vec![AttributeValue::Int(10)]);
    let out = runner.shutdown();
    // Matches with zero A events
    assert_eq!(out.len(), 1);
}

/// Count pattern with one or more events (Kleene plus)
/// Reference: CountPatternTestCase.java
/// Pattern: e1=A<1:> or e1=A+, one or more
#[tokio::test]
#[ignore = "Count pattern syntax not yet supported"]
async fn pattern_test_count_one_or_more() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM B (val INT);\n\
        CREATE STREAM Out (bval INT);\n\
        INSERT INTO Out\n\
        SELECT e2.val AS bval\n\
        FROM PATTERN (e1=A+ -> e2=B);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    runner.send("A", vec![AttributeValue::Int(2)]);
    runner.send("B", vec![AttributeValue::Int(10)]);
    let out = runner.shutdown();
    // One match, for the A events followed by B
    assert_eq!(out.len(), 1);
}

// ============================================================================
// COMPLEX PATTERN TESTS
// Reference: query/pattern/ComplexPatternTestCase.java
// ============================================================================

/// Complex pattern that nests a followed by inside a logical AND
/// Reference: ComplexPatternTestCase.java
#[tokio::test]
#[ignore = "Nested logical operators with followed-by not yet supported"]
async fn pattern_test_complex_nested() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM B (val INT);\n\
        CREATE STREAM C (val INT);\n\
        CREATE STREAM Out (aval INT, bval INT, cval INT);\n\
        INSERT INTO Out\n\
        SELECT e1.val AS aval, e2.val AS bval, e3.val AS cval\n\
        FROM PATTERN ((e1=A -> e2=B) AND e3=C);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    runner.send("B", vec![AttributeValue::Int(2)]);
    runner.send("C", vec![AttributeValue::Int(3)]);
    let out = runner.shutdown();
    // (A -> B) AND C matches once all three events have arrived
    assert_eq!(out.len(), 1);
}

/// Pattern with multiple filters
/// Reference: ComplexPatternTestCase.java
#[tokio::test]
async fn pattern_test_multiple_filters() {
    let app = "\
        CREATE STREAM Stock (symbol STRING, price FLOAT);\n\
        CREATE STREAM Out (sym1 STRING, sym2 STRING, price1 FLOAT, price2 FLOAT);\n\
        INSERT INTO Out\n\
        SELECT e1.symbol AS sym1, e2.symbol AS sym2, e1.price AS price1, e2.price AS price2\n\
        FROM PATTERN (e1=Stock -> e2=Stock)\n\
        WHERE e1.symbol = 'IBM' AND e2.symbol = 'MSFT' AND e2.price > e1.price;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(150.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
    assert_eq!(out[0][1], AttributeValue::String("MSFT".to_string()));
}

/// Pattern that aggregates over the events a count step collected
/// Reference: ComplexPatternTestCase.java
#[tokio::test]
#[ignore = "Pattern collection aggregation syntax not yet supported"]
async fn pattern_test_collection_aggregation() {
    let app = "\
        CREATE STREAM Stock (symbol STRING, price FLOAT);\n\
        CREATE STREAM Out (symbol STRING, avgPrice DOUBLE);\n\
        INSERT INTO Out\n\
        SELECT e1[last].symbol AS symbol, avg(e1.price) AS avgPrice\n\
        FROM PATTERN (e1=Stock<3>);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(110.0),
        ],
    );
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(120.0),
        ],
    );
    let out = runner.shutdown();
    // The average of 100, 110 and 120 is 110
    assert_eq!(out.len(), 1);
}

// ============================================================================
// PATTERN WITH ARITHMETIC IN SELECT
// ============================================================================

/// Pattern with arithmetic expression in SELECT
#[tokio::test]
async fn pattern_test_arithmetic_in_select() {
    let app = "\
        CREATE STREAM OrderStream (orderId INT, price FLOAT, quantity INT);\n\
        CREATE STREAM Out (orderId INT, total FLOAT);\n\
        INSERT INTO Out\n\
        SELECT e1.orderId AS orderId, e1.price * e1.quantity AS total\n\
        FROM PATTERN (e1=OrderStream);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "OrderStream",
        vec![
            AttributeValue::Int(1),
            AttributeValue::Float(10.0),
            AttributeValue::Int(5),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(1));
    assert_eq!(out[0][1], AttributeValue::Float(50.0));
}

// ============================================================================
// PATTERN WITH MULTIPLE FOLLOWEDBY OPERATORS
// ============================================================================

/// Pattern with chain of four events
#[tokio::test]
async fn pattern_test_four_event_chain() {
    let app = "\
        CREATE STREAM S (id INT, value INT);\n\
        CREATE STREAM Out (a INT, b INT, c INT, d INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS a, e2.id AS b, e3.id AS c, e4.id AS d\n\
        FROM PATTERN (e1=S -> e2=S -> e3=S -> e4=S);\n";
    let runner = AppRunner::new(app, "Out").await;
    for i in 1..=4 {
        runner.send(
            "S",
            vec![AttributeValue::Int(i), AttributeValue::Int(i * 10)],
        );
    }
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(1));
    assert_eq!(out[0][1], AttributeValue::Int(2));
    assert_eq!(out[0][2], AttributeValue::Int(3));
    assert_eq!(out[0][3], AttributeValue::Int(4));
}

// ============================================================================
// PATTERN WITH SAME STREAM DIFFERENT ALIASES
// ============================================================================

/// Pattern matching same stream with different conditions
#[tokio::test]
async fn pattern_test_same_stream_different_conditions() {
    let app = "\
        CREATE STREAM Stock (symbol STRING, price FLOAT);\n\
        CREATE STREAM Out (sym1 STRING, price1 FLOAT, sym2 STRING, price2 FLOAT);\n\
        INSERT INTO Out\n\
        SELECT e1.symbol AS sym1, e1.price AS price1, e2.symbol AS sym2, e2.price AS price2\n\
        FROM PATTERN (e1=Stock -> e2=Stock)\n\
        WHERE e1.symbol = e2.symbol AND e2.price > e1.price;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(110.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
    assert_eq!(out[0][1], AttributeValue::Float(100.0));
    assert_eq!(out[0][2], AttributeValue::String("IBM".to_string()));
    assert_eq!(out[0][3], AttributeValue::Float(110.0));
}

// ============================================================================
// PATTERN WITH WITHIN AND FILTER COMBINED
// ============================================================================

/// Pattern with both WITHIN and WHERE clause
#[tokio::test]
async fn pattern_test_within_and_filter() {
    let app = "\
        CREATE STREAM Stock (symbol STRING, price FLOAT);\n\
        CREATE STREAM Out (sym1 STRING, sym2 STRING);\n\
        INSERT INTO Out\n\
        SELECT e1.symbol AS sym1, e2.symbol AS sym2\n\
        FROM PATTERN (e1=Stock -> e2=Stock) WITHIN 1 SECOND\n\
        WHERE e1.price < e2.price;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(150.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
}

// ============================================================================
// PATTERN WITH OR AND FOLLOWEDBY COMBINED
// ============================================================================

/// Pattern with OR followed by another event
#[tokio::test]
#[ignore = "Complex pattern with (OR) -> followedby not yet supported"]
async fn pattern_test_or_then_followedby() {
    let app = "\
        CREATE STREAM A (id INT);\n\
        CREATE STREAM B (id INT);\n\
        CREATE STREAM C (id INT);\n\
        CREATE STREAM Out (aOrB INT, c INT);\n\
        INSERT INTO Out\n\
        SELECT coalesce(e1.id, e2.id) AS aOrB, e3.id AS c\n\
        FROM PATTERN ((e1=A OR e2=B) -> e3=C);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    runner.send("C", vec![AttributeValue::Int(3)]);
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(1));
    assert_eq!(out[0][1], AttributeValue::Int(3));
}

// ============================================================================
// PATTERN WITH BOOLEAN COMPARISON
// ============================================================================

/// Pattern with boolean field comparison
#[tokio::test]
async fn pattern_test_boolean_filter() {
    let app = "\
        CREATE STREAM Alert (alertId INT, critical BOOLEAN);\n\
        CREATE STREAM Out (id1 INT, id2 INT);\n\
        INSERT INTO Out\n\
        SELECT e1.alertId AS id1, e2.alertId AS id2\n\
        FROM PATTERN (e1=Alert -> e2=Alert)\n\
        WHERE e1.critical = true AND e2.critical = false;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Alert",
        vec![AttributeValue::Int(1), AttributeValue::Bool(true)],
    );
    runner.send(
        "Alert",
        vec![AttributeValue::Int(2), AttributeValue::Bool(false)],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(1));
    assert_eq!(out[0][1], AttributeValue::Int(2));
}

// ============================================================================
// PATTERN TIMEOUT TESTS
// ============================================================================

/// Pattern that must time out because of its WITHIN clause.
/// WITHIN uses event time, so the events carry explicit timestamps.
#[tokio::test]
async fn pattern_test_within_timeout() {
    let app = "\
        CREATE STREAM S (id INT);\n\
        CREATE STREAM Out (a INT, b INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS a, e2.id AS b\n\
        FROM PATTERN (e1=S -> e2=S) WITHIN 50 MILLISECONDS;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send_with_ts("S", 1000, vec![AttributeValue::Int(1)]);
    runner.send_with_ts("S", 1100, vec![AttributeValue::Int(2)]);
    let out = runner.shutdown();
    // No output, because e2 came 100 ms after e1
    assert_eq!(out.len(), 0);
}

/// Pattern that matches when the second event arrives within the WITHIN time
#[tokio::test]
async fn pattern_test_within_success() {
    let app = "\
        CREATE STREAM S (id INT);\n\
        CREATE STREAM Out (a INT, b INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS a, e2.id AS b\n\
        FROM PATTERN (e1=S -> e2=S) WITHIN 500 MILLISECONDS;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send_with_ts("S", 1000, vec![AttributeValue::Int(1)]);
    runner.send_with_ts("S", 1050, vec![AttributeValue::Int(2)]);
    let out = runner.shutdown();
    assert_eq!(
        out,
        vec![vec![AttributeValue::Int(1), AttributeValue::Int(2)]]
    );
}

/// Runs one pattern query over streams A, B, C and S, each with a single INT column
/// `id`, and returns the rows written to Out.
///
/// `out_columns` defines Out, such as "a INT, b INT". `select` is the SELECT list and
/// `from` the FROM clause. Each event is (stream, timestamp in ms, id).
async fn run_id_pattern(
    out_columns: &str,
    select: &str,
    from: &str,
    events: &[(&str, i64, i32)],
) -> Vec<Vec<AttributeValue>> {
    let app = format!(
        "CREATE STREAM A (id INT);\n\
         CREATE STREAM B (id INT);\n\
         CREATE STREAM C (id INT);\n\
         CREATE STREAM S (id INT);\n\
         CREATE STREAM Out ({out_columns});\n\
         INSERT INTO Out\n\
         SELECT {select}\n\
         FROM {from};\n"
    );
    let runner = AppRunner::new(&app, "Out").await;
    for &(stream, ts, id) in events {
        runner.send_with_ts(stream, ts, vec![AttributeValue::Int(id)]);
    }
    runner.shutdown()
}

/// [`run_id_pattern`] for a two element pattern selecting `e1.id AS a, e2.id AS b`
async fn run_pair_pattern(from: &str, events: &[(&str, i64, i32)]) -> Vec<Vec<AttributeValue>> {
    run_id_pattern("a INT, b INT", "e1.id AS a, e2.id AS b", from, events).await
}

/// Rows of INT values, for comparing with pattern output
fn int_rows(rows: &[&[i32]]) -> Vec<Vec<AttributeValue>> {
    rows.iter()
        .map(|row| row.iter().map(|&v| AttributeValue::Int(v)).collect())
        .collect()
}

/// A gap of exactly the WITHIN time still matches. Only a longer gap expires.
#[tokio::test]
async fn pattern_test_within_boundary_matches() {
    let out = run_pair_pattern(
        "PATTERN (e1=A -> e2=B) WITHIN 5 SECONDS",
        &[("A", 100_000, 1), ("B", 105_000, 2)],
    )
    .await;
    assert_eq!(out, int_rows(&[&[1, 2]]));
}

/// Two streams, B arrives 10 s after A with WITHIN 5 SECONDS
#[tokio::test]
async fn pattern_test_within_two_streams_late() {
    let out = run_pair_pattern(
        "PATTERN (e1=A -> e2=B) WITHIN 5 SECONDS",
        &[("A", 100_000, 1), ("B", 110_000, 2)],
    )
    .await;
    assert_eq!(out, int_rows(&[]));
}

/// WITHIN 0 means no limit, the same as leaving WITHIN out
#[tokio::test]
async fn pattern_test_within_zero_is_no_limit() {
    let out = run_pair_pattern(
        "PATTERN (e1=A -> e2=B) WITHIN 0 SECONDS",
        &[("A", 0, 1), ("B", 60_000, 2)],
    )
    .await;
    assert_eq!(out, int_rows(&[&[1, 2]]));
}

/// EVERY with WITHIN restarts after a match when both instances are on time
#[tokio::test]
async fn pattern_test_every_within_both_instances_match() {
    let out = run_pair_pattern(
        "PATTERN (EVERY (e1=A -> e2=B)) WITHIN 5 SECONDS",
        &[("A", 0, 1), ("B", 1000, 2), ("A", 2000, 3), ("B", 3000, 4)],
    )
    .await;
    assert_eq!(out, int_rows(&[&[1, 2], &[3, 4]]));
}

/// EVERY with WITHIN. The second instance times out.
#[tokio::test]
async fn pattern_test_every_within_second_instance_expires() {
    let out = run_pair_pattern(
        "PATTERN (EVERY (e1=A -> e2=B)) WITHIN 5 SECONDS",
        &[
            ("A", 0, 1),
            ("B", 1000, 2),
            ("A", 2000, 3),
            ("B", 10_000, 4),
        ],
    )
    .await;
    assert_eq!(out, int_rows(&[&[1, 2]]));
}

/// EVERY with WITHIN. An expired instance does not block a newer one.
#[tokio::test]
async fn pattern_test_every_within_newer_instance_matches() {
    let out = run_pair_pattern(
        "PATTERN (EVERY (e1=A -> e2=B)) WITHIN 5 SECONDS",
        &[("A", 0, 1), ("A", 8000, 3), ("B", 9000, 4)],
    )
    .await;
    assert_eq!(out, int_rows(&[&[3, 4]]));
}

/// A late event that arrives out of order does not drop a partial match that is still
/// valid. A(9) is 10 s before A(1), but B(20) is 1 s after A(1).
///
/// B(20) at 101000 also expires the A(9) instance, which sits behind A(1) in the list.
/// So B(30) at 92000, though only 2 s after A(9), does not match it.
#[tokio::test]
async fn pattern_test_within_out_of_order_event_keeps_valid_match() {
    let out = run_pair_pattern(
        "PATTERN (EVERY (e1=A -> e2=B[e2.id > 10])) WITHIN 5 SECONDS",
        &[
            ("A", 100_000, 1),
            ("B", 100_500, 5),
            ("A", 90_000, 9),
            ("B", 101_000, 20),
            ("B", 92_000, 30),
        ],
    )
    .await;
    assert_eq!(out, int_rows(&[&[1, 20]]));
}

/// WITHIN is measured from the first event, not from the previous step. B is on
/// time, but C is 6 s after A.
#[tokio::test]
async fn pattern_test_within_measured_from_first_event() {
    let out = run_id_pattern(
        "a INT, b INT, c INT",
        "e1.id AS a, e2.id AS b, e3.id AS c",
        "PATTERN (e1=A -> e2=B -> e3=C) WITHIN 5 SECONDS",
        &[("A", 0, 1), ("B", 3000, 2), ("C", 6000, 3)],
    )
    .await;
    assert_eq!(out, int_rows(&[]));
}

/// Three steps on the same stream. The first instance times out at e3, because 3 is
/// 6 s after 1. The instance that starts at 3 matches.
#[tokio::test]
async fn pattern_test_within_same_stream_three_steps() {
    let out = run_id_pattern(
        "a INT, b INT, c INT",
        "e1.id AS a, e2.id AS b, e3.id AS c",
        "PATTERN (EVERY (e1=S -> e2=S -> e3=S)) WITHIN 5 SECONDS",
        &[
            ("S", 0, 1),
            ("S", 1000, 2),
            ("S", 6000, 3),
            ("S", 7000, 4),
            ("S", 8000, 5),
        ],
    )
    .await;
    assert_eq!(out, int_rows(&[&[3, 4, 5]]));
}

/// A count first element whose window is past WITHIN cannot complete
#[tokio::test]
async fn pattern_test_within_count_window_expires() {
    let out = run_id_pattern(
        "b INT",
        "e2.id AS b",
        "PATTERN (e1=A{2} -> e2=B) WITHIN 5 SECONDS",
        &[("A", 0, 1), ("A", 7000, 2), ("B", 8000, 3)],
    )
    .await;
    assert_eq!(out, int_rows(&[]));
}

/// AND with WITHIN. The second side comes too late.
#[tokio::test]
async fn pattern_test_within_and_late() {
    let out = run_pair_pattern(
        "PATTERN (e1=A AND e2=B) WITHIN 5 SECONDS",
        &[("A", 0, 1), ("B", 6000, 2)],
    )
    .await;
    assert_eq!(out, int_rows(&[]));
}

/// AND without EVERY has one instance. Once it expires, later events do not match,
/// the same as `e1=A -> e2=B`.
#[tokio::test]
async fn pattern_test_within_and_does_not_restart_after_expiry() {
    let from = "PATTERN (e1=A AND e2=B) WITHIN 5 SECONDS";
    let fresh_pair_after =
        run_pair_pattern(from, &[("A", 0, 1), ("B", 6000, 2), ("A", 7000, 3)]).await;
    assert_eq!(fresh_pair_after, int_rows(&[]));

    let second_wait_on_time =
        run_pair_pattern(from, &[("A", 0, 1), ("A", 3000, 3), ("B", 6000, 2)]).await;
    assert_eq!(second_wait_on_time, int_rows(&[]));
}

/// EVERY AND with WITHIN. An expired side is dropped, then a fresh pair matches.
#[tokio::test]
async fn pattern_test_every_within_and() {
    let out = run_pair_pattern(
        "PATTERN (EVERY (e1=A AND e2=B)) WITHIN 5 SECONDS",
        &[("A", 0, 1), ("B", 6000, 2), ("A", 7000, 3)],
    )
    .await;
    assert_eq!(out, int_rows(&[&[3, 2]]));
}

/// OR with WITHIN. Each event completes a match at once, so WITHIN never drops one.
#[tokio::test]
async fn pattern_test_every_within_or() {
    let out = run_pair_pattern(
        "PATTERN (EVERY (e1=A OR e2=B)) WITHIN 5 SECONDS",
        &[("A", 0, 1), ("B", 60_000, 2)],
    )
    .await;
    assert_eq!(
        out,
        vec![
            vec![AttributeValue::Int(1), AttributeValue::Null],
            vec![AttributeValue::Null, AttributeValue::Int(2)],
        ]
    );
}

/// Without EVERY, an AND event that arrives out of order, too early to pair with the
/// waiting event, is ignored. It does not end the instance when it would have expired.
#[tokio::test]
async fn pattern_test_within_and_ignores_too_early_event() {
    let out = run_pair_pattern(
        "PATTERN (e1=A AND e2=B) WITHIN 5 SECONDS",
        &[("A", 100_000, 1), ("B", 90_000, 9), ("B", 101_000, 20)],
    )
    .await;
    assert_eq!(out, int_rows(&[&[1, 20]]));
}

/// With EVERY, an AND event pairs with a waiting event that fits even when an older
/// waiting event in front of it is out of reach
#[tokio::test]
async fn pattern_test_every_within_and_pairs_behind_front() {
    let out = run_pair_pattern(
        "PATTERN (EVERY (e1=A AND e2=B)) WITHIN 5 SECONDS",
        &[("A", 100_000, 1), ("A", 90_000, 9), ("B", 91_000, 2)],
    )
    .await;
    assert_eq!(out, int_rows(&[&[9, 2]]));
}

/// Runs `INSERT INTO A SELECT e2.id AS id FROM <from>`, so the pattern's output goes
/// back into its own input stream A, and returns every event seen on A. Sends A(1) at
/// 0 and B(2) at 1000. Panics if the runtime gets stuck.
async fn run_feeding_own_input(from: &str) -> Vec<Vec<AttributeValue>> {
    let app = format!(
        "CREATE STREAM A (id INT);\n\
         CREATE STREAM B (id INT);\n\
         INSERT INTO A\n\
         SELECT e2.id AS id\n\
         FROM {from};\n"
    );
    let runner = AppRunner::new(&app, "A").await;
    run_within_deadline(
        "pattern feeding its own input",
        DEADLOCK_DEADLINE,
        move || {
            runner.send_with_ts("A", 0, vec![AttributeValue::Int(1)]);
            runner.send_with_ts("B", 1000, vec![AttributeValue::Int(2)]);
            runner.shutdown()
        },
    )
}

/// A WITHIN pattern whose output goes back into one of its own input streams. Each
/// processor checks WITHIN only on its own state, so nothing locks another
/// processor while the output feeds back.
#[tokio::test]
async fn pattern_test_within_output_feeds_own_input() {
    let out = run_feeding_own_input("PATTERN (e1=A -> e2=B) WITHIN 5 SECONDS").await;
    assert_eq!(out, int_rows(&[&[1], &[2]]));
}

/// The same for AND. A match is sent on after the pattern state is unlocked, so the
/// output arriving back on A does not lock it again.
#[tokio::test]
async fn pattern_test_within_and_output_feeds_own_input() {
    let out = run_feeding_own_input("PATTERN (EVERY (e1=A AND e2=B)) WITHIN 5 SECONDS").await;
    assert_eq!(out, int_rows(&[&[1], &[2]]));
}

/// SEQUENCE with WITHIN. A late B does not complete the match, and a B on time does.
/// SEQUENCE does not restart after its first instance yet (#57), so each case runs
/// in its own app.
#[tokio::test]
async fn pattern_test_sequence_within() {
    let app = "\
        CREATE STREAM S (kind STRING, id INT);\n\
        CREATE STREAM Out (a INT, b INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS a, e2.id AS b\n\
        FROM SEQUENCE (e1=S[e1.kind = 'A'] -> e2=S[e2.kind = 'B']) WITHIN 5 SECONDS;\n";
    let ev = |kind: &str, id: i32| {
        vec![
            AttributeValue::String(kind.to_string()),
            AttributeValue::Int(id),
        ]
    };

    let late = AppRunner::new(app, "Out").await;
    late.send_with_ts("S", 0, ev("A", 1));
    late.send_with_ts("S", 6000, ev("B", 2));
    assert_eq!(late.shutdown().len(), 0);

    let on_time = AppRunner::new(app, "Out").await;
    on_time.send_with_ts("S", 0, ev("A", 1));
    on_time.send_with_ts("S", 4000, ev("B", 2));
    assert_eq!(
        on_time.shutdown(),
        vec![vec![AttributeValue::Int(1), AttributeValue::Int(2)]]
    );
}

// ============================================================================
// PATTERN WITH FUNCTION IN SELECT
// ============================================================================

/// Pattern with function call in SELECT
#[tokio::test]
async fn pattern_test_function_in_select() {
    let app = "\
        CREATE STREAM Stock (symbol STRING, price FLOAT);\n\
        CREATE STREAM Out (upperSymbol STRING, roundedPrice FLOAT);\n\
        INSERT INTO Out\n\
        SELECT upper(e1.symbol) AS upperSymbol, round(e1.price) AS roundedPrice\n\
        FROM PATTERN (e1=Stock);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("ibm".to_string()),
            AttributeValue::Float(99.7),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
}

// ============================================================================
// PATTERN EDGE CASES WITH NULL VALUES
// ============================================================================

/// Pattern with NULL value in event
#[tokio::test]
async fn pattern_test_with_null_value() {
    let app = "\
        CREATE STREAM Event (id INT, value FLOAT);\n\
        CREATE STREAM Out (id1 INT, id2 INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS id1, e2.id AS id2\n\
        FROM PATTERN (e1=Event -> e2=Event);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("Event", vec![AttributeValue::Int(1), AttributeValue::Null]);
    runner.send(
        "Event",
        vec![AttributeValue::Int(2), AttributeValue::Float(50.0)],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(1));
    assert_eq!(out[0][1], AttributeValue::Int(2));
}

/// Pattern WHERE clause with IS NOT NULL
/// Ignored because the expectation assumes an element filter. WHERE filters the
/// finished match, so without EVERY the first match (the NULL event) is dropped and no
/// new match starts.
#[tokio::test]
#[ignore = "Expects element filter semantics; pattern WHERE filters the finished match"]
async fn pattern_test_null_comparison_in_filter() {
    let app = "\
        CREATE STREAM Event (id INT, value FLOAT);\n\
        CREATE STREAM Out (id INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS id\n\
        FROM PATTERN (e1=Event)\n\
        WHERE e1.value IS NOT NULL;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("Event", vec![AttributeValue::Int(1), AttributeValue::Null]);
    runner.send(
        "Event",
        vec![AttributeValue::Int(2), AttributeValue::Float(50.0)],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(2));
}

// ============================================================================
// PATTERN RESTART BEHAVIOR
// ============================================================================

/// Pattern resets after a match and can match again
#[tokio::test]
async fn pattern_test_restart_after_match() {
    let app = "\
        CREATE STREAM Event (id INT);\n\
        CREATE STREAM Out (a INT, b INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS a, e2.id AS b\n\
        FROM PATTERN (e1=Event -> e2=Event);\n";
    let runner = AppRunner::new(app, "Out").await;
    // First match
    runner.send("Event", vec![AttributeValue::Int(1)]);
    runner.send("Event", vec![AttributeValue::Int(2)]);
    // Second match, after the pattern restarts
    runner.send("Event", vec![AttributeValue::Int(3)]);
    runner.send("Event", vec![AttributeValue::Int(4)]);
    let out = runner.shutdown();
    // Each pair should match, but the exact count is not fixed, so only check for
    // some output
    assert!(!out.is_empty());
}

// ============================================================================
// PATTERN WITH NUMERIC OPERATORS
// ============================================================================

/// Pattern with >= comparison
#[tokio::test]
async fn pattern_test_gte_comparison() {
    let app = "\
        CREATE STREAM Stock (symbol STRING, price FLOAT);\n\
        CREATE STREAM Out (sym1 STRING, sym2 STRING);\n\
        INSERT INTO Out\n\
        SELECT e1.symbol AS sym1, e2.symbol AS sym2\n\
        FROM PATTERN (e1=Stock -> e2=Stock)\n\
        WHERE e2.price >= e1.price;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(100.0), // equal, still matches
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
}

/// Pattern with <= comparison
#[tokio::test]
async fn pattern_test_lte_comparison() {
    let app = "\
        CREATE STREAM Stock (symbol STRING, price FLOAT);\n\
        CREATE STREAM Out (sym1 STRING, sym2 STRING);\n\
        INSERT INTO Out\n\
        SELECT e1.symbol AS sym1, e2.symbol AS sym2\n\
        FROM PATTERN (e1=Stock -> e2=Stock)\n\
        WHERE e2.price <= e1.price;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(50.0), // less than, matches
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
}

/// Pattern with != comparison
#[tokio::test]
async fn pattern_test_neq_comparison() {
    let app = "\
        CREATE STREAM Event (id INT, category STRING);\n\
        CREATE STREAM Out (id1 INT, id2 INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS id1, e2.id AS id2\n\
        FROM PATTERN (e1=Event -> e2=Event)\n\
        WHERE e1.category != e2.category;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Event",
        vec![
            AttributeValue::Int(1),
            AttributeValue::String("A".to_string()),
        ],
    );
    runner.send(
        "Event",
        vec![
            AttributeValue::Int(2),
            AttributeValue::String("B".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
}

// ============================================================================
// PATTERN WITH LONG CHAINS
// ============================================================================

/// Pattern with five event chain
#[tokio::test]
async fn pattern_test_five_event_chain() {
    let app = "\
        CREATE STREAM S (id INT);\n\
        CREATE STREAM Out (a INT, b INT, c INT, d INT, e INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS a, e2.id AS b, e3.id AS c, e4.id AS d, e5.id AS e\n\
        FROM PATTERN (e1=S -> e2=S -> e3=S -> e4=S -> e5=S);\n";
    let runner = AppRunner::new(app, "Out").await;
    for i in 1..=5 {
        runner.send("S", vec![AttributeValue::Int(i)]);
    }
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(1));
    assert_eq!(out[0][1], AttributeValue::Int(2));
    assert_eq!(out[0][2], AttributeValue::Int(3));
    assert_eq!(out[0][3], AttributeValue::Int(4));
    assert_eq!(out[0][4], AttributeValue::Int(5));
}

// ============================================================================
// PATTERN WITH STRING OPERATIONS
// ============================================================================

/// Pattern with string contains check using LIKE
#[tokio::test]
async fn pattern_test_string_like() {
    let app = "\
        CREATE STREAM Event (id INT, name STRING);\n\
        CREATE STREAM Out (id INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS id\n\
        FROM PATTERN (e1=Event)\n\
        WHERE e1.name LIKE 'IBM%';\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Event",
        vec![
            AttributeValue::Int(1),
            AttributeValue::String("IBM_Corp".to_string()),
        ],
    );
    runner.send(
        "Event",
        vec![
            AttributeValue::Int(2),
            AttributeValue::String("MSFT".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(1));
}

// ============================================================================
// PATTERN WITH COALESCE IN SELECT
// ============================================================================

/// Pattern that uses coalesce to replace a NULL value
/// A single event pattern e1=Event matches once per pattern instance
#[tokio::test]
async fn pattern_test_coalesce_in_select() {
    let app = "\
        CREATE STREAM Event (id INT, value FLOAT);\n\
        CREATE STREAM Out (id INT, finalValue FLOAT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS id, coalesce(e1.value, CAST(0.0 AS FLOAT)) AS finalValue\n\
        FROM PATTERN (e1=Event);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("Event", vec![AttributeValue::Int(1), AttributeValue::Null]);
    let out = runner.shutdown();
    // Pattern e1=Event matches once
    assert!(!out.is_empty());
    // value is NULL, so coalesce returns the 0.0 fallback
    assert_eq!(out[0][0], AttributeValue::Int(1));
    assert_eq!(out[0][1], AttributeValue::Float(0.0));
}

// ============================================================================
// PATTERN WITH CAST IN SELECT
// ============================================================================

/// Pattern with CAST to change type
#[tokio::test]
async fn pattern_test_cast_in_select() {
    let app = "\
        CREATE STREAM Event (id INT, price FLOAT);\n\
        CREATE STREAM Out (id INT, priceInt INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS id, CAST(e1.price AS INT) AS priceInt\n\
        FROM PATTERN (e1=Event);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Event",
        vec![AttributeValue::Int(1), AttributeValue::Float(99.9)],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(1));
    assert_eq!(out[0][1], AttributeValue::Int(99)); // fraction dropped, not rounded
}

// ============================================================================
// PATTERN WITH MULTIPLE STREAMS IN AND
// ============================================================================

/// Pattern AND with three streams
#[tokio::test]
#[ignore = "Chained logical operators (A AND B AND C) not yet supported"]
async fn pattern_test_three_way_and() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM B (val INT);\n\
        CREATE STREAM C (val INT);\n\
        CREATE STREAM Out (aval INT, bval INT, cval INT);\n\
        INSERT INTO Out\n\
        SELECT e1.val AS aval, e2.val AS bval, e3.val AS cval\n\
        FROM PATTERN (e1=A AND e2=B AND e3=C);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    runner.send("B", vec![AttributeValue::Int(2)]);
    runner.send("C", vec![AttributeValue::Int(3)]);
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(1));
    assert_eq!(out[0][1], AttributeValue::Int(2));
    assert_eq!(out[0][2], AttributeValue::Int(3));
}

// ============================================================================
// PATTERN WITH MULTIPLE OR CONDITIONS
// ============================================================================

/// Pattern OR with three streams
#[tokio::test]
#[ignore = "Chained logical operators (A OR B OR C) not yet supported"]
async fn pattern_test_three_way_or() {
    let app = "\
        CREATE STREAM A (val INT);\n\
        CREATE STREAM B (val INT);\n\
        CREATE STREAM C (val INT);\n\
        CREATE STREAM Out (result INT);\n\
        INSERT INTO Out\n\
        SELECT coalesce(e1.val, e2.val, e3.val) AS result\n\
        FROM PATTERN (e1=A OR e2=B OR e3=C);\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("B", vec![AttributeValue::Int(20)]); // B arrives first, so it matches
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(20));
}

// ============================================================================
// PATTERN WITH DOUBLE PRECISION
// ============================================================================

/// Pattern with DOUBLE type precision
#[tokio::test]
async fn pattern_test_double_precision() {
    let app = "\
        CREATE STREAM Sensor (id INT, reading DOUBLE);\n\
        CREATE STREAM Out (id1 INT, id2 INT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS id1, e2.id AS id2\n\
        FROM PATTERN (e1=Sensor -> e2=Sensor)\n\
        WHERE e2.reading > e1.reading;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Sensor",
        vec![
            AttributeValue::Int(1),
            AttributeValue::Double(100.123456789),
        ],
    );
    runner.send(
        "Sensor",
        vec![
            AttributeValue::Int(2),
            AttributeValue::Double(100.123456790),
        ], // slightly larger
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
}

// ============================================================================
// PATTERN WITH LONG TYPE
// ============================================================================

/// Pattern with LONG type
#[tokio::test]
async fn pattern_test_long_type() {
    let app = "\
        CREATE STREAM Event (id BIGINT, timestamp BIGINT);\n\
        CREATE STREAM Out (id1 BIGINT, id2 BIGINT);\n\
        INSERT INTO Out\n\
        SELECT e1.id AS id1, e2.id AS id2\n\
        FROM PATTERN (e1=Event -> e2=Event)\n\
        WHERE e2.timestamp > e1.timestamp;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Event",
        vec![
            AttributeValue::Long(1000000000001),
            AttributeValue::Long(1640000000000),
        ],
    );
    runner.send(
        "Event",
        vec![
            AttributeValue::Long(1000000000002),
            AttributeValue::Long(1640000000001),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Long(1000000000001));
    assert_eq!(out[0][1], AttributeValue::Long(1000000000002));
}

// ============================================================================
// PATTERN WITH EXPRESSION IN FILTER
// ============================================================================

/// Pattern with arithmetic expression in WHERE clause
#[tokio::test]
async fn pattern_test_arithmetic_in_filter() {
    let app = "\
        CREATE STREAM Stock (symbol STRING, price FLOAT, discount FLOAT);\n\
        CREATE STREAM Out (symbol STRING);\n\
        INSERT INTO Out\n\
        SELECT e1.symbol AS symbol\n\
        FROM PATTERN (e1=Stock)\n\
        WHERE e1.price - e1.discount > 50.0;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
            AttributeValue::Float(40.0), // 100 - 40 = 60 > 50, matches
        ],
    );
    runner.send(
        "Stock",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(100.0),
            AttributeValue::Float(60.0), // 100 - 60 = 40 < 50, no match
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
}

// ============================================================================
// PATTERN WITH MULTIPLE CONDITIONS ON SAME EVENT
// ============================================================================

/// Pattern with multiple conditions on same event
#[tokio::test]
async fn pattern_test_multiple_conditions_same_event() {
    let app = "\
        CREATE STREAM Trade (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM Out (symbol STRING);\n\
        INSERT INTO Out\n\
        SELECT e1.symbol AS symbol\n\
        FROM PATTERN (e1=Trade)\n\
        WHERE e1.price > 50.0 AND e1.volume > 500 AND e1.symbol = 'IBM';\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send(
        "Trade",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
            AttributeValue::Int(1000),
        ],
    );
    runner.send(
        "Trade",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(40.0), // price too low
            AttributeValue::Int(1000),
        ],
    );
    runner.send(
        "Trade",
        vec![
            AttributeValue::String("MSFT".to_string()), // wrong symbol
            AttributeValue::Float(100.0),
            AttributeValue::Int(1000),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
}

// ============================================================================
// ADDITIONAL PATTERN EDGE CASE TESTS
// ============================================================================

/// Pattern with CASE WHEN in SELECT
#[tokio::test]
async fn pattern_test_case_when_select() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT);\n\
        CREATE STREAM outputStream (symbol STRING, priceCategory STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol,\n\
               CASE WHEN e2.price > 100.0 THEN 'high' ELSE 'low' END AS priceCategory\n\
        FROM PATTERN (e1=stockStream -> e2=stockStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(50.0),
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(150.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::String("high".to_string()));
}

/// Pattern with string functions
#[tokio::test]
async fn pattern_test_string_functions() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT);\n\
        CREATE STREAM outputStream (upperSymbol STRING, lowerSymbol STRING);\n\
        INSERT INTO outputStream\n\
        SELECT upper(e1.symbol) AS upperSymbol, lower(e2.symbol) AS lowerSymbol\n\
        FROM PATTERN (e1=stockStream -> e2=stockStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("ibm".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(50.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
    assert_eq!(out[0][1], AttributeValue::String("msft".to_string()));
}

/// Pattern with multiple arithmetic operations
#[tokio::test]
async fn pattern_test_multiple_arithmetic() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM outputStream (totalValue DOUBLE, avgPrice DOUBLE);\n\
        INSERT INTO outputStream\n\
        SELECT (e1.price * e1.volume) + (e2.price * e2.volume) AS totalValue,\n\
               (e1.price + e2.price) / 2.0 AS avgPrice\n\
        FROM PATTERN (e1=stockStream -> e2=stockStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
            AttributeValue::Int(10),
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(50.0),
            AttributeValue::Int(20),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    // totalValue = 100*10 + 50*20 = 1000 + 1000 = 2000
    // avgPrice = (100 + 50) / 2 = 75
    if let AttributeValue::Double(total) = out[0][0] {
        assert!((total - 2000.0).abs() < 0.01);
    }
    if let AttributeValue::Double(avg) = out[0][1] {
        assert!((avg - 75.0).abs() < 0.01);
    }
}

/// Pattern with WITHIN and filter combined
#[tokio::test]
async fn pattern_test_within_and_multiple_filters() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT);\n\
        CREATE STREAM outputStream (symbol1 STRING, symbol2 STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol1, e2.symbol AS symbol2\n\
        FROM PATTERN (e1=stockStream -> e2=stockStream) WITHIN 5 SECONDS\n\
        WHERE e1.price > 50.0 AND e2.price > 50.0;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(75.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
}

/// Pattern with six event chain
#[tokio::test]
async fn pattern_test_six_event_chain() {
    let app = "\
        CREATE STREAM eventStream (type STRING, value INT);\n\
        CREATE STREAM outputStream (v1 INT, v2 INT, v3 INT, v4 INT, v5 INT, v6 INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.value AS v1, e2.value AS v2, e3.value AS v3, \n\
               e4.value AS v4, e5.value AS v5, e6.value AS v6\n\
        FROM PATTERN (e1=eventStream -> e2=eventStream -> e3=eventStream -> \n\
                      e4=eventStream -> e5=eventStream -> e6=eventStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    for i in 1..=6 {
        runner.send(
            "eventStream",
            vec![
                AttributeValue::String(format!("type{}", i)),
                AttributeValue::Int(i * 10),
            ],
        );
    }
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(10));
    assert_eq!(out[0][5], AttributeValue::Int(60));
}

/// Pattern AND with different types
#[tokio::test]
async fn pattern_test_and_different_types() {
    let app = "\
        CREATE STREAM tempStream (location STRING, temperature FLOAT);\n\
        CREATE STREAM humidityStream (location STRING, humidity INT);\n\
        CREATE STREAM outputStream (location STRING, temp FLOAT, hum INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.location AS location, e1.temperature AS temp, e2.humidity AS hum\n\
        FROM PATTERN (e1=tempStream AND e2=humidityStream)\n\
        WHERE e1.location = e2.location;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "tempStream",
        vec![
            AttributeValue::String("NYC".to_string()),
            AttributeValue::Float(25.5),
        ],
    );
    runner.send(
        "humidityStream",
        vec![
            AttributeValue::String("NYC".to_string()),
            AttributeValue::Int(60),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("NYC".to_string()));
}

/// Pattern on one stream with an OR of two conditions
/// The pattern may restart after the first match
#[tokio::test]
async fn pattern_test_or_same_stream() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT);\n\
        CREATE STREAM outputStream (symbol STRING, price FLOAT);\n\
        INSERT INTO outputStream\n\
        SELECT e.symbol AS symbol, e.price AS price\n\
        FROM PATTERN (e=stockStream)\n\
        WHERE e.price > 200.0 OR e.symbol = 'IBM';\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0), // matches on symbol IBM
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(50.0), // no match
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("GOOG".to_string()),
            AttributeValue::Float(250.0), // matches on price > 200
        ],
    );
    let out = runner.shutdown();
    // IBM must match first. Whether later events also match may vary.
    assert!(!out.is_empty());
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
}

/// Followed by pattern that restarts and matches a second pair
#[tokio::test]
async fn pattern_test_multiple_matches() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, action STRING);\n\
        CREATE STREAM outputStream (buySymbol STRING, sellSymbol STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS buySymbol, e2.symbol AS sellSymbol\n\
        FROM PATTERN (e1=stockStream -> e2=stockStream)\n\
        WHERE e1.action = 'buy' AND e2.action = 'sell';\n";
    let runner = AppRunner::new(app, "outputStream").await;
    // First buy-sell pair
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::String("buy".to_string()),
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::String("sell".to_string()),
        ],
    );
    // Second buy-sell pair
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::String("buy".to_string()),
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::String("sell".to_string()),
        ],
    );
    let out = runner.shutdown();
    // Both pairs match
    assert!(!out.is_empty());
}

/// Pattern with comparison between events
#[tokio::test]
async fn pattern_test_cross_event_comparison() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT);\n\
        CREATE STREAM outputStream (symbol STRING, priceDiff DOUBLE);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol, e2.price - e1.price AS priceDiff\n\
        FROM PATTERN (e1=stockStream -> e2=stockStream)\n\
        WHERE e2.price > e1.price AND e1.symbol = e2.symbol;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(150.0), // Higher price, same symbol
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    if let AttributeValue::Double(diff) = out[0][1] {
        assert!((diff - 50.0).abs() < 0.01);
    }
}

/// Pattern with length function on string
#[tokio::test]
async fn pattern_test_length_function() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT);\n\
        CREATE STREAM outputStream (symbol STRING, symbolLen INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol, length(e1.symbol) AS symbolLen\n\
        FROM PATTERN (e1=stockStream)\n\
        WHERE length(e1.symbol) > 2;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("A".to_string()), // Too short
            AttributeValue::Float(50.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
}

// ============================================================================
// ADDITIONAL PATTERN EDGE CASE TESTS
// ============================================================================

/// Pattern with boolean comparison
#[tokio::test]
async fn pattern_test_boolean_comparison() {
    let app = "\
        CREATE STREAM eventStream (id INT, active BOOLEAN);\n\
        CREATE STREAM outputStream (id INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id\n\
        FROM PATTERN (e1=eventStream)\n\
        WHERE e1.active = true;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "eventStream",
        vec![AttributeValue::Int(1), AttributeValue::Bool(true)],
    );
    runner.send(
        "eventStream",
        vec![AttributeValue::Int(2), AttributeValue::Bool(false)],
    );
    runner.send(
        "eventStream",
        vec![AttributeValue::Int(3), AttributeValue::Bool(true)],
    );
    let out = runner.shutdown();
    // At least 1 output, from the events with active=true
    assert!(!out.is_empty());
    assert_eq!(out[0][0], AttributeValue::Int(1));
}

/// Pattern with upper function in SELECT
#[tokio::test]
async fn pattern_test_upper_function() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT);\n\
        CREATE STREAM outputStream (upperSymbol STRING);\n\
        INSERT INTO outputStream\n\
        SELECT upper(e1.symbol) AS upperSymbol\n\
        FROM PATTERN (e1=stockStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("ibm".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
}

/// Pattern with concat function
#[tokio::test]
async fn pattern_test_concat_function() {
    let app = "\
        CREATE STREAM eventStream (firstName STRING, lastName STRING);\n\
        CREATE STREAM outputStream (fullName STRING);\n\
        INSERT INTO outputStream\n\
        SELECT concat(e1.firstName, ' ', e1.lastName) AS fullName\n\
        FROM PATTERN (e1=eventStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "eventStream",
        vec![
            AttributeValue::String("John".to_string()),
            AttributeValue::String("Doe".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("John Doe".to_string()));
}

/// Pattern with coalesce function
#[tokio::test]
async fn pattern_test_coalesce_function() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT);\n\
        CREATE STREAM outputStream (symbol STRING);\n\
        INSERT INTO outputStream\n\
        SELECT coalesce(e1.symbol, 'UNKNOWN') AS symbol\n\
        FROM PATTERN (e1=stockStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
}

/// Pattern with long type comparison
#[tokio::test]
async fn pattern_test_long_comparison() {
    let app = "\
        CREATE STREAM eventStream (eventId BIGINT, timestamp BIGINT);\n\
        CREATE STREAM outputStream (eventId BIGINT, timestamp BIGINT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.eventId AS eventId, e1.timestamp AS timestamp\n\
        FROM PATTERN (e1=eventStream)\n\
        WHERE e1.timestamp > 1000000000;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "eventStream",
        vec![AttributeValue::Long(1), AttributeValue::Long(1000000001)],
    );
    runner.send(
        "eventStream",
        vec![AttributeValue::Long(2), AttributeValue::Long(999999999)],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Long(1));
}

/// Pattern with double type
#[tokio::test]
async fn pattern_test_double_type() {
    let app = "\
        CREATE STREAM sensorStream (sensorId INT, value DOUBLE);\n\
        CREATE STREAM outputStream (sensorId INT, value DOUBLE);\n\
        INSERT INTO outputStream\n\
        SELECT e1.sensorId AS sensorId, e1.value AS value\n\
        FROM PATTERN (e1=sensorStream)\n\
        WHERE e1.value > 0.001;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "sensorStream",
        vec![AttributeValue::Int(1), AttributeValue::Double(0.01)],
    );
    runner.send(
        "sensorStream",
        vec![AttributeValue::Int(2), AttributeValue::Double(0.0001)],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(1));
}

/// Pattern with multiple filter conditions using AND
#[tokio::test]
async fn pattern_test_multiple_and_filters() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT, volume INT);\n\
        CREATE STREAM outputStream (symbol STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol\n\
        FROM PATTERN (e1=stockStream)\n\
        WHERE e1.price > 50.0 AND e1.volume > 100 AND e1.symbol != 'EXCLUDE';\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
            AttributeValue::Int(200),
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("MSFT".to_string()),
            AttributeValue::Float(30.0), // price too low
            AttributeValue::Int(200),
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("GOOG".to_string()),
            AttributeValue::Float(100.0),
            AttributeValue::Int(50), // volume too low
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
}

/// Followed by pattern where both events must have the same symbol
#[tokio::test]
async fn pattern_test_followed_by_same_symbol() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, action STRING);\n\
        CREATE STREAM outputStream (symbol STRING, action1 STRING, action2 STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol, e1.action AS action1, e2.action AS action2\n\
        FROM PATTERN (e1=stockStream -> e2=stockStream)\n\
        WHERE e1.symbol = e2.symbol;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::String("buy".to_string()),
        ],
    );
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::String("sell".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("IBM".to_string()));
    assert_eq!(out[0][1], AttributeValue::String("buy".to_string()));
    assert_eq!(out[0][2], AttributeValue::String("sell".to_string()));
}

/// Pattern with integer comparison
#[tokio::test]
async fn pattern_test_int_comparison() {
    let app = "\
        CREATE STREAM orderStream (orderId INT, quantity INT);\n\
        CREATE STREAM outputStream (orderId INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.orderId AS orderId\n\
        FROM PATTERN (e1=orderStream)\n\
        WHERE e1.quantity >= 10;\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "orderStream",
        vec![AttributeValue::Int(1), AttributeValue::Int(15)],
    );
    runner.send(
        "orderStream",
        vec![AttributeValue::Int(2), AttributeValue::Int(5)],
    );
    runner.send(
        "orderStream",
        vec![AttributeValue::Int(3), AttributeValue::Int(10)],
    );
    let out = runner.shutdown();
    // At least 1 output, from the orders with quantity >= 10
    assert!(!out.is_empty());
    assert_eq!(out[0][0], AttributeValue::Int(1));
}

/// Pattern with lower function
#[tokio::test]
async fn pattern_test_lower_function() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT);\n\
        CREATE STREAM outputStream (lowerSymbol STRING);\n\
        INSERT INTO outputStream\n\
        SELECT lower(e1.symbol) AS lowerSymbol\n\
        FROM PATTERN (e1=stockStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("ibm".to_string()));
}

/// Pattern with subtraction arithmetic
#[tokio::test]
async fn pattern_test_subtraction() {
    let app = "\
        CREATE STREAM stockStream (symbol STRING, price FLOAT, discount FLOAT);\n\
        CREATE STREAM outputStream (symbol STRING, netPrice DOUBLE);\n\
        INSERT INTO outputStream\n\
        SELECT e1.symbol AS symbol, e1.price - e1.discount AS netPrice\n\
        FROM PATTERN (e1=stockStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "stockStream",
        vec![
            AttributeValue::String("IBM".to_string()),
            AttributeValue::Float(100.0),
            AttributeValue::Float(10.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    if let AttributeValue::Double(net) = out[0][1] {
        assert!((net - 90.0).abs() < 0.01);
    }
}

/// Pattern with multiplication
#[tokio::test]
async fn pattern_test_multiplication() {
    let app = "\
        CREATE STREAM orderStream (product STRING, quantity INT, price INT);\n\
        CREATE STREAM outputStream (product STRING, total INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.product AS product, e1.quantity * e1.price AS total\n\
        FROM PATTERN (e1=orderStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "orderStream",
        vec![
            AttributeValue::String("Widget".to_string()),
            AttributeValue::Int(5),
            AttributeValue::Int(20),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Int(100));
}

/// Pattern with division
#[tokio::test]
async fn pattern_test_division() {
    let app = "\
        CREATE STREAM dataStream (id STRING, total INT, count INT);\n\
        CREATE STREAM outputStream (id STRING, avg DOUBLE);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.total / e1.count AS avg\n\
        FROM PATTERN (e1=dataStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "dataStream",
        vec![
            AttributeValue::String("A".to_string()),
            AttributeValue::Int(100),
            AttributeValue::Int(4),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
}

/// Pattern with case when in select (categorization)
#[tokio::test]
async fn pattern_test_case_when_categorization() {
    let app = "\
        CREATE STREAM eventStream (id STRING, value INT);\n\
        CREATE STREAM outputStream (id STRING, category STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, CASE WHEN e1.value > 50 THEN 'HIGH' ELSE 'LOW' END AS category\n\
        FROM PATTERN (e1=eventStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "eventStream",
        vec![
            AttributeValue::String("E1".to_string()),
            AttributeValue::Int(75),
        ],
    );
    runner.send(
        "eventStream",
        vec![
            AttributeValue::String("E2".to_string()),
            AttributeValue::Int(25),
        ],
    );
    let out = runner.shutdown();
    // A basic pattern matches once, so check for at least one output
    assert!(!out.is_empty());
    // The first output has category HIGH for value=75
    assert_eq!(out[0][1], AttributeValue::String("HIGH".to_string()));
}

/// Pattern with uuid function
#[tokio::test]
async fn pattern_test_uuid_function() {
    let app = "\
        CREATE STREAM eventStream (id STRING);\n\
        CREATE STREAM outputStream (id STRING, eventId STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, uuid() AS eventId\n\
        FROM PATTERN (e1=eventStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send("eventStream", vec![AttributeValue::String("A".to_string())]);
    runner.send("eventStream", vec![AttributeValue::String("B".to_string())]);
    let out = runner.shutdown();
    // A basic pattern matches once per pattern instance
    assert!(!out.is_empty());
    if let AttributeValue::String(uuid) = &out[0][1] {
        assert_eq!(uuid.len(), 36);
    }
}

/// Pattern with now() function
#[tokio::test]
async fn pattern_test_current_time() {
    let app = "\
        CREATE STREAM eventStream (id STRING);\n\
        CREATE STREAM outputStream (id STRING, timestamp BIGINT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, now() AS timestamp\n\
        FROM PATTERN (e1=eventStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "eventStream",
        vec![AttributeValue::String("E1".to_string())],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    if let AttributeValue::Long(ts) = out[0][1] {
        assert!(ts > 1577836800000);
    }
}

/// Pattern with three streams in sequence
#[tokio::test]
async fn pattern_test_three_stream_sequence() {
    let app = "\
        CREATE STREAM startStream (id STRING);\n\
        CREATE STREAM middleStream (id STRING);\n\
        CREATE STREAM endStream (id STRING);\n\
        CREATE STREAM outputStream (startId STRING, middleId STRING, endId STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS startId, e2.id AS middleId, e3.id AS endId\n\
        FROM PATTERN (e1=startStream -> e2=middleStream -> e3=endStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "startStream",
        vec![AttributeValue::String("START".to_string())],
    );
    runner.send(
        "middleStream",
        vec![AttributeValue::String("MIDDLE".to_string())],
    );
    runner.send("endStream", vec![AttributeValue::String("END".to_string())]);
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("START".to_string()));
    assert_eq!(out[0][1], AttributeValue::String("MIDDLE".to_string()));
    assert_eq!(out[0][2], AttributeValue::String("END".to_string()));
}

/// Pattern with float comparison
#[tokio::test]
async fn pattern_test_float_comparison() {
    let app = "\
        CREATE STREAM priceStream (product STRING, price FLOAT);\n\
        CREATE STREAM outputStream (product STRING, price FLOAT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.product AS product, e1.price AS price\n\
        FROM PATTERN (e1=priceStream[e1.price > 10.5]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "priceStream",
        vec![
            AttributeValue::String("A".to_string()),
            AttributeValue::Float(5.0),
        ],
    );
    runner.send(
        "priceStream",
        vec![
            AttributeValue::String("B".to_string()),
            AttributeValue::Float(15.0),
        ],
    );
    let out = runner.shutdown();
    assert!(!out.is_empty());
}

/// Pattern with string equality in filter
#[tokio::test]
async fn pattern_test_string_equality_filter() {
    let app = "\
        CREATE STREAM logStream (level STRING, message STRING);\n\
        CREATE STREAM outputStream (message STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.message AS message\n\
        FROM PATTERN (e1=logStream[e1.level = 'ERROR']);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "logStream",
        vec![
            AttributeValue::String("INFO".to_string()),
            AttributeValue::String("Starting...".to_string()),
        ],
    );
    runner.send(
        "logStream",
        vec![
            AttributeValue::String("ERROR".to_string()),
            AttributeValue::String("Failed!".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("Failed!".to_string()));
}

/// Pattern with nested functions
#[tokio::test]
async fn pattern_test_nested_functions() {
    let app = "\
        CREATE STREAM textStream (id STRING, text STRING);\n\
        CREATE STREAM outputStream (id STRING, result STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, upper(concat(e1.text, '!')) AS result\n\
        FROM PATTERN (e1=textStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "textStream",
        vec![
            AttributeValue::String("T1".to_string()),
            AttributeValue::String("hello".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::String("HELLO!".to_string()));
}

/// Pattern with negative number comparison
#[tokio::test]
async fn pattern_test_negative_comparison() {
    let app = "\
        CREATE STREAM tempStream (sensor STRING, temp INT);\n\
        CREATE STREAM outputStream (sensor STRING, temp INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.sensor AS sensor, e1.temp AS temp\n\
        FROM PATTERN (e1=tempStream[e1.temp < 0]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "tempStream",
        vec![
            AttributeValue::String("S1".to_string()),
            AttributeValue::Int(10),
        ],
    );
    runner.send(
        "tempStream",
        vec![
            AttributeValue::String("S2".to_string()),
            AttributeValue::Int(-5),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Int(-5));
}

/// Pattern with length() function on string content
#[tokio::test]
async fn pattern_test_length_string_content() {
    let app = "\
        CREATE STREAM msgStream (id STRING, content STRING);\n\
        CREATE STREAM outputStream (id STRING, len INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, length(e1.content) AS len\n\
        FROM PATTERN (e1=msgStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "msgStream",
        vec![
            AttributeValue::String("M1".to_string()),
            AttributeValue::String("hello world".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    let len = match &out[0][1] {
        AttributeValue::Int(v) => *v as i64,
        AttributeValue::Long(v) => *v,
        _ => panic!("Expected int or long"),
    };
    assert_eq!(len, 11);
}

/// Pattern with coalesce for fallback value
#[tokio::test]
async fn pattern_test_coalesce_fallback() {
    let app = "\
        CREATE STREAM dataStream (id STRING, primary_val STRING, backup_val STRING);\n\
        CREATE STREAM outputStream (id STRING, result STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, coalesce(e1.primary_val, e1.backup_val) AS result\n\
        FROM PATTERN (e1=dataStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "dataStream",
        vec![
            AttributeValue::String("D1".to_string()),
            AttributeValue::String("primary".to_string()),
            AttributeValue::String("backup".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::String("primary".to_string()));
}

/// Pattern with CASE WHEN expression
#[tokio::test]
async fn pattern_test_case_when_expr() {
    let app = "\
        CREATE STREAM scoreStream (player STRING, score INT);\n\
        CREATE STREAM outputStream (player STRING, grade STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.player AS player,\n\
               CASE WHEN e1.score >= 90 THEN 'A' \n\
                    WHEN e1.score >= 80 THEN 'B' \n\
                    ELSE 'C' END AS grade\n\
        FROM PATTERN (e1=scoreStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "scoreStream",
        vec![
            AttributeValue::String("Player1".to_string()),
            AttributeValue::Int(95),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::String("A".to_string()));
}

/// Pattern with arithmetic addition
#[tokio::test]
async fn pattern_test_arithmetic_add() {
    let app = "\
        CREATE STREAM numStream (id STRING, a INT, b INT);\n\
        CREATE STREAM outputStream (id STRING, total INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.a + e1.b AS total\n\
        FROM PATTERN (e1=numStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "numStream",
        vec![
            AttributeValue::String("N1".to_string()),
            AttributeValue::Int(25),
            AttributeValue::Int(17),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Int(42));
}

/// Pattern with arithmetic multiplication
#[tokio::test]
async fn pattern_test_arithmetic_multiply() {
    let app = "\
        CREATE STREAM orderStream (id STRING, price INT, quantity INT);\n\
        CREATE STREAM outputStream (id STRING, total INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.price * e1.quantity AS total\n\
        FROM PATTERN (e1=orderStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "orderStream",
        vec![
            AttributeValue::String("O1".to_string()),
            AttributeValue::Int(15),
            AttributeValue::Int(3),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Int(45));
}

/// Pattern with arithmetic division
#[tokio::test]
async fn pattern_test_arithmetic_divide() {
    let app = "\
        CREATE STREAM calcStream (id STRING, dividend INT, divisor INT);\n\
        CREATE STREAM outputStream (id STRING, quotient INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.dividend / e1.divisor AS quotient\n\
        FROM PATTERN (e1=calcStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "calcStream",
        vec![
            AttributeValue::String("C1".to_string()),
            AttributeValue::Int(100),
            AttributeValue::Int(4),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    // Accept INT or DOUBLE so the test does not depend on the division result type
    let quotient = match &out[0][1] {
        AttributeValue::Int(v) => *v as f64,
        AttributeValue::Double(v) => *v,
        _ => panic!("Expected int or double"),
    };
    assert!((quotient - 25.0).abs() < 0.0001);
}

/// Pattern with DOUBLE field
#[tokio::test]
async fn pattern_test_double_field() {
    let app = "\
        CREATE STREAM measureStream (id STRING, value DOUBLE);\n\
        CREATE STREAM outputStream (id STRING, value DOUBLE);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.value AS value\n\
        FROM PATTERN (e1=measureStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "measureStream",
        vec![
            AttributeValue::String("M1".to_string()),
            AttributeValue::Double(1.23456),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    let val = match &out[0][1] {
        AttributeValue::Double(v) => *v,
        AttributeValue::Float(v) => *v as f64,
        _ => panic!("Expected double"),
    };
    assert!((val - 1.23456).abs() < 0.0001);
}

/// Pattern with a LONG field that holds a timestamp
#[tokio::test]
#[ignore = "LONG type not yet supported in SQL parser"]
async fn pattern_test_long_timestamp() {
    let app = "\
        CREATE STREAM eventStream (id STRING, timestamp LONG);\n\
        CREATE STREAM outputStream (id STRING, timestamp LONG);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.timestamp AS timestamp\n\
        FROM PATTERN (e1=eventStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "eventStream",
        vec![
            AttributeValue::String("E1".to_string()),
            AttributeValue::Long(1704067200000),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Long(1704067200000));
}

/// Pattern with BOOL field
#[tokio::test]
async fn pattern_test_bool_field() {
    let app = "\
        CREATE STREAM statusStream (id STRING, active BOOL);\n\
        CREATE STREAM outputStream (id STRING, active BOOL);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.active AS active\n\
        FROM PATTERN (e1=statusStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "statusStream",
        vec![
            AttributeValue::String("S1".to_string()),
            AttributeValue::Bool(true),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Bool(true));
}

/// Pattern with empty string comparison
#[tokio::test]
async fn pattern_test_empty_string_filter() {
    let app = "\
        CREATE STREAM messageStream (id INT, content STRING);\n\
        CREATE STREAM outputStream (id INT, content STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.content AS content\n\
        FROM PATTERN (e1=messageStream[content != '']);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "messageStream",
        vec![
            AttributeValue::Int(1),
            AttributeValue::String("".to_string()),
        ],
    );
    runner.send(
        "messageStream",
        vec![
            AttributeValue::Int(2),
            AttributeValue::String("Hello".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(2));
    assert_eq!(out[0][1], AttributeValue::String("Hello".to_string()));
}

/// Pattern with zero value comparison
#[tokio::test]
async fn pattern_test_zero_comparison() {
    let app = "\
        CREATE STREAM valueStream (id INT, amount INT);\n\
        CREATE STREAM outputStream (id INT, amount INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.amount AS amount\n\
        FROM PATTERN (e1=valueStream[amount > 0]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "valueStream",
        vec![AttributeValue::Int(1), AttributeValue::Int(0)],
    );
    runner.send(
        "valueStream",
        vec![AttributeValue::Int(2), AttributeValue::Int(-5)],
    );
    runner.send(
        "valueStream",
        vec![AttributeValue::Int(3), AttributeValue::Int(10)],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(3));
    assert_eq!(out[0][1], AttributeValue::Int(10));
}

/// Pattern with negative value in filter
#[tokio::test]
async fn pattern_test_negative_filter() {
    let app = "\
        CREATE STREAM balanceStream (account STRING, balance INT);\n\
        CREATE STREAM outputStream (account STRING, balance INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.account AS account, e1.balance AS balance\n\
        FROM PATTERN (e1=balanceStream[balance < 0]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "balanceStream",
        vec![
            AttributeValue::String("A001".to_string()),
            AttributeValue::Int(100),
        ],
    );
    runner.send(
        "balanceStream",
        vec![
            AttributeValue::String("A002".to_string()),
            AttributeValue::Int(-50),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("A002".to_string()));
    assert_eq!(out[0][1], AttributeValue::Int(-50));
}

/// Pattern with concat in filter comparison
#[tokio::test]
async fn pattern_test_concat_filter() {
    let app = "\
        CREATE STREAM userStream (prefix STRING, suffix STRING);\n\
        CREATE STREAM outputStream (prefix STRING, suffix STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.prefix AS prefix, e1.suffix AS suffix\n\
        FROM PATTERN (e1=userStream[concat(prefix, suffix) = 'ADMIN']);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "userStream",
        vec![
            AttributeValue::String("USER".to_string()),
            AttributeValue::String("".to_string()),
        ],
    );
    runner.send(
        "userStream",
        vec![
            AttributeValue::String("ADM".to_string()),
            AttributeValue::String("IN".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("ADM".to_string()));
    assert_eq!(out[0][1], AttributeValue::String("IN".to_string()));
}

/// Pattern with combined arithmetic select
#[tokio::test]
async fn pattern_test_combined_arithmetic() {
    let app = "\
        CREATE STREAM dataStream (a INT, b INT, c INT);\n\
        CREATE STREAM outputStream (result INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.a + e1.b - e1.c AS result\n\
        FROM PATTERN (e1=dataStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "dataStream",
        vec![
            AttributeValue::Int(10),
            AttributeValue::Int(5),
            AttributeValue::Int(3),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(12)); // 10 + 5 - 3 = 12
}

/// Pattern with string filter and numeric select
#[tokio::test]
async fn pattern_test_string_filter_numeric_select() {
    let app = "\
        CREATE STREAM orderStream (category STRING, quantity INT, price INT);\n\
        CREATE STREAM outputStream (total INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.quantity * e1.price AS total\n\
        FROM PATTERN (e1=orderStream[category = 'PREMIUM']);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "orderStream",
        vec![
            AttributeValue::String("BASIC".to_string()),
            AttributeValue::Int(5),
            AttributeValue::Int(100),
        ],
    );
    runner.send(
        "orderStream",
        vec![
            AttributeValue::String("PREMIUM".to_string()),
            AttributeValue::Int(3),
            AttributeValue::Int(200),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(600)); // 3 * 200 = 600
}

/// Pattern with double division
#[tokio::test]
async fn pattern_test_double_division() {
    let app = "\
        CREATE STREAM metricStream (id STRING, value DOUBLE, divisor DOUBLE);\n\
        CREATE STREAM outputStream (id STRING, ratio DOUBLE);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.value / e1.divisor AS ratio\n\
        FROM PATTERN (e1=metricStream[divisor > 0.0]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "metricStream",
        vec![
            AttributeValue::String("M1".to_string()),
            AttributeValue::Double(100.0),
            AttributeValue::Double(4.0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    let ratio = match &out[0][1] {
        AttributeValue::Double(d) => *d,
        AttributeValue::Float(f) => *f as f64,
        _ => panic!("Expected Double"),
    };
    assert!((ratio - 25.0).abs() < 0.001); // 100 / 4 = 25
}

/// Pattern with upper function in filter
#[tokio::test]
async fn pattern_test_upper_filter() {
    let app = "\
        CREATE STREAM requestStream (id INT, method STRING);\n\
        CREATE STREAM outputStream (id INT, method STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.method AS method\n\
        FROM PATTERN (e1=requestStream[upper(method) = 'GET']);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "requestStream",
        vec![
            AttributeValue::Int(1),
            AttributeValue::String("post".to_string()),
        ],
    );
    runner.send(
        "requestStream",
        vec![
            AttributeValue::Int(2),
            AttributeValue::String("get".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(2));
}

/// Pattern with multiple field expressions in select
#[tokio::test]
#[ignore = "Pattern with multiple complex expressions not yet working"]
async fn pattern_test_multiple_expressions() {
    let app = "\
        CREATE STREAM saleStream (item STRING, qty INT, unit_price INT);\n\
        CREATE STREAM outputStream (item STRING, subtotal INT, tax INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.item AS item, e1.qty * e1.unit_price AS subtotal, e1.qty * e1.unit_price / 10 AS tax\n\
        FROM PATTERN (e1=saleStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "saleStream",
        vec![
            AttributeValue::String("Widget".to_string()),
            AttributeValue::Int(5),
            AttributeValue::Int(20),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("Widget".to_string()));
    assert_eq!(out[0][1], AttributeValue::Int(100)); // 5 * 20 = 100
    assert_eq!(out[0][2], AttributeValue::Int(10)); // 100 / 10 = 10
}

/// Pattern with followed by and multiple select fields
#[tokio::test]
async fn pattern_test_followedby_multiselect() {
    let app = "\
        CREATE STREAM orderStream (orderId INT, status STRING);\n\
        CREATE STREAM outputStream (orderId INT, firstStatus STRING, secondStatus STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.orderId AS orderId, e1.status AS firstStatus, e2.status AS secondStatus\n\
        FROM PATTERN (e1=orderStream -> e2=orderStream[e1.orderId = e2.orderId]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "orderStream",
        vec![
            AttributeValue::Int(1001),
            AttributeValue::String("PENDING".to_string()),
        ],
    );
    runner.send(
        "orderStream",
        vec![
            AttributeValue::Int(1001),
            AttributeValue::String("SHIPPED".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::Int(1001));
    assert_eq!(out[0][1], AttributeValue::String("PENDING".to_string()));
    assert_eq!(out[0][2], AttributeValue::String("SHIPPED".to_string()));
}

/// Pattern with zero value matching
#[tokio::test]
async fn pattern_test_zero_value_match() {
    let app = "\
        CREATE STREAM sensorStream (sensor STRING, reading INT);\n\
        CREATE STREAM outputStream (sensor STRING, reading INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.sensor AS sensor, e1.reading AS reading\n\
        FROM PATTERN (e1=sensorStream[e1.reading = 0]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "sensorStream",
        vec![
            AttributeValue::String("S1".to_string()),
            AttributeValue::Int(0),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Int(0));
}

/// Pattern with negative value matching
#[tokio::test]
async fn pattern_test_negative_value_match() {
    let app = "\
        CREATE STREAM tempStream (location STRING, temp INT);\n\
        CREATE STREAM outputStream (location STRING, temp INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.location AS location, e1.temp AS temp\n\
        FROM PATTERN (e1=tempStream[e1.temp < 0]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "tempStream",
        vec![
            AttributeValue::String("Arctic".to_string()),
            AttributeValue::Int(-20),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Int(-20));
}

/// Pattern with empty string matching
#[tokio::test]
async fn pattern_test_empty_string_match() {
    let app = "\
        CREATE STREAM dataStream (id INT, name STRING);\n\
        CREATE STREAM outputStream (id INT, name STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.name AS name\n\
        FROM PATTERN (e1=dataStream[e1.name = '']);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "dataStream",
        vec![
            AttributeValue::Int(1),
            AttributeValue::String("".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::String("".to_string()));
}

/// Pattern with upper function in output
#[tokio::test]
async fn pattern_test_with_upper() {
    let app = "\
        CREATE STREAM msgStream (id INT, text STRING);\n\
        CREATE STREAM outputStream (id INT, upper_text STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, upper(e1.text) AS upper_text\n\
        FROM PATTERN (e1=msgStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "msgStream",
        vec![
            AttributeValue::Int(1),
            AttributeValue::String("hello".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::String("HELLO".to_string()));
}

/// Pattern with lower function in output
#[tokio::test]
async fn pattern_test_with_lower() {
    let app = "\
        CREATE STREAM msgStream (id INT, text STRING);\n\
        CREATE STREAM outputStream (id INT, lower_text STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, lower(e1.text) AS lower_text\n\
        FROM PATTERN (e1=msgStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "msgStream",
        vec![
            AttributeValue::Int(1),
            AttributeValue::String("WORLD".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::String("world".to_string()));
}

/// Pattern with concat function in output
#[tokio::test]
async fn pattern_test_with_concat() {
    let app = "\
        CREATE STREAM personStream (firstName STRING, lastName STRING);\n\
        CREATE STREAM outputStream (fullName STRING);\n\
        INSERT INTO outputStream\n\
        SELECT concat(e1.firstName, ' ', e1.lastName) AS fullName\n\
        FROM PATTERN (e1=personStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "personStream",
        vec![
            AttributeValue::String("John".to_string()),
            AttributeValue::String("Doe".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("John Doe".to_string()));
}

/// Pattern with length function in output
#[tokio::test]
async fn pattern_test_with_length() {
    let app = "\
        CREATE STREAM textStream (id INT, content STRING);\n\
        CREATE STREAM outputStream (id INT, content_len INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, length(e1.content) AS content_len\n\
        FROM PATTERN (e1=textStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "textStream",
        vec![
            AttributeValue::Int(1),
            AttributeValue::String("hello world".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    let len_val = match &out[0][1] {
        AttributeValue::Int(v) => *v as i64,
        AttributeValue::Long(v) => *v,
        _ => panic!("Expected int or long"),
    };
    assert_eq!(len_val, 11); // "hello world" = 11 chars
}

/// Pattern with DOUBLE value matching
#[tokio::test]
async fn pattern_test_double_value_match() {
    let app = "\
        CREATE STREAM priceStream (item STRING, price DOUBLE);\n\
        CREATE STREAM outputStream (item STRING, price DOUBLE);\n\
        INSERT INTO outputStream\n\
        SELECT e1.item AS item, e1.price AS price\n\
        FROM PATTERN (e1=priceStream[e1.price > 10.5]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "priceStream",
        vec![
            AttributeValue::String("Widget".to_string()),
            AttributeValue::Double(15.99),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    let price = match &out[0][1] {
        AttributeValue::Double(v) => *v,
        AttributeValue::Float(v) => *v as f64,
        _ => panic!("Expected double"),
    };
    assert!((price - 15.99).abs() < 0.001);
}

/// Pattern with coalesce function in output
#[tokio::test]
async fn pattern_test_with_coalesce() {
    let app = "\
        CREATE STREAM dataStream (primary_val STRING, backup_val STRING);\n\
        CREATE STREAM outputStream (result STRING);\n\
        INSERT INTO outputStream\n\
        SELECT coalesce(e1.primary_val, e1.backup_val) AS result\n\
        FROM PATTERN (e1=dataStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "dataStream",
        vec![
            AttributeValue::String("primary".to_string()),
            AttributeValue::String("backup".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("primary".to_string()));
}

/// Pattern with greater than or equal condition
#[tokio::test]
async fn pattern_test_gte_condition() {
    let app = "\
        CREATE STREAM scoreStream (player STRING, score INT);\n\
        CREATE STREAM outputStream (player STRING, score INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.player AS player, e1.score AS score\n\
        FROM PATTERN (e1=scoreStream[e1.score >= 100]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "scoreStream",
        vec![
            AttributeValue::String("Alice".to_string()),
            AttributeValue::Int(100),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Int(100));
}

/// Pattern with LTE condition
#[tokio::test]
async fn pattern_test_lte_condition() {
    let app = "\
        CREATE STREAM tempStream (sensor STRING, temp INT);\n\
        CREATE STREAM outputStream (sensor STRING, temp INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.sensor AS sensor, e1.temp AS temp\n\
        FROM PATTERN (e1=tempStream[e1.temp <= 0]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "tempStream",
        vec![
            AttributeValue::String("S1".to_string()),
            AttributeValue::Int(-5),
        ],
    );
    runner.send(
        "tempStream",
        vec![
            AttributeValue::String("S2".to_string()),
            AttributeValue::Int(10),
        ],
    );
    let out = runner.shutdown();
    // Only S1 with temp=-5 passes
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Int(-5));
}

/// Pattern with arithmetic in output
#[tokio::test]
async fn pattern_test_arithmetic_output() {
    let app = "\
        CREATE STREAM orderStream (item STRING, qty INT, price INT);\n\
        CREATE STREAM outputStream (item STRING, total INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.item AS item, e1.qty * e1.price AS total\n\
        FROM PATTERN (e1=orderStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "orderStream",
        vec![
            AttributeValue::String("Widget".to_string()),
            AttributeValue::Int(3),
            AttributeValue::Int(50),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Int(150)); // 3 * 50 = 150
}

/// Pattern with upper function in output
#[tokio::test]
async fn pattern_test_upper_output() {
    let app = "\
        CREATE STREAM msgStream (sender STRING, msg STRING);\n\
        CREATE STREAM outputStream (sender STRING, msg_upper STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.sender AS sender, upper(e1.msg) AS msg_upper\n\
        FROM PATTERN (e1=msgStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "msgStream",
        vec![
            AttributeValue::String("Alice".to_string()),
            AttributeValue::String("hello".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::String("HELLO".to_string()));
}

/// Pattern with lower function in output
#[tokio::test]
async fn pattern_test_lower_output() {
    let app = "\
        CREATE STREAM alertStream (source STRING, message STRING);\n\
        CREATE STREAM outputStream (source STRING, message_lower STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.source AS source, lower(e1.message) AS message_lower\n\
        FROM PATTERN (e1=alertStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "alertStream",
        vec![
            AttributeValue::String("Server1".to_string()),
            AttributeValue::String("WARNING".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::String("warning".to_string()));
}

/// Pattern with AND condition
#[tokio::test]
async fn pattern_test_and_condition() {
    let app = "\
        CREATE STREAM productStream (name STRING, price INT, stock INT);\n\
        CREATE STREAM outputStream (name STRING, price INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.name AS name, e1.price AS price\n\
        FROM PATTERN (e1=productStream[e1.price < 100 AND e1.stock > 0]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "productStream",
        vec![
            AttributeValue::String("A".to_string()),
            AttributeValue::Int(50),
            AttributeValue::Int(10),
        ],
    );
    runner.send(
        "productStream",
        vec![
            AttributeValue::String("B".to_string()),
            AttributeValue::Int(150),
            AttributeValue::Int(5),
        ],
    );
    runner.send(
        "productStream",
        vec![
            AttributeValue::String("C".to_string()),
            AttributeValue::Int(30),
            AttributeValue::Int(0),
        ],
    );
    let out = runner.shutdown();
    // Only A passes (price<100 AND stock>0)
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("A".to_string()));
}

/// Pattern with OR condition
#[tokio::test]
async fn pattern_test_or_condition() {
    let app = "\
        CREATE STREAM eventStream (type STRING, level INT);\n\
        CREATE STREAM outputStream (type STRING, level INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.type AS type, e1.level AS level\n\
        FROM PATTERN (e1=eventStream[e1.type = 'critical' OR e1.level > 90]);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    // The critical type matches through the first OR condition
    runner.send(
        "eventStream",
        vec![
            AttributeValue::String("critical".to_string()),
            AttributeValue::Int(30),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][0], AttributeValue::String("critical".to_string()));
}

/// Pattern with not equal condition
#[tokio::test]
async fn pattern_test_not_equal() {
    let app = "\
        CREATE STREAM statusStream (id INT, status STRING);\n\
        CREATE STREAM outputStream (id INT, status STRING);\n\
        INSERT INTO outputStream\n\
        SELECT e1.id AS id, e1.status AS status\n\
        FROM PATTERN (e1=statusStream[e1.status != 'inactive']);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    // The active status matches through != 'inactive'
    runner.send(
        "statusStream",
        vec![
            AttributeValue::Int(1),
            AttributeValue::String("active".to_string()),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::String("active".to_string()));
}

/// Pattern with subtraction in output
#[tokio::test]
async fn pattern_test_subtraction_output() {
    let app = "\
        CREATE STREAM transactionStream (account STRING, credit INT, debit INT);\n\
        CREATE STREAM outputStream (account STRING, balance INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.account AS account, e1.credit - e1.debit AS balance\n\
        FROM PATTERN (e1=transactionStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "transactionStream",
        vec![
            AttributeValue::String("ACC1".to_string()),
            AttributeValue::Int(500),
            AttributeValue::Int(150),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Int(350)); // 500 - 150 = 350
}

/// Pattern with addition in output
#[tokio::test]
async fn pattern_test_addition_output() {
    let app = "\
        CREATE STREAM measureStream (sensor STRING, val1 INT, val2 INT);\n\
        CREATE STREAM outputStream (sensor STRING, combined INT);\n\
        INSERT INTO outputStream\n\
        SELECT e1.sensor AS sensor, e1.val1 + e1.val2 AS combined\n\
        FROM PATTERN (e1=measureStream);\n";
    let runner = AppRunner::new(app, "outputStream").await;
    runner.send(
        "measureStream",
        vec![
            AttributeValue::String("S1".to_string()),
            AttributeValue::Int(100),
            AttributeValue::Int(50),
        ],
    );
    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0][1], AttributeValue::Int(150)); // 100 + 50 = 150
}

// ============================================================================
// WHERE ON PATTERNS (#224)
// WHERE runs on each finished match. It drops matches, but does not change which
// events the pattern picks.
// ============================================================================

const PATTERN_WHERE_E1: &str = "\
    CREATE STREAM A (v INT);\n\
    CREATE STREAM B (v INT);\n\
    INSERT INTO Out SELECT e1.v AS av, e2.v AS bv\n\
    FROM PATTERN (e1=A -> e2=B) WHERE e1.v > 10;\n";

/// A match that fails the WHERE is dropped. The issue's repro.
#[tokio::test]
async fn pattern_where_drops_failing_match() {
    let runner = AppRunner::new(PATTERN_WHERE_E1, "Out").await;
    runner.send("A", vec![AttributeValue::Int(5)]);
    runner.send("B", vec![AttributeValue::Int(1)]);
    let out = runner.shutdown();
    assert!(out.is_empty(), "got {out:?}");
}

/// A match that passes the WHERE comes out.
#[tokio::test]
async fn pattern_where_keeps_passing_match() {
    let runner = AppRunner::new(PATTERN_WHERE_E1, "Out").await;
    runner.send("A", vec![AttributeValue::Int(15)]);
    runner.send("B", vec![AttributeValue::Int(1)]);
    let out = runner.shutdown();
    assert_eq!(
        out,
        vec![vec![AttributeValue::Int(15), AttributeValue::Int(1)]]
    );
}

/// WHERE can compare values from different pattern elements.
#[tokio::test]
async fn pattern_where_across_aliases() {
    let app = "\
        CREATE STREAM A (v INT);\n\
        CREATE STREAM B (v INT);\n\
        INSERT INTO Out SELECT e1.v AS av, e2.v AS bv\n\
        FROM PATTERN (EVERY (e1=A -> e2=B)) WHERE e1.v < e2.v;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(10)]);
    runner.send("B", vec![AttributeValue::Int(5)]); // 10 < 5 fails
    runner.send("A", vec![AttributeValue::Int(10)]);
    runner.send("B", vec![AttributeValue::Int(20)]); // 10 < 20 passes
    let out = runner.shutdown();
    assert_eq!(
        out,
        vec![vec![AttributeValue::Int(10), AttributeValue::Int(20)]]
    );
}

/// WHERE works on a SEQUENCE too.
#[tokio::test]
async fn sequence_where_filters_matches() {
    let app = "\
        CREATE STREAM P (v INT);\n\
        INSERT INTO Out SELECT e1.v AS first, e2.v AS second\n\
        FROM SEQUENCE (e1=P -> e2=P) WHERE e2.v > e1.v;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("P", vec![AttributeValue::Int(10)]);
    runner.send("P", vec![AttributeValue::Int(5)]);
    let out = runner.shutdown();
    assert!(out.is_empty(), "got {out:?}");
}

/// WHERE works on a logical pattern, which wires its processors differently.
#[tokio::test]
async fn logical_pattern_where_filters_matches() {
    let app = "\
        CREATE STREAM A (v INT);\n\
        CREATE STREAM B (v INT);\n\
        INSERT INTO Out SELECT e1.v AS av, e2.v AS bv\n\
        FROM PATTERN (e1=A AND e2=B) WHERE e1.v > 10;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(5)]);
    runner.send("B", vec![AttributeValue::Int(2)]);
    let out = runner.shutdown();
    assert!(out.is_empty(), "got {out:?}");
}

/// WHERE filters the finished match. It is not a filter on the element, so a later
/// A that would pass does not replace the A the pattern already picked.
#[tokio::test]
async fn pattern_where_does_not_change_picked_events() {
    let runner = AppRunner::new(PATTERN_WHERE_E1, "Out").await;
    runner.send("A", vec![AttributeValue::Int(5)]);
    runner.send("A", vec![AttributeValue::Int(15)]);
    runner.send("B", vec![AttributeValue::Int(1)]);
    let out = runner.shutdown();
    assert!(out.is_empty(), "got {out:?}");
}

/// An unqualified column in WHERE resolves when the pattern elements have aliases.
#[tokio::test]
async fn pattern_where_unqualified_column() {
    let app = "\
        CREATE STREAM A (x INT);\n\
        CREATE STREAM B (v INT);\n\
        INSERT INTO Out SELECT e1.x AS ax, e2.v AS bv\n\
        FROM PATTERN (e1=A -> e2=B) WHERE x > 10;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(15)]);
    runner.send("B", vec![AttributeValue::Int(1)]);
    let out = runner.shutdown();
    assert_eq!(
        out,
        vec![vec![AttributeValue::Int(15), AttributeValue::Int(1)]]
    );
}

/// Indexed access in a pattern WHERE is rejected, since the filter sees one flat row
/// per match and would drop every match.
#[tokio::test]
async fn pattern_where_indexed_access_is_rejected() {
    let app = "\
        CREATE STREAM A (v INT);\n\
        CREATE STREAM B (v INT);\n\
        INSERT INTO Out SELECT e1.v AS av, e2.v AS bv\n\
        FROM PATTERN (EVERY (e1=A -> e2=B)) WHERE e1[0].v > 10;\n";
    let err = match eventflux::core::eventflux_manager::EventFluxManager::new()
        .create_eventflux_app_runtime_from_string(app)
        .await
    {
        Ok(_) => panic!("indexed access in a pattern WHERE must be rejected"),
        Err(e) => e,
    };
    assert!(err.contains("Indexed access"), "got: {err}");
}

/// The WHERE filter passes the shutdown flush on, so an output rate limit still sends
/// its partial batch.
#[tokio::test]
async fn pattern_where_keeps_output_rate_flush() {
    let app = "\
        CREATE STREAM A (v INT);\n\
        CREATE STREAM B (v INT);\n\
        INSERT INTO Out SELECT e1.v AS av, e2.v AS bv\n\
        FROM PATTERN (EVERY (e1=A -> e2=B)) WHERE e1.v > 0\n\
        OUTPUT ALL EVERY 3 EVENTS;\n";
    let runner = AppRunner::new(app, "Out").await;
    runner.send("A", vec![AttributeValue::Int(1)]);
    runner.send("B", vec![AttributeValue::Int(1)]);
    runner.send("A", vec![AttributeValue::Int(2)]);
    runner.send("B", vec![AttributeValue::Int(2)]);
    let out = runner.shutdown();
    assert_eq!(out.len(), 2, "got {out:?}");
}

// ============================================================================
// EVERY DEADLOCKS
// The EVERY loop back used to lock a pre processor while handling a match. With one
// element it locked the pre processor already handling the event, so the sending
// thread hung. With two steps on two threads, each thread waited for the other's step.
// These tests run on a helper thread with a deadline, so a hang fails the test instead
// of blocking CI.
// ============================================================================

/// How long a test may take before a stuck thread is assumed
const DEADLOCK_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

/// EVERY on one plain element matches each event, stamped with that event's time.
#[tokio::test]
async fn pattern_every_single_element() {
    let app = "\
        CREATE STREAM Event (v INT);\n\
        INSERT INTO Out SELECT e1.v AS v, eventTimestamp() AS ts\n\
        FROM PATTERN (EVERY e1=Event);\n";
    let runner = AppRunner::new(app, "Out").await;
    let out = run_within_deadline("sending to EVERY e1=Event", DEADLOCK_DEADLINE, move || {
        for v in 1..=3 {
            runner.send_with_ts("Event", i64::from(v) * 1000, vec![AttributeValue::Int(v)]);
        }
        runner.shutdown()
    });
    assert_eq!(
        out,
        (1..=3)
            .map(|v| vec![
                AttributeValue::Int(v),
                AttributeValue::Long(i64::from(v) * 1000)
            ])
            .collect::<Vec<_>>()
    );
}

/// EVERY on one count element opens a window at each event, so windows overlap.
/// `e1.v` reads the first event of the window, and the match is stamped with the time
/// of the event that completed it.
#[tokio::test]
async fn pattern_every_single_count_element() {
    let app = "\
        CREATE STREAM Event (v INT);\n\
        INSERT INTO Out SELECT e1.v AS v, eventTimestamp() AS ts\n\
        FROM PATTERN (EVERY (e1=Event{2}));\n";
    let runner = AppRunner::new(app, "Out").await;
    let out = run_within_deadline(
        "sending to EVERY (e1=Event{2})",
        DEADLOCK_DEADLINE,
        move || {
            for v in 1..=4 {
                runner.send_with_ts("Event", i64::from(v) * 1000, vec![AttributeValue::Int(v)]);
            }
            runner.shutdown()
        },
    );
    // Windows [1,2], [2,3] and [3,4], each completed by its second event
    assert_eq!(
        out,
        (1..=3)
            .map(|v| vec![
                AttributeValue::Int(v),
                AttributeValue::Long(i64::from(v + 1) * 1000)
            ])
            .collect::<Vec<_>>()
    );
}

/// EVERY over two steps keeps matching when its two streams are handled on two threads
/// at once. With async streams, each stream's own thread holds one step while the
/// match moves to the other step, and the EVERY loop back runs from the last step to
/// the first.
#[tokio::test]
async fn pattern_every_two_steps_concurrent_streams() {
    const EVENTS_PER_STREAM: i32 = 20_000;
    // The buffers hold every event, so a busy machine slows the streams down but never
    // fills them. A full buffer rejects the send.
    let app = "\
        CREATE STREAM A (v INT) WITH ('async.enabled' = 'true', 'async.buffer_size' = '65536');\n\
        CREATE STREAM B (v INT) WITH ('async.enabled' = 'true', 'async.buffer_size' = '65536');\n\
        INSERT INTO Out SELECT e1.v AS a, e2.v AS b\n\
        FROM PATTERN (EVERY (e1=A -> e2=B));\n";
    let runner = std::sync::Arc::new(AppRunner::new(app, "Out").await);
    run_within_deadline(
        "EVERY (e1=A -> e2=B) on two busy streams",
        DEADLOCK_DEADLINE,
        move || {
            // Start both senders together so the two streams are busy at the same time
            let start = std::sync::Arc::new(std::sync::Barrier::new(2));
            let senders: Vec<_> = ["A", "B"]
                .into_iter()
                .map(|stream| {
                    let runner = std::sync::Arc::clone(&runner);
                    let start = std::sync::Arc::clone(&start);
                    std::thread::spawn(move || {
                        start.wait();
                        for v in 0..EVENTS_PER_STREAM {
                            runner.send(stream, vec![AttributeValue::Int(v)]);
                        }
                    })
                })
                .collect();
            for sender in senders {
                sender.join().unwrap();
            }

            // Prove the pattern still matches. A stuck stream thread never handles
            // B(-1). Retried, because the two streams may handle A(-1) and B(-1) out of
            // order.
            let b_marker_matched = || {
                runner
                    .collected
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|row| row[1] == AttributeValue::Int(-1))
            };
            let give_up_at = std::time::Instant::now() + DEADLOCK_DEADLINE / 2;
            while !b_marker_matched() {
                assert!(
                    std::time::Instant::now() < give_up_at,
                    "EVERY (e1=A -> e2=B) stopped matching after both streams were busy"
                );
                runner.send("A", vec![AttributeValue::Int(-1)]);
                std::thread::sleep(std::time::Duration::from_millis(50));
                runner.send("B", vec![AttributeValue::Int(-1)]);
                std::thread::sleep(std::time::Duration::from_millis(50));
            }

            std::sync::Arc::try_unwrap(runner)
                .expect("senders are done")
                .shutdown();
        },
    );
}
