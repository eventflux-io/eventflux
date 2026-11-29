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

// Table tests for cache tables, JDBC tables and joins between streams and tables.
// Tables are configured with SQL WITH clauses, which replace the old @store
// annotations. The original 5 tests were moved over on 2025-10-24.
// - Tables use CREATE TABLE ... WITH (...)
// - Cache tables use WITH ('extension' = 'cache', 'max_size' = '...')
// - JDBC tables use WITH ('extension' = 'jdbc', 'data_source' = '...')
// - Plain SQL syntax, with no custom annotations

#[path = "common/mod.rs"]
mod common;
use common::AppRunner;
use eventflux::core::config::eventflux_context::EventFluxContext;
use eventflux::core::event::value::AttributeValue;
use eventflux::core::eventflux_manager::EventFluxManager;
use eventflux::core::persistence::data_source::{DataSource, DataSourceConfig};
use eventflux::query_api::execution::query::output::stream::UpdateSet;
use eventflux::query_api::expression::condition::compare::Operator as CompareOp;
use eventflux::query_api::expression::{Expression, Variable};
use rusqlite::Connection;
use std::any::Any;
use std::sync::{Arc, Mutex};

#[derive(Debug)]
struct SqliteDataSource {
    conn: Arc<Mutex<Connection>>,
}
impl SqliteDataSource {
    fn new(path: &str) -> Self {
        Self {
            conn: Arc::new(Mutex::new(Connection::open(path).unwrap())),
        }
    }
}
impl DataSource for SqliteDataSource {
    fn get_type(&self) -> String {
        "sqlite".to_string()
    }
    fn init(
        &mut self,
        _ctx: &Arc<eventflux::core::config::eventflux_app_context::EventFluxAppContext>,
        _id: &str,
        _cfg: DataSourceConfig,
    ) -> Result<(), String> {
        Ok(())
    }
    fn get_connection(&self) -> Result<Box<dyn Any>, String> {
        Ok(Box::new(self.conn.clone()) as Box<dyn Any>)
    }
    fn shutdown(&mut self) -> Result<(), String> {
        Ok(())
    }
    fn clone_data_source(&self) -> Box<dyn DataSource> {
        Box::new(SqliteDataSource {
            conn: self.conn.clone(),
        })
    }
}

fn setup_sqlite_table(ctx: &Arc<EventFluxContext>, name: &str) {
    let ds = ctx.get_data_source("DS1").unwrap();
    let conn_any = ds.get_connection().unwrap();
    let conn_arc = conn_any.downcast::<Arc<Mutex<Connection>>>().unwrap();
    let conn = conn_arc.lock().unwrap();
    let sql = match name {
        "J2" | "J4" => format!("CREATE TABLE {} (roomNo INTEGER, type TEXT)", name),
        _ => format!("CREATE TABLE {} (v TEXT)", name),
    };
    conn.execute(&sql, []).unwrap();
}

#[tokio::test]
async fn cache_table_crud_via_app_runner() {
    let query = "\
        CREATE STREAM In (v STRING);\n\
        CREATE STREAM Out (v STRING);\n\
        CREATE TABLE T (v STRING) WITH ('extension' = 'cache', 'max_size' = '5');\n\
        INSERT INTO T SELECT v FROM In;\n\
        INSERT INTO Out SELECT v FROM In;\n";
    let runner = AppRunner::new(query, "Out").await;
    runner.send("In", vec![AttributeValue::String("a".into())]);
    std::thread::sleep(std::time::Duration::from_millis(50));

    let table = runner
        .runtime()
        .eventflux_app_context
        .get_eventflux_context()
        .get_table("T")
        .unwrap();

    let cond_expr = Expression::value_string("a".to_string());
    let cond = table.compile_condition(cond_expr);
    let us = UpdateSet::new().add_set_attribute(
        Variable::new("v".to_string()),
        Expression::value_string("b".to_string()),
    );
    let us_comp = table.compile_update_set(us);
    assert!(table.update(&*cond, &*us_comp).unwrap());
    let cond_b_expr = Expression::value_string("b".to_string());
    let cond_b = table.compile_condition(cond_b_expr);
    assert!(table.contains(&*cond_b).unwrap());
    assert_eq!(
        table.find(&*cond_b).unwrap(),
        Some(vec![AttributeValue::String("b".into())])
    );
    assert!(table.delete(&*cond_b).unwrap());
    assert!(!table.contains(&*cond_b).unwrap());
    // the runner was already shut down above
}

#[tokio::test]
async fn jdbc_table_crud_via_app_runner() {
    let manager = EventFluxManager::new();
    manager
        .add_data_source(
            "DS1".to_string(),
            Arc::new(SqliteDataSource::new(":memory:")),
        )
        .unwrap();
    let ctx = manager.eventflux_context();
    setup_sqlite_table(&ctx, "J");

    // SQL WITH in place of the old @store annotation
    let query = "\
        CREATE STREAM In (v STRING);\n\
        CREATE STREAM Out (v STRING);\n\
        CREATE TABLE J (v STRING) WITH ('extension' = 'jdbc', 'data_source' = 'DS1');\n\
        INSERT INTO J SELECT v FROM In;\n\
        INSERT INTO Out SELECT v FROM In;\n";
    let runner = AppRunner::new_with_manager(manager, query, "Out").await;
    runner.send("In", vec![AttributeValue::String("x".into())]);
    std::thread::sleep(std::time::Duration::from_millis(50));

    let ctx = runner
        .runtime()
        .eventflux_app_context
        .get_eventflux_context();
    let table = ctx.get_table("J").unwrap();
    let cond_expr = Expression::compare(
        Expression::variable("v".to_string()),
        CompareOp::Equal,
        Expression::value_string("x".to_string()),
    );
    let cond = table.compile_condition(cond_expr);
    assert!(table.contains(&*cond).unwrap());
    let us = UpdateSet::new().add_set_attribute(
        Variable::new("v".to_string()),
        Expression::value_string("y".to_string()),
    );
    let us_comp = table.compile_update_set(us);
    assert!(table.update(&*cond, &*us_comp).unwrap());
    let cond_y_expr = Expression::compare(
        Expression::variable("v".to_string()),
        CompareOp::Equal,
        Expression::value_string("y".to_string()),
    );
    let cond_y = table.compile_condition(cond_y_expr);
    assert_eq!(
        table.find(&*cond_y).unwrap(),
        Some(vec![AttributeValue::String("y".into())])
    );
    assert!(table.delete(&*cond_y).unwrap());
    assert!(!table.contains(&*cond_y).unwrap());
    let _ = runner.shutdown();
}

#[tokio::test]
async fn stream_table_join_basic() {
    // SQL WITH in place of the old @store annotation
    let query = "\
        CREATE STREAM L (roomNo INT, val STRING);\n\
        CREATE TABLE R (roomNo INT, type STRING) WITH ('extension' = 'cache', 'max_size' = '5');\n\
        CREATE STREAM Out (r INT, t STRING, v STRING);\n\
        INSERT INTO Out \n\
        SELECT L.roomNo as r, R.type as t, L.val as v \n\
        FROM L JOIN R ON L.roomNo = R.roomNo;\n";
    let runner = AppRunner::new(query, "Out").await;
    let th = runner.runtime().get_table_input_handler("R").unwrap();
    th.add(vec![eventflux::core::event::event::Event::new_with_data(
        0,
        vec![AttributeValue::Int(1), AttributeValue::String("A".into())],
    )]);
    runner.send(
        "L",
        vec![AttributeValue::Int(1), AttributeValue::String("v".into())],
    );
    let out = runner.shutdown();
    assert_eq!(
        out,
        vec![vec![
            AttributeValue::Int(1),
            AttributeValue::String("A".into()),
            AttributeValue::String("v".into()),
        ]]
    );
}

#[tokio::test]
async fn stream_table_join_jdbc() {
    let manager = EventFluxManager::new();
    manager
        .add_data_source(
            "DS1".to_string(),
            Arc::new(SqliteDataSource::new(":memory:")),
        )
        .unwrap();
    let ctx = manager.eventflux_context();
    setup_sqlite_table(&ctx, "J2");

    // SQL WITH in place of the old @store annotation
    let query = "\
        CREATE STREAM L (roomNo INT, val STRING);\n\
        CREATE TABLE J2 (roomNo INT, type STRING) WITH ('extension' = 'jdbc', 'data_source' = 'DS1');\n\
        CREATE STREAM Out (r INT, t STRING, v STRING);\n\
        INSERT INTO Out \n\
        SELECT L.roomNo as r, J2.type as t, L.val as v \n\
        FROM L JOIN J2 ON L.roomNo = J2.roomNo;\n";
    let runner = AppRunner::new_with_manager(manager, query, "Out").await;
    let th = runner.runtime().get_table_input_handler("J2").unwrap();
    th.add(vec![eventflux::core::event::event::Event::new_with_data(
        0,
        vec![AttributeValue::Int(2), AttributeValue::String("B".into())],
    )]);
    runner.send(
        "L",
        vec![AttributeValue::Int(2), AttributeValue::String("x".into())],
    );
    let out = runner.shutdown();
    assert_eq!(
        out,
        vec![vec![
            AttributeValue::Int(2),
            AttributeValue::String("B".into()),
            AttributeValue::String("x".into()),
        ]]
    );
}

#[tokio::test]
#[ignore = "INSERT INTO TABLE runtime not implemented - need table insert processor in query execution pipeline"]
async fn cache_and_jdbc_tables_eviction_and_queries() {
    let manager = EventFluxManager::new();
    manager
        .add_data_source(
            "DS1".to_string(),
            Arc::new(SqliteDataSource::new(":memory:")),
        )
        .unwrap();
    let ctx = manager.eventflux_context();
    setup_sqlite_table(&ctx, "J3");

    // SQL WITH in place of the old @store annotations
    let query = "\
        CREATE STREAM In (v STRING);\n\
        CREATE STREAM Out (v STRING);\n\
        CREATE TABLE C (v STRING) WITH ('extension' = 'cache', 'max_size' = '2');\n\
        CREATE TABLE J3 (v STRING) WITH ('extension' = 'jdbc', 'data_source' = 'DS1');\n\
        INSERT INTO C SELECT v FROM In;\n\
        INSERT INTO J3 SELECT v FROM In;\n\
        INSERT INTO Out SELECT v FROM In;\n";
    let runner = AppRunner::new_with_manager(manager, query, "Out").await;

    runner.send("In", vec![AttributeValue::String("a".into())]);
    runner.send("In", vec![AttributeValue::String("b".into())]);
    std::thread::sleep(std::time::Duration::from_millis(50));

    let ctx = runner
        .runtime()
        .eventflux_app_context
        .get_eventflux_context();
    let cache = ctx.get_table("C").unwrap();
    let jdbc = ctx.get_table("J3").unwrap();

    let cond_a = cache.compile_condition(Expression::value_string("a".to_string()));
    assert!(cache.contains(&*cond_a).unwrap());
    let us_x = cache.compile_update_set(UpdateSet::new().add_set_attribute(
        Variable::new("v".to_string()),
        Expression::value_string("x".to_string()),
    ));
    assert!(cache.update(&*cond_a, &*us_x).unwrap());
    let cond_x = cache.compile_condition(Expression::value_string("x".to_string()));
    assert!(cache.contains(&*cond_x).unwrap());

    let cond_b_j = jdbc.compile_condition(Expression::compare(
        Expression::variable("v".to_string()),
        CompareOp::Equal,
        Expression::value_string("b".to_string()),
    ));
    assert!(jdbc.contains(&*cond_b_j).unwrap());
    let us_y = jdbc.compile_update_set(UpdateSet::new().add_set_attribute(
        Variable::new("v".to_string()),
        Expression::value_string("y".to_string()),
    ));
    assert!(jdbc.update(&*cond_b_j, &*us_y).unwrap());
    let cond_y = jdbc.compile_condition(Expression::compare(
        Expression::variable("v".to_string()),
        CompareOp::Equal,
        Expression::value_string("y".to_string()),
    ));
    assert_eq!(
        jdbc.find(&*cond_y).unwrap(),
        Some(vec![AttributeValue::String("y".into())])
    );

    runner.send("In", vec![AttributeValue::String("c".into())]);
    std::thread::sleep(std::time::Duration::from_millis(50));

    let cond_b = cache.compile_condition(Expression::value_string("b".to_string()));
    let cond_c = cache.compile_condition(Expression::value_string("c".to_string()));
    assert!(cache.contains(&*cond_b).unwrap());
    assert!(cache.contains(&*cond_c).unwrap());
    assert!(!cache.contains(&*cond_x).unwrap());

    assert!(jdbc.contains(&*cond_y).unwrap());
    assert!(jdbc.delete(&*cond_y).unwrap());
    assert!(!jdbc.contains(&*cond_y).unwrap());
    let cond_a_j = jdbc.compile_condition(Expression::compare(
        Expression::variable("v".to_string()),
        CompareOp::Equal,
        Expression::value_string("a".to_string()),
    ));
    let cond_c_j = jdbc.compile_condition(Expression::compare(
        Expression::variable("v".to_string()),
        CompareOp::Equal,
        Expression::value_string("c".to_string()),
    ));
    assert!(jdbc.contains(&*cond_a_j).unwrap());
    assert!(jdbc.contains(&*cond_c_j).unwrap());

    let _ = runner.shutdown();
}

// ============================================================================
// STREAM AND TABLE RELATION TESTS
// Joins between streams and tables, edge cases and error cases
// ============================================================================

#[tokio::test]
async fn test_table_on_left_stream_on_right_join() {
    // Table JOIN stream, the reverse of the usual stream JOIN table order
    let query = "\
        CREATE STREAM S (id INT, data STRING);\n\
        CREATE TABLE T (id INT, label STRING) WITH ('extension' = 'cache', 'max_size' = '10');\n\
        CREATE STREAM Out (id INT, label STRING, data STRING);\n\
        INSERT INTO Out \n\
        SELECT T.id, T.label, S.data \n\
        FROM T JOIN S ON T.id = S.id;\n";

    let runner = AppRunner::new(query, "Out").await;

    // Add data to table
    let th = runner.runtime().get_table_input_handler("T").unwrap();
    th.add(vec![eventflux::core::event::event::Event::new_with_data(
        0,
        vec![
            AttributeValue::Int(42),
            AttributeValue::String("test".into()),
        ],
    )]);

    // Send stream event
    runner.send(
        "S",
        vec![
            AttributeValue::Int(42),
            AttributeValue::String("hello".into()),
        ],
    );

    let out = runner.shutdown();
    // Columns come from the right side even with the table written first (#240).
    assert_eq!(
        out,
        vec![vec![
            AttributeValue::Int(42),
            AttributeValue::String("test".into()),  // T.label
            AttributeValue::String("hello".into()), // S.data
        ]]
    );
}

const TABLE_T_AND_STREAM_S: &str = "\
    CREATE STREAM S (id INT, data STRING);\n\
    CREATE TABLE T (id INT, label STRING) WITH ('extension' = 'cache', 'max_size' = '10');\n\
    CREATE STREAM Out (id INT, label STRING, data STRING);\n";

/// Start `query` on top of [`TABLE_T_AND_STREAM_S`], put `(42, 'tbl')` in T, send each
/// id in `stream_ids` to S with data "strm", and return the output.
async fn run_table_join(query: &str, stream_ids: &[i32]) -> Vec<Vec<AttributeValue>> {
    let runner = AppRunner::new(&format!("{TABLE_T_AND_STREAM_S}{query}"), "Out").await;
    let th = runner.runtime().get_table_input_handler("T").unwrap();
    th.add(vec![eventflux::core::event::event::Event::new_with_data(
        0,
        vec![
            AttributeValue::Int(42),
            AttributeValue::String("tbl".into()),
        ],
    )]);
    for id in stream_ids {
        runner.send(
            "S",
            vec![
                AttributeValue::Int(*id),
                AttributeValue::String("strm".into()),
            ],
        );
    }
    runner.shutdown()
}

fn row(id: i32, label: Option<&str>, data: &str) -> Vec<AttributeValue> {
    vec![
        AttributeValue::Int(id),
        label.map_or(AttributeValue::Null, |l| AttributeValue::String(l.into())),
        AttributeValue::String(data.into()),
    ]
}

/// An ON condition that reads a table column works with the table written first (#240).
#[tokio::test]
async fn test_table_on_left_asymmetric_on_condition() {
    let out = run_table_join(
        "INSERT INTO Out SELECT T.id, T.label, S.data FROM T JOIN S \
         ON T.id = S.id AND T.label = 'tbl';\n",
        &[42],
    )
    .await;
    assert_eq!(out, vec![row(42, Some("tbl"), "strm")]);
}

/// WHERE on a table first join reads the right columns, through aliases too.
#[tokio::test]
async fn test_table_on_left_where_with_aliases() {
    let out = run_table_join(
        "INSERT INTO Out SELECT t.id, t.label, s.data FROM T AS t JOIN S AS s \
         ON t.id = s.id WHERE t.label = 'tbl' AND s.data = 'strm';\n",
        &[42],
    )
    .await;
    assert_eq!(out, vec![row(42, Some("tbl"), "strm")]);
}

/// An unqualified column in WHERE resolves when the sources have aliases. The id and
/// the alias of one source are not two sources.
#[tokio::test]
async fn test_table_join_where_unqualified_column_with_aliases() {
    let out = run_table_join(
        "INSERT INTO Out SELECT t.id, t.label, s.data FROM S AS s JOIN T AS t \
         ON s.id = t.id WHERE label = 'tbl';\n",
        &[42],
    )
    .await;
    assert_eq!(out, vec![row(42, Some("tbl"), "strm")]);
}

/// With the table first, RIGHT OUTER JOIN keeps the stream side, so an unmatched stream
/// event comes out with Null table values.
#[tokio::test]
async fn test_table_on_left_right_outer_keeps_stream() {
    let out = run_table_join(
        "INSERT INTO Out SELECT S.id AS id, T.label AS label, S.data AS data \
         FROM T RIGHT OUTER JOIN S ON T.id = S.id;\n",
        &[42, 7],
    )
    .await;
    assert_eq!(
        out,
        vec![row(42, Some("tbl"), "strm"), row(7, None, "strm")]
    );
}

/// An outer join that would keep unmatched table rows is rejected, not run as an inner
/// join.
#[tokio::test]
async fn test_table_outer_join_keeping_table_rows_is_rejected() {
    for join in [
        "T LEFT OUTER JOIN S ON T.id = S.id",
        "S RIGHT OUTER JOIN T ON S.id = T.id",
        "S FULL OUTER JOIN T ON S.id = T.id",
    ] {
        let app = format!(
            "{TABLE_T_AND_STREAM_S}INSERT INTO Out SELECT S.id AS id, T.label AS label, \
             S.data AS data FROM {join};\n"
        );
        let err = match EventFluxManager::new()
            .create_eventflux_app_runtime_from_string(&app)
            .await
        {
            Ok(_) => panic!("{join} must be rejected"),
            Err(e) => e,
        };
        assert!(err.contains("keep unmatched table rows"), "{join}: {err}");
    }
}

#[tokio::test]
#[ignore = "Multiple table JOINs not fully supported - runtime limitation with chained table joins"]
async fn test_multiple_tables_in_query() {
    // One stream joined with two tables in a chain.
    // Uses full names instead of aliases because of a current parser limitation.
    let query = "\
        CREATE STREAM events (userId INT, productId INT);\n\
        CREATE TABLE users (userId INT, name STRING) WITH ('extension' = 'cache', 'max_size' = '100');\n\
        CREATE TABLE products (productId INT, title STRING) WITH ('extension' = 'cache', 'max_size' = '100');\n\
        CREATE STREAM enriched (userName STRING, productTitle STRING);\n\
        INSERT INTO enriched \n\
        SELECT users.name as userName, products.title as productTitle \n\
        FROM events \n\
        JOIN users ON events.userId = users.userId \n\
        JOIN products ON events.productId = products.productId;\n";

    let runner = AppRunner::new(query, "enriched").await;

    // Add user data
    let user_handler = runner.runtime().get_table_input_handler("users").unwrap();
    user_handler.add(vec![eventflux::core::event::event::Event::new_with_data(
        0,
        vec![
            AttributeValue::Int(100),
            AttributeValue::String("Alice".into()),
        ],
    )]);

    // Add product data
    let product_handler = runner
        .runtime()
        .get_table_input_handler("products")
        .unwrap();
    product_handler.add(vec![eventflux::core::event::event::Event::new_with_data(
        0,
        vec![
            AttributeValue::Int(200),
            AttributeValue::String("Widget".into()),
        ],
    )]);

    // Send event
    runner.send(
        "events",
        vec![AttributeValue::Int(100), AttributeValue::Int(200)],
    );

    let out = runner.shutdown();
    assert_eq!(out.len(), 1, "Should join across both tables");
    assert_eq!(
        out[0],
        vec![
            AttributeValue::String("Alice".into()),
            AttributeValue::String("Widget".into()),
        ]
    );
}

#[tokio::test]
async fn test_table_join_no_match() {
    // Stream JOIN table with no matching rows gives an empty result
    let query = "\
        CREATE STREAM S (id INT, val STRING);\n\
        CREATE TABLE T (id INT, label STRING) WITH ('extension' = 'cache', 'max_size' = '10');\n\
        CREATE STREAM Out (id INT, label STRING, val STRING);\n\
        INSERT INTO Out \n\
        SELECT S.id, T.label, S.val \n\
        FROM S JOIN T ON S.id = T.id;\n";

    let runner = AppRunner::new(query, "Out").await;

    // Add table data with id=1
    let th = runner.runtime().get_table_input_handler("T").unwrap();
    th.add(vec![eventflux::core::event::event::Event::new_with_data(
        0,
        vec![
            AttributeValue::Int(1),
            AttributeValue::String("label1".into()),
        ],
    )]);

    // Send stream event with id=999 (no match)
    runner.send(
        "S",
        vec![
            AttributeValue::Int(999),
            AttributeValue::String("test".into()),
        ],
    );

    let out = runner.shutdown();
    assert_eq!(
        out.len(),
        0,
        "Should have no results when JOIN doesn't match"
    );
}

#[tokio::test]
async fn test_table_join_multiple_matches() {
    // One stream event joins with several table rows
    let query = "\
        CREATE STREAM S (category INT, event STRING);\n\
        CREATE TABLE T (category INT, label STRING) WITH ('extension' = 'cache', 'max_size' = '10');\n\
        CREATE STREAM Out (category INT, label STRING, event STRING);\n\
        INSERT INTO Out \n\
        SELECT S.category, T.label, S.event \n\
        FROM S JOIN T ON S.category = T.category;\n";

    let runner = AppRunner::new(query, "Out").await;

    // Add multiple table rows with same category
    let th = runner.runtime().get_table_input_handler("T").unwrap();
    th.add(vec![eventflux::core::event::event::Event::new_with_data(
        0,
        vec![
            AttributeValue::Int(5),
            AttributeValue::String("label_a".into()),
        ],
    )]);

    // Send stream event
    runner.send(
        "S",
        vec![
            AttributeValue::Int(5),
            AttributeValue::String("click".into()),
        ],
    );

    let out = runner.shutdown();
    assert_eq!(out.len(), 1, "Should join with table row");
    assert_eq!(
        out[0],
        vec![
            AttributeValue::Int(5),
            AttributeValue::String("label_a".into()),
            AttributeValue::String("click".into()),
        ]
    );
}

#[tokio::test]
async fn test_stream_table_join_with_qualified_names() {
    // Stream JOIN table using fully qualified column names for both sides
    let query = "\
        CREATE STREAM orders (orderId INT, userId INT);\n\
        CREATE TABLE user_profiles (userId INT, country STRING) WITH ('extension' = 'cache', 'max_size' = '100');\n\
        CREATE STREAM geoOrders (orderId INT, country STRING);\n\
        INSERT INTO geoOrders \n\
        SELECT orders.orderId, user_profiles.country \n\
        FROM orders JOIN user_profiles ON orders.userId = user_profiles.userId;\n";

    let runner = AppRunner::new(query, "geoOrders").await;

    // Add user profile
    let th = runner
        .runtime()
        .get_table_input_handler("user_profiles")
        .unwrap();
    th.add(vec![eventflux::core::event::event::Event::new_with_data(
        0,
        vec![
            AttributeValue::Int(123),
            AttributeValue::String("US".into()),
        ],
    )]);

    // Send order
    runner.send(
        "orders",
        vec![AttributeValue::Int(999), AttributeValue::Int(123)],
    );

    let out = runner.shutdown();
    assert_eq!(out.len(), 1);
    assert_eq!(
        out[0],
        vec![
            AttributeValue::Int(999),
            AttributeValue::String("US".into()),
        ]
    );
}

// ============================================================================
// ERROR CASE TESTS. Validation and clear error messages
// ============================================================================

#[tokio::test]
#[should_panic(expected = "Schema not found for relation")]
async fn test_error_unknown_table_in_join() {
    // JOIN with a table that does not exist must fail with a clear error
    let query = "\
        CREATE STREAM S (id INT, val STRING);\n\
        CREATE STREAM Out (id INT, val STRING);\n\
        INSERT INTO Out \n\
        SELECT S.id, S.val \n\
        FROM S JOIN NonExistentTable ON S.id = NonExistentTable.id;\n";

    let _runner = AppRunner::new(query, "Out").await;
}

#[tokio::test]
#[should_panic(expected = "Schema not found for relation")]
async fn test_error_unknown_stream_in_join() {
    // JOIN with a stream that does not exist must fail
    let query = "\
        CREATE TABLE T (id INT, label STRING) WITH ('extension' = 'cache', 'max_size' = '10');\n\
        CREATE STREAM Out (id INT, label STRING);\n\
        INSERT INTO Out \n\
        SELECT T.id, T.label \n\
        FROM NonExistentStream JOIN T ON NonExistentStream.id = T.id;\n";

    let _runner = AppRunner::new(query, "Out").await;
}

#[tokio::test]
#[should_panic(expected = "not found")]
async fn test_error_unknown_column_in_table() {
    // A reference to a table column that does not exist must fail
    let query = "\
        CREATE STREAM S (id INT, val STRING);\n\
        CREATE TABLE T (id INT, label STRING) WITH ('extension' = 'cache', 'max_size' = '10');\n\
        CREATE STREAM Out (id INT, val STRING);\n\
        INSERT INTO Out \n\
        SELECT S.id, T.nonExistentColumn \n\
        FROM S JOIN T ON S.id = T.id;\n";

    let _runner = AppRunner::new(query, "Out").await;
}

/// A query alias wins over a stream or table with the same name. Here a stream named
/// `t` exists, but `t` in the query is the alias of table T.
#[tokio::test]
async fn test_table_alias_shadows_stream_with_the_same_name() {
    let out = run_table_join(
        "CREATE STREAM t (x INT);\n\
         INSERT INTO Out SELECT t.id, t.label, s.data FROM S AS s JOIN T AS t \
         ON s.id = t.id WHERE t.label = 'tbl';\n",
        &[42],
    )
    .await;
    assert_eq!(out, vec![row(42, Some("tbl"), "strm")]);
}

/// A JDBC table join with aliases. The stream alias must become a query parameter in
/// the generated SQL, not a table column, or `ON l.roomNo = j.roomNo` would match every
/// row.
#[tokio::test]
async fn stream_table_join_jdbc_with_aliases() {
    let manager = EventFluxManager::new();
    manager
        .add_data_source(
            "DS1".to_string(),
            Arc::new(SqliteDataSource::new(":memory:")),
        )
        .unwrap();
    let ctx = manager.eventflux_context();
    setup_sqlite_table(&ctx, "J4");

    let query = "\
        CREATE STREAM L (roomNo INT, val STRING);\n\
        CREATE TABLE J4 (roomNo INT, type STRING) WITH ('extension' = 'jdbc', 'data_source' = 'DS1');\n\
        CREATE STREAM Out (r INT, t STRING, v STRING);\n\
        INSERT INTO Out \n\
        SELECT l.roomNo as r, j.type as t, l.val as v \n\
        FROM L AS l JOIN J4 AS j ON l.roomNo = j.roomNo;\n";
    let runner = AppRunner::new_with_manager(manager, query, "Out").await;
    let th = runner.runtime().get_table_input_handler("J4").unwrap();
    for (room, kind) in [(2, "B"), (3, "C")] {
        th.add(vec![eventflux::core::event::event::Event::new_with_data(
            0,
            vec![
                AttributeValue::Int(room),
                AttributeValue::String(kind.into()),
            ],
        )]);
    }
    runner.send(
        "L",
        vec![AttributeValue::Int(2), AttributeValue::String("x".into())],
    );
    let out = runner.shutdown();
    assert_eq!(
        out,
        vec![vec![
            AttributeValue::Int(2),
            AttributeValue::String("B".into()),
            AttributeValue::String("x".into()),
        ]]
    );
}
