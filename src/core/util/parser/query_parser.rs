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

use super::expression_parser::{parse_expression, ExpressionParserContext};
use crate::core::config::eventflux_app_context::EventFluxAppContext;
use crate::core::config::eventflux_query_context::EventFluxQueryContext;
use crate::core::event::stream::meta_stream_event::MetaStreamEvent;
use crate::core::event::stream::stream_event::StreamEvent;
use crate::core::executor::expression_executor::ExpressionExecutor;
use crate::core::query::input::stream::join::{JoinProcessor, JoinSide, TableJoinProcessor};
use crate::core::query::output::insert_into_stream_processor::InsertIntoStreamProcessor;
use crate::core::query::processor::stream::filter::FilterProcessor;
use crate::core::query::processor::stream::window::create_window_processor;
use crate::core::query::processor::Processor;
use crate::core::query::query_runtime::QueryRuntime;
use crate::core::query::selector::attribute::OutputAttributeProcessor;
use crate::core::query::selector::select_processor::{OutputRateLimiter, SelectProcessor};
use crate::core::query::selector::{GroupByKeyGenerator, OrderByEventComparator};
use crate::core::stream::stream_junction::StreamJunction;
use crate::query_api::{
    definition::Attribute as ApiAttribute, // For building output attributes
    definition::StreamDefinition as ApiStreamDefinition,
    execution::query::input::stream::join_input_stream::Type as ApiJoinType,
    execution::query::input::InputStream as ApiInputStream,
    execution::query::Query as ApiQuery,
    expression::Expression as ApiExpression,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
// use rand; // For generating random names, if not using query name from annotation

use crate::core::event::complex_event::ComplexEvent;
use crate::core::query::input::stream::state::pattern_chain_builder::StepCondition;
use crate::core::query::input::stream::state::PostStateProcessor;
use crate::core::query::input::stream::state::PreStateProcessor;

/// TerminalPostStateProcessor connects the PostStateProcessor chain to the Processor chain
///
/// It sits at the end of a pattern chain and:
/// 1. Receives the completed StateEvent from the last pattern PostStateProcessor
/// 2. Flattens all its StreamEvents into a single StreamEvent
/// 3. Passes the flattened event to the Processor chain (SelectProcessor, and so on)
#[derive(Debug)]
struct TerminalPostStateProcessor {
    state_id: usize,
    next_processor: Option<Arc<Mutex<dyn PostStateProcessor>>>,
    output_processor: Option<Arc<Mutex<dyn Processor>>>,
    is_event_returned: bool,
    total_attr_count: usize,
}

impl TerminalPostStateProcessor {
    fn new(state_id: usize, total_attr_count: usize) -> Self {
        Self {
            state_id,
            next_processor: None,
            output_processor: None,
            is_event_returned: false,
            total_attr_count,
        }
    }

    fn set_output_processor(&mut self, processor: Arc<Mutex<dyn Processor>>) {
        self.output_processor = Some(processor);
    }

    /// Flattens a StateEvent into one StreamEvent.
    ///
    /// Joins the before window data of each position's StreamEvent, in position order. An
    /// empty position adds nothing, so later attributes shift left. The timestamp is the
    /// StateEvent's, or the first non negative event timestamp if that is negative.
    fn flatten_state_event(
        &self,
        state_event: &crate::core::event::state::state_event::StateEvent,
    ) -> crate::core::event::stream::stream_event::StreamEvent {
        use crate::core::event::stream::stream_event::StreamEvent;
        use crate::core::event::value::AttributeValue;

        let mut flattened_data: Vec<AttributeValue> = Vec::with_capacity(self.total_attr_count);
        let mut timestamp = state_event.timestamp;

        for i in 0..state_event.stream_event_count() {
            if let Some(stream_event) = state_event.get_stream_event(i) {
                for attr in &stream_event.before_window_data {
                    flattened_data.push(attr.clone());
                }
                if timestamp < 0 && stream_event.timestamp >= 0 {
                    timestamp = stream_event.timestamp;
                }
            }
        }

        let mut result = StreamEvent::new_with_data(timestamp, flattened_data);
        result.event_type = state_event.event_type;
        result
    }
}

impl PostStateProcessor for TerminalPostStateProcessor {
    fn process(&mut self, chunk: Option<Box<dyn ComplexEvent>>) -> Option<Box<dyn ComplexEvent>> {
        if let Some(event) = chunk {
            if let Some(state_event) = event
                .as_any()
                .downcast_ref::<crate::core::event::state::state_event::StateEvent>(
            ) {
                let flattened = self.flatten_state_event(state_event);

                // Hand it to the Processor chain. Dropped if no output is set.
                if let Some(ref output) = self.output_processor {
                    self.is_event_returned = true;
                    output.lock().unwrap().process(Some(Box::new(flattened)));
                }
            }
        }
        None // Last in the chain, so nothing goes back up the PostStateProcessor chain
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

    fn set_next_state_pre_processor(&mut self, _next: Arc<Mutex<dyn PreStateProcessor>>) {
        // Last processor, so there is no next state
    }

    fn set_next_every_state_pre_processor(&mut self, _next: Arc<Mutex<dyn PreStateProcessor>>) {
        // Last processor, so it never loops back
    }

    fn set_callback_pre_state_processor(&mut self, _callback: Arc<Mutex<dyn PreStateProcessor>>) {
        // Last processor, so there is no callback
    }

    fn get_next_every_state_pre_processor(&self) -> Option<Arc<Mutex<dyn PreStateProcessor>>> {
        None
    }

    fn is_event_returned(&self) -> bool {
        self.is_event_returned
    }

    fn clear_processed_event(&mut self) {
        self.is_event_returned = false;
    }

    fn this_state_pre_processor(&self) -> Option<Arc<Mutex<dyn PreStateProcessor>>> {
        None
    }
}

/// Builds a FilterProcessor that passes on only the events for which `condition` is
/// true, resolving its columns against `ctx`.
///
/// # Errors
///
/// Returns an error when the condition cannot be parsed or does not return BOOL.
fn build_filter_processor(
    condition: &ApiExpression,
    ctx: &ExpressionParserContext<'_>,
) -> Result<Arc<Mutex<dyn Processor>>, String> {
    let condition_executor = parse_expression(condition, ctx).map_err(|e| e.to_string())?;
    Ok(Arc::new(Mutex::new(FilterProcessor::new(
        condition_executor,
        Arc::clone(&ctx.eventflux_app_context),
        Arc::clone(&ctx.eventflux_query_context),
    )?)))
}

/// Parses a condition that must give BOOL, such as a JOIN ON clause or a pattern
/// element filter. `clause` names the condition in error messages.
///
/// # Errors
///
/// Returns an error when the condition does not parse, or does not return BOOL.
fn parse_bool_condition(
    expr: &ApiExpression,
    ctx: &ExpressionParserContext<'_>,
    clause: &str,
) -> Result<Box<dyn ExpressionExecutor>, String> {
    use crate::query_api::definition::attribute::Type as ApiAttributeType;

    let executor = parse_expression(expr, ctx).map_err(|e| format!("{clause}: {e}"))?;
    let return_type = executor.get_return_type();
    if return_type != ApiAttributeType::BOOL {
        return Err(format!(
            "Query '{}': {clause} must return BOOL, found {return_type:?}",
            ctx.query_name
        ));
    }
    Ok(executor)
}

/// Calls `f` on each StreamEvent of a chunk, in order. A chunk is a list of events
/// linked through `next`. Each event is unlinked before `f` sees it, so cloning it
/// copies only that one event. Other event kinds are skipped.
fn for_each_stream_event(
    mut chunk: Option<Box<dyn ComplexEvent>>,
    mut f: impl FnMut(&StreamEvent),
) {
    while let Some(mut event) = chunk {
        chunk = event.set_next(None);
        if let Some(stream_event) = event.as_any().downcast_ref::<StreamEvent>() {
            f(stream_event);
        }
    }
}

/// One pattern element that an element filter can read.
struct PatternFilterSource<'a> {
    alias: Option<&'a str>,
    stream_id: &'a str,
    definition: Arc<ApiStreamDefinition>,
    /// Position of the element in the pattern's StateEvent
    position: i32,
}

/// Builds a pattern element filter, such as `v > 10` in `e1=A[v > 10]`.
///
/// `sources` lists the elements the filter may read, in pattern order. The filtered
/// element itself must be last. Callers pass only the elements before it, so a filter
/// that names a later element fails here instead of reading an empty slot.
///
/// Column references that name no source, or name the element itself, are pointed at
/// the incoming event. For a count step like `A{2,3}[v > 10]` that is the newest event
/// in the step's chain, not the first one. `e1[last]` inside e1's own filter means the
/// event e1 took before the incoming one, as in Siddhi.
///
/// The executor uses each stream's own attribute indexes, not the offset ones of the
/// flattened output row. Returns `StepCondition::Event` when the filter reads only the
/// incoming event's own columns, so it can run on the plain StreamEvent. Returns
/// `StepCondition::State` when it reads an earlier element or an indexed event, so it
/// must run on the pattern's StateEvent.
///
/// # Errors
///
/// Returns an error when the filter uses an aggregate function such as `count()`,
/// does not parse against these sources, or does not return BOOL.
fn build_pattern_element_filter(
    filter: &ApiExpression,
    sources: &[PatternFilterSource<'_>],
    eventflux_app_context: &Arc<EventFluxAppContext>,
    eventflux_query_context: &Arc<EventFluxQueryContext>,
    query_name: &str,
) -> Result<StepCondition, String> {
    use crate::core::util::eventflux_constants::CURRENT;
    use crate::query_api::expression::indexed_variable::EventIndex;

    let own = sources
        .last()
        .ok_or_else(|| format!("Query '{query_name}': pattern filter has no element"))?;
    let own_key = own.alias.unwrap_or(own.stream_id).to_string();
    let names_own =
        |id: Option<&str>| id.is_none_or(|id| id == own.stream_id || Some(id) == own.alias);
    let eventflux_context = eventflux_app_context.get_eventflux_context();

    let mut filter = filter.clone();
    let mut reads_state = false;
    let mut aggregate = None;
    filter.for_each_node_mut(&mut |node| match node {
        ApiExpression::Variable(v) => {
            if names_own(v.stream_id.as_deref()) && v.stream_index.is_none() {
                v.stream_id = Some(own_key.clone());
                v.stream_index = Some(CURRENT);
            } else {
                reads_state = true;
            }
        }
        ApiExpression::IndexedVariable(iv) => {
            reads_state = true;
            // The element's own chain already holds the incoming event as its last one
            if names_own(iv.stream_id.as_deref()) && iv.index == EventIndex::Last {
                iv.index = EventIndex::BeforeLast;
            }
        }
        // A filter can run more than once for one event, once per pending state, so an
        // aggregate would count the same event many times
        ApiExpression::AttributeFunction(f) if aggregate.is_none() => {
            if eventflux_context
                .get_attribute_aggregator_factory(&f.lookup_name())
                .is_some()
            {
                aggregate = Some(f.function_name.clone());
            }
        }
        _ => {}
    });
    if let Some(name) = aggregate {
        return Err(format!(
            "Query '{query_name}': filter on pattern element '{own_key}' uses aggregate \
             function '{name}', which pattern filters do not support"
        ));
    }

    // The element itself is inserted last, so it wins over an earlier element that
    // reads the same stream.
    let mut stream_meta_map = HashMap::new();
    let mut stream_positions = HashMap::new();
    for source in sources {
        let meta = Arc::new(MetaStreamEvent::new_for_single_input(Arc::clone(
            &source.definition,
        )));
        for key in std::iter::once(source.stream_id).chain(source.alias) {
            stream_meta_map.insert(key.to_string(), Arc::clone(&meta));
            stream_positions.insert(key.to_string(), source.position);
        }
    }

    let ctx = ExpressionParserContext {
        eventflux_app_context: Arc::clone(eventflux_app_context),
        eventflux_query_context: Arc::clone(eventflux_query_context),
        stream_meta_map,
        table_meta_map: HashMap::new(),
        window_meta_map: HashMap::new(),
        aggregation_meta_map: HashMap::new(),
        state_meta_map: HashMap::new(),
        stream_positions,
        default_source: own_key.clone(),
        query_name,
        is_mutation_context: false,
    };

    let executor: Arc<dyn ExpressionExecutor> = Arc::from(parse_bool_condition(
        &filter,
        &ctx,
        &format!("filter on pattern element '{own_key}'"),
    )?);
    Ok(if reads_state {
        StepCondition::State(executor)
    } else {
        StepCondition::Event(executor)
    })
}

/// Builds a QueryRuntime from a parsed query.
pub struct QueryParser;

impl QueryParser {
    /// Test helper that calls parse_query with query_index = 0
    ///
    /// Public so both library and integration tests can use it.
    #[doc(hidden)]
    pub fn parse_query_test(
        api_query: &ApiQuery,
        eventflux_app_context: &Arc<EventFluxAppContext>,
        stream_junction_map: &HashMap<String, Arc<Mutex<StreamJunction>>>,
        table_def_map: &HashMap<String, Arc<crate::query_api::definition::TableDefinition>>,
        aggregation_map: &HashMap<String, Arc<Mutex<crate::core::aggregation::AggregationRuntime>>>,
        partition_id: Option<String>,
    ) -> Result<QueryRuntime, String> {
        Self::parse_query(
            api_query,
            eventflux_app_context,
            stream_junction_map,
            table_def_map,
            aggregation_map,
            partition_id,
            0,
        )
    }

    /// Builds the runtime for one query, wiring its input, selector and output processors.
    ///
    /// `query_index` is used for the default query name. `partition_id` is set when the
    /// query is inside a partition.
    ///
    /// # Errors
    ///
    /// Returns an error when an input stream, table or target is missing, or when an
    /// expression, window or processor cannot be built.
    pub fn parse_query(
        api_query: &ApiQuery,
        eventflux_app_context: &Arc<EventFluxAppContext>,
        stream_junction_map: &HashMap<String, Arc<Mutex<StreamJunction>>>,
        table_def_map: &HashMap<String, Arc<crate::query_api::definition::TableDefinition>>,
        aggregation_map: &HashMap<String, Arc<Mutex<crate::core::aggregation::AggregationRuntime>>>,
        partition_id: Option<String>,
        query_index: usize,
    ) -> Result<QueryRuntime, String> {
        // 1. Query name, from @info(name='foo') or built from the index.
        // The built name must be the same on every run so state can be recovered.
        // It includes partition_id so top level queries (query_0) and partition queries
        // (partition_0_query_0, partition_1_query_0) do not collide. Each partition gets
        // its own partition_id, such as "partition_0", "partition_1", or its @info name.
        let query_name = api_query
            .annotations
            .iter()
            .find(|ann| ann.name == "info")
            .and_then(|ann| ann.elements.iter().find(|el| el.key == "name"))
            .map(|el| el.value.clone())
            .unwrap_or_else(|| {
                if let Some(ref pid) = partition_id {
                    format!("{}_query_{}", pid, query_index)
                } else {
                    format!("query_{}", query_index)
                }
            });

        let mut eventflux_query_context = EventFluxQueryContext::new(
            Arc::clone(eventflux_app_context),
            query_name.clone(),
            partition_id.clone(),
        );
        if partition_id.is_some() {
            eventflux_query_context.set_partitioned(true);
        }
        let eventflux_query_context = Arc::new(eventflux_query_context);

        // 2. Find the input stream and its junction
        let input_stream_api = api_query
            .input_stream
            .as_ref()
            .ok_or_else(|| format!("Query '{query_name}' has no input stream defined."))?;

        let mut processor_chain_head: Option<Arc<Mutex<dyn Processor>>> = None;
        let mut last_processor_in_chain: Option<Arc<Mutex<dyn Processor>>> = None;

        // N element patterns connect their terminal to the selector chain later. Set in the
        // N element pattern block and used once the selector chain is built.
        let mut n_element_terminal: Option<Arc<Mutex<TerminalPostStateProcessor>>> = None;

        // True for a logical pattern (AND/OR). Those subscribe their processors to the
        // junctions directly, so the final subscription is skipped.
        let mut is_logical_pattern = false;

        // Appends a processor to the chain and records the head on first use
        let mut link_processor = |new_processor_arc: Arc<Mutex<dyn Processor>>| {
            if processor_chain_head.is_none() {
                processor_chain_head = Some(new_processor_arc.clone());
            }
            if let Some(ref last_p_arc) = last_processor_in_chain {
                last_p_arc
                    .lock()
                    .expect("Processor Mutex poisoned")
                    .set_next_processor(Some(new_processor_arc.clone()));
            }
            last_processor_in_chain = Some(new_processor_arc);
        };

        // Build metadata and input processors for the kind of input stream
        let expr_parser_context: ExpressionParserContext = match input_stream_api {
            ApiInputStream::Single(single_in_stream) => {
                let input_stream_id = single_in_stream.get_stream_id_str().to_string();
                let input_junction = stream_junction_map
                    .get(&input_stream_id)
                    .ok_or_else(|| {
                        format!(
                            "Input stream '{input_stream_id}' not found for query '{query_name}'"
                        )
                    })?
                    .clone();
                let input_stream_def_from_junction = input_junction
                    .lock()
                    .expect("Input junction Mutex poisoned")
                    .get_stream_definition();
                let meta_input_event = Arc::new(MetaStreamEvent::new_for_single_input(
                    input_stream_def_from_junction,
                ));
                let mut stream_meta_map = HashMap::new();
                stream_meta_map.insert(input_stream_id.clone(), Arc::clone(&meta_input_event));
                // Table metadata is only needed when a table is an input source. Table
                // queries are not supported yet, so tables are left out here to avoid
                // ambiguous variable lookups.
                let table_meta_map = HashMap::new();
                let ctx = ExpressionParserContext {
                    eventflux_app_context: Arc::clone(eventflux_app_context),
                    eventflux_query_context: Arc::clone(&eventflux_query_context),
                    stream_meta_map,
                    table_meta_map,
                    window_meta_map: HashMap::new(),
                    aggregation_meta_map: HashMap::new(),
                    state_meta_map: HashMap::new(),
                    stream_positions: {
                        let mut m = HashMap::new();
                        m.insert(input_stream_id.clone(), 0);
                        m
                    },
                    default_source: input_stream_id.clone(),
                    query_name: &query_name,
                    is_mutation_context: false,
                };

                for handler in single_in_stream.get_stream_handlers() {
                    match handler {
                        crate::query_api::execution::query::input::handler::StreamHandler::Window(w) => {
                            let win_proc = create_window_processor(
                                w.as_ref(),
                                Arc::clone(eventflux_app_context),
                                Arc::clone(&eventflux_query_context),
                                &ctx,
                            )?;
                            link_processor(win_proc);
                        }
                        crate::query_api::execution::query::input::handler::StreamHandler::Filter(f) => {
                            link_processor(build_filter_processor(&f.filter_expression, &ctx)?);
                        }
                        _ => {}
                    }
                }

                ctx
            }
            ApiInputStream::Join(join_stream) => {
                let left_id = join_stream
                    .left_input_stream
                    .get_stream_id_str()
                    .to_string();
                let right_id = join_stream
                    .right_input_stream
                    .get_stream_id_str()
                    .to_string();
                // Aliases used in JOIN expressions, as in "FROM Stream1 AS a JOIN Stream2 AS b"
                let left_alias = join_stream
                    .left_input_stream
                    .get_stream_reference_id_str()
                    .map(|s| s.to_string());
                let right_alias = join_stream
                    .right_input_stream
                    .get_stream_reference_id_str()
                    .map(|s| s.to_string());
                let left_is_table = table_def_map.contains_key(&left_id);
                let right_is_table = table_def_map.contains_key(&right_id);

                if left_is_table ^ right_is_table {
                    // Stream to table join. TableJoinProcessor and every Table build the
                    // joined row with the stream attributes first and the table attributes
                    // after, whichever side the table is written on. So the metadata always
                    // puts the stream first too (#240).
                    let (stream_id, table_id, stream_alias, table_alias, stream_on_left) =
                        if left_is_table {
                            (
                                right_id.clone(),
                                left_id.clone(),
                                right_alias,
                                left_alias,
                                false,
                            )
                        } else {
                            (
                                left_id.clone(),
                                right_id.clone(),
                                left_alias,
                                right_alias,
                                true,
                            )
                        };

                    // The processor is driven by stream events, so it can only keep an
                    // unmatched stream event, never an unmatched table row.
                    let keeps_stream = match (join_stream.join_type, stream_on_left) {
                        (ApiJoinType::InnerJoin | ApiJoinType::Join, _) => false,
                        (ApiJoinType::LeftOuterJoin, true)
                        | (ApiJoinType::RightOuterJoin, false) => true,
                        (join_type, _) => {
                            return Err(format!(
                                "Query '{query_name}': {join_type:?} between stream '{stream_id}' \
                                 and table '{table_id}' would keep unmatched table rows, which is \
                                 not supported. Use an outer join that keeps the stream side."
                            ))
                        }
                    };
                    let stream_junction = stream_junction_map
                        .get(&stream_id)
                        .ok_or_else(|| format!("Input stream '{stream_id}' not found"))?
                        .clone();
                    let stream_def = stream_junction.lock().unwrap().get_stream_definition();
                    let table_def = table_def_map
                        .get(&table_id)
                        .ok_or_else(|| format!("Table definition '{table_id}' not found"))?
                        .clone();
                    let table = eventflux_app_context
                        .get_eventflux_context()
                        .get_table(&table_id)
                        .ok_or_else(|| format!("Table '{table_id}' not found"))?;

                    let stream_len = stream_def.abstract_definition.attribute_list.len();
                    let table_len = table_def.abstract_definition.attribute_list.len();

                    let stream_meta =
                        Arc::new(MetaStreamEvent::new_for_single_input(stream_def.clone()));
                    let table_stream_def = Arc::new(
                        crate::query_api::definition::stream_definition::StreamDefinition {
                            abstract_definition: table_def.abstract_definition.clone(),
                            with_config: None, // Not needed for this metadata view of the table
                        },
                    );
                    let mut table_meta = MetaStreamEvent::new_for_single_input(table_stream_def);
                    table_meta.apply_attribute_offset(stream_len);
                    let table_meta = Arc::new(table_meta);

                    // Register each side under its id and its alias, as in
                    // "JOIN stockTable AS t", at the same position.
                    let mut stream_meta_map = HashMap::new();
                    let mut table_meta_map = HashMap::new();
                    let mut stream_positions = HashMap::new();
                    for key in std::iter::once(&stream_id).chain(&stream_alias) {
                        stream_meta_map.insert(key.clone(), Arc::clone(&stream_meta));
                        stream_positions.insert(key.clone(), 0);
                    }
                    for key in std::iter::once(&table_id).chain(&table_alias) {
                        table_meta_map.insert(key.clone(), Arc::clone(&table_meta));
                        stream_positions.insert(key.clone(), 1);
                    }

                    let ctx = ExpressionParserContext {
                        eventflux_app_context: Arc::clone(eventflux_app_context),
                        eventflux_query_context: Arc::clone(&eventflux_query_context),
                        stream_meta_map,
                        table_meta_map,
                        window_meta_map: HashMap::new(),
                        aggregation_meta_map: HashMap::new(),
                        state_meta_map: HashMap::new(),
                        stream_positions,
                        default_source: stream_id.clone(),
                        query_name: &query_name,
                        is_mutation_context: false,
                    };

                    let cond_exec = join_stream
                        .on_compare
                        .as_ref()
                        .map(|expr| parse_bool_condition(expr, &ctx, "JOIN ON condition"))
                        .transpose()?;

                    // A table's own join compiler, such as the JDBC one, tells stream
                    // values from table columns by the stream id. So the stream alias is
                    // first turned back into the id, or `s.id` would become a column.
                    let comp_cond = join_stream.on_compare.as_ref().and_then(|expr| {
                        let mut expr = expr.clone();
                        if let Some(alias) = &stream_alias {
                            expr.rename_stream(alias, &stream_id);
                        }
                        table.compile_join_condition(expr, &stream_id, &stream_def)
                    });
                    let join_proc = Arc::new(Mutex::new(TableJoinProcessor::new(
                        keeps_stream,
                        comp_cond.map(Arc::from),
                        cond_exec,
                        stream_len,
                        table_len,
                        table,
                        Arc::clone(eventflux_app_context),
                        Arc::clone(&eventflux_query_context),
                    )));
                    stream_junction.lock().unwrap().subscribe(join_proc.clone());
                    link_processor(join_proc.clone());

                    ctx
                } else {
                    let left_junction = stream_junction_map
                        .get(&left_id)
                        .ok_or_else(|| format!("Input stream '{left_id}' not found"))?
                        .clone();
                    let right_junction = stream_junction_map
                        .get(&right_id)
                        .ok_or_else(|| format!("Input stream '{right_id}' not found"))?
                        .clone();

                    let left_def = left_junction.lock().unwrap().get_stream_definition();
                    let right_def = right_junction.lock().unwrap().get_stream_definition();
                    let left_len = left_def.abstract_definition.attribute_list.len();
                    let right_len = right_def.abstract_definition.attribute_list.len();

                    let left_meta = MetaStreamEvent::new_for_single_input(left_def);
                    let mut right_meta = MetaStreamEvent::new_for_single_input(right_def);
                    right_meta.apply_attribute_offset(left_len);

                    let left_meta_arc = Arc::new(left_meta);
                    let right_meta_arc = Arc::new(right_meta);

                    let mut stream_meta_map = HashMap::new();
                    stream_meta_map.insert(left_id.clone(), Arc::clone(&left_meta_arc));
                    stream_meta_map.insert(right_id.clone(), Arc::clone(&right_meta_arc));
                    // Also register the aliases so expressions like "a.symbol" resolve
                    if let Some(ref alias) = left_alias {
                        stream_meta_map.insert(alias.clone(), Arc::clone(&left_meta_arc));
                    }
                    if let Some(ref alias) = right_alias {
                        stream_meta_map.insert(alias.clone(), Arc::clone(&right_meta_arc));
                    }
                    let table_meta_map = HashMap::new();

                    // Positions for both stream ids and their aliases. Left is 0, right is 1.
                    let stream_positions = {
                        let mut m = HashMap::new();
                        m.insert(left_id.clone(), 0);
                        m.insert(right_id.clone(), 1);
                        if let Some(ref alias) = left_alias {
                            m.insert(alias.clone(), 0);
                        }
                        if let Some(ref alias) = right_alias {
                            m.insert(alias.clone(), 1);
                        }
                        m
                    };

                    let cond_exec = if let Some(expr) = &join_stream.on_compare {
                        Some(parse_bool_condition(
                            expr,
                            &ExpressionParserContext {
                                eventflux_app_context: Arc::clone(eventflux_app_context),
                                eventflux_query_context: Arc::clone(&eventflux_query_context),
                                stream_meta_map: stream_meta_map.clone(),
                                table_meta_map: table_meta_map.clone(),
                                window_meta_map: HashMap::new(),
                                aggregation_meta_map: HashMap::new(),
                                state_meta_map: HashMap::new(),
                                stream_positions: stream_positions.clone(),
                                default_source: left_id.clone(),
                                query_name: &query_name,
                                is_mutation_context: false,
                            },
                            "JOIN ON condition",
                        )?)
                    } else {
                        None
                    };

                    let join_proc = Arc::new(Mutex::new(JoinProcessor::new(
                        join_stream.join_type,
                        cond_exec,
                        left_len,
                        right_len,
                        Arc::clone(eventflux_app_context),
                        Arc::clone(&eventflux_query_context),
                    )));
                    let left_side =
                        JoinProcessor::create_side_processor(&join_proc, JoinSide::Left);
                    let right_side =
                        JoinProcessor::create_side_processor(&join_proc, JoinSide::Right);

                    left_junction.lock().unwrap().subscribe(left_side.clone());
                    right_junction.lock().unwrap().subscribe(right_side.clone());

                    link_processor(left_side.clone());

                    ExpressionParserContext {
                        eventflux_app_context: Arc::clone(eventflux_app_context),
                        eventflux_query_context: Arc::clone(&eventflux_query_context),
                        stream_meta_map,
                        table_meta_map,
                        window_meta_map: HashMap::new(),
                        aggregation_meta_map: HashMap::new(),
                        state_meta_map: HashMap::new(),
                        stream_positions,
                        default_source: left_id.clone(),
                        query_name: &query_name,
                        is_mutation_context: false,
                    }
                }
            }
            ApiInputStream::State(state_stream) => {
                use crate::core::query::input::stream::state::pattern_chain_builder::{
                    PatternChainBuilder as PCB, PatternStepConfig,
                };
                use crate::core::query::input::stream::state::stream_pre_state_processor::StateType;
                use crate::query_api::execution::query::input::state::logical_state_element::Type as ApiLogicalType;
                use crate::query_api::execution::query::input::state::state_element::StateElement;

                /// Wraps a PreStateProcessor as a Processor so it can subscribe to a
                /// StreamJunction. Only StreamEvents are passed on, others are dropped.
                #[derive(Debug)]
                struct PreStateProcessorAdapter {
                    pre_processor:
                        Arc<Mutex<dyn crate::core::query::input::stream::state::PreStateProcessor>>,
                    app_context:
                        Arc<crate::core::config::eventflux_app_context::EventFluxAppContext>,
                    query_context:
                        Arc<crate::core::config::eventflux_query_context::EventFluxQueryContext>,
                    next_processor: Option<Arc<Mutex<dyn Processor>>>,
                }

                impl PreStateProcessorAdapter {
                    fn new(
                        pre_processor: Arc<
                            Mutex<dyn crate::core::query::input::stream::state::PreStateProcessor>,
                        >,
                        app_context: Arc<
                            crate::core::config::eventflux_app_context::EventFluxAppContext,
                        >,
                        query_context: Arc<
                            crate::core::config::eventflux_query_context::EventFluxQueryContext,
                        >,
                    ) -> Self {
                        Self {
                            pre_processor,
                            app_context,
                            query_context,
                            next_processor: None,
                        }
                    }
                }

                impl Processor for PreStateProcessorAdapter {
                    fn process(&self, chunk: Option<Box<dyn ComplexEvent>>) {
                        let mut pre = self.pre_processor.lock().unwrap();
                        for_each_stream_event(chunk, |stream_event| {
                            // Update state FIRST. This moves states added through add_state
                            // to pending, so states forwarded by earlier processors or
                            // earlier events of this chunk can match.
                            pre.update_state();

                            // Then match the event against the pending states. The
                            // PreStateProcessor needs an owned event.
                            pre.process_and_return(Some(Box::new(stream_event.clone())));
                        });
                    }

                    fn next_processor(&self) -> Option<Arc<Mutex<dyn Processor>>> {
                        self.next_processor.clone()
                    }

                    fn set_next_processor(&mut self, next: Option<Arc<Mutex<dyn Processor>>>) {
                        self.next_processor = next;
                    }

                    fn clone_processor(
                        &self,
                        _ctx: &Arc<
                            crate::core::config::eventflux_query_context::EventFluxQueryContext,
                        >,
                    ) -> Box<dyn Processor> {
                        Box::new(PreStateProcessorAdapter {
                            pre_processor: Arc::clone(&self.pre_processor),
                            app_context: Arc::clone(&self.app_context),
                            query_context: Arc::clone(&self.query_context),
                            next_processor: self.next_processor.clone(),
                        })
                    }

                    fn get_eventflux_app_context(
                        &self,
                    ) -> Arc<crate::core::config::eventflux_app_context::EventFluxAppContext>
                    {
                        Arc::clone(&self.app_context)
                    }

                    fn get_eventflux_query_context(
                        &self,
                    ) -> Arc<crate::core::config::eventflux_query_context::EventFluxQueryContext>
                    {
                        Arc::clone(&self.query_context)
                    }

                    fn get_processing_mode(&self) -> crate::core::query::processor::ProcessingMode {
                        crate::core::query::processor::ProcessingMode::DEFAULT
                    }

                    fn is_stateful(&self) -> bool {
                        true
                    }
                }

                // TerminalPostStateProcessor is defined at module level

                /// Adapter for N element patterns where every element reads the same stream
                ///
                /// In a pattern like e1=Trades -> e2=Trades -> e3=Trades, each event must
                /// match at exactly one position. The trick is:
                /// 1. Call update_state() on ALL processors FIRST, which moves forwarded
                ///    states from new_list to pending_list
                /// 2. Then process the event. Only processors with pending states can match.
                /// 3. A match forwards state to the next processor's new_list, which only
                ///    becomes pending at the NEXT event's update_state()
                ///
                /// So a state forwarded by this event cannot be matched by this same event.
                #[derive(Debug)]
                struct NElementSameStreamAdapter {
                    pre_processors: Vec<
                        Arc<Mutex<dyn crate::core::query::input::stream::state::PreStateProcessor>>,
                    >,
                    app_context:
                        Arc<crate::core::config::eventflux_app_context::EventFluxAppContext>,
                    query_context:
                        Arc<crate::core::config::eventflux_query_context::EventFluxQueryContext>,
                }

                impl NElementSameStreamAdapter {
                    fn new(
                        pre_processors: Vec<
                            Arc<
                                Mutex<
                                    dyn crate::core::query::input::stream::state::PreStateProcessor,
                                >,
                            >,
                        >,
                        app_context: Arc<
                            crate::core::config::eventflux_app_context::EventFluxAppContext,
                        >,
                        query_context: Arc<
                            crate::core::config::eventflux_query_context::EventFluxQueryContext,
                        >,
                    ) -> Self {
                        Self {
                            pre_processors,
                            app_context,
                            query_context,
                        }
                    }
                }

                impl Processor for NElementSameStreamAdapter {
                    fn process(&self, chunk: Option<Box<dyn ComplexEvent>>) {
                        for_each_stream_event(chunk, |stream_event| {
                            // Step 1. Update state on ALL processors FIRST, moving forwarded
                            // states from new_list to pending_list BEFORE this event is
                            // processed
                            for pre in &self.pre_processors {
                                pre.lock().unwrap().update_state();
                            }

                            // Step 2. Pass the event to each processor. Only those with
                            // pending states can match.
                            for pre in &self.pre_processors {
                                pre.lock()
                                    .unwrap()
                                    .process_and_return(Some(Box::new(stream_event.clone())));
                            }
                        });
                    }

                    fn next_processor(&self) -> Option<Arc<Mutex<dyn Processor>>> {
                        None // Output goes through the PostStateProcessor chain instead
                    }

                    fn set_next_processor(&mut self, _next: Option<Arc<Mutex<dyn Processor>>>) {
                        // Does nothing. Wiring goes through the PostStateProcessor chain.
                    }

                    fn clone_processor(
                        &self,
                        _ctx: &Arc<
                            crate::core::config::eventflux_query_context::EventFluxQueryContext,
                        >,
                    ) -> Box<dyn Processor> {
                        Box::new(NElementSameStreamAdapter {
                            pre_processors: self.pre_processors.clone(),
                            app_context: Arc::clone(&self.app_context),
                            query_context: Arc::clone(&self.query_context),
                        })
                    }

                    fn get_eventflux_app_context(
                        &self,
                    ) -> Arc<crate::core::config::eventflux_app_context::EventFluxAppContext>
                    {
                        Arc::clone(&self.app_context)
                    }

                    fn get_eventflux_query_context(
                        &self,
                    ) -> Arc<crate::core::config::eventflux_query_context::EventFluxQueryContext>
                    {
                        Arc::clone(&self.query_context)
                    }

                    fn get_processing_mode(&self) -> crate::core::query::processor::ProcessingMode {
                        crate::core::query::processor::ProcessingMode::DEFAULT
                    }

                    fn is_stateful(&self) -> bool {
                        true
                    }
                }

                /// One element of a pattern. Plain elements have min and max count 1.
                struct PatternElementInfo {
                    stream_id: String,
                    alias: Option<String>,
                    min_count: i32,
                    max_count: i32,
                    /// The element's filters, joined with AND. None when it has none.
                    filter: Option<ApiExpression>,
                    /// True when the element has a window or stream function handler,
                    /// which patterns do not support
                    has_unsupported_handler: bool,
                }

                /// Builds the element info for one pattern input stream
                fn element_info_from_stream(
                    single: &crate::query_api::execution::query::input::stream::single_input_stream::SingleInputStream,
                    min_count: i32,
                    max_count: i32,
                ) -> PatternElementInfo {
                    use crate::query_api::execution::query::input::handler::StreamHandler;

                    let mut filter: Option<ApiExpression> = None;
                    let mut has_unsupported_handler = false;
                    for handler in single.get_stream_handlers() {
                        match handler {
                            StreamHandler::Filter(f) => {
                                let next = f.filter_expression.clone();
                                filter = Some(match filter.take() {
                                    Some(prev) => ApiExpression::and(prev, next),
                                    None => next,
                                });
                            }
                            _ => has_unsupported_handler = true,
                        }
                    }

                    PatternElementInfo {
                        stream_id: single.get_stream_id_str().to_string(),
                        alias: single.get_stream_reference_id_str().map(|s| s.to_string()),
                        min_count,
                        max_count,
                        filter,
                        has_unsupported_handler,
                    }
                }

                /// Reads the element info from a Stream, Count, or Every around one of
                /// those. Returns None for any other StateElement.
                fn extract_element_info(se: &StateElement) -> Option<PatternElementInfo> {
                    match se {
                        StateElement::Stream(s) => {
                            Some(element_info_from_stream(s.get_single_input_stream(), 1, 1))
                        }
                        StateElement::Every(ev) => extract_element_info(&ev.state_element),
                        StateElement::Count(c) => Some(element_info_from_stream(
                            c.stream_state_element.get_single_input_stream(),
                            c.min_count,
                            c.max_count,
                        )),
                        _ => None,
                    }
                }

                /// Flattens a nested Next structure into its elements, in order.
                /// Pattern A -> B -> C -> D is stored as Next(A, Next(B, Next(C, D))) and
                /// gives [A, B, C, D]. Returns None if it holds a logical element.
                fn extract_all_sequence_elements(
                    se: &StateElement,
                ) -> Option<Vec<PatternElementInfo>> {
                    match se {
                        StateElement::Stream(_) | StateElement::Count(_) => {
                            extract_element_info(se).map(|info| vec![info])
                        }
                        StateElement::Every(ev) => extract_all_sequence_elements(&ev.state_element),
                        StateElement::Next(next_elem) => {
                            let mut elements =
                                extract_all_sequence_elements(&next_elem.state_element)?;
                            let next_elements =
                                extract_all_sequence_elements(&next_elem.next_state_element)?;
                            elements.extend(next_elements);
                            Some(elements)
                        }
                        _ => None, // Logical elements are handled separately
                    }
                }

                /// The two kinds of pattern this parser supports
                enum PatternType {
                    /// Sequence pattern (A -> B, A -> B -> C, etc.)
                    Sequence(Vec<PatternElementInfo>),
                    /// Logical pattern (A AND B, A OR B)
                    Logical {
                        left: PatternElementInfo,
                        right: PatternElementInfo,
                        is_and: bool,
                    },
                }

                /// Turns the state element into a PatternType. Returns None for shapes that
                /// are not supported, such as a logical element inside a sequence.
                fn parse_pattern_type(se: &StateElement) -> Option<PatternType> {
                    match se {
                        StateElement::Next(_) => {
                            extract_all_sequence_elements(se).map(PatternType::Sequence)
                        }
                        StateElement::Stream(_) | StateElement::Count(_) => {
                            // Single element pattern, unusual but valid
                            extract_element_info(se).map(|info| PatternType::Sequence(vec![info]))
                        }
                        StateElement::Every(ev) => parse_pattern_type(&ev.state_element),
                        StateElement::Logical(log) => {
                            let left = extract_element_info(&log.stream_state_element_1)?;
                            let right = extract_element_info(&log.stream_state_element_2)?;
                            let is_and = matches!(log.logical_type, ApiLogicalType::And);
                            Some(PatternType::Logical {
                                left,
                                right,
                                is_and,
                            })
                        }
                        _ => None,
                    }
                }

                let pattern_type = parse_pattern_type(state_stream.state_element.as_ref())
                    .ok_or_else(|| {
                        format!("Query '{query_name}': Unsupported pattern structure")
                    })?;

                let all_elements: Vec<&PatternElementInfo> = match &pattern_type {
                    PatternType::Sequence(elements) => elements.iter().collect(),
                    PatternType::Logical { left, right, .. } => vec![left, right],
                };

                // Metadata for every element. Each element's attributes are offset after the
                // ones before it, matching the flattened event the terminal builds. When two
                // elements read the same stream, the later one wins under the stream name, so
                // aliases are needed to tell them apart.
                let mut stream_meta_map = HashMap::new();
                let mut stream_positions_map: HashMap<String, i32> = HashMap::new();
                let mut total_attr_count = 0;
                let mut offset = 0;
                let mut element_defs: Vec<Arc<ApiStreamDefinition>> =
                    Vec::with_capacity(all_elements.len());

                for (idx, elem) in all_elements.iter().enumerate() {
                    let junction = stream_junction_map
                        .get(&elem.stream_id)
                        .ok_or_else(|| format!("Input stream '{}' not found", elem.stream_id))?
                        .clone();
                    let stream_def = junction.lock().unwrap().get_stream_definition();
                    let attr_len = stream_def.abstract_definition.attribute_list.len();

                    let mut meta = MetaStreamEvent::new_for_single_input(stream_def.clone());
                    if offset > 0 {
                        meta.apply_attribute_offset(offset);
                    }
                    let meta = Arc::new(meta);

                    stream_meta_map.insert(elem.stream_id.clone(), Arc::clone(&meta));
                    stream_positions_map.insert(elem.stream_id.clone(), idx as i32);

                    if let Some(ref alias) = elem.alias {
                        stream_meta_map.insert(alias.clone(), Arc::clone(&meta));
                        stream_positions_map.insert(alias.clone(), idx as i32);
                    }

                    offset += attr_len;
                    total_attr_count += attr_len;
                    element_defs.push(stream_def);
                }

                // Element filters, one per element in all_elements order. A sequence
                // filter may read earlier elements. The two sides of a logical pattern
                // fill in any order, so each side's filter reads only its own event.
                let is_logical = matches!(pattern_type, PatternType::Logical { .. });
                let mut element_filters: Vec<Option<StepCondition>> =
                    Vec::with_capacity(all_elements.len());
                for (idx, elem) in all_elements.iter().enumerate() {
                    if elem.has_unsupported_handler {
                        return Err(format!(
                            "Query '{query_name}': pattern element '{}' has a window or stream \
                             function, which patterns do not support. Only filters are allowed.",
                            elem.alias.as_deref().unwrap_or(&elem.stream_id)
                        ));
                    }
                    let Some(filter) = elem.filter.as_ref() else {
                        element_filters.push(None);
                        continue;
                    };
                    let first_source = if is_logical { idx } else { 0 };
                    let sources: Vec<PatternFilterSource<'_>> = (first_source..=idx)
                        .map(|i| PatternFilterSource {
                            alias: all_elements[i].alias.as_deref(),
                            stream_id: &all_elements[i].stream_id,
                            definition: Arc::clone(&element_defs[i]),
                            position: i as i32,
                        })
                        .collect();
                    element_filters.push(Some(build_pattern_element_filter(
                        filter,
                        &sources,
                        eventflux_app_context,
                        &eventflux_query_context,
                        &query_name,
                    )?));
                }

                let table_meta_map: HashMap<String, Arc<MetaStreamEvent>> = HashMap::new();
                let default_source = all_elements[0].stream_id.clone();

                // EVERY only counts when it wraps the whole pattern. Without it the
                // pattern matches once.
                let is_every =
                    matches!(state_stream.state_element.as_ref(), StateElement::Every(_));

                match &pattern_type {
                    PatternType::Sequence(elements) => {
                        // Sequence patterns are built with PatternChainBuilder
                        let state_type = match state_stream.state_type {
                            crate::query_api::execution::query::input::stream::state_input_stream::Type::Pattern => StateType::Pattern,
                            crate::query_api::execution::query::input::stream::state_input_stream::Type::Sequence => StateType::Sequence,
                        };

                        let mut builder = PCB::new(state_type);

                        for (elem, filter) in elements.iter().zip(&element_filters) {
                            builder.add_step(
                                PatternStepConfig::new(
                                    elem.alias.clone().unwrap_or_else(|| elem.stream_id.clone()),
                                    elem.stream_id.clone(),
                                    elem.min_count as usize,
                                    elem.max_count as usize,
                                )
                                .with_condition(filter.clone()),
                            );
                        }

                        // WITHIN, if given as a time, LONG or INT constant. Other constant
                        // kinds are ignored.
                        if let Some(within_time) = state_stream.within_time.as_ref().and_then(|c| match c.get_value() {
                            crate::query_api::expression::constant::ConstantValueWithFloat::Time(t) => Some(*t),
                            crate::query_api::expression::constant::ConstantValueWithFloat::Long(l) => Some(*l),
                            crate::query_api::expression::constant::ConstantValueWithFloat::Int(i) => Some(*i as i64),
                            _ => None,
                        }) {
                            builder.set_within(within_time);
                        }

                        if is_every {
                            builder.set_every(true);
                        }

                        let mut chain = builder
                            .build(
                                Arc::clone(eventflux_app_context),
                                Arc::clone(&eventflux_query_context),
                            )
                            .map_err(|e| {
                                format!("Query '{query_name}': Failed to build pattern chain: {e}")
                            })?;

                        chain.init();

                        // Stream definitions, one per element, for the event cloners
                        chain.setup_cloners(element_defs.clone());

                        let terminal = Arc::new(Mutex::new(TerminalPostStateProcessor::new(
                            elements.len() - 1,
                            total_attr_count,
                        )));

                        // The last post processor feeds the terminal
                        if let Some(last_post) = chain.post_processors.last() {
                            last_post.lock().unwrap().set_next_processor(
                                terminal.clone() as Arc<Mutex<dyn crate::core::query::input::stream::state::PostStateProcessor>>
                            );
                        }

                        // Group the pre processors by the stream they read
                        let mut stream_to_processors: HashMap<String, Vec<Arc<Mutex<dyn crate::core::query::input::stream::state::PreStateProcessor>>>> = HashMap::new();
                        for (idx, elem) in elements.iter().enumerate() {
                            if idx < chain.pre_processors.len() {
                                let pre = chain.pre_processors[idx].clone();
                                stream_to_processors
                                    .entry(elem.stream_id.clone())
                                    .or_default()
                                    .push(pre);
                            }
                        }

                        // One adapter per stream. A stream used by several elements gets the
                        // N element adapter so each event matches only one position.
                        for (stream_id, processors) in stream_to_processors {
                            let junction = stream_junction_map.get(&stream_id).unwrap().clone();
                            if processors.len() == 1 {
                                let adapter = Arc::new(Mutex::new(PreStateProcessorAdapter::new(
                                    processors[0].clone(),
                                    Arc::clone(eventflux_app_context),
                                    Arc::clone(&eventflux_query_context),
                                )));
                                junction.lock().unwrap().subscribe(adapter);
                            } else {
                                let n_adapter =
                                    Arc::new(Mutex::new(NElementSameStreamAdapter::new(
                                        processors.clone(),
                                        Arc::clone(eventflux_app_context),
                                        Arc::clone(&eventflux_query_context),
                                    )));
                                junction.lock().unwrap().subscribe(n_adapter);
                            }
                        }

                        n_element_terminal = Some(terminal);
                    }
                    PatternType::Logical {
                        left,
                        right,
                        is_and,
                    } => {
                        // Logical patterns subscribe their own processors below
                        is_logical_pattern = true;

                        // Logical patterns use a simple processor with a shared buffer
                        use crate::core::event::stream::stream_event_factory::StreamEventFactory;
                        use crate::core::event::value::AttributeValue;
                        use std::collections::VecDeque;

                        let first_junction = stream_junction_map
                            .get(&left.stream_id)
                            .ok_or_else(|| format!("Input stream '{}' not found", left.stream_id))?
                            .clone();
                        let second_junction = stream_junction_map
                            .get(&right.stream_id)
                            .ok_or_else(|| format!("Input stream '{}' not found", right.stream_id))?
                            .clone();
                        let first_len = element_defs[0].abstract_definition.attribute_list.len();
                        let second_len = element_defs[1].abstract_definition.attribute_list.len();

                        // Each side's filter runs on the side's own StreamEvent, so it may
                        // read only that event's columns
                        let side_filter = |idx: usize| -> Result<
                            Option<Arc<dyn ExpressionExecutor>>,
                            String,
                        > {
                            match &element_filters[idx] {
                                None => Ok(None),
                                Some(StepCondition::Event(filter)) => Ok(Some(Arc::clone(filter))),
                                Some(StepCondition::State(_)) => Err(format!(
                                    "Query '{query_name}': filter on AND/OR pattern element \
                                     '{}' may read only that element's own columns. Indexed \
                                     access such as e1[0].v is not supported there.",
                                    all_elements[idx]
                                        .alias
                                        .as_deref()
                                        .unwrap_or(&all_elements[idx].stream_id)
                                )),
                            }
                        };

                        // State shared by both sides of a logical pattern. Each side's
                        // filter runs before an event is kept. OR emits each event at once
                        // with NULLs for the other side. AND pairs an arriving event with
                        // the oldest waiting event that fits the other side. The output
                        // joins the first side's attributes, then the second side's, and
                        // takes the timestamp of the event that completed the match.
                        struct SharedLogicalState {
                            is_and: bool,
                            /// False without EVERY. The pattern then stops after its
                            /// first match.
                            is_every: bool,
                            /// True once a pattern without EVERY has matched
                            finished: bool,
                            /// AND only. Waiting events that fit only the first side,
                            /// only the second side, or both. At most one of the three
                            /// holds events at a time, because an arriving event pairs
                            /// with a waiting one whenever it can.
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

                        impl SharedLogicalState {
                            /// True when the event passes that side's filter, or the side
                            /// has none. NULL counts as false.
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

                            /// Takes one event that may fill the first side, the second
                            /// side, or both, and emits any match it completes. Each event
                            /// fills at most one side.
                            ///
                            /// OR gives the event to the first side it fits. AND pairs it
                            /// with the oldest waiting event that fits the other side, and
                            /// keeps it waiting when there is none. An event that fits both
                            /// sides waits undecided, so a later event can take either side
                            /// against it. For `e1=S[v > 0] AND e2=S[v > 100]`, 200 then 50
                            /// gives [50, 200].
                            fn route(
                                &mut self,
                                fits_first: bool,
                                fits_second: bool,
                                event: &StreamEvent,
                            ) {
                                if self.finished {
                                    return;
                                }
                                if !self.is_and {
                                    if fits_first {
                                        self.emit(Some(event), None, event.timestamp);
                                    } else if fits_second {
                                        self.emit(None, Some(event), event.timestamp);
                                    }
                                    return;
                                }
                                if fits_second {
                                    let waiting = self
                                        .first_only
                                        .pop_front()
                                        .or_else(|| self.either.pop_front());
                                    if let Some(first) = waiting {
                                        self.emit(Some(&first), Some(event), event.timestamp);
                                        return;
                                    }
                                }
                                if fits_first {
                                    let waiting = self
                                        .second_only
                                        .pop_front()
                                        .or_else(|| self.either.pop_front());
                                    if let Some(second) = waiting {
                                        self.emit(Some(event), Some(&second), event.timestamp);
                                        return;
                                    }
                                }
                                let wait_on = match (fits_first, fits_second) {
                                    (true, true) => &mut self.either,
                                    (true, false) => &mut self.first_only,
                                    (false, true) => &mut self.second_only,
                                    (false, false) => return,
                                };
                                wait_on.push_back(event.clone());
                            }

                            /// Sends one match downstream, with NULLs for a missing side.
                            /// Without EVERY this is the last match, so the waiting events
                            /// are dropped.
                            fn emit(
                                &mut self,
                                first: Option<&StreamEvent>,
                                second: Option<&StreamEvent>,
                                timestamp: i64,
                            ) {
                                let mut event = self.factory.new_instance();
                                event.timestamp = timestamp;
                                for i in 0..self.first_len {
                                    let val = first
                                        .and_then(|f| f.before_window_data.get(i).cloned())
                                        .unwrap_or(AttributeValue::Null);
                                    event.before_window_data[i] = val;
                                }
                                for j in 0..self.second_len {
                                    let val = second
                                        .and_then(|s| s.before_window_data.get(j).cloned())
                                        .unwrap_or(AttributeValue::Null);
                                    event.before_window_data[self.first_len + j] = val;
                                }
                                if let Some(ref next) = self.next_processor {
                                    if let Ok(proc) = next.lock() {
                                        proc.process(Some(Box::new(event)));
                                    }
                                }
                                if !self.is_every {
                                    self.finished = true;
                                    self.first_only.clear();
                                    self.second_only.clear();
                                    self.either.clear();
                                }
                            }
                        }

                        let shared_state = Arc::new(Mutex::new(SharedLogicalState {
                            is_and: *is_and,
                            is_every,
                            finished: false,
                            first_only: VecDeque::new(),
                            second_only: VecDeque::new(),
                            either: VecDeque::new(),
                            first_len,
                            second_len,
                            first_filter: side_filter(0)?,
                            second_filter: side_filter(1)?,
                            factory: StreamEventFactory::new(first_len + second_len, 0, 0),
                            next_processor: None,
                        }));

                        /// Which side a LogicalSideProcessor feeds
                        #[derive(Debug, Clone, Copy)]
                        enum LogicalSide {
                            First,
                            Second,
                            /// Both sides read this stream. Each event is routed to one.
                            SameStream,
                        }

                        // Subscribes to a stream and hands each of its StreamEvents to the
                        // shared state, which filters, buffers and produces output.
                        struct LogicalSideProcessor {
                            shared: Arc<Mutex<SharedLogicalState>>,
                            side: LogicalSide,
                            app_ctx: Arc<
                                crate::core::config::eventflux_app_context::EventFluxAppContext,
                            >,
                            query_ctx: Arc<
                                crate::core::config::eventflux_query_context::EventFluxQueryContext,
                            >,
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
                                let Ok(mut state) = self.shared.lock() else {
                                    return;
                                };
                                for_each_stream_event(chunk, |se| {
                                    let (fits_first, fits_second) = match self.side {
                                        LogicalSide::First => (state.passes(true, se), false),
                                        LogicalSide::Second => (false, state.passes(false, se)),
                                        LogicalSide::SameStream => {
                                            (state.passes(true, se), state.passes(false, se))
                                        }
                                    };
                                    state.route(fits_first, fits_second, se);
                                });
                            }

                            fn next_processor(&self) -> Option<Arc<Mutex<dyn Processor>>> {
                                self.shared
                                    .lock()
                                    .ok()
                                    .and_then(|s| s.next_processor.clone())
                            }

                            fn set_next_processor(
                                &mut self,
                                next: Option<Arc<Mutex<dyn Processor>>>,
                            ) {
                                if let Ok(mut state) = self.shared.lock() {
                                    state.next_processor = next;
                                }
                            }

                            fn clone_processor(
                                &self,
                                _ctx: &Arc<crate::core::config::eventflux_query_context::EventFluxQueryContext>,
                            ) -> Box<dyn Processor> {
                                Box::new(LogicalSideProcessor {
                                    shared: Arc::clone(&self.shared),
                                    side: self.side,
                                    app_ctx: Arc::clone(&self.app_ctx),
                                    query_ctx: Arc::clone(&self.query_ctx),
                                })
                            }

                            fn get_eventflux_app_context(
                                &self,
                            ) -> Arc<crate::core::config::eventflux_app_context::EventFluxAppContext>
                            {
                                Arc::clone(&self.app_ctx)
                            }

                            fn get_eventflux_query_context(
                                &self,
                            ) -> Arc<
                                crate::core::config::eventflux_query_context::EventFluxQueryContext,
                            > {
                                Arc::clone(&self.query_ctx)
                            }

                            fn get_processing_mode(
                                &self,
                            ) -> crate::core::query::processor::ProcessingMode
                            {
                                crate::core::query::processor::ProcessingMode::DEFAULT
                            }

                            fn is_stateful(&self) -> bool {
                                true
                            }
                        }

                        let new_side = |side: LogicalSide| -> Arc<Mutex<dyn Processor>> {
                            Arc::new(Mutex::new(LogicalSideProcessor {
                                shared: Arc::clone(&shared_state),
                                side,
                                app_ctx: Arc::clone(eventflux_app_context),
                                query_ctx: Arc::clone(&eventflux_query_context),
                            }))
                        };

                        // The output chain hangs off the shared state, so linking any one
                        // subscriber links them all
                        let head = if left.stream_id == right.stream_id {
                            let same = new_side(LogicalSide::SameStream);
                            first_junction.lock().unwrap().subscribe(same.clone());
                            same
                        } else {
                            let first_side = new_side(LogicalSide::First);
                            let second_side = new_side(LogicalSide::Second);
                            first_junction.lock().unwrap().subscribe(first_side.clone());
                            second_junction.lock().unwrap().subscribe(second_side);
                            first_side
                        };

                        link_processor(head);
                    }
                }

                ExpressionParserContext {
                    eventflux_app_context: Arc::clone(eventflux_app_context),
                    eventflux_query_context: Arc::clone(&eventflux_query_context),
                    stream_meta_map,
                    table_meta_map,
                    window_meta_map: HashMap::new(),
                    aggregation_meta_map: HashMap::new(),
                    state_meta_map: HashMap::new(),
                    stream_positions: stream_positions_map,
                    default_source,
                    query_name: &query_name,
                    is_mutation_context: false,
                }

                // All ApiInputStream variants are handled above
            }
        };

        // 5. Selector (projections)
        let api_selector = &api_query.selector; // Always present on query_api::Query
        let mut oaps = Vec::new();
        let mut output_attributes_for_def = Vec::new();

        for (idx, api_out_attr) in api_selector.selection_list.iter().enumerate() {
            let expr_exec = parse_expression(&api_out_attr.expression, &expr_parser_context)
                .map_err(|e| e.to_string())?;
            let oap = OutputAttributeProcessor::new(expr_exec);

            let attr_name = api_out_attr.rename.clone().unwrap_or_else(|| {
                // No AS name. A plain variable keeps its attribute name, as Java's
                // OutputAttribute(Variable) does. Anything else becomes "_col_<index>".
                if let ApiExpression::Variable(v) = &api_out_attr.expression {
                    v.attribute_name.clone()
                } else {
                    format!("_col_{idx}")
                }
            });
            output_attributes_for_def.push(ApiAttribute::new(attr_name, oap.get_return_type()));
            oaps.push(oap);
        }

        // Only checks that the query has a target. The value itself is not used.
        let _output_stream_id_from_query = api_query
            .output_stream
            .get_target_id() // output_stream is always present
            .ok_or_else(|| {
                format!("Query '{query_name}' must have a target output stream for INSERT INTO")
            })?;

        let mut temp_def =
            ApiStreamDefinition::new(format!("_internal_{query_name}_select_output"));
        for attr in output_attributes_for_def {
            temp_def.abstract_definition.attribute_list.push(attr);
        }
        let select_output_stream_def = Arc::new(temp_def);

        let having_executor = if let Some(expr) = &api_selector.having_expression {
            Some(parse_expression(expr, &expr_parser_context).map_err(|e| e.to_string())?)
        } else {
            None
        };

        let mut group_execs = Vec::new();
        for var in &api_selector.group_by_list {
            let expr = ApiExpression::Variable(var.clone());
            group_execs
                .push(parse_expression(&expr, &expr_parser_context).map_err(|e| e.to_string())?);
        }
        let group_by_key_generator = if group_execs.is_empty() {
            None
        } else {
            Some(GroupByKeyGenerator::new(group_execs))
        };

        let mut order_execs = Vec::new();
        let mut order_flags = Vec::new();
        for ob in &api_selector.order_by_list {
            let expr = ApiExpression::Variable(ob.get_variable().clone());
            order_execs
                .push(parse_expression(&expr, &expr_parser_context).map_err(|e| e.to_string())?);
            order_flags.push(*ob.get_order() == crate::query_api::execution::query::selection::order_by_attribute::Order::Asc);
        }
        let order_by_comparator = if order_execs.is_empty() {
            None
        } else {
            Some(OrderByEventComparator::new(order_execs, order_flags))
        };

        let select_processor = Arc::new(Mutex::new(SelectProcessor::new(
            api_selector,
            true,
            true,
            Arc::clone(eventflux_app_context),
            Arc::clone(&eventflux_query_context),
            oaps,
            select_output_stream_def,
            having_executor,
            group_by_key_generator,
            order_by_comparator,
            None,
        )));

        // WHERE on a join or pattern runs on the joined or matched event, right before
        // the selector. A single stream's WHERE is a Filter handler, added above. In every
        // input shape this filter lands in the right spot: after the join processor, after
        // the first side of a logical pattern, or as the chain head that the N element
        // pattern terminal feeds.
        if let Some(filter_expr) = input_stream_api.join_or_pattern_filter() {
            link_processor(build_filter_processor(filter_expr, &expr_parser_context)?);
        }

        link_processor(select_processor.clone());

        if let Some(rate) = api_query.get_output_rate() {
            if let crate::query_api::execution::query::output::ratelimit::OutputRateVariant::Events(ev, beh) = &rate.variant {
                let limiter = Arc::new(Mutex::new(OutputRateLimiter::new(
                    None,
                    Arc::clone(eventflux_app_context),
                    Arc::clone(&eventflux_query_context),
                    ev.event_count as usize,
                    *beh,
                )));
                link_processor(limiter);
            }
        }

        // 6. Output processor, chosen by the output action (for example
        // InsertIntoStreamProcessor)
        match &api_query.output_stream.action {
            crate::query_api::execution::query::output::output_stream::OutputStreamAction::InsertInto(insert_action) => {
                // Look the target up as a TABLE, then a STREAM, then an AGGREGATION, so
                // INSERT INTO uses the processor for the target's real kind
                if let Some(table) = eventflux_app_context.get_eventflux_context().get_table(&insert_action.target_id) {
                    let insert_processor = Arc::new(Mutex::new(
                        crate::core::query::output::InsertIntoTableProcessor::new(
                            table,
                            Arc::clone(eventflux_app_context),
                            Arc::clone(&eventflux_query_context),
                        ),
                    ));
                    link_processor(insert_processor);
                } else if let Some(target_junction) = stream_junction_map.get(&insert_action.target_id) {
                    let insert_processor = Arc::new(Mutex::new(InsertIntoStreamProcessor::new(
                        target_junction.clone(),
                        Arc::clone(eventflux_app_context),
                        Arc::clone(&eventflux_query_context),
                    )));
                    link_processor(insert_processor);
                } else if let Some(agg) = aggregation_map.get(&insert_action.target_id) {
                    let insert_processor = Arc::new(Mutex::new(
                        crate::core::query::output::InsertIntoAggregationProcessor::new(
                            Arc::clone(agg),
                            Arc::clone(eventflux_app_context),
                            Arc::clone(&eventflux_query_context),
                        ),
                    ));
                    link_processor(insert_processor);
                } else {
                    return Err(format!(
                        "Output target '{}' not found for query '{}'",
                        insert_action.target_id, query_name
                    ));
                }
            }
            crate::query_api::execution::query::output::output_stream::OutputStreamAction::Update(update_action) => {
                if let Some(table) = eventflux_app_context.get_eventflux_context().get_table(&update_action.target_id) {
                    // Table definition, used to build table metadata for expression parsing
                    let table_def = table_def_map
                        .get(&update_action.target_id)
                        .ok_or_else(|| format!("Table definition '{}' not found", update_action.target_id))?
                        .clone();

                    let table_stream_def = Arc::new(
                        crate::query_api::definition::stream_definition::StreamDefinition {
                            abstract_definition: table_def.abstract_definition.clone(),
                            with_config: None,
                        },
                    );
                    let table_meta = MetaStreamEvent::new_for_single_input(table_stream_def);

                    // Mutation context with both stream and table metadata. The source stream
                    // is position 0 and the target table is position 1.
                    let mut mutation_table_meta_map = expr_parser_context.table_meta_map.clone();
                    let table_meta_arc = Arc::new(table_meta);
                    mutation_table_meta_map.insert(update_action.target_id.clone(), Arc::clone(&table_meta_arc));
                    let mut mutation_stream_positions = expr_parser_context.stream_positions.clone();
                    mutation_stream_positions.insert(update_action.target_id.clone(), 1);

                    // Target alias, if any, such as "s" in "UPDATE stockTable AS s"
                    if let Some(ref target_alias) = update_action.target_alias {
                        mutation_table_meta_map.insert(target_alias.clone(), Arc::clone(&table_meta_arc));
                        mutation_stream_positions.insert(target_alias.clone(), 1);
                    }

                    let mut mutation_stream_meta_map = HashMap::new();

                    // Register the source stream under its alias if it has one, otherwise
                    // under its name. Standard SQL requires the alias once one is given, so
                    // the alias replaces the name rather than adding to it. Only the first
                    // entry of stream_meta_map is used, so this assumes a single source.
                    if let Some((original_name, source_meta)) = expr_parser_context.stream_meta_map.iter().next() {
                        if let Some(ref source_alias) = update_action.source_alias {
                            mutation_stream_meta_map.insert(source_alias.clone(), Arc::clone(source_meta));
                            mutation_stream_positions.insert(source_alias.clone(), 0);
                        } else {
                            mutation_stream_meta_map.insert(original_name.clone(), Arc::clone(source_meta));
                        }
                    }

                    // Unqualified columns default to the target table, as in standard SQL
                    // UPDATE. For example SET price = newPrice means
                    // SET stockTable.price = updateStream.newPrice.
                    let mutation_ctx = ExpressionParserContext {
                        eventflux_app_context: Arc::clone(eventflux_app_context),
                        eventflux_query_context: Arc::clone(&eventflux_query_context),
                        stream_meta_map: mutation_stream_meta_map,
                        table_meta_map: mutation_table_meta_map,
                        window_meta_map: expr_parser_context.window_meta_map.clone(),
                        aggregation_meta_map: expr_parser_context.aggregation_meta_map.clone(),
                        state_meta_map: expr_parser_context.state_meta_map.clone(),
                        stream_positions: mutation_stream_positions,
                        default_source: update_action.target_id.clone(),
                        query_name: &query_name,
                        is_mutation_context: true,
                    };

                    // Condition that picks the rows each stream event updates
                    let condition_executor = parse_expression(&update_action.on_update_expression, &mutation_ctx)
                        .map_err(|e| format!("Failed to parse UPDATE condition: {}", e))?;

                    // SET value expressions and their table column indexes. Empty when there
                    // is no SET clause.
                    let (set_value_executors, set_column_indices): (Vec<Box<dyn crate::core::executor::expression_executor::ExpressionExecutor>>, Vec<usize>) =
                        if let Some(ref update_set) = update_action.update_set_clause {
                            let mut executors = Vec::new();
                            let mut indices = Vec::new();
                            let table_attrs = table_def.abstract_definition.get_attribute_list();
                            for set_attr in &update_set.set_attributes {
                                let exec = parse_expression(&set_attr.value_to_set, &mutation_ctx)
                                    .map_err(|e| format!("Failed to parse SET value: {}", e))?;
                                executors.push(exec);

                                let col_name = set_attr.table_column.get_attribute_name();
                                if let Some(col_idx) = table_attrs.iter().position(|a| a.get_name() == col_name) {
                                    indices.push(col_idx);
                                } else {
                                    return Err(format!(
                                        "SET column '{}' not found in table '{}'",
                                        col_name, update_action.target_id
                                    ));
                                }
                            }
                            (executors, indices)
                        } else {
                            (Vec::new(), Vec::new())
                        };

                    let update_processor = Arc::new(Mutex::new(
                        crate::core::query::output::UpdateTableProcessor::new_with_expression(
                            table,
                            Arc::clone(eventflux_app_context),
                            Arc::clone(&eventflux_query_context),
                            condition_executor,
                            set_value_executors,
                            set_column_indices,
                        ),
                    ));
                    link_processor(update_processor);
                } else {
                    return Err(format!(
                        "Update target '{}' not found for query '{}'",
                        update_action.target_id, query_name
                    ));
                }
            }
            crate::query_api::execution::query::output::output_stream::OutputStreamAction::Delete(delete_action) => {
                if let Some(table) = eventflux_app_context.get_eventflux_context().get_table(&delete_action.target_id) {
                    // Table definition, used to build table metadata for expression parsing
                    let table_def = table_def_map
                        .get(&delete_action.target_id)
                        .ok_or_else(|| format!("Table definition '{}' not found", delete_action.target_id))?
                        .clone();

                    let table_stream_def = Arc::new(
                        crate::query_api::definition::stream_definition::StreamDefinition {
                            abstract_definition: table_def.abstract_definition.clone(),
                            with_config: None,
                        },
                    );
                    let table_meta = MetaStreamEvent::new_for_single_input(table_stream_def);

                    // Mutation context with both stream and table metadata. The source stream
                    // is position 0 and the target table is position 1.
                    let mut mutation_table_meta_map = expr_parser_context.table_meta_map.clone();
                    let table_meta_arc = Arc::new(table_meta);
                    mutation_table_meta_map.insert(delete_action.target_id.clone(), Arc::clone(&table_meta_arc));
                    let mut mutation_stream_positions = expr_parser_context.stream_positions.clone();
                    mutation_stream_positions.insert(delete_action.target_id.clone(), 1);

                    // Target alias, if any, such as "s" in "DELETE FROM stockTable AS s"
                    if let Some(ref target_alias) = delete_action.target_alias {
                        mutation_table_meta_map.insert(target_alias.clone(), Arc::clone(&table_meta_arc));
                        mutation_stream_positions.insert(target_alias.clone(), 1);
                    }

                    let mut mutation_stream_meta_map = HashMap::new();

                    // Register the source stream under its alias if it has one, otherwise
                    // under its name. Standard SQL requires the alias once one is given, so
                    // the alias replaces the name rather than adding to it. Only the first
                    // entry of stream_meta_map is used, so this assumes a single source.
                    if let Some((original_name, source_meta)) = expr_parser_context.stream_meta_map.iter().next() {
                        if let Some(ref source_alias) = delete_action.source_alias {
                            mutation_stream_meta_map.insert(source_alias.clone(), Arc::clone(source_meta));
                            mutation_stream_positions.insert(source_alias.clone(), 0);
                        } else {
                            mutation_stream_meta_map.insert(original_name.clone(), Arc::clone(source_meta));
                        }
                    }

                    // Unqualified columns default to the target table, as in standard SQL
                    // DELETE
                    let mutation_ctx = ExpressionParserContext {
                        eventflux_app_context: Arc::clone(eventflux_app_context),
                        eventflux_query_context: Arc::clone(&eventflux_query_context),
                        stream_meta_map: mutation_stream_meta_map,
                        table_meta_map: mutation_table_meta_map,
                        window_meta_map: expr_parser_context.window_meta_map.clone(),
                        aggregation_meta_map: expr_parser_context.aggregation_meta_map.clone(),
                        state_meta_map: expr_parser_context.state_meta_map.clone(),
                        stream_positions: mutation_stream_positions,
                        default_source: delete_action.target_id.clone(),
                        query_name: &query_name,
                        is_mutation_context: true,
                    };

                    // Condition that picks the rows each stream event deletes
                    let condition_executor = parse_expression(&delete_action.on_delete_expression, &mutation_ctx)
                        .map_err(|e| format!("Failed to parse DELETE condition: {}", e))?;

                    let delete_processor = Arc::new(Mutex::new(
                        crate::core::query::output::DeleteTableProcessor::new_with_expression(
                            table,
                            Arc::clone(eventflux_app_context),
                            Arc::clone(&eventflux_query_context),
                            condition_executor,
                        ),
                    ));
                    link_processor(delete_processor);
                } else {
                    return Err(format!(
                        "Delete target '{}' not found for query '{}'",
                        delete_action.target_id, query_name
                    ));
                }
            }
            crate::query_api::execution::query::output::output_stream::OutputStreamAction::UpdateOrInsert(upsert_action) => {
                if let Some(table) = eventflux_app_context.get_eventflux_context().get_table(&upsert_action.target_id) {
                    // Table definition, used to build table metadata for expression parsing
                    let table_def = table_def_map
                        .get(&upsert_action.target_id)
                        .ok_or_else(|| format!("Table definition '{}' not found", upsert_action.target_id))?
                        .clone();

                    let table_stream_def = Arc::new(
                        crate::query_api::definition::stream_definition::StreamDefinition {
                            abstract_definition: table_def.abstract_definition.clone(),
                            with_config: None,
                        },
                    );
                    let table_meta = MetaStreamEvent::new_for_single_input(table_stream_def);

                    // Mutation context with both stream and table metadata. The source stream
                    // is position 0 and the target table is position 1.
                    let mut mutation_table_meta_map = expr_parser_context.table_meta_map.clone();
                    let table_meta_arc = Arc::new(table_meta);
                    mutation_table_meta_map.insert(upsert_action.target_id.clone(), Arc::clone(&table_meta_arc));
                    let mut mutation_stream_positions = expr_parser_context.stream_positions.clone();
                    mutation_stream_positions.insert(upsert_action.target_id.clone(), 1);

                    // Target alias, if any. Kept for a future "UPSERT INTO table AS t".
                    if let Some(ref target_alias) = upsert_action.target_alias {
                        mutation_table_meta_map.insert(target_alias.clone(), Arc::clone(&table_meta_arc));
                        mutation_stream_positions.insert(target_alias.clone(), 1);
                    }

                    let mut mutation_stream_meta_map = HashMap::new();

                    // Register the source stream under its alias if it has one, otherwise
                    // under its name. Standard SQL requires the alias once one is given, so
                    // the alias replaces the name rather than adding to it. Only the first
                    // entry of stream_meta_map is used, so this assumes a single source.
                    if let Some((original_name, source_meta)) = expr_parser_context.stream_meta_map.iter().next() {
                        if let Some(ref source_alias) = upsert_action.source_alias {
                            mutation_stream_meta_map.insert(source_alias.clone(), Arc::clone(source_meta));
                            mutation_stream_positions.insert(source_alias.clone(), 0);
                        } else {
                            mutation_stream_meta_map.insert(original_name.clone(), Arc::clone(source_meta));
                        }
                    }

                    // Unqualified columns default to the target table, as in standard SQL
                    // UPSERT
                    let mutation_ctx = ExpressionParserContext {
                        eventflux_app_context: Arc::clone(eventflux_app_context),
                        eventflux_query_context: Arc::clone(&eventflux_query_context),
                        stream_meta_map: mutation_stream_meta_map,
                        table_meta_map: mutation_table_meta_map,
                        window_meta_map: expr_parser_context.window_meta_map.clone(),
                        aggregation_meta_map: expr_parser_context.aggregation_meta_map.clone(),
                        state_meta_map: expr_parser_context.state_meta_map.clone(),
                        stream_positions: mutation_stream_positions,
                        default_source: upsert_action.target_id.clone(),
                        query_name: &query_name,
                        is_mutation_context: true,
                    };

                    // ON condition that decides between update and insert
                    let condition_executor = parse_expression(&upsert_action.on_update_expression, &mutation_ctx)
                        .map_err(|e| format!("Failed to parse UPSERT ON condition: {}", e))?;

                    // SET value expressions and their table column indexes, for a partial
                    // update. Empty when there is no SET clause.
                    let (set_value_executors, set_column_indices): (Vec<Box<dyn crate::core::executor::expression_executor::ExpressionExecutor>>, Vec<usize>) =
                        if let Some(ref update_set) = upsert_action.update_set_clause {
                            let mut executors = Vec::new();
                            let mut indices = Vec::new();
                            let table_attrs = table_def.abstract_definition.get_attribute_list();
                            for set_attr in &update_set.set_attributes {
                                let exec = parse_expression(&set_attr.value_to_set, &mutation_ctx)
                                    .map_err(|e| format!("Failed to parse SET value: {}", e))?;
                                executors.push(exec);

                                let col_name = set_attr.table_column.get_attribute_name();
                                if let Some(col_idx) = table_attrs.iter().position(|a| a.get_name() == col_name) {
                                    indices.push(col_idx);
                                } else {
                                    return Err(format!(
                                        "SET column '{}' not found in table '{}'",
                                        col_name, upsert_action.target_id
                                    ));
                                }
                            }
                            (executors, indices)
                        } else {
                            (Vec::new(), Vec::new())
                        };

                    let upsert_processor = Arc::new(Mutex::new(
                        crate::core::query::output::UpsertTableProcessor::new(
                            table,
                            Arc::clone(eventflux_app_context),
                            Arc::clone(&eventflux_query_context),
                            condition_executor,
                            set_value_executors,
                            set_column_indices,
                        ),
                    ));
                    link_processor(upsert_processor);
                } else {
                    return Err(format!(
                        "Upsert target '{}' not found for query '{}'",
                        upsert_action.target_id, query_name
                    ));
                }
            }
            _ => return Err(format!("Query '{query_name}': Only INSERT INTO, UPDATE, DELETE, UPSERT outputs supported for now.")),
        }

        // For N element patterns, the terminal feeds the processor chain head. This is the
        // link from the PostStateProcessor chain to the Processor chain.
        if let Some(ref terminal) = n_element_terminal {
            if let Some(ref head) = processor_chain_head {
                terminal
                    .lock()
                    .unwrap()
                    .set_output_processor(Arc::clone(head));
            }
        }

        // 7. QueryRuntime
        let mut query_runtime = QueryRuntime::new_with_context(
            query_name.clone(),
            Arc::new(api_query.clone()),
            Arc::clone(&eventflux_query_context),
        );
        query_runtime.processor_chain_head = processor_chain_head;

        // 8. Subscribe the chain head to the default source junction.
        // Skipped for N element patterns, where the terminal feeds the chain, and for logical
        // patterns, which subscribe their own processors to the junctions.
        if n_element_terminal.is_none() && !is_logical_pattern {
            if let Some(head_proc_arc) = &query_runtime.processor_chain_head {
                if let Some(junction) = stream_junction_map.get(&expr_parser_context.default_source)
                {
                    junction
                        .lock()
                        .expect("Input junction Mutex poisoned")
                        .subscribe(Arc::clone(head_proc_arc));
                }
            }
        }

        Ok(query_runtime)
    }
}
