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

use super::attribute_function::AttributeFunction;
use super::case::{Case, WhenClause};
use super::cast::Cast;
use super::condition::{And, Compare, CompareOperator, InOp, IsNull, Not, Or};
use super::constant::{Constant, TimeUtil as ConstantTimeUtil};
use super::indexed_variable::IndexedVariable;
use super::math::{Add, Divide, ModOp, Multiply, Subtract};
use super::variable::Variable;
use crate::query_api::definition::attribute::Type as AttributeType;

/// Any expression in an EventFlux query. Larger node types are boxed.
#[derive(Clone, Debug, PartialEq)]
pub enum Expression {
    Constant(Constant),
    Variable(Variable),
    IndexedVariable(Box<IndexedVariable>),
    AttributeFunction(Box<AttributeFunction>),
    Add(Box<Add>),
    Subtract(Box<Subtract>),
    Multiply(Box<Multiply>),
    Divide(Box<Divide>),
    Mod(Box<ModOp>),
    And(Box<And>),
    Or(Box<Or>),
    Not(Box<Not>),
    Compare(Box<Compare>),
    In(Box<InOp>),
    IsNull(Box<IsNull>),
    Case(Box<Case>),
    Cast(Box<Cast>),
}

// Factory functions. Each builds the node and wraps it in the matching variant.
impl Expression {
    // Constants
    pub fn value_string(value: String) -> Self {
        Expression::Constant(Constant::string(value))
    }
    pub fn value_int(value: i32) -> Self {
        Expression::Constant(Constant::int(value))
    }
    pub fn value_long(value: i64) -> Self {
        Expression::Constant(Constant::long(value))
    }
    pub fn value_double(value: f64) -> Self {
        Expression::Constant(Constant::double(value))
    }
    pub fn value_float(value: f32) -> Self {
        Expression::Constant(Constant::float(value))
    }
    pub fn value_bool(value: bool) -> Self {
        Expression::Constant(Constant::bool(value))
    }
    pub fn value_null() -> Self {
        Expression::Constant(Constant::null())
    }

    // Variable
    pub fn variable(attribute_name: String) -> Self {
        Expression::Variable(Variable::new(attribute_name))
    }

    // Indexed access into a pattern event list, as in e[0].attr or e[last].attr.
    // The stream is only set when both stream_id and stream_index are Some. If just one
    // is given, it is dropped.
    pub fn indexed_variable_with_index(
        attribute_name: String,
        index: usize,
        stream_id: Option<String>,
        stream_index: Option<i32>,
    ) -> Self {
        let mut var = IndexedVariable::new_with_index(attribute_name, index);
        if let (Some(sid), Some(sidx)) = (stream_id, stream_index) {
            var = var.of_stream_with_index(sid, sidx);
        }
        Expression::IndexedVariable(Box::new(var))
    }

    pub fn indexed_variable_with_last(
        attribute_name: String,
        stream_id: Option<String>,
        stream_index: Option<i32>,
    ) -> Self {
        let mut var = IndexedVariable::new_with_last(attribute_name);
        if let (Some(sid), Some(sidx)) = (stream_id, stream_index) {
            var = var.of_stream_with_index(sid, sidx);
        }
        Expression::IndexedVariable(Box::new(var))
    }

    // AttributeFunction
    pub fn function(namespace: Option<String>, name: String, params: Vec<Expression>) -> Self {
        Expression::AttributeFunction(Box::new(AttributeFunction::new(namespace, name, params)))
    }
    pub fn function_no_ns(name: String, params: Vec<Expression>) -> Self {
        Expression::AttributeFunction(Box::new(AttributeFunction::new(None, name, params)))
    }

    // Math
    #[allow(clippy::should_implement_trait)]
    pub fn add(left: Expression, right: Expression) -> Self {
        Expression::Add(Box::new(Add::new(left, right)))
    }
    pub fn subtract(left: Expression, right: Expression) -> Self {
        Expression::Subtract(Box::new(Subtract::new(left, right)))
    }
    pub fn multiply(left: Expression, right: Expression) -> Self {
        Expression::Multiply(Box::new(Multiply::new(left, right)))
    }
    pub fn divide(left: Expression, right: Expression) -> Self {
        Expression::Divide(Box::new(Divide::new(left, right)))
    }
    pub fn modulus(left: Expression, right: Expression) -> Self {
        Expression::Mod(Box::new(ModOp::new(left, right)))
    }

    // Condition
    pub fn compare(left: Expression, op: CompareOperator, right: Expression) -> Self {
        Expression::Compare(Box::new(Compare::new(left, op, right)))
    }
    pub fn and(left: Expression, right: Expression) -> Self {
        Expression::And(Box::new(And::new(left, right)))
    }
    pub fn or(left: Expression, right: Expression) -> Self {
        Expression::Or(Box::new(Or::new(left, right)))
    }
    #[allow(clippy::should_implement_trait)]
    pub fn not(expr: Expression) -> Self {
        Expression::Not(Box::new(Not::new(expr)))
    }

    pub fn in_op(expr: Expression, source_id: String) -> Self {
        Expression::In(Box::new(InOp::new(expr, source_id)))
    }

    pub fn is_null(expr: Expression) -> Self {
        Expression::IsNull(Box::new(IsNull::new_with_expression(expr)))
    }
    pub fn is_null_stream(
        stream_id: String,
        stream_index: Option<i32>,
        is_inner: bool,
        is_fault: bool,
    ) -> Self {
        Expression::IsNull(Box::new(IsNull::new_with_stream_details(
            stream_id,
            stream_index,
            is_inner,
            is_fault,
        )))
    }

    // CASE expression
    pub fn case(
        operand: Option<Expression>,
        when_clauses: Vec<WhenClause>,
        else_result: Expression,
    ) -> Self {
        Expression::Case(Box::new(Case::new(
            operand.map(Box::new),
            when_clauses,
            Box::new(else_result),
        )))
    }

    // CAST expression
    pub fn cast(expression: Expression, target_type: AttributeType) -> Self {
        Expression::Cast(Box::new(Cast::new(expression, target_type)))
    }

    // Time constants. Each returns a Time constant in milliseconds.
    pub fn time_millisec(val: i64) -> Self {
        Expression::Constant(ConstantTimeUtil::millisec(val))
    }
    pub fn time_sec(val: i64) -> Self {
        Expression::Constant(ConstantTimeUtil::sec(val))
    }
    pub fn time_minute(val: i64) -> Self {
        Expression::Constant(ConstantTimeUtil::minute(val))
    }
    pub fn time_hour(val: i64) -> Self {
        Expression::Constant(ConstantTimeUtil::hour(val))
    }
    pub fn time_day(val: i64) -> Self {
        Expression::Constant(ConstantTimeUtil::day(val))
    }
    pub fn time_week(val: i64) -> Self {
        Expression::Constant(ConstantTimeUtil::week(val))
    }
    pub fn time_month(val: i64) -> Self {
        Expression::Constant(ConstantTimeUtil::month(val))
    }
    pub fn time_year(val: i64) -> Self {
        Expression::Constant(ConstantTimeUtil::year(val))
    }
}

// Read and write the query positions held by whichever node this is.
impl Expression {
    pub fn get_query_context_start_index(&self) -> Option<(i32, i32)> {
        match self {
            Expression::Constant(c) => c.eventflux_element.query_context_start_index,
            Expression::Variable(v) => v.eventflux_element.query_context_start_index,
            Expression::IndexedVariable(iv) => iv.eventflux_element.query_context_start_index,
            Expression::AttributeFunction(af) => af.eventflux_element.query_context_start_index,
            Expression::Add(a) => a.eventflux_element.query_context_start_index,
            Expression::Subtract(s) => s.eventflux_element.query_context_start_index,
            Expression::Multiply(m) => m.eventflux_element.query_context_start_index,
            Expression::Divide(d) => d.eventflux_element.query_context_start_index,
            Expression::Mod(m) => m.eventflux_element.query_context_start_index,
            Expression::And(a) => a.eventflux_element.query_context_start_index,
            Expression::Or(o) => o.eventflux_element.query_context_start_index,
            Expression::Not(n) => n.eventflux_element.query_context_start_index,
            Expression::Compare(c) => c.eventflux_element.query_context_start_index,
            Expression::In(i) => i.eventflux_element.query_context_start_index,
            Expression::IsNull(i) => i.eventflux_element.query_context_start_index,
            Expression::Case(c) => c.eventflux_element.query_context_start_index,
            Expression::Cast(c) => c.eventflux_element.query_context_start_index,
        }
    }

    pub fn set_query_context_start_index(&mut self, index: Option<(i32, i32)>) {
        match self {
            Expression::Constant(c) => c.eventflux_element.query_context_start_index = index,
            Expression::Variable(v) => v.eventflux_element.query_context_start_index = index,
            Expression::IndexedVariable(iv) => {
                iv.eventflux_element.query_context_start_index = index
            }
            Expression::AttributeFunction(af) => {
                af.eventflux_element.query_context_start_index = index
            }
            Expression::Add(a) => a.eventflux_element.query_context_start_index = index,
            Expression::Subtract(s) => s.eventflux_element.query_context_start_index = index,
            Expression::Multiply(m) => m.eventflux_element.query_context_start_index = index,
            Expression::Divide(d) => d.eventflux_element.query_context_start_index = index,
            Expression::Mod(m) => m.eventflux_element.query_context_start_index = index,
            Expression::And(a) => a.eventflux_element.query_context_start_index = index,
            Expression::Or(o) => o.eventflux_element.query_context_start_index = index,
            Expression::Not(n) => n.eventflux_element.query_context_start_index = index,
            Expression::Compare(c) => c.eventflux_element.query_context_start_index = index,
            Expression::In(i) => i.eventflux_element.query_context_start_index = index,
            Expression::IsNull(i) => i.eventflux_element.query_context_start_index = index,
            Expression::Case(c) => c.eventflux_element.query_context_start_index = index,
            Expression::Cast(c) => c.eventflux_element.query_context_start_index = index,
        }
    }

    pub fn get_query_context_end_index(&self) -> Option<(i32, i32)> {
        match self {
            Expression::Constant(c) => c.eventflux_element.query_context_end_index,
            Expression::Variable(v) => v.eventflux_element.query_context_end_index,
            Expression::IndexedVariable(iv) => iv.eventflux_element.query_context_end_index,
            Expression::AttributeFunction(af) => af.eventflux_element.query_context_end_index,
            Expression::Add(a) => a.eventflux_element.query_context_end_index,
            Expression::Subtract(s) => s.eventflux_element.query_context_end_index,
            Expression::Multiply(m) => m.eventflux_element.query_context_end_index,
            Expression::Divide(d) => d.eventflux_element.query_context_end_index,
            Expression::Mod(m) => m.eventflux_element.query_context_end_index,
            Expression::And(a) => a.eventflux_element.query_context_end_index,
            Expression::Or(o) => o.eventflux_element.query_context_end_index,
            Expression::Not(n) => n.eventflux_element.query_context_end_index,
            Expression::Compare(c) => c.eventflux_element.query_context_end_index,
            Expression::In(i) => i.eventflux_element.query_context_end_index,
            Expression::IsNull(i) => i.eventflux_element.query_context_end_index,
            Expression::Case(c) => c.eventflux_element.query_context_end_index,
            Expression::Cast(c) => c.eventflux_element.query_context_end_index,
        }
    }

    pub fn set_query_context_end_index(&mut self, index: Option<(i32, i32)>) {
        match self {
            Expression::Constant(c) => c.eventflux_element.query_context_end_index = index,
            Expression::Variable(v) => v.eventflux_element.query_context_end_index = index,
            Expression::IndexedVariable(iv) => iv.eventflux_element.query_context_end_index = index,
            Expression::AttributeFunction(af) => {
                af.eventflux_element.query_context_end_index = index
            }
            Expression::Add(a) => a.eventflux_element.query_context_end_index = index,
            Expression::Subtract(s) => s.eventflux_element.query_context_end_index = index,
            Expression::Multiply(m) => m.eventflux_element.query_context_end_index = index,
            Expression::Divide(d) => d.eventflux_element.query_context_end_index = index,
            Expression::Mod(m) => m.eventflux_element.query_context_end_index = index,
            Expression::And(a) => a.eventflux_element.query_context_end_index = index,
            Expression::Or(o) => o.eventflux_element.query_context_end_index = index,
            Expression::Not(n) => n.eventflux_element.query_context_end_index = index,
            Expression::Compare(c) => c.eventflux_element.query_context_end_index = index,
            Expression::In(i) => i.eventflux_element.query_context_end_index = index,
            Expression::IsNull(i) => i.eventflux_element.query_context_end_index = index,
            Expression::Case(c) => c.eventflux_element.query_context_end_index = index,
            Expression::Cast(c) => c.eventflux_element.query_context_end_index = index,
        }
    }
}

impl Expression {
    /// Whether this node or any node below it matches `pred`. Visits parents before
    /// their children and stops at the first match.
    pub fn any_node(&self, pred: &dyn Fn(&Expression) -> bool) -> bool {
        pred(self)
            || self
                .children()
                .into_iter()
                .any(|child| child.any_node(pred))
    }

    /// Point every column reference to stream or alias `from` at `to` instead, in this
    /// node and every node below it.
    pub fn rename_stream(&mut self, from: &str, to: &str) {
        match self {
            Expression::Variable(v) if v.stream_id.as_deref() == Some(from) => {
                v.stream_id = Some(to.to_string());
            }
            Expression::IndexedVariable(iv) if iv.stream_id.as_deref() == Some(from) => {
                iv.stream_id = Some(to.to_string());
            }
            _ => {}
        }
        for child in self.children_mut() {
            child.rename_stream(from, to);
        }
    }

    /// Call `f` on this node and then on every node below it, left to right.
    ///
    /// `f` may change a node in place. The walk then goes into the children the node
    /// has after the change.
    pub fn for_each_node_mut(&mut self, f: &mut dyn FnMut(&mut Expression)) {
        f(self);
        for child in self.children_mut() {
            child.for_each_node_mut(f);
        }
    }

    /// The direct child expressions of this node, left to right.
    fn children(&self) -> Vec<&Expression> {
        match self {
            Expression::Constant(_) | Expression::Variable(_) | Expression::IndexedVariable(_) => {
                Vec::new()
            }
            Expression::AttributeFunction(f) => f.parameters.iter().collect(),
            Expression::Add(a) => vec![&a.left_value, &a.right_value],
            Expression::Subtract(s) => vec![&s.left_value, &s.right_value],
            Expression::Multiply(m) => vec![&m.left_value, &m.right_value],
            Expression::Divide(d) => vec![&d.left_value, &d.right_value],
            Expression::Mod(m) => vec![&m.left_value, &m.right_value],
            Expression::And(a) => vec![&a.left_expression, &a.right_expression],
            Expression::Or(o) => vec![&o.left_expression, &o.right_expression],
            Expression::Compare(c) => vec![&c.left_expression, &c.right_expression],
            Expression::Not(n) => vec![&n.expression],
            Expression::In(i) => vec![&i.expression],
            Expression::IsNull(i) => i.expression.iter().map(|e| &**e).collect(),
            Expression::Cast(c) => vec![&c.expression],
            Expression::Case(c) => c
                .operand
                .iter()
                .map(|e| &**e)
                .chain(
                    c.when_clauses
                        .iter()
                        .flat_map(|w| [&*w.condition, &*w.result]),
                )
                .chain(std::iter::once(&*c.else_result))
                .collect(),
        }
    }

    /// The direct child expressions of this node, left to right, for changing them.
    fn children_mut(&mut self) -> Vec<&mut Expression> {
        match self {
            Expression::Constant(_) | Expression::Variable(_) | Expression::IndexedVariable(_) => {
                Vec::new()
            }
            Expression::AttributeFunction(f) => f.parameters.iter_mut().collect(),
            Expression::Add(a) => vec![&mut a.left_value, &mut a.right_value],
            Expression::Subtract(s) => vec![&mut s.left_value, &mut s.right_value],
            Expression::Multiply(m) => vec![&mut m.left_value, &mut m.right_value],
            Expression::Divide(d) => vec![&mut d.left_value, &mut d.right_value],
            Expression::Mod(m) => vec![&mut m.left_value, &mut m.right_value],
            Expression::And(a) => vec![&mut a.left_expression, &mut a.right_expression],
            Expression::Or(o) => vec![&mut o.left_expression, &mut o.right_expression],
            Expression::Compare(c) => vec![&mut c.left_expression, &mut c.right_expression],
            Expression::Not(n) => vec![&mut n.expression],
            Expression::In(i) => vec![&mut i.expression],
            Expression::IsNull(i) => i.expression.iter_mut().map(|e| &mut **e).collect(),
            Expression::Cast(c) => vec![&mut c.expression],
            Expression::Case(c) => c
                .operand
                .iter_mut()
                .map(|e| &mut **e)
                .chain(
                    c.when_clauses
                        .iter_mut()
                        .flat_map(|w| [&mut *w.condition, &mut *w.result]),
                )
                .chain(std::iter::once(&mut *c.else_result))
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn for_each_node_mut_visits_nested_nodes() {
        let mut expr = Expression::and(
            Expression::compare(
                Expression::variable("v".to_string()),
                CompareOperator::GreaterThan,
                Expression::value_int(10),
            ),
            Expression::function_no_ns(
                "upper".to_string(),
                vec![Expression::IndexedVariable(Box::new(
                    IndexedVariable::new_with_last("s".to_string()),
                ))],
            ),
        );

        let mut seen = Vec::new();
        expr.for_each_node_mut(&mut |node| match node {
            Expression::Variable(v) => {
                seen.push(v.attribute_name.clone());
                v.stream_index = Some(-1);
            }
            Expression::IndexedVariable(iv) => seen.push(iv.attribute_name.clone()),
            _ => {}
        });
        assert_eq!(seen, vec!["v".to_string(), "s".to_string()]);

        let mut indexes = Vec::new();
        expr.for_each_node_mut(&mut |node| {
            if let Expression::Variable(v) = node {
                indexes.push(v.stream_index);
            }
        });
        assert_eq!(indexes, vec![Some(-1)]);
    }
}
