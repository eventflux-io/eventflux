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

use crate::core::config::eventflux_app_context::EventFluxAppContext;
use crate::core::event::complex_event::ComplexEvent;
use crate::core::event::value::AttributeValue;
use crate::core::executor::expression_executor::ExpressionExecutor;
use crate::query_api::definition::attribute::Type as ApiAttributeType;
use std::sync::Arc;

#[derive(Debug)]
pub struct LengthFunctionExecutor {
    expr: Box<dyn ExpressionExecutor>,
}

impl LengthFunctionExecutor {
    pub fn new(expr: Box<dyn ExpressionExecutor>) -> Result<Self, String> {
        if expr.get_return_type() != ApiAttributeType::STRING {
            return Err("length() requires a STRING argument".to_string());
        }
        Ok(Self { expr })
    }
}

impl ExpressionExecutor for LengthFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        match self.expr.execute(event)? {
            // Counts characters, not bytes, so 'héllo' has length 5
            AttributeValue::String(s) => Some(AttributeValue::Int(
                i32::try_from(s.chars().count()).unwrap_or(i32::MAX),
            )),
            AttributeValue::Null => Some(AttributeValue::Null),
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::INT
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(LengthFunctionExecutor {
            expr: self.expr.clone_executor(ctx),
        })
    }
}

#[derive(Debug)]
pub struct ConcatFunctionExecutor {
    executors: Vec<Box<dyn ExpressionExecutor>>,
}

impl ConcatFunctionExecutor {
    pub fn new(executors: Vec<Box<dyn ExpressionExecutor>>) -> Result<Self, String> {
        if executors.is_empty() {
            return Err("concat() requires at least one argument".to_string());
        }
        for e in &executors {
            if e.get_return_type() != ApiAttributeType::STRING {
                return Err("concat() arguments must be STRING".to_string());
            }
        }
        Ok(Self { executors })
    }
}

impl ExpressionExecutor for ConcatFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        let mut result = String::new();
        for e in &self.executors {
            match e.execute(event)? {
                AttributeValue::String(s) => result.push_str(&s),
                AttributeValue::Null => return Some(AttributeValue::Null),
                _ => return None,
            }
        }
        Some(AttributeValue::String(result))
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(ConcatFunctionExecutor {
            executors: self
                .executors
                .iter()
                .map(|e| e.clone_executor(ctx))
                .collect(),
        })
    }
}

/// Largest string, in bytes, that `repeat`, `lpad` and `rpad` will build. A bigger result
/// gives NULL. Without a limit, a large count taken from event data could ask for gigabytes,
/// and a failed allocation aborts the whole process.
const MAX_STRING_RESULT_BYTES: usize = 16 * 1024 * 1024;

/// Reads any numeric value as `i64`. Fractions are cut toward zero, and FLOAT or DOUBLE
/// values outside the `i64` range saturate. Returns `None` for NaN, which `as i64` would
/// quietly turn into 0, and for non-numeric values.
fn to_i64(val: &AttributeValue) -> Option<i64> {
    match val {
        AttributeValue::Int(v) => Some(i64::from(*v)),
        AttributeValue::Long(v) => Some(*v),
        AttributeValue::Float(v) if !v.is_nan() => Some(*v as i64),
        AttributeValue::Double(v) if !v.is_nan() => Some(*v as i64),
        _ => None,
    }
}

/// Reads a count argument, which must be INT or LONG. Returns `None` for any other type.
fn to_count(val: &AttributeValue) -> Option<i64> {
    match val {
        AttributeValue::Int(v) => Some(i64::from(*v)),
        AttributeValue::Long(v) => Some(*v),
        _ => None,
    }
}

/// Turns a count that is known to be zero or more into `usize`. A value too big for
/// `usize` becomes `usize::MAX`, which is fine because every caller clamps it to a string
/// length or checks it against `MAX_STRING_RESULT_BYTES`.
fn count_to_usize(n: i64) -> usize {
    usize::try_from(n.max(0)).unwrap_or(usize::MAX)
}

/// Returns the part of `s` from character `from` up to, but not including, character `to`.
/// Both are character indexes, not byte indexes, so the cut never lands inside a
/// multibyte character. Indexes past the end are treated as the end, and a `to` at or
/// before `from` gives an empty string.
///
/// Walks the string once, and only as far as character `to`.
fn char_slice(s: &str, from: usize, to: usize) -> &str {
    let mut char_starts = s.char_indices().map(|(i, _)| i);
    let start = char_starts.nth(from).unwrap_or(s.len());
    let end = if to <= from {
        start
    } else {
        // The iterator is now just past character `from`, so character `to` is
        // `to - from - 1` steps further on
        char_starts.nth(to - from - 1).unwrap_or(s.len())
    };
    &s[start..end]
}

/// Returns true if a result of `bytes` bytes is within `MAX_STRING_RESULT_BYTES`. Logs a
/// warning naming `func` when it is not. `None` means the size overflowed `usize`.
fn result_size_ok(func: &str, bytes: Option<usize>) -> bool {
    match bytes {
        Some(b) if b <= MAX_STRING_RESULT_BYTES => true,
        _ => {
            log::warn!(
                "{func}() result would be larger than the {MAX_STRING_RESULT_BYTES} byte \
                 limit; returning NULL"
            );
            false
        }
    }
}

/// Pads `s` with `pad`, repeated as needed, up to `target_len` characters, as `lpad` and
/// `rpad` do. Pads on the left when `left` is true, otherwise on the right.
///
/// Follows PostgreSQL: a `target_len` of 0 or less gives an empty string, a longer `s` is
/// cut to `target_len` characters, and an empty `pad` returns `s` (after the cut)
/// unpadded. Returns NULL when the result would be larger than `MAX_STRING_RESULT_BYTES`.
fn pad_string(func: &str, s: String, target_len: i64, pad: &str, left: bool) -> AttributeValue {
    let target_len = count_to_usize(target_len);
    let current_len = s.chars().count();
    if current_len >= target_len {
        return AttributeValue::String(char_slice(&s, 0, target_len).to_string());
    }
    if pad.is_empty() {
        return AttributeValue::String(s);
    }

    let pad_len = target_len - current_len;
    let pad_chars: Vec<char> = pad.chars().collect();
    // Exact byte size of the padding: whole copies of `pad`, then the first `rem`
    // characters of one more copy.
    let rem = pad_len % pad_chars.len();
    let rem_bytes: usize = pad_chars[..rem].iter().map(|c| c.len_utf8()).sum();
    let total_bytes = (pad_len / pad_chars.len())
        .checked_mul(pad.len())
        .and_then(|b| b.checked_add(rem_bytes))
        .and_then(|b| b.checked_add(s.len()));
    if !result_size_ok(func, total_bytes) {
        return AttributeValue::Null;
    }

    let mut result = String::with_capacity(total_bytes.unwrap_or(0));
    if !left {
        result.push_str(&s);
    }
    result.extend(pad_chars.iter().cycle().take(pad_len));
    if left {
        result.push_str(&s);
    }
    AttributeValue::String(result)
}

#[derive(Debug)]
pub struct LowerFunctionExecutor {
    expr: Box<dyn ExpressionExecutor>,
}

impl LowerFunctionExecutor {
    pub fn new(expr: Box<dyn ExpressionExecutor>) -> Result<Self, String> {
        if expr.get_return_type() != ApiAttributeType::STRING {
            return Err("lower() requires a STRING argument".to_string());
        }
        Ok(Self { expr })
    }
}

impl ExpressionExecutor for LowerFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        match self.expr.execute(event)? {
            AttributeValue::String(s) => Some(AttributeValue::String(s.to_lowercase())),
            AttributeValue::Null => Some(AttributeValue::Null),
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(LowerFunctionExecutor {
            expr: self.expr.clone_executor(ctx),
        })
    }
}

#[derive(Debug)]
pub struct UpperFunctionExecutor {
    expr: Box<dyn ExpressionExecutor>,
}

impl UpperFunctionExecutor {
    pub fn new(expr: Box<dyn ExpressionExecutor>) -> Result<Self, String> {
        if expr.get_return_type() != ApiAttributeType::STRING {
            return Err("upper() requires a STRING argument".to_string());
        }
        Ok(Self { expr })
    }
}

impl ExpressionExecutor for UpperFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        match self.expr.execute(event)? {
            AttributeValue::String(s) => Some(AttributeValue::String(s.to_uppercase())),
            AttributeValue::Null => Some(AttributeValue::Null),
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(UpperFunctionExecutor {
            expr: self.expr.clone_executor(ctx),
        })
    }
}

#[derive(Debug)]
pub struct SubstringFunctionExecutor {
    value_executor: Box<dyn ExpressionExecutor>,
    start_executor: Box<dyn ExpressionExecutor>,
    length_executor: Option<Box<dyn ExpressionExecutor>>,
}

impl SubstringFunctionExecutor {
    pub fn new(
        value_executor: Box<dyn ExpressionExecutor>,
        start_executor: Box<dyn ExpressionExecutor>,
        length_executor: Option<Box<dyn ExpressionExecutor>>,
    ) -> Result<Self, String> {
        if value_executor.get_return_type() != ApiAttributeType::STRING {
            return Err("substring() requires STRING as first argument".to_string());
        }
        if start_executor.get_return_type() == ApiAttributeType::STRING {
            return Err("substring() start index must be numeric".to_string());
        }
        if let Some(le) = &length_executor {
            if le.get_return_type() == ApiAttributeType::STRING {
                return Err("substring() length must be numeric".to_string());
            }
        }
        Ok(Self {
            value_executor,
            start_executor,
            length_executor,
        })
    }
}

impl ExpressionExecutor for SubstringFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        let value = self.value_executor.execute(event)?;
        let s = match value {
            AttributeValue::String(v) => v,
            AttributeValue::Null => return Some(AttributeValue::Null),
            _ => return None,
        };

        let start_val = self.start_executor.execute(event)?;
        // Start is 0 based here. The SQL converter already turned the 1 based SQL index into
        // this. Indexes count characters, not bytes. A NULL or NaN start gives NULL.
        let Some(start) = to_i64(&start_val) else {
            return Some(AttributeValue::Null);
        };

        // A start before the first character is moved to the first character, and the
        // length counts from there, so SUBSTRING('hello' FROM 0 FOR 3) is 'hel'.
        // PostgreSQL gives 'he' here. char_slice treats indexes past the end as the end.
        let from = count_to_usize(start);
        let to = match &self.length_executor {
            Some(le) => {
                let len_val = le.execute(event)?;
                // NULL or NaN length gives NULL. PostgreSQL raises an error for a
                // negative length. Executors cannot report errors, so that gives NULL
                // too, as for other invalid input.
                match to_i64(&len_val) {
                    Some(len) if len >= 0 => from.saturating_add(count_to_usize(len)),
                    _ => return Some(AttributeValue::Null),
                }
            }
            None => usize::MAX,
        };

        let substr = char_slice(&s, from, to);
        Some(AttributeValue::String(substr.to_string()))
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(SubstringFunctionExecutor {
            value_executor: self.value_executor.clone_executor(ctx),
            start_executor: self.start_executor.clone_executor(ctx),
            length_executor: self.length_executor.as_ref().map(|e| e.clone_executor(ctx)),
        })
    }
}

#[derive(Debug)]
pub struct TrimFunctionExecutor {
    expr: Box<dyn ExpressionExecutor>,
}

impl TrimFunctionExecutor {
    pub fn new(expr: Box<dyn ExpressionExecutor>) -> Result<Self, String> {
        Ok(Self { expr })
    }
}

impl ExpressionExecutor for TrimFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        match self.expr.execute(event)? {
            AttributeValue::String(s) => Some(AttributeValue::String(s.trim().to_string())),
            AttributeValue::Null => Some(AttributeValue::Null),
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(TrimFunctionExecutor {
            expr: self.expr.clone_executor(ctx),
        })
    }
}

#[derive(Debug)]
pub struct LikeFunctionExecutor {
    value_executor: Box<dyn ExpressionExecutor>,
    pattern_executor: Box<dyn ExpressionExecutor>,
}

impl LikeFunctionExecutor {
    pub fn new(
        value_executor: Box<dyn ExpressionExecutor>,
        pattern_executor: Box<dyn ExpressionExecutor>,
    ) -> Result<Self, String> {
        Ok(Self {
            value_executor,
            pattern_executor,
        })
    }

    /// Converts a SQL LIKE pattern to an anchored regex.
    /// `%` matches any run of characters, `_` matches any single character, and `\`
    /// makes the next character literal. Everything else is matched literally.
    fn like_to_regex(pattern: &str) -> String {
        let mut regex = String::from("^");
        let mut chars = pattern.chars().peekable();

        while let Some(c) = chars.next() {
            match c {
                '%' => regex.push_str(".*"),
                '_' => regex.push('.'),
                '\\' => {
                    // Next character is literal. A trailing `\` is dropped.
                    if let Some(&next) = chars.peek() {
                        chars.next();
                        regex.push_str(&regex::escape(&next.to_string()));
                    }
                }
                _ => regex.push_str(&regex::escape(&c.to_string())),
            }
        }

        regex.push('$');
        regex
    }
}

impl ExpressionExecutor for LikeFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        let value = self.value_executor.execute(event)?;
        let pattern = self.pattern_executor.execute(event)?;

        match (&value, &pattern) {
            (AttributeValue::Null, _) | (_, AttributeValue::Null) => Some(AttributeValue::Null),
            (AttributeValue::String(s), AttributeValue::String(p)) => {
                let regex_pattern = Self::like_to_regex(p);
                match regex::Regex::new(&regex_pattern) {
                    Ok(re) => Some(AttributeValue::Bool(re.is_match(s))),
                    Err(_) => None,
                }
            }
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::BOOL
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(LikeFunctionExecutor {
            value_executor: self.value_executor.clone_executor(ctx),
            pattern_executor: self.pattern_executor.clone_executor(ctx),
        })
    }
}

#[derive(Debug)]
pub struct ReplaceFunctionExecutor {
    value_executor: Box<dyn ExpressionExecutor>,
    from_executor: Box<dyn ExpressionExecutor>,
    to_executor: Box<dyn ExpressionExecutor>,
}

impl ReplaceFunctionExecutor {
    pub fn new(
        value_executor: Box<dyn ExpressionExecutor>,
        from_executor: Box<dyn ExpressionExecutor>,
        to_executor: Box<dyn ExpressionExecutor>,
    ) -> Result<Self, String> {
        Ok(Self {
            value_executor,
            from_executor,
            to_executor,
        })
    }
}

impl ExpressionExecutor for ReplaceFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        let value = self.value_executor.execute(event)?;
        let from = self.from_executor.execute(event)?;
        let to = self.to_executor.execute(event)?;

        match (&value, &from, &to) {
            (AttributeValue::Null, _, _)
            | (_, AttributeValue::Null, _)
            | (_, _, AttributeValue::Null) => Some(AttributeValue::Null),
            (AttributeValue::String(s), AttributeValue::String(f), AttributeValue::String(t)) => {
                Some(AttributeValue::String(s.replace(f.as_str(), t.as_str())))
            }
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(ReplaceFunctionExecutor {
            value_executor: self.value_executor.clone_executor(ctx),
            from_executor: self.from_executor.clone_executor(ctx),
            to_executor: self.to_executor.clone_executor(ctx),
        })
    }
}

/// LeftFunctionExecutor implements left(str, n). Returns the first n characters. A negative
/// n returns all but the last |n| characters, as in PostgreSQL.
/// NULL in gives NULL. `n` must be INT or LONG.
#[derive(Debug)]
pub struct LeftFunctionExecutor {
    str_executor: Box<dyn ExpressionExecutor>,
    n_executor: Box<dyn ExpressionExecutor>,
}

impl LeftFunctionExecutor {
    pub fn new(
        str_executor: Box<dyn ExpressionExecutor>,
        n_executor: Box<dyn ExpressionExecutor>,
    ) -> Result<Self, String> {
        Ok(Self {
            str_executor,
            n_executor,
        })
    }
}

impl ExpressionExecutor for LeftFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        let str_val = self.str_executor.execute(event)?;
        let n_val = self.n_executor.execute(event)?;

        match (&str_val, &n_val) {
            (AttributeValue::Null, _) | (_, AttributeValue::Null) => Some(AttributeValue::Null),
            (AttributeValue::String(s), n) => {
                let n = to_count(n)?;
                // As in PostgreSQL, a negative n keeps all but the last |n| characters.
                // Only that case needs the character count.
                let keep = if n >= 0 {
                    count_to_usize(n)
                } else {
                    s.chars()
                        .count()
                        .saturating_sub(count_to_usize(n.saturating_neg()))
                };
                Some(AttributeValue::String(char_slice(s, 0, keep).to_string()))
            }
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(LeftFunctionExecutor {
            str_executor: self.str_executor.clone_executor(ctx),
            n_executor: self.n_executor.clone_executor(ctx),
        })
    }
}

/// RightFunctionExecutor implements right(str, n). Returns the last n characters. A negative
/// n returns all but the first |n| characters, as in PostgreSQL.
/// NULL in gives NULL. `n` must be INT or LONG.
#[derive(Debug)]
pub struct RightFunctionExecutor {
    str_executor: Box<dyn ExpressionExecutor>,
    n_executor: Box<dyn ExpressionExecutor>,
}

impl RightFunctionExecutor {
    pub fn new(
        str_executor: Box<dyn ExpressionExecutor>,
        n_executor: Box<dyn ExpressionExecutor>,
    ) -> Result<Self, String> {
        Ok(Self {
            str_executor,
            n_executor,
        })
    }
}

impl ExpressionExecutor for RightFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        let str_val = self.str_executor.execute(event)?;
        let n_val = self.n_executor.execute(event)?;

        match (&str_val, &n_val) {
            (AttributeValue::Null, _) | (_, AttributeValue::Null) => Some(AttributeValue::Null),
            (AttributeValue::String(s), n) => {
                let n = to_count(n)?;
                let char_count = s.chars().count();
                // As in PostgreSQL, a negative n drops the first |n| characters
                let skip = if n >= 0 {
                    char_count.saturating_sub(count_to_usize(n))
                } else {
                    count_to_usize(n.saturating_neg())
                };
                Some(AttributeValue::String(
                    char_slice(s, skip, char_count).to_string(),
                ))
            }
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(RightFunctionExecutor {
            str_executor: self.str_executor.clone_executor(ctx),
            n_executor: self.n_executor.clone_executor(ctx),
        })
    }
}

/// LtrimFunctionExecutor implements ltrim(str). Removes leading whitespace.
#[derive(Debug)]
pub struct LtrimFunctionExecutor {
    str_executor: Box<dyn ExpressionExecutor>,
}

impl LtrimFunctionExecutor {
    pub fn new(str_executor: Box<dyn ExpressionExecutor>) -> Result<Self, String> {
        Ok(Self { str_executor })
    }
}

impl ExpressionExecutor for LtrimFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        match self.str_executor.execute(event)? {
            AttributeValue::Null => Some(AttributeValue::Null),
            AttributeValue::String(s) => Some(AttributeValue::String(s.trim_start().to_string())),
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(LtrimFunctionExecutor {
            str_executor: self.str_executor.clone_executor(ctx),
        })
    }
}

/// RtrimFunctionExecutor implements rtrim(str). Removes trailing whitespace.
#[derive(Debug)]
pub struct RtrimFunctionExecutor {
    str_executor: Box<dyn ExpressionExecutor>,
}

impl RtrimFunctionExecutor {
    pub fn new(str_executor: Box<dyn ExpressionExecutor>) -> Result<Self, String> {
        Ok(Self { str_executor })
    }
}

impl ExpressionExecutor for RtrimFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        match self.str_executor.execute(event)? {
            AttributeValue::Null => Some(AttributeValue::Null),
            AttributeValue::String(s) => Some(AttributeValue::String(s.trim_end().to_string())),
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(RtrimFunctionExecutor {
            str_executor: self.str_executor.clone_executor(ctx),
        })
    }
}

/// ReverseFunctionExecutor implements reverse(str). Reverses the string by characters.
#[derive(Debug)]
pub struct ReverseFunctionExecutor {
    str_executor: Box<dyn ExpressionExecutor>,
}

impl ReverseFunctionExecutor {
    pub fn new(str_executor: Box<dyn ExpressionExecutor>) -> Result<Self, String> {
        Ok(Self { str_executor })
    }
}

impl ExpressionExecutor for ReverseFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        match self.str_executor.execute(event)? {
            AttributeValue::Null => Some(AttributeValue::Null),
            AttributeValue::String(s) => Some(AttributeValue::String(s.chars().rev().collect())),
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(ReverseFunctionExecutor {
            str_executor: self.str_executor.clone_executor(ctx),
        })
    }
}

/// RepeatFunctionExecutor implements repeat(str, n). Repeats the string n times. An n of 0
/// or less gives an empty string, as in PostgreSQL. A result larger than
/// `MAX_STRING_RESULT_BYTES` gives NULL. NULL in gives NULL. `n` must be INT or LONG.
#[derive(Debug)]
pub struct RepeatFunctionExecutor {
    str_executor: Box<dyn ExpressionExecutor>,
    n_executor: Box<dyn ExpressionExecutor>,
}

impl RepeatFunctionExecutor {
    pub fn new(
        str_executor: Box<dyn ExpressionExecutor>,
        n_executor: Box<dyn ExpressionExecutor>,
    ) -> Result<Self, String> {
        Ok(Self {
            str_executor,
            n_executor,
        })
    }
}

impl ExpressionExecutor for RepeatFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        let str_val = self.str_executor.execute(event)?;
        let n_val = self.n_executor.execute(event)?;

        match (&str_val, &n_val) {
            (AttributeValue::Null, _) | (_, AttributeValue::Null) => Some(AttributeValue::Null),
            (AttributeValue::String(s), n) => {
                let count = count_to_usize(to_count(n)?);
                if !result_size_ok("repeat", s.len().checked_mul(count)) {
                    return Some(AttributeValue::Null);
                }
                Some(AttributeValue::String(s.repeat(count)))
            }
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(RepeatFunctionExecutor {
            str_executor: self.str_executor.clone_executor(ctx),
            n_executor: self.n_executor.clone_executor(ctx),
        })
    }
}

/// PositionFunctionExecutor implements position(substr, str). Returns the 1 based position
/// of the first match, or 0 if not found, as in SQL. The position counts characters, not
/// bytes. NULL in gives NULL.
#[derive(Debug)]
pub struct PositionFunctionExecutor {
    substr_executor: Box<dyn ExpressionExecutor>,
    str_executor: Box<dyn ExpressionExecutor>,
}

impl PositionFunctionExecutor {
    pub fn new(
        substr_executor: Box<dyn ExpressionExecutor>,
        str_executor: Box<dyn ExpressionExecutor>,
    ) -> Result<Self, String> {
        Ok(Self {
            substr_executor,
            str_executor,
        })
    }
}

impl ExpressionExecutor for PositionFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        let substr_val = self.substr_executor.execute(event)?;
        let str_val = self.str_executor.execute(event)?;

        match (&substr_val, &str_val) {
            (AttributeValue::Null, _) | (_, AttributeValue::Null) => Some(AttributeValue::Null),
            (AttributeValue::String(substr), AttributeValue::String(s)) => {
                // `find` gives a byte offset. Count the characters before it and add 1
                // for a 1 based position.
                let position = s
                    .find(substr.as_str())
                    .map_or(0, |idx| s[..idx].chars().count() + 1);
                Some(AttributeValue::Int(
                    i32::try_from(position).unwrap_or(i32::MAX),
                ))
            }
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::INT
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(PositionFunctionExecutor {
            substr_executor: self.substr_executor.clone_executor(ctx),
            str_executor: self.str_executor.clone_executor(ctx),
        })
    }
}

/// AsciiFunctionExecutor implements ascii(str). Returns the Unicode code point of the first
/// character, which is its ASCII code for ASCII text. Returns NULL for NULL or an empty string.
#[derive(Debug)]
pub struct AsciiFunctionExecutor {
    str_executor: Box<dyn ExpressionExecutor>,
}

impl AsciiFunctionExecutor {
    pub fn new(str_executor: Box<dyn ExpressionExecutor>) -> Result<Self, String> {
        Ok(Self { str_executor })
    }
}

impl ExpressionExecutor for AsciiFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        match self.str_executor.execute(event)? {
            AttributeValue::Null => Some(AttributeValue::Null),
            AttributeValue::String(s) => {
                if s.is_empty() {
                    Some(AttributeValue::Null)
                } else {
                    let first_char = s.chars().next()?;
                    Some(AttributeValue::Int(first_char as i32))
                }
            }
            _ => None,
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::INT
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(AsciiFunctionExecutor {
            str_executor: self.str_executor.clone_executor(ctx),
        })
    }
}

/// ChrFunctionExecutor implements chr(code). Returns the character for an ASCII or Unicode
/// code point. NULL or an invalid code point gives NULL.
#[derive(Debug)]
pub struct ChrFunctionExecutor {
    code_executor: Box<dyn ExpressionExecutor>,
}

impl ChrFunctionExecutor {
    pub fn new(code_executor: Box<dyn ExpressionExecutor>) -> Result<Self, String> {
        Ok(Self { code_executor })
    }
}

impl ExpressionExecutor for ChrFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        let code_val = self.code_executor.execute(event)?;

        // A negative code, or one too big for u32, is not a code point. `as u32` would wrap
        // it, so a LONG with valid low 32 bits would wrongly give a character.
        let code = match code_val {
            AttributeValue::Null => return Some(AttributeValue::Null),
            AttributeValue::Int(i) => u32::try_from(i).ok(),
            AttributeValue::Long(l) => u32::try_from(l).ok(),
            _ => return None,
        };
        let Some(code) = code else {
            return Some(AttributeValue::Null);
        };

        match char::from_u32(code) {
            Some(c) => Some(AttributeValue::String(c.to_string())),
            None => Some(AttributeValue::Null), // Invalid code point
        }
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(ChrFunctionExecutor {
            code_executor: self.code_executor.clone_executor(ctx),
        })
    }
}

/// LpadFunctionExecutor implements lpad(str, len, pad). Pads the string on the left with
/// `pad`, repeated as needed, up to `len` characters. See `pad_string` for the edge cases.
/// NULL in any argument gives NULL.
#[derive(Debug)]
pub struct LpadFunctionExecutor {
    str_executor: Box<dyn ExpressionExecutor>,
    len_executor: Box<dyn ExpressionExecutor>,
    pad_executor: Box<dyn ExpressionExecutor>,
}

impl LpadFunctionExecutor {
    pub fn new(
        str_executor: Box<dyn ExpressionExecutor>,
        len_executor: Box<dyn ExpressionExecutor>,
        pad_executor: Box<dyn ExpressionExecutor>,
    ) -> Result<Self, String> {
        Ok(Self {
            str_executor,
            len_executor,
            pad_executor,
        })
    }
}

impl ExpressionExecutor for LpadFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        let str_val = self.str_executor.execute(event)?;
        let len_val = self.len_executor.execute(event)?;
        let pad_val = self.pad_executor.execute(event)?;

        if matches!(str_val, AttributeValue::Null)
            || matches!(len_val, AttributeValue::Null)
            || matches!(pad_val, AttributeValue::Null)
        {
            return Some(AttributeValue::Null);
        }

        let s = match str_val {
            AttributeValue::String(s) => s,
            _ => return None,
        };
        let target_len = to_count(&len_val)?;
        let pad = match pad_val {
            AttributeValue::String(p) => p,
            _ => return None,
        };

        Some(pad_string("lpad", s, target_len, &pad, true))
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(LpadFunctionExecutor {
            str_executor: self.str_executor.clone_executor(ctx),
            len_executor: self.len_executor.clone_executor(ctx),
            pad_executor: self.pad_executor.clone_executor(ctx),
        })
    }
}

/// RpadFunctionExecutor implements rpad(str, len, pad). Pads the string on the right with
/// `pad`, repeated as needed, up to `len` characters. See `pad_string` for the edge cases.
/// NULL in any argument gives NULL.
#[derive(Debug)]
pub struct RpadFunctionExecutor {
    str_executor: Box<dyn ExpressionExecutor>,
    len_executor: Box<dyn ExpressionExecutor>,
    pad_executor: Box<dyn ExpressionExecutor>,
}

impl RpadFunctionExecutor {
    pub fn new(
        str_executor: Box<dyn ExpressionExecutor>,
        len_executor: Box<dyn ExpressionExecutor>,
        pad_executor: Box<dyn ExpressionExecutor>,
    ) -> Result<Self, String> {
        Ok(Self {
            str_executor,
            len_executor,
            pad_executor,
        })
    }
}

impl ExpressionExecutor for RpadFunctionExecutor {
    fn execute(&self, event: Option<&dyn ComplexEvent>) -> Option<AttributeValue> {
        let str_val = self.str_executor.execute(event)?;
        let len_val = self.len_executor.execute(event)?;
        let pad_val = self.pad_executor.execute(event)?;

        if matches!(str_val, AttributeValue::Null)
            || matches!(len_val, AttributeValue::Null)
            || matches!(pad_val, AttributeValue::Null)
        {
            return Some(AttributeValue::Null);
        }

        let s = match str_val {
            AttributeValue::String(s) => s,
            _ => return None,
        };
        let target_len = to_count(&len_val)?;
        let pad = match pad_val {
            AttributeValue::String(p) => p,
            _ => return None,
        };

        Some(pad_string("rpad", s, target_len, &pad, false))
    }

    fn get_return_type(&self) -> ApiAttributeType {
        ApiAttributeType::STRING
    }

    fn clone_executor(&self, ctx: &Arc<EventFluxAppContext>) -> Box<dyn ExpressionExecutor> {
        Box::new(RpadFunctionExecutor {
            str_executor: self.str_executor.clone_executor(ctx),
            len_executor: self.len_executor.clone_executor(ctx),
            pad_executor: self.pad_executor.clone_executor(ctx),
        })
    }
}
