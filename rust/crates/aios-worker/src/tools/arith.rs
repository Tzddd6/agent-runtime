//! `math.calculate`: bounded recursive-descent arithmetic evaluator.
//!
//! Semantics follow `aios/tool/mcp_server.py::safe_eval_math` (Python `int`
//! and `float` arithmetic, `+ - * / // % **`, unary `+`/`-`, parentheses) with
//! the unbounded `ast.Pow` denial of service closed: the exponent magnitude is
//! limited to [`EXPONENT_MAX_ABS`], every intermediate value must stay finite
//! and no larger than [`RESULT_MAX_ABS`], and integer results must fit in a
//! signed or unsigned 64-bit JSON integer. `2**64` is therefore rejected while
//! `2**-1`, `2**63` and plain integer expressions still work.

use serde_json::{json, Value};

use crate::tools::{invalid, parameters_object, ToolError};

/// Maximum accepted expression length in Unicode scalar values (Python `len`).
pub const EXPRESSION_MAX_CHARS: usize = 256;
/// Largest accepted absolute exponent of `**`.
pub const EXPONENT_MAX_ABS: i128 = 64;
/// Largest finite magnitude any intermediate or final value may have.
pub const RESULT_MAX_ABS: f64 = 1e308;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Number {
    Int(i128),
    Float(f64),
}

impl Number {
    fn as_f64(self) -> f64 {
        match self {
            Number::Int(value) => value as f64,
            Number::Float(value) => value,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Token {
    Number(Number),
    Plus,
    Minus,
    Star,
    Slash,
    FloorDiv,
    Percent,
    Power,
    LeftParen,
    RightParen,
}

fn syntax_error(detail: impl std::fmt::Display) -> ToolError {
    invalid(format!("Unsupported arithmetic syntax: {detail}"))
}

fn overflow() -> ToolError {
    invalid("arithmetic result out of range")
}

fn finite(value: f64) -> Result<Number, ToolError> {
    if value.is_finite() && value.abs() <= RESULT_MAX_ABS {
        Ok(Number::Float(value))
    } else {
        Err(overflow())
    }
}

/// Lex one numeric literal starting at `start`, returning its value and the
/// index just past it. Python-style `1_000`, `.5`, `1.`, and `1.5e-3` forms are
/// accepted; any other character is rejected by the caller.
fn lex_number(characters: &[char], start: usize) -> Result<(Number, usize), ToolError> {
    let mut index = start;
    let mut digits_before = false;
    let mut digits_after = false;
    let mut is_float = false;
    let mut text = String::new();

    while index < characters.len() {
        let character = characters[index];
        if character.is_ascii_digit() {
            text.push(character);
            if is_float {
                digits_after = true;
            } else {
                digits_before = true;
            }
            index += 1;
        } else if character == '_' {
            // Python allows underscores between digits; stay lenient and only
            // require that the literal as a whole has digits.
            index += 1;
        } else if character == '.' && !is_float {
            is_float = true;
            text.push('.');
            index += 1;
        } else {
            break;
        }
    }

    if !digits_before && !digits_after {
        return Err(syntax_error("numeric literal without digits"));
    }

    // Optional exponent, only for decimal (float) literals.
    if index < characters.len() && matches!(characters[index], 'e' | 'E') {
        let mut cursor = index + 1;
        let mut exponent = String::from("e");
        if cursor < characters.len() && matches!(characters[cursor], '+' | '-') {
            exponent.push(characters[cursor]);
            cursor += 1;
        }
        let digits_start = cursor;
        while cursor < characters.len() {
            let character = characters[cursor];
            if character.is_ascii_digit() {
                exponent.push(character);
                cursor += 1;
            } else if character == '_' {
                cursor += 1;
            } else {
                break;
            }
        }
        if cursor == digits_start {
            return Err(syntax_error("numeric literal with empty exponent"));
        }
        text.push_str(&exponent);
        is_float = true;
        index = cursor;
    }

    if is_float {
        text = text.replace('_', "");
        let value: f64 = text
            .parse()
            .map_err(|_| syntax_error("numeric literal out of range"))?;
        let number = finite(value)?;
        Ok((number, index))
    } else {
        let digits = text.replace('_', "");
        let value: i128 = digits
            .parse()
            .map_err(|_| invalid("integer literal out of range"))?;
        Ok((Number::Int(value), index))
    }
}

fn tokenize(expression: &str) -> Result<Vec<Token>, ToolError> {
    let characters: Vec<char> = expression.chars().collect();
    let mut tokens = Vec::new();
    let mut index = 0usize;
    while index < characters.len() {
        let character = characters[index];
        match character {
            ' ' | '\t' | '\r' | '\n' | '\u{000B}' | '\u{000C}' => index += 1,
            '+' => {
                tokens.push(Token::Plus);
                index += 1;
            }
            '-' => {
                tokens.push(Token::Minus);
                index += 1;
            }
            '*' => {
                if characters.get(index + 1) == Some(&'*') {
                    tokens.push(Token::Power);
                    index += 2;
                } else {
                    tokens.push(Token::Star);
                    index += 1;
                }
            }
            '/' => {
                if characters.get(index + 1) == Some(&'/') {
                    tokens.push(Token::FloorDiv);
                    index += 2;
                } else {
                    tokens.push(Token::Slash);
                    index += 1;
                }
            }
            '%' => {
                tokens.push(Token::Percent);
                index += 1;
            }
            '(' => {
                tokens.push(Token::LeftParen);
                index += 1;
            }
            ')' => {
                tokens.push(Token::RightParen);
                index += 1;
            }
            character if character.is_ascii_digit() || character == '.' => {
                let (number, next) = lex_number(&characters, index)?;
                tokens.push(Token::Number(number));
                index = next;
            }
            other => {
                return Err(syntax_error(format!("unexpected character {other:?}")));
            }
        }
    }
    Ok(tokens)
}

fn add(left: Number, right: Number) -> Result<Number, ToolError> {
    match (left, right) {
        (Number::Int(left), Number::Int(right)) => left
            .checked_add(right)
            .map(Number::Int)
            .ok_or_else(overflow),
        _ => finite(left.as_f64() + right.as_f64()),
    }
}

fn subtract(left: Number, right: Number) -> Result<Number, ToolError> {
    match (left, right) {
        (Number::Int(left), Number::Int(right)) => left
            .checked_sub(right)
            .map(Number::Int)
            .ok_or_else(overflow),
        _ => finite(left.as_f64() - right.as_f64()),
    }
}

fn multiply(left: Number, right: Number) -> Result<Number, ToolError> {
    match (left, right) {
        (Number::Int(left), Number::Int(right)) => left
            .checked_mul(right)
            .map(Number::Int)
            .ok_or_else(overflow),
        _ => finite(left.as_f64() * right.as_f64()),
    }
}

/// IEEE/floor division (`//`), following Python's floor semantics.
fn floor_divide_integers(left: i128, right: i128) -> Option<i128> {
    let quotient = left.checked_div(right)?;
    let remainder = left.checked_rem(right)?;
    if remainder != 0 && ((remainder < 0) != (right < 0)) {
        quotient.checked_sub(1)
    } else {
        Some(quotient)
    }
}

/// Python modulo: the result carries the sign of the divisor.
fn modulo_integers(left: i128, right: i128) -> Option<i128> {
    let remainder = left.checked_rem(right)?;
    if remainder != 0 && ((remainder < 0) != (right < 0)) {
        remainder.checked_add(right)
    } else {
        Some(remainder)
    }
}

fn divide(left: Number, right: Number) -> Result<Number, ToolError> {
    let divisor = right.as_f64();
    if divisor == 0.0 {
        return Err(invalid("division by zero"));
    }
    finite(left.as_f64() / divisor)
}

fn floor_divide(left: Number, right: Number) -> Result<Number, ToolError> {
    match (left, right) {
        (Number::Int(left), Number::Int(right)) => {
            if right == 0 {
                return Err(invalid("division by zero"));
            }
            floor_divide_integers(left, right)
                .map(Number::Int)
                .ok_or_else(overflow)
        }
        _ => {
            let divisor = right.as_f64();
            if divisor == 0.0 {
                return Err(invalid("division by zero"));
            }
            finite((left.as_f64() / divisor).floor())
        }
    }
}

fn modulo(left: Number, right: Number) -> Result<Number, ToolError> {
    match (left, right) {
        (Number::Int(left), Number::Int(right)) => {
            if right == 0 {
                return Err(invalid("division by zero"));
            }
            modulo_integers(left, right)
                .map(Number::Int)
                .ok_or_else(overflow)
        }
        _ => {
            let divisor = right.as_f64();
            if divisor == 0.0 {
                return Err(invalid("division by zero"));
            }
            let left = left.as_f64();
            finite(left - (left / divisor).floor() * divisor)
        }
    }
}

fn power(base: Number, exponent: Number) -> Result<Number, ToolError> {
    if let Number::Int(exponent_value) = exponent {
        if exponent_value.abs() > EXPONENT_MAX_ABS {
            return Err(invalid("exponent out of range"));
        }
        if let Number::Int(base_value) = base {
            if exponent_value < 0 {
                if base_value == 0 {
                    return Err(invalid("division by zero"));
                }
                return finite((base_value as f64).powf(exponent_value as f64));
            }
            let mut accumulator: i128 = 1;
            for _ in 0..exponent_value {
                accumulator = accumulator.checked_mul(base_value).ok_or_else(overflow)?;
            }
            // The final integer must fit a JSON integer; 2**64 lands here.
            return json_integer(accumulator);
        }
        return finite(base.as_f64().powf(exponent_value as f64));
    }
    let exponent_value = exponent.as_f64();
    if !exponent_value.is_finite() || exponent_value.abs() > EXPONENT_MAX_ABS as f64 {
        return Err(invalid("exponent out of range"));
    }
    finite(base.as_f64().powf(exponent_value))
}

/// Convert an internal integer into a JSON integer, rejecting values that do
/// not fit the 64-bit signed/unsigned JSON integer domain (this is what makes
/// `2**64` fail while keeping `{"result":30}` a JSON integer).
fn json_integer(value: i128) -> Result<Number, ToolError> {
    if i64::try_from(value).is_ok() || u64::try_from(value).is_ok() {
        Ok(Number::Int(value))
    } else {
        Err(overflow())
    }
}

fn negate(value: Number) -> Result<Number, ToolError> {
    match value {
        Number::Int(0) => Ok(Number::Int(0)),
        Number::Int(value) => value.checked_neg().map(Number::Int).ok_or_else(overflow),
        Number::Float(value) => Ok(Number::Float(-value)),
    }
}

struct Parser {
    tokens: Vec<Token>,
    position: usize,
}

impl Parser {
    fn peek(&self) -> Option<Token> {
        self.tokens.get(self.position).copied()
    }

    fn advance(&mut self) -> Option<Token> {
        let token = self.peek();
        if token.is_some() {
            self.position += 1;
        }
        token
    }

    fn parse_expression(&mut self) -> Result<Number, ToolError> {
        self.parse_additive()
    }

    fn parse_additive(&mut self) -> Result<Number, ToolError> {
        let mut value = self.parse_multiplicative()?;
        loop {
            match self.peek() {
                Some(Token::Plus) => {
                    self.advance();
                    value = add(value, self.parse_multiplicative()?)?;
                }
                Some(Token::Minus) => {
                    self.advance();
                    value = subtract(value, self.parse_multiplicative()?)?;
                }
                _ => return Ok(value),
            }
        }
    }

    fn parse_multiplicative(&mut self) -> Result<Number, ToolError> {
        let mut value = self.parse_unary()?;
        loop {
            match self.peek() {
                Some(Token::Star) => {
                    self.advance();
                    value = multiply(value, self.parse_unary()?)?;
                }
                Some(Token::Slash) => {
                    self.advance();
                    value = divide(value, self.parse_unary()?)?;
                }
                Some(Token::FloorDiv) => {
                    self.advance();
                    value = floor_divide(value, self.parse_unary()?)?;
                }
                Some(Token::Percent) => {
                    self.advance();
                    value = modulo(value, self.parse_unary()?)?;
                }
                _ => return Ok(value),
            }
        }
    }

    fn parse_unary(&mut self) -> Result<Number, ToolError> {
        match self.peek() {
            Some(Token::Plus) => {
                self.advance();
                self.parse_unary()
            }
            Some(Token::Minus) => {
                self.advance();
                negate(self.parse_unary()?)
            }
            _ => self.parse_power(),
        }
    }

    fn parse_power(&mut self) -> Result<Number, ToolError> {
        let base = self.parse_atom()?;
        if self.peek() == Some(Token::Power) {
            self.advance();
            // Python's grammar makes the exponent a `u_expr`, so `2**-1` is
            // legal and powers are right associative.
            let exponent = self.parse_unary()?;
            power(base, exponent)
        } else {
            Ok(base)
        }
    }

    fn parse_atom(&mut self) -> Result<Number, ToolError> {
        match self.advance() {
            Some(Token::Number(value)) => Ok(value),
            Some(Token::LeftParen) => {
                let value = self.parse_expression()?;
                match self.advance() {
                    Some(Token::RightParen) => Ok(value),
                    _ => Err(syntax_error("missing closing parenthesis")),
                }
            }
            Some(token) => Err(syntax_error(format!("unexpected token {token:?}"))),
            None => Err(syntax_error("unexpected end of expression")),
        }
    }
}

fn number_to_json(number: Number) -> Result<Value, ToolError> {
    match number {
        Number::Int(value) => {
            if let Ok(signed) = i64::try_from(value) {
                Ok(Value::from(signed))
            } else if let Ok(unsigned) = u64::try_from(value) {
                Ok(Value::from(unsigned))
            } else {
                Err(overflow())
            }
        }
        Number::Float(value) => {
            if value.is_finite() && value.abs() <= RESULT_MAX_ABS {
                Ok(Value::from(value))
            } else {
                Err(overflow())
            }
        }
    }
}

/// `math.calculate`: `{"result": <int|float>}`.
///
/// # Errors
/// Returns [`ToolError::Invalid`] for expressions over
/// [`EXPRESSION_MAX_CHARS`], unsupported characters/grammar, division by zero,
/// out-of-range exponents and non-finite or out-of-range results.
pub fn math_calculate(parameters: &Value) -> Result<Value, ToolError> {
    let expression = match parameters_object(parameters)?.and_then(|map| map.get("expression")) {
        None => "0",
        Some(Value::String(expression)) => expression.as_str(),
        Some(_) => return Err(invalid("Expression exceeds limit")),
    };
    if expression.chars().count() > EXPRESSION_MAX_CHARS {
        return Err(invalid("Expression exceeds limit"));
    }
    let tokens = tokenize(expression.trim())?;
    if tokens.is_empty() {
        return Err(syntax_error("empty expression"));
    }
    let mut parser = Parser {
        tokens,
        position: 0,
    };
    let value = parser.parse_expression()?;
    if parser.position != parser.tokens.len() {
        return Err(syntax_error("unexpected trailing input"));
    }
    Ok(json!({ "result": number_to_json(value)? }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn evaluate(expression: &str) -> Result<Value, ToolError> {
        math_calculate(&json!({ "expression": expression }))
    }

    #[test]
    fn integer_results_stay_json_integers() {
        assert_eq!(evaluate("(10+5)*2").unwrap(), json!({ "result": 30 }));
        assert_eq!(evaluate("6*7").unwrap(), json!({ "result": 42 }));
        assert_eq!(evaluate("2+3").unwrap(), json!({ "result": 5 }));
        assert_eq!(evaluate("10/2").unwrap(), json!({ "result": 5.0 }));
    }

    #[test]
    fn power_is_bounded() {
        assert_eq!(evaluate("2**10").unwrap(), json!({ "result": 1024 }));
        assert_eq!(evaluate("2**-1").unwrap(), json!({ "result": 0.5 }));
        assert!(evaluate("2**64").is_err());
        assert!(evaluate("2**65").is_err());
        assert_eq!(
            evaluate("2**63").unwrap(),
            json!({ "result": 9223372036854775808u64 })
        );
    }

    #[test]
    fn division_by_zero_and_garbage_are_invalid() {
        assert!(evaluate("1/0").is_err());
        assert!(evaluate("1%0").is_err());
        assert!(evaluate("2**-1/0").is_err());
        assert!(evaluate("import os").is_err());
        assert!(evaluate("__import__('os')").is_err());
        assert!(evaluate("a+b").is_err());
        assert!(evaluate("2+").is_err());
        assert!(evaluate("(1+2").is_err());
    }

    #[test]
    fn python_floor_and_modulo_semantics() {
        assert_eq!(evaluate("-7//2").unwrap(), json!({ "result": -4 }));
        assert_eq!(evaluate("-7%3").unwrap(), json!({ "result": 2 }));
        assert_eq!(evaluate("7%-3").unwrap(), json!({ "result": -2 }));
    }

    #[test]
    fn expression_length_is_bounded() {
        let long = "1+".repeat(129) + "1";
        assert!(long.chars().count() > EXPRESSION_MAX_CHARS);
        assert!(evaluate(&long).is_err());
        assert_eq!(evaluate("0").unwrap(), json!({ "result": 0 }));
    }
}
