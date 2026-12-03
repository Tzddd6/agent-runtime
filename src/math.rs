use num_bigint::BigInt;
use num_integer::Integer;
use num_traits::{Signed, ToPrimitive, Zero};
use serde_json::{Number, Value};
use std::str::FromStr;

enum Numeric {
    Integer(BigInt),
    Float(f64),
}

impl Numeric {
    fn float(&self) -> Result<f64, ()> {
        match self {
            Self::Integer(value) => value.to_f64().ok_or(()),
            Self::Float(value) => Ok(*value),
        }
    }

    fn value(self) -> Result<Value, ()> {
        match self {
            Self::Integer(value) => Ok(Value::Number(
                Number::from_str(&value.to_string()).map_err(|_| ())?,
            )),
            Self::Float(value) => Ok(Value::Number(Number::from_f64(value).ok_or(())?)),
        }
    }
}

struct Parser<'a> {
    text: &'a [u8],
    position: usize,
    depth: usize,
}

impl Parser<'_> {
    fn skip(&mut self) {
        while self
            .text
            .get(self.position)
            .is_some_and(u8::is_ascii_whitespace)
        {
            self.position += 1;
        }
    }
    fn take(&mut self, token: &[u8]) -> bool {
        self.skip();
        if self.text[self.position..].starts_with(token) {
            self.position += token.len();
            true
        } else {
            false
        }
    }

    fn expression(&mut self) -> Result<Numeric, ()> {
        self.depth += 1;
        if self.depth > 128 {
            return Err(());
        }
        let mut result = self.term()?;
        loop {
            let op = if self.take(b"+") {
                b'+'
            } else if self.take(b"-") {
                b'-'
            } else {
                break;
            };
            result = operate(result, self.term()?, op)?;
        }
        self.depth -= 1;
        Ok(result)
    }

    fn term(&mut self) -> Result<Numeric, ()> {
        let mut result = self.unary()?;
        loop {
            self.skip();
            if self.text[self.position..].starts_with(b"**") {
                break;
            }
            let op = if self.take(b"//") {
                b'f'
            } else if self.take(b"*") {
                b'*'
            } else if self.take(b"/") {
                b'/'
            } else if self.take(b"%") {
                b'%'
            } else {
                break;
            };
            result = operate(result, self.unary()?, op)?;
        }
        Ok(result)
    }

    fn unary(&mut self) -> Result<Numeric, ()> {
        self.depth += 1;
        if self.depth > 128 {
            return Err(());
        }
        let result = self.unary_inner();
        self.depth -= 1;
        result
    }

    fn unary_inner(&mut self) -> Result<Numeric, ()> {
        if self.take(b"+") {
            return self.unary();
        }
        if self.take(b"-") {
            return Ok(match self.unary()? {
                Numeric::Integer(value) => Numeric::Integer(-value),
                Numeric::Float(value) => Numeric::Float(-value),
            });
        }
        let left = self.atom()?;
        if self.take(b"**") {
            operate(left, self.unary()?, b'^')
        } else {
            Ok(left)
        }
    }

    fn atom(&mut self) -> Result<Numeric, ()> {
        if self.take(b"(") {
            let value = self.expression()?;
            if !self.take(b")") {
                return Err(());
            }
            return Ok(value);
        }
        self.skip();
        let start = self.position;
        while self.text.get(self.position).is_some_and(u8::is_ascii_digit) {
            self.position += 1;
        }
        let mut float = false;
        if self.text.get(self.position) == Some(&b'.') {
            float = true;
            self.position += 1;
            while self.text.get(self.position).is_some_and(u8::is_ascii_digit) {
                self.position += 1;
            }
        }
        if matches!(self.text.get(self.position), Some(b'e' | b'E')) {
            float = true;
            self.position += 1;
            if matches!(self.text.get(self.position), Some(b'+' | b'-')) {
                self.position += 1;
            }
            let exponent = self.position;
            while self.text.get(self.position).is_some_and(u8::is_ascii_digit) {
                self.position += 1;
            }
            if exponent == self.position {
                return Err(());
            }
        }
        let raw = std::str::from_utf8(&self.text[start..self.position]).map_err(|_| ())?;
        if raw.is_empty() {
            return Err(());
        }
        if float {
            Ok(Numeric::Float(raw.parse::<f64>().map_err(|_| ())?))
        } else {
            if raw.len() > 1 && raw.starts_with('0') && raw.bytes().any(|b| b != b'0') {
                return Err(());
            }
            Ok(Numeric::Integer(raw.parse::<BigInt>().map_err(|_| ())?))
        }
    }
}

fn operate(left: Numeric, right: Numeric, op: u8) -> Result<Numeric, ()> {
    if let (Numeric::Integer(a), Numeric::Integer(b)) = (&left, &right) {
        let result = match op {
            b'+' => Some(a + b),
            b'-' => Some(a - b),
            b'*' => Some(a * b),
            b'f' if !b.is_zero() => Some(a.div_floor(b)),
            b'%' if !b.is_zero() => Some(a.mod_floor(b)),
            b'^' if !b.is_negative() => {
                let exponent = b.to_u32().filter(|value| *value <= 10000).ok_or(())?;
                if a.bits().saturating_mul(u64::from(exponent)) > 1_000_000 {
                    return Err(());
                }
                Some(a.pow(exponent))
            }
            b'f' | b'%' => return Err(()),
            _ => None,
        };
        if let Some(value) = result {
            return Ok(Numeric::Integer(value));
        }
    }
    let a = left.float()?;
    let b = right.float()?;
    let result = match op {
        b'+' => a + b,
        b'-' => a - b,
        b'*' => a * b,
        b'/' if b != 0.0 => a / b,
        b'f' | b'%' if b != 0.0 => {
            let mut remainder = a % b;
            let mut quotient = (a - remainder) / b;
            if remainder != 0.0 && (b.is_sign_negative() != remainder.is_sign_negative()) {
                remainder += b;
                quotient -= 1.0;
            }
            if remainder == 0.0 {
                remainder = 0.0_f64.copysign(b);
            }
            if op == b'%' {
                remainder
            } else if quotient == 0.0 {
                0.0_f64.copysign(a / b)
            } else {
                let mut floor = quotient.floor();
                if quotient - floor > 0.5 {
                    floor += 1.0;
                }
                floor
            }
        }
        b'^' => a.powf(b),
        _ => return Err(()),
    };
    if !result.is_finite() {
        return Err(());
    }
    Ok(Numeric::Float(result))
}

pub fn evaluate(expression: &str) -> Result<Value, ()> {
    if expression.len() > 4096 {
        return Err(());
    }
    let mut parser = Parser {
        text: expression.as_bytes(),
        position: 0,
        depth: 0,
    };
    let value = parser.expression()?;
    parser.skip();
    if parser.position != parser.text.len() {
        return Err(());
    }
    value.value()
}
