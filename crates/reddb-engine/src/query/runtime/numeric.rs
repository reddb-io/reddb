//! Native projection scalar arithmetic and coercion, separate from typed evaluation.
use reddb_rql::ast::BinOp;
use reddb_types::Value;

/// The arithmetic of the scalar functions `ADD`, `SUB`, `MUL`, `DIV` and `MOD`.
/// They can't report an error: `NULL` when an operand is no number, when the
/// divisor is zero, or when the result doesn't fit.
pub fn arith_binop(op: &str, a: Value, b: Value) -> Value {
    let op = match op {
        "DIV" => BinOp::Div,
        _ => match super::expression::lowered_arithmetic(op) {
            Some(op) => op,
            None => return Value::Null,
        },
    };
    match super::expression::arith(op, a, b) {
        Ok(Some(value)) => value,
        _ => Value::Null,
    }
}

#[derive(Debug, Clone, Copy)]
pub struct NumOperand {
    pub int_val: i64,
    pub float_val: f64,
    pub is_float: bool,
}

impl NumOperand {
    pub fn as_f64(self) -> f64 {
        if self.is_float {
            self.float_val
        } else {
            self.int_val as f64
        }
    }
}

pub fn value_as_number(v: &Value) -> Option<NumOperand> {
    match v {
        Value::Integer(n) | Value::BigInt(n) => Some(NumOperand {
            int_val: *n,
            float_val: *n as f64,
            is_float: false,
        }),
        Value::UnsignedInteger(n) => Some(NumOperand {
            int_val: *n as i64,
            float_val: *n as f64,
            is_float: false,
        }),
        Value::Float(f) => Some(NumOperand {
            int_val: *f as i64,
            float_val: *f,
            is_float: true,
        }),
        Value::Decimal(d) => Some(NumOperand {
            int_val: (*d / 10_000),
            float_val: *d as f64 / 10_000.0,
            is_float: true,
        }),
        Value::Text(s) => {
            if let Ok(n) = s.parse::<i64>() {
                Some(NumOperand {
                    int_val: n,
                    float_val: n as f64,
                    is_float: false,
                })
            } else if let Ok(f) = s.parse::<f64>() {
                Some(NumOperand {
                    int_val: f as i64,
                    float_val: f,
                    is_float: true,
                })
            } else {
                None
            }
        }
        _ => None,
    }
}

/// The scalar function `CAST`: `NULL` when the value has no form in `target`.
pub fn cast_value_to(src: &Value, target: reddb_types::DataType) -> Value {
    super::expression::runtime_cast(src, target).unwrap_or(Value::Null)
}
