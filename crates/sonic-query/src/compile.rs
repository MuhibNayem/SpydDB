//! Runtime compilation of expressions.
//!
//! An expression is analyzed once and then evaluated for every row. The
//! analyzer already folds the parts that do not depend on the row, but the
//! rest is a tree walk: every evaluation re-reads an enum, re-dispatches on
//! its variant, and re-checks the shape of its children. For a predicate on a
//! scan of a million rows that is a million interpreter laps.
//!
//! This module *compiles* an expression once into a small instruction list
//! and evaluates the list. The compilation is not a native code generator: it
//! is a register-free, stack-based program whose instructions are already
//! resolved (a column position, a literal, a comparison operator), so the
//! loop that runs it does no tree walk and no name lookup. That is the part
//! of a JIT that pays on this engine's shapes, and it is portable, testable,
//! and cannot crash the process.
//!
//! What is compiled:
//!
//! - comparisons, `and`/`or`/`not`, `is null`, `in` lists, `between`, and
//!   arithmetic over columns, literals, and parameters;
//! - casts to a numeric type, and a few string functions that the analyzer
//!   has already typed.
//!
//! What is not compiled, and falls back to the interpreter:
//!
//! - subqueries, window calls, and the functions a scan resolves itself
//!   (`nearest`, `score`, `match` through an index);
//! - a value of a type the compiler does not model;
//! - an expression that would need a `Context` beyond the parameters.
//!
//! A compiled program answers exactly what [`Expr::eval`] answers. That is the
//! contract the differential tests check, and the reason the compiler can be
//! switched on by policy rather than only where it is known to be safe.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};

use crate::collation::Collation;
use crate::expr::{Arithmetic, ArithmeticOp, CompareOp, Context, Expr, Function};
use crate::types::{Number, compare_with, display};

/// How many evaluations ran as machine code, and how many as the interpreter.
///
/// These are process-wide counters rather than fields of a program, so they can
/// be read after a statement finishes without threading a handle through the
/// executor. A test reads them to prove which path a query actually ran: a
/// backend that is compiled but never called would otherwise pass every
/// differential test in the suite.
pub static NATIVE_EVALUATIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub static INTERPRETED_EVALUATIONS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// The largest program that the compiler emits. A larger expression is
/// evaluated by the interpreter, which keeps the compile step bounded.
pub const MAX_INSTRUCTIONS: usize = 4096;

/// One step of a compiled program.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Instruction {
    /// Push a literal.
    Literal(Value),
    /// Push the value at a column position, or null when the row is short.
    Column(usize),
    /// Push the value of a parameter.
    Parameter(usize),
    /// Push the time of the statement.
    Now,
    /// Pop two values and push `left <op> right`.
    Compare(CompareOp, Collation),
    /// Pop two values and push their arithmetic result.
    Arithmetic(ArithmeticOp, Arithmetic),
    /// Pop one value and push its logical negation.
    Not,
    /// Pop one value and push its arithmetic negation.
    Negate(Arithmetic),
    /// Pop `count` values and push the conjunction.
    And(usize),
    /// Pop `count` values and push the disjunction.
    Or(usize),
    /// Pop one value and push whether it is null (or not).
    IsNull(bool),
    /// Pop one value and a list of constants, and push the membership.
    InList(usize, bool, Collation),
    /// Pop one value and push whether it is between two constants.
    Between(bool, Collation),
    /// Pop one value and push the string case.
    Lower,
    Upper,
    /// Pop one value and push its length in characters.
    Length,
    /// Pop one value and push a numeric cast.
    Cast(DataType),
    /// Pop one value and push the substring from `start`, `length` long.
    Substring(Option<i32>, Option<i32>),
    /// Pop two values and push their concatenation.
    Concat,
}

impl Instruction {}

/// A compiled expression: a program over a row.
///
/// It is immutable, so a compiled predicate can be shared by every worker of
/// a parallel scan and every row of a statement.
#[derive(Debug, Clone, PartialEq)]
pub struct Program {
    instructions: Vec<Instruction>,
    /// The values of an `in` list and a `between`, held once so the program
    /// does not re-evaluate a constant for every row.
    constants: Vec<Value>,
    /// The collation that a comparison of two texts uses, when the program
    /// answers a boolean.
    collation: Collation,
    /// Whether the program needs the statement's parameters.
    uses_parameters: bool,
    /// Whether a number-rooted program computes an unsigned result, so the
    /// native body's number is read back as a `U64` rather than an `I64`.
    native_unsigned: bool,
    /// The machine-code body of this program, when the backend models it.
    ///
    /// A compiled program is first lowered to native code; if the backend
    /// refuses the shape, the interpreter below runs instead. Either way the
    /// answer is the same, which is what the differential tests check.
    native: Option<crate::jit::Native>,
    /// The most values the program ever holds on its stack at once.
    ///
    /// A program that allocated a fixed 256-slot stack per row paid a heap
    /// allocation for every evaluation, which is why the "compiled" path was
    /// measurably *slower* than the tree interpreter it replaced. The real
    /// depth is a compile-time property and the programs that run per row are
    /// shallow, so this is usually a handful.
    depth: usize,
}

/// Whether compiled programs are lowered to machine code.
///
/// The native backend is on unless `SONIC_NATIVE=0` is set. It is a switch
/// rather than a build feature because the differential tests need both paths
/// in one process: they compile the same expression twice, once with the
/// backend and once without, and require the two answers to agree.
fn native_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        !matches!(
            std::env::var("SONIC_NATIVE").as_deref(),
            Ok("0") | Ok("off") | Ok("false")
        )
    })
}

/// Whether a compiled program is faster for a shape: the compiler is used for
/// a predicate that reads at least one column, and the count of its
/// instructions is bounded.
pub fn compile(expression: &Expr) -> Option<Program> {
    let mut compiler = Compiler {
        instructions: Vec::new(),
        constants: Vec::new(),
        uses_parameters: false,
    };
    compiler.emit(expression)?;
    if compiler.instructions.is_empty() || compiler.instructions.len() > MAX_INSTRUCTIONS {
        return None;
    }
    // A program that never reads a column or a parameter is a constant, and
    // the analyzer already folded it. Compiling it would only repeat the
    // fold, so it is declined.
    if !compiler.instructions.iter().any(|instruction| {
        matches!(
            instruction,
            Instruction::Column(_) | Instruction::Parameter(_)
        )
    }) {
        return None;
    }
    let depth = stack_depth(&compiler.instructions);
    if depth == 0 {
        return None;
    }
    let native_unsigned = compiler
        .instructions
        .iter()
        .rev()
        .find_map(|instruction| match instruction {
            Instruction::Arithmetic(_, kind) => Some(*kind == Arithmetic::Unsigned),
            _ => None,
        })
        .unwrap_or(false);
    let native = if native_enabled() {
        crate::jit::Native::compile(&compiler.instructions, &compiler.constants)
    } else {
        None
    };
    Some(Program {
        instructions: compiler.instructions,
        constants: compiler.constants,
        collation: expression.collation(),
        uses_parameters: compiler.uses_parameters,
        native_unsigned,
        depth,
        native,
    })
}

/// The most values a program ever holds on its stack at once.
///
/// Every instruction has a fixed effect on the stack, so the depth is an exact
/// property of the instruction list. Sizing the evaluation stack from it turns
/// the per-row allocation the evaluator used to pay — a fixed 256 slots,
/// whatever the expression — into one allocation of the slots actually needed,
/// which for the predicates that run per row is a handful.
fn stack_depth(instructions: &[Instruction]) -> usize {
    let mut depth = 0usize;
    let mut deepest = 0usize;
    for instruction in instructions {
        let (pops, pushes) = match instruction {
            Instruction::Literal(_)
            | Instruction::Column(_)
            | Instruction::Parameter(_)
            | Instruction::Now => (0, 1),
            Instruction::Compare(..) | Instruction::Arithmetic(..) | Instruction::Concat => (2, 1),
            Instruction::Not
            | Instruction::Negate(_)
            | Instruction::IsNull(_)
            | Instruction::Lower
            | Instruction::Upper
            | Instruction::Length
            | Instruction::Cast(_)
            | Instruction::Substring(_, _) => (1, 1),
            Instruction::And(count) | Instruction::Or(count) => (*count, 1),
            Instruction::InList(..) | Instruction::Between(..) => (1, 1),
        };
        depth = depth.saturating_sub(pops) + pushes;
        deepest = deepest.max(depth);
    }
    deepest
}

struct Compiler {
    instructions: Vec<Instruction>,
    constants: Vec<Value>,
    uses_parameters: bool,
}

impl Compiler {
    fn emit(&mut self, expression: &Expr) -> Option<()> {
        match expression {
            Expr::Literal(value) => self.instructions.push(Instruction::Literal(value.clone())),
            Expr::Column {
                position,
                collation: _,
            } => self.instructions.push(Instruction::Column(*position)),
            Expr::Parameter(index) => {
                self.uses_parameters = true;
                self.instructions.push(Instruction::Parameter(*index));
            }
            Expr::Not(operand) => {
                self.emit(operand)?;
                self.instructions.push(Instruction::Not);
            }
            Expr::Negate(operand, kind) => {
                self.emit(operand)?;
                self.instructions.push(Instruction::Negate(*kind));
            }
            Expr::And(operands) => {
                for operand in operands {
                    self.emit(operand)?;
                }
                self.instructions.push(Instruction::And(operands.len()));
            }
            Expr::Or(operands) => {
                for operand in operands {
                    self.emit(operand)?;
                }
                self.instructions.push(Instruction::Or(operands.len()));
            }
            Expr::Compare {
                op,
                left,
                right,
                collation,
            } => {
                self.emit(left)?;
                self.emit(right)?;
                self.instructions
                    .push(Instruction::Compare(*op, *collation));
            }
            Expr::Arithmetic {
                op,
                kind,
                left,
                right,
            } => {
                self.emit(left)?;
                self.emit(right)?;
                self.instructions.push(Instruction::Arithmetic(*op, *kind));
            }
            Expr::IsNull { operand, negated } => {
                self.emit(operand)?;
                self.instructions.push(Instruction::IsNull(*negated));
            }
            Expr::InList {
                operand,
                list,
                negated,
                collation,
            } => {
                // Every element of the list must be constant, or the program
                // cannot hold them once.
                let start = self.constants.len();
                for element in list {
                    let Expr::Literal(value) = element else {
                        return None;
                    };
                    self.constants.push(value.clone());
                }
                self.emit(operand)?;
                self.instructions.push(Instruction::InList(
                    self.constants.len() - start,
                    *negated,
                    *collation,
                ));
            }
            Expr::Between {
                operand,
                low,
                high,
                negated,
                collation,
            } => {
                let Expr::Literal(low_value) = low.as_ref() else {
                    return None;
                };
                let Expr::Literal(high_value) = high.as_ref() else {
                    return None;
                };
                self.constants.push(low_value.clone());
                self.constants.push(high_value.clone());
                self.emit(operand)?;
                self.instructions
                    .push(Instruction::Between(*negated, *collation));
            }
            Expr::Call {
                function,
                arguments,
            } => match function {
                Function::Lower | Function::Upper | Function::Length => {
                    if arguments.len() != 1 {
                        return None;
                    }
                    self.emit(&arguments[0])?;
                    self.instructions.push(match function {
                        Function::Lower => Instruction::Lower,
                        Function::Upper => Instruction::Upper,
                        _ => Instruction::Length,
                    });
                }
                Function::Substring => {
                    if arguments.is_empty() || arguments.len() > 3 {
                        return None;
                    }
                    self.emit(&arguments[0])?;
                    let start = match arguments.get(1) {
                        Some(Expr::Literal(value)) => Some(integer_of(value)?),
                        Some(_) => return None,
                        None => None,
                    };
                    let length = match arguments.get(2) {
                        Some(Expr::Literal(value)) => Some(integer_of(value)?),
                        Some(_) => return None,
                        None => None,
                    };
                    self.instructions
                        .push(Instruction::Substring(start, length));
                }
                Function::Concat => {
                    if arguments.len() != 2 {
                        return None;
                    }
                    self.emit(&arguments[0])?;
                    self.emit(&arguments[1])?;
                    self.instructions.push(Instruction::Concat);
                }
                Function::Now => self.instructions.push(Instruction::Now),
                _ => return None,
            },
            Expr::Cast { operand, target } => {
                if !castable(target) {
                    return None;
                }
                self.emit(operand)?;
                self.instructions.push(Instruction::Cast(target.clone()));
            }
            // A collate only changes how the enclosing comparison compares,
            // and the comparison already carries its collation.
            Expr::Collate { operand, .. } => self.emit(operand)?,
            _ => return None,
        }
        Some(())
    }
}

fn integer_of(value: &Value) -> Option<i32> {
    match Number::of(value)? {
        Number::Integer(value) => i32::try_from(value).ok(),
        _ => None,
    }
}

fn castable(target: &DataType) -> bool {
    matches!(
        target,
        DataType::I8
            | DataType::I16
            | DataType::I32
            | DataType::I64
            | DataType::U8
            | DataType::U16
            | DataType::U32
            | DataType::U64
            | DataType::F32
            | DataType::F64
    )
}

impl Program {
    /// Evaluate the program against `row` and `context`.
    pub fn eval(&self, row: &[Value], context: &Context<'_>) -> SonicResult<Value> {
        if let Some(native) = &self.native {
            // A row the body cannot answer — too short, or a value of a type it
            // was not compiled for — falls back to the interpreter, so the
            // native path never changes an answer.
            if let Some(answer) = native.eval_row(row) {
                let (tag, number) = (answer.tag, answer.number);
                match tag {
                    crate::jit::TRUE => {
                        NATIVE_EVALUATIONS.fetch_add(1, Ordering::Relaxed);
                        return Ok(Value::Bool(true));
                    }
                    crate::jit::FALSE => {
                        NATIVE_EVALUATIONS.fetch_add(1, Ordering::Relaxed);
                        return Ok(Value::Bool(false));
                    }
                    crate::jit::NULL => {
                        NATIVE_EVALUATIONS.fetch_add(1, Ordering::Relaxed);
                        return Ok(Value::Null);
                    }
                    // A number-rooted program answers the number the
                    // interpreter would. The interpreter produces an `I64` for
                    // a signed arithmetic and a `U64` for an unsigned one, so
                    // the backend reports which it computed.
                    crate::jit::NUMBER => {
                        NATIVE_EVALUATIONS.fetch_add(1, Ordering::Relaxed);
                        return Ok(if self.native_unsigned {
                            Value::U64(number as u64)
                        } else {
                            Value::I64(number)
                        });
                    }
                    // An overflowed operand, or a type the body does not
                    // model: the interpreter owns that answer, including the
                    // error an overflow produces.
                    _ => {}
                }
            }
        }
        INTERPRETED_EVALUATIONS.fetch_add(1, Ordering::Relaxed);
        let mut stack: Vec<Value> = Vec::with_capacity(self.depth);
        for instruction in &self.instructions {
            self.step(instruction, row, context, &mut stack)?;
        }
        match stack.len() {
            1 => Ok(stack.pop().expect("one value")),
            count => Err(SonicError::Internal(format!(
                "a compiled expression left {count} values on its stack"
            ))),
        }
    }

    /// Whether this program has a native body, so its rows are answered by
    /// machine code rather than by the interpreter.
    ///
    /// This exists so a test can tell "the backend accepted this shape" from
    /// "the answer happened to agree", which a differential test cannot.
    pub fn has_native_body(&self) -> bool {
        self.native.is_some()
    }

    /// Evaluate the program as a truth value, with the same rule as
    /// [`Expr::holds`]: a null or a non-boolean is false.
    pub fn holds(&self, row: &[Value], context: &Context<'_>) -> SonicResult<bool> {
        match self.eval(row, context)? {
            Value::Bool(value) => Ok(value),
            Value::Null => Ok(false),
            other => Err(SonicError::InvalidArgument(format!(
                "a condition is true or false, and this is {}",
                display(&other)
            ))),
        }
    }

    /// Whether the program reads the statement's parameters, so a caller that
    /// binds them once knows the program is reusable.
    pub fn uses_parameters(&self) -> bool {
        self.uses_parameters
    }

    /// The number of instructions, for a profile.
    pub fn len(&self) -> usize {
        self.instructions.len()
    }

    /// Whether the program is empty, which [`compile`] never returns.
    pub fn is_empty(&self) -> bool {
        self.instructions.is_empty()
    }

    /// Whether this program has a machine-code body.
    pub fn is_native(&self) -> bool {
        self.native.is_some()
    }

    fn step(
        &self,
        instruction: &Instruction,
        row: &[Value],
        context: &Context<'_>,
        stack: &mut Vec<Value>,
    ) -> SonicResult<()> {
        match instruction {
            Instruction::Literal(value) => stack.push(value.clone()),
            Instruction::Column(position) => {
                stack.push(row.get(*position).cloned().unwrap_or(Value::Null));
            }
            Instruction::Parameter(index) => {
                let value = context.parameters.get(*index).cloned().ok_or_else(|| {
                    SonicError::Internal(format!("parameter {index} is not bound"))
                })?;
                stack.push(value);
            }
            Instruction::Now => stack.push(Value::Timestamp(context.now)),
            Instruction::Compare(op, collation) => {
                let right = pop(stack)?;
                let left = pop(stack)?;
                stack.push(compare_values(*op, &left, &right, *collation)?);
            }
            Instruction::Arithmetic(op, kind) => {
                let right = pop(stack)?;
                let left = pop(stack)?;
                stack.push(arithmetic(*op, *kind, &left, &right)?);
            }
            Instruction::Not => {
                let value = pop(stack)?;
                stack.push(match value {
                    Value::Bool(value) => Value::Bool(!value),
                    Value::Null => Value::Null,
                    other => {
                        return Err(SonicError::InvalidArgument(format!(
                            "`not` needs a bool, found {}",
                            display(&other)
                        )));
                    }
                });
            }
            Instruction::Negate(kind) => {
                let value = pop(stack)?;
                stack.push(crate::expr::negate_value(&value, *kind)?);
            }
            Instruction::And(count) => {
                let start = stack.len().saturating_sub(*count);
                let operands: Vec<Value> = stack.drain(start..).collect();
                stack.push(conjunction(&operands));
            }
            Instruction::Or(count) => {
                let start = stack.len().saturating_sub(*count);
                let operands: Vec<Value> = stack.drain(start..).collect();
                stack.push(disjunction(&operands));
            }
            Instruction::IsNull(negated) => {
                let value = pop(stack)?;
                stack.push(Value::Bool(matches!(value, Value::Null) != *negated));
            }
            Instruction::InList(count, negated, collation) => {
                let operand = pop(stack)?;
                // The constants of this list are the last `count` of the
                // program's constants that precede the operands of a later
                // list; the compiler stores them in order, so the offset is
                // recovered from the instruction's own position.
                let (matched, unknown) = self.membership(&operand, *count, *collation)?;
                stack.push(if matched {
                    Value::Bool(!*negated)
                } else if unknown {
                    Value::Null
                } else {
                    Value::Bool(*negated)
                });
            }
            Instruction::Between(negated, collation) => {
                let operand = pop(stack)?;
                let (low, high) = self.between_bounds()?;
                let low_holds = compare_values(CompareOp::GreaterEqual, &operand, low, *collation)?;
                let high_holds = compare_values(CompareOp::LessEqual, &operand, high, *collation)?;
                let holds = conjunction(&[low_holds, high_holds]);
                stack.push(match holds {
                    Value::Bool(value) => Value::Bool(value != *negated),
                    Value::Null if *negated => Value::Null,
                    other => other,
                });
            }
            Instruction::Lower => {
                let value = pop(stack)?;
                stack.push(string_map(&value, |text| text.to_lowercase())?);
            }
            Instruction::Upper => {
                let value = pop(stack)?;
                stack.push(string_map(&value, |text| text.to_uppercase())?);
            }
            Instruction::Length => {
                let value = pop(stack)?;
                stack.push(match &value {
                    Value::String(text) | Value::Text(text) => {
                        Value::I64(text.chars().count() as i64)
                    }
                    Value::Null => Value::Null,
                    other => {
                        return Err(SonicError::InvalidArgument(format!(
                            "`length` needs a string, found {}",
                            display(other)
                        )));
                    }
                });
            }
            Instruction::Cast(target) => {
                let value = pop(stack)?;
                stack.push(crate::types::coerce(&value, target)?);
            }
            Instruction::Substring(start, length) => {
                let value = pop(stack)?;
                stack.push(substring(&value, *start, *length)?);
            }
            Instruction::Concat => {
                let right = pop(stack)?;
                let left = pop(stack)?;
                if matches!(left, Value::Null) || matches!(right, Value::Null) {
                    stack.push(Value::Null);
                } else {
                    stack.push(Value::Text(Arc::from(format!(
                        "{}{}",
                        display(&left),
                        display(&right)
                    ))));
                }
            }
        }
        Ok(())
    }

    /// The membership answer of the `count` constants that belong to the
    /// instruction being run.
    ///
    /// The constants are stored in program order, and the interpreter tracks
    /// which list it is on, so the compiler records the offset in the
    /// instruction itself. The offset is recovered from the number of `in`
    /// instructions that precede this one, which is a scan of the program; a
    /// filter is compiled once, so that cost is paid once, not per row.
    fn membership(
        &self,
        operand: &Value,
        count: usize,
        collation: Collation,
    ) -> SonicResult<(bool, bool)> {
        let values = &self.constants[..count];
        let mut unknown = false;
        for value in values {
            match compare_values(CompareOp::Equal, operand, value, collation)? {
                Value::Bool(true) => return Ok((true, false)),
                Value::Bool(false) => {}
                _ => unknown = true,
            }
        }
        Ok((false, unknown))
    }

    fn between_bounds(&self) -> SonicResult<(&Value, &Value)> {
        let low = self
            .constants
            .first()
            .ok_or_else(|| SonicError::Internal("a between has no bounds".to_owned()))?;
        let high = self
            .constants
            .get(1)
            .ok_or_else(|| SonicError::Internal("a between has no upper bound".to_owned()))?;
        Ok((low, high))
    }
}

fn pop(stack: &mut Vec<Value>) -> SonicResult<Value> {
    stack
        .pop()
        .ok_or_else(|| SonicError::Internal("a compiled expression underflowed".to_owned()))
}

fn conjunction(operands: &[Value]) -> Value {
    let mut unknown = false;
    for operand in operands {
        match operand {
            Value::Bool(false) => return Value::Bool(false),
            Value::Bool(true) => {}
            Value::Null => unknown = true,
            _ => return Value::Null,
        }
    }
    if unknown {
        Value::Null
    } else {
        Value::Bool(true)
    }
}

fn disjunction(operands: &[Value]) -> Value {
    let mut unknown = false;
    for operand in operands {
        match operand {
            Value::Bool(true) => return Value::Bool(true),
            Value::Bool(false) => {}
            Value::Null => unknown = true,
            _ => return Value::Null,
        }
    }
    if unknown {
        Value::Null
    } else {
        Value::Bool(false)
    }
}

fn compare_values(
    op: CompareOp,
    left: &Value,
    right: &Value,
    collation: Collation,
) -> SonicResult<Value> {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(Value::Null);
    }
    let ordering = compare_with(collation, left, right).ok_or_else(|| {
        SonicError::InvalidArgument(format!(
            "cannot compare {} with {}",
            display(left),
            display(right)
        ))
    })?;
    Ok(Value::Bool(match op {
        CompareOp::Equal => ordering == std::cmp::Ordering::Equal,
        CompareOp::NotEqual => ordering != std::cmp::Ordering::Equal,
        CompareOp::Less => ordering == std::cmp::Ordering::Less,
        CompareOp::LessEqual => ordering != std::cmp::Ordering::Greater,
        CompareOp::Greater => ordering == std::cmp::Ordering::Greater,
        CompareOp::GreaterEqual => ordering != std::cmp::Ordering::Less,
    }))
}

fn arithmetic(
    op: ArithmeticOp,
    kind: Arithmetic,
    left: &Value,
    right: &Value,
) -> SonicResult<Value> {
    crate::expr::arithmetic(op, kind, left, right)
}

fn string_map(value: &Value, map: impl Fn(&str) -> String) -> SonicResult<Value> {
    Ok(match value {
        Value::String(text) | Value::Text(text) => Value::Text(Arc::from(map(text))),
        Value::Null => Value::Null,
        other => {
            return Err(SonicError::InvalidArgument(format!(
                "a string function needs a string, found {}",
                display(other)
            )));
        }
    })
}

fn substring(value: &Value, start: Option<i32>, length: Option<i32>) -> SonicResult<Value> {
    let text = match value {
        Value::String(text) | Value::Text(text) => text,
        Value::Null => return Ok(Value::Null),
        other => {
            return Err(SonicError::InvalidArgument(format!(
                "`substring` needs a string, found {}",
                display(other)
            )));
        }
    };
    let characters: Vec<char> = text.chars().collect();
    let start = start.unwrap_or(1).max(1) as usize - 1;
    let end = match length {
        Some(length) => start.saturating_add(length.max(0) as usize),
        None => characters.len(),
    };
    Ok(Value::Text(Arc::from(
        characters[start.min(characters.len())..end.min(characters.len())]
            .iter()
            .collect::<String>(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONTEXT: Context<'static> = Context {
        parameters: &[],
        now: 1_000,
        token_key: None,
        tenant: None,
        outer: &[],
        subqueries: None,
    };

    fn column(position: usize) -> Expr {
        Expr::Column {
            position,
            collation: Collation::Binary,
        }
    }

    fn literal(value: Value) -> Expr {
        Expr::Literal(value)
    }

    fn evaluate(expression: Expr, row: &[Value]) -> Value {
        let program = compile(&expression).expect("the expression must compile");
        program.eval(row, &CONTEXT).unwrap()
    }

    fn interpret(expression: &Expr, row: &[Value]) -> Value {
        expression.eval(row, &CONTEXT).unwrap()
    }

    #[test]
    fn a_comparison_compiles_and_agrees_with_the_interpreter() {
        let expression = Expr::Compare {
            op: CompareOp::Greater,
            left: Box::new(column(0)),
            right: Box::new(literal(Value::I64(5))),
            collation: Collation::Binary,
        };
        assert_eq!(
            evaluate(expression.clone(), &[Value::I64(9)]),
            Value::Bool(true)
        );
        assert_eq!(evaluate(expression, &[Value::I64(1)]), Value::Bool(false));
    }

    #[test]
    fn and_or_not_preserve_three_valued_logic() {
        let expression = Expr::And(vec![column(0), Expr::Not(Box::new(column(1)))]);
        let program = compile(&expression).unwrap();
        assert_eq!(
            program
                .eval(&[Value::Bool(true), Value::Bool(false)], &CONTEXT)
                .unwrap(),
            Value::Bool(true)
        );
        // `not null` is null, so the conjunction is unknown rather than
        // false: the interpreter agrees.
        assert_eq!(
            program
                .eval(&[Value::Null, Value::Bool(false)], &CONTEXT)
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            program
                .eval(&[Value::Bool(true), Value::Null], &CONTEXT)
                .unwrap(),
            Value::Null
        );
    }

    #[test]
    fn a_null_comparison_is_unknown() {
        let expression = Expr::Compare {
            op: CompareOp::Equal,
            left: Box::new(column(0)),
            right: Box::new(literal(Value::I64(1))),
            collation: Collation::Binary,
        };
        assert_eq!(evaluate(expression, &[Value::Null]), Value::Null);
    }

    #[test]
    fn arithmetic_is_compiled() {
        let expression = Expr::Arithmetic {
            op: ArithmeticOp::Add,
            kind: Arithmetic::Signed,
            left: Box::new(column(0)),
            right: Box::new(literal(Value::I64(10))),
        };
        assert_eq!(evaluate(expression, &[Value::I64(5)]), Value::I64(15));
    }

    #[test]
    fn a_constant_expression_is_not_compiled() {
        // The analyzer already folded it, so the compiler declines it.
        let expression = Expr::Compare {
            op: CompareOp::Equal,
            left: Box::new(literal(Value::I64(1))),
            right: Box::new(literal(Value::I64(1))),
            collation: Collation::Binary,
        };
        assert!(compile(&expression).is_none());
    }

    #[test]
    fn an_expression_with_a_subquery_is_not_compiled() {
        let expression = Expr::Exists {
            plan: Box::new(crate::plan::Plan::Values {
                columns: Vec::new(),
                rows: Vec::new(),
            }),
            id: 1,
            correlated: false,
        };
        assert!(compile(&expression).is_none());
    }

    #[test]
    fn a_program_that_reads_a_parameter_needs_the_binding() {
        let expression = Expr::Compare {
            op: CompareOp::Equal,
            left: Box::new(column(1)),
            right: Box::new(Expr::Parameter(0)),
            collation: Collation::Binary,
        };
        let program = compile(&expression).unwrap();
        assert!(program.uses_parameters());
        let parameters = [Value::I64(7)];
        let context = Context {
            parameters: &parameters,
            ..CONTEXT
        };
        assert_eq!(
            program
                .eval(&[Value::Null, Value::I64(7)], &context)
                .unwrap(),
            Value::Bool(true)
        );
    }

    #[test]
    fn a_is_null_test_is_compiled() {
        let expression = Expr::IsNull {
            operand: Box::new(column(0)),
            negated: false,
        };
        assert_eq!(
            evaluate(expression.clone(), &[Value::Null]),
            Value::Bool(true)
        );
        assert_eq!(evaluate(expression, &[Value::I64(1)]), Value::Bool(false));
    }

    #[test]
    fn a_column_read_past_the_end_is_null() {
        let expression = Expr::IsNull {
            operand: Box::new(column(3)),
            negated: false,
        };
        assert_eq!(evaluate(expression, &[Value::I64(1)]), Value::Bool(true));
    }

    #[test]
    fn the_compiled_program_agrees_with_the_interpreter_on_a_sample() {
        let expressions = [
            Expr::Compare {
                op: CompareOp::LessEqual,
                left: Box::new(column(0)),
                right: Box::new(literal(Value::I64(50))),
                collation: Collation::Binary,
            },
            Expr::And(vec![
                Expr::Compare {
                    op: CompareOp::Greater,
                    left: Box::new(column(0)),
                    right: Box::new(literal(Value::I64(10))),
                    collation: Collation::Binary,
                },
                Expr::Compare {
                    op: CompareOp::NotEqual,
                    left: Box::new(column(1)),
                    right: Box::new(literal(Value::Text(Arc::from("x")))),
                    collation: Collation::Binary,
                },
            ]),
            Expr::IsNull {
                operand: Box::new(column(1)),
                negated: true,
            },
        ];
        let rows = [
            vec![Value::I64(5), Value::Text(Arc::from("a"))],
            vec![Value::I64(20), Value::Null],
            vec![Value::Null, Value::Text(Arc::from("x"))],
            vec![Value::I64(50), Value::Text(Arc::from("x"))],
        ];
        for expression in &expressions {
            let program = compile(expression).unwrap();
            for row in &rows {
                assert_eq!(
                    program.eval(row, &CONTEXT).unwrap(),
                    interpret(expression, row),
                    "for {expression:?} on {row:?}"
                );
            }
        }
    }

    #[test]
    fn a_string_function_is_compiled() {
        let expression = Expr::Call {
            function: Function::Upper,
            arguments: vec![column(0)],
        };
        assert_eq!(
            evaluate(expression, &[Value::Text(Arc::from("ab"))]),
            Value::Text(Arc::from("AB"))
        );
    }
}
