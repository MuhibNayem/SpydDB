//! A native-code backend for compiled expressions.
//!
//! [`crate::compile`] resolves an analyzed expression into a stack program and
//! evaluates it with an interpreter loop. That loop is tree-free, but every
//! instruction still moves a [`Value`](sonic_core::types::datum::Value): the
//! interpreter clones one per operand into a stack slot, pops it, and runs the
//! generic comparison, which resolves the collation and re-checks the types of
//! both sides for every row.
//!
//! This module lowers the same program to machine code. Cranelift emits the
//! body, so the per-row work becomes a handful of loads and compares with no
//! allocation and no `Value` at all.
//!
//! # What is compiled natively
//!
//! Only shapes whose answer the calling convention can express, and only over
//! the numeric types the backend models:
//!
//! - a modelled numeric column compared with a modelled numeric literal, and
//!   `and`, `or`, `not` over such comparisons, preserving SQL three-valued
//!   logic exactly;
//! - signed integer arithmetic over modelled columns and literals, feeding one
//!   of those comparisons **or standing alone as the answer**;
//! - `is null` and `is not null`, which are never unknown and so take the
//!   opposite rule from a comparison;
//! - `in` and `not in` over a list of numeric constants, and `between` /
//!   `not between` over a numeric range, including the rule that a null operand
//!   answers null rather than false;
//! - arithmetic negation, which reports an overflow for the one operand whose
//!   negation does not fit.
//!
//! Everything else — text, any collation but the binary one, casts, substrings,
//! floating point, unsigned arithmetic — keeps the stack interpreter. The
//! native path is an optimisation and never a semantic change: a program either
//! has a native body that answers exactly what the interpreter answers, or it
//! has none.
//!
//! # The calling convention
//!
//! ```text
//! extern "C" fn(row: *const i64, nulls: *const u8) -> NativeAnswer
//! ```
//!
//! `row` holds the 64-bit value of each column the body reads, `nulls` holds one
//! byte per slot saying whether that value is null, and the answer is a tag and
//! a number: the tag is a tri-state — [`FALSE`], [`TRUE`], or [`NULL`] — for a
//! program that answers a condition, or [`NUMBER`] for one rooted at arithmetic,
//! in which case the number travels beside it. Two registers rather than one
//! byte is what lets an arithmetic projection be compiled at all. The function reads only its
//! arguments, so it holds no reference into the engine and any worker of a
//! parallel scan may call it.
//!
//! # Why this is safe
//!
//! The generated code indexes nothing: it loads a fixed slot of `row` and a
//! fixed slot of `nulls` and returns a byte. The slot count and the column
//! order are fixed when the body is compiled, and a value of a type the backend
//! does not model makes [`Native::compile`] return `None` instead of guessing.

use std::sync::Arc;

use cranelift_codegen::ir::condcodes::IntCC;
use cranelift_codegen::ir::types::I64;
use cranelift_codegen::ir::{AbiParam, InstBuilder, Signature, Value as Register};
use cranelift_codegen::settings::{self, Configurable};
use cranelift_frontend::{FunctionBuilder, FunctionBuilderContext};
use cranelift_jit::{JITBuilder, JITModule};
use cranelift_module::{Linkage, Module, default_libcall_names};

use sonic_core::types::datum::Value;

use crate::collation::Collation;
use crate::compile::Instruction;
use crate::expr::{Arithmetic, ArithmeticOp, CompareOp};

// The tags are `i64` because they travel in the first return register as a
// full machine word. A narrower type would make the returned struct nine bytes,
// which `Win64` returns in memory rather than in registers.

/// A tri-state result.
pub const FALSE: i64 = 0;
pub const TRUE: i64 = 1;
pub const NULL: i64 = 2;
/// The body could not answer: an operand is of a type it does not model, or an
/// arithmetic overflowed. The caller must use the interpreter, which owns both
/// of those answers.
pub const FALLBACK: i64 = 3;
/// The body answered a number rather than a truth value; the value travels in
/// the second return register.
pub const NUMBER: i64 = 4;

/// The signature of a generated body.
///
/// The body returns the tag in the single integer return register — a tri-state
/// for a boolean program, or [`NUMBER`] when it answered a number — and writes
/// that number through `out` when the tag is [`NUMBER`].
///
/// One return value and one out-pointer, rather than two return values, because
/// the two conventions do not agree on more than one. Cranelift returns
/// `WindowsFastcall` integers in `rax` and puts any second value on the stack;
/// `SystemV` returns the first two in `rax` and `rdx`. A body compiled to return
/// two values therefore has a different ABI per platform, and a caller declared
/// with `extern "C"` reads whichever the platform actually does. The previous
/// declaration asked for two values in registers and got garbage in the second
/// on Windows — the tag was fine, the number was a stray pointer, and every
/// natively compiled predicate fell back or answered wrongly.
///
/// A single integer return plus an out-pointer has one meaning under both
/// conventions, and it is the shape Cranelift documents for anything that does
/// not fit its single-register return.
pub type NativePredicate =
    unsafe extern "C" fn(row: *const i64, nulls: *const u8, out: *mut i64) -> i64;

/// What one evaluation answered.
///
/// A Rust struct rather than an FFI type: the body returns the tag and writes
/// the number through a pointer, so this is assembled by `eval_row` from the
/// two and never crosses the ABI itself.
#[derive(Clone, Copy, Debug)]
pub struct NativeAnswer {
    /// The tri-state, or [`NUMBER`].
    pub tag: i64,
    /// The number a [`NUMBER`] answer carries, otherwise meaningless.
    pub number: i64,
}

/// One node of the expression the backend emits.
///
/// A node is either a number (which is never null) or a tri-state boolean. The
/// two are kept apart so that a comparison knows whether it has to check a null
/// slot, which is the one piece of SQL semantics an optimiser can get wrong.
#[derive(Debug, Clone, PartialEq)]
enum Node {
    /// The value of a column slot.
    Column(usize),
    /// A literal.
    Integer(i64),
    /// Arithmetic over two numbers.
    ///
    /// The interpreter answers an error when the result does not fit the type,
    /// so the native body cannot simply wrap. It computes the result and
    /// whether it overflowed, and the caller answers with the interpreter
    /// (which produces the error) when it did.
    Arithmetic(ArithmeticOp, usize, usize),
    /// A comparison of two numbers, null when any guarded slot is null.
    ///
    /// The guards are the column slots whose null byte decides whether the
    /// comparison is unknown. Carrying them on the node is what keeps the
    /// generated code from needing a second pass: the comparison emits its own
    /// null check.
    Compare {
        op: CompareOp,
        left: usize,
        right: usize,
        guards: Vec<usize>,
    },
    /// A three-valued conjunction or disjunction.
    And(usize, usize),
    Or(usize, usize),
    /// A number as a truth value: false, true, or null.
    ///
    /// A boolean column is a number like any other until something asks it for
    /// a truth value, so the coercion happens here rather than at the load.
    Truthy {
        value: usize,
        guards: Vec<usize>,
    },
    /// A three-valued negation.
    Not(usize),
    /// Whether a number is null: never null itself, because `is null` answers
    /// for a null operand rather than being unknown.
    IsNull {
        value: usize,
        guards: Vec<usize>,
        negated: bool,
    },
    /// Membership in a list of constants: true, false, or null when the operand
    /// is null and no element matched.
    InList {
        value: usize,
        guards: Vec<usize>,
        /// The constants to compare against, as numbers.
        items: Vec<i64>,
        negated: bool,
    },
    /// A number within an inclusive range of constants.
    Between {
        value: usize,
        guards: Vec<usize>,
        low: i64,
        high: i64,
        negated: bool,
    },
    /// Arithmetic negation of a number.
    ///
    /// Negating `i64::MIN` does not fit, so the body reports an overflow the
    /// same way an arithmetic node does; the interpreter, which owns the error,
    /// answers that row.
    Negate {
        value: usize,
        guards: Vec<usize>,
    },
}

/// The expression in postfix order, with the columns it reads.
struct Lowered {
    nodes: Vec<Node>,
    root: usize,
    /// The columns the body reads, indexed by the slot the body uses.
    columns: Vec<usize>,
    /// Whether the root is a number rather than a truth value, in which case the
    /// body answers [`NUMBER`] and the number itself.
    root_is_number: bool,
    /// The column slots whose null byte makes a numeric root null.
    root_guards: Vec<usize>,
}

/// A native body for one compiled program, shared by every clone of it.
///
/// A program is cloned into every worker of a parallel scan, and cloning the
/// code would re-emit and re-link it. The body is immutable, so the clone is a
/// reference count.
#[derive(Clone)]
pub struct Native {
    function: NativePredicate,
    columns: Vec<usize>,
    /// The JIT module that owns the code, dropped with the body.
    ///
    /// It is `Send` but not `Sync`, because it caches symbol lookups in a
    /// `RefCell`. The generated function is pure and is called through a
    /// pointer, so the module itself is never touched again: it is held only
    /// to keep the code mapped, and a mutex makes that ownership shareable
    /// without making the call path take a lock.
    _module: Arc<std::sync::Mutex<JITModule>>,
}

impl PartialEq for Native {
    /// Two bodies are the same body when they name the same code.
    fn eq(&self, other: &Self) -> bool {
        self.function as usize == other.function as usize
    }
}

impl std::fmt::Debug for Native {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Native")
            .field("columns", &self.columns)
            .finish()
    }
}

thread_local! {
    /// The buffers one thread reuses for every native evaluation.
    static SCRATCH: std::cell::RefCell<Scratch> =
        const {
            std::cell::RefCell::new(Scratch {
                values: Vec::new(),
                nulls: Vec::new(),
                answer: 0,
            })
        };
}

/// The buffers of one thread's native evaluations.
struct Scratch {
    values: Vec<i64>,
    nulls: Vec<u8>,
    /// Where a `NUMBER` answer's value is written. One word per thread, reused
    /// for every row, so the out-pointer never changes and nothing allocates in
    /// the hot loop.
    answer: i64,
}

impl Native {
    /// Lower a program to machine code, or `None` for a shape the backend does
    /// not model.
    pub(crate) fn compile(instructions: &[Instruction], constants: &[Value]) -> Option<Native> {
        let lowered = lower(instructions, constants)?;
        let mut flags = settings::builder();
        flags.set("is_pic", "false").ok()?;
        let isa = cranelift_native::builder()
            .ok()?
            .finish(settings::Flags::new(flags))
            .ok()?;
        // The calling convention has to be the one the host actually uses.
        // Hardcoding `SystemV` compiled a body whose arguments arrive in the
        // wrong registers on Windows, which calls in `Win64` — the generated
        // function then read its row and null buffers out of `rcx`/`rdx`, which
        // on that platform hold something else entirely, and faulted. Asking
        // the ISA answers `Win64` there and `SystemV` on SysV targets, so the
        // body matches whoever calls it.
        let signature = {
            let mut signature = Signature::new(isa.default_call_conv());
            signature.params.push(AbiParam::new(I64));
            signature.params.push(AbiParam::new(I64));
            // The address the number is written to, used only for `NUMBER`.
            signature.params.push(AbiParam::new(I64));
            // The tag alone. A number answer travels through the out-pointer.
            signature.returns.push(AbiParam::new(I64));
            signature
        };
        let frontend = isa.frontend_config();
        let mut module = JITModule::new(JITBuilder::with_isa(isa, default_libcall_names()));
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let name = format!(
            "sonic_predicate_{}",
            COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let id = module
            .declare_function(&name, Linkage::Export, &signature)
            .ok()?;
        let mut context = module.make_context();
        context.func.signature = signature;
        let mut builder_context = FunctionBuilderContext::new();
        {
            let mut builder = FunctionBuilder::new(&mut context.func, &mut builder_context);
            let entry = builder.create_block();
            builder.append_block_params_for_function_params(entry);
            builder.switch_to_block(entry);
            builder.seal_block(entry);
            let row = builder.block_params(entry)[0];
            let nulls = builder.block_params(entry)[1];
            let out = builder.block_params(entry)[2];
            let mut registers: Vec<Register> = Vec::with_capacity(lowered.nodes.len());
            // The overflow flag of each node, or none when it cannot overflow.
            let mut overflow: Vec<Option<Register>> = Vec::with_capacity(lowered.nodes.len());
            for node in &lowered.nodes {
                let (value, flag) = emit(&mut builder, node, &registers, row, nulls);
                registers.push(value);
                overflow.push(flag);
            }
            let result = registers[lowered.root];
            // A program rooted at a number answers the number, or null; a
            // boolean program answers its tri-state and no number. The
            // interpreter returns the number itself, so a native body that could
            // only answer a truth value had to hand every arithmetic projection
            // back to it.
            let (tag, number) = if lowered.root_is_number {
                let is_null = null_bytes_any(&mut builder, nulls, &lowered.root_guards);
                let number_tag = builder.ins().iconst(I64, NUMBER);
                let null = null_value(&mut builder);
                (builder.ins().select(is_null, null, number_tag), result)
            } else {
                (result, builder.ins().iconst(I64, 0))
            };
            // An overflowed operand makes the interpreter own the row.
            let mut any = None;
            for flag in overflow.into_iter().flatten() {
                any = Some(match any {
                    Some(previous) => builder.ins().bor(previous, flag),
                    None => flag,
                });
            }
            let (tag, number) = match any {
                None => (tag, number),
                Some(any) => {
                    let fallback = builder.ins().iconst(I64, FALLBACK);
                    (builder.ins().select(any, fallback, tag), number)
                }
            };
            // The number is stored through the out-pointer the caller supplies,
            // so the return register carries the tag alone. Storing
            // unconditionally is safe: the caller always passes a live address,
            // and the value is simply not read unless the tag says `NUMBER`.
            builder.ins().store(mem_flags(), number, out, 0);
            builder.ins().return_(&[tag]);
            builder.finalize(frontend);
        }
        module.define_function(id, &mut context).ok()?;
        module.clear_context(&mut context);
        module.finalize_definitions().ok()?;
        let code = module.get_finalized_function(id);
        // SAFETY: the function was emitted with exactly this signature.
        let function: NativePredicate = unsafe { std::mem::transmute(code) };
        Some(Native {
            function,
            columns: lowered.columns,
            _module: Arc::new(std::sync::Mutex::new(module)),
        })
    }

    /// The buffers one evaluation reads, allocated once by the caller.
    ///
    /// Fill `values` and `nulls` from a row, or `None` when the row cannot
    /// answer the body.
    ///
    /// A row narrower than the body's widest column, or a value of a type the
    /// body was not compiled for, makes this return `None`; the caller must
    /// then answer with the interpreter rather than trust the native result.
    pub fn gather_into(&self, row: &[Value], values: &mut [i64], nulls: &mut [u8]) -> Option<()> {
        for (slot, column) in self.columns.iter().enumerate() {
            match row.get(*column) {
                Some(Value::Null) => {
                    nulls[slot] = 1;
                    values[slot] = 0;
                }
                Some(value) => {
                    nulls[slot] = 0;
                    values[slot] = as_i64(value)?;
                }
                None => return None,
            }
        }
        Some(())
    }

    /// Evaluate the body on one row, reusing this thread's buffers.
    ///
    /// A scan calls this once per row, so allocating the buffers here would put
    /// two allocations in the hot loop. The thread keeps one pair and grows it,
    /// which is one allocation per thread rather than one per row.
    pub fn eval_row(&self, row: &[Value]) -> Option<NativeAnswer> {
        SCRATCH.with(|scratch| {
            let mut scratch = scratch.borrow_mut();
            let want = self.columns.len();
            if scratch.values.len() < want {
                scratch.values.resize(want, 0);
                scratch.nulls.resize(want, 0);
            }
            // A row of a type the body does not model is the caller's to answer,
            // so it is reported rather than guessed.
            let Scratch {
                values,
                nulls,
                answer,
            } = &mut *scratch;
            self.gather_into(row, values, nulls).map(|()| unsafe {
                let tag = (self.function)(values.as_ptr(), nulls.as_ptr(), answer);
                NativeAnswer {
                    tag,
                    number: *answer,
                }
            })
        })
    }
}

/// The 64-bit value of a number the backend models exactly.
fn as_i64(value: &Value) -> Option<i64> {
    match value {
        Value::U8(value) => Some(i64::from(*value)),
        Value::U16(value) => Some(i64::from(*value)),
        Value::U32(value) => Some(i64::from(*value)),
        Value::U64(value) => i64::try_from(*value).ok(),
        Value::I8(value) => Some(i64::from(*value)),
        Value::I16(value) => Some(i64::from(*value)),
        Value::I32(value) => Some(i64::from(*value)),
        Value::I64(value) => Some(*value),
        Value::Bool(value) => Some(i64::from(*value)),
        _ => None,
    }
}

/// The first `count` of a program's constants as the integers the backend
/// models, or `None` when one of them is a type it cannot hold.
fn constants_as_i64(constants: &[Value], count: usize) -> Option<Vec<i64>> {
    if constants.len() < count {
        return None;
    }
    constants[..count].iter().map(as_i64).collect()
}

/// Emit one node and return the register that holds it.
fn emit(
    builder: &mut FunctionBuilder<'_>,
    node: &Node,
    registers: &[Register],
    row: Register,
    nulls: Register,
) -> (Register, Option<Register>) {
    let value = emit_node(builder, node, registers, row, nulls);
    let flag = match node {
        Node::Arithmetic(op, left, right) => {
            let (left, right) = (registers[*left], registers[*right]);
            Some(match op {
                ArithmeticOp::Add => builder.ins().sadd_overflow(left, right).1,
                ArithmeticOp::Subtract => builder.ins().ssub_overflow(left, right).1,
                ArithmeticOp::Multiply => builder.ins().smul_overflow(left, right).1,
                // The lowering refuses everything else.
                _ => unreachable!("an arithmetic the lowering accepted"),
            })
        }
        // A negation overflows exactly when its operand is the minimum, whose
        // negation does not fit.
        Node::Negate { value, .. } => {
            let value = registers[*value];
            let minimum = builder.ins().iconst(I64, i64::MIN);
            let flag = builder.ins().icmp(IntCC::Equal, value, minimum);
            Some(flag)
        }
        _ => None,
    };
    (value, flag)
}

fn emit_node(
    builder: &mut FunctionBuilder<'_>,
    node: &Node,
    registers: &[Register],
    row: Register,
    nulls: Register,
) -> Register {
    match node {
        Node::Column(slot) => {
            let offset = i32::try_from(*slot * 8).expect("a slot offset");
            builder
                .ins()
                .load(I64, crate::jit::mem_flags(), row, offset)
        }
        Node::Integer(value) => builder.ins().iconst(I64, *value),
        Node::Arithmetic(op, left, right) => {
            let (left, right) = (registers[*left], registers[*right]);
            match op {
                ArithmeticOp::Add => builder.ins().sadd_overflow(left, right).0,
                ArithmeticOp::Subtract => builder.ins().ssub_overflow(left, right).0,
                ArithmeticOp::Multiply => builder.ins().smul_overflow(left, right).0,
                // The lowering refuses everything else.
                _ => unreachable!("an arithmetic the lowering accepted"),
            }
        }
        Node::Compare {
            op,
            left,
            right,
            guards,
        } => {
            let (left, right) = (registers[*left], registers[*right]);
            let set = builder.ins().icmp(compare_condition(*op), left, right);
            let decided = builder.ins().uextend(I64, set);
            if guards.is_empty() {
                return decided;
            }
            // A comparison is unknown when any of its operands is null.
            let mut any_null = null_byte(builder, nulls, guards[0]);
            for slot in &guards[1..] {
                let next = null_byte(builder, nulls, *slot);
                any_null = builder.ins().bor(any_null, next);
            }
            let null = null_value(builder);
            builder.ins().select(any_null, null, decided)
        }
        Node::Truthy { value, guards } => {
            let value = registers[*value];
            let truth = builder.ins().icmp_imm_s(IntCC::NotEqual, value, 0);
            let truth = builder.ins().uextend(I64, truth);
            if guards.is_empty() {
                return truth;
            }
            let mut any_null = null_byte(builder, nulls, guards[0]);
            for slot in &guards[1..] {
                let next = null_byte(builder, nulls, *slot);
                any_null = builder.ins().bor(any_null, next);
            }
            let null = null_value(builder);
            builder.ins().select(any_null, null, truth)
        }
        Node::Not(operand) => {
            let value = registers[*operand];
            let is_false = builder
                .ins()
                .icmp_imm_s(IntCC::Equal, value, FALSE);
            let inverted = builder.ins().uextend(I64, is_false);
            let is_null = builder
                .ins()
                .icmp_imm_s(IntCC::Equal, value, NULL);
            let null = null_value(builder);
            builder.ins().select(is_null, null, inverted)
        }
        Node::And(left, right) => three_valued(builder, registers[*left], registers[*right], true),
        Node::Or(left, right) => three_valued(builder, registers[*left], registers[*right], false),
        Node::IsNull {
            value,
            guards,
            negated,
        } => {
            // `is null` is never unknown: it answers for a null operand. A
            // column's null byte is the whole answer, and a non-null operand is
            // never null.
            let _ = value;
            let any = null_bytes_any(builder, nulls, guards);
            if *negated {
                // `is not null` is true when nothing is null.
                let none = builder.ins().icmp_imm_s(IntCC::Equal, any, 0);
                builder.ins().uextend(I64, none)
            } else {
                let some = builder.ins().icmp_imm_s(IntCC::NotEqual, any, 0);
                builder.ins().uextend(I64, some)
            }
        }
        Node::InList {
            value,
            guards,
            items,
            negated,
        } => {
            let needle = registers[*value];
            // A linear scan of the constants is what the interpreter does, and
            // a list is short by construction: the compiler holds a bounded
            // number of them.
            let mut matched = None;
            for item in items {
                let equal = builder.ins().icmp_imm_s(IntCC::Equal, needle, *item);
                matched = Some(match matched {
                    Some(previous) => builder.ins().bor(previous, equal),
                    None => equal,
                });
            }
            let matched = matched
                .unwrap_or_else(|| builder.ins().iconst(cranelift_codegen::ir::types::I8, 0));
            let matched = builder.ins().uextend(I64, matched);
            let decided = if *negated {
                // `not in` is false when any element matched.
                let none = builder.ins().icmp_imm_s(IntCC::Equal, matched, 0);
                builder.ins().uextend(I64, none)
            } else {
                matched
            };
            // An operand that is null matched nothing, so the answer is null
            // rather than false — and `not in` over a null is null too.
            let any_null = null_bytes_any(builder, nulls, guards);
            let null = null_value(&mut *builder);
            builder.ins().select(any_null, null, decided)
        }
        Node::Between {
            value,
            guards,
            low,
            high,
            negated,
        } => {
            let needle = registers[*value];
            let at_least = builder
                .ins()
                .icmp_imm_s(IntCC::SignedGreaterThanOrEqual, needle, *low);
            let at_most = builder
                .ins()
                .icmp_imm_s(IntCC::SignedLessThanOrEqual, needle, *high);
            let holds = builder.ins().band(at_least, at_most);
            let holds = builder.ins().uextend(I64, holds);
            let decided = if *negated {
                let outside = builder.ins().icmp_imm_s(IntCC::Equal, holds, 0);
                builder.ins().uextend(I64, outside)
            } else {
                holds
            };
            let any_null = null_bytes_any(builder, nulls, guards);
            let null = null_value(&mut *builder);
            builder.ins().select(any_null, null, decided)
        }
        Node::Negate { value, guards } => {
            let _ = guards;
            builder.ins().ineg(registers[*value])
        }
    }
}

/// A register that holds the null tri-state.
fn null_value(builder: &mut FunctionBuilder<'_>) -> Register {
    builder.ins().iconst(I64, NULL)
}

/// The three-valued `and` or `or` of two tri-states.
///
/// This is the interpreter's rule: `and` is false if either operand is false,
/// null if neither is false and one is null, and true otherwise; `or` is the
/// mirror image.
fn three_valued(
    builder: &mut FunctionBuilder<'_>,
    left: Register,
    right: Register,
    conjunction: bool,
) -> Register {
    let decisive = if conjunction { FALSE } else { TRUE };
    let neutral = if conjunction { TRUE } else { FALSE };
    let left_decisive = builder
        .ins()
        .icmp_imm_s(IntCC::Equal, left, decisive);
    let right_decisive = builder
        .ins()
        .icmp_imm_s(IntCC::Equal, right, decisive);
    let any_decisive = builder.ins().bor(left_decisive, right_decisive);
    let left_neutral = builder
        .ins()
        .icmp_imm_s(IntCC::Equal, left, neutral);
    let right_neutral = builder
        .ins()
        .icmp_imm_s(IntCC::Equal, right, neutral);
    let both_neutral = builder.ins().band(left_neutral, right_neutral);
    let decisive_value = builder.ins().iconst(I64, decisive);
    let neutral_value = builder.ins().iconst(I64, neutral);
    let null = null_value(builder);
    let result = builder.ins().select(both_neutral, neutral_value, null);
    builder.ins().select(any_decisive, decisive_value, result)
}

/// The memory flags of a load from a buffer the caller owns.
fn mem_flags() -> cranelift_codegen::ir::MemFlagsData {
    cranelift_codegen::ir::MemFlagsData::new()
        .with_notrap()
        .with_aligned(true)
}

/// A register that holds whether **any** of `slots` is null.
fn null_bytes_any(builder: &mut FunctionBuilder<'_>, nulls: Register, slots: &[usize]) -> Register {
    let Some(first) = slots.first() else {
        return builder.ins().iconst(I64, 0);
    };
    let mut any = null_byte(builder, nulls, *first);
    for slot in &slots[1..] {
        let next = null_byte(builder, nulls, *slot);
        any = builder.ins().bor(any, next);
    }
    any
}

/// A register that holds whether one slot is null.
fn null_byte(builder: &mut FunctionBuilder<'_>, nulls: Register, slot: usize) -> Register {
    let offset = i32::try_from(slot).expect("a slot offset");
    let byte = builder.ins().load(
        cranelift_codegen::ir::types::I8,
        crate::jit::mem_flags(),
        nulls,
        offset,
    );
    builder.ins().uextend(I64, byte)
}

fn compare_condition(op: CompareOp) -> IntCC {
    match op {
        CompareOp::Equal => IntCC::Equal,
        CompareOp::NotEqual => IntCC::NotEqual,
        CompareOp::Less => IntCC::SignedLessThan,
        CompareOp::LessEqual => IntCC::SignedLessThanOrEqual,
        CompareOp::Greater => IntCC::SignedGreaterThan,
        CompareOp::GreaterEqual => IntCC::SignedGreaterThanOrEqual,
    }
}

/// Lower the stack program to the node list the backend emits.
///
/// The interpreter's stack holds `Value`s. The backend models two kinds: a
/// number, which is never null on its own but carries the null slots that guard
/// it, and a truth value, which is a tri-state already. Keeping the two apart is
/// what makes a comparison over a possibly-null column answer null instead of a
/// definite value.
fn lower(instructions: &[Instruction], constants: &[Value]) -> Option<Lowered> {
    /// A stack entry.
    #[derive(Clone)]
    struct Entry {
        node: usize,
        /// The null slots that make this number unknown.
        guards: Vec<usize>,
        /// Whether `node` already holds a tri-state.
        truth: bool,
    }

    let mut nodes: Vec<Node> = Vec::with_capacity(instructions.len());
    let mut stack: Vec<Entry> = Vec::with_capacity(instructions.len());
    let mut columns: Vec<usize> = Vec::new();

    fn slot_of(columns: &mut Vec<usize>, position: usize) -> usize {
        match columns.iter().position(|column| *column == position) {
            Some(slot) => slot,
            None => {
                columns.push(position);
                columns.len() - 1
            }
        }
    }

    /// An entry as a truth value: a comparison's result already is one, and a
    /// number is coerced with its guards.
    fn as_truth(nodes: &mut Vec<Node>, entry: &Entry) -> Entry {
        if entry.truth {
            return entry.clone();
        }
        let node = nodes.len();
        nodes.push(Node::Truthy {
            value: entry.node,
            guards: entry.guards.clone(),
        });
        Entry {
            node,
            guards: Vec::new(),
            truth: true,
        }
    }

    let guarded = |left: &Entry, right: &Entry| {
        let mut guards = left.guards.clone();
        for guard in &right.guards {
            if !guards.contains(guard) {
                guards.push(*guard);
            }
        }
        guards
    };

    for instruction in instructions {
        match instruction {
            Instruction::Column(position) => {
                let slot = slot_of(&mut columns, *position);
                nodes.push(Node::Column(slot));
                stack.push(Entry {
                    node: nodes.len() - 1,
                    guards: vec![slot],
                    truth: false,
                });
            }
            Instruction::Literal(value) => {
                let value = as_i64(value)?;
                nodes.push(Node::Integer(value));
                stack.push(Entry {
                    node: nodes.len() - 1,
                    guards: Vec::new(),
                    truth: false,
                });
            }
            Instruction::Compare(op, collation) => {
                if *collation != Collation::Binary {
                    return None;
                }
                let right = stack.pop()?;
                let left = stack.pop()?;
                if left.truth || right.truth {
                    return None;
                }
                let guards = guarded(&left, &right);
                let node = nodes.len();
                nodes.push(Node::Compare {
                    op: *op,
                    left: left.node,
                    right: right.node,
                    guards,
                });
                stack.push(Entry {
                    node,
                    guards: Vec::new(),
                    truth: true,
                });
            }
            Instruction::Arithmetic(op, kind) => {
                // The interpreter answers an error when the result does not fit
                // the type. The native body reports the overflow instead, so
                // the caller can hand that row to the interpreter, which is
                // where the error belongs.
                if *kind != Arithmetic::Signed
                    || !matches!(
                        op,
                        ArithmeticOp::Add | ArithmeticOp::Subtract | ArithmeticOp::Multiply
                    )
                {
                    return None;
                }
                let right = stack.pop()?;
                let left = stack.pop()?;
                if left.truth || right.truth {
                    return None;
                }
                let guards = guarded(&left, &right);
                let node = nodes.len();
                nodes.push(Node::Arithmetic(*op, left.node, right.node));
                stack.push(Entry {
                    node,
                    guards,
                    truth: false,
                });
            }
            Instruction::And(count) | Instruction::Or(count) => {
                let conjunction = matches!(instruction, Instruction::And(_));
                if *count < 2 {
                    return None;
                }
                let start = stack.len().checked_sub(*count)?;
                let operands: Vec<Entry> = stack.drain(start..).collect();
                let mut root = as_truth(&mut nodes, &operands[0]);
                for operand in &operands[1..] {
                    let operand = as_truth(&mut nodes, operand);
                    let node = nodes.len();
                    nodes.push(if conjunction {
                        Node::And(root.node, operand.node)
                    } else {
                        Node::Or(root.node, operand.node)
                    });
                    root = Entry {
                        node,
                        guards: Vec::new(),
                        truth: true,
                    };
                }
                stack.push(root);
            }
            Instruction::Not => {
                let operand = stack.pop()?;
                let operand = as_truth(&mut nodes, &operand);
                let node = nodes.len();
                nodes.push(Node::Not(operand.node));
                stack.push(Entry {
                    node,
                    guards: Vec::new(),
                    truth: true,
                });
            }
            Instruction::IsNull(negated) => {
                let operand = stack.pop()?;
                if operand.truth {
                    // `is null` of a truth value asks whether the tri-state is
                    // NULL, which is not the same question as a null column.
                    return None;
                }
                let node = nodes.len();
                nodes.push(Node::IsNull {
                    value: operand.node,
                    guards: operand.guards.clone(),
                    negated: *negated,
                });
                stack.push(Entry {
                    node,
                    guards: Vec::new(),
                    truth: true,
                });
            }
            Instruction::InList(count, negated, collation) => {
                if *collation != Collation::Binary {
                    return None;
                }
                let operand = stack.pop()?;
                if operand.truth {
                    return None;
                }
                let items = constants_as_i64(constants, *count)?;
                let node = nodes.len();
                nodes.push(Node::InList {
                    value: operand.node,
                    guards: operand.guards,
                    items,
                    negated: *negated,
                });
                stack.push(Entry {
                    node,
                    guards: Vec::new(),
                    truth: true,
                });
            }
            Instruction::Between(negated, collation) => {
                if *collation != Collation::Binary {
                    return None;
                }
                let operand = stack.pop()?;
                if operand.truth {
                    return None;
                }
                let bounds = constants_as_i64(constants, 2)?;
                let node = nodes.len();
                nodes.push(Node::Between {
                    value: operand.node,
                    guards: operand.guards,
                    low: bounds[0],
                    high: bounds[1],
                    negated: *negated,
                });
                stack.push(Entry {
                    node,
                    guards: Vec::new(),
                    truth: true,
                });
            }
            Instruction::Negate(kind) => {
                if *kind != Arithmetic::Signed {
                    return None;
                }
                let operand = stack.pop()?;
                if operand.truth {
                    return None;
                }
                let node = nodes.len();
                nodes.push(Node::Negate {
                    value: operand.node,
                    guards: operand.guards.clone(),
                });
                stack.push(Entry {
                    node,
                    guards: operand.guards,
                    truth: false,
                });
            }
            // Every other shape keeps the interpreter.
            _ => return None,
        }
    }
    if stack.len() != 1 {
        return None;
    }
    // A program whose root is a number answers that number — the interpreter
    // returns it as a value, not as a truth value — so the root is not
    // coerced. A root that is a truth value already carries its tri-state.
    let root = stack.pop()?;
    Some(Lowered {
        nodes,
        root: root.node,
        columns,
        root_is_number: !root.truth,
        root_guards: root.guards,
    })
}
