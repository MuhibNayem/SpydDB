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
//!   of those comparisons.
//!
//! Everything else — text, any collation but the binary one, `in` lists,
//! `between`, casts, substrings, unsigned arithmetic — keeps the stack
//! interpreter. The native path is an optimisation and never a semantic change:
//! a program either has a native body that answers exactly what the interpreter
//! answers, or it has none.
//!
//! # The calling convention
//!
//! ```text
//! extern "C" fn(row: *const i64, nulls: *const u8) -> u8
//! ```
//!
//! `row` holds the 64-bit value of each column the body reads, `nulls` holds one
//! byte per slot saying whether that value is null, and the result is a
//! tri-state: [`FALSE`], [`TRUE`], or [`NULL`]. The function reads only its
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

/// A tri-state result.
pub const FALSE: u8 = 0;
pub const TRUE: u8 = 1;
pub const NULL: u8 = 2;
/// The body could not answer: an operand is of a type it does not model, or an
/// arithmetic overflowed. The caller must use the interpreter, which owns both
/// of those answers.
pub const FALLBACK: u8 = 3;

/// The signature of a generated predicate.
pub type NativePredicate = unsafe extern "C" fn(row: *const i64, nulls: *const u8) -> u8;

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
}

/// The expression in postfix order, with the columns it reads.
struct Lowered {
    nodes: Vec<Node>,
    root: usize,
    /// The columns the body reads, indexed by the slot the body uses.
    columns: Vec<usize>,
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
        const { std::cell::RefCell::new(Scratch { values: Vec::new(), nulls: Vec::new() }) };
}

/// The buffers of one thread's native evaluations.
struct Scratch {
    values: Vec<i64>,
    nulls: Vec<u8>,
}

impl Native {
    /// Lower a program to machine code, or `None` for a shape the backend does
    /// not model.
    pub(crate) fn compile(instructions: &[Instruction]) -> Option<Native> {
        let lowered = lower(instructions)?;
        let signature = {
            let mut signature = Signature::new(cranelift_codegen::isa::CallConv::SystemV);
            signature.params.push(AbiParam::new(I64));
            signature.params.push(AbiParam::new(I64));
            signature.returns.push(AbiParam::new(I64));
            signature
        };
        let mut flags = settings::builder();
        flags.set("is_pic", "false").ok()?;
        let isa = cranelift_native::builder()
            .ok()?
            .finish(settings::Flags::new(flags))
            .ok()?;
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
            let mut registers: Vec<Register> = Vec::with_capacity(lowered.nodes.len());
            // The overflow flag of each node, or none when it cannot overflow.
            let mut overflow: Vec<Option<Register>> = Vec::with_capacity(lowered.nodes.len());
            for node in &lowered.nodes {
                let (value, flag) = emit(&mut builder, node, &registers, row, nulls);
                registers.push(value);
                overflow.push(flag);
            }
            let result = registers[lowered.root];
            // An overflowed operand makes the interpreter own the row.
            let mut any = None;
            for flag in overflow.into_iter().flatten() {
                any = Some(match any {
                    Some(previous) => builder.ins().bor(previous, flag),
                    None => flag,
                });
            }
            let result = match any {
                None => result,
                Some(any) => {
                    let fallback = builder.ins().iconst(I64, i64::from(FALLBACK));
                    builder.ins().select(any, fallback, result)
                }
            };
            builder.ins().return_(&[result]);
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
    pub fn eval_row(&self, row: &[Value]) -> Option<u8> {
        SCRATCH.with(|scratch| {
            let mut scratch = scratch.borrow_mut();
            let want = self.columns.len();
            if scratch.values.len() < want {
                scratch.values.resize(want, 0);
                scratch.nulls.resize(want, 0);
            }
            // A row of a type the body does not model is the caller's to answer,
            // so it is reported rather than guessed.
            let Scratch { values, nulls } = &mut *scratch;
            self.gather_into(row, values, nulls)
                .map(|()| unsafe { (self.function)(values.as_ptr(), nulls.as_ptr()) })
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
                .icmp_imm_s(IntCC::Equal, value, i64::from(FALSE));
            let inverted = builder.ins().uextend(I64, is_false);
            let is_null = builder
                .ins()
                .icmp_imm_s(IntCC::Equal, value, i64::from(NULL));
            let null = null_value(builder);
            builder.ins().select(is_null, null, inverted)
        }
        Node::And(left, right) => three_valued(builder, registers[*left], registers[*right], true),
        Node::Or(left, right) => three_valued(builder, registers[*left], registers[*right], false),
    }
}

/// A register that holds the null tri-state.
fn null_value(builder: &mut FunctionBuilder<'_>) -> Register {
    builder.ins().iconst(I64, i64::from(NULL))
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
        .icmp_imm_s(IntCC::Equal, left, i64::from(decisive));
    let right_decisive = builder
        .ins()
        .icmp_imm_s(IntCC::Equal, right, i64::from(decisive));
    let any_decisive = builder.ins().bor(left_decisive, right_decisive);
    let left_neutral = builder
        .ins()
        .icmp_imm_s(IntCC::Equal, left, i64::from(neutral));
    let right_neutral = builder
        .ins()
        .icmp_imm_s(IntCC::Equal, right, i64::from(neutral));
    let both_neutral = builder.ins().band(left_neutral, right_neutral);
    let decisive_value = builder.ins().iconst(I64, i64::from(decisive));
    let neutral_value = builder.ins().iconst(I64, i64::from(neutral));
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
fn lower(instructions: &[Instruction]) -> Option<Lowered> {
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
    if !root.truth {
        // A bare number is a value, and the calling convention answers only a
        // tri-state, so this shape keeps the interpreter.
        return None;
    }
    Some(Lowered {
        nodes,
        root: root.node,
        columns,
    })
}
