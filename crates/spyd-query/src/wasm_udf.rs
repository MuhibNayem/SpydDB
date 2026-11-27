//! Deterministic, sandboxed WebAssembly 1.0 MVP engine for `LANGUAGE wasm` UDFs.
//!
//! Zero external dependencies: binary decoding, structural validation, and
//! stack-machine execution live in this module with strict resource limits:
//! - Maximum module size: 1 MiB
//! - Maximum linear memory: 16 pages (1 MiB)
//! - Maximum fuel per call: 1,000,000 instructions
//! - Maximum internal call depth: 64 frames
//! - Zero host imports and no `start` function allowed

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use spyd_core::error::QueryError;
use spyd_core::types::datum::{DataType, Value};
use spyd_core::{SpydError, SpydResult};

/// Maximum WASM module binary size accepted at DDL time (1 MiB).
pub const MAX_WASM_MODULE_BYTES: usize = 1_048_576;
/// Maximum WebAssembly linear memory pages (16 * 64 KiB = 1 MiB).
pub const MAX_WASM_MEMORY_PAGES: u32 = 16;
/// Maximum deterministic instruction fuel per UDF invocation.
pub const MAX_WASM_FUEL: u64 = 1_000_000;
/// Maximum internal WASM function call depth.
pub const MAX_WASM_CALL_DEPTH: usize = 64;

const MAX_STACK_DEPTH: usize = 4096;
const MAX_CACHED_MODULES: usize = 256;
const PAGE_BYTES: usize = 65_536;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValType {
    I32,
    I64,
    F32,
    F64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum WasmVal {
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
}

impl WasmVal {
    fn val_type(self) -> ValType {
        match self {
            WasmVal::I32(_) => ValType::I32,
            WasmVal::I64(_) => ValType::I64,
            WasmVal::F32(_) => ValType::F32,
            WasmVal::F64(_) => ValType::F64,
        }
    }
}

#[derive(Debug, Clone)]
struct FuncType {
    params: Vec<ValType>,
    results: Vec<ValType>,
}

#[derive(Debug, Clone)]
struct GlobalDef {
    val_type: ValType,
    mutable: bool,
    init: WasmVal,
}

#[derive(Debug, Clone)]
struct DataSegment {
    offset: usize,
    bytes: Vec<u8>,
}

#[derive(Debug, Clone)]
struct ElemSegment {
    offset: usize,
    func_indices: Vec<u32>,
}

#[derive(Debug, Clone)]
enum Op {
    Unreachable,
    Nop,
    Block {
        end_pc: usize,
        arity: usize,
    },
    Loop {
        start_pc: usize,
        end_pc: usize,
    },
    If {
        else_pc: usize,
        end_pc: usize,
        arity: usize,
    },
    Else {
        end_pc: usize,
    },
    End,
    Br(usize),
    BrIf(usize),
    BrTable {
        targets: Vec<usize>,
        default: usize,
    },
    Return,
    Call(u32),
    CallIndirect(u32),
    Drop,
    Select,
    LocalGet(u32),
    LocalSet(u32),
    LocalTee(u32),
    GlobalGet(u32),
    GlobalSet(u32),
    I32Load {
        offset: u32,
    },
    I64Load {
        offset: u32,
    },
    F32Load {
        offset: u32,
    },
    F64Load {
        offset: u32,
    },
    I32Load8S {
        offset: u32,
    },
    I32Load8U {
        offset: u32,
    },
    I32Load16S {
        offset: u32,
    },
    I32Load16U {
        offset: u32,
    },
    I64Load8S {
        offset: u32,
    },
    I64Load8U {
        offset: u32,
    },
    I64Load16S {
        offset: u32,
    },
    I64Load16U {
        offset: u32,
    },
    I64Load32S {
        offset: u32,
    },
    I64Load32U {
        offset: u32,
    },
    I32Store {
        offset: u32,
    },
    I64Store {
        offset: u32,
    },
    F32Store {
        offset: u32,
    },
    F64Store {
        offset: u32,
    },
    I32Store8 {
        offset: u32,
    },
    I32Store16 {
        offset: u32,
    },
    I64Store8 {
        offset: u32,
    },
    I64Store16 {
        offset: u32,
    },
    I64Store32 {
        offset: u32,
    },
    MemorySize,
    MemoryGrow,
    I32Const(i32),
    I64Const(i64),
    F32Const(f32),
    F64Const(f64),
    I32Eqz,
    I32Eq,
    I32Ne,
    I32LtS,
    I32LtU,
    I32GtS,
    I32GtU,
    I32LeS,
    I32LeU,
    I32GeS,
    I32GeU,
    I64Eqz,
    I64Eq,
    I64Ne,
    I64LtS,
    I64LtU,
    I64GtS,
    I64GtU,
    I64LeS,
    I64LeU,
    I64GeS,
    I64GeU,
    F32Eq,
    F32Ne,
    F32Lt,
    F32Gt,
    F32Le,
    F32Ge,
    F64Eq,
    F64Ne,
    F64Lt,
    F64Gt,
    F64Le,
    F64Ge,
    I32Clz,
    I32Ctz,
    I32Popcnt,
    I32Add,
    I32Sub,
    I32Mul,
    I32DivS,
    I32DivU,
    I32RemS,
    I32RemU,
    I32And,
    I32Or,
    I32Xor,
    I32Shl,
    I32ShrS,
    I32ShrU,
    I32Rotl,
    I32Rotr,
    I64Clz,
    I64Ctz,
    I64Popcnt,
    I64Add,
    I64Sub,
    I64Mul,
    I64DivS,
    I64DivU,
    I64RemS,
    I64RemU,
    I64And,
    I64Or,
    I64Xor,
    I64Shl,
    I64ShrS,
    I64ShrU,
    I64Rotl,
    I64Rotr,
    F32Abs,
    F32Neg,
    F32Ceil,
    F32Floor,
    F32Trunc,
    F32Nearest,
    F32Sqrt,
    F32Add,
    F32Sub,
    F32Mul,
    F32Div,
    F32Min,
    F32Max,
    F32Copysign,
    F64Abs,
    F64Neg,
    F64Ceil,
    F64Floor,
    F64Trunc,
    F64Nearest,
    F64Sqrt,
    F64Add,
    F64Sub,
    F64Mul,
    F64Div,
    F64Min,
    F64Max,
    F64Copysign,
    I32WrapI64,
    I32TruncF32S,
    I32TruncF32U,
    I32TruncF64S,
    I32TruncF64U,
    I64ExtendI32S,
    I64ExtendI32U,
    I64TruncF32S,
    I64TruncF32U,
    I64TruncF64S,
    I64TruncF64U,
    F32ConvertI32S,
    F32ConvertI32U,
    F32ConvertI64S,
    F32ConvertI64U,
    F32DemoteF64,
    F64ConvertI32S,
    F64ConvertI32U,
    F64ConvertI64S,
    F64ConvertI64U,
    F64PromoteF32,
    I32ReinterpretF32,
    I64ReinterpretF64,
    F32ReinterpretI32,
    F64ReinterpretI64,
}

#[derive(Debug, Clone)]
struct FuncBody {
    locals: Vec<ValType>,
    ops: Vec<Op>,
}

#[derive(Debug)]
pub(crate) struct WasmModule {
    raw_bytes: Vec<u8>,
    types: Vec<FuncType>,
    func_type_indices: Vec<u32>,
    bodies: Vec<FuncBody>,
    exports: HashMap<String, u32>,
    globals: Vec<GlobalDef>,
    initial_pages: u32,
    max_pages: u32,
    data_segments: Vec<DataSegment>,
    table: Vec<Option<u32>>,
}

static MODULE_CACHE: OnceLock<Mutex<HashMap<u64, Arc<WasmModule>>>> = OnceLock::new();

fn module_hash(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    h ^ (bytes.len() as u64).rotate_left(17)
}

fn wasm_err(msg: impl Into<String>) -> SpydError {
    QueryError::Execution(format!("wasm udf error: {}", msg.into())).into()
}

fn ddl_wasm_err(msg: impl Into<String>) -> SpydError {
    QueryError::TypeError(format!("invalid WASM module: {}", msg.into())).into()
}

/// Decode hex (`0x...` / `\x...`) or base64 payload into WASM module bytes.
pub(crate) fn decode_wasm_payload(raw: &str) -> SpydResult<Vec<u8>> {
    let cleaned: String = raw.chars().filter(|c| !c.is_ascii_whitespace()).collect();
    let hex_body = cleaned
        .strip_prefix("0x")
        .or_else(|| cleaned.strip_prefix("0X"))
        .or_else(|| cleaned.strip_prefix("\\x"))
        .or_else(|| cleaned.strip_prefix("\\X"));
    let bytes = if let Some(hex) = hex_body {
        if hex.len() % 2 != 0 {
            return Err(ddl_wasm_err("hex WASM payload has odd nibble count"));
        }
        let mut out = Vec::with_capacity(hex.len() / 2);
        for chunk in hex.as_bytes().chunks_exact(2) {
            let s = std::str::from_utf8(chunk)
                .map_err(|_| ddl_wasm_err("invalid UTF-8 in hex payload"))?;
            let byte = u8::from_str_radix(s, 16)
                .map_err(|_| ddl_wasm_err("invalid hex digit in WASM payload"))?;
            out.push(byte);
        }
        out
    } else {
        decode_base64(&cleaned)?
    };
    if bytes.len() > MAX_WASM_MODULE_BYTES {
        return Err(ddl_wasm_err(format!(
            "module exceeds {MAX_WASM_MODULE_BYTES} byte limit ({} bytes)",
            bytes.len()
        )));
    }
    Ok(bytes)
}

fn decode_base64(input: &str) -> SpydResult<Vec<u8>> {
    if !input.len().is_multiple_of(4) || input.is_empty() {
        return Err(ddl_wasm_err("base64 WASM payload has invalid length"));
    }
    let val_of = |c: u8| -> Option<u8> {
        match c {
            b'A'..=b'Z' => Some(c - b'A'),
            b'a'..=b'z' => Some(c - b'a' + 26),
            b'0'..=b'9' => Some(c - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for (idx, chunk) in bytes.chunks_exact(4).enumerate() {
        let is_last = (idx + 1) * 4 == bytes.len();
        let a = val_of(chunk[0]).ok_or_else(|| ddl_wasm_err("invalid base64 character"))?;
        let b = val_of(chunk[1]).ok_or_else(|| ddl_wasm_err("invalid base64 character"))?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] == b'=' {
            if !is_last || chunk[3] != b'=' {
                return Err(ddl_wasm_err("invalid base64 padding"));
            }
            break;
        }
        let c = val_of(chunk[2]).ok_or_else(|| ddl_wasm_err("invalid base64 character"))?;
        out.push((b << 4) | (c >> 2));
        if chunk[3] == b'=' {
            if !is_last {
                return Err(ddl_wasm_err("invalid base64 padding"));
            }
            break;
        }
        let d = val_of(chunk[3]).ok_or_else(|| ddl_wasm_err("invalid base64 character"))?;
        out.push((c << 6) | d);
    }
    Ok(out)
}

fn spyd_type_to_wasm(dt: &DataType) -> SpydResult<ValType> {
    match dt {
        DataType::Bool
        | DataType::U8
        | DataType::U16
        | DataType::I8
        | DataType::I16
        | DataType::I32 => Ok(ValType::I32),
        DataType::U32 | DataType::U64 | DataType::I64 | DataType::Date | DataType::Timestamp => {
            Ok(ValType::I64)
        }
        DataType::F32 => Ok(ValType::F32),
        DataType::F64 => Ok(ValType::F64),
        other => Err(ddl_wasm_err(format!(
            "unsupported WASM scalar type `{other}`"
        ))),
    }
}

fn value_to_wasm(val: &Value, expected: ValType) -> SpydResult<WasmVal> {
    match (val, expected) {
        (Value::Bool(b), ValType::I32) => Ok(WasmVal::I32(i32::from(*b))),
        (Value::I8(v), ValType::I32) => Ok(WasmVal::I32(i32::from(*v))),
        (Value::I16(v), ValType::I32) => Ok(WasmVal::I32(i32::from(*v))),
        (Value::U8(v), ValType::I32) => Ok(WasmVal::I32(i32::from(*v))),
        (Value::U16(v), ValType::I32) => Ok(WasmVal::I32(i32::from(*v))),
        (Value::I32(v), ValType::I32) => Ok(WasmVal::I32(*v)),
        (Value::I64(v), ValType::I32) => i32::try_from(*v)
            .map(WasmVal::I32)
            .map_err(|_| wasm_err("i64 argument overflows i32 parameter")),
        (Value::U64(v), ValType::I32) => i32::try_from(*v)
            .map(WasmVal::I32)
            .map_err(|_| wasm_err("u64 argument overflows i32 parameter")),
        (Value::I64(v), ValType::I64) => Ok(WasmVal::I64(*v)),
        (Value::I32(v), ValType::I64) => Ok(WasmVal::I64(i64::from(*v))),
        (Value::I16(v), ValType::I64) => Ok(WasmVal::I64(i64::from(*v))),
        (Value::I8(v), ValType::I64) => Ok(WasmVal::I64(i64::from(*v))),
        (Value::U8(v), ValType::I64) => Ok(WasmVal::I64(i64::from(*v))),
        (Value::U16(v), ValType::I64) => Ok(WasmVal::I64(i64::from(*v))),
        (Value::U32(v), ValType::I64) => Ok(WasmVal::I64(i64::from(*v))),
        (Value::U64(v), ValType::I64) => i64::try_from(*v)
            .map(WasmVal::I64)
            .map_err(|_| wasm_err("u64 argument overflows i64 parameter")),
        (Value::F32(v), ValType::F32) => Ok(WasmVal::F32(*v)),
        (Value::F64(v), ValType::F32) => Ok(WasmVal::F32(*v as f32)),
        (Value::F64(v), ValType::F64) => Ok(WasmVal::F64(*v)),
        (Value::F32(v), ValType::F64) => Ok(WasmVal::F64(f64::from(*v))),
        (Value::I32(v), ValType::F64) => Ok(WasmVal::F64(f64::from(*v))),
        (Value::I64(v), ValType::F64) => Ok(WasmVal::F64(*v as f64)),
        (Value::Date(v), ValType::I64) => Ok(WasmVal::I64(i64::from(*v))),
        (Value::Timestamp(v), ValType::I64) => Ok(WasmVal::I64(*v)),
        (other, _) => Err(wasm_err(format!(
            "cannot pass `{}` into WASM function",
            crate::types::display(other)
        ))),
    }
}

fn wasm_to_value(val: WasmVal, target: &DataType) -> SpydResult<Value> {
    match (val, target) {
        (WasmVal::I32(v), DataType::Bool) => Ok(Value::Bool(v != 0)),
        (WasmVal::I32(v), DataType::I8) => i8::try_from(v)
            .map(Value::I8)
            .map_err(|_| wasm_err("i32 out of i8 range")),
        (WasmVal::I32(v), DataType::I16) => i16::try_from(v)
            .map(Value::I16)
            .map_err(|_| wasm_err("i32 out of i16 range")),
        (WasmVal::I32(v), DataType::U8) => u8::try_from(v)
            .map(Value::U8)
            .map_err(|_| wasm_err("i32 out of u8 range")),
        (WasmVal::I32(v), DataType::U16) => u16::try_from(v)
            .map(Value::U16)
            .map_err(|_| wasm_err("i32 out of u16 range")),
        (WasmVal::I32(v), DataType::I32) => Ok(Value::I32(v)),
        (WasmVal::I32(v), DataType::I64) => Ok(Value::I64(i64::from(v))),
        (WasmVal::I64(v), DataType::I64) => Ok(Value::I64(v)),
        (WasmVal::I64(v), DataType::U32) => u32::try_from(v)
            .map(Value::U32)
            .map_err(|_| wasm_err("i64 out of u32 range")),
        (WasmVal::I64(v), DataType::U64) => u64::try_from(v)
            .map(Value::U64)
            .map_err(|_| wasm_err("i64 out of u64 range")),
        (WasmVal::I64(v), DataType::Date) => i32::try_from(v)
            .map(Value::Date)
            .map_err(|_| wasm_err("i64 out of date range")),
        (WasmVal::I64(v), DataType::Timestamp) => Ok(Value::Timestamp(v)),
        (WasmVal::F32(v), DataType::F32) => Ok(Value::F32(v)),
        (WasmVal::F64(v), DataType::F64) => Ok(Value::F64(v)),
        (WasmVal::F32(v), DataType::F64) => Ok(Value::F64(f64::from(v))),
        _ => Err(wasm_err(format!(
            "WASM result `{:?}` does not match return type `{target}`",
            val.val_type()
        ))),
    }
}

/// Parse, validate, and cache a WASM module.
fn load_cached_module(bytes: &[u8]) -> SpydResult<Arc<WasmModule>> {
    let hash = module_hash(bytes);
    let cache = MODULE_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    {
        let guard = cache.lock();
        if let Some(existing) = guard.get(&hash)
            && existing.raw_bytes == bytes
        {
            return Ok(Arc::clone(existing));
        }
    }
    let parsed = Arc::new(parse_wasm_module(bytes)?);
    let mut guard = cache.lock();
    if guard.len() >= MAX_CACHED_MODULES {
        guard.clear();
    }
    guard.insert(hash, Arc::clone(&parsed));
    Ok(parsed)
}

/// Validate a WASM module at DDL creation time and resolve its exported function name.
pub(crate) fn validate_wasm_module(
    bytes: &[u8],
    requested_export: &str,
    param_types: &[DataType],
    return_type: &DataType,
) -> SpydResult<String> {
    if bytes.len() > MAX_WASM_MODULE_BYTES {
        return Err(ddl_wasm_err(format!(
            "module exceeds {MAX_WASM_MODULE_BYTES} byte limit"
        )));
    }
    let module = load_cached_module(bytes)?;
    let func_idx = *module
        .exports
        .get(requested_export)
        .ok_or_else(|| ddl_wasm_err(format!("exported function `{requested_export}` not found")))?;
    let type_idx = *module
        .func_type_indices
        .get(func_idx as usize)
        .ok_or_else(|| ddl_wasm_err("exported function index out of bounds"))?;
    let sig = module
        .types
        .get(type_idx as usize)
        .ok_or_else(|| ddl_wasm_err("exported function type index out of bounds"))?;
    if sig.params.len() != param_types.len() {
        return Err(ddl_wasm_err(format!(
            "WASM export `{requested_export}` takes {} args, DDL declares {}",
            sig.params.len(),
            param_types.len()
        )));
    }
    for (idx, (actual, declared)) in sig.params.iter().zip(param_types).enumerate() {
        let want = spyd_type_to_wasm(declared)?;
        if *actual != want {
            return Err(ddl_wasm_err(format!(
                "WASM parameter {} has type {:?}, DDL parameter is {} ({:?})",
                idx + 1,
                actual,
                declared,
                want
            )));
        }
    }
    let want_ret = spyd_type_to_wasm(return_type)?;
    if sig.results.as_slice() != [want_ret] {
        return Err(ddl_wasm_err(format!(
            "WASM export `{requested_export}` returns {:?}, DDL declares {} ({:?})",
            sig.results, return_type, want_ret
        )));
    }
    Ok(requested_export.to_owned())
}

/// Invoke an exported scalar WASM function with deterministic fuel & memory caps.
pub(crate) fn invoke_wasm_scalar(
    bytes: &[u8],
    export: &str,
    args: &[Value],
    return_type: &DataType,
) -> SpydResult<Value> {
    for arg in args {
        if arg.is_null() {
            return Ok(Value::Null);
        }
    }
    let module = load_cached_module(bytes)?;
    let func_idx = *module
        .exports
        .get(export)
        .ok_or_else(|| wasm_err(format!("exported function `{export}` missing")))?;
    let type_idx = *module
        .func_type_indices
        .get(func_idx as usize)
        .ok_or_else(|| wasm_err("function type index out of bounds"))?;
    let sig = module
        .types
        .get(type_idx as usize)
        .ok_or_else(|| wasm_err("type index out of bounds"))?;
    let mut wasm_args = Vec::with_capacity(sig.params.len());
    for (val, val_ty) in args.iter().zip(&sig.params) {
        wasm_args.push(value_to_wasm(val, *val_ty)?);
    }

    let mut vm = WasmVm::new(&module)?;
    let results = vm.call(func_idx, wasm_args)?;
    let [single] = results.as_slice() else {
        return Err(wasm_err("WASM scalar UDF did not return 1 value"));
    };
    wasm_to_value(*single, return_type)
}

// ================================================================ Binary Decoder

struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    fn read_u8(&mut self) -> SpydResult<u8> {
        let b = *self
            .data
            .get(self.pos)
            .ok_or_else(|| ddl_wasm_err("unexpected EOF"))?;
        self.pos += 1;
        Ok(b)
    }

    fn read_bytes(&mut self, len: usize) -> SpydResult<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .filter(|e| *e <= self.data.len())
            .ok_or_else(|| ddl_wasm_err("unexpected EOF reading slice"))?;
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u32_leb(&mut self) -> SpydResult<u32> {
        let mut result: u32 = 0;
        let mut shift: u32 = 0;
        for _ in 0..5 {
            let b = self.read_u8()?;
            result |= u32::from(b & 0x7F) << shift;
            if b & 0x80 == 0 {
                return Ok(result);
            }
            shift += 7;
        }
        Err(ddl_wasm_err("malformed u32 LEB128"))
    }

    fn read_i32_leb(&mut self) -> SpydResult<i32> {
        let mut result: i32 = 0;
        let mut shift: u32 = 0;
        for _ in 0..5 {
            let b = self.read_u8()?;
            result |= i32::from(b & 0x7F) << shift;
            shift += 7;
            if b & 0x80 == 0 {
                if shift < 32 && (b & 0x40) != 0 {
                    result |= !0i32 << shift;
                }
                return Ok(result);
            }
        }
        Err(ddl_wasm_err("malformed i32 LEB128"))
    }

    fn read_i64_leb(&mut self) -> SpydResult<i64> {
        let mut result: i64 = 0;
        let mut shift: u32 = 0;
        for _ in 0..10 {
            let b = self.read_u8()?;
            result |= i64::from(b & 0x7F) << shift;
            shift += 7;
            if b & 0x80 == 0 {
                if shift < 64 && (b & 0x40) != 0 {
                    result |= !0i64 << shift;
                }
                return Ok(result);
            }
        }
        Err(ddl_wasm_err("malformed i64 LEB128"))
    }

    fn read_f32(&mut self) -> SpydResult<f32> {
        let raw = self.read_bytes(4)?;
        Ok(f32::from_le_bytes(raw.try_into().unwrap()))
    }

    fn read_f64(&mut self) -> SpydResult<f64> {
        let raw = self.read_bytes(4 + 4)?;
        Ok(f64::from_le_bytes(raw.try_into().unwrap()))
    }

    fn read_valtype(&mut self) -> SpydResult<ValType> {
        match self.read_u8()? {
            0x7F => Ok(ValType::I32),
            0x7E => Ok(ValType::I64),
            0x7D => Ok(ValType::F32),
            0x7C => Ok(ValType::F64),
            other => Err(ddl_wasm_err(format!("unsupported valtype 0x{other:02x}"))),
        }
    }

    fn read_block_arity(&mut self) -> SpydResult<usize> {
        let b = self.read_u8()?;
        match b {
            0x40 => Ok(0),
            0x7C..=0x7F => Ok(1),
            _ => Err(ddl_wasm_err(format!(
                "unsupported multi-value blocktype 0x{b:02x}"
            ))),
        }
    }

    fn read_name(&mut self) -> SpydResult<String> {
        let len = self.read_u32_leb()? as usize;
        let bytes = self.read_bytes(len)?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| ddl_wasm_err("non-UTF8 name in WASM binary"))
    }
}

fn read_limits(c: &mut Cursor<'_>) -> SpydResult<(u32, Option<u32>)> {
    let flags = c.read_u8()?;
    let min = c.read_u32_leb()?;
    let max = match flags {
        0x00 => None,
        0x01 => Some(c.read_u32_leb()?),
        _ => return Err(ddl_wasm_err("unsupported limits flag in WASM binary")),
    };
    Ok((min, max))
}

fn read_const_expr(c: &mut Cursor<'_>) -> SpydResult<WasmVal> {
    let op = c.read_u8()?;
    let val = match op {
        0x41 => WasmVal::I32(c.read_i32_leb()?),
        0x42 => WasmVal::I64(c.read_i64_leb()?),
        0x43 => WasmVal::F32(c.read_f32()?),
        0x44 => WasmVal::F64(c.read_f64()?),
        other => {
            return Err(ddl_wasm_err(format!(
                "unsupported const expr opcode 0x{other:02x}"
            )));
        }
    };
    if c.read_u8()? != 0x0B {
        return Err(ddl_wasm_err("const expr missing `end` opcode"));
    }
    Ok(val)
}

fn parse_wasm_module(bytes: &[u8]) -> SpydResult<WasmModule> {
    if bytes.len() < 8 || &bytes[0..4] != b"\0asm" || &bytes[4..8] != b"\x01\x00\x00\x00" {
        return Err(ddl_wasm_err("invalid WebAssembly magic header or version"));
    }
    let mut cur = Cursor::new(&bytes[8..]);
    let mut types = Vec::new();
    let mut func_type_indices = Vec::new();
    let mut bodies = Vec::new();
    let mut exports = HashMap::new();
    let mut globals = Vec::new();
    let mut initial_pages = 0u32;
    let mut max_pages = MAX_WASM_MEMORY_PAGES;
    let mut data_segments = Vec::new();
    let mut elem_segments = Vec::new();
    let mut table_len = 0usize;

    while cur.remaining() > 0 {
        let sec_id = cur.read_u8()?;
        let sec_len = cur.read_u32_leb()? as usize;
        let sec_bytes = cur.read_bytes(sec_len)?;
        let mut sc = Cursor::new(sec_bytes);

        match sec_id {
            0 => {} // Custom section ignored
            1 => {
                // Type section
                let count = sc.read_u32_leb()?;
                for _ in 0..count {
                    if sc.read_u8()? != 0x60 {
                        return Err(ddl_wasm_err("expected 0x60 functype tag"));
                    }
                    let np = sc.read_u32_leb()?;
                    let mut params = Vec::with_capacity(np as usize);
                    for _ in 0..np {
                        params.push(sc.read_valtype()?);
                    }
                    let nr = sc.read_u32_leb()?;
                    let mut results = Vec::with_capacity(nr as usize);
                    for _ in 0..nr {
                        results.push(sc.read_valtype()?);
                    }
                    types.push(FuncType { params, results });
                }
            }
            2 => {
                // Import section
                let count = sc.read_u32_leb()?;
                if count > 0 {
                    return Err(ddl_wasm_err(
                        "WASM UDFs cannot declare external host imports",
                    ));
                }
            }
            3 => {
                // Function section
                let count = sc.read_u32_leb()?;
                for _ in 0..count {
                    func_type_indices.push(sc.read_u32_leb()?);
                }
            }
            4 => {
                // Table section
                let count = sc.read_u32_leb()?;
                if count > 1 {
                    return Err(ddl_wasm_err("multiple tables not supported in MVP"));
                }
                for _ in 0..count {
                    if sc.read_u8()? != 0x70 {
                        return Err(ddl_wasm_err("table element type must be funcref"));
                    }
                    let (min, _) = read_limits(&mut sc)?;
                    table_len = min as usize;
                }
            }
            5 => {
                // Memory section
                let count = sc.read_u32_leb()?;
                if count > 1 {
                    return Err(ddl_wasm_err("multiple memories not supported in MVP"));
                }
                for _ in 0..count {
                    let (min, max) = read_limits(&mut sc)?;
                    if min > MAX_WASM_MEMORY_PAGES {
                        return Err(ddl_wasm_err(format!(
                            "initial memory ({min} pages) exceeds {MAX_WASM_MEMORY_PAGES} page cap"
                        )));
                    }
                    initial_pages = min;
                    max_pages = max
                        .unwrap_or(MAX_WASM_MEMORY_PAGES)
                        .min(MAX_WASM_MEMORY_PAGES);
                }
            }
            6 => {
                // Global section
                let count = sc.read_u32_leb()?;
                for _ in 0..count {
                    let val_type = sc.read_valtype()?;
                    let mutable = sc.read_u8()? == 1;
                    let init = read_const_expr(&mut sc)?;
                    if init.val_type() != val_type {
                        return Err(ddl_wasm_err("global init type mismatch"));
                    }
                    globals.push(GlobalDef {
                        val_type,
                        mutable,
                        init,
                    });
                }
            }
            7 => {
                // Export section
                let count = sc.read_u32_leb()?;
                for _ in 0..count {
                    let name = sc.read_name()?;
                    let kind = sc.read_u8()?;
                    let idx = sc.read_u32_leb()?;
                    if kind == 0x00 {
                        exports.insert(name, idx);
                    }
                }
            }
            8 => {
                return Err(ddl_wasm_err("WASM UDFs cannot declare a start function"));
            }
            9 => {
                // Element section
                let count = sc.read_u32_leb()?;
                for _ in 0..count {
                    let tbl_idx = sc.read_u32_leb()?;
                    if tbl_idx != 0 {
                        return Err(ddl_wasm_err("only table 0 supported in MVP"));
                    }
                    let WasmVal::I32(off) = read_const_expr(&mut sc)? else {
                        return Err(ddl_wasm_err("element offset must be i32"));
                    };
                    let n = sc.read_u32_leb()?;
                    let mut indices = Vec::with_capacity(n as usize);
                    for _ in 0..n {
                        indices.push(sc.read_u32_leb()?);
                    }
                    elem_segments.push(ElemSegment {
                        offset: usize::try_from(off)
                            .map_err(|_| ddl_wasm_err("negative element offset"))?,
                        func_indices: indices,
                    });
                }
            }
            10 => {
                // Code section
                let count = sc.read_u32_leb()?;
                if count as usize != func_type_indices.len() {
                    return Err(ddl_wasm_err("code section count mismatches function count"));
                }
                for _ in 0..count {
                    let body_len = sc.read_u32_leb()? as usize;
                    let body_bytes = sc.read_bytes(body_len)?;
                    bodies.push(decode_func_body(body_bytes)?);
                }
            }
            11 => {
                // Data section
                let count = sc.read_u32_leb()?;
                for _ in 0..count {
                    let mem_idx = sc.read_u32_leb()?;
                    if mem_idx != 0 {
                        return Err(ddl_wasm_err("only memory 0 supported in MVP"));
                    }
                    let WasmVal::I32(off) = read_const_expr(&mut sc)? else {
                        return Err(ddl_wasm_err("data segment offset must be i32"));
                    };
                    let len = sc.read_u32_leb()? as usize;
                    let data = sc.read_bytes(len)?.to_vec();
                    let off_u = usize::try_from(off)
                        .map_err(|_| ddl_wasm_err("negative data segment offset"))?;
                    let init_bytes = (initial_pages as usize) * PAGE_BYTES;
                    if off_u.saturating_add(data.len()) > init_bytes {
                        return Err(ddl_wasm_err("data segment exceeds initial memory size"));
                    }
                    data_segments.push(DataSegment {
                        offset: off_u,
                        bytes: data,
                    });
                }
            }
            other => {
                return Err(ddl_wasm_err(format!("unknown WASM section id {other}")));
            }
        }
    }

    if bodies.len() != func_type_indices.len() {
        return Err(ddl_wasm_err("function and code counts do not match"));
    }

    let mut table = vec![None; table_len];
    for seg in elem_segments {
        for (i, fidx) in seg.func_indices.into_iter().enumerate() {
            let slot = seg.offset + i;
            if slot >= table.len() {
                table.resize(slot + 1, None);
            }
            table[slot] = Some(fidx);
        }
    }

    Ok(WasmModule {
        raw_bytes: bytes.to_vec(),
        types,
        func_type_indices,
        bodies,
        exports,
        globals,
        initial_pages,
        max_pages,
        data_segments,
        table,
    })
}

enum CtrlBuild {
    Block {
        op_idx: usize,
    },
    Loop {
        op_idx: usize,
    },
    If {
        op_idx: usize,
        else_idx: Option<usize>,
    },
}

fn read_memarg(c: &mut Cursor<'_>) -> SpydResult<u32> {
    let _align = c.read_u32_leb()?;
    c.read_u32_leb()
}

fn decode_func_body(bytes: &[u8]) -> SpydResult<FuncBody> {
    let mut c = Cursor::new(bytes);
    let local_decls = c.read_u32_leb()?;
    let mut locals = Vec::new();
    for _ in 0..local_decls {
        let count = c.read_u32_leb()?;
        let vt = c.read_valtype()?;
        for _ in 0..count {
            locals.push(vt);
        }
    }

    let mut ops = Vec::new();
    let mut ctrl: Vec<CtrlBuild> = Vec::new();

    while c.remaining() > 0 {
        let opcode = c.read_u8()?;
        match opcode {
            0x00 => ops.push(Op::Unreachable),
            0x01 => ops.push(Op::Nop),
            0x02 => {
                let arity = c.read_block_arity()?;
                let op_idx = ops.len();
                ops.push(Op::Block { end_pc: 0, arity });
                ctrl.push(CtrlBuild::Block { op_idx });
            }
            0x03 => {
                let _arity = c.read_block_arity()?;
                let op_idx = ops.len();
                ops.push(Op::Loop {
                    start_pc: op_idx + 1,
                    end_pc: 0,
                });
                ctrl.push(CtrlBuild::Loop { op_idx });
            }
            0x04 => {
                let arity = c.read_block_arity()?;
                let op_idx = ops.len();
                ops.push(Op::If {
                    else_pc: 0,
                    end_pc: 0,
                    arity,
                });
                ctrl.push(CtrlBuild::If {
                    op_idx,
                    else_idx: None,
                });
            }
            0x05 => {
                let Some(CtrlBuild::If {
                    op_idx,
                    else_idx: slot,
                }) = ctrl.last_mut()
                else {
                    return Err(ddl_wasm_err("unexpected `else` without matching `if`"));
                };
                if slot.is_some() {
                    return Err(ddl_wasm_err("duplicate `else` in `if` block"));
                }
                let e_idx = ops.len();
                ops.push(Op::Else { end_pc: 0 });
                *slot = Some(e_idx);
                if let Op::If { else_pc, .. } = &mut ops[*op_idx] {
                    *else_pc = e_idx + 1;
                }
            }
            0x0B => {
                if let Some(frame) = ctrl.pop() {
                    let end_op_idx = ops.len();
                    ops.push(Op::End);
                    let end_pc = end_op_idx + 1;
                    match frame {
                        CtrlBuild::Block { op_idx } => {
                            if let Op::Block { end_pc: ep, .. } = &mut ops[op_idx] {
                                *ep = end_pc;
                            }
                        }
                        CtrlBuild::Loop { op_idx } => {
                            if let Op::Loop { end_pc: ep, .. } = &mut ops[op_idx] {
                                *ep = end_pc;
                            }
                        }
                        CtrlBuild::If { op_idx, else_idx } => {
                            if let Op::If {
                                else_pc,
                                end_pc: ep,
                                ..
                            } = &mut ops[op_idx]
                            {
                                *ep = end_pc;
                                if *else_pc == 0 {
                                    *else_pc = end_pc;
                                }
                            }
                            if let Some(e_idx) = else_idx
                                && let Op::Else { end_pc: ep } = &mut ops[e_idx]
                            {
                                *ep = end_pc;
                            }
                        }
                    }
                } else {
                    ops.push(Op::Return);
                    break;
                }
            }
            0x0C => ops.push(Op::Br(c.read_u32_leb()? as usize)),
            0x0D => ops.push(Op::BrIf(c.read_u32_leb()? as usize)),
            0x0E => {
                let count = c.read_u32_leb()?;
                let mut targets = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    targets.push(c.read_u32_leb()? as usize);
                }
                let default = c.read_u32_leb()? as usize;
                ops.push(Op::BrTable { targets, default });
            }
            0x0F => ops.push(Op::Return),
            0x10 => ops.push(Op::Call(c.read_u32_leb()?)),
            0x11 => {
                let type_idx = c.read_u32_leb()?;
                let _tbl = c.read_u8()?;
                ops.push(Op::CallIndirect(type_idx));
            }
            0x1A => ops.push(Op::Drop),
            0x1B => ops.push(Op::Select),
            0x20 => ops.push(Op::LocalGet(c.read_u32_leb()?)),
            0x21 => ops.push(Op::LocalSet(c.read_u32_leb()?)),
            0x22 => ops.push(Op::LocalTee(c.read_u32_leb()?)),
            0x23 => ops.push(Op::GlobalGet(c.read_u32_leb()?)),
            0x24 => ops.push(Op::GlobalSet(c.read_u32_leb()?)),
            0x28 => ops.push(Op::I32Load {
                offset: read_memarg(&mut c)?,
            }),
            0x29 => ops.push(Op::I64Load {
                offset: read_memarg(&mut c)?,
            }),
            0x2A => ops.push(Op::F32Load {
                offset: read_memarg(&mut c)?,
            }),
            0x2B => ops.push(Op::F64Load {
                offset: read_memarg(&mut c)?,
            }),
            0x2C => ops.push(Op::I32Load8S {
                offset: read_memarg(&mut c)?,
            }),
            0x2D => ops.push(Op::I32Load8U {
                offset: read_memarg(&mut c)?,
            }),
            0x2E => ops.push(Op::I32Load16S {
                offset: read_memarg(&mut c)?,
            }),
            0x2F => ops.push(Op::I32Load16U {
                offset: read_memarg(&mut c)?,
            }),
            0x30 => ops.push(Op::I64Load8S {
                offset: read_memarg(&mut c)?,
            }),
            0x31 => ops.push(Op::I64Load8U {
                offset: read_memarg(&mut c)?,
            }),
            0x32 => ops.push(Op::I64Load16S {
                offset: read_memarg(&mut c)?,
            }),
            0x33 => ops.push(Op::I64Load16U {
                offset: read_memarg(&mut c)?,
            }),
            0x34 => ops.push(Op::I64Load32S {
                offset: read_memarg(&mut c)?,
            }),
            0x35 => ops.push(Op::I64Load32U {
                offset: read_memarg(&mut c)?,
            }),
            0x36 => ops.push(Op::I32Store {
                offset: read_memarg(&mut c)?,
            }),
            0x37 => ops.push(Op::I64Store {
                offset: read_memarg(&mut c)?,
            }),
            0x38 => ops.push(Op::F32Store {
                offset: read_memarg(&mut c)?,
            }),
            0x39 => ops.push(Op::F64Store {
                offset: read_memarg(&mut c)?,
            }),
            0x3A => ops.push(Op::I32Store8 {
                offset: read_memarg(&mut c)?,
            }),
            0x3B => ops.push(Op::I32Store16 {
                offset: read_memarg(&mut c)?,
            }),
            0x3C => ops.push(Op::I64Store8 {
                offset: read_memarg(&mut c)?,
            }),
            0x3D => ops.push(Op::I64Store16 {
                offset: read_memarg(&mut c)?,
            }),
            0x3E => ops.push(Op::I64Store32 {
                offset: read_memarg(&mut c)?,
            }),
            0x3F => {
                let _ = c.read_u8()?;
                ops.push(Op::MemorySize);
            }
            0x40 => {
                let _ = c.read_u8()?;
                ops.push(Op::MemoryGrow);
            }
            0x41 => ops.push(Op::I32Const(c.read_i32_leb()?)),
            0x42 => ops.push(Op::I64Const(c.read_i64_leb()?)),
            0x43 => ops.push(Op::F32Const(c.read_f32()?)),
            0x44 => ops.push(Op::F64Const(c.read_f64()?)),
            0x45 => ops.push(Op::I32Eqz),
            0x46 => ops.push(Op::I32Eq),
            0x47 => ops.push(Op::I32Ne),
            0x48 => ops.push(Op::I32LtS),
            0x49 => ops.push(Op::I32LtU),
            0x4A => ops.push(Op::I32GtS),
            0x4B => ops.push(Op::I32GtU),
            0x4C => ops.push(Op::I32LeS),
            0x4D => ops.push(Op::I32LeU),
            0x4E => ops.push(Op::I32GeS),
            0x4F => ops.push(Op::I32GeU),
            0x50 => ops.push(Op::I64Eqz),
            0x51 => ops.push(Op::I64Eq),
            0x52 => ops.push(Op::I64Ne),
            0x53 => ops.push(Op::I64LtS),
            0x54 => ops.push(Op::I64LtU),
            0x55 => ops.push(Op::I64GtS),
            0x56 => ops.push(Op::I64GtU),
            0x57 => ops.push(Op::I64LeS),
            0x58 => ops.push(Op::I64LeU),
            0x59 => ops.push(Op::I64GeS),
            0x5A => ops.push(Op::I64GeU),
            0x5B => ops.push(Op::F32Eq),
            0x5C => ops.push(Op::F32Ne),
            0x5D => ops.push(Op::F32Lt),
            0x5E => ops.push(Op::F32Gt),
            0x5F => ops.push(Op::F32Le),
            0x60 => ops.push(Op::F32Ge),
            0x61 => ops.push(Op::F64Eq),
            0x62 => ops.push(Op::F64Ne),
            0x63 => ops.push(Op::F64Lt),
            0x64 => ops.push(Op::F64Gt),
            0x65 => ops.push(Op::F64Le),
            0x66 => ops.push(Op::F64Ge),
            0x67 => ops.push(Op::I32Clz),
            0x68 => ops.push(Op::I32Ctz),
            0x69 => ops.push(Op::I32Popcnt),
            0x6A => ops.push(Op::I32Add),
            0x6B => ops.push(Op::I32Sub),
            0x6C => ops.push(Op::I32Mul),
            0x6D => ops.push(Op::I32DivS),
            0x6E => ops.push(Op::I32DivU),
            0x6F => ops.push(Op::I32RemS),
            0x70 => ops.push(Op::I32RemU),
            0x71 => ops.push(Op::I32And),
            0x72 => ops.push(Op::I32Or),
            0x73 => ops.push(Op::I32Xor),
            0x74 => ops.push(Op::I32Shl),
            0x75 => ops.push(Op::I32ShrS),
            0x76 => ops.push(Op::I32ShrU),
            0x77 => ops.push(Op::I32Rotl),
            0x78 => ops.push(Op::I32Rotr),
            0x79 => ops.push(Op::I64Clz),
            0x7A => ops.push(Op::I64Ctz),
            0x7B => ops.push(Op::I64Popcnt),
            0x7C => ops.push(Op::I64Add),
            0x7D => ops.push(Op::I64Sub),
            0x7E => ops.push(Op::I64Mul),
            0x7F => ops.push(Op::I64DivS),
            0x80 => ops.push(Op::I64DivU),
            0x81 => ops.push(Op::I64RemS),
            0x82 => ops.push(Op::I64RemU),
            0x83 => ops.push(Op::I64And),
            0x84 => ops.push(Op::I64Or),
            0x85 => ops.push(Op::I64Xor),
            0x86 => ops.push(Op::I64Shl),
            0x87 => ops.push(Op::I64ShrS),
            0x88 => ops.push(Op::I64ShrU),
            0x89 => ops.push(Op::I64Rotl),
            0x8A => ops.push(Op::I64Rotr),
            0x8B => ops.push(Op::F32Abs),
            0x8C => ops.push(Op::F32Neg),
            0x8D => ops.push(Op::F32Ceil),
            0x8E => ops.push(Op::F32Floor),
            0x8F => ops.push(Op::F32Trunc),
            0x90 => ops.push(Op::F32Nearest),
            0x91 => ops.push(Op::F32Sqrt),
            0x92 => ops.push(Op::F32Add),
            0x93 => ops.push(Op::F32Sub),
            0x94 => ops.push(Op::F32Mul),
            0x95 => ops.push(Op::F32Div),
            0x96 => ops.push(Op::F32Min),
            0x97 => ops.push(Op::F32Max),
            0x98 => ops.push(Op::F32Copysign),
            0x99 => ops.push(Op::F64Abs),
            0x9A => ops.push(Op::F64Neg),
            0x9B => ops.push(Op::F64Ceil),
            0x9C => ops.push(Op::F64Floor),
            0x9D => ops.push(Op::F64Trunc),
            0x9E => ops.push(Op::F64Nearest),
            0x9F => ops.push(Op::F64Sqrt),
            0xA0 => ops.push(Op::F64Add),
            0xA1 => ops.push(Op::F64Sub),
            0xA2 => ops.push(Op::F64Mul),
            0xA3 => ops.push(Op::F64Div),
            0xA4 => ops.push(Op::F64Min),
            0xA5 => ops.push(Op::F64Max),
            0xA6 => ops.push(Op::F64Copysign),
            0xA7 => ops.push(Op::I32WrapI64),
            0xA8 => ops.push(Op::I32TruncF32S),
            0xA9 => ops.push(Op::I32TruncF32U),
            0xAA => ops.push(Op::I32TruncF64S),
            0xAB => ops.push(Op::I32TruncF64U),
            0xAC => ops.push(Op::I64ExtendI32S),
            0xAD => ops.push(Op::I64ExtendI32U),
            0xAE => ops.push(Op::I64TruncF32S),
            0xAF => ops.push(Op::I64TruncF32U),
            0xB0 => ops.push(Op::I64TruncF64S),
            0xB1 => ops.push(Op::I64TruncF64U),
            0xB2 => ops.push(Op::F32ConvertI32S),
            0xB3 => ops.push(Op::F32ConvertI32U),
            0xB4 => ops.push(Op::F32ConvertI64S),
            0xB5 => ops.push(Op::F32ConvertI64U),
            0xB6 => ops.push(Op::F32DemoteF64),
            0xB7 => ops.push(Op::F64ConvertI32S),
            0xB8 => ops.push(Op::F64ConvertI32U),
            0xB9 => ops.push(Op::F64ConvertI64S),
            0xBA => ops.push(Op::F64ConvertI64U),
            0xBB => ops.push(Op::F64PromoteF32),
            0xBC => ops.push(Op::I32ReinterpretF32),
            0xBD => ops.push(Op::I64ReinterpretF64),
            0xBE => ops.push(Op::F32ReinterpretI32),
            0xBF => ops.push(Op::F64ReinterpretI64),
            other => {
                return Err(ddl_wasm_err(format!(
                    "unsupported WASM opcode 0x{other:02x}"
                )));
            }
        }
    }
    if !ctrl.is_empty() {
        return Err(ddl_wasm_err("unterminated block in WASM function"));
    }
    Ok(FuncBody { locals, ops })
}

// ================================================================ Stack VM

#[derive(Clone, Copy)]
enum LabelKind {
    Block,
    Loop,
}

#[derive(Clone, Copy)]
struct Label {
    kind: LabelKind,
    stack_height: usize,
    arity: usize,
    target_pc: usize,
}

struct CallFrame {
    func_idx: u32,
    locals: Vec<WasmVal>,
    stack: Vec<WasmVal>,
    labels: Vec<Label>,
    pc: usize,
}

struct WasmVm<'a> {
    module: &'a WasmModule,
    memory: Vec<u8>,
    globals: Vec<WasmVal>,
    fuel: u64,
}

impl<'a> WasmVm<'a> {
    fn new(module: &'a WasmModule) -> SpydResult<Self> {
        let mut memory = vec![0u8; (module.initial_pages as usize) * PAGE_BYTES];
        for seg in &module.data_segments {
            let end = seg.offset + seg.bytes.len();
            if end > memory.len() {
                return Err(wasm_err("data segment exceeds initial memory"));
            }
            memory[seg.offset..end].copy_from_slice(&seg.bytes);
        }
        let globals = module.globals.iter().map(|g| g.init).collect();
        Ok(Self {
            module,
            memory,
            globals,
            fuel: MAX_WASM_FUEL,
        })
    }

    fn consume_fuel(&mut self) -> SpydResult<()> {
        if self.fuel == 0 {
            return Err(wasm_err(format!(
                "instruction fuel limit ({MAX_WASM_FUEL}) exceeded"
            )));
        }
        self.fuel -= 1;
        Ok(())
    }

    fn effective_addr(&self, base: i32, offset: u32, width: usize) -> SpydResult<usize> {
        let addr = (base as u32 as u64) + u64::from(offset);
        let end = addr
            .checked_add(width as u64)
            .ok_or_else(|| wasm_err("memory address overflow"))?;
        if end > self.memory.len() as u64 {
            return Err(wasm_err("out of bounds memory access"));
        }
        Ok(addr as usize)
    }

    fn read_mem<const N: usize>(&self, base: i32, offset: u32) -> SpydResult<[u8; N]> {
        let addr = self.effective_addr(base, offset, N)?;
        let mut buf = [0u8; N];
        buf.copy_from_slice(&self.memory[addr..addr + N]);
        Ok(buf)
    }

    fn write_mem<const N: usize>(
        &mut self,
        base: i32,
        offset: u32,
        bytes: [u8; N],
    ) -> SpydResult<()> {
        let addr = self.effective_addr(base, offset, N)?;
        self.memory[addr..addr + N].copy_from_slice(&bytes);
        Ok(())
    }

    fn make_frame(&self, func_idx: u32, args: Vec<WasmVal>) -> SpydResult<CallFrame> {
        let type_idx = *self
            .module
            .func_type_indices
            .get(func_idx as usize)
            .ok_or_else(|| wasm_err("function index out of bounds"))?;
        let sig = self
            .module
            .types
            .get(type_idx as usize)
            .ok_or_else(|| wasm_err("type index out of bounds"))?;
        let body = self
            .module
            .bodies
            .get(func_idx as usize)
            .ok_or_else(|| wasm_err("function body missing"))?;

        let mut locals = Vec::with_capacity(sig.params.len() + body.locals.len());
        locals.extend(args);
        for vt in &body.locals {
            locals.push(match vt {
                ValType::I32 => WasmVal::I32(0),
                ValType::I64 => WasmVal::I64(0),
                ValType::F32 => WasmVal::F32(0.0),
                ValType::F64 => WasmVal::F64(0.0),
            });
        }
        Ok(CallFrame {
            func_idx,
            locals,
            stack: Vec::new(),
            labels: Vec::new(),
            pc: 0,
        })
    }

    #[allow(clippy::too_many_lines)]
    fn call(&mut self, func_idx: u32, args: Vec<WasmVal>) -> SpydResult<Vec<WasmVal>> {
        let mut frames = vec![self.make_frame(func_idx, args)?];
        'outer: loop {
            let CallFrame {
                func_idx,
                mut locals,
                mut stack,
                mut labels,
                mut pc,
            } = frames.pop().expect("active call frame");
            let type_idx = *self
                .module
                .func_type_indices
                .get(func_idx as usize)
                .ok_or_else(|| wasm_err("function index out of bounds"))?;
            let sig = self
                .module
                .types
                .get(type_idx as usize)
                .ok_or_else(|| wasm_err("type index out of bounds"))?;
            let body = self
                .module
                .bodies
                .get(func_idx as usize)
                .ok_or_else(|| wasm_err("function body missing"))?;

            let push = |stack: &mut Vec<WasmVal>, v: WasmVal| -> SpydResult<()> {
                if stack.len() >= MAX_STACK_DEPTH {
                    return Err(wasm_err("operand stack overflow"));
                }
                stack.push(v);
                Ok(())
            };
            let pop = |stack: &mut Vec<WasmVal>| -> SpydResult<WasmVal> {
                stack
                    .pop()
                    .ok_or_else(|| wasm_err("operand stack underflow"))
            };
            let pop_i32 = |stack: &mut Vec<WasmVal>| -> SpydResult<i32> {
                match pop(stack)? {
                    WasmVal::I32(v) => Ok(v),
                    _ => Err(wasm_err("expected i32 operand")),
                }
            };
            let pop_i64 = |stack: &mut Vec<WasmVal>| -> SpydResult<i64> {
                match pop(stack)? {
                    WasmVal::I64(v) => Ok(v),
                    _ => Err(wasm_err("expected i64 operand")),
                }
            };
            let pop_f32 = |stack: &mut Vec<WasmVal>| -> SpydResult<f32> {
                match pop(stack)? {
                    WasmVal::F32(v) => Ok(v),
                    _ => Err(wasm_err("expected f32 operand")),
                }
            };
            let pop_f64 = |stack: &mut Vec<WasmVal>| -> SpydResult<f64> {
                match pop(stack)? {
                    WasmVal::F64(v) => Ok(v),
                    _ => Err(wasm_err("expected f64 operand")),
                }
            };

            while pc < body.ops.len() {
                self.consume_fuel()?;
                match &body.ops[pc] {
                    Op::Unreachable => return Err(wasm_err("executed unreachable")),
                    Op::Nop => pc += 1,
                    Op::Block { end_pc, arity } => {
                        labels.push(Label {
                            kind: LabelKind::Block,
                            stack_height: stack.len(),
                            arity: *arity,
                            target_pc: *end_pc,
                        });
                        pc += 1;
                    }
                    Op::Loop { start_pc, .. } => {
                        labels.push(Label {
                            kind: LabelKind::Loop,
                            stack_height: stack.len(),
                            arity: 0,
                            target_pc: *start_pc,
                        });
                        pc += 1;
                    }
                    Op::If {
                        else_pc,
                        end_pc,
                        arity,
                    } => {
                        let cond = pop_i32(&mut stack)?;
                        labels.push(Label {
                            kind: LabelKind::Block,
                            stack_height: stack.len(),
                            arity: *arity,
                            target_pc: *end_pc,
                        });
                        if cond != 0 {
                            pc += 1;
                        } else if *else_pc == *end_pc {
                            labels.pop();
                            pc = *end_pc;
                        } else {
                            pc = *else_pc;
                        }
                    }
                    Op::Else { end_pc } => {
                        labels.pop();
                        pc = *end_pc;
                    }
                    Op::End => {
                        labels.pop();
                        pc += 1;
                    }
                    Op::Br(rel) => {
                        pc = branch(&mut stack, &mut labels, *rel, &sig.results)?;
                        if pc == usize::MAX {
                            break;
                        }
                    }
                    Op::BrIf(rel) => {
                        let cond = pop_i32(&mut stack)?;
                        if cond != 0 {
                            pc = branch(&mut stack, &mut labels, *rel, &sig.results)?;
                            if pc == usize::MAX {
                                break;
                            }
                        } else {
                            pc += 1;
                        }
                    }
                    Op::BrTable { targets, default } => {
                        let idx = pop_i32(&mut stack)? as u32 as usize;
                        let rel = *targets.get(idx).unwrap_or(default);
                        pc = branch(&mut stack, &mut labels, rel, &sig.results)?;
                        if pc == usize::MAX {
                            break;
                        }
                    }
                    Op::Return => break,
                    Op::Call(callee) => {
                        if frames.len() + 1 >= MAX_WASM_CALL_DEPTH {
                            return Err(wasm_err(format!(
                                "call depth limit ({MAX_WASM_CALL_DEPTH}) exceeded"
                            )));
                        }
                        let callee = *callee;
                        let callee_type = *self
                            .module
                            .func_type_indices
                            .get(callee as usize)
                            .ok_or_else(|| wasm_err("callee index out of bounds"))?;
                        let callee_sig = &self.module.types[callee_type as usize];
                        let n = callee_sig.params.len();
                        if stack.len() < n {
                            return Err(wasm_err("stack underflow before call"));
                        }
                        let cargs = stack.split_off(stack.len() - n);
                        let child = self.make_frame(callee, cargs)?;
                        frames.push(CallFrame {
                            func_idx,
                            locals,
                            stack,
                            labels,
                            pc: pc + 1,
                        });
                        frames.push(child);
                        continue 'outer;
                    }
                    Op::CallIndirect(expect_type) => {
                        if frames.len() + 1 >= MAX_WASM_CALL_DEPTH {
                            return Err(wasm_err(format!(
                                "call depth limit ({MAX_WASM_CALL_DEPTH}) exceeded"
                            )));
                        }
                        let slot = pop_i32(&mut stack)? as u32 as usize;
                        let callee = self
                            .module
                            .table
                            .get(slot)
                            .copied()
                            .flatten()
                            .ok_or_else(|| wasm_err("uninitialized indirect call element"))?;
                        let actual_type = self.module.func_type_indices[callee as usize];
                        if actual_type != *expect_type {
                            return Err(wasm_err("indirect call signature mismatch"));
                        }
                        let callee_sig = &self.module.types[actual_type as usize];
                        let n = callee_sig.params.len();
                        if stack.len() < n {
                            return Err(wasm_err("stack underflow before call_indirect"));
                        }
                        let cargs = stack.split_off(stack.len() - n);
                        let child = self.make_frame(callee, cargs)?;
                        frames.push(CallFrame {
                            func_idx,
                            locals,
                            stack,
                            labels,
                            pc: pc + 1,
                        });
                        frames.push(child);
                        continue 'outer;
                    }
                    Op::Drop => {
                        let _ = pop(&mut stack)?;
                        pc += 1;
                    }
                    Op::Select => {
                        let c = pop_i32(&mut stack)?;
                        let v2 = pop(&mut stack)?;
                        let v1 = pop(&mut stack)?;
                        push(&mut stack, if c != 0 { v1 } else { v2 })?;
                        pc += 1;
                    }
                    Op::LocalGet(idx) => {
                        let v = *locals
                            .get(*idx as usize)
                            .ok_or_else(|| wasm_err("bad local"))?;
                        push(&mut stack, v)?;
                        pc += 1;
                    }
                    Op::LocalSet(idx) => {
                        let v = pop(&mut stack)?;
                        *locals
                            .get_mut(*idx as usize)
                            .ok_or_else(|| wasm_err("bad local"))? = v;
                        pc += 1;
                    }
                    Op::LocalTee(idx) => {
                        let v = pop(&mut stack)?;
                        *locals
                            .get_mut(*idx as usize)
                            .ok_or_else(|| wasm_err("bad local"))? = v;
                        push(&mut stack, v)?;
                        pc += 1;
                    }
                    Op::GlobalGet(idx) => {
                        let v = *self
                            .globals
                            .get(*idx as usize)
                            .ok_or_else(|| wasm_err("bad global"))?;
                        push(&mut stack, v)?;
                        pc += 1;
                    }
                    Op::GlobalSet(idx) => {
                        let gdef = self
                            .module
                            .globals
                            .get(*idx as usize)
                            .ok_or_else(|| wasm_err("bad global"))?;
                        if !gdef.mutable {
                            return Err(wasm_err("cannot mutate immutable global"));
                        }
                        let v = pop(&mut stack)?;
                        if v.val_type() != gdef.val_type {
                            return Err(wasm_err("global type mismatch"));
                        }
                        self.globals[*idx as usize] = v;
                        pc += 1;
                    }
                    Op::I32Load { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = i32::from_le_bytes(self.read_mem::<4>(b, *offset)?);
                        push(&mut stack, WasmVal::I32(v))?;
                        pc += 1;
                    }
                    Op::I64Load { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = i64::from_le_bytes(self.read_mem::<8>(b, *offset)?);
                        push(&mut stack, WasmVal::I64(v))?;
                        pc += 1;
                    }
                    Op::F32Load { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = f32::from_le_bytes(self.read_mem::<4>(b, *offset)?);
                        push(&mut stack, WasmVal::F32(v))?;
                        pc += 1;
                    }
                    Op::F64Load { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = f64::from_le_bytes(self.read_mem::<8>(b, *offset)?);
                        push(&mut stack, WasmVal::F64(v))?;
                        pc += 1;
                    }
                    Op::I32Load8S { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = i8::from_le_bytes(self.read_mem::<1>(b, *offset)?);
                        push(&mut stack, WasmVal::I32(i32::from(v)))?;
                        pc += 1;
                    }
                    Op::I32Load8U { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = self.read_mem::<1>(b, *offset)?[0];
                        push(&mut stack, WasmVal::I32(i32::from(v)))?;
                        pc += 1;
                    }
                    Op::I32Load16S { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = i16::from_le_bytes(self.read_mem::<2>(b, *offset)?);
                        push(&mut stack, WasmVal::I32(i32::from(v)))?;
                        pc += 1;
                    }
                    Op::I32Load16U { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = u16::from_le_bytes(self.read_mem::<2>(b, *offset)?);
                        push(&mut stack, WasmVal::I32(i32::from(v)))?;
                        pc += 1;
                    }
                    Op::I64Load8S { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = i8::from_le_bytes(self.read_mem::<1>(b, *offset)?);
                        push(&mut stack, WasmVal::I64(i64::from(v)))?;
                        pc += 1;
                    }
                    Op::I64Load8U { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = self.read_mem::<1>(b, *offset)?[0];
                        push(&mut stack, WasmVal::I64(i64::from(v)))?;
                        pc += 1;
                    }
                    Op::I64Load16S { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = i16::from_le_bytes(self.read_mem::<2>(b, *offset)?);
                        push(&mut stack, WasmVal::I64(i64::from(v)))?;
                        pc += 1;
                    }
                    Op::I64Load16U { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = u16::from_le_bytes(self.read_mem::<2>(b, *offset)?);
                        push(&mut stack, WasmVal::I64(i64::from(v)))?;
                        pc += 1;
                    }
                    Op::I64Load32S { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = i32::from_le_bytes(self.read_mem::<4>(b, *offset)?);
                        push(&mut stack, WasmVal::I64(i64::from(v)))?;
                        pc += 1;
                    }
                    Op::I64Load32U { offset } => {
                        let b = pop_i32(&mut stack)?;
                        let v = u32::from_le_bytes(self.read_mem::<4>(b, *offset)?);
                        push(&mut stack, WasmVal::I64(i64::from(v)))?;
                        pc += 1;
                    }
                    Op::I32Store { offset } => {
                        let v = pop_i32(&mut stack)?;
                        let b = pop_i32(&mut stack)?;
                        self.write_mem(b, *offset, v.to_le_bytes())?;
                        pc += 1;
                    }
                    Op::I64Store { offset } => {
                        let v = pop_i64(&mut stack)?;
                        let b = pop_i32(&mut stack)?;
                        self.write_mem(b, *offset, v.to_le_bytes())?;
                        pc += 1;
                    }
                    Op::F32Store { offset } => {
                        let v = pop_f32(&mut stack)?;
                        let b = pop_i32(&mut stack)?;
                        self.write_mem(b, *offset, v.to_le_bytes())?;
                        pc += 1;
                    }
                    Op::F64Store { offset } => {
                        let v = pop_f64(&mut stack)?;
                        let b = pop_i32(&mut stack)?;
                        self.write_mem(b, *offset, v.to_le_bytes())?;
                        pc += 1;
                    }
                    Op::I32Store8 { offset } => {
                        let v = pop_i32(&mut stack)? as u8;
                        let b = pop_i32(&mut stack)?;
                        self.write_mem(b, *offset, [v])?;
                        pc += 1;
                    }
                    Op::I32Store16 { offset } => {
                        let v = pop_i32(&mut stack)? as u16;
                        let b = pop_i32(&mut stack)?;
                        self.write_mem(b, *offset, v.to_le_bytes())?;
                        pc += 1;
                    }
                    Op::I64Store8 { offset } => {
                        let v = pop_i64(&mut stack)? as u8;
                        let b = pop_i32(&mut stack)?;
                        self.write_mem(b, *offset, [v])?;
                        pc += 1;
                    }
                    Op::I64Store16 { offset } => {
                        let v = pop_i64(&mut stack)? as u16;
                        let b = pop_i32(&mut stack)?;
                        self.write_mem(b, *offset, v.to_le_bytes())?;
                        pc += 1;
                    }
                    Op::I64Store32 { offset } => {
                        let v = pop_i64(&mut stack)? as u32;
                        let b = pop_i32(&mut stack)?;
                        self.write_mem(b, *offset, v.to_le_bytes())?;
                        pc += 1;
                    }
                    Op::MemorySize => {
                        let pages = (self.memory.len() / PAGE_BYTES) as i32;
                        push(&mut stack, WasmVal::I32(pages))?;
                        pc += 1;
                    }
                    Op::MemoryGrow => {
                        let delta = pop_i32(&mut stack)? as u32;
                        let cur = (self.memory.len() / PAGE_BYTES) as u32;
                        let prev = match cur.checked_add(delta) {
                            Some(new_p) if new_p <= self.module.max_pages => {
                                self.memory.resize((new_p as usize) * PAGE_BYTES, 0);
                                cur as i32
                            }
                            _ => -1,
                        };
                        push(&mut stack, WasmVal::I32(prev))?;
                        pc += 1;
                    }
                    Op::I32Const(v) => {
                        push(&mut stack, WasmVal::I32(*v))?;
                        pc += 1;
                    }
                    Op::I64Const(v) => {
                        push(&mut stack, WasmVal::I64(*v))?;
                        pc += 1;
                    }
                    Op::F32Const(v) => {
                        push(&mut stack, WasmVal::F32(*v))?;
                        pc += 1;
                    }
                    Op::F64Const(v) => {
                        push(&mut stack, WasmVal::F64(*v))?;
                        pc += 1;
                    }
                    Op::I32Eqz => {
                        let a = pop_i32(&mut stack)?;
                        push(&mut stack, WasmVal::I32(i32::from(a == 0)))?;
                        pc += 1;
                    }
                    Op::I32Eq => bin_i32(&mut stack, &mut pc, |a, b| i32::from(a == b))?,
                    Op::I32Ne => bin_i32(&mut stack, &mut pc, |a, b| i32::from(a != b))?,
                    Op::I32LtS => bin_i32(&mut stack, &mut pc, |a, b| i32::from(a < b))?,
                    Op::I32LtU => bin_i32(&mut stack, &mut pc, |a, b| {
                        i32::from((a as u32) < (b as u32))
                    })?,
                    Op::I32GtS => bin_i32(&mut stack, &mut pc, |a, b| i32::from(a > b))?,
                    Op::I32GtU => bin_i32(&mut stack, &mut pc, |a, b| {
                        i32::from((a as u32) > (b as u32))
                    })?,
                    Op::I32LeS => bin_i32(&mut stack, &mut pc, |a, b| i32::from(a <= b))?,
                    Op::I32LeU => bin_i32(&mut stack, &mut pc, |a, b| {
                        i32::from((a as u32) <= (b as u32))
                    })?,
                    Op::I32GeS => bin_i32(&mut stack, &mut pc, |a, b| i32::from(a >= b))?,
                    Op::I32GeU => bin_i32(&mut stack, &mut pc, |a, b| {
                        i32::from((a as u32) >= (b as u32))
                    })?,
                    Op::I64Eqz => {
                        let a = pop_i64(&mut stack)?;
                        push(&mut stack, WasmVal::I32(i32::from(a == 0)))?;
                        pc += 1;
                    }
                    Op::I64Eq => cmp_i64(&mut stack, &mut pc, |a, b| a == b)?,
                    Op::I64Ne => cmp_i64(&mut stack, &mut pc, |a, b| a != b)?,
                    Op::I64LtS => cmp_i64(&mut stack, &mut pc, |a, b| a < b)?,
                    Op::I64LtU => cmp_i64(&mut stack, &mut pc, |a, b| (a as u64) < (b as u64))?,
                    Op::I64GtS => cmp_i64(&mut stack, &mut pc, |a, b| a > b)?,
                    Op::I64GtU => cmp_i64(&mut stack, &mut pc, |a, b| (a as u64) > (b as u64))?,
                    Op::I64LeS => cmp_i64(&mut stack, &mut pc, |a, b| a <= b)?,
                    Op::I64LeU => cmp_i64(&mut stack, &mut pc, |a, b| (a as u64) <= (b as u64))?,
                    Op::I64GeS => cmp_i64(&mut stack, &mut pc, |a, b| a >= b)?,
                    Op::I64GeU => cmp_i64(&mut stack, &mut pc, |a, b| (a as u64) >= (b as u64))?,
                    Op::F32Eq => cmp_f32(&mut stack, &mut pc, |a, b| a == b)?,
                    Op::F32Ne => cmp_f32(&mut stack, &mut pc, |a, b| a != b)?,
                    Op::F32Lt => cmp_f32(&mut stack, &mut pc, |a, b| a < b)?,
                    Op::F32Gt => cmp_f32(&mut stack, &mut pc, |a, b| a > b)?,
                    Op::F32Le => cmp_f32(&mut stack, &mut pc, |a, b| a <= b)?,
                    Op::F32Ge => cmp_f32(&mut stack, &mut pc, |a, b| a >= b)?,
                    Op::F64Eq => cmp_f64(&mut stack, &mut pc, |a, b| a == b)?,
                    Op::F64Ne => cmp_f64(&mut stack, &mut pc, |a, b| a != b)?,
                    Op::F64Lt => cmp_f64(&mut stack, &mut pc, |a, b| a < b)?,
                    Op::F64Gt => cmp_f64(&mut stack, &mut pc, |a, b| a > b)?,
                    Op::F64Le => cmp_f64(&mut stack, &mut pc, |a, b| a <= b)?,
                    Op::F64Ge => cmp_f64(&mut stack, &mut pc, |a, b| a >= b)?,
                    Op::I32Clz => un_i32(&mut stack, &mut pc, |a| a.leading_zeros() as i32)?,
                    Op::I32Ctz => un_i32(&mut stack, &mut pc, |a| a.trailing_zeros() as i32)?,
                    Op::I32Popcnt => un_i32(&mut stack, &mut pc, |a| a.count_ones() as i32)?,
                    Op::I32Add => bin_i32(&mut stack, &mut pc, i32::wrapping_add)?,
                    Op::I32Sub => bin_i32(&mut stack, &mut pc, i32::wrapping_sub)?,
                    Op::I32Mul => bin_i32(&mut stack, &mut pc, i32::wrapping_mul)?,
                    Op::I32DivS => {
                        let b = pop_i32(&mut stack)?;
                        let a = pop_i32(&mut stack)?;
                        if b == 0 {
                            return Err(wasm_err("integer divide by zero"));
                        }
                        let q = a
                            .checked_div(b)
                            .ok_or_else(|| wasm_err("integer overflow"))?;
                        push(&mut stack, WasmVal::I32(q))?;
                        pc += 1;
                    }
                    Op::I32DivU => {
                        let b = pop_i32(&mut stack)? as u32;
                        let a = pop_i32(&mut stack)? as u32;
                        if b == 0 {
                            return Err(wasm_err("integer divide by zero"));
                        }
                        push(&mut stack, WasmVal::I32((a / b) as i32))?;
                        pc += 1;
                    }
                    Op::I32RemS => {
                        let b = pop_i32(&mut stack)?;
                        let a = pop_i32(&mut stack)?;
                        if b == 0 {
                            return Err(wasm_err("integer remainder by zero"));
                        }
                        push(&mut stack, WasmVal::I32(a.wrapping_rem(b)))?;
                        pc += 1;
                    }
                    Op::I32RemU => {
                        let b = pop_i32(&mut stack)? as u32;
                        let a = pop_i32(&mut stack)? as u32;
                        if b == 0 {
                            return Err(wasm_err("integer remainder by zero"));
                        }
                        push(&mut stack, WasmVal::I32((a % b) as i32))?;
                        pc += 1;
                    }
                    Op::I32And => bin_i32(&mut stack, &mut pc, |a, b| a & b)?,
                    Op::I32Or => bin_i32(&mut stack, &mut pc, |a, b| a | b)?,
                    Op::I32Xor => bin_i32(&mut stack, &mut pc, |a, b| a ^ b)?,
                    Op::I32Shl => bin_i32(&mut stack, &mut pc, |a, b| a.wrapping_shl(b as u32))?,
                    Op::I32ShrS => bin_i32(&mut stack, &mut pc, |a, b| a.wrapping_shr(b as u32))?,
                    Op::I32ShrU => bin_i32(&mut stack, &mut pc, |a, b| {
                        ((a as u32).wrapping_shr(b as u32)) as i32
                    })?,
                    Op::I32Rotl => bin_i32(&mut stack, &mut pc, |a, b| {
                        (a as u32).rotate_left(b as u32 & 31) as i32
                    })?,
                    Op::I32Rotr => bin_i32(&mut stack, &mut pc, |a, b| {
                        (a as u32).rotate_right(b as u32 & 31) as i32
                    })?,
                    Op::I64Clz => un_i64(&mut stack, &mut pc, |a| i64::from(a.leading_zeros()))?,
                    Op::I64Ctz => un_i64(&mut stack, &mut pc, |a| i64::from(a.trailing_zeros()))?,
                    Op::I64Popcnt => un_i64(&mut stack, &mut pc, |a| i64::from(a.count_ones()))?,
                    Op::I64Add => bin_i64(&mut stack, &mut pc, i64::wrapping_add)?,
                    Op::I64Sub => bin_i64(&mut stack, &mut pc, i64::wrapping_sub)?,
                    Op::I64Mul => bin_i64(&mut stack, &mut pc, i64::wrapping_mul)?,
                    Op::I64DivS => {
                        let b = pop_i64(&mut stack)?;
                        let a = pop_i64(&mut stack)?;
                        if b == 0 {
                            return Err(wasm_err("integer divide by zero"));
                        }
                        let q = a
                            .checked_div(b)
                            .ok_or_else(|| wasm_err("integer overflow"))?;
                        push(&mut stack, WasmVal::I64(q))?;
                        pc += 1;
                    }
                    Op::I64DivU => {
                        let b = pop_i64(&mut stack)? as u64;
                        let a = pop_i64(&mut stack)? as u64;
                        if b == 0 {
                            return Err(wasm_err("integer divide by zero"));
                        }
                        push(&mut stack, WasmVal::I64((a / b) as i64))?;
                        pc += 1;
                    }
                    Op::I64RemS => {
                        let b = pop_i64(&mut stack)?;
                        let a = pop_i64(&mut stack)?;
                        if b == 0 {
                            return Err(wasm_err("integer remainder by zero"));
                        }
                        push(&mut stack, WasmVal::I64(a.wrapping_rem(b)))?;
                        pc += 1;
                    }
                    Op::I64RemU => {
                        let b = pop_i64(&mut stack)? as u64;
                        let a = pop_i64(&mut stack)? as u64;
                        if b == 0 {
                            return Err(wasm_err("integer remainder by zero"));
                        }
                        push(&mut stack, WasmVal::I64((a % b) as i64))?;
                        pc += 1;
                    }
                    Op::I64And => bin_i64(&mut stack, &mut pc, |a, b| a & b)?,
                    Op::I64Or => bin_i64(&mut stack, &mut pc, |a, b| a | b)?,
                    Op::I64Xor => bin_i64(&mut stack, &mut pc, |a, b| a ^ b)?,
                    Op::I64Shl => bin_i64(&mut stack, &mut pc, |a, b| a.wrapping_shl(b as u32))?,
                    Op::I64ShrS => bin_i64(&mut stack, &mut pc, |a, b| a.wrapping_shr(b as u32))?,
                    Op::I64ShrU => bin_i64(&mut stack, &mut pc, |a, b| {
                        ((a as u64).wrapping_shr(b as u32)) as i64
                    })?,
                    Op::I64Rotl => bin_i64(&mut stack, &mut pc, |a, b| {
                        (a as u64).rotate_left(b as u32 & 63) as i64
                    })?,
                    Op::I64Rotr => bin_i64(&mut stack, &mut pc, |a, b| {
                        (a as u64).rotate_right(b as u32 & 63) as i64
                    })?,
                    Op::F32Abs => un_f32(&mut stack, &mut pc, f32::abs)?,
                    Op::F32Neg => un_f32(&mut stack, &mut pc, |a| -a)?,
                    Op::F32Ceil => un_f32(&mut stack, &mut pc, f32::ceil)?,
                    Op::F32Floor => un_f32(&mut stack, &mut pc, f32::floor)?,
                    Op::F32Trunc => un_f32(&mut stack, &mut pc, f32::trunc)?,
                    Op::F32Nearest => un_f32(&mut stack, &mut pc, f32::round_ties_even)?,
                    Op::F32Sqrt => un_f32(&mut stack, &mut pc, f32::sqrt)?,
                    Op::F32Add => bin_f32(&mut stack, &mut pc, |a, b| a + b)?,
                    Op::F32Sub => bin_f32(&mut stack, &mut pc, |a, b| a - b)?,
                    Op::F32Mul => bin_f32(&mut stack, &mut pc, |a, b| a * b)?,
                    Op::F32Div => bin_f32(&mut stack, &mut pc, |a, b| a / b)?,
                    Op::F32Min => bin_f32(&mut stack, &mut pc, f32::min)?,
                    Op::F32Max => bin_f32(&mut stack, &mut pc, f32::max)?,
                    Op::F32Copysign => bin_f32(&mut stack, &mut pc, f32::copysign)?,
                    Op::F64Abs => un_f64(&mut stack, &mut pc, f64::abs)?,
                    Op::F64Neg => un_f64(&mut stack, &mut pc, |a| -a)?,
                    Op::F64Ceil => un_f64(&mut stack, &mut pc, f64::ceil)?,
                    Op::F64Floor => un_f64(&mut stack, &mut pc, f64::floor)?,
                    Op::F64Trunc => un_f64(&mut stack, &mut pc, f64::trunc)?,
                    Op::F64Nearest => un_f64(&mut stack, &mut pc, f64::round_ties_even)?,
                    Op::F64Sqrt => un_f64(&mut stack, &mut pc, f64::sqrt)?,
                    Op::F64Add => bin_f64(&mut stack, &mut pc, |a, b| a + b)?,
                    Op::F64Sub => bin_f64(&mut stack, &mut pc, |a, b| a - b)?,
                    Op::F64Mul => bin_f64(&mut stack, &mut pc, |a, b| a * b)?,
                    Op::F64Div => bin_f64(&mut stack, &mut pc, |a, b| a / b)?,
                    Op::F64Min => bin_f64(&mut stack, &mut pc, f64::min)?,
                    Op::F64Max => bin_f64(&mut stack, &mut pc, f64::max)?,
                    Op::F64Copysign => bin_f64(&mut stack, &mut pc, f64::copysign)?,
                    Op::I32WrapI64 => {
                        let a = pop_i64(&mut stack)?;
                        push(&mut stack, WasmVal::I32(a as i32))?;
                        pc += 1;
                    }
                    Op::I32TruncF32S => {
                        let a = pop_f32(&mut stack)?;
                        if a.is_nan() || !(-2147483648.0..2147483648.0).contains(&a) {
                            return Err(wasm_err("invalid f32 to i32 truncation"));
                        }
                        push(&mut stack, WasmVal::I32(a as i32))?;
                        pc += 1;
                    }
                    Op::I32TruncF32U => {
                        let a = pop_f32(&mut stack)?;
                        if a.is_nan() || a <= -1.0 || a >= 4294967296.0 {
                            return Err(wasm_err("invalid f32 to u32 truncation"));
                        }
                        push(&mut stack, WasmVal::I32((a as u32) as i32))?;
                        pc += 1;
                    }
                    Op::I32TruncF64S => {
                        let a = pop_f64(&mut stack)?;
                        if a.is_nan() || a <= -2147483649.0 || a >= 2147483648.0 {
                            return Err(wasm_err("invalid f64 to i32 truncation"));
                        }
                        push(&mut stack, WasmVal::I32(a as i32))?;
                        pc += 1;
                    }
                    Op::I32TruncF64U => {
                        let a = pop_f64(&mut stack)?;
                        if a.is_nan() || a <= -1.0 || a >= 4294967296.0 {
                            return Err(wasm_err("invalid f64 to u32 truncation"));
                        }
                        push(&mut stack, WasmVal::I32((a as u32) as i32))?;
                        pc += 1;
                    }
                    Op::I64ExtendI32S => {
                        let a = pop_i32(&mut stack)?;
                        push(&mut stack, WasmVal::I64(i64::from(a)))?;
                        pc += 1;
                    }
                    Op::I64ExtendI32U => {
                        let a = pop_i32(&mut stack)? as u32;
                        push(&mut stack, WasmVal::I64(i64::from(a)))?;
                        pc += 1;
                    }
                    Op::I64TruncF32S => {
                        let a = pop_f32(&mut stack)?;
                        if a.is_nan()
                            || !(-9223372036854775808.0..9223372036854775808.0).contains(&a)
                        {
                            return Err(wasm_err("invalid f32 to i64 truncation"));
                        }
                        push(&mut stack, WasmVal::I64(a as i64))?;
                        pc += 1;
                    }
                    Op::I64TruncF32U => {
                        let a = pop_f32(&mut stack)?;
                        if a.is_nan() || a <= -1.0 || a >= 18446744073709551616.0 {
                            return Err(wasm_err("invalid f32 to u64 truncation"));
                        }
                        push(&mut stack, WasmVal::I64((a as u64) as i64))?;
                        pc += 1;
                    }
                    Op::I64TruncF64S => {
                        let a = pop_f64(&mut stack)?;
                        if a.is_nan()
                            || !(-9223372036854775808.0..9223372036854775808.0).contains(&a)
                        {
                            return Err(wasm_err("invalid f64 to i64 truncation"));
                        }
                        push(&mut stack, WasmVal::I64(a as i64))?;
                        pc += 1;
                    }
                    Op::I64TruncF64U => {
                        let a = pop_f64(&mut stack)?;
                        if a.is_nan() || a <= -1.0 || a >= 18446744073709551616.0 {
                            return Err(wasm_err("invalid f64 to u64 truncation"));
                        }
                        push(&mut stack, WasmVal::I64((a as u64) as i64))?;
                        pc += 1;
                    }
                    Op::F32ConvertI32S => {
                        let a = pop_i32(&mut stack)?;
                        push(&mut stack, WasmVal::F32(a as f32))?;
                        pc += 1;
                    }
                    Op::F32ConvertI32U => {
                        let a = pop_i32(&mut stack)? as u32;
                        push(&mut stack, WasmVal::F32(a as f32))?;
                        pc += 1;
                    }
                    Op::F32ConvertI64S => {
                        let a = pop_i64(&mut stack)?;
                        push(&mut stack, WasmVal::F32(a as f32))?;
                        pc += 1;
                    }
                    Op::F32ConvertI64U => {
                        let a = pop_i64(&mut stack)? as u64;
                        push(&mut stack, WasmVal::F32(a as f32))?;
                        pc += 1;
                    }
                    Op::F32DemoteF64 => {
                        let a = pop_f64(&mut stack)?;
                        push(&mut stack, WasmVal::F32(a as f32))?;
                        pc += 1;
                    }
                    Op::F64ConvertI32S => {
                        let a = pop_i32(&mut stack)?;
                        push(&mut stack, WasmVal::F64(f64::from(a)))?;
                        pc += 1;
                    }
                    Op::F64ConvertI32U => {
                        let a = pop_i32(&mut stack)? as u32;
                        push(&mut stack, WasmVal::F64(f64::from(a)))?;
                        pc += 1;
                    }
                    Op::F64ConvertI64S => {
                        let a = pop_i64(&mut stack)?;
                        push(&mut stack, WasmVal::F64(a as f64))?;
                        pc += 1;
                    }
                    Op::F64ConvertI64U => {
                        let a = pop_i64(&mut stack)? as u64;
                        push(&mut stack, WasmVal::F64(a as f64))?;
                        pc += 1;
                    }
                    Op::F64PromoteF32 => {
                        let a = pop_f32(&mut stack)?;
                        push(&mut stack, WasmVal::F64(f64::from(a)))?;
                        pc += 1;
                    }
                    Op::I32ReinterpretF32 => {
                        let a = pop_f32(&mut stack)?;
                        push(&mut stack, WasmVal::I32(a.to_bits() as i32))?;
                        pc += 1;
                    }
                    Op::I64ReinterpretF64 => {
                        let a = pop_f64(&mut stack)?;
                        push(&mut stack, WasmVal::I64(a.to_bits() as i64))?;
                        pc += 1;
                    }
                    Op::F32ReinterpretI32 => {
                        let a = pop_i32(&mut stack)?;
                        push(&mut stack, WasmVal::F32(f32::from_bits(a as u32)))?;
                        pc += 1;
                    }
                    Op::F64ReinterpretI64 => {
                        let a = pop_i64(&mut stack)?;
                        push(&mut stack, WasmVal::F64(f64::from_bits(a as u64)))?;
                        pc += 1;
                    }
                }
            }

            let want = sig.results.len();
            if stack.len() < want {
                return Err(wasm_err("missing function return value on stack"));
            }
            let results = stack.split_off(stack.len() - want);
            if let Some(caller) = frames.last_mut() {
                for r in results {
                    push(&mut caller.stack, r)?;
                }
                continue 'outer;
            }
            return Ok(results);
        }
    }
}

fn branch(
    stack: &mut Vec<WasmVal>,
    labels: &mut Vec<Label>,
    rel_depth: usize,
    fn_results: &[ValType],
) -> SpydResult<usize> {
    if rel_depth == labels.len() {
        let arity = fn_results.len();
        if stack.len() < arity {
            return Err(wasm_err("stack underflow on function return branch"));
        }
        let tail = stack.split_off(stack.len() - arity);
        *stack = tail;
        return Ok(usize::MAX);
    }
    let idx = labels
        .len()
        .checked_sub(rel_depth + 1)
        .ok_or_else(|| wasm_err("invalid branch depth"))?;
    let label = labels[idx];
    if stack.len() < label.stack_height + label.arity {
        return Err(wasm_err("stack underflow on branch"));
    }
    let carried = stack.split_off(stack.len() - label.arity);
    stack.truncate(label.stack_height);
    stack.extend(carried);
    match label.kind {
        LabelKind::Loop => labels.truncate(idx + 1),
        LabelKind::Block => labels.truncate(idx),
    }
    Ok(label.target_pc)
}

fn pop_two_i32(stack: &mut Vec<WasmVal>) -> SpydResult<(i32, i32)> {
    let b = match stack.pop() {
        Some(WasmVal::I32(v)) => v,
        _ => return Err(wasm_err("expected i32 operand")),
    };
    let a = match stack.pop() {
        Some(WasmVal::I32(v)) => v,
        _ => return Err(wasm_err("expected i32 operand")),
    };
    Ok((a, b))
}

fn un_i32(stack: &mut Vec<WasmVal>, pc: &mut usize, f: fn(i32) -> i32) -> SpydResult<()> {
    let a = match stack.pop() {
        Some(WasmVal::I32(v)) => v,
        _ => return Err(wasm_err("expected i32 operand")),
    };
    stack.push(WasmVal::I32(f(a)));
    *pc += 1;
    Ok(())
}

fn bin_i32(stack: &mut Vec<WasmVal>, pc: &mut usize, f: fn(i32, i32) -> i32) -> SpydResult<()> {
    let (a, b) = pop_two_i32(stack)?;
    stack.push(WasmVal::I32(f(a, b)));
    *pc += 1;
    Ok(())
}

fn un_i64(stack: &mut Vec<WasmVal>, pc: &mut usize, f: fn(i64) -> i64) -> SpydResult<()> {
    let a = match stack.pop() {
        Some(WasmVal::I64(v)) => v,
        _ => return Err(wasm_err("expected i64 operand")),
    };
    stack.push(WasmVal::I64(f(a)));
    *pc += 1;
    Ok(())
}

fn bin_i64(stack: &mut Vec<WasmVal>, pc: &mut usize, f: fn(i64, i64) -> i64) -> SpydResult<()> {
    let b = match stack.pop() {
        Some(WasmVal::I64(v)) => v,
        _ => return Err(wasm_err("expected i64 operand")),
    };
    let a = match stack.pop() {
        Some(WasmVal::I64(v)) => v,
        _ => return Err(wasm_err("expected i64 operand")),
    };
    stack.push(WasmVal::I64(f(a, b)));
    *pc += 1;
    Ok(())
}

fn cmp_i64(stack: &mut Vec<WasmVal>, pc: &mut usize, f: fn(i64, i64) -> bool) -> SpydResult<()> {
    let b = match stack.pop() {
        Some(WasmVal::I64(v)) => v,
        _ => return Err(wasm_err("expected i64 operand")),
    };
    let a = match stack.pop() {
        Some(WasmVal::I64(v)) => v,
        _ => return Err(wasm_err("expected i64 operand")),
    };
    stack.push(WasmVal::I32(i32::from(f(a, b))));
    *pc += 1;
    Ok(())
}

fn un_f32(stack: &mut Vec<WasmVal>, pc: &mut usize, f: fn(f32) -> f32) -> SpydResult<()> {
    let a = match stack.pop() {
        Some(WasmVal::F32(v)) => v,
        _ => return Err(wasm_err("expected f32 operand")),
    };
    stack.push(WasmVal::F32(f(a)));
    *pc += 1;
    Ok(())
}

fn bin_f32(stack: &mut Vec<WasmVal>, pc: &mut usize, f: fn(f32, f32) -> f32) -> SpydResult<()> {
    let b = match stack.pop() {
        Some(WasmVal::F32(v)) => v,
        _ => return Err(wasm_err("expected f32 operand")),
    };
    let a = match stack.pop() {
        Some(WasmVal::F32(v)) => v,
        _ => return Err(wasm_err("expected f32 operand")),
    };
    stack.push(WasmVal::F32(f(a, b)));
    *pc += 1;
    Ok(())
}

fn cmp_f32(stack: &mut Vec<WasmVal>, pc: &mut usize, f: fn(f32, f32) -> bool) -> SpydResult<()> {
    let b = match stack.pop() {
        Some(WasmVal::F32(v)) => v,
        _ => return Err(wasm_err("expected f32 operand")),
    };
    let a = match stack.pop() {
        Some(WasmVal::F32(v)) => v,
        _ => return Err(wasm_err("expected f32 operand")),
    };
    stack.push(WasmVal::I32(i32::from(f(a, b))));
    *pc += 1;
    Ok(())
}

fn un_f64(stack: &mut Vec<WasmVal>, pc: &mut usize, f: fn(f64) -> f64) -> SpydResult<()> {
    let a = match stack.pop() {
        Some(WasmVal::F64(v)) => v,
        _ => return Err(wasm_err("expected f64 operand")),
    };
    stack.push(WasmVal::F64(f(a)));
    *pc += 1;
    Ok(())
}

fn bin_f64(stack: &mut Vec<WasmVal>, pc: &mut usize, f: fn(f64, f64) -> f64) -> SpydResult<()> {
    let b = match stack.pop() {
        Some(WasmVal::F64(v)) => v,
        _ => return Err(wasm_err("expected f64 operand")),
    };
    let a = match stack.pop() {
        Some(WasmVal::F64(v)) => v,
        _ => return Err(wasm_err("expected f64 operand")),
    };
    stack.push(WasmVal::F64(f(a, b)));
    *pc += 1;
    Ok(())
}

fn cmp_f64(stack: &mut Vec<WasmVal>, pc: &mut usize, f: fn(f64, f64) -> bool) -> SpydResult<()> {
    let b = match stack.pop() {
        Some(WasmVal::F64(v)) => v,
        _ => return Err(wasm_err("expected f64 operand")),
    };
    let a = match stack.pop() {
        Some(WasmVal::F64(v)) => v,
        _ => return Err(wasm_err("expected f64 operand")),
    };
    stack.push(WasmVal::I32(i32::from(f(a, b))));
    *pc += 1;
    Ok(())
}
