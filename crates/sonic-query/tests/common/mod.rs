//! Fixtures the connector tests share.
//!
//! The Parquet writer is here rather than in one test file because a lake test
//! over a local directory and one over a bucket must read the *same* bytes: two
//! copies of the writer could agree with a reader that is wrong in the same way
//! on both sides.

#![allow(dead_code)]

/// A Parquet body holding an `id` int64 column and a `name` text column.
///
/// Written here rather than shipped, so the reader is checked against the
/// format's own rules: an encoder and a decoder that agreed on the same
/// mistake would still have to answer the values written below.
pub fn parquet_fixture(ids: &[i64], names: &[&str]) -> Vec<u8> {
    let mut id_payload = Vec::new();
    for id in ids {
        id_payload.extend_from_slice(&id.to_le_bytes());
    }
    let mut name_payload = Vec::new();
    for name in names {
        name_payload.extend_from_slice(&(name.len() as u32).to_le_bytes());
        name_payload.extend_from_slice(name.as_bytes());
    }
    let rows = ids.len() as u32;
    let mut chunk_id = page_header(rows, id_payload.len() as u32);
    chunk_id.extend_from_slice(&id_payload);
    let mut chunk_name = page_header(rows, name_payload.len() as u32);
    chunk_name.extend_from_slice(&name_payload);
    let id_offset = 4u64;
    let name_offset = id_offset + chunk_id.len() as u64;
    let footer = parquet_footer(
        rows,
        id_offset,
        chunk_id.len(),
        name_offset,
        chunk_name.len(),
    );
    let mut body = Vec::new();
    body.extend_from_slice(b"PAR1");
    body.extend_from_slice(&chunk_id);
    body.extend_from_slice(&chunk_name);
    body.extend_from_slice(&footer);
    body.extend_from_slice(&(footer.len() as u32).to_le_bytes());
    body.extend_from_slice(b"PAR1");
    body
}

fn page_header(values: u32, len: u32) -> Vec<u8> {
    let mut w = Compact::new();
    w.i32(1, 0);
    w.i32(2, len as i32);
    w.i32(3, len as i32);
    let outer = w.push(5);
    w.i32(1, values as i32);
    w.i32(2, 0);
    w.pop(outer);
    w.out.push(0);
    w.out
}

fn parquet_footer(
    rows: u32,
    id_off: u64,
    id_len: usize,
    name_off: u64,
    name_len: usize,
) -> Vec<u8> {
    let mut w = Compact::new();
    w.i32(1, 1);
    w.list(2, 3, 0xC);
    w.last = 0;
    w.binary(1, b"schema");
    w.i32(4, 2);
    w.pop(2);
    w.last = 0;
    w.binary(1, b"id");
    w.i32(3, 2);
    w.i32(4, 0);
    w.i32(5, 0);
    w.pop(2);
    w.last = 0;
    w.binary(1, b"name");
    w.i32(3, 4);
    w.i32(4, 0);
    w.i32(5, 0);
    w.pop(2);
    w.i64(3, i64::from(rows));
    w.list(4, 1, 0xC);
    w.last = 0;
    w.i64(1, (id_len + name_len) as i64);
    w.i64(2, i64::from(rows));
    w.list(3, 2, 0xC);
    w.last = 0;
    w.i64(2, id_off as i64);
    let outer = w.push(3);
    w.i32(1, 2);
    w.list(3, 1, 8);
    w.varint(2);
    w.out.extend_from_slice(b"id");
    w.i32(4, 0);
    w.i64(5, i64::from(rows));
    w.i64(7, id_len as i64);
    w.i64(9, id_off as i64);
    w.pop(outer);
    w.pop(0);
    w.last = 0;
    w.i64(2, name_off as i64);
    let outer = w.push(3);
    w.i32(1, 4);
    w.list(3, 1, 8);
    w.varint(4);
    w.out.extend_from_slice(b"name");
    w.i32(4, 0);
    w.i64(5, i64::from(rows));
    w.i64(7, name_len as i64);
    w.i64(9, name_off as i64);
    w.pop(outer);
    w.pop(0);
    w.pop(0);
    w.pop(0);
    w.out
}

/// A thrift compact writer that tracks the previous field id, so a delta can
/// never be written wrongly.
struct Compact {
    out: Vec<u8>,
    last: i16,
}

impl Compact {
    fn new() -> Compact {
        Compact {
            out: Vec::new(),
            last: 0,
        }
    }

    fn header(&mut self, field: i16, kind: u8) {
        let delta = field - self.last;
        self.last = field;
        if (1..=15).contains(&delta) {
            self.out.push(((delta as u8) << 4) | kind);
        } else {
            self.out.push(kind);
            self.varint_zigzag(i64::from(field));
        }
    }

    fn varint(&mut self, value: u64) {
        let mut raw = value;
        loop {
            let mut byte = (raw & 0x7f) as u8;
            raw >>= 7;
            if raw != 0 {
                byte |= 0x80;
            }
            self.out.push(byte);
            if raw == 0 {
                return;
            }
        }
    }

    fn varint_zigzag(&mut self, value: i64) {
        let mut raw = ((value << 1) ^ (value >> 63)) as u64;
        loop {
            let mut byte = (raw & 0x7f) as u8;
            raw >>= 7;
            if raw != 0 {
                byte |= 0x80;
            }
            self.out.push(byte);
            if raw == 0 {
                return;
            }
        }
    }

    fn i32(&mut self, field: i16, value: i32) {
        self.header(field, 5);
        self.varint_zigzag(i64::from(value));
    }

    fn i64(&mut self, field: i16, value: i64) {
        self.header(field, 6);
        self.varint_zigzag(value);
    }

    fn binary(&mut self, field: i16, value: &[u8]) {
        self.header(field, 8);
        self.varint(value.len() as u64);
        self.out.extend_from_slice(value);
    }

    fn list(&mut self, field: i16, count: usize, kind: u8) {
        self.header(field, 9);
        if count < 15 {
            self.out.push(((count as u8) << 4) | kind);
        } else {
            self.out.push(0xf0 | kind);
            self.varint(count as u64);
        }
    }

    fn push(&mut self, field: i16) -> i16 {
        self.header(field, 12);
        std::mem::replace(&mut self.last, 0)
    }

    fn pop(&mut self, outer: i16) {
        self.out.push(0);
        self.last = outer;
    }
}

