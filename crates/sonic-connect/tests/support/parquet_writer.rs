//! A Parquet writer, for testing the reader against the format itself.
//!
//! The reader is checked against files this writer emits, so a change to the
//! reader that only agrees with itself fails. It writes the plain encoding with
//! uncompressed pages, which is the smallest shape the format allows.

/// Build a Parquet file holding an `id` int64 column and a `name` text column.
pub fn write_parquet(ids: &[i64], names: &[&str]) -> Vec<u8> {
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
    let id_header = page_header(rows, id_payload.len() as u32);
    let name_header = page_header(rows, name_payload.len() as u32);
    let mut chunk_id = Vec::new();
    chunk_id.extend_from_slice(&id_header);
    chunk_id.extend_from_slice(&id_payload);
    let mut chunk_name = Vec::new();
    chunk_name.extend_from_slice(&name_header);
    chunk_name.extend_from_slice(&name_payload);
    let id_offset = 4u64;
    let name_offset = id_offset + chunk_id.len() as u64;
    let footer = footer_bytes(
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

/// A data-page v1 header for `values` PLAIN values of `len` bytes.
fn page_header(values: u32, len: u32) -> Vec<u8> {
    let mut w = Compact::new();
    w.i32(1, 0); // DATA_PAGE
    w.i32(2, len as i32);
    w.i32(3, len as i32);
    let outer = w.push(5);
    w.i32(1, values as i32);
    w.i32(2, 0); // PLAIN
    w.pop(outer);
    w.out.push(0); // end PageHeader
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

    fn begin(&mut self, field: i16) {
        self.header(field, 12);
    }

    /// Enter a nested struct, whose field numbering restarts.
    fn push(&mut self, field: i16) -> i16 {
        self.begin(field);
        std::mem::replace(&mut self.last, 0)
    }

    /// Leave a struct, restoring the container's position and closing it.
    fn pop(&mut self, outer: i16) {
        self.out.push(0);
        self.last = outer;
    }
}

fn footer_bytes(rows: u32, id_off: u64, id_len: usize, name_off: u64, name_len: usize) -> Vec<u8> {
    let mut w = Compact::new();
    w.i32(1, 1); // version
    w.list(2, 3, 0xC); // schema: root, id, name
    // root
    w.last = 0;
    w.binary(1, b"schema");
    w.i32(4, 2); // num_children
    w.pop(2);
    // id leaf
    w.last = 0;
    w.binary(1, b"id");
    w.i32(3, 2); // INT64
    w.i32(4, 0); // no children
    w.i32(5, 0); // REQUIRED
    w.pop(2);
    // name leaf
    w.last = 0;
    w.binary(1, b"name");
    w.i32(3, 4); // BYTE_ARRAY
    w.i32(4, 0);
    w.i32(5, 0);
    w.pop(2);
    w.i64(3, i64::from(rows));
    w.list(4, 1, 0xC); // one row group
    w.last = 0;
    w.i64(1, (id_len + name_len) as i64); // total_byte_size
    w.i64(2, i64::from(rows));
    w.list(3, 2, 0xC); // two column chunks
    // chunk 1
    w.last = 0;
    w.i64(2, id_off as i64);
    let outer = w.push(3);
    w.i32(1, 2); // INT64
    w.list(3, 1, 8); // path_in_schema: one binary
    w.varint(2);
    w.out.extend_from_slice(b"id");
    w.i32(4, 0); // codec UNCOMPRESSED
    w.i64(5, i64::from(rows));
    w.i64(7, id_len as i64);
    w.i64(9, id_off as i64);
    w.pop(outer);
    w.pop(0);
    // chunk 2
    w.last = 0;
    w.i64(2, name_off as i64);
    let outer = w.push(3);
    w.i32(1, 4); // BYTE_ARRAY
    w.list(3, 1, 8);
    w.varint(4);
    w.out.extend_from_slice(b"name");
    w.i32(4, 0);
    w.i64(5, i64::from(rows));
    w.i64(7, name_len as i64);
    w.i64(9, name_off as i64);
    w.pop(outer);
    w.pop(0);
    w.pop(0); // end row group
    w.pop(0); // end FileMetaData is a zero byte at top level
    w.out
}
