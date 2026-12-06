//! HPACK, header compression for HTTP/2 (RFC 7541).
//!
//! [`Decoder`] reads the header blocks a peer sends; [`Encoder`] writes ours.
//! Each keeps its own dynamic table, as the two directions of a connection
//! do.

mod huffman;
mod table;

use table::{entry_size, find_static, Dynamic, STATIC};

/// One decoded header field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    /// The name, as sent (HTTP/2 requires lowercase; the caller checks).
    pub name: Vec<u8>,
    /// The value.
    pub value: Vec<u8>,
}

/// Why a header block could not be decoded. Every one is a connection error
/// of type `COMPRESSION_ERROR` (RFC 9113 §4.3), except [`TooLarge`], which
/// the caller may answer per stream.
///
/// [`TooLarge`]: DecodeError::TooLarge
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    /// The block ended inside a field.
    Truncated,
    /// An integer longer than any table, string or size could need.
    IntegerOverflow,
    /// An index past the end of the static and dynamic tables (or 0).
    BadIndex,
    /// A string that is not valid Huffman code.
    BadHuffman,
    /// A dynamic table size update larger than we allow, or not at the start
    /// of the block.
    BadSizeUpdate,
    /// The decoded header list would exceed the limit given to `decode`.
    TooLarge,
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Truncated => "header block ends inside a field",
            Self::IntegerOverflow => "integer too large",
            Self::BadIndex => "header index out of range",
            Self::BadHuffman => "invalid Huffman string",
            Self::BadSizeUpdate => "invalid dynamic table size update",
            Self::TooLarge => "header list too large",
        })
    }
}

impl std::error::Error for DecodeError {}

/// The largest integer a decoder takes: more than any size or index here can
/// be (a 2^28 table, string or index is already absurd).
const MAX_INT: usize = 1 << 28;

/// Decode an integer with an `n`-bit prefix (§5.1) from `buf[*at..]`.
fn decode_int(buf: &[u8], at: &mut usize, n: u32) -> Result<usize, DecodeError> {
    let mask = (1usize << n) - 1;
    let first = *buf.get(*at).ok_or(DecodeError::Truncated)?;
    *at += 1;
    let mut value = usize::from(first) & mask;
    if value < mask {
        return Ok(value);
    }
    let mut shift = 0;
    loop {
        let byte = *buf.get(*at).ok_or(DecodeError::Truncated)?;
        *at += 1;
        // Zero continuation bytes leave the value small while the shift
        // grows: bound the shift too, or it overflows past the word.
        if shift > 28 {
            return Err(DecodeError::IntegerOverflow);
        }
        value += usize::from(byte & 0x7f) << shift;
        if value > MAX_INT {
            return Err(DecodeError::IntegerOverflow);
        }
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
    }
}

/// Encode `value` with an `n`-bit prefix, the prefix's other bits `flags`.
fn encode_int(value: usize, n: u32, flags: u8, out: &mut Vec<u8>) {
    let mask = (1usize << n) - 1;
    if value < mask {
        out.push(flags | value as u8);
        return;
    }
    out.push(flags | mask as u8);
    let mut rest = value - mask;
    while rest >= 0x80 {
        out.push((rest & 0x7f) as u8 | 0x80);
        rest >>= 7;
    }
    out.push(rest as u8);
}

/// Decodes the header blocks one peer sends on a connection.
#[derive(Debug)]
pub struct Decoder {
    table: Dynamic,
    /// The table size we advertised (`SETTINGS_HEADER_TABLE_SIZE`): the
    /// largest a size update may ask for.
    allowed: usize,
}

impl Decoder {
    /// A decoder whose dynamic table may grow to `max_table_size` bytes — the
    /// `SETTINGS_HEADER_TABLE_SIZE` this side advertises (4096 by default).
    pub fn new(max_table_size: usize) -> Self {
        Self { table: Dynamic::new(max_table_size), allowed: max_table_size }
    }

    /// Decode one complete header block, handing each field to `emit`.
    ///
    /// `max_list_size` bounds the decoded list as RFC 9113 §6.5.2 counts it
    /// (each field's name and value plus 32), checked as fields are decoded,
    /// so a small block cannot make us build a large list. When it is exceeded
    /// the block is still decoded to the end — the table must stay in step
    /// with the peer's — but nothing more is emitted, and the result is
    /// [`DecodeError::TooLarge`].
    pub fn decode(&mut self, block: &[u8], max_list_size: usize, mut emit: impl FnMut(Field)) -> Result<(), DecodeError> {
        let mut at = 0;
        let mut list_size = 0usize;
        let mut too_large = false;
        let mut fields_seen = false;
        while at < block.len() {
            let first = block[at];
            if first & 0x80 != 0 {
                // Indexed field (§6.1).
                let index = decode_int(block, &mut at, 7)?;
                let (name, value) = self.lookup(index)?;
                fields_seen = true;
                list_size = list_size.saturating_add(entry_size(name, value));
                if list_size > max_list_size {
                    too_large = true;
                }
                if !too_large {
                    emit(Field { name: name.to_vec(), value: value.to_vec() });
                }
            } else if first & 0xe0 == 0x20 {
                // Dynamic table size update (§6.3): only before the first field.
                if fields_seen {
                    return Err(DecodeError::BadSizeUpdate);
                }
                let size = decode_int(block, &mut at, 5)?;
                if size > self.allowed {
                    return Err(DecodeError::BadSizeUpdate);
                }
                self.table.set_max_size(size);
            } else {
                // A literal: with incremental indexing (01), without (0000)
                // or never indexed (0001) (§6.2).
                let (prefix, index_it) = if first & 0xc0 == 0x40 { (6, true) } else { (4, false) };
                let index = decode_int(block, &mut at, prefix)?;
                // Bounded by what is left of the list, so a long string
                // costs no more than the limit allows.
                let budget = max_list_size.saturating_sub(list_size);
                let name = if index == 0 {
                    read_string(block, &mut at, budget)?
                } else {
                    self.lookup(index)?.0.to_vec()
                };
                let value = read_string(block, &mut at, budget)?;
                fields_seen = true;
                list_size = list_size.saturating_add(entry_size(&name, &value));
                if list_size > max_list_size {
                    too_large = true;
                }
                if index_it {
                    if too_large {
                        self.table.insert(name, value);
                    } else {
                        self.table.insert(name.clone(), value.clone());
                        emit(Field { name, value });
                    }
                } else if !too_large {
                    emit(Field { name, value });
                }
            }
        }
        if too_large {
            return Err(DecodeError::TooLarge);
        }
        Ok(())
    }

    /// The entry at HPACK index `index`: 1–61 static, then dynamic.
    fn lookup(&self, index: usize) -> Result<(&[u8], &[u8]), DecodeError> {
        match index {
            0 => Err(DecodeError::BadIndex),
            1..=61 => {
                let (n, v) = STATIC[index - 1];
                Ok((n.as_bytes(), v.as_bytes()))
            }
            _ => self.table.get(index - 62).ok_or(DecodeError::BadIndex),
        }
    }
}

/// Read a string literal (§5.2). Its size is bounded by the block it is in
/// (at most 8/5 of it, Huffman-coded); `budget`, what is left of the header
/// list, only caps what is reserved up front.
fn read_string(block: &[u8], at: &mut usize, budget: usize) -> Result<Vec<u8>, DecodeError> {
    let huffman = block.get(*at).ok_or(DecodeError::Truncated)? & 0x80 != 0;
    let len = decode_int(block, at, 7)?;
    let end = at.checked_add(len).filter(|&e| e <= block.len()).ok_or(DecodeError::Truncated)?;
    let raw = &block[*at..end];
    *at = end;
    if !huffman {
        return Ok(raw.to_vec());
    }
    // Huffman decoding at most doubles the length (5-bit codes from 8-bit
    // bytes: 8/5), so a budget check before decoding bounds the work too.
    let mut out = Vec::with_capacity((raw.len() * 8 / 5).min(budget.saturating_add(1)));
    huffman::decode(raw, &mut out).map_err(|_| DecodeError::BadHuffman)?;
    Ok(out)
}

/// Encodes the header blocks this side sends on a connection.
#[derive(Debug)]
pub struct Encoder {
    table: Dynamic,
    /// A size change the peer asked for, to announce at the start of the
    /// next block: the smallest seen and the latest (§4.2).
    pending: Option<(usize, usize)>,
}

/// Names whose values must never go in a table (RFC 7541 §7.1.3): a
/// compression oracle could guess them byte by byte.
const SENSITIVE: [&[u8]; 4] = [b"authorization", b"cookie", b"set-cookie", b"proxy-authorization"];

/// The most dynamic table the encoder uses, whatever the peer allows: the
/// gain beyond this is small and the memory is per connection.
const ENCODER_TABLE: usize = 4096;

impl Default for Encoder {
    fn default() -> Self {
        Self::new()
    }
}

impl Encoder {
    /// An encoder with the default table size (4096, RFC 9113 §6.5.2).
    pub fn new() -> Self {
        Self { table: Dynamic::new(ENCODER_TABLE), pending: None }
    }

    /// The peer's `SETTINGS_HEADER_TABLE_SIZE` changed.
    pub fn set_max_table_size(&mut self, size: usize) {
        let size = size.min(ENCODER_TABLE);
        if size == self.table.max_size() && self.pending.is_none() {
            return;
        }
        let low = self.pending.map_or(size, |(low, _)| low.min(size));
        self.pending = Some((low, size));
        self.table.set_max_size(size);
    }

    /// Append the block for `fields` to `out`.
    pub fn encode<'a>(&mut self, fields: impl IntoIterator<Item = (&'a [u8], &'a [u8])>, out: &mut Vec<u8>) {
        if let Some((low, last)) = self.pending.take() {
            if low < last {
                encode_int(low, 5, 0x20, out);
            }
            encode_int(last, 5, 0x20, out);
        }
        for (name, value) in fields {
            self.field(name, value, out);
        }
    }

    fn field(&mut self, name: &[u8], value: &[u8], out: &mut Vec<u8>) {
        let sensitive = SENSITIVE.contains(&name);
        let in_static = find_static(name, value);
        if let Some((i, true)) = in_static {
            if !sensitive || value.is_empty() {
                return encode_int(i, 7, 0x80, out);
            }
        }
        let in_dynamic = if sensitive { None } else { self.table.find(name, value) };
        if let Some((i, true)) = in_dynamic {
            return encode_int(i + 62, 7, 0x80, out);
        }
        let name_index = in_static.map(|(i, _)| i).or(in_dynamic.map(|(i, _)| i + 62));
        if sensitive {
            // Never indexed: neither table, nor any proxy after us (§6.2.3).
            match name_index {
                Some(i) => encode_int(i, 4, 0x10, out),
                None => {
                    out.push(0x10);
                    write_string(name, out);
                }
            }
            return write_string(value, out);
        }
        match name_index {
            Some(i) => encode_int(i, 6, 0x40, out),
            None => {
                out.push(0x40);
                write_string(name, out);
            }
        }
        write_string(value, out);
        self.table.insert(name.to_vec(), value.to_vec());
    }
}

/// A string literal, Huffman-coded when that is shorter.
fn write_string(s: &[u8], out: &mut Vec<u8>) {
    let coded = huffman::encoded_len(s);
    if coded < s.len() {
        encode_int(coded, 7, 0x80, out);
        huffman::encode(s, out);
    } else {
        encode_int(s.len(), 7, 0, out);
        out.extend_from_slice(s);
    }
}

#[cfg(test)]
mod tests;
