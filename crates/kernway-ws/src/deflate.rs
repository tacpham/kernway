//! `permessage-deflate` (RFC 7692): message compression negotiated in the
//! handshake. A compressed message has RSV1 set on its first frame and carries
//! raw DEFLATE data whose trailing `00 00 ff ff` (the end of a sync flush) is
//! left off the wire.
//!
//! Each direction keeps its LZ77 window across messages ("context takeover")
//! unless `*_no_context_takeover` was agreed: the compressor and decompressor
//! then reset after every message.

use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};

use crate::frame::close_code;

/// Server settings for `permessage-deflate` ([`WsConfig::deflate`](crate::WsConfig)).
///
/// With it set, a client offering the extension (browsers always do) gets it,
/// and messages sent with `send_text` / `send_binary` of at least `min_size`
/// bytes go out compressed. [`PreparedMessage`](crate::PreparedMessage)s stay
/// uncompressed — encoded once for many connections, they cannot use each
/// connection's own compressor (RFC 7692 lets every message choose).
#[derive(Debug, Clone)]
pub struct DeflateConfig {
    /// Compression level, 0 (none) to 9 (best).
    pub level: u32,
    /// Messages shorter than this are sent uncompressed.
    pub min_size: usize,
    /// Reset our compressor after every message even if the client did not
    /// ask (`server_no_context_takeover`): no window kept per idle connection,
    /// a worse ratio for similar messages.
    pub server_no_context_takeover: bool,
    /// Ask the client to reset its compressor after every message
    /// (`client_no_context_takeover`), so ours resets too.
    pub client_no_context_takeover: bool,
}

impl Default for DeflateConfig {
    fn default() -> Self {
        Self {
            level: 6,
            min_size: 64,
            server_no_context_takeover: false,
            client_no_context_takeover: false,
        }
    }
}

/// The agreed parameters and the `Sec-WebSocket-Extensions` response value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Agreed {
    pub server_no_context_takeover: bool,
    pub client_no_context_takeover: bool,
    /// The LZ77 window the client allows our compressor, 8–15 bits.
    pub server_window_bits: u8,
    pub response: String,
}

/// Accept the first `permessage-deflate` offer in `header` we can honour
/// (RFC 7692 §5, §7.1). An offer with an unknown, repeated or malformed
/// parameter is declined.
///
/// Our compressor's window is 32 KiB (15 bits). A client asking for a smaller
/// one (`server_max_window_bits` below 15, which browsers never do) is granted
/// it, and its messages are then sent as stored blocks — deflate level 0, no
/// back-reference at all, hence within any window — rather than declined.
pub(crate) fn negotiate(header: Option<&str>, config: &DeflateConfig) -> Option<Agreed> {
    header?.split(',').find_map(|offer| accept(offer, config))
}

fn accept(offer: &str, config: &DeflateConfig) -> Option<Agreed> {
    let mut parts = offer.split(';').map(str::trim);
    if !parts.next()?.eq_ignore_ascii_case("permessage-deflate") {
        return None;
    }
    let (mut server_nct, mut client_nct, mut server_bits, mut client_bits) = (false, false, None, None);
    for param in parts {
        let (name, value) = match param.split_once('=') {
            Some((n, v)) => (n.trim(), Some(unquote(v.trim())?)),
            None => (param, None),
        };
        match name.to_ascii_lowercase().as_str() {
            "server_no_context_takeover" if !server_nct && value.is_none() => server_nct = true,
            "client_no_context_takeover" if !client_nct && value.is_none() => client_nct = true,
            "server_max_window_bits" if server_bits.is_none() => server_bits = Some(window_bits(value?)?),
            // A value is optional: without one the client only says it supports the parameter.
            "client_max_window_bits" if client_bits.is_none() => {
                client_bits = Some(match value {
                    Some(v) => Some(window_bits(v)?),
                    None => None,
                })
            }
            _ => return None,
        }
    }
    let server_no_context_takeover = server_nct || config.server_no_context_takeover;
    let client_no_context_takeover = client_nct || config.client_no_context_takeover;
    let mut response = String::from("permessage-deflate");
    if server_no_context_takeover {
        response.push_str("; server_no_context_takeover");
    }
    if client_no_context_takeover {
        response.push_str("; client_no_context_takeover");
    }
    if let Some(bits) = server_bits {
        response.push_str(&format!("; server_max_window_bits={bits}"));
    }
    // client_max_window_bits is not answered: we inflate with a 32 KiB window,
    // which reads a stream made with any smaller one.
    Some(Agreed {
        server_no_context_takeover,
        client_no_context_takeover,
        server_window_bits: server_bits.unwrap_or(15),
        response,
    })
}

/// A parameter value: a token, or a quoted string (RFC 6455 §9.1).
fn unquote(v: &str) -> Option<&str> {
    match v.strip_prefix('"') {
        Some(rest) => rest.strip_suffix('"'),
        None => Some(v),
    }
}

/// `8`–`15`, digits only, no leading zero (RFC 7692 §7.1.2).
fn window_bits(v: &str) -> Option<u8> {
    if v.is_empty() || v.len() > 2 || v.starts_with('0') || !v.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: u8 = v.parse().ok()?;
    (8..=15).contains(&n).then_some(n)
}

/// The end of a sync flush, removed on send and put back on receive (§7.2.1–2).
const TAIL: [u8; 4] = [0x00, 0x00, 0xff, 0xff];

/// Our side: compresses outgoing messages.
pub(crate) struct Deflater {
    c: Compress,
    reset: bool,
    pub min_size: usize,
}

impl Deflater {
    pub fn new(config: &DeflateConfig, agreed: &Agreed) -> Self {
        // A window below ours: stored blocks only (see `negotiate`).
        let level = if agreed.server_window_bits < 15 { 0 } else { config.level.min(9) };
        Self {
            c: Compress::new(Compression::new(level), false),
            reset: agreed.server_no_context_takeover,
            min_size: config.min_size,
        }
    }

    /// The compressed form of one message, as it goes on the wire.
    pub fn compress(&mut self, data: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(data.len() / 2 + 64);
        let start = self.c.total_in();
        loop {
            if out.capacity() - out.len() < 64 {
                out.reserve(out.capacity().max(64));
            }
            let used = (self.c.total_in() - start) as usize;
            let before = out.len();
            // Compressing into memory cannot fail (flate2 errors only on misuse).
            let _ = self.c.compress_vec(&data[used..], &mut out, FlushCompress::Sync);
            let used = (self.c.total_in() - start) as usize;
            // Room left over does not mean the flush is out: miniz can return
            // with output still held back. A finished sync flush ends with the
            // empty stored block `00 00 ff ff`.
            if used == data.len() && out.len() < out.capacity() && (out.ends_with(&TAIL) || out.len() == before) {
                break;
            }
        }
        if out.ends_with(&TAIL) {
            out.truncate(out.len() - TAIL.len());
        }
        if self.reset {
            self.c.reset();
        }
        out
    }
}

/// The client's side: decompresses incoming messages.
pub(crate) struct Inflater {
    d: Decompress,
    reset: bool,
}

impl Inflater {
    pub fn new(agreed: &Agreed) -> Self {
        Self {
            d: Decompress::new(false),
            reset: agreed.client_no_context_takeover,
        }
    }

    /// Decompress one message (its frames' payloads joined), at most `max`
    /// bytes: more is `Err(1009)`, corrupt data `Err(1007)`.
    pub fn decompress(&mut self, data: &[u8], max: usize) -> Result<Vec<u8>, u16> {
        let mut out = Vec::with_capacity(data.len().saturating_mul(4).clamp(64, max.saturating_add(1)));
        let mut ended = false;
        for part in [data, &TAIL[..]] {
            if ended {
                break;
            }
            let mut used = 0;
            loop {
                if out.len() == out.capacity() {
                    if out.len() > max {
                        return Err(close_code::TOO_BIG);
                    }
                    // Grow, but never past one byte over the limit.
                    let room = out.capacity().max(64).min(max + 1 - out.len());
                    out.reserve_exact(room);
                }
                let (in0, out0) = (self.d.total_in(), out.len());
                let status = self
                    .d
                    .decompress_vec(&part[used..], &mut out, FlushDecompress::Sync)
                    .map_err(|_| close_code::INVALID_DATA)?;
                used += (self.d.total_in() - in0) as usize;
                if out.len() > max {
                    return Err(close_code::TOO_BIG);
                }
                if status == Status::StreamEnd {
                    // A final block: the stream is over; the next message starts anew.
                    ended = true;
                    break;
                }
                let produced = out.len() > out0;
                // All input in is not the end: the inflater may still hold
                // output it had no room for, or held back. Done once a call
                // with nothing left to read yields nothing more.
                if used == part.len() && !produced {
                    break;
                }
                if self.d.total_in() == in0 && !produced && out.len() < out.capacity() {
                    return Err(close_code::INVALID_DATA); // no progress: corrupt
                }
            }
        }
        if self.reset || ended {
            self.d.reset(false);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn agree(h: &str) -> Option<String> {
        negotiate(Some(h), &DeflateConfig::default()).map(|a| a.response)
    }

    #[test]
    fn negotiation_follows_rfc_7692() {
        assert_eq!(agree("permessage-deflate").as_deref(), Some("permessage-deflate"));
        assert_eq!(
            agree("permessage-deflate; client_max_window_bits").as_deref(),
            Some("permessage-deflate")
        );
        assert_eq!(
            agree("permessage-deflate; server_no_context_takeover; client_no_context_takeover").as_deref(),
            Some("permessage-deflate; server_no_context_takeover; client_no_context_takeover")
        );
        assert_eq!(
            agree("permessage-deflate; server_max_window_bits=15").as_deref(),
            Some("permessage-deflate; server_max_window_bits=15")
        );
        assert_eq!(
            agree("permessage-deflate; server_max_window_bits=\"15\"").as_deref(),
            Some("permessage-deflate; server_max_window_bits=15")
        );
        // A smaller server window than ours is granted (sent as stored blocks).
        assert_eq!(
            agree("permessage-deflate; server_no_context_takeover; server_max_window_bits=9").as_deref(),
            Some("permessage-deflate; server_no_context_takeover; server_max_window_bits=9")
        );
        // The first acceptable offer wins.
        assert_eq!(
            agree("permessage-deflate; foo, permessage-deflate; server_no_context_takeover").as_deref(),
            Some("permessage-deflate; server_no_context_takeover")
        );
        for bad in [
            "permessage-deflate; server_max_window_bits",
            "permessage-deflate; server_max_window_bits=016",
            "permessage-deflate; client_max_window_bits=7",
            "permessage-deflate; client_max_window_bits=16",
            "permessage-deflate; server_no_context_takeover=1",
            "permessage-deflate; server_no_context_takeover; server_no_context_takeover",
            "permessage-deflate; foo",
            "x-webkit-deflate-frame",
        ] {
            assert_eq!(agree(bad), None, "{bad}");
        }
        assert_eq!(negotiate(None, &DeflateConfig::default()), None);
        let ours = DeflateConfig {
            server_no_context_takeover: true,
            ..DeflateConfig::default()
        };
        assert_eq!(
            negotiate(Some("permessage-deflate"), &ours).map(|a| a.response).as_deref(),
            Some("permessage-deflate; server_no_context_takeover")
        );
    }

    fn pair(server_nct: bool, client_nct: bool) -> (Deflater, Inflater) {
        let agreed = Agreed {
            server_no_context_takeover: server_nct,
            client_no_context_takeover: client_nct,
            server_window_bits: 15,
            response: String::new(),
        };
        (Deflater::new(&DeflateConfig::default(), &agreed), Inflater::new(&agreed))
    }

    #[test]
    fn messages_survive_a_round_trip_with_and_without_context_takeover() {
        let msgs: Vec<Vec<u8>> = vec![
            b"Hello".to_vec(),
            b"Hello".to_vec(),
            Vec::new(),
            "κόσμε ".repeat(5000).into_bytes(),
            (0..200_000u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8).collect(),
        ];
        for (snct, cnct) in [(false, false), (true, false), (false, true), (true, true)] {
            let (mut d, _) = pair(snct, cnct);
            // The inflater reading our own output stands in for the client's.
            let mut i = Inflater::new(&Agreed {
                server_no_context_takeover: snct,
                client_no_context_takeover: snct,
                server_window_bits: 15,
                response: String::new(),
            });
            for m in &msgs {
                let wire = d.compress(m);
                assert!(!wire.ends_with(&TAIL));
                assert_eq!(&i.decompress(&wire, 1 << 20).unwrap(), m);
            }
        }
        // With context takeover a repeated message refers back to the first.
        let (mut d, _) = pair(false, false);
        let first = d.compress(&"abcdefgh".repeat(20).into_bytes()).len();
        let again = d.compress(&"abcdefgh".repeat(20).into_bytes()).len();
        assert!(again < first, "{again} < {first}");
    }

    /// A photo-like 512x512 picture: smooth gradients with `noise` low bits.
    fn picture(noise: u32) -> Vec<u8> {
        let mut x: u32 = 1;
        (0..512 * 512)
            .map(|i| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                let (r, c) = (i / 512, i % 512);
                ((r * 3 + c * 5) / 8 % 256) as u8 ^ (x & noise) as u8
            })
            .collect()
    }

    /// Messages whose compressed form outgrows the first output buffer: miniz
    /// can return with room left and the sync flush not yet out (Autobahn
    /// 12.2.9 echoed 65 352 of 65 536 bytes). Each must arrive whole.
    #[test]
    fn a_flush_split_across_output_buffers_is_finished() {
        for noise in [7, 63] {
            let d = picture(noise);
            let (mut deflater, _) = pair(false, false);
            let mut inflater = Inflater::new(&Agreed {
                server_no_context_takeover: false,
                client_no_context_takeover: false,
                server_window_bits: 15,
                response: String::new(),
            });
            let mut at = 0;
            for n in 0..300 {
                let len = 20_000 + (n * 7919) % 90_000;
                let m: Vec<u8> = (0..len).map(|k| d[(at + k) % d.len()]).collect();
                at = (at + len) % d.len();
                let wire = deflater.compress(&m);
                assert!(inflater.decompress(&wire, 1 << 20).unwrap() == m, "noise {noise}, message {n} ({len} bytes)");
            }
        }
    }

    /// Whether a sent message (sync-flush tail removed) is stored blocks only
    /// (BTYPE 00, RFC 1951 §3.2.4): no back-reference, so within any window.
    fn stored_only(wire: &[u8]) -> bool {
        let mut bit = 0usize; // position in bits
        loop {
            let byte = bit / 8;
            if byte >= wire.len() {
                return true; // the stripped empty block's header bits end the stream
            }
            let header = (u16::from(wire[byte]) | u16::from(*wire.get(byte + 1).unwrap_or(&0)) << 8) >> (bit % 8);
            if (header >> 1) & 0b11 != 0 {
                return false;
            }
            let at = byte + usize::from(bit % 8 + 3 > 8) + 1; // aligned after the 3 header bits
            if at + 4 > wire.len() {
                return true; // the empty final sync block, its LEN/NLEN removed with the tail
            }
            let len = usize::from(u16::from_le_bytes([wire[at], wire[at + 1]]));
            if u16::from_le_bytes([wire[at + 2], wire[at + 3]]) != !(len as u16) {
                return false;
            }
            bit = (at + 4 + len) * 8;
        }
    }

    #[test]
    fn a_smaller_server_window_is_honoured_with_stored_blocks() {
        let agreed = negotiate(Some("permessage-deflate; server_max_window_bits=9"), &DeflateConfig::default()).unwrap();
        assert_eq!(agreed.server_window_bits, 9);
        let mut d = Deflater::new(&DeflateConfig::default(), &agreed);
        let mut i = Inflater::new(&agreed);
        for m in ["abc".repeat(40_000).into_bytes(), b"hello hello hello hello hello".to_vec(), picture(7)] {
            let wire = d.compress(&m);
            assert!(stored_only(&wire), "{} bytes compressed to {}", m.len(), wire.len());
            assert_eq!(i.decompress(&wire, 1 << 20).unwrap(), m);
        }
        // The check itself: a normal compressor's output is not stored-only.
        let (mut normal, _) = pair(false, false);
        assert!(!stored_only(&normal.compress(&"abc".repeat(1000).into_bytes())));
    }

    #[test]
    fn inflation_is_bounded_and_corrupt_data_is_refused() {
        let (mut d, mut i) = pair(false, false);
        let bomb = d.compress(&vec![0u8; 10 << 20]);
        assert!(bomb.len() < 64 * 1024, "{}", bomb.len());
        assert_eq!(i.decompress(&bomb, 1 << 20), Err(close_code::TOO_BIG));
        let (_, mut i) = pair(false, false);
        assert_eq!(i.decompress(&[0xff, 0xff, 0xff], 1 << 20), Err(close_code::INVALID_DATA));
        // Exactly at the limit is fine.
        let (mut d, mut i) = pair(false, false);
        let wire = d.compress(&vec![7u8; 4096]);
        assert_eq!(i.decompress(&wire, 4096).unwrap().len(), 4096);
    }
}

