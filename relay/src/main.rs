//! Temporal Loom Multipath Relay (Prototype)
//!
//! STATUS: Local protocol & reordering prototype ONLY.
//! - Zero external dependencies (pure Rust std) so it compiles cleanly on any Linux VPS.
//! - Demonstrates session registration across multiple client WAN paths, keyed authentication
//!   tags, sequence-numbered framing, deduplication, and in-order packet reordering.
//! - NOT yet tested end-to-end against a remote VPS or WinTUN virtual adapter.
//! - Production deployment MUST wrap this UDP stream in WireGuard / Noise / ChaCha20-Poly1305
//!   and replace the lightweight prototype auth tag with HMAC-SHA256 / AEAD.

use std::collections::{BTreeMap, HashMap};
use std::env;
use std::net::{SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

const MAGIC: &[u8; 4] = b"TLRL";
const PROTO_VERSION: u8 = 1;
const SESSION_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameKind {
    Hello = 1,
    Heartbeat = 2,
    Data = 3,
    Ack = 4,
}

impl FrameKind {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Hello),
            2 => Some(Self::Heartbeat),
            3 => Some(Self::Data),
            4 => Some(Self::Ack),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub kind: FrameKind,
    pub session_id: u64,
    pub seq: u64,
    pub path_id: u16,
    pub payload: Vec<u8>,
}

/// Prototype keyed integrity tag (FNV-1a 64-bit over secret + frame bytes).
/// Replace with real AEAD (ChaCha20-Poly1305 / AES-GCM via WireGuard or Noise) in production.
pub fn compute_tag(secret: &[u8], body: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in secret.iter().chain(body.iter()) {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// Exact non-overlapping header layout (34 bytes):
/// [0..4]   MAGIC "TLRL"
/// [4]      VERSION (1)
/// [5]      KIND (1..=4)
/// [6..14]  SESSION_ID (u64 BE)
/// [14..22] SEQ (u64 BE)
/// [22..24] PATH_ID (u16 BE)
/// [24..26] PAYLOAD_LEN (u16 BE)
/// [26..34] AUTH_TAG (u64 BE)
pub const WIRE_HEADER_LEN: usize = 34;

pub fn encode_frame(frame: &Frame, secret: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(WIRE_HEADER_LEN + frame.payload.len());
    buf.extend_from_slice(MAGIC);
    buf.push(PROTO_VERSION);
    buf.push(frame.kind as u8);
    buf.extend_from_slice(&frame.session_id.to_be_bytes());
    buf.extend_from_slice(&frame.seq.to_be_bytes());
    buf.extend_from_slice(&frame.path_id.to_be_bytes());
    buf.extend_from_slice(&(frame.payload.len() as u16).to_be_bytes());
    let mut signed = Vec::with_capacity(26 + frame.payload.len());
    signed.extend_from_slice(&buf[..26]);
    signed.extend_from_slice(&frame.payload);
    let tag = compute_tag(secret, &signed);
    buf.extend_from_slice(&tag.to_be_bytes());
    buf.extend_from_slice(&frame.payload);
    buf
}

pub fn decode_frame(raw: &[u8], secret: &[u8]) -> Option<Frame> {
    if raw.len() < WIRE_HEADER_LEN || &raw[..4] != MAGIC || raw[4] != PROTO_VERSION {
        return None;
    }
    let kind = FrameKind::from_u8(raw[5])?;
    let session_id = u64::from_be_bytes(raw[6..14].try_into().ok()?);
    let seq = u64::from_be_bytes(raw[14..22].try_into().ok()?);
    let path_id = u16::from_be_bytes(raw[22..24].try_into().ok()?);
    let plen = u16::from_be_bytes(raw[24..26].try_into().ok()?) as usize;
    let recv_tag = u64::from_be_bytes(raw[26..34].try_into().ok()?);
    if raw.len() != WIRE_HEADER_LEN + plen {
        return None;
    }
    let payload = &raw[WIRE_HEADER_LEN..];
    let mut signed = Vec::with_capacity(26 + plen);
    signed.extend_from_slice(&raw[..26]);
    signed.extend_from_slice(payload);
    if compute_tag(secret, &signed) != recv_tag {
        return None;
    }
    Some(Frame {
        kind,
        session_id,
        seq,
        path_id,
        payload: payload.to_vec(),
    })
}

/// Sliding reordering + deduplication buffer for combining packets arriving across
/// multiple WAN paths with different latencies.
#[derive(Debug, Default)]
pub struct ReorderBuffer {
    next_seq: u64,
    pending: BTreeMap<u64, Vec<u8>>,
    max_window: usize,
}

impl ReorderBuffer {
    pub fn new(max_window: usize) -> Self {
        Self {
            next_seq: 0,
            pending: BTreeMap::new(),
            max_window: max_window.max(8),
        }
    }

    pub fn push(&mut self, seq: u64, payload: Vec<u8>) -> Vec<Vec<u8>> {
        if seq < self.next_seq || self.pending.contains_key(&seq) {
            return Vec::new(); // duplicate or stale packet
        }
        self.pending.insert(seq, payload);

        // Flush gap if window overflows so a permanently lost packet cannot stall forever.
        while self.pending.len() > self.max_window {
            if let Some((&oldest, _)) = self.pending.iter().next() {
                if oldest > self.next_seq {
                    self.next_seq = oldest;
                } else {
                    break;
                }
            }
        }

        let mut ready = Vec::new();
        while let Some(item) = self.pending.remove(&self.next_seq) {
            ready.push(item);
            self.next_seq += 1;
        }
        ready
    }
}

struct Session {
    paths: HashMap<u16, (SocketAddr, Instant)>,
    reorder: ReorderBuffer,
    last_seen: Instant,
    bytes_in: u64,
}

fn main() {
    let bind = env::var("TL_RELAY_BIND").unwrap_or_else(|_| "0.0.0.0:51880".into());
    let secret = env::var("TL_RELAY_PSK").unwrap_or_else(|_| "change-me-in-production".into());
    if secret == "change-me-in-production" {
        eprintln!(
            "WARNING: Using default TL_RELAY_PSK. Set TL_RELAY_PSK before exposing publicly!"
        );
    }

    let socket = UdpSocket::bind(&bind).expect("bind relay UDP socket");
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set read timeout");
    println!("Temporal Loom Multipath Relay (Prototype) listening on udp://{bind}");
    println!("NOTE: Wrap in WireGuard/AEAD before production internet use.");

    let mut sessions: HashMap<u64, Session> = HashMap::new();
    let mut buf = [0u8; 2048];
    let mut last_gc = Instant::now();

    loop {
        if last_gc.elapsed() >= Duration::from_secs(15) {
            sessions.retain(|_, s| s.last_seen.elapsed() < SESSION_TIMEOUT);
            last_gc = Instant::now();
        }
        let Ok((n, peer)) = socket.recv_from(&mut buf) else {
            continue;
        };
        let Some(frame) = decode_frame(&buf[..n], secret.as_bytes()) else {
            continue;
        };

        let now = Instant::now();
        let sess = sessions.entry(frame.session_id).or_insert_with(|| Session {
            paths: HashMap::new(),
            reorder: ReorderBuffer::new(256),
            last_seen: now,
            bytes_in: 0,
        });
        sess.last_seen = now;
        sess.paths.insert(frame.path_id, (peer, now));

        match frame.kind {
            FrameKind::Hello | FrameKind::Heartbeat => {
                let ack = encode_frame(
                    &Frame {
                        kind: FrameKind::Ack,
                        session_id: frame.session_id,
                        seq: frame.seq,
                        path_id: frame.path_id,
                        payload: Vec::new(),
                    },
                    secret.as_bytes(),
                );
                let _ = socket.send_to(&ack, peer);
            }
            FrameKind::Data => {
                let ordered = sess.reorder.push(frame.seq, frame.payload);
                for chunk in ordered {
                    sess.bytes_in += chunk.len() as u64;
                }
                let ack = encode_frame(
                    &Frame {
                        kind: FrameKind::Ack,
                        session_id: frame.session_id,
                        seq: frame.seq,
                        path_id: frame.path_id,
                        payload: Vec::new(),
                    },
                    secret.as_bytes(),
                );
                let _ = socket.send_to(&ack, peer);
            }
            FrameKind::Ack => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_encode_decode_and_auth() {
        let secret = b"test-secret-key";
        let f = Frame {
            kind: FrameKind::Data,
            session_id: 42,
            seq: 7,
            path_id: 2,
            payload: b"hello multipath".to_vec(),
        };
        let wire = encode_frame(&f, secret);
        assert_eq!(decode_frame(&wire, secret), Some(f));
        assert!(decode_frame(&wire, b"wrong-key").is_none());
        let mut tampered = wire.clone();
        *tampered.last_mut().unwrap() ^= 0xFF;
        assert!(decode_frame(&tampered, secret).is_none());
    }

    #[test]
    fn reorder_buffer_reassembles_out_of_order_and_drops_duplicates() {
        let mut rb = ReorderBuffer::new(16);
        assert!(rb.push(2, b"c".to_vec()).is_empty());
        assert!(rb.push(1, b"b".to_vec()).is_empty());
        assert!(rb.push(2, b"dup-c".to_vec()).is_empty());
        let flushed = rb.push(0, b"a".to_vec());
        assert_eq!(flushed, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        assert!(rb.push(1, b"stale".to_vec()).is_empty());
    }
}
