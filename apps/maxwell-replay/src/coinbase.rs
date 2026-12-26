//! Offline BTC-USD Level 2 journals. One intact WebSocket message per record.
//! A complete journal starts with a snapshot and ends with a mandatory seal.

use crate::config::MAX_PAYLOAD_BYTES;
use crate::format::{Crc32c, read_u32, read_u64};
use crate::{ReplayError as Error, ReplayResult as Result};
use maxwell_coinbase::BtcUsd;
use maxwell_core::{FeedId, Price, Quantity, Side};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Journal {
    pub feed: FeedId,
    pub recording_id: u64,
}

/// Bids descend and asks ascend. Both sides contain every resting level.
#[derive(Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub journal: Journal,
    pub frames: u64,
    pub sequence: u64,
    pub receive_ns: u64,
    pub exchange_ns: u64,
    pub bids: Vec<(Price, Quantity)>,
    pub asks: Vec<(Price, Quantity)>,
}

struct State {
    book: BtcUsd,
    crc: Crc32c,
    offset: u64,
    snapshot: Snapshot,
}

impl State {
    fn new(journal: Journal, header: &[u8]) -> Self {
        let mut crc = Crc32c::new();
        crc.update(header);
        Self {
            book: BtcUsd::new(journal.feed),
            crc,
            offset: header.len() as u64,
            snapshot: Snapshot {
                journal,
                frames: 0,
                sequence: 0,
                receive_ns: 0,
                exchange_ns: 0,
                bids: vec![],
                asks: vec![],
            },
        }
    }

    fn apply(&mut self, ns: u64, raw: &[u8]) -> Result<()> {
        let s = &mut self.snapshot;
        if ns < s.receive_ns {
            return Err(Error::TimestampRegression {
                previous: s.receive_ns,
                actual: ns,
            });
        }
        let frame = self.book.ingest(raw).map_err(|e| Error::DecodingFailed {
            offset: self.offset,
            reason: e.to_string(),
        })?;
        self.offset =
            self.offset
                .checked_add(16 + raw.len() as u64)
                .ok_or(Error::ArithmeticOverflow {
                    operation: "L2 journal offset",
                })?;
        s.frames += 1;
        s.sequence = frame.sequence.raw();
        s.exchange_ns = frame.timestamp.raw();
        s.receive_ns = ns;
        Ok(())
    }

    // Cumulative CRC excludes the stored checksum words.
    fn checksum(&mut self, prefix: &[u8], raw: &[u8]) -> u32 {
        self.crc.update(prefix);
        self.crc.update(raw);
        self.crc.finish()
    }

    fn finish(mut self) -> Result<(Snapshot, [u8; 24])> {
        let mut s = self.snapshot;
        if s.frames == 0 {
            return Err(Error::InvalidRecord {
                offset: self.offset,
                reason: "missing L2 snapshot",
            });
        }
        s.bids = self.book.levels(Side::Buy).rev().collect();
        s.asks = self.book.levels(Side::Sell).collect();
        let mut seal = [0u8; 24];
        seal[4..12].copy_from_slice(&s.frames.to_le_bytes());
        seal[12..20].copy_from_slice(&s.sequence.to_le_bytes());
        self.crc.update(&seal[..20]);
        // Bind the final checksum to decoded depth as well as the source bytes.
        for levels in [&s.bids, &s.asks] {
            self.crc.update(&(levels.len() as u64).to_le_bytes());
            for (price, size) in levels {
                self.crc.update(&price.raw().to_le_bytes());
                self.crc.update(&size.raw().to_le_bytes());
            }
        }
        seal[20..].copy_from_slice(&self.crc.finish().to_le_bytes());
        Ok((s, seal))
    }
}

impl Journal {
    fn header(self) -> [u8; 28] {
        let mut h = [0u8; 28];
        h[..8].copy_from_slice(b"MXCBL2\x01\0");
        h[8..12].copy_from_slice(&self.feed.stream_id.raw().to_le_bytes());
        h[12..20].copy_from_slice(&self.feed.session_id.raw().to_le_bytes());
        h[20..].copy_from_slice(&self.recording_id.to_le_bytes());
        h
    }

    /// Record a finite offline sequence of (receive_ns, original JSON).
    /// Create a fresh file and sync it on success. Never resume an incomplete file.
    pub fn record<T: AsRef<[u8]>>(
        self,
        path: impl AsRef<Path>,
        frames: impl IntoIterator<Item = (u64, T)>,
    ) -> Result<Snapshot> {
        let mut out = BufWriter::new(File::create_new(path)?);
        let snapshot = self.encode(&mut out, frames)?;
        out.flush()?;
        out.get_ref().sync_all()?;
        Ok(snapshot)
    }

    fn encode<T: AsRef<[u8]>>(
        self,
        mut out: impl Write,
        frames: impl IntoIterator<Item = (u64, T)>,
    ) -> Result<Snapshot> {
        let header = self.header();
        out.write_all(&header)?;
        let mut state = State::new(self, &header);
        for (ns, bytes) in frames {
            let raw = bytes.as_ref();
            check_len(raw.len())?;
            state.apply(ns, raw)?;
            let mut prefix = [0u8; 12];
            prefix[..4].copy_from_slice(&(raw.len() as u32).to_le_bytes());
            prefix[4..].copy_from_slice(&ns.to_le_bytes());
            let crc = state.checksum(&prefix, raw);
            out.write_all(&prefix)?;
            out.write_all(raw)?;
            out.write_all(&crc.to_le_bytes())?;
        }
        let (snapshot, seal) = state.finish()?;
        out.write_all(&seal)?;
        Ok(snapshot)
    }

    /// Require matching identity and exact EOF before returning any market state.
    pub fn replay(self, path: impl AsRef<Path>) -> Result<Snapshot> {
        self.decode(BufReader::new(File::open(path)?))
    }

    fn decode(self, mut input: impl Read) -> Result<Snapshot> {
        let mut header = [0u8; 28];
        let actual = crate::reader::read_until_full(&mut input, &mut header)?;
        if actual != header.len() {
            return Err(Error::TruncatedHeader {
                expected: header.len(),
                actual,
            });
        }
        if header != self.header() {
            return Err(Error::InvalidHeader {
                reason: "L2 format or identity mismatch",
            });
        }
        let mut state = State::new(self, &header);
        let mut raw = Vec::new();
        loop {
            let mut prefix = [0u8; 12];
            read_at(&mut input, &mut prefix, state.offset)?;
            let n = read_u32(&prefix[..4]) as usize;
            if n == 0 {
                let offset = state.offset;
                let (snapshot, expected) = state.finish()?;
                let mut seal = [0u8; 24];
                seal[..12].copy_from_slice(&prefix);
                read_at(&mut input, &mut seal[12..], offset + 12)?;
                if seal != expected || input.read(&mut [0u8; 1])? != 0 {
                    return Err(Error::InvalidRecord {
                        offset,
                        reason: "invalid L2 seal or trailing data",
                    });
                }
                return Ok(snapshot);
            }
            check_len(n)?;
            raw.resize(n, 0);
            read_at(&mut input, &mut raw, state.offset + 12)?;
            let mut stored = [0u8; 4];
            read_at(&mut input, &mut stored, state.offset + 12 + n as u64)?;
            let expected = u32::from_le_bytes(stored);
            let actual = state.checksum(&prefix, &raw);
            if expected != actual {
                return Err(Error::ChecksumMismatch {
                    offset: state.offset,
                    expected,
                    actual,
                });
            }
            state.apply(read_u64(&prefix[4..]), &raw)?;
        }
    }
}

fn read_at(input: &mut impl Read, buf: &mut [u8], offset: u64) -> Result<()> {
    let actual = crate::reader::read_until_full(input, buf)?;
    if actual != buf.len() {
        return Err(Error::TruncatedRecord {
            offset,
            expected: buf.len(),
            actual,
        });
    }
    Ok(())
}

fn check_len(actual: usize) -> Result<()> {
    if actual == 0 {
        return Err(Error::EmptyPayload);
    }
    if actual > MAX_PAYLOAD_BYTES {
        return Err(Error::PayloadTooLarge {
            actual,
            maximum: MAX_PAYLOAD_BYTES,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
