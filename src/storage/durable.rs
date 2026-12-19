//! Durable op-log file.
//!
//! One file per peer, append-only. Each record is
//! `[payload length: u32 LE][first 8 bytes of BLAKE3(payload)][payload]`,
//! where the payload is a bincode-encoded `CrdtOp`. A batch of records is
//! written and then fsynced once, so a statement (or a sync batch) costs one
//! fsync, and a write is only acknowledged after it is on disk.
//!
//! On open, records are read until the first one that is incomplete or fails
//! its checksum, and the file is truncated there. A crash in the middle of a
//! write therefore loses at most the batch that was being written, which was
//! never acknowledged. Batches are written in HLC order, so whatever prefix
//! survives still holds whole per-peer prefixes (see `crate::sync`).

use crate::crdt::merge::CrdtOp;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const HEADER: usize = 4 + 8;
/// Larger lengths can only come from a corrupted header.
const MAX_RECORD: usize = 64 << 20;

pub struct DurableLog {
    file: File,
    path: PathBuf,
}

impl DurableLog {
    /// Open (or create) the log at `path` and return the operations it holds.
    pub fn open(path: &Path) -> io::Result<(Self, Vec<CrdtOp>)> {
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        let (ops, valid_len) = read_records(&file)?;
        if valid_len < file.metadata()?.len() {
            file.set_len(valid_len)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::End(0))?;
        Ok((
            Self {
                file,
                path: path.to_path_buf(),
            },
            ops,
        ))
    }

    /// Append operations and fsync before returning.
    pub fn append(&mut self, ops: &[CrdtOp]) -> io::Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::new();
        for op in ops {
            let payload = bincode::serialize(op).map_err(io::Error::other)?;
            let len = u32::try_from(payload.len()).map_err(io::Error::other)?;
            buf.extend_from_slice(&len.to_le_bytes());
            buf.extend_from_slice(&checksum(&payload));
            buf.extend_from_slice(&payload);
        }
        self.file.write_all(&buf)?;
        self.file.sync_data()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn checksum(payload: &[u8]) -> [u8; 8] {
    blake3::hash(payload).as_bytes()[..8].try_into().unwrap()
}

/// Read every valid record. Returns the operations and the byte length of the
/// valid prefix.
fn read_records(file: &File) -> io::Result<(Vec<CrdtOp>, u64)> {
    let mut reader = BufReader::new(file);
    let mut ops = Vec::new();
    let mut valid_len = 0u64;
    loop {
        let mut header = [0u8; HEADER];
        if !read_full(&mut reader, &mut header)? {
            break;
        }
        let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        if len > MAX_RECORD {
            break;
        }
        let mut payload = vec![0u8; len];
        if !read_full(&mut reader, &mut payload)? || checksum(&payload) != header[4..] {
            break;
        }
        match bincode::deserialize::<CrdtOp>(&payload) {
            Ok(op) => ops.push(op),
            Err(_) => break,
        }
        valid_len += (HEADER + len) as u64;
    }
    Ok((ops, valid_len))
}

/// Fill `buf` completely. Returns false at a clean or torn end of file.
fn read_full(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<bool> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..])? {
            0 => return Ok(false),
            n => filled += n,
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::clocks::{HlcTimestamp, VersionVector};

    fn op(n: u64) -> CrdtOp {
        CrdtOp::InsertRow {
            table: "t".into(),
            row_id: format!("r{n}"),
            hlc: HlcTimestamp::new(n, 0, "A"),
            ctx: VersionVector::new(),
            cells: vec![("v".into(), Some(vec![1, 2, 3]))],
        }
    }

    fn temp_path(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("crdtdb-test-{}-{}", name, std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("log");
        let _ = std::fs::remove_file(&path);
        path
    }

    #[test]
    fn reopen_returns_what_was_written() {
        let path = temp_path("reopen");
        {
            let (mut log, ops) = DurableLog::open(&path).unwrap();
            assert!(ops.is_empty());
            log.append(&[op(1), op(2)]).unwrap();
            log.append(&[op(3)]).unwrap();
        }
        let (_, ops) = DurableLog::open(&path).unwrap();
        assert_eq!(ops, vec![op(1), op(2), op(3)]);
    }

    #[test]
    fn torn_tail_is_truncated() {
        let path = temp_path("torn");
        {
            let (mut log, _) = DurableLog::open(&path).unwrap();
            log.append(&[op(1), op(2)]).unwrap();
        }
        // Simulate a crash halfway through writing record 2.
        let full = std::fs::metadata(&path).unwrap().len();
        let f = OpenOptions::new().write(true).open(&path).unwrap();
        f.set_len(full - 5).unwrap();

        let (mut log, ops) = DurableLog::open(&path).unwrap();
        assert_eq!(ops, vec![op(1)]);
        log.append(&[op(3)]).unwrap();
        drop(log);
        let (_, ops) = DurableLog::open(&path).unwrap();
        assert_eq!(
            ops,
            vec![op(1), op(3)],
            "new writes land after the truncated tail"
        );
    }

    #[test]
    fn corrupted_record_stops_the_read() {
        let path = temp_path("corrupt");
        {
            let (mut log, _) = DurableLog::open(&path).unwrap();
            log.append(&[op(1), op(2)]).unwrap();
        }
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        std::fs::write(&path, bytes).unwrap();

        let (_, ops) = DurableLog::open(&path).unwrap();
        assert_eq!(ops, vec![op(1)]);
    }
}
