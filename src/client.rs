//! Synchronous client for a three-voter Zeus cluster over mutual TLS.

use crate::BatchOp;
use crate::client_transport::{
    self, NETWORK_TIMEOUT, client_config, connect, credentials, read_frame, write_frame,
};
use crate::client_wire::{
    MAX_BATCH_BYTES, MAX_BATCH_OPERATIONS, MAX_KEY, MAX_SCAN_ROWS, MAX_VALUE, SESSION, push_field,
    push_optional_value, take_field,
};
use rustls::{ClientConfig, ClientConnection, StreamOwned};
use std::fmt;
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const RETRY_WINDOW: Duration = Duration::from_secs(10);
const RETRY_DELAY: Duration = Duration::from_millis(300);
type Connection = StreamOwned<ClientConnection, TcpStream>;

/// A client session, with voter addresses ordered by voter ID.
pub struct Client {
    voters: [SocketAddr; 3],
    tls: Arc<ClientConfig>,
    preferred: usize,
    connection: Option<(usize, Connection)>,
}

/// The cluster's committed result of a compare-and-swap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOutcome {
    Applied,
    ConditionFailed,
}

/// One page of a linearizable scan, ordered by key bytes.
#[derive(Debug, PartialEq, Eq)]
pub struct ScanPage {
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,
    pub more: bool,
}

#[derive(Debug)]
pub enum Error {
    InvalidInput(&'static str),
    Credentials(Box<dyn std::error::Error + Send + Sync>),
    InvalidResponse,
    CommandMismatch,
    OutOfSequence,
    Rejected,
    /// A write may have committed. Retry the identical command with the same sequence.
    Unavailable,
}

impl fmt::Display for Error {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(message) => output.write_str(message),
            Self::Credentials(error) => write!(output, "Zeus TLS credentials: {error}"),
            Self::InvalidResponse => output.write_str("invalid Zeus response"),
            Self::CommandMismatch => {
                output.write_str("sequence already used for a different command")
            }
            Self::OutOfSequence => output.write_str("sequence is out of order"),
            Self::Rejected => output.write_str("Zeus rejected the request"),
            Self::Unavailable => output.write_str("no Zeus voter completed the request"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Credentials(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

impl Client {
    /// Configure voter addresses and PEM credentials without opening a connection.
    ///
    /// Serialize mutations per certificate. Start at sequence one for a new certificate.
    /// The caller owns the current sequence across restarts.
    pub fn from_pem(
        voters: [SocketAddr; 3],
        ca: &str,
        certificate: &str,
        key: &str,
    ) -> Result<Self, Error> {
        if voters[0] == voters[1] || voters[0] == voters[2] || voters[1] == voters[2] {
            return Err(Error::InvalidInput("voter addresses must be distinct"));
        }
        let (roots, chain, key) = credentials(ca, certificate, key).map_err(Error::Credentials)?;
        let tls = client_config(roots, chain, key).map_err(Error::Credentials)?;
        Ok(Self {
            voters,
            tls: Arc::new(tls),
            preferred: 0,
            connection: None,
        })
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let mut request = vec![SESSION, b'G'];
        push_key(&mut request, key)?;
        let response = self.request(&request)?;
        if response == b"MISSING" {
            return Ok(None);
        }
        let value = response
            .strip_prefix(b"VALUE ")
            .ok_or(Error::InvalidResponse)?;
        Ok(Some(value.to_vec()))
    }

    pub fn put(&mut self, sequence: u64, key: &[u8], value: &[u8]) -> Result<(), Error> {
        self.write_batch(sequence, &[BatchOp::Put(key, value)])
    }

    pub fn delete(&mut self, sequence: u64, key: &[u8]) -> Result<(), Error> {
        self.write_batch(sequence, &[BatchOp::Delete(key)])
    }

    pub fn write_batch(&mut self, sequence: u64, operations: &[BatchOp<'_>]) -> Result<(), Error> {
        if !(1..=MAX_BATCH_OPERATIONS).contains(&operations.len()) {
            return Err(Error::InvalidInput("batch must have 1 to 128 operations"));
        }
        let mut request = mutation(b'B', sequence)?;
        let start = request.len();
        for operation in operations {
            match *operation {
                BatchOp::Put(key, value) => {
                    validate_value(value)?;
                    request.push(b'P');
                    push_key(&mut request, key)?;
                    push_field(&mut request, value);
                }
                BatchOp::Delete(key) => {
                    request.push(b'D');
                    push_key(&mut request, key)?;
                }
            }
            if request.len() - start > MAX_BATCH_BYTES {
                return Err(Error::InvalidInput("batch exceeds 64 KiB"));
            }
        }
        match self.request(&request)?.as_slice() {
            b"OK" => Ok(()),
            _ => Err(Error::InvalidResponse),
        }
    }

    /// Compare against the applied value and write or delete the key in one Raft operation.
    ///
    /// An absent expected value matches a missing key. An absent replacement deletes the key.
    /// Both outcomes consume the sequence and are returned unchanged on an identical retry.
    pub fn compare_and_swap(
        &mut self,
        sequence: u64,
        key: &[u8],
        expected: Option<&[u8]>,
        replacement: Option<&[u8]>,
    ) -> Result<CompareOutcome, Error> {
        let mut request = mutation(b'A', sequence)?;
        push_key(&mut request, key)?;
        for value in [expected, replacement] {
            if let Some(value) = value {
                validate_value(value)?;
            }
            push_optional_value(&mut request, value);
        }
        match self.request(&request)?.as_slice() {
            b"OK" => Ok(CompareOutcome::Applied),
            b"CONDITION_FAILED" => Ok(CompareOutcome::ConditionFailed),
            _ => Err(Error::InvalidResponse),
        }
    }

    pub fn scan(&mut self, start: &[u8], end: &[u8], limit: usize) -> Result<ScanPage, Error> {
        if !(1..=MAX_SCAN_ROWS).contains(&limit) {
            return Err(Error::InvalidInput("scan limit must be between 1 and 128"));
        }
        let mut request = vec![SESSION, b'S'];
        push_key(&mut request, start)?;
        push_key(&mut request, end)?;
        request.extend_from_slice(&(limit as u16).to_be_bytes());

        let response = self.request(&request)?;
        let (&more, mut fields) = response
            .strip_prefix(b"SCAN ")
            .and_then(<[u8]>::split_first)
            .ok_or(Error::InvalidResponse)?;
        if more > 1 {
            return Err(Error::InvalidResponse);
        }
        let mut rows = Vec::new();
        while !fields.is_empty() {
            let key = take_field(&mut fields).ok_or(Error::InvalidResponse)?;
            let value = take_field(&mut fields).ok_or(Error::InvalidResponse)?;
            rows.push((key.to_vec(), value.to_vec()));
        }
        Ok(ScanPage {
            rows,
            more: more == 1,
        })
    }

    fn request(&mut self, request: &[u8]) -> Result<Vec<u8>, Error> {
        let deadline = Instant::now() + RETRY_WINDOW;
        loop {
            let mut tried = [false; 3];
            for _ in 0..self.voters.len() {
                let Some(timeout) = deadline.checked_duration_since(Instant::now()) else {
                    return Err(Error::Unavailable);
                };
                let next = if tried[self.preferred] {
                    tried.iter().position(|tried| !tried).unwrap()
                } else {
                    self.preferred
                };
                tried[next] = true;

                let cached = self
                    .connection
                    .as_ref()
                    .is_some_and(|(voter, _)| *voter == next);
                let mut response = self.exchange(next, request, timeout.min(NETWORK_TIMEOUT));
                if response.is_err() && cached {
                    self.connection = None;
                    if let Ok(timeout) = time_left(deadline) {
                        response = self.exchange(next, request, timeout.min(NETWORK_TIMEOUT));
                    }
                }
                let response = match response {
                    Ok(response) => response,
                    Err(_) => {
                        self.connection = None;
                        continue;
                    }
                };
                if let Some(hint) = response.strip_prefix(b"NOT_LEADER ") {
                    if let [id @ b'1'..=b'3'] = hint {
                        self.preferred = usize::from(id - b'1');
                    }
                    continue;
                }
                match response.as_slice() {
                    b"BUSY" | b"RETRY" | b"TIMEOUT" => continue,
                    b"COMMAND_MISMATCH" => return Err(Error::CommandMismatch),
                    b"OUT_OF_SEQUENCE" => return Err(Error::OutOfSequence),
                    b"INVALID" => return Err(Error::Rejected),
                    _ => {
                        self.preferred = next;
                        return Ok(response);
                    }
                }
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return Err(Error::Unavailable);
            };
            thread::sleep(remaining.min(RETRY_DELAY));
        }
    }

    fn exchange(
        &mut self,
        voter: usize,
        request: &[u8],
        timeout: Duration,
    ) -> client_transport::Result<Vec<u8>> {
        let deadline = Instant::now() + timeout;
        if self
            .connection
            .as_ref()
            .is_none_or(|(connected, _)| *connected != voter)
        {
            self.connection = None;
            let stream = connect(self.voters[voter], self.tls.clone(), timeout, None)?;
            self.connection = Some((voter, stream));
        }
        let (_, stream) = self.connection.as_mut().unwrap();
        stream.sock.set_write_timeout(Some(time_left(deadline)?))?;
        write_frame(stream, request)?;
        stream.sock.set_read_timeout(Some(time_left(deadline)?))?;
        Ok(read_frame(stream)?)
    }
}

fn time_left(deadline: Instant) -> std::io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|time| !time.is_zero())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::TimedOut, "Zeus request timed out"))
}

fn mutation(action: u8, sequence: u64) -> Result<Vec<u8>, Error> {
    if sequence == 0 {
        return Err(Error::InvalidInput("sequence must be positive"));
    }
    let mut request = vec![SESSION, action];
    request.extend_from_slice(&sequence.to_be_bytes());
    Ok(request)
}

fn push_key(request: &mut Vec<u8>, key: &[u8]) -> Result<(), Error> {
    if !(1..=MAX_KEY).contains(&key.len()) {
        return Err(Error::InvalidInput("key must have 1 to 1024 bytes"));
    }
    push_field(request, key);
    Ok(())
}

fn validate_value(value: &[u8]) -> Result<(), Error> {
    if value.len() > MAX_VALUE {
        return Err(Error::InvalidInput("value exceeds 16 KiB"));
    }
    Ok(())
}
