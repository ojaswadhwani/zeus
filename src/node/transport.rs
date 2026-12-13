use protobuf::{CodedInputStream, Message};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig, StreamOwned};
use std::fs::File;
use std::io::{self, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

const SERVER_NAME: &str = "zeus.local";
const MAX_FRAME: usize = 128 * 1024;
pub(crate) const SNAPSHOT_CHUNK: usize = 64 * 1024;
pub(crate) const NETWORK_TIMEOUT: Duration = Duration::from_secs(4);
pub(crate) const PEER_TIMEOUT: Duration = Duration::from_millis(400);
pub(crate) type Error = Box<dyn std::error::Error + Send + Sync>;
pub(crate) type Result<T> = std::result::Result<T, Error>;

#[derive(Clone)]
pub(crate) struct Peer {
    pub id: u64,
    pub address: SocketAddr,
    pub certificate: CertificateDer<'static>,
}

pub(crate) fn certificates(path: &str) -> Result<Vec<CertificateDer<'static>>> {
    let mut file = BufReader::new(File::open(path)?);
    let certificates = rustls_pemfile::certs(&mut file).collect::<io::Result<Vec<_>>>()?;
    if certificates.is_empty() {
        return Err(format!("no certificates in {path}").into());
    }
    Ok(certificates)
}

pub(crate) fn credentials(
    ca: &str,
    certificate: &str,
    key: &str,
) -> Result<(
    RootCertStore,
    Vec<CertificateDer<'static>>,
    PrivateKeyDer<'static>,
)> {
    let mut roots = RootCertStore::empty();
    for cert in certificates(ca)? {
        roots.add(cert)?;
    }
    let chain = certificates(certificate)?;
    let key = rustls_pemfile::private_key(&mut BufReader::new(File::open(key)?))?
        .ok_or("no private key in PEM file")?;
    Ok((roots, chain, key))
}

pub(crate) fn server_config(
    roots: RootCertStore,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<ServerConfig> {
    let verifier = WebPkiClientVerifier::builder(Arc::new(roots)).build()?;
    Ok(ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain, key)?)
}

pub(crate) fn client_config(
    roots: RootCertStore,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<ClientConfig> {
    Ok(ClientConfig::builder()
        .with_root_certificates(roots)
        .with_client_auth_cert(chain, key)?)
}

pub(crate) fn connect(
    address: SocketAddr,
    tls: Arc<ClientConfig>,
    timeout: Duration,
    pinned: Option<&CertificateDer<'static>>,
) -> Result<StreamOwned<ClientConnection, TcpStream>> {
    let mut tcp = TcpStream::connect_timeout(&address, timeout)?;
    tcp.set_read_timeout(Some(timeout))?;
    tcp.set_write_timeout(Some(timeout))?;
    let mut connection = ClientConnection::new(tls, ServerName::try_from(SERVER_NAME)?)?;
    while connection.is_handshaking() {
        connection.complete_io(&mut tcp)?;
    }
    if let Some(cert) = pinned {
        if connection
            .peer_certificates()
            .and_then(|chain| chain.first())
            != Some(cert)
        {
            return Err("outbound peer certificate differs from configured identity".into());
        }
    }
    Ok(StreamOwned::new(connection, tcp))
}

pub(crate) fn write_frame(stream: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    if bytes.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame too large",
        ));
    }
    stream.write_all(&(bytes.len() as u32).to_be_bytes())?;
    stream.write_all(bytes)?;
    stream.flush()
}

pub(crate) fn read_frame(stream: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut header = [0; 4];
    stream.read_exact(&mut header)?;
    let length = u32::from_be_bytes(header) as usize;
    if length > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut bytes = vec![0; length];
    stream.read_exact(&mut bytes)?;
    Ok(bytes)
}

pub(crate) fn write_snapshot(stream: &mut impl Write, message: &impl Message) -> Result<()> {
    let length = message.compute_size();
    write_frame(stream, &[b"S".as_slice(), &length.to_be_bytes()].concat())?;
    let mut writer = SnapshotWriter {
        stream,
        chunk: Vec::with_capacity(SNAPSHOT_CHUNK),
    };
    message.write_to_writer(&mut writer)?;
    if !writer.chunk.is_empty() {
        write_frame(writer.stream, &writer.chunk)?;
    }
    Ok(())
}

struct SnapshotWriter<'a, W> {
    stream: &'a mut W,
    chunk: Vec<u8>,
}

impl<W: Write> Write for SnapshotWriter<'_, W> {
    fn write(&mut self, mut bytes: &[u8]) -> io::Result<usize> {
        let count = bytes.len();
        while !bytes.is_empty() {
            let take = bytes.len().min(SNAPSHOT_CHUNK - self.chunk.len());
            let (part, rest) = bytes.split_at(take);
            self.chunk.extend_from_slice(part);
            bytes = rest;
            if self.chunk.len() == SNAPSHOT_CHUNK {
                write_frame(self.stream, &self.chunk)?;
                self.chunk.clear();
            }
        }
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        // A partial chunk can only be sent when the message is complete.
        self.stream.flush()
    }
}

pub(crate) fn read_snapshot<M: Message>(
    stream: &mut impl Read,
    header: &[u8],
    max_length: usize,
) -> Result<M> {
    let length = u32::from_be_bytes(header.try_into().map_err(|_| invalid_snapshot())?) as usize;
    if length == 0 || length > max_length {
        return Err(invalid_snapshot().into());
    }
    let mut reader = SnapshotReader {
        stream,
        remaining: length,
        chunk: io::Cursor::new(Vec::new()),
    };
    let mut input = CodedInputStream::new(&mut reader);
    input.push_limit(length as u64)?;
    let message = M::parse_from(&mut input)?;
    if input.pos() != length as u64 {
        return Err(invalid_snapshot().into());
    }
    Ok(message)
}

struct SnapshotReader<'a, R> {
    stream: &'a mut R,
    remaining: usize,
    chunk: io::Cursor<Vec<u8>>,
}

impl<R: Read> Read for SnapshotReader<'_, R> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        if self.chunk.position() as usize == self.chunk.get_ref().len() && self.remaining > 0 {
            let chunk = read_frame(self.stream)?;
            if chunk.len() != SNAPSHOT_CHUNK.min(self.remaining) {
                return Err(invalid_snapshot());
            }
            self.remaining -= chunk.len();
            self.chunk = io::Cursor::new(chunk);
        }
        self.chunk.read(bytes)
    }
}

fn invalid_snapshot() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid snapshot transfer")
}
