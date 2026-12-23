pub const MAX_RECORD: usize = 16 * 1024;
pub fn prefix(len: usize) -> Option<[u8; 2]> {
    (len <= MAX_RECORD).then_some((len as u16).to_be_bytes())
}
pub fn length(prefix: [u8; 2]) -> Option<usize> {
    let n = usize::from(u16::from_be_bytes(prefix));
    (n <= MAX_RECORD).then_some(n)
}
use crate::tls::Error;
pub struct Writer(Option<quinn::SendStream>);
impl Writer {
    pub async fn open(conn: &quinn::Connection, channel: u8) -> Result<Self, Error> {
        let mut stream = conn.open_uni().await?;
        stream.write_all(&[channel]).await?;
        Ok(Self(Some(stream)))
    }
    pub async fn send(&mut self, data: &[u8]) -> Result<(), Error> {
        let header = prefix(data.len()).ok_or("oversized record")?;
        let mut stream = self.0.take().ok_or("writer closed")?;
        stream.write_all(&header).await?;
        stream.write_all(data).await?;
        self.0 = Some(stream);
        Ok(())
    }
    pub fn finish(mut self) -> Result<(), Error> {
        self.0.take().ok_or("writer closed")?.finish()?;
        Ok(())
    }
}
pub struct Reader {
    conn: quinn::Connection,
    limits: Option<StreamLimits>,
    stream: Option<quinn::RecvStream>,
    channel: u8,
}
impl Reader {
    /// Accept any channel with the protocol record-size cap only. Use ControlPolicy for untrusted input.
    pub async fn accept(conn: &quinn::Connection) -> Result<Self, Error> {
        let mut stream = conn.accept_uni().await?;
        let mut id = [0];
        stream.read_exact(&mut id).await?;
        Ok(Self {
            conn: conn.clone(),
            stream: Some(stream),
            limits: None,
            channel: id[0],
        })
    }
    pub fn channel(&self) -> u8 {
        self.channel
    }
    pub async fn recv(&mut self) -> Result<Option<Vec<u8>>, Error> {
        let mut stream = self.stream.take().ok_or("reader closed")?;
        let mut head = [0; 2];
        if stream.read(&mut head[..1]).await?.is_none() {
            return Ok(None);
        }
        stream.read_exact(&mut head[1..]).await?;
        let size = length(head).ok_or("oversized record")?;
        if let Some(limits) = self.limits.as_mut() {
            limits.reserve(size)?;
        }
        let mut data = vec![0; size];
        if size > 0 {
            stream.read_exact(&mut data).await?;
        }
        self.stream = Some(stream);
        crate::session::still_open(&self.conn)?;
        Ok(Some(data))
    }
}
impl Reader {
    /// A timeout retires the stream because a prefix may already have been consumed.
    pub async fn recv_until(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<Vec<u8>>, Error> {
        if deadline <= tokio::time::Instant::now() {
            self.stream.take();
            return Err("record expired".into());
        }
        tokio::time::timeout_at(deadline, self.recv()).await?
    }
}
impl Writer {
    /// Higher priorities are transmitted first among ready QUIC streams.
    pub fn set_priority(&self, priority: i32) -> Result<(), Error> {
        self.0
            .as_ref()
            .ok_or("writer closed")?
            .set_priority(priority)?;
        Ok(())
    }
}
impl Reader {
    pub async fn accept_until(
        conn: &quinn::Connection,
        deadline: tokio::time::Instant,
    ) -> Result<Self, Error> {
        if deadline <= tokio::time::Instant::now() {
            return Err("stream expired".into());
        }
        tokio::time::timeout_at(deadline, Self::accept(conn)).await?
    }
}
impl Writer {
    pub async fn open_until(
        conn: &quinn::Connection,
        channel: u8,
        deadline: tokio::time::Instant,
    ) -> Result<Self, Error> {
        if deadline <= tokio::time::Instant::now() {
            return Err("stream expired".into());
        }
        tokio::time::timeout_at(deadline, Self::open(conn, channel)).await?
    }
    /// A timeout during a partial write retires this stream. The peer may see a truncated record.
    pub async fn send_until(
        &mut self,
        data: &[u8],
        deadline: tokio::time::Instant,
    ) -> Result<(), Error> {
        if deadline <= tokio::time::Instant::now() {
            return Err("record expired".into());
        }
        tokio::time::timeout_at(deadline, self.send(data)).await?
    }
}
/// Independent ceilings for one reliable stream. Zero byte budgets allow
/// empty records only, and each empty record still consumes one record slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamLimits {
    max_record: usize,
    bytes_left: usize,
    records_left: usize,
}
impl StreamLimits {
    /// Reject a record ceiling above the protocol limit or a zero record count.
    pub fn new(max_record: usize, total_bytes: usize, records: usize) -> Option<Self> {
        (max_record <= MAX_RECORD && records > 0).then_some(Self {
            max_record,
            bytes_left: total_bytes,
            records_left: records,
        })
    }

    fn reserve(&mut self, size: usize) -> Result<(), Error> {
        if size > self.max_record || size > self.bytes_left || self.records_left == 0 {
            return Err("control stream limit exceeded".into());
        }
        self.records_left -= 1;
        self.bytes_left -= size;
        Ok(())
    }
}

/// Reliable stream permissions for a single authenticated peer.
/// A new policy denies every channel. Changes apply to future streams.
pub struct ControlPolicy([Option<StreamLimits>; 256]);
impl Default for ControlPolicy {
    fn default() -> Self {
        Self([None; 256])
    }
}
impl ControlPolicy {
    pub fn allow(&mut self, channel: u8, limits: StreamLimits) {
        self.0[usize::from(channel)] = Some(limits);
    }
    pub fn deny(&mut self, channel: u8) {
        self.0[usize::from(channel)] = None;
    }

    /// Check the label under an absolute deadline before reading any record.
    /// Denial drops the stream and leaves unrelated streams usable.
    pub async fn accept_until(
        &self,
        conn: &quinn::Connection,
        deadline: tokio::time::Instant,
    ) -> Result<Reader, Error> {
        let mut reader = Reader::accept_until(conn, deadline).await?;
        let limits = self.0[usize::from(reader.channel)].ok_or("control channel denied")?;
        reader.limits = Some(limits);
        Ok(reader)
    }
}
