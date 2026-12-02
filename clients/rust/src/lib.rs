// rstratix: async Rust client for the RStratix broker.
//
// Async client for the RStratix binary protocol (v1), on tokio.
//
// One TCP connection carries everything: request/reply operations matched by a
// correlation id, plus server pushes (MSG for subscriptions, DELIVER for queue
// consumers) routed to per-subscription / per-consumer channels by a single reader
// task. Requests can be pipelined from any number of tasks.
//
// Wire format (little-endian):  frame = u32 len | u8 op | u32 corr | body
// (len = 5 + |body|). Strings are varint length + bytes; signed ints are zig-zag.
// See the RStratix protocol specification (docs/PROTOCOL.md in the RStratix repo).

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Result, anyhow};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::{Mutex, mpsc, oneshot},
    time::timeout,
};

// ---------------------------------------------------------------- protocol
mod op {
    pub const CONNECT: u8 = 1;
    pub const PING: u8 = 2;
    pub const PUB: u8 = 10;
    pub const PUB_QUEUE: u8 = 13;
    pub const PUB_QUEUE_BATCH: u8 = 15;
    pub const SUB: u8 = 20;
    pub const MSG: u8 = 21;
    pub const UNSUB: u8 = 22;
    pub const Q_CONSUME: u8 = 40;
    pub const DELIVER: u8 = 41;
    pub const Q_CANCEL: u8 = 42;
    pub const Q_ACK: u8 = 43;
    pub const Q_ACK_BATCH: u8 = 49;
    pub const Q_NACK: u8 = 44;
    pub const ADMIN: u8 = 60;
    pub const OK: u8 = 100;
    pub const ERR: u8 = 101;
}

/// Server error codes (ERR frames).
pub mod code {
    pub const NOT_FOUND: u8 = 1;
    pub const ALREADY_EXISTS: u8 = 2;
    pub const LIMIT_EXCEEDED: u8 = 4;
    pub const UNAVAILABLE: u8 = 9;
    pub const UNAUTHENTICATED: u8 = 11;
}

/// An error reported by the server (or a transport failure, code 0).
#[derive(Debug, Clone)]
pub struct BrokerError {
    pub code: u8,
    pub message: String,
}

impl std::fmt::Display for BrokerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "rstratix error {}: {}", self.code, self.message)
    }
}
impl std::error::Error for BrokerError {}

impl BrokerError {
    fn transport(msg: impl Into<String>) -> Self {
        Self { code: 0, message: msg.into() }
    }
    /// Worth retrying later (overload, resource pressure, limits, lost connection).
    pub fn is_retryable(&self) -> bool {
        matches!(self.code, 0 | code::UNAVAILABLE | code::LIMIT_EXCEEDED)
    }
}

struct Writer(Vec<u8>);
impl Writer {
    fn new() -> Self {
        Self(Vec::with_capacity(64))
    }
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.0.push((v as u8) | 0x80);
            v >>= 7;
        }
        self.0.push(v as u8);
    }
    fn svarint(&mut self, v: i64) {
        self.varint(((v << 1) ^ (v >> 63)) as u64);
    }
    fn bytes(&mut self, b: &[u8]) {
        self.varint(b.len() as u64);
        self.0.extend_from_slice(b);
    }
    fn str(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }
}

struct Reader<'a> {
    b: &'a [u8],
    pos: usize,
}
impl<'a> Reader<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, pos: 0 }
    }
    fn u8(&mut self) -> Result<u8> {
        let v = *self.b.get(self.pos).ok_or_else(|| anyhow!("truncated frame"))?;
        self.pos += 1;
        Ok(v)
    }
    fn varint(&mut self) -> Result<u64> {
        let mut v = 0u64;
        let mut shift = 0;
        loop {
            let byte = self.u8()?;
            v |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(v);
            }
            shift += 7;
            if shift > 63 {
                return Err(anyhow!("varint overflow"));
            }
        }
    }
    fn svarint(&mut self) -> Result<i64> {
        let z = self.varint()?;
        Ok(((z >> 1) as i64) ^ -((z & 1) as i64))
    }
    fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.varint()? as usize;
        let end = self.pos.checked_add(n).filter(|e| *e <= self.b.len()).ok_or_else(|| anyhow!("truncated string"))?;
        let s = &self.b[self.pos..end];
        self.pos = end;
        Ok(s)
    }
    fn string(&mut self) -> Result<String> {
        Ok(String::from_utf8_lossy(self.bytes()?).into_owned())
    }
}

/// A message as sent and received.
#[derive(Debug, Clone, Default)]
pub struct Message {
    pub subject: String,
    pub payload: Vec<u8>,
    pub key: Option<String>,
    pub headers: Vec<(String, String)>,
    pub reply_to: Option<String>,
    /// Deduplication id: a repeated id within the queue/stream window is accepted once.
    pub msg_id: Option<String>,
    pub priority: Option<u8>,
    /// Set by the server on received messages.
    pub offset: u64,
    pub timestamp_ms: i64,
}

impl Message {
    pub fn new(subject: impl Into<String>, payload: impl Into<Vec<u8>>) -> Self {
        Self { subject: subject.into(), payload: payload.into(), ..Default::default() }
    }

    fn encode(&self, w: &mut Writer) {
        let mut flags = 0u8;
        if self.key.is_some() {
            flags |= 0x01;
        }
        if !self.headers.is_empty() {
            flags |= 0x02;
        }
        if self.reply_to.is_some() {
            flags |= 0x04;
        }
        if self.msg_id.is_some() {
            flags |= 0x08;
        }
        if self.priority.is_some() {
            flags |= 0x40;
        }
        w.u8(flags);
        w.varint(0); // offset: assigned by the server
        w.svarint(0); // timestamp: assigned by the server
        w.str(&self.subject);
        if let Some(k) = &self.key {
            w.str(k);
        }
        if !self.headers.is_empty() {
            w.varint(self.headers.len() as u64);
            for (k, v) in &self.headers {
                w.str(k);
                w.str(v);
            }
        }
        if let Some(r) = &self.reply_to {
            w.str(r);
        }
        if let Some(id) = &self.msg_id {
            w.str(id);
        }
        if let Some(p) = self.priority {
            w.u8(p);
        }
        w.bytes(&self.payload);
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self> {
        let flags = r.u8()?;
        let mut m = Message { offset: r.varint()?, timestamp_ms: r.svarint()?, subject: r.string()?, ..Default::default() };
        if flags & 0x01 != 0 {
            m.key = Some(r.string()?);
        }
        if flags & 0x02 != 0 {
            let n = r.varint()?;
            for _ in 0..n {
                m.headers.push((r.string()?, r.string()?));
            }
        }
        if flags & 0x04 != 0 {
            m.reply_to = Some(r.string()?);
        }
        if flags & 0x08 != 0 {
            m.msg_id = Some(r.string()?);
        }
        if flags & 0x10 != 0 {
            r.svarint()?; // deliver_at
        }
        if flags & 0x20 != 0 {
            r.svarint()?; // expires_at
        }
        if flags & 0x40 != 0 {
            m.priority = Some(r.u8()?);
        }
        m.payload = r.bytes()?.to_vec();
        Ok(m)
    }

    pub fn json(&self) -> serde_json::Result<Value> {
        serde_json::from_slice(&self.payload)
    }
}

/// A queue delivery. Ack it when the work is done; an unacknowledged delivery is
/// redelivered if this consumer disconnects (or its ack deadline passes).
#[derive(Debug, Clone)]
pub struct Delivery {
    pub queue: String,
    pub consumer: u64,
    pub tag: u64,
    pub delivery_count: u64,
    pub redelivered: bool,
    pub message: Message,
}

// ---------------------------------------------------------------- client
type Reply = std::result::Result<Vec<u8>, BrokerError>;

struct Inner {
    writer: Mutex<OwnedWriteHalf>,
    pending: std::sync::Mutex<HashMap<u32, oneshot::Sender<Reply>>>,
    subs: std::sync::Mutex<HashMap<u64, mpsc::UnboundedSender<Message>>>,
    // Deliveries are handed over in batches (everything parsed from one socket read):
    // one wake-up per read instead of one per message.
    consumers: std::sync::Mutex<HashMap<u64, mpsc::UnboundedSender<Vec<Delivery>>>>,
    // Deliveries that arrived before their consumer's channel was registered (the
    // server may push right after the Q_CONSUME reply).
    early: std::sync::Mutex<HashMap<u64, Vec<Delivery>>>,
    next_corr: AtomicU32,
    next_sid: AtomicU64,
    closed: AtomicBool,
    request_timeout: Duration,
}

/// A connection to an RStratix node. Cheap to clone; all clones share the
/// connection, which closes when the last clone is dropped (or on `close()`).
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
    _guard: Arc<CloseGuard>,
    pub server_info: Value,
}

// The reader task keeps `Inner` alive, so closing is tied to the user-facing
// handles: when the last `Client` clone goes, the socket is shut down and the
// server releases this client's subscriptions and requeues its unacked jobs.
struct CloseGuard(Arc<Inner>);
impl Drop for CloseGuard {
    fn drop(&mut self) {
        let inner = self.0.clone();
        if let Ok(h) = tokio::runtime::Handle::try_current() {
            h.spawn(async move {
                let _ = inner.writer.lock().await.shutdown().await;
            });
        }
    }
}

/// Connection settings. `url` is `host:port` or `rstratix://host:port`.
#[derive(Debug, Clone)]
pub struct Options {
    pub url: String,
    pub token: Option<String>,
    pub client_id: String,
    pub request_timeout: Duration,
}

impl Options {
    /// From the environment: RSTRATIX_URL (default 127.0.0.1:7420), RSTRATIX_TOKEN.
    pub fn from_env(client_id: &str) -> Self {
        Self {
            url: std::env::var("RSTRATIX_URL").unwrap_or_else(|_| "127.0.0.1:7420".to_string()),
            token: std::env::var("RSTRATIX_TOKEN").ok().filter(|t| !t.is_empty()),
            client_id: client_id.to_string(),
            request_timeout: Duration::from_secs(
                std::env::var("RSTRATIX_REQUEST_TIMEOUT_SECONDS").ok().and_then(|v| v.parse().ok()).unwrap_or(10),
            ),
        }
    }
}

impl Client {
    pub async fn connect(opts: Options) -> Result<Self> {
        let addr = opts.url.trim_start_matches("rstratix://").trim_start_matches("tcp://").to_string();
        let stream = timeout(Duration::from_secs(10), TcpStream::connect(&addr))
            .await
            .map_err(|_| anyhow!("connect to {addr} timed out"))??;
        stream.set_nodelay(true)?;
        let (rd, wr) = stream.into_split();
        let inner = Arc::new(Inner {
            writer: Mutex::new(wr),
            pending: Default::default(),
            subs: Default::default(),
            consumers: Default::default(),
            early: Default::default(),
            next_corr: AtomicU32::new(1),
            next_sid: AtomicU64::new(1),
            closed: AtomicBool::new(false),
            request_timeout: opts.request_timeout,
        });
        tokio::spawn(read_loop(rd, inner.clone()));
        let mut c = Client { _guard: Arc::new(CloseGuard(inner.clone())), inner, server_info: Value::Null };
        let mut hello = json!({"client_id": opts.client_id, "protocol": 1});
        if let Some(t) = &opts.token {
            hello["token"] = json!(t);
        }
        let reply = c.request(op::CONNECT, serde_json::to_vec(&hello)?).await.map_err(|e| anyhow!("CONNECT to {addr} failed: {e}"))?;
        c.server_info = serde_json::from_slice(&reply).unwrap_or(Value::Null);
        Ok(c)
    }

    /// Closes the connection now (all clones).
    pub async fn close(&self) {
        let _ = self.inner.writer.lock().await.shutdown().await;
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    async fn send(&self, op_code: u8, corr: u32, body: &[u8]) -> std::result::Result<(), BrokerError> {
        if self.is_closed() {
            return Err(BrokerError::transport("connection closed"));
        }
        let mut frame = Vec::with_capacity(9 + body.len());
        frame.extend_from_slice(&((5 + body.len()) as u32).to_le_bytes());
        frame.push(op_code);
        frame.extend_from_slice(&corr.to_le_bytes());
        frame.extend_from_slice(body);
        let mut w = self.inner.writer.lock().await;
        w.write_all(&frame).await.map_err(|e| BrokerError::transport(e.to_string()))
    }

    /// Sends a request and returns a future for its reply, without waiting for it.
    pub async fn request_deferred(
        &self,
        op_code: u8,
        body: Vec<u8>,
    ) -> std::result::Result<impl std::future::Future<Output = Reply> + Send + 'static, BrokerError> {
        let mut corr = self.inner.next_corr.fetch_add(1, Ordering::Relaxed);
        if corr == 0 {
            corr = self.inner.next_corr.fetch_add(1, Ordering::Relaxed);
        }
        let (tx, rx) = oneshot::channel();
        self.inner.pending.lock().unwrap().insert(corr, tx);
        if let Err(e) = self.send(op_code, corr, &body).await {
            self.inner.pending.lock().unwrap().remove(&corr);
            return Err(e);
        }
        let inner = self.inner.clone();
        let wait = inner.request_timeout;
        Ok(async move {
            match timeout(wait, rx).await {
                Ok(Ok(r)) => r,
                Ok(Err(_)) => Err(BrokerError::transport("connection closed")),
                Err(_) => {
                    inner.pending.lock().unwrap().remove(&corr);
                    Err(BrokerError::transport("request timed out"))
                }
            }
        })
    }

    pub async fn request(&self, op_code: u8, body: Vec<u8>) -> Reply {
        self.request_deferred(op_code, body).await?.await
    }

    pub async fn ping(&self) -> Reply {
        self.request(op::PING, Vec::new()).await
    }

    /// Publish to a subject: reaches subscribers and every stream/queue capturing it.
    /// Waits for the broker's acknowledgement (the message is stored by then).
    pub async fn publish(&self, m: &Message) -> std::result::Result<(), BrokerError> {
        self.publish_deferred(m).await?.await.map(|_| ())
    }

    /// Publish without waiting: the write happens now, the returned future resolves
    /// with the acknowledgement (check it off the hot path).
    pub async fn publish_deferred(
        &self,
        m: &Message,
    ) -> std::result::Result<impl std::future::Future<Output = Reply> + Send + 'static, BrokerError> {
        let mut w = Writer::new();
        m.encode(&mut w);
        self.request_deferred(op::PUB, w.0).await
    }

    /// Enqueue a task. Returns its queue sequence number.
    pub async fn publish_queue(&self, queue: &str, m: &Message) -> std::result::Result<u64, BrokerError> {
        let mut w = Writer::new();
        w.str(queue);
        m.encode(&mut w);
        let reply = self.request(op::PUB_QUEUE, w.0).await?;
        // puback: subscribers, n x stream acks, m x (queue, seq)
        let mut r = Reader::new(&reply);
        let mut parse = || -> Result<u64> {
            r.varint()?;
            for _ in 0..r.varint()? {
                r.string()?;
                r.varint()?;
                r.varint()?;
                r.u8()?;
            }
            let n = r.varint()?;
            let mut seq = 0;
            for _ in 0..n {
                r.string()?;
                seq = r.varint()?;
            }
            Ok(seq)
        };
        parse().map_err(|e| BrokerError::transport(format!("bad puback: {e}")))
    }

    /// Enqueue without waiting: the write happens now, the returned future resolves
    /// with the broker's acknowledgement (for pipelined producers).
    pub async fn publish_queue_deferred(
        &self,
        queue: &str,
        m: &Message,
    ) -> std::result::Result<impl std::future::Future<Output = Reply> + Send + 'static, BrokerError> {
        let mut w = Writer::new();
        w.str(queue);
        m.encode(&mut w);
        self.request_deferred(op::PUB_QUEUE, w.0).await
    }

    /// Enqueue many tasks in one request: one lock, one disk write and one reply on the
    /// broker. Each message gets its own result: its sequence number, or the error code
    /// it was refused with (e.g. LIMIT_EXCEEDED). Prefer `queue_producer` for automatic
    /// batching.
    pub async fn publish_queue_batch(
        &self,
        queue: &str,
        msgs: &[Message],
    ) -> std::result::Result<Vec<std::result::Result<u64, u8>>, BrokerError> {
        let reply = self.publish_queue_batch_deferred(queue, msgs).await?.await?;
        parse_batch_reply(&reply)
    }

    pub async fn publish_queue_batch_deferred(
        &self,
        queue: &str,
        msgs: &[Message],
    ) -> std::result::Result<impl std::future::Future<Output = Reply> + Send + 'static, BrokerError> {
        let mut w = Writer::new();
        w.str(queue);
        w.varint(msgs.len() as u64);
        for m in msgs {
            m.encode(&mut w);
        }
        self.request_deferred(op::PUB_QUEUE_BATCH, w.0).await
    }

    /// Acknowledge many deliveries with one frame (one ack-journal write on the broker).
    /// Unknown or already-settled tags are skipped. Returns how many were acknowledged.
    pub async fn ack_batch(&self, queue: &str, tags: &[u64]) -> std::result::Result<u64, BrokerError> {
        let reply = self.request(op::Q_ACK_BATCH, encode_tags(queue, tags)).await?;
        Reader::new(&reply).varint().map_err(|e| BrokerError::transport(e.to_string()))
    }

    /// Batch ack without waiting for the reply (fire-and-forget; a lost ack only means
    /// a redelivery).
    pub async fn ack_batch_nowait(&self, queue: &str, tags: &[u64]) -> std::result::Result<(), BrokerError> {
        self.send(op::Q_ACK_BATCH, 0, &encode_tags(queue, tags)).await
    }

    /// An auto-batching producer for one queue. Adaptive by default (`linger` zero): a
    /// message is sent at once while fewer than `max_in_flight` batches await the broker,
    /// so a lone message pays no extra latency; under load, messages accumulate while
    /// batches are in flight and travel together. A non-zero `linger` additionally waits
    /// up to that long to fill a batch (like Kafka's `linger.ms`).
    pub fn queue_producer(&self, queue: &str, max_batch: usize, linger: Duration) -> QueueProducer {
        self.queue_producer_with(queue, max_batch, linger, 4)
    }

    /// Like `queue_producer`, with the number of batches allowed in flight. A smaller
    /// window makes batches larger under load (more throughput per CPU) without adding
    /// latency at low load, where nothing is in flight.
    pub fn queue_producer_with(&self, queue: &str, max_batch: usize, linger: Duration, max_in_flight: usize) -> QueueProducer {
        QueueProducer::start(self.clone(), queue.to_string(), max_batch.max(1), linger, max_in_flight)
    }

    /// An auto-batching acknowledger for one queue (fire-and-forget batch acks).
    pub fn acker(&self, queue: &str, max_batch: usize, linger: Duration) -> Acker {
        Acker::start(self.clone(), queue.to_string(), max_batch.max(1), linger)
    }

    /// Acknowledge without waiting for the broker's reply (fire-and-forget, like a
    /// NATS ack). Still reliable: a lost ack only means a redelivery.
    pub async fn ack_nowait(&self, queue: &str, tag: u64) -> std::result::Result<(), BrokerError> {
        let mut w = Writer::new();
        w.str(queue);
        w.varint(tag);
        w.u8(0);
        self.send(op::Q_ACK, 0, &w.0).await
    }

    /// Subscribe to a subject filter (`*` one token, `>` the rest). Every
    /// subscriber receives every matching message (no queue group = broadcast).
    pub async fn subscribe(&self, filter: &str) -> std::result::Result<Subscription, BrokerError> {
        let sid = self.inner.next_sid.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::unbounded_channel();
        self.inner.subs.lock().unwrap().insert(sid, tx);
        let mut w = Writer::new();
        w.str(filter);
        w.str("");
        w.varint(0);
        w.varint(sid);
        if let Err(e) = self.request(op::SUB, w.0).await {
            self.inner.subs.lock().unwrap().remove(&sid);
            return Err(e);
        }
        Ok(Subscription { sid, rx, client: self.clone() })
    }

    /// Start consuming a queue with at most `prefetch` unacknowledged deliveries.
    pub async fn consume(&self, queue: &str, prefetch: u32) -> std::result::Result<Consumer, BrokerError> {
        let mut w = Writer::new();
        w.str(queue);
        w.varint(u64::from(prefetch));
        // Register the channel before the reply can race with the first DELIVER.
        let (tx, rx) = mpsc::unbounded_channel();
        let reply = {
            let fut = self.request_deferred(op::Q_CONSUME, w.0).await?;
            fut.await?
        };
        let id = Reader::new(&reply).varint().map_err(|e| BrokerError::transport(e.to_string()))?;
        {
            let mut consumers = self.inner.consumers.lock().unwrap();
            if let Some(parked) = self.inner.early.lock().unwrap().remove(&id) {
                let _ = tx.send(parked);
            }
            consumers.insert(id, tx);
        }
        Ok(Consumer { id, queue: queue.to_string(), rx, buf: std::collections::VecDeque::new(), client: self.clone() })
    }

    pub async fn ack(&self, queue: &str, tag: u64) -> std::result::Result<(), BrokerError> {
        let mut w = Writer::new();
        w.str(queue);
        w.varint(tag);
        w.u8(0);
        self.request(op::Q_ACK, w.0).await.map(|_| ())
    }

    /// Negative acknowledgement: requeue (after `delay_ms`, or the queue's backoff
    /// policy when None) or, with `requeue = false`, dead-letter the task.
    pub async fn nack(&self, queue: &str, tag: u64, requeue: bool, delay_ms: Option<i64>) -> std::result::Result<(), BrokerError> {
        let mut w = Writer::new();
        w.str(queue);
        w.varint(tag);
        w.u8(u8::from(requeue));
        w.svarint(delay_ms.unwrap_or(-1));
        self.request(op::Q_NACK, w.0).await.map(|_| ())
    }

    /// Management operation (create streams/queues, inspect state, ...).
    pub async fn admin(&self, req: Value) -> std::result::Result<Value, BrokerError> {
        let body = serde_json::to_vec(&req).map_err(|e| BrokerError::transport(e.to_string()))?;
        let reply = self.request(op::ADMIN, body).await?;
        Ok(serde_json::from_slice(&reply).unwrap_or(Value::Null))
    }

    /// Create-if-missing (idempotent: "already exists" is success).
    pub async fn ensure(&self, op_name: &str, config: Value) -> std::result::Result<(), BrokerError> {
        match self.admin(json!({"op": op_name, "config": config})).await {
            Ok(_) => Ok(()),
            Err(e) if e.code == code::ALREADY_EXISTS => Ok(()),
            Err(e) => Err(e),
        }
    }
}

pub struct Subscription {
    sid: u64,
    rx: mpsc::UnboundedReceiver<Message>,
    client: Client,
}
impl Subscription {
    /// Next message; None when the connection is gone (resubscribe on a new one).
    pub async fn next(&mut self) -> Option<Message> {
        self.rx.recv().await
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        self.client.inner.subs.lock().unwrap().remove(&self.sid);
        let client = self.client.clone();
        let sid = self.sid;
        if !client.is_closed()
            && let Ok(h) = tokio::runtime::Handle::try_current()
        {
            h.spawn(async move {
                let mut w = Writer::new();
                w.varint(sid);
                let _ = client.send(op::UNSUB, 0, &w.0).await;
            });
        }
    }
}

fn encode_tags(queue: &str, tags: &[u64]) -> Vec<u8> {
    let mut w = Writer::new();
    w.str(queue);
    w.varint(tags.len() as u64);
    for t in tags {
        w.varint(*t);
    }
    w.0
}

fn parse_batch_reply(reply: &[u8]) -> std::result::Result<Vec<std::result::Result<u64, u8>>, BrokerError> {
    let mut r = Reader::new(reply);
    let parse = |r: &mut Reader<'_>| -> Result<Vec<std::result::Result<u64, u8>>> {
        let n = r.varint()?;
        let mut out = Vec::with_capacity(n as usize);
        for _ in 0..n {
            let code = r.u8()?;
            let seq = r.varint()?;
            out.push(if code == 0 { Ok(seq) } else { Err(code) });
        }
        Ok(out)
    };
    parse(&mut r).map_err(|e| BrokerError::transport(format!("bad batch reply: {e}")))
}

type PubWaiter = oneshot::Sender<std::result::Result<u64, BrokerError>>;

/// Auto-batching publisher (see `Client::queue_producer`). Cheap to clone.
#[derive(Clone)]
pub struct QueueProducer {
    tx: mpsc::UnboundedSender<(Message, PubWaiter)>,
}

impl QueueProducer {
    fn start(client: Client, queue: String, max_batch: usize, linger: Duration, max_in_flight: usize) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<(Message, PubWaiter)>();
        let in_flight = Arc::new(tokio::sync::Semaphore::new(max_in_flight.max(1)));
        tokio::spawn(async move {
            while let Some(first) = rx.recv().await {
                let mut batch = vec![first];
                let drain = |batch: &mut Vec<(Message, PubWaiter)>, rx: &mut mpsc::UnboundedReceiver<(Message, PubWaiter)>| {
                    while batch.len() < max_batch {
                        match rx.try_recv() {
                            Ok(x) => batch.push(x),
                            Err(_) => break,
                        }
                    }
                };
                drain(&mut batch, &mut rx);
                if batch.len() < max_batch && !linger.is_zero() {
                    let deadline = tokio::time::Instant::now() + linger;
                    while batch.len() < max_batch {
                        match tokio::time::timeout_at(deadline, rx.recv()).await {
                            Ok(Some(x)) => batch.push(x),
                            _ => break,
                        }
                    }
                }
                // Back-pressure batching: while the in-flight window is full, more
                // messages accumulate and join this batch.
                let Ok(permit) = in_flight.clone().acquire_owned().await else { break };
                drain(&mut batch, &mut rx);
                let (msgs, waiters): (Vec<Message>, Vec<PubWaiter>) = batch.into_iter().unzip();
                match client.publish_queue_batch_deferred(&queue, &msgs).await {
                    Err(e) => {
                        drop(permit);
                        for w in waiters {
                            let _ = w.send(Err(e.clone()));
                        }
                    }
                    Ok(reply) => {
                        // Several batches may be in flight: results are routed when the reply lands.
                        tokio::spawn(async move {
                            let _permit = permit;
                            match reply.await.and_then(|r| parse_batch_reply(&r)) {
                                Ok(results) => {
                                    for (w, r) in waiters.into_iter().zip(results.into_iter()) {
                                        let _ = w.send(r.map_err(|code| BrokerError { code, message: "refused by the broker".into() }));
                                    }
                                }
                                Err(e) => {
                                    for w in waiters {
                                        let _ = w.send(Err(e.clone()));
                                    }
                                }
                            }
                        });
                    }
                }
            }
        });
        QueueProducer { tx }
    }

    /// Enqueue one task; resolves with its sequence number once the batch is stored.
    pub fn publish(&self, m: Message) -> impl std::future::Future<Output = std::result::Result<u64, BrokerError>> + Send + 'static {
        let (tx, rx) = oneshot::channel();
        let sent = self.tx.send((m, tx)).is_ok();
        async move {
            if !sent {
                return Err(BrokerError::transport("producer closed"));
            }
            rx.await.unwrap_or_else(|_| Err(BrokerError::transport("producer closed")))
        }
    }
}

/// Auto-batching acknowledger (see `Client::acker`). Cheap to clone.
#[derive(Clone)]
pub struct Acker {
    tx: mpsc::UnboundedSender<u64>,
}

impl Acker {
    fn start(client: Client, queue: String, max_batch: usize, linger: Duration) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<u64>();
        tokio::spawn(async move {
            while let Some(first) = rx.recv().await {
                let mut tags = vec![first];
                while tags.len() < max_batch {
                    match rx.try_recv() {
                        Ok(t) => tags.push(t),
                        Err(_) => break,
                    }
                }
                if tags.len() < max_batch && !linger.is_zero() {
                    let deadline = tokio::time::Instant::now() + linger;
                    while tags.len() < max_batch {
                        match tokio::time::timeout_at(deadline, rx.recv()).await {
                            Ok(Some(t)) => tags.push(t),
                            _ => break,
                        }
                    }
                }
                let _ = client.ack_batch_nowait(&queue, &tags).await;
            }
        });
        Acker { tx }
    }

    pub fn ack(&self, tag: u64) {
        let _ = self.tx.send(tag);
    }
}

pub struct Consumer {
    pub id: u64,
    pub queue: String,
    rx: mpsc::UnboundedReceiver<Vec<Delivery>>,
    buf: std::collections::VecDeque<Delivery>,
    client: Client,
}
impl Consumer {
    /// Next delivery; None when the connection is gone (unacked deliveries are
    /// requeued by the server and go to another consumer).
    pub async fn next(&mut self) -> Option<Delivery> {
        loop {
            if let Some(d) = self.buf.pop_front() {
                return Some(d);
            }
            self.buf.extend(self.rx.recv().await?);
        }
    }
}
impl Drop for Consumer {
    fn drop(&mut self) {
        self.client.inner.consumers.lock().unwrap().remove(&self.id);
        let client = self.client.clone();
        let (queue, id) = (self.queue.clone(), self.id);
        if !client.is_closed()
            && let Ok(h) = tokio::runtime::Handle::try_current()
        {
            h.spawn(async move {
                let mut w = Writer::new();
                w.str(&queue);
                w.varint(id);
                let _ = client.send(op::Q_CANCEL, 0, &w.0).await;
            });
        }
    }
}

async fn read_loop(mut rd: OwnedReadHalf, inner: Arc<Inner>) {
    let mut buf: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut chunk = vec![0u8; 64 * 1024];
    let err = loop {
        let n = match rd.read(&mut chunk).await {
            Ok(0) => break "connection closed by server".to_string(),
            Ok(n) => n,
            Err(e) => break e.to_string(),
        };
        buf.extend_from_slice(&chunk[..n]);
        let mut off = 0;
        let mut deliveries: HashMap<u64, Vec<Delivery>> = HashMap::new();
        while buf.len() - off >= 4 {
            let len = u32::from_le_bytes(buf[off..off + 4].try_into().unwrap()) as usize;
            if len < 5 || buf.len() - off < 4 + len {
                break;
            }
            let op_code = buf[off + 4];
            let corr = u32::from_le_bytes(buf[off + 5..off + 9].try_into().unwrap());
            let body = &buf[off + 9..off + 4 + len];
            dispatch(&inner, op_code, corr, body, &mut deliveries);
            off += 4 + len;
        }
        buf.drain(..off);
        if !deliveries.is_empty() {
            let consumers = inner.consumers.lock().unwrap();
            for (cid, ds) in deliveries {
                match consumers.get(&cid) {
                    Some(tx) => {
                        let _ = tx.send(ds);
                    }
                    None => inner.early.lock().unwrap().entry(cid).or_default().extend(ds),
                }
            }
        }
    };
    inner.closed.store(true, Ordering::Release);
    for (_, tx) in inner.pending.lock().unwrap().drain() {
        let _ = tx.send(Err(BrokerError::transport(err.clone())));
    }
    inner.subs.lock().unwrap().clear(); // ends every Subscription::next()
    inner.consumers.lock().unwrap().clear();
    inner.early.lock().unwrap().clear();
}

fn dispatch(inner: &Inner, op_code: u8, corr: u32, body: &[u8], deliveries: &mut HashMap<u64, Vec<Delivery>>) {
    match op_code {
        op::OK | op::ERR => {
            let reply = if op_code == op::OK {
                Ok(body.to_vec())
            } else {
                let mut r = Reader::new(body);
                let code = r.u8().unwrap_or(0);
                Err(BrokerError { code, message: r.string().unwrap_or_default() })
            };
            if corr == 0 {
                if let Err(e) = reply {
                    eprintln!("⚠️ rstratix: {e}");
                }
                return;
            }
            if let Some(tx) = inner.pending.lock().unwrap().remove(&corr) {
                let _ = tx.send(reply);
            }
        }
        op::MSG => {
            let mut r = Reader::new(body);
            if let (Ok(sid), Ok(m)) = (r.varint(), Message::decode(&mut Reader::new(&body[r.pos..]))) {
                if let Some(tx) = inner.subs.lock().unwrap().get(&sid) {
                    let _ = tx.send(m);
                }
            }
        }
        op::DELIVER => {
            let mut r = Reader::new(body);
            let parsed = (|| -> Result<Delivery> {
                let queue = r.string()?;
                let consumer = r.varint()?;
                let tag = r.varint()?;
                let delivery_count = r.varint()?;
                let redelivered = r.u8()? != 0;
                let message = Message::decode(&mut r)?;
                Ok(Delivery { queue, consumer, tag, delivery_count, redelivered, message })
            })();
            if let Ok(d) = parsed {
                deliveries.entry(d.consumer).or_default().push(d);  // routed after the whole read is parsed
            }
        }
        _ => {} // PONG and others: nothing to route
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varint_and_message_round_trip() {
        let mut m = Message::new("crawl.events.abc", br#"{"type":"page_crawled"}"#.to_vec());
        m.msg_id = Some("id-1".into());
        m.headers.push(("k".into(), "v".into()));
        let mut w = Writer::new();
        m.encode(&mut w);
        let d = Message::decode(&mut Reader::new(&w.0)).unwrap();
        assert_eq!(d.subject, m.subject);
        assert_eq!(d.payload, m.payload);
        assert_eq!(d.msg_id.as_deref(), Some("id-1"));
        assert_eq!(d.headers, m.headers);
        let mut w = Writer::new();
        for v in [0i64, -1, 1, i64::MIN, i64::MAX, 300] {
            w.svarint(v);
        }
        let mut r = Reader::new(&w.0);
        for v in [0i64, -1, 1, i64::MIN, i64::MAX, 300] {
            assert_eq!(r.svarint().unwrap(), v);
        }
    }
}
