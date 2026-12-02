// Neutral single-node broker benchmark: each broker through its standard client.
//
//   brokerbench <broker> <workload> <mode>
//     broker:   kafka | nats-core | nats-js | rstratix
//     workload: events (1 producer -> 2 independent subscribers, each gets every message)
//               jobs   (4 producers -> durable queue -> 4 competing workers, acked)
//     mode:     throughput (N messages, pipelined, window W) | latency (fixed rate R for T s)
//   env: N (200000), W (1000 in-flight), R (10000 msg/s), T (5 s), SIZE (256 bytes)
//
// Payload: first 8 bytes = send time (µs since epoch), rest padding.
// Prints: RESULT {json}

use rstratix as rstratix_client;  // clients/rust

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use serde_json::json;
use tokio::sync::{Mutex, Semaphore};

fn now_us() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as u64
}
fn env_n(k: &str, d: u64) -> u64 {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

/// Shared measurement: delivered count + latency samples.
#[derive(Clone)]
struct Sink {
    got: Arc<AtomicUsize>,
    lat: Arc<Mutex<Vec<u32>>>,
    sample: bool,
}
impl Sink {
    fn new(sample: bool) -> Self {
        Self { got: Arc::new(AtomicUsize::new(0)), lat: Arc::new(Mutex::new(Vec::new())), sample }
    }
    async fn record(&self, payload: &[u8]) {
        if self.sample && payload.len() >= 8 {
            let sent = u64::from_le_bytes(payload[..8].try_into().unwrap());
            self.lat.lock().await.push(now_us().saturating_sub(sent).min(u32::MAX as u64) as u32);
        }
        self.got.fetch_add(1, Ordering::Relaxed);
    }
}

fn payload(size: usize) -> Vec<u8> {
    let mut p = vec![b'x'; size.max(8)];
    p[..8].copy_from_slice(&now_us().to_le_bytes());
    p
}

/// Producer schedule: throughput = as fast as the window allows; latency = paced.
struct Plan {
    total: u64,
    rate: u64,
    window: usize,
    size: usize,
}

async fn paced<F, Fut>(plan: &Plan, producers: u64, mut send: F)
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    // Each producer task calls this with its share; rate split across producers.
    let share = plan.total / producers;
    if plan.rate == 0 {
        for i in 0..share {
            send(i).await;
        }
        return;
    }
    let per_ms = (plan.rate as f64 / producers as f64) / 1000.0;
    let start = Instant::now();
    let mut sent = 0u64;
    while sent < share {
        let due = ((start.elapsed().as_secs_f64() * 1000.0) * per_ms) as u64 + 1;
        while sent < due.min(share) {
            send(sent).await;
            sent += 1;
        }
        tokio::time::sleep(Duration::from_micros(200)).await;
    }
}

fn pct(v: &mut [u32]) -> serde_json::Value {
    if v.is_empty() {
        return json!(null);
    }
    v.sort_unstable();
    let p = |q: f64| v[((q * v.len() as f64) as usize).min(v.len() - 1)] as f64 / 1000.0;
    json!({"p50_ms": p(0.5), "p95_ms": p(0.95), "p99_ms": p(0.99), "p999_ms": p(0.999), "max_ms": v[v.len() - 1] as f64 / 1000.0})
}

async fn wait_for(got: &AtomicUsize, want: usize, secs: u64) -> bool {
    let end = Instant::now() + Duration::from_secs(secs);
    while got.load(Ordering::Relaxed) < want {
        if Instant::now() > end {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    true
}

// ======================================================================= Kafka
mod kafka {
    use super::*;
    use rdkafka::ClientConfig;
    use rdkafka::Message;
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;
    use rdkafka::consumer::{Consumer, StreamConsumer};
    use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
    use rdkafka::util::Timeout;

    fn base() -> ClientConfig {
        let mut c = ClientConfig::new();
        c.set("bootstrap.servers", std::env::var("KAFKA").unwrap_or("127.0.0.1:9092".into()));
        c
    }
    pub async fn create(topic: &str, partitions: i32) {
        let admin: AdminClient<DefaultClientContext> = base().create().unwrap();
        admin.create_topics(&[NewTopic::new(topic, partitions, TopicReplication::Fixed(1))], &AdminOptions::new()).await.unwrap();
    }
    pub fn producer() -> FutureProducer {
        // Tuned for throughput with full durability acknowledgement.
        base()
            .set("acks", "all")
            .set("linger.ms", "2")
            .set("batch.size", "262144")
            .set("compression.type", "none")
            .set("queue.buffering.max.messages", "1000000")
            .create()
            .unwrap()
    }
    pub async fn consumer(topic: &str, group: &str, sink: Sink) -> tokio::task::JoinHandle<()> {
        let c: StreamConsumer = base()
            .set("group.id", group)
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "true")
            .set("fetch.wait.max.ms", "5")
            .set("enable.partition.eof", "false")
            .create()
            .unwrap();
        c.subscribe(&[topic]).unwrap();
        tokio::spawn(async move {
            let mut s = c.stream();
            while let Some(Ok(m)) = s.next().await {
                sink.record(m.payload().unwrap_or_default()).await;
            }
        })
    }
    pub async fn produce(topic: String, plan: Arc<Plan>, producers: u64) {
        let p = Arc::new(producer());
        let mut hs = Vec::new();
        for _ in 0..producers {
            let (p, plan, topic) = (p.clone(), plan.clone(), topic.clone());
            hs.push(tokio::spawn(async move {
                let win = Arc::new(Semaphore::new(plan.window));
                paced(&plan, producers, |i| {
                    let (p, win, topic, size) = (p.clone(), win.clone(), topic.clone(), plan.size);
                    async move {
                        let permit = win.acquire_owned().await.unwrap();
                        let key = i.to_string();
                        let fut = p.send_result(FutureRecord::to(&topic).payload(&payload(size)).key(&key)).ok().unwrap();
                        tokio::spawn(async move {
                            let _ = fut.await;
                            drop(permit);
                        });
                    }
                })
                .await;
                let _ = win.acquire_many(plan.window as u32).await; // all acked
            }));
        }
        for h in hs {
            h.await.unwrap();
        }
        let _ = p.flush(Timeout::After(Duration::from_secs(30)));
    }
}

// ======================================================================= NATS
mod nats {
    use super::*;
    use async_nats::jetstream::{self, consumer::pull, stream};

    pub async fn connect() -> async_nats::Client {
        async_nats::connect(std::env::var("NATS").unwrap_or("nats://127.0.0.1:4222".into())).await.unwrap()
    }
    pub async fn core_sub(c: &async_nats::Client, subject: &str, sink: Sink) -> tokio::task::JoinHandle<()> {
        let mut s = c.subscribe(subject.to_string()).await.unwrap();
        tokio::spawn(async move {
            while let Some(m) = s.next().await {
                sink.record(&m.payload).await;
            }
        })
    }
    pub async fn core_pub(c: async_nats::Client, subject: String, plan: Arc<Plan>) {
        paced(&plan, 1, |_| {
            let (c, s, size) = (c.clone(), subject.clone(), plan.size);
            async move {
                c.publish(s, payload(size).into()).await.unwrap();
            }
        })
        .await;
        c.flush().await.unwrap();
    }
    pub async fn js_stream(c: &async_nats::Client, name: &str, subject: &str, work_queue: bool) -> jetstream::stream::Stream {
        let js = jetstream::new(c.clone());
        js.create_stream(stream::Config {
            name: name.into(),
            subjects: vec![subject.into()],
            storage: stream::StorageType::File,
            retention: if work_queue { stream::RetentionPolicy::WorkQueue } else { stream::RetentionPolicy::Limits },
            ..Default::default()
        })
        .await
        .unwrap()
    }
    pub async fn js_consumer(st: &jetstream::stream::Stream, durable: &str, ack: bool, sink: Sink, workers: usize) -> Vec<tokio::task::JoinHandle<()>> {
        let cons = st
            .create_consumer(pull::Config {
                durable_name: Some(durable.into()),
                ack_policy: if ack { jetstream::consumer::AckPolicy::Explicit } else { jetstream::consumer::AckPolicy::None },
                max_ack_pending: 100_000,
                ..Default::default()
            })
            .await
            .unwrap();
        let mut hs = Vec::new();
        for _ in 0..workers {
            let (cons, sink) = (cons.clone(), sink.clone());
            hs.push(tokio::spawn(async move {
                let mut msgs = cons.stream().max_messages_per_batch(500).messages().await.unwrap();
                while let Some(Ok(m)) = msgs.next().await {
                    sink.record(&m.payload).await;
                    if ack {
                        let _ = m.ack().await; // fire-and-forget ack (not double_ack)
                    }
                }
            }));
        }
        hs
    }
    pub async fn js_pub(c: async_nats::Client, subject: String, plan: Arc<Plan>, producers: u64) {
        let mut hs = Vec::new();
        for _ in 0..producers {
            let js = jetstream::new(c.clone());
            let (plan, subject) = (plan.clone(), subject.clone());
            hs.push(tokio::spawn(async move {
                let win = Arc::new(Semaphore::new(plan.window));
                paced(&plan, producers, |_| {
                    let (js, win, s, size) = (js.clone(), win.clone(), subject.clone(), plan.size);
                    async move {
                        let permit = win.acquire_owned().await.unwrap();
                        let ack = js.publish(s, payload(size).into()).await.unwrap();
                        tokio::spawn(async move {
                            let _ = ack.await;
                            drop(permit);
                        });
                    }
                })
                .await;
                let _ = win.acquire_many(plan.window as u32).await;
            }));
        }
        for h in hs {
            h.await.unwrap();
        }
    }
}

// ======================================================================= RStratix
mod rsx {
    use super::rstratix_client::{Client, Message, Options};
    use super::*;

    pub async fn connect(name: &str) -> Client {
        Client::connect(Options::from_env(name)).await.unwrap()
    }
    pub async fn sub(subject: &str, sink: Sink) -> (Client, tokio::task::JoinHandle<()>) {
        let c = connect("bench-sub").await;
        let mut s = c.subscribe(subject).await.unwrap();
        (c, tokio::spawn(async move {
            while let Some(m) = s.next().await {
                sink.record(&m.payload).await;
            }
        }))
    }
    pub async fn workers(queue: &str, n: usize, sink: Sink) -> Vec<Client> {
        let mut cs = Vec::new();
        for _ in 0..n {
            let c = connect("bench-worker").await;
            let mut cons = c.consume(queue, 500).await.unwrap();
            let (c2, sink) = (c.clone(), sink.clone());
            let batch = std::env::var("RSX_BATCH").map(|v| v != "0").unwrap_or(true);
            let acker = c.acker(queue, 500, Duration::ZERO);
            tokio::spawn(async move {
                while let Some(d) = cons.next().await {
                    sink.record(&d.message.payload).await;
                    if batch {
                        acker.ack(d.tag);
                    } else {
                        let _ = c2.ack_nowait(&d.queue, d.tag).await;
                    }
                }
            });
            cs.push(c);
        }
        cs
    }
    pub async fn produce(target: String, queue: bool, plan: Arc<Plan>, producers: u64) {
        let mut hs = Vec::new();
        for _ in 0..producers {
            let c = connect("bench-pub").await;
            let (plan, target) = (plan.clone(), target.clone());
            // Queue publishes go through the auto-batching producer (linger 2 ms, like the
            // Kafka producer's linger.ms=2) unless RSX_BATCH=0.
            let batch = queue && std::env::var("RSX_BATCH").map(|v| v != "0").unwrap_or(true);
            let producer = c.queue_producer_with(&target, 1000, Duration::from_millis(std::env::var("RSX_LINGER_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(0)), std::env::var("RSX_INFLIGHT").ok().and_then(|v| v.parse().ok()).unwrap_or(4));
            hs.push(tokio::spawn(async move {
                let win = Arc::new(Semaphore::new(plan.window));
                paced(&plan, producers, |_| {
                    let (c, win, t, size, producer) = (c.clone(), win.clone(), target.clone(), plan.size, producer.clone());
                    async move {
                        let permit = win.acquire_owned().await.unwrap();
                        let m = Message::new(t.clone(), payload(size));
                        if batch {
                            let fut = producer.publish(m);
                            tokio::spawn(async move {
                                let _ = fut.await;
                                drop(permit);
                            });
                            return;
                        }
                        let fut = if queue {
                            futures::future::Either::Left(c.publish_queue_deferred(&t, &m).await.unwrap())
                        } else {
                            futures::future::Either::Right(c.publish_deferred(&m).await.unwrap())
                        };
                        tokio::spawn(async move {
                            let _ = fut.await;
                            drop(permit);
                        });
                    }
                })
                .await;
                let _ = win.acquire_many(plan.window as u32).await;
            }));
        }
        for h in hs {
            h.await.unwrap();
        }
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (broker, workload, mode) = (args[1].clone(), args[2].clone(), args[3].clone());
    let latency_mode = mode == "latency";
    let rate = if latency_mode { env_n("R", 10_000) } else { 0 };
    let total = if latency_mode { rate * env_n("T", 5) } else { env_n("N", 200_000) };
    let plan = Arc::new(Plan { total, rate, window: env_n("W", 1000) as usize, size: env_n("SIZE", 256) as usize });
    let run = uuid::Uuid::new_v4().simple().to_string()[..12].to_string();
    let sink = Sink::new(true);
    let producers: u64 = if workload == "jobs" { 4 } else { 1 };
    let (subs, expect) = if workload == "events" { (2usize, total as usize * 2) } else { (4, total as usize) };

    // ---- set up consumers first
    let mut keep_rsx = Vec::new();
    let mut _keep_nats = None;
    match (broker.as_str(), workload.as_str()) {
        ("kafka" | "redpanda", "events") => {
            let t = format!("ev-{run}");
            kafka::create(&t, 1).await;
            for g in 0..2 {
                kafka::consumer(&t, &format!("g{g}-{run}"), sink.clone()).await;
            }
        }
        ("kafka" | "redpanda", "jobs") => {
            let t = format!("jobs-{run}");
            kafka::create(&t, 8).await;
            for _ in 0..4 {
                kafka::consumer(&t, &format!("workers-{run}"), sink.clone()).await;
            }
        }
        ("nats-core", "events") => {
            let c = nats::connect().await;
            for _ in 0..2 {
                nats::core_sub(&nats::connect().await, &format!("ev.{run}"), sink.clone()).await;
            }
            _keep_nats = Some(c);
        }
        ("nats-js", "events") => {
            let c = nats::connect().await;
            let st = nats::js_stream(&c, &format!("EV{run}"), &format!("ev.{run}"), false).await;
            for g in 0..2 {
                nats::js_consumer(&st, &format!("g{g}"), false, sink.clone(), 1).await;
            }
            _keep_nats = Some(c);
        }
        ("nats-js", "jobs") => {
            let c = nats::connect().await;
            let st = nats::js_stream(&c, &format!("JOB{run}"), &format!("jobs.{run}"), true).await;
            nats::js_consumer(&st, "workers", true, sink.clone(), 4).await;
            _keep_nats = Some(c);
        }
        ("rstratix", "events") => {
            let admin = rsx::connect("bench-admin").await;
            admin.ensure("stream.create", json!({"name": format!("ev{run}"), "subjects": [format!("ev.{run}")], "storage": "file"})).await.unwrap();
            for _ in 0..2 {
                keep_rsx.push(rsx::sub(&format!("ev.{run}"), sink.clone()).await.0);
            }
            keep_rsx.push(admin);
        }
        ("rstratix", "jobs") => {
            let admin = rsx::connect("bench-admin").await;
            admin.ensure("queue.create", json!({"name": format!("jobs{run}")})).await.unwrap();
            keep_rsx.extend(rsx::workers(&format!("jobs{run}"), 4, sink.clone()).await);
            keep_rsx.push(admin);
        }
        _ => panic!("unsupported combination {broker} {workload}"),
    }
    // Kafka consumer groups need time for partition assignment.
    tokio::time::sleep(Duration::from_millis(if broker == "kafka" || broker == "redpanda" { 6000 } else { 500 })).await;

    // ---- produce
    let t0 = Instant::now();
    let produced = Arc::new(AtomicU64::new(0));
    match (broker.as_str(), workload.as_str()) {
        ("kafka" | "redpanda", "events") => kafka::produce(format!("ev-{run}"), plan.clone(), 1).await,
        ("kafka" | "redpanda", "jobs") => kafka::produce(format!("jobs-{run}"), plan.clone(), producers).await,
        ("nats-core", _) => nats::core_pub(nats::connect().await, format!("ev.{run}"), plan.clone()).await,
        ("nats-js", "events") => nats::js_pub(nats::connect().await, format!("ev.{run}"), plan.clone(), 1).await,
        ("nats-js", "jobs") => nats::js_pub(nats::connect().await, format!("jobs.{run}"), plan.clone(), producers).await,
        ("rstratix", "events") => rsx::produce(format!("ev.{run}"), false, plan.clone(), 1).await,
        ("rstratix", "jobs") => rsx::produce(format!("jobs{run}"), true, plan.clone(), producers).await,
        _ => unreachable!(),
    }
    produced.store(total, Ordering::Relaxed);
    let produce_s = t0.elapsed().as_secs_f64();
    let complete = wait_for(&sink.got, expect, 120).await;
    let total_s = t0.elapsed().as_secs_f64();
    let got = sink.got.load(Ordering::Relaxed);
    let mut lat = sink.lat.lock().await.clone();
    println!(
        "RESULT {}",
        json!({"broker": broker, "workload": workload, "mode": mode, "messages": total, "subscribers": subs,
               "delivered": got, "expected": expect, "complete": complete,
               "produce_rate_per_s": total as f64 / produce_s,
               "end_to_end_rate_per_s": total as f64 / total_s,
               "latency": pct(&mut lat)})
    );
    // ---- clean up this run's topic / stream / queue so runs do not accumulate state
    match (broker.as_str(), workload.as_str()) {
        ("kafka" | "redpanda", w) => {
            use rdkafka::admin::{AdminClient, AdminOptions};
            use rdkafka::client::DefaultClientContext;
            let admin: AdminClient<DefaultClientContext> = rdkafka::ClientConfig::new()
                .set("bootstrap.servers", std::env::var("KAFKA").unwrap_or("127.0.0.1:9092".into()))
                .create()
                .unwrap();
            let t = if w == "events" { format!("ev-{run}") } else { format!("jobs-{run}") };
            let _ = admin.delete_topics(&[t.as_str()], &AdminOptions::new()).await;
        }
        ("nats-js", w) => {
            let js = async_nats::jetstream::new(nats::connect().await);
            let _ = js.delete_stream(if w == "events" { format!("EV{run}") } else { format!("JOB{run}") }).await;
        }
        ("rstratix", w) => {
            let admin = rsx::connect("bench-admin").await;
            let _ = if w == "events" {
                admin.admin(json!({"op": "stream.delete", "name": format!("ev{run}")})).await
            } else {
                admin.admin(json!({"op": "queue.delete", "name": format!("jobs{run}")})).await
            };
        }
        _ => {}
    }
    drop(keep_rsx);
}
