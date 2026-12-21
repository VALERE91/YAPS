//! Outbox costs: what a shard pays per subscriber on fan-out, and what a send task pays to
//! drain.

use std::hint::black_box;

use bytes::Bytes;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use pubsub_net::{Data, Outbox};
use pubsub_proto::{ClientId, Reliability, ServerMessage, TopicAlias};

const N: u64 = 10_000;

fn data(topic: u32, key: u64, payload: &Bytes) -> Data {
    Data {
        topic: TopicAlias(topic),
        publisher: Some(ClientId(1)),
        key,
        payload: payload.clone(),
    }
}

fn fanout(c: &mut Criterion) {
    let payload = Bytes::from_static(&[0; 64]);
    let mut g = c.benchmark_group("outbox");
    g.throughput(Throughput::Elements(N));

    // One subscriber outbox per message, like a shard fanning a publish out to N players.
    let outboxes: Vec<Outbox<ServerMessage>> = (0..N).map(|_| Outbox::new(1 << 30)).collect();
    g.bench_function("fanout_unreliable_to_10k_outboxes", |b| {
        b.iter(|| {
            for o in &outboxes {
                o.push_data(Reliability::Unreliable, data(1, 1, &payload))
                    .unwrap();
            }
        });
        for o in &outboxes {
            black_box(o.take());
        }
    });

    let o = Outbox::<ServerMessage>::new(1 << 30);
    g.bench_function("push_10k_reliable_then_take", |b| {
        b.iter(|| {
            for i in 0..N {
                let topic = u32::try_from(i % 64).unwrap();
                o.push_data(Reliability::Reliable, data(topic, 1, &payload))
                    .unwrap();
            }
            black_box(o.take())
        });
    });

    g.bench_function("push_10k_unreliable_conflating_100_keys_then_take", |b| {
        b.iter(|| {
            for i in 0..N {
                o.push_data(Reliability::Unreliable, data(1, i % 100, &payload))
                    .unwrap();
            }
            black_box(o.take())
        });
    });
    g.finish();
}

criterion_group!(benches, fanout);
criterion_main!(benches);
