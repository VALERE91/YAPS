//! Codec hot paths: datagram packing and reading, stream frame reading, control decoding.

use std::hint::black_box;

use bytes::{Bytes, BytesMut};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use pubsub_proto::{
    ClientId, ClientMessage, DatagramWriter, Limits, Reliability, Request, RequestId, TopicAlias,
    TopicName, TopicStreamReader, put_frame_header, put_stream_header, read_datagram,
};

const MSGS: usize = 1000;
const PAYLOAD: &[u8] = &[7; 64];

fn pack(c: &mut Criterion) {
    let mut g = c.benchmark_group("datagram");
    g.throughput(Throughput::Elements(MSGS as u64));
    g.bench_function("pack_1000x64B", |b| {
        let mut w = DatagramWriter::new(1200);
        b.iter(|| {
            let mut out = 0;
            for i in 0..MSGS {
                let topic = TopicAlias(u32::try_from(i).unwrap());
                if !w.push(topic, Some(ClientId(9)), PAYLOAD).unwrap() {
                    out += w.take().unwrap().len();
                    w.push(topic, Some(ClientId(9)), PAYLOAD).unwrap();
                }
            }
            out += w.take().map_or(0, |d| d.len());
            black_box(out)
        });
    });

    let mut w = DatagramWriter::new(1200);
    let mut datagrams = Vec::new();
    for i in 0..MSGS {
        let topic = TopicAlias(u32::try_from(i).unwrap());
        if !w.push(topic, None, PAYLOAD).unwrap() {
            datagrams.push(w.take().unwrap());
            w.push(topic, None, PAYLOAD).unwrap();
        }
    }
    datagrams.extend(w.take());
    g.bench_function("read_1000x64B", |b| {
        b.iter(|| {
            let mut n = 0;
            for d in &datagrams {
                for m in read_datagram(d.clone(), false) {
                    n += m.unwrap().payload.len();
                }
            }
            black_box(n)
        });
    });
    g.finish();
}

fn stream(c: &mut Criterion) {
    let mut bytes = Vec::new();
    put_stream_header(&mut bytes, TopicAlias(3));
    for _ in 0..MSGS {
        put_frame_header(&mut bytes, None, PAYLOAD.len());
        bytes.extend_from_slice(PAYLOAD);
    }
    let mut g = c.benchmark_group("stream");
    g.throughput(Throughput::Elements(MSGS as u64));
    g.bench_function("read_1000x64B_in_1500B_chunks", |b| {
        b.iter(|| {
            let mut r = TopicStreamReader::new(1 << 20, false);
            let mut n = 0;
            for chunk in bytes.chunks(1500) {
                r.push(chunk);
                while let Some(m) = r.next_message().unwrap() {
                    n += m.payload.len();
                }
            }
            black_box(n)
        });
    });
    g.finish();
}

fn control(c: &mut Criterion) {
    let msg = ClientMessage::Request {
        id: RequestId(std::num::NonZeroU32::new(1).unwrap()),
        request: Request::CreateTopic {
            name: TopicName::new("world/zone3/npc42").unwrap(),
            reliability: Reliability::Unreliable,
            placement: pubsub_proto::Placement::None,
        },
    };
    let mut buf = BytesMut::new();
    msg.encode(&mut buf);
    // Skip the 4-byte length prefix: decode takes the frame body.
    let body = Bytes::copy_from_slice(&buf[4..]);
    let limits = Limits::default();
    c.bench_function("control/decode_create_topic", |b| {
        b.iter(|| black_box(ClientMessage::decode(body.clone(), &limits).unwrap()));
    });
}

criterion_group!(benches, pack, stream, control);
criterion_main!(benches);
