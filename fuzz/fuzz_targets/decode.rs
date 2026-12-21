//! Feeds arbitrary bytes to every decoder. Decoders must return errors, never panic or hang.
#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use pubsub_proto::{
    ClientMessage, ClientSession, FrameReader, Limits, Role, ServerMessage, ServerSession,
    TopicStreamReader, read_datagram,
};

fuzz_target!(|data: &[u8]| {
    let limits = Limits::default();
    let bytes = Bytes::copy_from_slice(data);

    let _ = ClientMessage::decode(bytes.clone(), &limits);
    let _ = ServerMessage::decode(bytes.clone());
    let with_publisher = data.len() % 2 == 0;
    let _ = pubsub_proto::PositionUpdate::decode(bytes.clone());
    for _ in read_datagram(bytes, with_publisher) {}

    // Stream readers, fed in chunks whose size comes from the first byte.
    let chunk = usize::from(data.first().copied().unwrap_or(1)).max(1);
    let mut control = FrameReader::new(limits.max_control_frame_len());
    let mut topic = TopicStreamReader::new(limits.max_payload_len, with_publisher);
    // Sessions see whatever decodes, in order: they must never panic on peer input.
    let mut server = ServerSession::new();
    let mut client = ClientSession::new(Role::DedicatedServer);
    for c in data.chunks(chunk) {
        control.push(c);
        while let Ok(Some(body)) = control.next_frame() {
            if let Ok(msg) = ClientMessage::decode(body.clone(), &limits)
                && let Ok(pubsub_proto::Input::Hello { .. }) = server.handle(msg)
            {
                let _ = server.accept(pubsub_proto::ClientId(1));
            }
            if let Ok(msg) = ServerMessage::decode(body) {
                let _ = client.handle(msg);
            }
        }
        topic.push(c);
        while let Ok(Some(_)) = topic.next_message() {}
    }
});
