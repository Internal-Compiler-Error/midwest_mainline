//! A DHT packet, as any host on the internet can send one. Decoding must not panic; a message
//! that decodes must encode, and what it encodes to must decode to a message that encodes the
//! same.
#![no_main]

use libfuzzer_sys::fuzz_target;
use midwest_mainline::message::Krpc;

fuzz_target!(|packet: &[u8]| {
    let Ok(message) = Krpc::decode(packet) else {
        return;
    };
    let encoded = message.encode();
    let again = Krpc::decode(&encoded).expect("a message we encoded decodes");
    assert_eq!(again.encode(), encoded, "{message:?} became {again:?}");
});
