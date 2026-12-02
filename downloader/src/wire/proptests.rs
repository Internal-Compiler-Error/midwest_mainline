//! Property tests of the message codec: generated messages, where the tests beside them are
//! chosen ones.

use super::*;
use proptest::collection::vec;
use proptest::prelude::*;

fn bytes(max: usize) -> impl Strategy<Value = Bytes> {
    vec(any::<u8>(), 0..max).prop_map(Bytes::from)
}

fn block_ref() -> impl Strategy<Value = BlockRef> {
    any::<(u32, u32, u32)>().prop_map(|(index, begin, length)| BlockRef { index, begin, length })
}

fn hash_request() -> impl Strategy<Value = HashRequest> {
    any::<([u8; 32], u32, u32, u32, u32)>().prop_map(|(root, base, index, length, proof_layers)| HashRequest {
        root,
        base,
        index,
        length,
        proof_layers,
    })
}

/// An id `decode_message` has no message for
fn unknown_id() -> impl Strategy<Value = u8> {
    prop_oneof![10..=12u8, 18..=19u8, 24..=u8::MAX]
}

fn message() -> impl Strategy<Value = BtMessage> {
    prop_oneof![
        Just(BtMessage::KeepAlive(KeepAlive)),
        Just(BtMessage::Choke(Choke)),
        Just(BtMessage::Unchoke(Unchoke)),
        Just(BtMessage::Interested(Interested)),
        Just(BtMessage::NotInterested(NotInterested)),
        Just(BtMessage::HaveAll(HaveAll)),
        Just(BtMessage::HaveNone(HaveNone)),
        any::<u32>().prop_map(|checked| BtMessage::Have(Have { checked })),
        any::<u32>().prop_map(|piece| BtMessage::SuggestPiece(SuggestPiece { piece })),
        any::<u32>().prop_map(|piece| BtMessage::AllowedFast(AllowedFast { piece })),
        any::<u16>().prop_map(|port| BtMessage::Port(Port { port })),
        vec(any::<u8>(), 0..64).prop_map(|has| BtMessage::BitField(BitField { has: has.into() })),
        block_ref().prop_map(BtMessage::Request),
        block_ref().prop_map(BtMessage::Cancel),
        block_ref().prop_map(BtMessage::RejectRequest),
        (any::<u32>(), any::<u32>(), bytes(256)).prop_map(|(index, begin, data)| BtMessage::Piece(Piece {
            index,
            begin,
            data
        })),
        (any::<u8>(), bytes(64)).prop_map(|(ext_id, payload)| BtMessage::Extended(Extended { ext_id, payload })),
        hash_request().prop_map(BtMessage::HashRequest),
        hash_request().prop_map(BtMessage::HashReject),
        (hash_request(), vec(any::<[u8; 32]>(), 0..8)).prop_map(|(request, hashes)| BtMessage::Hashes(Hashes {
            request,
            hashes: hashes.into(),
        })),
        (unknown_id(), bytes(64)).prop_map(|(id, payload)| BtMessage::Unknown(id, payload)),
    ]
}

fn encode(messages: &[BtMessage]) -> BytesMut {
    let mut stream = BytesMut::new();
    for message in messages {
        BtCodec.encode(message.clone(), &mut stream).unwrap();
    }
    stream
}

proptest! {
    /// Messages written one after another read back as themselves, however the stream is cut
    /// into reads: a cut inside a message is a wait, not an error and not a wrong message.
    #[test]
    fn messages_round_trip_through_a_stream_cut_anywhere(
        messages in vec(message(), 0..8),
        cuts in vec(1..64usize, 0..32),
    ) {
        let mut stream = encode(&messages);
        let mut read = BytesMut::new();
        let mut decoded = vec![];
        let mut cuts = cuts.into_iter();
        loop {
            while let Some(message) = BtCodec.decode(&mut read).unwrap() {
                decoded.push(message);
            }
            if stream.is_empty() {
                break;
            }
            // past the last cut, the rest in one read
            let next = cuts.next().unwrap_or(usize::MAX).min(stream.len());
            read.unsplit(stream.split_to(next));
        }
        prop_assert!(read.is_empty(), "{} bytes never became a message", read.len());
        prop_assert_eq!(decoded, messages);
    }

    /// A stream with some bytes changed and its end cut off is what a broken or hostile peer
    /// sends: messages, an error or a wait, never a panic.
    #[test]
    fn a_damaged_stream_never_panics(
        messages in vec(message(), 1..8),
        damage in vec((any::<prop::sample::Index>(), any::<u8>()), 0..4),
        keep in any::<prop::sample::Index>(),
    ) {
        let mut stream = encode(&messages);
        for (at, byte) in damage {
            let at = at.index(stream.len());
            stream[at] = byte;
        }
        stream.truncate(keep.index(stream.len() + 1));
        while let Ok(Some(_)) = BtCodec.decode(&mut stream) {}
    }
}

/// The fuzzer starts from the streams in `fuzz/seeds/peer_wire`, so each has to be whole
/// messages.
#[test]
fn the_fuzz_seeds_are_messages() {
    let seeds = concat!(env!("CARGO_MANIFEST_DIR"), "/../fuzz/seeds/peer_wire");
    for seed in std::fs::read_dir(seeds).unwrap() {
        let path = seed.unwrap().path();
        let mut stream = BytesMut::from(&std::fs::read(&path).unwrap()[..]);
        let mut messages = 0;
        while BtCodec.decode(&mut stream).unwrap().is_some() {
            messages += 1;
        }
        assert!(stream.is_empty() && messages > 1, "{path:?}: {messages} messages");
    }
}
