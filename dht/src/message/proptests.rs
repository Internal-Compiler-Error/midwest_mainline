//! Property tests of the KRPC codec: generated messages, where the tests beside them are
//! chosen ones.

use std::collections::BTreeMap;

use proptest::collection::{btree_map, vec};
use proptest::option;
use proptest::prelude::*;

use super::find_node_get_peers_response::Builder;
use super::*;

fn node_id() -> impl Strategy<Value = NodeId> {
    any::<[u8; 20]>().prop_map(NodeId)
}

fn info_hash() -> impl Strategy<Value = InfoHash> {
    any::<[u8; 20]>().prop_map(InfoHash)
}

fn token() -> impl Strategy<Value = Token> {
    vec(any::<u8>(), 0..24).prop_map(|raw| Token::from_bytes(&raw))
}

fn array<const N: usize>() -> impl Strategy<Value = [u8; N]> {
    vec(any::<u8>(), N).prop_map(|raw| raw.try_into().unwrap())
}

fn want() -> impl Strategy<Value = Option<Want>> {
    option::of(any::<(bool, bool)>().prop_map(|(v4, v6)| Want { v4, v6 }))
}

/// An address of `family`; `routable` leaves out the ones a decoder drops from `nodes` and
/// `values` (no address, or no port)
fn addr(family: Family, routable: bool) -> BoxedStrategy<SocketAddr> {
    let low = if routable { 1 } else { 0 };
    let port = low as u16..=u16::MAX;
    match family {
        Family::V4 => (low as u32..=u32::MAX, port)
            .prop_map(|(ip, port)| SocketAddr::new(Ipv4Addr::from(ip).into(), port))
            .boxed(),
        Family::V6 => (low as u128..=u128::MAX, port)
            .prop_map(|(ip, port)| SocketAddr::new(Ipv6Addr::from(ip).into(), port))
            .boxed(),
    }
}

fn any_addr(routable: bool) -> impl Strategy<Value = SocketAddr> {
    prop_oneof![addr(Family::V4, routable), addr(Family::V6, routable)]
}

fn nodes(family: Family) -> impl Strategy<Value = Option<Vec<NodeInfo>>> {
    option::of(vec(
        (node_id(), addr(family, true)).prop_map(|(id, addr)| NodeInfo::new(id, addr)),
        0..8,
    ))
}

fn bencoded_string(s: &[u8]) -> Vec<u8> {
    [s.len().to_string().as_bytes(), b":", s].concat()
}

/// A canonically bencoded value (a dict's keys sorted, each once), as BEP 44's `v` must be
fn bencoded() -> impl Strategy<Value = Vec<u8>> {
    let leaf = prop_oneof![
        any::<i64>().prop_map(|i| format!("i{i}e").into_bytes()),
        vec(any::<u8>(), 0..16).prop_map(|s| bencoded_string(&s)),
    ];
    leaf.prop_recursive(4, 32, 6, |inner| {
        prop_oneof![
            vec(inner.clone(), 0..6).prop_map(|items| [b"l".as_slice(), &items.concat(), b"e"].concat()),
            btree_map(vec(any::<u8>(), 0..8), inner, 0..6).prop_map(|dict: BTreeMap<Vec<u8>, Vec<u8>>| {
                let pairs: Vec<u8> = dict
                    .iter()
                    .flat_map(|(key, value)| [bencoded_string(key), value.clone()].concat())
                    .collect();
                [b"d".as_slice(), &pairs, b"e"].concat()
            }),
        ]
    })
}

fn signed() -> impl Strategy<Value = Signed> {
    (array(), vec(any::<u8>(), 0..16), any::<i64>(), array()).prop_map(|(key, salt, seq, sig)| Signed {
        key,
        salt,
        seq,
        sig,
    })
}

fn item() -> impl Strategy<Value = Item> {
    let signature = (array(), any::<i64>(), array()).prop_map(|(key, seq, sig)| ItemSignature { key, seq, sig });
    (bencoded(), option::of(signature)).prop_map(|(value, signature)| Item { value, signature })
}

fn samples() -> impl Strategy<Value = Samples> {
    // `num` is an integer on the wire, and bencode's are read as i64
    (0..=MAX_SAMPLE_INTERVAL, 0..=i64::MAX as u64, vec(info_hash(), 0..8))
        .prop_map(|(interval, num, samples)| Samples { interval, num, samples })
}

fn scrape() -> impl Strategy<Value = ScrapeFilters> {
    (array(), array()).prop_map(|(seeds, peers)| ScrapeFilters {
        seeds: BloomFilter(seeds),
        peers: BloomFilter(peers),
    })
}

/// An answer with any of what find_node, get_peers, sample_infohashes and get answer with
fn response() -> impl Strategy<Value = FindNodeGetPeersResponse> {
    (
        node_id(),
        option::of(token()),
        vec(any_addr(true), 0..8),
        nodes(Family::V4),
        nodes(Family::V6),
        option::of(samples()),
        option::of(scrape()),
        option::of(item()),
    )
        .prop_map(|(queried, token, values, nodes, nodes6, samples, scrape, item)| {
            let mut builder = Builder::new(queried).with_values(&values);
            if let Some(token) = token {
                builder = builder.with_token(token);
            }
            if let Some(nodes) = nodes {
                builder = builder.with_nodes(&nodes);
            }
            if let Some(nodes6) = nodes6 {
                builder = builder.with_nodes6(&nodes6);
            }
            if let Some(samples) = samples {
                builder = builder.with_samples(samples);
            }
            if let Some(scrape) = scrape {
                builder = builder.with_scrape(scrape);
            }
            if let Some(item) = item {
                builder = builder.with_item(item);
            }
            builder.build()
        })
}

fn body() -> impl Strategy<Value = KrpcBody> {
    prop_oneof![
        node_id().prop_map(|id| KrpcBody::PingQuery(PingQuery::new(id))),
        (node_id(), node_id(), want())
            .prop_map(|(id, target, want)| KrpcBody::FindNodeQuery(FindNodeQuery::new(id, target).with_want(want))),
        (node_id(), info_hash(), want(), any::<bool>(), any::<bool>()).prop_map(
            |(id, info_hash, want, scrape, noseed)| KrpcBody::GetPeersQuery(
                GetPeersQuery::new(id, info_hash)
                    .with_want(want)
                    .with_scrape(scrape)
                    .with_noseed(noseed)
            )
        ),
        (
            node_id(),
            any::<bool>(),
            any::<u16>(),
            info_hash(),
            token(),
            any::<bool>()
        )
            .prop_map(
                |(id, implied_port, port, info_hash, token, seed)| KrpcBody::AnnouncePeerQuery(
                    AnnouncePeerQuery::new(id, implied_port, port, info_hash, token).with_seed(seed)
                )
            ),
        (node_id(), node_id(), want()).prop_map(|(id, target, want)| KrpcBody::SampleInfohashesQuery(
            SampleInfohashesQuery::new(id, target).with_want(want)
        )),
        (node_id(), node_id(), option::of(any::<i64>()), want()).prop_map(|(id, target, seq, want)| {
            KrpcBody::GetQuery(GetQuery::new(id, target).with_seq(seq).with_want(want))
        }),
        (
            node_id(),
            token(),
            bencoded(),
            option::of(signed()),
            option::of(any::<i64>())
        )
            .prop_map(|(id, token, value, signed, cas)| KrpcBody::PutQuery(
                PutQuery::new(id, token, value, signed).with_cas(cas)
            )),
        node_id().prop_map(|id| KrpcBody::PingAnnouncePeerResponse(PingAnnouncePeerResponse::new(id))),
        response().prop_map(KrpcBody::FindNodeGetPeersResponse),
        (any::<u32>(), any::<String>())
            .prop_map(|(code, message)| KrpcBody::ErrorResponse(KrpcError::new(code, message))),
    ]
}

fn krpc() -> impl Strategy<Value = Krpc> {
    (
        vec(any::<u8>(), 0..8),
        body(),
        option::of(any_addr(false)),
        any::<bool>(),
    )
        .prop_map(|(txn_id, body, ip, read_only)| Krpc {
            txn_id: TransactionId::from_bytes(&txn_id),
            body,
            ip,
            read_only,
        })
}

proptest! {
    /// Every message we can send reads back as itself.
    #[test]
    fn a_message_round_trips(message in krpc()) {
        let decoded = Krpc::decode(&message.encode());
        prop_assert_eq!(decoded.ok(), Some(message));
    }

    /// A packet with some bytes changed and its end cut off is what a broken or hostile node
    /// sends: a message or an error, never a panic. And what does decode can be sent on.
    #[test]
    fn a_damaged_packet_never_panics(
        message in krpc(),
        damage in vec((any::<prop::sample::Index>(), any::<u8>()), 0..4),
        keep in any::<prop::sample::Index>(),
    ) {
        let mut packet = message.encode().into_vec();
        for (at, byte) in damage {
            let at = at.index(packet.len());
            packet[at] = byte;
        }
        packet.truncate(keep.index(packet.len() + 1));
        if let Ok(decoded) = Krpc::decode(&packet) {
            decoded.encode();
        }
    }
}

/// The fuzzer starts from the packets in `fuzz/seeds/krpc_decode`, so each has to be one
/// that gets past the first check.
#[test]
fn the_fuzz_seeds_are_messages() {
    let seeds = concat!(env!("CARGO_MANIFEST_DIR"), "/../fuzz/seeds/krpc_decode");
    let mut methods = std::collections::BTreeSet::new();
    for seed in std::fs::read_dir(seeds).unwrap() {
        let path = seed.unwrap().path();
        let message = Krpc::decode(&std::fs::read(&path).unwrap()).unwrap_or_else(|e| panic!("{path:?}: {e}"));
        methods.extend(message.body.method());
    }
    assert_eq!(methods.len(), 7, "a seed for every query: {methods:?}");
}
