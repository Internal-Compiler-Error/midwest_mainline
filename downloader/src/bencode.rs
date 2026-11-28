//! How strictly this client reads bencode, by where the bytes came from.

use juicy_bencode::Decoder;

/// Canonical bencode only: `.torrent` files, tracker responses, and what we wrote ourselves.
pub(crate) const STRICT: Decoder = Decoder::new();

/// For peers' extension messages. µTorrent and BitTorrent send their extended handshake with
/// keys out of order (`ipv4` before `complete_ago`, `ut_pex` before `ut_metadata`), about 2% of
/// the handshakes on a public swarm, and a dropped handshake costs that peer's PEX and metadata.
pub(crate) const PEER: Decoder = Decoder::new().allow_unsorted_keys(true);

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn utorrents_unsorted_handshake_is_read_from_a_peer_only() {
        let handshake = b"d1:md6:ut_pexi1e11:ut_metadatai2ee1:pi31982ee";
        let (rest, dict) = PEER.parse_bencode_dict(handshake).unwrap();
        assert!(rest.is_empty());
        assert!(dict.contains_key(b"m".as_slice()) && dict.contains_key(b"p".as_slice()));
        assert!(STRICT.parse_bencode_dict(handshake).is_err());
    }
}
