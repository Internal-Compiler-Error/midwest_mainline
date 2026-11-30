//! BEP 6 allowed-fast: the few pieces a peer that is just starting may have from us while
//! choked, so it has something to trade before any choker has reason to unchoke it.

use crate::peer::AllowedFastGrant;
use crate::wire::{AllowedFast, BtMessage};
use midwest_mainline::types::InfoHash;
use sha1::{Digest, Sha1};
use std::net::IpAddr;

use super::TorrentSwarm;

/// BEP 6's `k`, the size of the set it suggests.
const ALLOWED_FAST_SET: usize = 10;

/// How many pieces of a torrent of `pieces` are granted: BEP 6's ten, and no more than a
/// quarter of a small torrent, which ten pieces would otherwise give away whole.
pub(super) fn set_size(pieces: usize) -> usize {
    ALLOWED_FAST_SET.min(pieces / 4)
}

/// BEP 6's allowed fast set of `k` pieces for the peer at `ip`: the same from every client
/// that follows the BEP, and the same for every address of one network, so neither asking
/// around nor changing address gets a peer more than `k` pieces. The BEP defines it for IPv4,
/// over the /24; an IPv6 address is hashed the same way over its /64, the least a host is
/// given.
pub(super) fn allowed_fast_set(ip: IpAddr, info_hash: &InfoHash, pieces: u32, k: usize) -> Vec<u32> {
    let k = k.min(pieces as usize);
    let mut x = match ip {
        IpAddr::V4(ip) => (ip.to_bits() & 0xFFFF_FF00).to_be_bytes().to_vec(),
        IpAddr::V6(ip) => (ip.to_bits() & !u128::from(u64::MAX)).to_be_bytes().to_vec(),
    };
    x.extend_from_slice(info_hash.as_bytes());
    let mut set = Vec::with_capacity(k);
    while set.len() < k {
        x = Sha1::digest(&x).to_vec();
        for y in x.as_chunks::<4>().0 {
            let index = u32::from_be_bytes(*y) % pieces;
            if set.len() < k && !set.contains(&index) {
                set.push(index);
            }
        }
    }
    set
}

impl TorrentSwarm {
    /// Tells a peer that has just declared interest which pieces it may have while choked.
    /// Once per connection, and only then: by now its bitfield says whether it is starting
    /// out (no more pieces than the set is big), and the pieces it has needn't be granted.
    /// A partial seed wants nothing, and a super-seeded peer gets only what it's shown.
    /// False if the peer went away over it.
    pub(super) fn grant_allowed_fast(&mut self, idx: usize) -> bool {
        let peer = &mut self.peers[idx];
        if !peer.remote_supports_fast || peer.allowed_fast.is_some() || peer.super_seed.is_some() || peer.upload_only {
            return true;
        }
        let pieces = self.torrent.num_pieces();
        let size = set_size(pieces);
        let mut grant = AllowedFastGrant::new(size);
        if peer.bitfield().count_ones() <= size {
            let set = allowed_fast_set(peer.remote_addr.ip(), &self.torrent.info_hash, pieces as u32, size);
            for piece in set.into_iter().filter(|&p| !peer.they_have(p)) {
                grant.add(piece, self.torrent.piece_size);
            }
        }
        tracing::debug!(parent: &peer.span, pieces = ?grant.pieces().collect::<Vec<_>>(), "allowed fast set granted");
        let sent = grant
            .pieces()
            .try_for_each(|piece| peer.send(BtMessage::AllowedFast(AllowedFast { piece })));
        peer.allowed_fast = Some(grant);
        if sent.is_err() {
            self.drop_peer(idx, "send failed");
        }
        sent.is_ok()
    }
}

#[cfg(test)]
mod test {
    use super::super::test_support::*;
    use super::*;
    use crate::wire::{Have, Interested};
    use std::net::Ipv6Addr;

    const PIECES: usize = 64;
    const PIECE: usize = 16 << 10;

    fn content() -> Vec<u8> {
        (0..PIECES * PIECE).map(|i| (i * 31 % 253) as u8).collect()
    }

    /// A seeding swarm over a torrent big enough for a full set of ten.
    fn seed(name: &str) -> (TorrentSwarm, TorrentSwarmHandle, PathBuf) {
        let hashes: Vec<u8> = content().chunks(PIECE).flat_map(|c| Sha1::digest(c).to_vec()).collect();
        let mut info = format!(
            "d6:lengthi{}e4:name8:fast.bin12:piece lengthi{PIECE}e6:pieces{}:",
            PIECES * PIECE,
            hashes.len()
        )
        .into_bytes();
        info.extend_from_slice(&hashes);
        info.push(b'e');
        let mut torrent = parse_torrent(&build_torrent_file(&info, &[])).unwrap();
        let dir = std::env::temp_dir().join(format!("downloader-swarm-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        torrent.files[0].path = dir.join("fast.bin");
        std::fs::write(&torrent.files[0].path, content()).unwrap();
        let torrent = Arc::new(torrent);
        let storage = Arc::new(TorrentStorage::new(torrent.clone(), std::path::Path::new("")));
        let verified = bitvec![u8, Msb0; 1; PIECES].into_boxed_bitslice();
        // no choking round falls within a test: a round gives a slot to one more peer than
        // has one while those take little, and the peers here take nothing
        let mut settings = crate::config::Settings::default();
        settings.tuning.sharing.choking_round = Duration::from_secs(10 * 60);
        let (settings_tx, settings) = watch::channel(settings);
        std::mem::forget(settings_tx);
        let (swarm, handle) = TorrentSwarm::new(torrent, storage, verified, shared(settings));
        (swarm, handle, dir)
    }

    async fn next(peer: &mut Wire) -> BtMessage {
        tokio::time::timeout(Duration::from_secs(5), peer.next())
            .await
            .expect("nothing came")
            .expect("hung up")
            .unwrap()
    }

    /// Interested peers enough to take every upload slot, so the next one stays choked until
    /// a choking round.
    async fn fill_upload_slots(handle: &TorrentSwarmHandle) -> Vec<Wire> {
        let mut fillers = Vec::new();
        for n in 1..=crate::tuning::Sharing::default().upload_slots {
            let mut filler = fake_peer(handle, &format!("10.0.0.{n}:6881")).await;
            filler.send(BtMessage::Interested(Interested)).await.unwrap();
            while !matches!(next(&mut filler).await, BtMessage::Unchoke(_)) {}
            fillers.push(filler);
        }
        fillers
    }

    fn whole(piece: u32) -> BlockRef {
        BlockRef {
            index: piece,
            begin: 0,
            length: PIECE as u32,
        }
    }

    #[test]
    fn the_set_matches_the_vectors_of_bep_6() {
        let ip = "80.4.4.200".parse().unwrap();
        let info_hash = InfoHash([0xaa; 20]);
        assert_eq!(
            allowed_fast_set(ip, &info_hash, 1313, 7),
            [1059, 431, 808, 1217, 287, 376, 1188]
        );
        assert_eq!(
            allowed_fast_set(ip, &info_hash, 1313, 9),
            [1059, 431, 808, 1217, 287, 376, 1188, 353, 508]
        );
    }

    #[test]
    fn one_network_gets_one_set() {
        let info_hash = InfoHash([0xaa; 20]);
        let set = |ip: &str| allowed_fast_set(ip.parse().unwrap(), &info_hash, 1313, 10);
        assert_eq!(set("80.4.4.200"), set("80.4.4.1"));
        assert_ne!(set("80.4.4.200"), set("80.4.5.200"));
        assert_eq!(set("2001:db8:1:2::1"), set("2001:db8:1:2:aaaa:bbbb:cccc:dddd"));
        assert_ne!(set("2001:db8:1:2::1"), set("2001:db8:1:3::1"));
        assert_eq!(set("2001:db8::1").len(), 10);
    }

    #[test]
    fn a_small_torrent_grants_at_most_a_quarter_of_itself() {
        assert_eq!([1, 3, 4, 7, 8, 40, 1313].map(set_size), [0, 0, 1, 1, 2, 10, 10]);
        let ip = IpAddr::V6(Ipv6Addr::LOCALHOST);
        let mut all = allowed_fast_set(ip, &InfoHash([1; 20]), 3, 10);
        all.sort();
        assert_eq!(all, [0, 1, 2], "asking for more than there is ends, with every piece");
    }

    /// A choked newcomer is told its set, gets each piece of it once, and nothing else; once
    /// it has more pieces than the set is big, it gets nothing while choked.
    #[tokio::test]
    async fn a_choked_newcomer_is_served_its_allowed_fast_pieces_and_no_others() {
        let (swarm, handle, dir) = seed("allowed-fast");
        let info_hash = swarm.torrent.info_hash;
        tokio::spawn(swarm.work_loop());
        let _fillers = fill_upload_slots(&handle).await;

        let mut leech = fake_peer_with(&handle, "10.9.9.9:6881", true).await;
        assert!(matches!(next(&mut leech).await, BtMessage::HaveAll(_)));
        leech.send(BtMessage::Interested(Interested)).await.unwrap();
        let set = allowed_fast_set("10.9.9.9".parse().unwrap(), &info_hash, PIECES as u32, 10);
        for &piece in &set {
            match next(&mut leech).await {
                BtMessage::AllowedFast(granted) => assert_eq!(granted.piece, piece),
                other => panic!("expected the allowed fast set, got {other:?}"),
            }
        }
        let other = (0..PIECES as u32).find(|p| !set.contains(p)).unwrap();

        // every answer is checked, so an Unchoke would fail the test: the peer stays choked
        leech.send(BtMessage::Request(whole(set[0]))).await.unwrap();
        match next(&mut leech).await {
            BtMessage::Piece(piece) => {
                let start = set[0] as usize * PIECE;
                assert_eq!((piece.index, piece.begin), (set[0], 0));
                assert_eq!(&*piece.data, &content()[start..start + PIECE]);
            }
            other => panic!("expected the granted piece, got {other:?}"),
        }
        for (request, why) in [
            (whole(other), "a piece outside the set"),
            (whole(set[0]), "a piece it was already sent"),
        ] {
            leech.send(BtMessage::Request(request)).await.unwrap();
            match next(&mut leech).await {
                BtMessage::RejectRequest(reject) => assert_eq!(reject, request),
                answer => panic!("expected a reject for {why}, got {answer:?}"),
            }
        }

        for piece in (0..PIECES as u32).filter(|p| !set.contains(p)).take(11) {
            leech.send(BtMessage::Have(Have { checked: piece })).await.unwrap();
        }
        leech.send(BtMessage::Request(whole(set[1]))).await.unwrap();
        match next(&mut leech).await {
            BtMessage::RejectRequest(reject) => assert_eq!(reject, whole(set[1])),
            answer => panic!("a peer with eleven pieces is no newcomer, yet got {answer:?}"),
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// No set for a peer that arrives with more pieces than the set is big, nor for one being
    /// super-seeded to.
    #[tokio::test]
    async fn no_set_for_a_peer_with_pieces_or_under_super_seeding() {
        let (swarm, handle, dir) = seed("allowed-fast-none");
        tokio::spawn(swarm.work_loop());

        let mut has_pieces = fake_peer_with(&handle, "10.9.9.9:6881", true).await;
        assert!(matches!(next(&mut has_pieces).await, BtMessage::HaveAll(_)));
        let mut has = vec![0u8; PIECES / 8];
        has[0] = 0xFF;
        has[1] = 0xE0;
        has_pieces
            .send(BtMessage::BitField(BitField { has: has.into() }))
            .await
            .unwrap();
        has_pieces.send(BtMessage::Interested(Interested)).await.unwrap();
        let answer = next(&mut has_pieces).await;
        assert!(matches!(answer, BtMessage::Unchoke(_)), "got {answer:?}");

        handle.set_super_seed(true).await;
        let mut shown = fake_peer_with(&handle, "10.9.9.10:6881", true).await;
        assert!(matches!(next(&mut shown).await, BtMessage::HaveNone(_)));
        shown.send(BtMessage::Interested(Interested)).await.unwrap();
        loop {
            match next(&mut shown).await {
                BtMessage::Unchoke(_) => break,
                BtMessage::Have(_) => {}
                other => panic!("unexpected {other:?}"),
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}
