//! BEP 28: telling peers which trackers work for us, and announcing to the ones they name.
//! Which trackers those are, and how many, is `announcer::exchange`'s.

use crate::peer::parse_tex_message;

use super::TorrentSwarm;

impl TorrentSwarm {
    /// Tells each peer of the verified trackers that are new to it, and has done with the
    /// ones peers named that never worked.
    pub(super) fn run_tex_round(&mut self) {
        // BEP 27: a private torrent's trackers are its own
        if self.torrent.private {
            return;
        }
        let verified = {
            let mut announcers = self.announcers.lock().unwrap();
            announcers.drop_dead_exchanged();
            announcers.verified()
        };
        self.broadcast(|peer| peer.send_tex(&verified));
    }

    /// The trackers a peer told us of are announced to, as far as `Announcers::add_exchanged`
    /// takes them.
    pub(super) fn on_tex(&mut self, idx: usize, payload: &[u8]) {
        // BEP 27: we don't offer lt_tex on a private torrent, but a peer may send it anyway
        if self.torrent.private {
            return;
        }
        let named = parse_tex_message(payload);
        tracing::debug!("{} named {} trackers", self.peers[idx].remote_addr, named.len());
        self.announcers.lock().unwrap().add_exchanged(named);
    }
}

#[cfg(test)]
mod test {
    use super::super::TorrentSwarm;
    use super::super::test_support::*;
    use crate::announcer::exchange::list_hash;
    use crate::announcer::test::{fake_tracker, next_request};
    use crate::announcer::{TrackerState, TrackerStatus};
    use crate::peer::Extension;
    use crate::wire::{BtMessage, Extended};
    use futures::{SinkExt, StreamExt};
    use std::time::Duration;

    /// A fake peer that speaks BEP 10, and our extended handshake to it.
    async fn extended_peer(swarm: &mut TorrentSwarm, addr: &str) -> (Wire, Vec<u8>) {
        let (mut connected, mut wire) = fake_connection(addr, false).await;
        connected.remote_supports_extensions = true;
        swarm.add_peer(connected);
        let Some(Ok(BtMessage::Extended(ours))) = wire.next().await else {
            panic!("the extended handshake comes first");
        };
        assert_eq!(ours.ext_id, 0);
        (wire, ours.payload.to_vec())
    }

    /// Has the swarm take the next message a peer sent it.
    async fn deliver(swarm: &mut TorrentSwarm) {
        let incoming = swarm.incoming.recv().await.unwrap();
        let idx = swarm.peer_index(incoming.addr).unwrap();
        swarm.on_peer_message(idx, incoming.msg.unwrap().unwrap());
    }

    fn extended(ext_id: u8, payload: Vec<u8>) -> BtMessage {
        BtMessage::Extended(Extended {
            ext_id,
            payload: payload.into(),
        })
    }

    /// The peer's handshake: it wants lt_tex on id 7, and its tracker list hashes to `tr`.
    fn speaks_tex(tr: [u8; 20]) -> BtMessage {
        let mut payload = b"d1:md6:lt_texi7ee2:tr20:".to_vec();
        payload.extend_from_slice(&tr);
        payload.push(b'e');
        extended(0, payload)
    }

    async fn nothing_from(wire: &mut Wire) -> bool {
        tokio::time::timeout(Duration::from_millis(200), wire.next())
            .await
            .is_err()
    }

    /// Our working tracker reaches a peer whose list differs, once, and not one whose list is
    /// ours; a tracker a peer names is announced to, and shown as from peers.
    #[tokio::test]
    async fn trackers_are_exchanged_with_peers() {
        let (mut swarm, handle, path) = swarm_with("tex", true);
        let (ours, mut our_requests) = fake_tracker(0).await;
        handle.set_trackers(std::slice::from_ref(&ours));
        next_request(&mut our_requests).await;
        let working = |url: &str| {
            let url = url.to_string();
            move |rows: &Vec<TrackerStatus>| {
                rows.iter()
                    .any(|row| row.tracker.as_deref() == Some(&url) && row.state == TrackerState::Working)
            }
        };
        let mut board = handle.trackers();
        board.wait_for(working(&ours)).await.unwrap();

        let (mut stranger, handshake) = extended_peer(&mut swarm, "10.0.0.1:6881").await;
        let hash = list_hash(std::slice::from_ref(&ours));
        let mut tr = b"2:tr20:".to_vec();
        tr.extend_from_slice(&hash);
        assert!(
            handshake.windows(tr.len()).any(|w| w == tr),
            "our handshake carries the list's hash"
        );
        let (mut twin, _) = extended_peer(&mut swarm, "10.0.0.2:6881").await;
        stranger.send(speaks_tex([0; 20])).await.unwrap();
        deliver(&mut swarm).await;
        twin.send(speaks_tex(hash)).await.unwrap();
        deliver(&mut swarm).await;

        swarm.run_tex_round();
        let said = loop {
            match stranger.next().await {
                Some(Ok(BtMessage::Extended(ext))) if ext.ext_id == 7 => break ext.payload.to_vec(),
                Some(Ok(_)) => {}
                other => panic!("the stranger wasn't told: {other:?}"),
            }
        };
        assert_eq!(said, format!("d5:addedl{}:{ours}ee", ours.len()).into_bytes());
        swarm.run_tex_round();
        assert!(nothing_from(&mut stranger).await, "told once");
        // what the twin got before this is the opening exchange
        while tokio::time::timeout(Duration::from_millis(200), twin.next())
            .await
            .is_ok()
        {}
        swarm.run_tex_round();
        assert!(nothing_from(&mut twin).await, "the twin has our list");

        let (theirs, mut their_requests) = fake_tracker(0).await;
        let keyed = theirs.replace("/announce", "/passkey/announce");
        let named = format!("d5:addedl{}:{theirs}{}:{keyed}ee", theirs.len(), keyed.len());
        stranger
            .send(extended(Extension::LtTex.id(), named.into_bytes()))
            .await
            .unwrap();
        deliver(&mut swarm).await;
        assert!(next_request(&mut their_requests).await.contains("event=started"));
        board.wait_for(working(&theirs)).await.unwrap();
        let from_peers: Vec<String> = board
            .borrow()
            .iter()
            .filter(|row| row.from_peers)
            .filter_map(|row| row.tracker.clone())
            .collect();
        assert_eq!(
            from_peers,
            std::slice::from_ref(&theirs),
            "not the one with more to its URL"
        );

        // now that it has answered, it's passed on
        swarm.run_tex_round();
        let Some(Ok(BtMessage::Extended(ext))) = twin.next().await else {
            panic!("the twin wasn't told of the tracker from the stranger");
        };
        assert_eq!(
            ext.payload.to_vec(),
            format!("d5:addedl{}:{theirs}ee", theirs.len()).into_bytes()
        );
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}
