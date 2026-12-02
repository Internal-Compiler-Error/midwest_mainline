//! The values a user may tune: how much memory, how many connections, how long to wait. They
//! are part of the settings (`Settings::tuning`), so the settings file, the control API and a
//! front end all change them the same way. What isn't here is in `settings`: the values the
//! protocol fixes.
//!
//! Each one is a line of the table below: its unit, its default, the range it may be set
//! within, and when a change to it is felt. Everything else follows from the table: the
//! structs, the defaults, the checks, and `Tuning::schema`, from which a front end can draw
//! its controls without knowing any of them.
//!
//! In the file a count or a size is a whole number and a time is a number of seconds, which
//! may have a fraction.

use serde::{Deserialize, Serialize};
use std::time::Duration;

const KIB: f64 = 1024.0;
const MIB: f64 = 1024.0 * KIB;
const GIB: f64 = 1024.0 * MIB;
const MINUTE: f64 = 60.0;
const HOUR: f64 = 60.0 * MINUTE;
const DAY: f64 = 24.0 * HOUR;

/// What a tunable counts in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Unit {
    Count,
    Bytes,
    Secs,
    /// bytes a second
    BytesPerSec,
}

/// When a change to a tunable is felt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Applies {
    /// to what is already running: within about a second, or where the value is a wait, from
    /// the next time something waits
    Live,
    /// to connections made from then on; the ones that are up keep what they had
    NewConnections,
    /// to a torrent when it next starts
    NewTorrents,
    /// when the client next starts
    NextStart,
}

/// One tunable, described for whoever shows or documents it. The numbers are in `unit`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Tunable {
    /// where it is in the settings: `tuning.<group>.<name>`
    pub group: &'static str,
    pub name: &'static str,
    pub about: String,
    pub unit: Unit,
    pub default: f64,
    pub min: f64,
    pub max: f64,
    pub applies: Applies,
}

/// A tunable's value as the one kind of number the table is written in.
trait Repr: Copy {
    fn number(self) -> f64;
    fn of(number: f64) -> Self;
}

impl Repr for usize {
    fn number(self) -> f64 {
        self as f64
    }
    fn of(number: f64) -> Self {
        number as usize
    }
}

impl Repr for Duration {
    fn number(self) -> f64 {
        self.as_secs_f64()
    }
    fn of(number: f64) -> Self {
        Duration::from_secs_f64(number)
    }
}

/// How a tunable is written in the settings file.
mod repr {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::time::Duration;

    pub(super) trait Written: Sized {
        fn write<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error>;
        fn read<'de, D: Deserializer<'de>>(from: D) -> Result<Self, D::Error>;
    }

    impl Written for usize {
        fn write<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
            to.serialize_u64(*self as u64)
        }
        fn read<'de, D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
            usize::deserialize(from)
        }
    }

    impl Written for Duration {
        fn write<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
            match self.subsec_nanos() {
                0 => to.serialize_u64(self.as_secs()),
                _ => to.serialize_f64(self.as_secs_f64()),
            }
        }
        fn read<'de, D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
            let secs = f64::deserialize(from)?;
            Duration::try_from_secs_f64(secs)
                .map_err(|_| serde::de::Error::custom(format!("{secs} isn't a number of seconds")))
        }
    }

    pub(super) fn serialize<T: Written, S: Serializer>(value: &T, to: S) -> Result<S::Ok, S::Error> {
        value.write(to)
    }

    pub(super) fn deserialize<'de, T: Written, D: Deserializer<'de>>(from: D) -> Result<T, D::Error> {
        T::read(from)
    }
}

macro_rules! unit_type {
    (Count) => {
        usize
    };
    (Bytes) => {
        usize
    };
    (Secs) => {
        Duration
    };
    (BytesPerSec) => {
        usize
    };
}

macro_rules! tunables {
    (
        $(
            $(#[doc = $group_doc:literal])*
            $group:ident: $Group:ident {
                $(
                    $(#[doc = $doc:literal])*
                    $field:ident: $unit:ident = $default:expr, $min:expr => $max:expr, $applies:ident;
                )*
            }
        )*
        @ordered {
            $($low_group:ident.$low:ident <= $high_group:ident.$high:ident;)*
        }
    ) => {
        /// Every tunable, by group. See the module.
        #[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
        #[serde(default)]
        pub struct Tuning {
            $($(#[doc = $group_doc])* pub $group: $Group,)*
        }

        $(
            $(#[doc = $group_doc])*
            #[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
            #[serde(default)]
            pub struct $Group {
                $($(#[doc = $doc])* #[serde(with = "repr")] pub $field: unit_type!($unit),)*
            }

            impl Default for $Group {
                fn default() -> Self {
                    Self { $($field: Repr::of($default),)* }
                }
            }
        )*

        impl Tuning {
            /// Every tunable there is, in the order of the settings file.
            pub fn schema() -> Vec<Tunable> {
                vec![$($(Tunable {
                    group: stringify!($group),
                    name: stringify!($field),
                    about: one_paragraph(concat!($($doc, "\n",)*)),
                    unit: Unit::$unit,
                    default: $default,
                    min: $min,
                    max: $max,
                    applies: Applies::$applies,
                },)*)*]
            }

            /// What is wrong with these values, a sentence each: one outside its range, or a
            /// pair the wrong way round. Empty when they can be run with.
            pub fn problems(&self) -> Vec<String> {
                let mut problems = vec![];
                $($(
                    let value = self.$group.$field.number();
                    if !($min..=$max).contains(&value) {
                        problems.push(format!(
                            "{} is {value}, and has to be from {} to {}.",
                            concat!("tuning.", stringify!($group), ".", stringify!($field)),
                            $min,
                            $max,
                        ));
                    }
                )*)*
                $(
                    if self.$low_group.$low > self.$high_group.$high {
                        problems.push(format!(
                            "{} is {}, more than {}, which is {}.",
                            concat!("tuning.", stringify!($low_group), ".", stringify!($low)),
                            self.$low_group.$low.number(),
                            concat!("tuning.", stringify!($high_group), ".", stringify!($high)),
                            self.$high_group.$high.number(),
                        ));
                    }
                )*
                problems
            }

            /// Makes the values ones that can be run with, changing as little as that takes: a
            /// value outside its range moves to the nearest end of it, and a pair the wrong
            /// way round goes back to its defaults. For a settings file somebody wrote by
            /// hand, where refusing the lot would lose the rest of what they set.
            pub fn repair(&mut self) {
                let defaults = Tuning::default();
                $($(
                    let value = self.$group.$field.number();
                    if !($min..=$max).contains(&value) {
                        self.$group.$field = Repr::of(value.clamp($min, $max));
                    }
                )*)*
                $(
                    if self.$low_group.$low > self.$high_group.$high {
                        self.$low_group.$low = defaults.$low_group.$low;
                        self.$high_group.$high = defaults.$high_group.$high;
                    }
                )*
            }

            /// Whether going from `before` to these changes a value that only the next start
            /// applies.
            pub fn restart_needed(&self, before: &Tuning) -> bool {
                false $($(
                    || (Applies::$applies == Applies::NextStart && self.$group.$field != before.$group.$field)
                )*)*
            }
        }
    };
}

/// A doc comment as one line of prose.
fn one_paragraph(doc: &str) -> String {
    doc.split_whitespace().collect::<Vec<_>>().join(" ")
}

tunables! {
    /// What may be held in memory.
    memory: Memory {
        /// How much may wait in memory to be written, a torrent: blocks that have arrived and
        /// aren't on disk yet. Past it no new piece is handed out, so a disk that falls behind
        /// holds the download back instead of the blocks piling up. A piece in flight costs no
        /// memory of its own, its blocks being written as they come.
        unwritten: Bytes = 128.0 * MIB, MIB => 64.0 * GIB, Live;
        /// How much may wait in memory to be written across every torrent. Past it no torrent
        /// hands out a new piece, whatever room its own `unwritten` has left.
        unwritten_total: Bytes = GIB, MIB => 1024.0 * GIB, Live;
        /// How much may wait in memory to be sent, across every peer of every torrent: blocks
        /// peers asked for, read off disk and not yet on a socket. Past it requests are
        /// turned down, and from half of it no more peers are unchoked.
        unsent_total: Bytes = 256.0 * MIB, MIB => 1024.0 * GIB, Live;
        /// Blocks of a piece that have arrived and wait in memory to be written together:
        /// enough that a fast peer's piece goes to disk in a few writes rather than one per
        /// block, few enough that what waits is small beside what's on the wire.
        write_behind: Count = 16.0, 1.0 => 4096.0, Live;
        /// How long a piece's blocks may wait in memory for `write_behind` of them to be
        /// there. A slow peer's piece is written by this and not by the count, so what it
        /// holds of `unwritten` it holds no longer than this. Looked at once a second.
        write_wait: Secs = 2.0, 0.0 => 5.0 * MINUTE, Live;
        /// How much of what is queued for a peer goes to its socket in one write.
        write_batch: Bytes = 256.0 * KIB, 16.0 * KIB => 16.0 * MIB, NewConnections;
    }

    /// How blocks are asked of peers.
    requests: Requests {
        /// How much of a peer's measured throughput to keep requested from it: its request
        /// window is this many seconds of data, in blocks. The same idea as a TCP congestion
        /// window sized to the bandwidth-delay product, except both terms are measured
        /// directly. It must comfortably exceed the request-to-delivery latency, or the
        /// measured rate can never grow the window.
        pipeline_target: Secs = 3.0, 0.5 => 60.0, Live;
        /// Floor of the request window, in blocks: what a peer with no measured rate yet is
        /// asked for, and enough that the queue can't empty between a delivery and the refill
        /// that follows it.
        min_window: Count = 4.0, 1.0 => 256.0, Live;
        /// Ceiling of the request window, in blocks. Remote clients cap how many requests
        /// they'll queue (commonly 250-500) and reject, drop, or disconnect past it.
        max_window: Count = 128.0, 1.0 => 2000.0, Live;
        /// How far back a peer's download throughput is measured over. Shorter reacts faster
        /// to a peer's upload slots changing hands, longer smooths out TCP burstiness.
        rate_window: Secs = 10.0, 1.0 => 120.0, Live;
        /// How long a peer that owes us blocks may go without delivering any before the
        /// pieces it's working on are taken back. A peer that goes silent mid-request, as
        /// opposed to disconnecting outright, is the failure this guards against.
        block_timeout: Secs = 30.0, 5.0 => 600.0, Live;
        /// Endgame: once every missing piece is in flight, a peer with room takes on the
        /// in-flight piece furthest from done. This many peers may hold the same piece at
        /// once.
        endgame_racers: Count = 2.0, 1.0 => 16.0, Live;
        /// The last pieces in flight get `endgame_last_racers` each: the whole download waits
        /// on them. This is how many pieces count as the last.
        endgame_last_pieces: Count = 8.0, 0.0 => 1024.0, Live;
        /// Peers that may hold the same piece at once among the last pieces in flight. With
        /// two racers that are both slow the final seconds drag.
        endgame_last_racers: Count = 4.0, 1.0 => 16.0, Live;
        /// Rejects of one piece's requests after which a peer gives the piece up: the first few
        /// are usually a full request queue, not a refusal.
        max_rejects: Count = 3.0, 1.0 => 255.0, Live;
        /// BEP 52: a peer that hasn't sent a whole layer of piece hashes by then loses it to
        /// another.
        layer_timeout: Secs = 30.0, 1.0 => 10.0 * MINUTE, Live;
        /// The least time between two passes over who is asked for what, for the passes a
        /// peer can set off at will, like flipping its choke.
        pass_gap: Secs = 0.05, 0.001 => 5.0, Live;
    }

    /// Who gets upload.
    sharing: Sharing {
        /// The fewest interested peers kept unchoked at once, not counting the optimistic
        /// slot. More are unchoked for as long as each one takes `slot_rate`.
        upload_slots: Count = 4.0, 1.0 => 1000.0, Live;
        /// What an unchoked peer should be taking for another to be worth unchoking. While
        /// the unchoked peers average this much each, half as many again are unchoked at the
        /// next round; when they average under half of it the upload is spread too thin, and
        /// only as many stay unchoked as the upload carries at this rate. So a fast line
        /// serves everyone who asks, and a slow one a few peers properly.
        slot_rate: BytesPerSec = 16.0 * KIB, KIB => GIB, Live;
        /// Every this-many choking rounds, one more peer is unchoked at random whatever it
        /// gives back, so a new or currently worse peer gets a chance to prove itself.
        optimistic_every: Count = 3.0, 1.0 => 100.0, Live;
        /// How often the choking algorithm runs. Clients commonly use 10 seconds.
        choking_round: Secs = 10.0, 1.0 => 10.0 * MINUTE, Live;
        /// Block requests a peer may have queued with us at once; advertised to it as `reqq`
        /// (BEP 10) and enforced, since each one is a disk read and a block of memory until
        /// it's sent.
        queued_requests: Count = 500.0, 1.0 => 10_000.0, NewConnections;
        /// BEP 52: hash requests answered from data on disk at once, a torrent; more are
        /// rejected.
        hash_reads: Count = 4.0, 0.0 => 1024.0, Live;
    }

    /// Connections to peers: how many are opened at once, and how long each step may take.
    connections: Connections {
        /// Outbound connection attempts in flight across the whole client. Each is a
        /// half-open socket for up to `handshake_timeout`, and thousands at once overflow a
        /// home router's NAT table and look like a SYN flood; the rest wait their turn.
        half_open: Count = 256.0, 1.0 => 65_536.0, Live;
        /// Inbound connections in their opening exchange at once (an MSE handshake costs a
        /// 768-bit modular exponentiation); past this, new ones are closed straight away.
        inbound_handshakes: Count = 256.0, 1.0 => 65_536.0, Live;
        /// Dials queued or under way, a torrent, past which more addresses are passed over: a
        /// peer can gossip or introduce addresses as fast as it can send, and each one
        /// waiting for a `half_open` place is a task.
        pending_dials: Count = 1024.0, 1.0 => 1_000_000.0, Live;
        /// How long to wait for a peer's TCP connection to come up. Most addresses a tracker
        /// hands out are behind NAT or gone, and the system's own patience (over a minute)
        /// would hold a dial slot that long for each of them.
        connect_timeout: Secs = 5.0, 0.5 => 2.0 * MINUTE, Live;
        /// Happy eyeballs (RFC 8305) between TCP and uTP: how long a dial waits on the
        /// preferred transport before trying the other one in parallel.
        happy_eyeballs_delay: Secs = 0.25, 0.0 => 10.0, Live;
        /// Bound on everything between starting to dial and the BitTorrent handshake
        /// completing: TCP and uTP connects, an MSE exchange, possibly a plaintext retry.
        handshake_timeout: Secs = 30.0, 1.0 => 5.0 * MINUTE, Live;
        /// How long one write to a peer may take before the connection is given up on. A peer
        /// that stops reading otherwise holds its writer forever.
        write_timeout: Secs = 30.0, 1.0 => 10.0 * MINUTE, NewConnections;
        /// How often a peer we have nothing to say to is sent a keep-alive. BEP 3 has two
        /// minutes as common, and peers hang up on a connection that stays silent longer.
        keepalive: Secs = 100.0, 10.0 => 30.0 * MINUTE, Live;
        /// A peer that sends nothing at all, not even a keep-alive, for this long is treated
        /// as dead. Comfortably more than `keepalive`, so a single late one doesn't trip it.
        /// A uTP connection's own silence limit follows it from the next start.
        peer_timeout: Secs = 220.0, 30.0 => HOUR, Live;
        /// Messages queued for one peer's writer. Sends are queued without waiting, so a peer
        /// whose queue is full isn't keeping up with what we send it and is disconnected
        /// rather than buffered for without bound.
        peer_outbox: Count = 1024.0, 16.0 => 1_000_000.0, NewConnections;
        /// Messages from all of a torrent's peers waiting for the torrent. Readers wait when
        /// it's full, which pushes back on the peers through TCP rather than piling up here.
        swarm_inbox: Count = 4096.0, 16.0 => 1_000_000.0, NewTorrents;
        /// How long a stopped torrent waits for the pieces that had fully arrived to be
        /// written and hashed. Pausing waits on it, so not long.
        wind_down: Secs = 10.0, 0.0 => 5.0 * MINUTE, Live;
    }

    /// How long a peer that let us down is left alone.
    peers: Peers {
        /// How long to leave an address alone after a failed dial. Doubles with each failure
        /// in a row, up to `dial_backoff_max`; trackers and PEX keep handing out the same
        /// dead addresses.
        dial_backoff: Secs = 2.0 * MINUTE, 1.0 => DAY, Live;
        /// The longest an address is left alone after failed dials.
        dial_backoff_max: Secs = HOUR, 1.0 => 7.0 * DAY, Live;
        /// How long to leave a peer alone after it disconnected without a single block
        /// exchanged in either direction.
        fruitless_cooldown: Secs = 10.0 * MINUTE, 0.0 => DAY, Live;
        /// How long a peer stays banned after sending a piece that failed its hash, or
        /// breaking the protocol. Inbound connections from it are refused too.
        bad_peer_ban: Secs = 2.0 * HOUR, 0.0 => 30.0 * DAY, Live;
    }

    /// uTP, the transport over UDP.
    utp: Utp {
        /// uTP connections at once on our UDP socket, inbound and outbound together.
        max_connections: Count = 4096.0, 1.0 => 1_000_000.0, NextStart;
        /// A uTP connection's receive window, which is what bounds its throughput (one window
        /// per round trip): 4 MiB is about 330 Mbit/s at 100 ms. The window is a limit, not an
        /// allocation. Also the cap the send buffer grows to.
        window: Bytes = 4.0 * MIB, 64.0 * KIB => GIB, NextStart;
        /// What the uTP UDP socket's kernel receive buffer is asked for, to absorb bursts
        /// from many peers. The system may give less.
        udp_recv_buffer: Bytes = 32.0 * MIB, 64.0 * KIB => GIB, NextStart;
    }

    /// Finding peers without a tracker.
    discovery: Discovery {
        /// BEP 11 (PEX): how often each peer is sent our current view of the swarm. The BEP
        /// asks for no more often than once a minute.
        pex_interval: Secs = MINUTE, MINUTE => HOUR, Live;
        /// The most peers one PEX message adds. The BEP recommends about 50.
        pex_max_added: Count = 50.0, 1.0 => 200.0, Live;
        /// BEP 28 (tracker exchange): how often each peer is told of the trackers that are
        /// new to it. The BEP asks for no more often than every two minutes.
        tex_interval: Secs = 2.0 * MINUTE, 2.0 * MINUTE => HOUR, Live;
        /// BEP 14: how often the local network is told which torrents we serve. The BEP
        /// suggests five minutes.
        lsd_interval: Secs = 5.0 * MINUTE, MINUTE => DAY, Live;
        /// How often a torrent is looked up in the DHT and we announce ourselves for it.
        /// Announced peers expire from nodes after roughly 45 minutes.
        dht_announce_interval: Secs = 5.0 * MINUTE, 30.0 => 45.0 * MINUTE, Live;
        /// First retry after a DHT lookup that found no peers or failed, doubling up to
        /// `dht_announce_interval`.
        dht_retry: Secs = 5.0, 1.0 => 5.0 * MINUTE, Live;
    }

    /// Announcing to trackers.
    trackers: Trackers {
        /// After a failed announce, how long before the next try; doubles per failure in a
        /// row, up to `retry_max`.
        retry: Secs = MINUTE, 5.0 => HOUR, Live;
        /// The longest wait between tries of a tracker that keeps failing.
        retry_max: Secs = 30.0 * MINUTE, 5.0 => DAY, Live;
        /// The shortest wait between regular announces, whatever the tracker asks for.
        interval_min: Secs = MINUTE, 10.0 => HOUR, Live;
        /// The longest wait between regular announces, whatever the tracker asks for.
        interval_max: Secs = 2.0 * HOUR, MINUTE => 7.0 * DAY, Live;
        /// The least time from one announce to a tracker to the next one the user asks for
        /// out of turn; a tracker's own `min interval`, where it sends one, is kept to as
        /// well.
        reannounce_min: Secs = MINUTE, 10.0 => HOUR, Live;
        /// Bound on a whole HTTP announce, from connecting to the last byte of the response.
        http_timeout: Secs = 30.0, 1.0 => 10.0 * MINUTE, Live;
        /// The largest announce response taken. One is a few KiB of peers; past this the
        /// tracker is broken or hostile.
        response_max: Bytes = 2.0 * MIB, 4.0 * KIB => 256.0 * MIB, Live;
        /// BEP 15: a UDP tracker request is sent again if no answer comes within this, doubled
        /// for each try before it.
        udp_timeout: Secs = 15.0, 1.0 => 2.0 * MINUTE, Live;
        /// Tries of a UDP tracker request before the announce counts as failed and `retry`
        /// takes over. The BEP goes on to nine, over an hour.
        udp_attempts: Count = 3.0, 1.0 => 9.0, Live;
        /// Peers asked of a tracker in one announce. libtorrent asks for 200; a tracker gives
        /// what it will, and the more peers are known the better the good ones are found.
        numwant: Count = 2000.0, 1.0 => 10_000.0, Live;
        /// The least time between scrapes of one tracker for one torrent; they only run when
        /// an announce left the swarm's counts unsaid.
        scrape_interval: Secs = 30.0 * MINUTE, MINUTE => DAY, Live;
        /// How long the courtesy `stopped` announce may take on the way out.
        stopped_timeout: Secs = 5.0, 0.0 => MINUTE, Live;
        /// How long looking up a UDP tracker's name may take.
        dns_timeout: Secs = 15.0, 1.0 => 2.0 * MINUTE, Live;
    }

    /// BEP 19: HTTP mirrors of a torrent's files.
    web_seeds: WebSeeds {
        /// Range requests in flight at once per web seed. A few keep a mirror busy across
        /// each request's round trip without looking like a download accelerator to it.
        jobs: Count = 4.0, 1.0 => 64.0, Live;
        /// A web seed's jobs together fetch about this much of its measured throughput, so a
        /// fast mirror gets long runs of pieces and a slow one doesn't sit on many.
        run_target: Secs = 4.0, 0.5 => MINUTE, Live;
        /// Requests one web seed job keeps in flight when its run spans several files.
        pipeline: Count = 4.0, 1.0 => 64.0, Live;
        /// The most one web seed request fetches.
        max_run: Bytes = 16.0 * MIB, 16.0 * KIB => 4.0 * GIB, Live;
        /// After a failed request, a web seed rests this long, doubling per failure in a row
        /// up to `backoff_max`.
        backoff: Secs = 2.0, 0.1 => HOUR, Live;
        /// The longest a web seed that keeps failing rests.
        backoff_max: Secs = 10.0 * MINUTE, 1.0 => DAY, Live;
        /// How long to wait for a connection to a web seed.
        connect_timeout: Secs = 10.0, 1.0 => 2.0 * MINUTE, NextStart;
        /// The longest a web seed may go without sending a byte mid-response.
        read_timeout: Secs = 30.0, 1.0 => 10.0 * MINUTE, NextStart;
    }

    /// BEP 9: fetching a magnet's metadata from peers.
    metadata: Metadata {
        /// Largest metadata fetched. An info dict is mostly piece hashes, and 8 MiB is about
        /// 400k pieces, more than torrent makers produce; a peer claiming more is lying or
        /// broken.
        max_size: Bytes = 8.0 * MIB, 64.0 * KIB => GIB, NewTorrents;
        /// How long a single peer gets to complete the whole exchange once connected, before
        /// another peer gets to try.
        peer_timeout: Secs = 30.0, 1.0 => 10.0 * MINUTE, NewTorrents;
        /// How long a fetch keeps going with no new peer turning up.
        idle_timeout: Secs = 2.0 * MINUTE, 5.0 => DAY, NewTorrents;
        /// The most a fetch may take in total, however many fresh addresses keep arriving.
        overall_timeout: Secs = 10.0 * MINUTE, 10.0 => 7.0 * DAY, NewTorrents;
        /// Peers the metadata is asked of at once. Any one can serve all of it; what this
        /// absorbs is that most addresses a tracker hands out are unreachable.
        concurrent_fetches: Count = 32.0, 1.0 => 1024.0, NewTorrents;
        /// The most peers a fetch keeps track of. It needs one that answers, and one
        /// tracker's answer alone may name hundreds of thousands.
        max_peers: Count = 10_000.0, 1.0 => 1_000_000.0, NewTorrents;
    }

    /// BEP 46: torrents that follow a key in the DHT for updates.
    feeds: Feeds {
        /// Between polls of a key whose item was found.
        poll: Secs = HOUR, MINUTE => 30.0 * DAY, NewTorrents;
        /// The first retry after a poll that found nothing; doubled each time, up to `poll`.
        retry: Secs = 5.0 * MINUTE, 10.0 => DAY, NewTorrents;
        /// How long adding a magnet that only names a key keeps looking for its item before
        /// giving up.
        resolve_patience: Secs = 10.0 * MINUTE, 10.0 => DAY, NewTorrents;
    }

    /// Asking the router to forward our ports.
    port_mapping: PortMapping {
        /// How long a mapping is asked for; the router may grant less, and renewals follow
        /// what it granted.
        lease: Secs = 2.0 * HOUR, 2.0 * MINUTE => 7.0 * DAY, NextStart;
        /// How often to look again when there was no router to map on.
        retry: Secs = 10.0 * MINUTE, 10.0 => DAY, NextStart;
        /// How long the search for a UPnP router may take.
        search_timeout: Secs = 5.0, 1.0 => MINUTE, NextStart;
    }

    /// Keeping what was downloaded across pauses and restarts.
    saving: Saving {
        /// How long shutting down waits for the torrents' last resume files to be written.
        shutdown_saves: Secs = 10.0, 0.0 => 10.0 * MINUTE, Live;
        /// How long shutting down then waits for the trackers to be told we're leaving.
        shutdown_goodbyes: Secs = 2.0, 0.0 => MINUTE, Live;
        /// How soon a paused torrent's resume file is written again after a write that
        /// failed.
        resave: Secs = 30.0, 1.0 => HOUR, Live;
    }

    @ordered {
        requests.min_window <= requests.max_window;
        connections.keepalive <= connections.peer_timeout;
        peers.dial_backoff <= peers.dial_backoff_max;
        discovery.dht_retry <= discovery.dht_announce_interval;
        trackers.retry <= trackers.retry_max;
        trackers.interval_min <= trackers.interval_max;
        feeds.retry <= feeds.poll;
        web_seeds.backoff <= web_seeds.backoff_max;
    }
}

impl Tuning {
    /// `Ok` if these can be run with, else what is wrong, as sentences for the user.
    pub fn check(&self) -> Result<(), String> {
        match self.problems() {
            problems if problems.is_empty() => Ok(()),
            problems => Err(problems.join(" ")),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn the_defaults_are_within_their_own_ranges() {
        assert_eq!(Tuning::default().problems(), Vec::<String>::new());
        for tunable in Tuning::schema() {
            assert!(tunable.min <= tunable.max, "{}.{}", tunable.group, tunable.name);
            assert!(
                !tunable.about.is_empty(),
                "{}.{} says what it is",
                tunable.group,
                tunable.name
            );
        }
    }

    #[test]
    fn a_file_sets_some_and_the_rest_keep_their_defaults() {
        let tuning: Tuning = serde_json::from_str(
            r#"{"connections": {"half_open": 32, "happy_eyeballs_delay": 0.5}, "peers": {"bad_peer_ban": 60}}"#,
        )
        .unwrap();
        assert_eq!(tuning.connections.half_open, 32);
        assert_eq!(tuning.connections.happy_eyeballs_delay, Duration::from_millis(500));
        assert_eq!(tuning.peers.bad_peer_ban, Duration::from_secs(60));
        assert_eq!(
            Tuning {
                connections: Connections {
                    half_open: 256,
                    happy_eyeballs_delay: Duration::from_millis(250),
                    ..tuning.connections
                },
                peers: Peers::default(),
                ..tuning
            },
            Tuning::default()
        );
    }

    #[test]
    fn times_are_written_as_seconds_and_read_back() {
        let written = serde_json::to_value(Tuning::default()).unwrap();
        assert_eq!(written["connections"]["connect_timeout"], 5);
        assert_eq!(written["connections"]["happy_eyeballs_delay"], 0.25);
        assert_eq!(written["memory"]["unwritten"], 128 * 1024 * 1024);
        assert_eq!(serde_json::from_value::<Tuning>(written).unwrap(), Tuning::default());
        assert!(serde_json::from_str::<Tuning>(r#"{"peers": {"bad_peer_ban": -1}}"#).is_err());
    }

    #[test]
    fn a_value_outside_its_range_is_a_problem_and_repair_moves_it_in() {
        let mut tuning = Tuning::default();
        tuning.sharing.upload_slots = 0;
        tuning.memory.unwritten = 1;
        let problems = tuning.problems();
        assert_eq!(problems.len(), 2, "{problems:?}");
        assert!(
            problems
                .iter()
                .any(|p| p.starts_with("tuning.sharing.upload_slots is 0")),
            "{problems:?}"
        );
        assert!(tuning.check().is_err());

        tuning.repair();
        assert_eq!(tuning.sharing.upload_slots, 1);
        assert_eq!(tuning.memory.unwritten, 1024 * 1024);
        assert_eq!(tuning.check(), Ok(()));
    }

    #[test]
    fn a_pair_the_wrong_way_round_is_a_problem_and_repair_resets_it() {
        let mut tuning = Tuning::default();
        tuning.requests.min_window = 200;
        assert!(
            tuning
                .check()
                .unwrap_err()
                .contains("tuning.requests.min_window is 200, more than")
        );
        tuning.repair();
        assert_eq!(tuning.requests, Requests::default());
    }

    #[test]
    fn only_next_start_tunables_need_a_restart() {
        let before = Tuning::default();
        let mut live = before;
        live.connections.half_open = 8;
        assert!(!live.restart_needed(&before));
        let mut next_start = before;
        next_start.utp.window = 1024 * 1024;
        assert!(next_start.restart_needed(&before));
    }
}
