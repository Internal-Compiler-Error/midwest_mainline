//! The bytes a peer sends after the handshake. See `downloader::fuzz_peer_wire` for what must
//! hold: the codec is private to the crate, so the check lives there.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|stream: &[u8]| downloader::fuzz_peer_wire(stream));
