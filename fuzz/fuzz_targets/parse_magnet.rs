//! A magnet link, which is whatever its maker put in it. Parsing must not panic, nor must
//! applying its file selection to a torrent.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|uri: &str| {
    let _ = downloader::magnet::parse_feed(uri);
    if let Ok(magnet) = downloader::parse_magnet(uri) {
        magnet.selection(64);
        magnet.hybrid_v2_hash();
    }
});
