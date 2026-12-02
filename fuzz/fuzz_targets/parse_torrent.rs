//! A .torrent file, which is whatever its maker put in it. Parsing must not panic.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|file: &[u8]| {
    let _ = downloader::parse_torrent(file);
});
