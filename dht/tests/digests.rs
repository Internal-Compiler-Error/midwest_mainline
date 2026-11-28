//! `digests/` holds KRPC packets captured from the live DHT, one per file, as colon-separated
//! hex bytes. Real nodes send things no spec describes, so the decoder is held to them.

use midwest_mainline::message::Krpc;
use std::fs;
use std::path::Path;

fn packet(path: &Path) -> Vec<u8> {
    fs::read_to_string(path)
        .unwrap()
        .trim()
        .split(':')
        .map(|byte| {
            u8::from_str_radix(byte, 16).unwrap_or_else(|_| panic!("{}: {byte:?} isn't a hex byte", path.display()))
        })
        .collect()
}

#[test]
fn captured_packets_decode() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/digests");
    let mut paths: Vec<_> = fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path()).collect();
    paths.sort();
    assert!(!paths.is_empty());

    let failed: Vec<_> = paths
        .iter()
        .filter_map(|path| {
            let err = Krpc::decode(&packet(path)).err()?;
            Some(format!("{}: {err}", path.file_name().unwrap().to_string_lossy()))
        })
        .collect();
    assert!(
        failed.is_empty(),
        "{} of {} didn't decode:\n{}",
        failed.len(),
        paths.len(),
        failed.join("\n")
    );
}
