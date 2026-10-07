#![cfg(unix)]

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[test]
fn sigterm_saves_the_routing_tables_and_exits_cleanly() {
    let dir = std::env::temp_dir().join(format!("json-rpc-server-stop-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut node = Command::new(env!("CARGO_BIN_EXE_json_rpc_server"))
        .env("DATABASE_URL", dir.join("dht.db"))
        .env("DHT_PORT", "0")
        .env("DHT_ROUTERS", "")
        .env("RPC_ADDR", "127.0.0.1:0")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut log = BufReader::new(node.stdout.take().unwrap()).lines();
    let up = log
        .by_ref()
        .map_while(Result::ok)
        .any(|line| line.contains("JSON-RPC on"));
    assert!(up, "the node never came up");

    let killed = Command::new("kill")
        .args(["-TERM", &node.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = node.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "the node didn't stop");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(status.success(), "{status}");
    assert!(
        log.map_while(Result::ok)
            .any(|line| line.contains("routing tables saved"))
    );
    std::fs::remove_dir_all(&dir).unwrap();
}
