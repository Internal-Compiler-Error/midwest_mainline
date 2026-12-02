//! `downloader daemon` as a script sees it: the binary started on an ephemeral loopback port
//! in a scratch data directory, driven over HTTP.

use reqwest::{Client, Method, Response, StatusCode};
use serde_json::{Value, json};
use sha1::Digest;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Daemon {
    child: Child,
    /// `http://127.0.0.1:<port>/api/v1`
    base: String,
    dir: PathBuf,
    http: Client,
    token: String,
}

/// A scratch data directory whose settings keep the session off the network's well-known
/// ports: any listen port, no DHT, no port mapping.
fn data_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("downloader-api-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("downloads")).unwrap();
    let settings = json!({
        "listen_port": 0,
        "dht": false,
        "port_mapping": false,
        "utp": false,
        "download_dir": dir.join("downloads"),
    });
    std::fs::write(dir.join("settings.json"), settings.to_string()).unwrap();
    dir
}

fn spawn(dir: &Path, token: Option<&str>) -> Child {
    let mut command = Command::new(env!("CARGO_BIN_EXE_downloader"));
    command
        .args(["daemon", "--listen", "127.0.0.1:0"])
        .env("DOWNLOADER_DATA_DIR", dir)
        .env("RUST_LOG", "warn")
        .env_remove("OTEL_EXPORTER_OTLP_ENDPOINT")
        .env_remove("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
        .env_remove("DOWNLOADER_LOG_ADDR")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    match token {
        Some(token) => command.env("DOWNLOADER_API_TOKEN", token),
        None => command.env_remove("DOWNLOADER_API_TOKEN"),
    };
    command.spawn().unwrap()
}

impl Daemon {
    fn start(name: &str) -> Self {
        Self::start_with(data_dir(name), None)
    }

    fn start_with(dir: PathBuf, token: Option<&str>) -> Self {
        let mut child = spawn(&dir, token);
        let stdout = child.stdout.take().unwrap();
        let (found, address) = std::sync::mpsc::channel();
        // read to the end, so a chatty log never fills the pipe and stalls the daemon
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some(rest) = line.strip_prefix("control API on ") {
                    let _ = found.send(rest.split(',').next().unwrap().to_string());
                }
            }
        });
        let base = address
            .recv_timeout(Duration::from_secs(60))
            .expect("the daemon didn't say where it listens");
        let token = match token {
            Some(token) => token.to_string(),
            None => std::fs::read_to_string(dir.join("api-token"))
                .unwrap()
                .trim()
                .to_string(),
        };
        Self {
            child,
            base,
            dir,
            http: Client::new(),
            token,
        }
    }

    fn downloads(&self) -> PathBuf {
        self.dir.join("downloads")
    }

    async fn call(&self, method: Method, path: &str, body: Option<Value>) -> Response {
        let mut request = self
            .http
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(&self.token);
        if let Some(body) = body {
            request = request
                .header("content-type", "application/json")
                .body(body.to_string());
        }
        request.send().await.unwrap()
    }

    async fn get(&self, path: &str) -> Value {
        let response = self.call(Method::GET, path, None).await;
        assert_eq!(response.status(), StatusCode::OK, "GET {path}");
        response.json_value().await
    }

    async fn add_torrent(&self, bytes: Vec<u8>, query: &str) -> u64 {
        let response = self
            .http
            .post(format!("{}/torrents?{query}", self.base))
            .bearer_auth(&self.token)
            .header("content-type", "application/x-bittorrent")
            .body(bytes)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        response.json_value().await["id"].as_u64().unwrap()
    }

    /// Polls the torrent until `done` holds of it, failing after a while.
    async fn wait_for(&self, id: u64, what: &str, done: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let row = self.get(&format!("/torrents/{id}")).await;
            if done(&row) {
                return row;
            }
            assert!(Instant::now() < deadline, "torrent {id} never got {what}: {row}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

trait JsonValue {
    async fn json_value(self) -> Value;
}

impl JsonValue for Response {
    async fn json_value(self) -> Value {
        let text = self.text().await.unwrap();
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}"))
    }
}

/// A one-file torrent of three pieces, and its contents.
fn torrent(name: &str) -> (Vec<u8>, Vec<u8>) {
    let content: Vec<u8> = (0..40u8).collect();
    let mut info = format!("d6:lengthi40e4:name{}:{name}12:piece lengthi16e6:pieces60:", name.len()).into_bytes();
    info.extend(content.chunks(16).flat_map(|c| sha1::Sha1::digest(c).to_vec()));
    info.push(b'e');
    ([&b"d4:info"[..], &info, b"e"].concat(), content)
}

#[tokio::test]
async fn requests_without_the_token_are_refused() {
    let daemon = Daemon::start("auth");
    let url = format!("{}/torrents", daemon.base);
    let http = &daemon.http;

    let bare = http.get(&url).send().await.unwrap();
    assert_eq!(bare.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(bare.headers()["www-authenticate"], "Bearer");
    assert!(bare.json_value().await["error"].is_string());
    let wrong = format!("{}x", &daemon.token[1..]);
    for authorization in [
        format!("Bearer {wrong}"),
        format!("Bearer {}", &daemon.token[..daemon.token.len() - 1]),
        format!("Bearer {}x", daemon.token),
        format!("Basic {}", daemon.token),
        daemon.token.clone(),
        "Bearer ".to_string(),
    ] {
        let response = http
            .get(&url)
            .header("authorization", &authorization)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{authorization}");
    }
    // nothing is added by a request that's turned away
    let post = http
        .post(&url)
        .header("content-type", "application/json")
        .body(json!({"magnet": format!("magnet:?xt=urn:btih:{}", "ab".repeat(20))}).to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(post.status(), StatusCode::UNAUTHORIZED);
    let unknown = http.get(format!("{}/nothing", daemon.base)).send().await.unwrap();
    assert_eq!(unknown.status(), StatusCode::UNAUTHORIZED);

    assert_eq!(daemon.get("/torrents").await, json!([]));
    let unknown = daemon.call(Method::GET, "/nothing", None).await;
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);

    // a browser's preflight from another origin gets no permission to read anything
    let preflight = http
        .request(Method::OPTIONS, &url)
        .header("origin", "https://example.com")
        .header("access-control-request-method", "GET")
        .header("access-control-request-headers", "authorization")
        .send()
        .await
        .unwrap();
    assert!(!preflight.status().is_success());
    assert!(preflight.headers().get("access-control-allow-origin").is_none());

    assert_eq!(daemon.token.len(), 64);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(daemon.dir.join("api-token"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}

#[tokio::test]
async fn a_torrent_is_added_watched_to_completion_and_removed() {
    let daemon = Daemon::start("lifecycle");
    let (metainfo, content) = torrent("api.bin");
    std::fs::write(daemon.downloads().join("api.bin"), &content).unwrap();

    let root = daemon.downloads().display().to_string();
    let query: String = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("root", &root)
        .finish();
    let id = daemon.add_torrent(metainfo.clone(), &query).await;
    let row = daemon
        .wait_for(id, "complete", |row| {
            row["kind"] == "downloading" && row["completed"] == true
        })
        .await;
    assert_eq!(row["name"], "api.bin");
    assert_eq!(row["root"], root);
    assert_eq!(row["files"][0]["path"], "api.bin");
    assert_eq!(row["verified_pieces"], 3);
    let list = daemon.get("/torrents").await;
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(list[0]["id"], id);
    let status = daemon.get("/status").await;
    assert!(status["download_bps"].is_number());

    // the list without the lists: the same torrent, its files, peers and trackers left out
    let light = daemon.get("/torrents?lists=0").await;
    assert_eq!(light[0]["id"], list[0]["id"]);
    assert_eq!(light[0]["name"], list[0]["name"]);
    assert_eq!(light[0]["files"], json!([]));
    assert_eq!(light[0]["trackers"], json!([]));
    assert_ne!(list[0]["files"], json!([]));
    assert_eq!(
        daemon.call(Method::GET, "/torrents?lists=maybe", None).await.status(),
        StatusCode::BAD_REQUEST
    );

    // the same torrent again is a failed entry, not a second copy
    let again = daemon.add_torrent(metainfo, &query).await;
    daemon.wait_for(again, "failed", |row| row["kind"] == "failed").await;
    assert_eq!(
        daemon
            .call(Method::DELETE, &format!("/torrents/{again}"), None)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );

    let change = daemon
        .call(
            Method::PATCH,
            &format!("/torrents/{id}"),
            Some(json!({"sequential": true, "edges_first": true})),
        )
        .await;
    assert_eq!(change.status(), StatusCode::NO_CONTENT);
    daemon
        .wait_for(id, "sequential", |row| {
            row["sequential"] == true && row["edges_first"] == true
        })
        .await;
    let wrong_files = daemon
        .call(
            Method::PATCH,
            &format!("/torrents/{id}"),
            Some(json!({"selected": [true, false]})),
        )
        .await;
    assert_eq!(wrong_files.status(), StatusCode::BAD_REQUEST);
    let ranked = daemon
        .call(
            Method::PATCH,
            &format!("/torrents/{id}"),
            Some(json!({"priorities": ["high"]})),
        )
        .await;
    assert_eq!(ranked.status(), StatusCode::NO_CONTENT);
    daemon
        .wait_for(id, "the file at high", |row| row["files"][0]["priority"] == "high")
        .await;
    for refused in [
        json!({"priorities": ["high", "low"]}),
        json!({"priorities": ["urgent"]}),
    ] {
        let response = daemon
            .call(Method::PATCH, &format!("/torrents/{id}"), Some(refused))
            .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    // a tracker put on shows in the torrent's list, and taken off is gone from it
    let tracker = "http://127.0.0.1:1/announce";
    let listed = |row: &serde_json::Value| {
        row["trackers"]
            .as_array()
            .is_some_and(|all| all.iter().any(|t| t["tracker"] == tracker))
    };
    let trackers = format!("/torrents/{id}/trackers");
    let no_tracker = daemon
        .call(Method::POST, &trackers, Some(json!({"url": "/etc/passwd"})))
        .await;
    assert_eq!(no_tracker.status(), StatusCode::BAD_REQUEST);
    let added = daemon
        .call(Method::POST, &trackers, Some(json!({"url": tracker})))
        .await;
    assert_eq!(added.status(), StatusCode::NO_CONTENT);
    daemon.wait_for(id, "the tracker listed", listed).await;
    let twice = daemon
        .call(Method::POST, &trackers, Some(json!({"url": tracker})))
        .await;
    assert_eq!(twice.status(), StatusCode::CONFLICT);
    let removed = daemon
        .call(Method::DELETE, &trackers, Some(json!({"url": tracker})))
        .await;
    assert_eq!(removed.status(), StatusCode::NO_CONTENT);
    daemon.wait_for(id, "the tracker gone", |row| !listed(row)).await;

    // its files go to another folder and it carries on from there; a move that can't be
    // made says why and changes nothing
    let elsewhere = std::env::temp_dir().join(format!("downloader-api-move-{}-{id}", std::process::id()));
    std::fs::create_dir_all(&elsewhere).unwrap();
    let moving = format!("/torrents/{id}/move");
    let relative = daemon
        .call(Method::POST, &moving, Some(json!({"to": "elsewhere"})))
        .await;
    assert_eq!(relative.status(), StatusCode::BAD_REQUEST);
    let nowhere = daemon
        .call(Method::POST, &moving, Some(json!({"to": elsewhere.join("missing")})))
        .await;
    assert_eq!(nowhere.status(), StatusCode::CONFLICT);
    let moved = daemon.call(Method::POST, &moving, Some(json!({"to": elsewhere}))).await;
    assert_eq!(moved.status(), StatusCode::NO_CONTENT);
    let there = elsewhere.display().to_string();
    daemon
        .wait_for(id, "the torrent in its new folder", |row| row["root"] == there.as_str())
        .await;
    assert!(elsewhere.join("api.bin").exists());
    assert!(!daemon.downloads().join("api.bin").exists());
    // and back, for what follows
    let back = daemon
        .call(Method::POST, &moving, Some(json!({"to": daemon.downloads()})))
        .await;
    assert_eq!(back.status(), StatusCode::NO_CONTENT);
    assert!(daemon.downloads().join("api.bin").exists());
    std::fs::remove_dir_all(&elsewhere).unwrap();

    // its file gets another name on disk and the torrent carries on with it; a name that
    // can't be says why and changes nothing
    let renaming = format!("/torrents/{id}/rename");
    for (refused, status) in [
        (json!({"path": "api.bin", "name": "sub/api.bin"}), StatusCode::CONFLICT),
        (json!({"path": "no such file", "name": "x"}), StatusCode::CONFLICT),
        (json!({"path": "api.bin"}), StatusCode::BAD_REQUEST),
    ] {
        let response = daemon.call(Method::POST, &renaming, Some(refused.clone())).await;
        assert_eq!(response.status(), status, "{refused}");
    }
    let renamed = daemon
        .call(
            Method::POST,
            &renaming,
            Some(json!({"path": "api.bin", "name": "renamed.bin"})),
        )
        .await;
    assert_eq!(renamed.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        daemon.get(&format!("/torrents/{id}")).await["files"][0]["path"],
        "renamed.bin"
    );
    assert!(daemon.downloads().join("renamed.bin").exists());
    assert!(!daemon.downloads().join("api.bin").exists());
    // and back, for what follows
    let back = daemon
        .call(
            Method::POST,
            &renaming,
            Some(json!({"path": "renamed.bin", "name": "api.bin"})),
        )
        .await;
    assert_eq!(back.status(), StatusCode::NO_CONTENT);
    assert!(daemon.downloads().join("api.bin").exists());

    let typo = daemon
        .call(
            Method::PATCH,
            &format!("/torrents/{id}"),
            Some(json!({"sequentail": true})),
        )
        .await;
    assert_eq!(typo.status(), StatusCode::BAD_REQUEST);

    let pause = daemon.call(Method::POST, &format!("/torrents/{id}/pause"), None).await;
    assert_eq!(pause.status(), StatusCode::NO_CONTENT);
    let paused = daemon.wait_for(id, "paused", |row| row["kind"] == "paused").await;
    assert_eq!(paused["reason"], "user");
    daemon
        .call(Method::POST, &format!("/torrents/{id}/unpause"), None)
        .await;
    daemon
        .wait_for(id, "unpaused", |row| row["kind"] == "downloading")
        .await;
    let recheck = daemon
        .call(Method::POST, &format!("/torrents/{id}/recheck"), None)
        .await;
    assert_eq!(recheck.status(), StatusCode::NO_CONTENT);
    daemon
        .wait_for(id, "checked again", |row| {
            row["kind"] == "downloading" && row["completed"] == true
        })
        .await;

    let remove = daemon.call(Method::DELETE, &format!("/torrents/{id}"), None).await;
    assert_eq!(remove.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        daemon
            .call(Method::GET, &format!("/torrents/{id}"), None)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        daemon
            .call(Method::POST, &format!("/torrents/{id}/pause"), None)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(daemon.get("/torrents").await, json!([]));
    assert!(daemon.downloads().join("api.bin").exists(), "removal kept the files");
}

#[tokio::test]
async fn a_torrent_added_to_choose_waits_to_be_started() {
    let daemon = Daemon::start("choose");
    let (metainfo, content) = torrent("chosen.bin");
    std::fs::write(daemon.downloads().join("chosen.bin"), &content).unwrap();
    let id = daemon.add_torrent(metainfo, "choose=true").await;
    let row = daemon
        .wait_for(id, "to choosing", |row| row["kind"] == "choosing")
        .await;
    assert_eq!(row["root"], daemon.downloads().display().to_string());
    assert_eq!(row["files"][0]["selected"], true);

    let early = daemon.call(Method::POST, "/torrents/99/start", None).await;
    assert_eq!(early.status(), StatusCode::NOT_FOUND);
    let start = daemon
        .call(
            Method::POST,
            &format!("/torrents/{id}/start"),
            Some(json!({"selected": [true]})),
        )
        .await;
    assert_eq!(start.status(), StatusCode::NO_CONTENT);
    daemon
        .wait_for(id, "complete", |row| {
            row["kind"] == "downloading" && row["completed"] == true
        })
        .await;
    let again = daemon.call(Method::POST, &format!("/torrents/{id}/start"), None).await;
    assert_eq!(again.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn a_torrent_added_with_a_category_goes_to_its_folder() {
    let daemon = Daemon::start("categories");
    let films = daemon.dir.join("films");
    let define = async |name: &str, body: Option<Value>| {
        let path = format!("/categories/{name}");
        daemon.call(Method::PUT, &path, body).await
    };
    assert_eq!(
        define("Films", Some(json!({"dir": films}))).await.status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(define("Music", None).await.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        define("Odd", Some(json!({"dir": "relative"}))).await.status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        daemon.get("/settings").await["categories"]["Films"]["dir"],
        json!(films)
    );

    // the category's folder, unless a root is given, and the download directory for a
    // category without one
    let (first, _) = torrent("first.bin");
    let id = daemon.add_torrent(first, "category=Films&tag=new&tag=to+watch").await;
    let known = |row: &Value| row["kind"] == "downloading";
    let row = daemon.wait_for(id, "to start", known).await;
    assert_eq!(row["root"], films.display().to_string());
    assert_eq!(row["category"], "Films");
    assert_eq!(row["tags"], json!(["new", "to watch"]));

    let (second, _) = torrent("second.bin");
    use base64::Engine;
    let body = json!({
        "torrent": base64::engine::general_purpose::STANDARD.encode(second),
        "category": "Films",
        "root": daemon.downloads(),
    });
    let added = daemon.call(Method::POST, "/torrents", Some(body)).await;
    assert_eq!(added.status(), StatusCode::CREATED);
    let elsewhere = added.json_value().await["id"].as_u64().unwrap();
    let row = daemon.wait_for(elsewhere, "to start", known).await;
    assert_eq!(row["root"], daemon.downloads().display().to_string());

    let (third, _) = torrent("third.bin");
    let plain = daemon.add_torrent(third, "category=Music").await;
    let row = daemon.wait_for(plain, "to start", known).await;
    assert_eq!(row["root"], daemon.downloads().display().to_string());

    let (fourth, _) = torrent("fourth.bin");
    let refused = daemon
        .http
        .post(format!("{}/torrents?category=%20", daemon.base))
        .bearer_auth(&daemon.token)
        .header("Content-Type", "application/x-bittorrent")
        .body(fourth)
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        daemon.get("/torrents").await.as_array().unwrap().len(),
        3,
        "nothing was added"
    );

    // the list says which is in what, and a category lists how many it has
    let list = daemon.get("/torrents?lists=0").await;
    assert_eq!(list[0]["category"], "Films");
    assert_eq!(list[2]["tags"], json!([]));
    assert_eq!(
        daemon.get("/categories").await,
        json!([
            {"name": "Films", "dir": films, "torrents": 2},
            {"name": "Music", "dir": null, "torrents": 1},
        ])
    );

    // changed later: tags replaced, the category left as it is unless it's named, null for none
    let patch = async |id: u64, body: Value| {
        let path = format!("/torrents/{id}");
        daemon.call(Method::PATCH, &path, Some(body)).await
    };
    assert_eq!(
        patch(id, json!({"tags": ["seen"]})).await.status(),
        StatusCode::NO_CONTENT
    );
    let row = daemon
        .wait_for(id, "its tags", |row| row["tags"] == json!(["seen"]))
        .await;
    assert_eq!(row["category"], "Films");
    assert_eq!(row["root"], films.display().to_string());
    assert_eq!(
        patch(id, json!({"category": null})).await.status(),
        StatusCode::NO_CONTENT
    );
    daemon
        .wait_for(id, "no category", |row| row["category"].is_null())
        .await;
    assert_eq!(patch(id, json!({"tags": [""]})).await.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        patch(plain, json!({"category": "Unlisted"})).await.status(),
        StatusCode::NO_CONTENT
    );
    daemon
        .wait_for(plain, "its category", |row| row["category"] == "Unlisted")
        .await;

    // deleting one takes its torrents out of it, and its files stay where they are
    let delete = async |name: &str| {
        let path = format!("/categories/{name}");
        daemon.call(Method::DELETE, &path, None).await
    };
    assert_eq!(delete("Films").await.status(), StatusCode::NO_CONTENT);
    let row = daemon
        .wait_for(elsewhere, "no category", |row| row["category"].is_null())
        .await;
    assert_eq!(row["root"], daemon.downloads().display().to_string());
    assert_eq!(delete("Films").await.status(), StatusCode::NOT_FOUND);
    assert_eq!(delete("Unlisted").await.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        daemon.get("/categories").await,
        json!([{"name": "Music", "dir": null, "torrents": 0}])
    );
}

#[tokio::test]
async fn torrents_come_as_magnets_or_contents_never_as_paths() {
    let daemon = Daemon::start("sources");
    let (metainfo, _) = torrent("on-disk.bin");
    let on_disk = daemon.dir.join("on-disk.torrent");
    std::fs::write(&on_disk, &metainfo).unwrap();
    let add = |body: Value| daemon.call(Method::POST, "/torrents", Some(body));

    for refused in [
        json!({"magnet": on_disk}),
        json!({"magnet": "/etc/passwd"}),
        json!({"magnet": "magnet:?dn=nothing-to-find"}),
        json!({"torrent": "not base64!"}),
        json!({"torrent": "aGVsbG8="}),
        json!({}),
        json!({"magnet": format!("magnet:?xt=urn:btih:{}", "ab".repeat(20)), "torrent": "aGVsbG8="}),
        json!({"magnet": format!("magnet:?xt=urn:btih:{}", "ab".repeat(20)), "root": "relative/dir"}),
        json!({"magnet": format!("magnet:?xt=urn:btih:{}", "ab".repeat(20)), "path": "/tmp"}),
    ] {
        let response = add(refused.clone()).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{refused}");
        assert!(response.json_value().await["error"].is_string());
    }
    assert_eq!(daemon.get("/torrents").await, json!([]));

    let magnet = format!("magnet:?xt=urn:btih:{}&dn=wanted", "cd".repeat(20));
    let response = add(json!({"magnet": magnet})).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let id = response.json_value().await["id"].as_u64().unwrap();
    let row = daemon.get(&format!("/torrents/{id}")).await;
    // with no DHT and no trackers its metadata has nowhere to come from, so it may have
    // failed already
    assert!(row["kind"] == "resolving" || row["kind"] == "failed", "{row}");
    assert_eq!(row["source"], magnet);

    use base64::Engine;
    let encoded = base64::engine::general_purpose::STANDARD.encode(&metainfo);
    let response = add(json!({"torrent": encoded, "paused": true})).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let id = response.json_value().await["id"].as_u64().unwrap();
    daemon.wait_for(id, "paused", |row| row["kind"] == "paused").await;

    let raw = daemon
        .http
        .post(format!("{}/torrents", daemon.base))
        .bearer_auth(&daemon.token)
        .header("content-type", "application/x-bittorrent")
        .body("d4:infod".to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(raw.status(), StatusCode::BAD_REQUEST);

    let missing = daemon
        .call(Method::POST, &format!("/resumable/{}", "ef".repeat(20)), None)
        .await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(daemon.get("/resumable").await, json!([]));
}

#[tokio::test]
async fn settings_are_read_and_changed() {
    let daemon = Daemon::start("settings");
    let settings = daemon.get("/settings").await;
    assert_eq!(settings["dht"], false);
    assert_eq!(settings["upload_limit"], 0);

    let patch = daemon
        .call(Method::PATCH, "/settings", Some(json!({"upload_limit": 12345})))
        .await;
    assert_eq!(patch.status(), StatusCode::OK);
    assert_eq!(patch.json_value().await, json!({"restart_needed": false}));
    let settings = daemon.get("/settings").await;
    assert_eq!(settings["upload_limit"], 12345);
    assert_eq!(settings["dht"], false, "a patch leaves the rest alone");
    let saved: Value = serde_json::from_slice(&std::fs::read(daemon.dir.join("settings.json")).unwrap()).unwrap();
    assert_eq!(saved["upload_limit"], 12345);

    let mut replaced = settings.clone();
    replaced["utp"] = json!(true);
    let put = daemon.call(Method::PUT, "/settings", Some(replaced)).await;
    assert_eq!(put.json_value().await, json!({"restart_needed": true}));
    assert_eq!(daemon.get("/settings").await["utp"], true);

    for refused in [
        json!({"no_such_setting": 1}),
        json!({"upload_limit": "fast"}),
        json!([1]),
    ] {
        let response = daemon.call(Method::PATCH, "/settings", Some(refused.clone())).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{refused}");
    }
    assert_eq!(daemon.get("/settings").await["upload_limit"], 12345);

    // tunables are patched one at a time, and one that can't be run with is refused
    assert_eq!(settings["tuning"]["connections"]["half_open"], 256);
    let patch = json!({"tuning": {"connections": {"half_open": 32}, "peers": {"bad_peer_ban": 60.5}}});
    let patched = daemon.call(Method::PATCH, "/settings", Some(patch)).await;
    assert_eq!(patched.json_value().await, json!({"restart_needed": false}));
    let tuning = daemon.get("/settings").await["tuning"].clone();
    assert_eq!(tuning["connections"]["half_open"], 32);
    assert_eq!(tuning["peers"]["bad_peer_ban"], 60.5);
    assert_eq!(
        tuning["connections"]["connect_timeout"], 5,
        "the rest of the group stays"
    );
    for refused in [
        json!({"tuning": {"connections": {"no_such_tunable": 1}}}),
        json!({"tuning": {"no_such_group": {}}}),
        json!({"tuning": {"sharing": {"upload_slots": 0}}}),
        json!({"tuning": {"sharing": {"upload_slots": "many"}}}),
    ] {
        let response = daemon.call(Method::PATCH, "/settings", Some(refused.clone())).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{refused}");
    }
    assert_eq!(daemon.get("/settings").await["tuning"], tuning);
    let described = daemon.get("/tunables").await;
    let half_open = described
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["group"] == "connections" && t["name"] == "half_open")
        .unwrap();
    assert_eq!(
        (&half_open["unit"], &half_open["default"], &half_open["applies"]),
        (&json!("count"), &json!(256.0), &json!("live"))
    );

    // what the client calls itself: its own name until a preset is patched in whole
    assert_eq!(settings["client"], Value::Null);
    let clients = daemon.get("/clients").await;
    assert!(clients["ours"]["peer_id_prefix"].as_str().unwrap().starts_with("-DL"));
    let preset = clients["presets"][0].clone();
    assert_eq!(preset["label"], "qBittorrent 5.3.1");
    let patch = daemon
        .call(Method::PATCH, "/settings", Some(json!({"client": preset["client"]})))
        .await;
    assert_eq!(patch.json_value().await, json!({"restart_needed": true}));
    assert_eq!(
        daemon.get("/settings").await["client"]["user_agent"],
        "qBittorrent/5.3.1"
    );
    let mut unfit = preset["client"].clone();
    unfit["user_agent"] = json!("two\r\nlines");
    let response = daemon
        .call(Method::PATCH, "/settings", Some(json!({"client": unfit})))
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        daemon.get("/settings").await["client"]["user_agent"],
        "qBittorrent/5.3.1"
    );

    assert!(daemon.get("/interfaces").await.is_array());
    let logs = daemon.get("/logs?since=0").await;
    assert!(logs["seen"].is_u64() && logs["lines"].is_array());
}

#[tokio::test]
async fn a_token_can_be_given_in_the_environment() {
    let token = "a-token-given-by-the-user";
    let daemon = Daemon::start_with(data_dir("env-token"), Some(token));
    assert_eq!(daemon.get("/torrents").await, json!([]));
    assert!(!daemon.dir.join("api-token").exists());

    let dir = data_dir("short-token");
    let status = spawn(&dir, Some("short")).wait().unwrap();
    assert!(!status.success());
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_stops_the_daemon_cleanly() {
    let mut daemon = Daemon::start("sigterm");
    assert_eq!(daemon.get("/torrents").await, json!([]));
    let killed = Command::new("kill")
        .args(["-TERM", &daemon.child.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = daemon.child.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "the daemon didn't stop");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(status.success(), "{status}");
}
