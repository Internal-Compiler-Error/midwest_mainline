//! The control API: HTTP and JSON over a [`Control`], under `/api/v1`, for running the client
//! headless (`downloader daemon`). Every request carries `Authorization: Bearer <token>`; see
//! `docs/api.md` for the endpoints and `docs/adr/0001-control-api.md` for why it's shaped so.
//!
//! A caller is someone who could be on another machine, so nothing here takes a path to read:
//! a torrent comes as a magnet link or as the `.torrent`'s bytes, and a resume file is named by
//! its info hash among the session's own.

use crate::control::{Control, TorrentRow};
use crate::{FileInfo, FilePriority, Settings, TorrentId, TorrentState, TrackerRefusal, is_magnet_uri};
use anyhow::Context;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, RawQuery, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::sync::Arc;
use subtle::ConstantTimeEq;

/// Where the generated token is kept, in the state directory (`Dirs::state`).
pub const TOKEN_FILE: &str = "api-token";
/// A token given in the environment takes the place of the file's.
pub const TOKEN_VAR: &str = "DOWNLOADER_API_TOKEN";
/// Shorter than this, a token is guessable.
const MIN_TOKEN_LEN: usize = 16;
/// The largest request body: a `.torrent` of a very large torrent runs to a few MiB.
const MAX_BODY: usize = 32 * 1024 * 1024;

/// The secret every request has to present.
pub struct Token {
    secret: String,
    /// where it came from, for telling the user
    pub origin: String,
}

impl Token {
    pub fn new(secret: impl Into<String>, origin: impl Into<String>) -> anyhow::Result<Self> {
        let secret = secret.into();
        anyhow::ensure!(
            secret.len() >= MIN_TOKEN_LEN && secret.bytes().all(|b| b.is_ascii_graphic()),
            "an API token has to be at least {MIN_TOKEN_LEN} printable characters, without spaces"
        );
        Ok(Self {
            secret,
            origin: origin.into(),
        })
    }

    /// `$DOWNLOADER_API_TOKEN`, else the one in `<state dir>/api-token`, made there (readable by
    /// this user alone) the first time.
    pub fn load_or_create(state_dir: &std::path::Path) -> anyhow::Result<Self> {
        if let Ok(secret) = std::env::var(TOKEN_VAR) {
            return Self::new(secret, format!("${TOKEN_VAR}"));
        }
        let path = state_dir.join(TOKEN_FILE);
        let origin = path.display().to_string();
        match std::fs::read_to_string(&path) {
            Ok(text) => Self::new(text.trim(), origin).with_context(|| format!("in {}", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let secret = hex::encode(rand::random::<[u8; 32]>());
                std::fs::create_dir_all(state_dir)?;
                let mut options = std::fs::OpenOptions::new();
                options.write(true).create_new(true);
                #[cfg(unix)]
                std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
                let mut file = options
                    .open(&path)
                    .with_context(|| format!("creating {}", path.display()))?;
                std::io::Write::write_all(&mut file, format!("{secret}\n").as_bytes())?;
                Self::new(secret, origin)
            }
            Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
        }
    }
}

/// The API's routes, all behind the token.
pub fn router(control: Arc<Control>, token: &Token) -> Router {
    let v1 = Router::new()
        .route("/status", get(status))
        .route("/torrents", get(list).post(add))
        .route("/torrents/{id}", get(details).patch(change).delete(remove))
        .route("/torrents/{id}/pause", post(pause))
        .route("/torrents/{id}/unpause", post(unpause))
        .route("/torrents/{id}/recheck", post(recheck))
        .route("/torrents/{id}/start", post(start))
        .route("/torrents/{id}/move", post(move_to))
        .route("/torrents/{id}/rename", post(rename))
        .route("/torrents/{id}/trackers", post(add_tracker).delete(remove_tracker))
        .route("/torrents/{id}/reannounce", post(reannounce))
        .route("/resumable", get(resumable))
        .route("/resumable/{info_hash}", post(resume))
        .route("/categories", get(categories))
        .route(
            "/categories/{name}",
            axum::routing::put(define_category).delete(remove_category),
        )
        .route("/settings", get(settings).put(replace_settings).patch(patch_settings))
        .route("/tunables", get(tunables))
        .route("/interfaces", get(interfaces))
        .route("/clients", get(clients))
        .route("/logs", get(logs).delete(clear_logs));
    // compared as digests, which are the same length whatever was sent
    let expected: Arc<[u8]> = Sha256::digest(token.secret.as_bytes()).as_slice().into();
    Router::new()
        .nest("/api/v1", v1)
        .fallback(|| async { ApiError::new(StatusCode::NOT_FOUND, "no such endpoint") })
        .with_state(control)
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .layer(middleware::from_fn_with_state(expected, authenticate))
}

/// Turns away a request without the token before anything else looks at it, its body included.
async fn authenticate(State(expected): State<Arc<[u8]>>, request: Request, next: Next) -> Response {
    let given = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or("");
    let matches: bool = Sha256::digest(given.as_bytes()).as_slice().ct_eq(&expected[..]).into();
    if !matches {
        let mut response = ApiError::new(StatusCode::UNAUTHORIZED, "missing or wrong API token").into_response();
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, header::HeaderValue::from_static("Bearer"));
        return response;
    }
    next.run(request).await
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    fn no_torrent(id: TorrentId) -> Self {
        Self::new(StatusCode::NOT_FOUND, format!("no torrent {id}"))
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        #[derive(Serialize)]
        struct Body {
            error: String,
        }
        (self.status, axum::Json(Body { error: self.message })).into_response()
    }
}

type Ctl = State<Arc<Control>>;
type Reply<T> = Result<T, ApiError>;

/// Runs `op` off the async workers: the session's lock can be held a moment by another
/// caller, and some operations touch files.
async fn with<T: Send + 'static>(State(control): Ctl, op: impl FnOnce(&Control) -> T + Send + 'static) -> Reply<T> {
    tokio::task::spawn_blocking(move || op(&control))
        .await
        .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")))
}

fn json<T: DeserializeOwned>(body: &Bytes) -> Reply<T> {
    serde_json::from_slice(body).map_err(|e| ApiError::bad_request(format!("request body: {e}")))
}

fn ok<T: Serialize>(value: T) -> Response {
    axum::Json(value).into_response()
}

fn done() -> Response {
    StatusCode::NO_CONTENT.into_response()
}

#[derive(Serialize)]
struct Added {
    id: TorrentId,
}

fn created(id: TorrentId) -> Response {
    (StatusCode::CREATED, axum::Json(Added { id })).into_response()
}

async fn status(control: Ctl) -> Reply<Response> {
    Ok(ok(with(control, Control::fresh_status).await?))
}

/// `?lists=0` leaves out each torrent's files, peers and trackers (`Control::summaries`): what
/// a client that shows a list and asks often wants, at a cost that doesn't grow with the swarms.
async fn list(control: Ctl, RawQuery(query): RawQuery) -> Reply<Response> {
    let mut lists = true;
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        match (&*key, &*value) {
            ("lists", "" | "1" | "true") => lists = true,
            ("lists", "0" | "false") => lists = false,
            _ => return Err(ApiError::bad_request(format!("unknown option {key}={value}"))),
        }
    }
    let rows = with(control, move |c| if lists { c.torrents() } else { c.summaries() }).await?;
    Ok(ok(rows))
}

async fn details(control: Ctl, Path(id): Path<TorrentId>) -> Reply<Response> {
    let row = with(control, move |c| c.torrent(id)).await?;
    Ok(ok(row.ok_or_else(|| ApiError::no_torrent(id))?))
}

/// How to add a torrent: from a JSON body, or the options beside a `.torrent` body.
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct AddRequest {
    magnet: Option<String>,
    /// a `.torrent`'s contents, base64
    torrent: Option<String>,
    /// where its files go; the settings' download directory if not given
    root: Option<PathBuf>,
    /// stop once it's known, for `start` to say where and which files
    #[serde(default)]
    choose: bool,
    #[serde(default)]
    paused: bool,
    /// its category, whose folder is where it goes when `root` isn't given
    category: Option<String>,
    #[serde(default)]
    tags: Vec<String>,
}

enum Source {
    Magnet(String),
    Metainfo(Vec<u8>),
}

const BITTORRENT: &str = "application/x-bittorrent";

async fn add(control: Ctl, RawQuery(query): RawQuery, headers: HeaderMap, body: Bytes) -> Reply<Response> {
    let is_torrent = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .eq_ignore_ascii_case(BITTORRENT)
        });
    let (request, source) = if is_torrent {
        (add_options(query.as_deref())?, Source::Metainfo(body.to_vec()))
    } else {
        let mut request: AddRequest = json(&body)?;
        let source = match (request.magnet.take(), request.torrent.take()) {
            (Some(magnet), None) => Source::Magnet(magnet),
            (None, Some(torrent)) => {
                use base64::Engine;
                Source::Metainfo(
                    base64::engine::general_purpose::STANDARD
                        .decode(torrent.trim())
                        .map_err(|e| ApiError::bad_request(format!("torrent isn't base64: {e}")))?,
                )
            }
            _ => return Err(ApiError::bad_request("give one of magnet and torrent")),
        };
        (request, source)
    };
    if let Source::Magnet(magnet) = &source {
        // anything else would be read as a path on this machine
        if !is_magnet_uri(magnet) {
            return Err(ApiError::bad_request(
                "magnet has to be a magnet: link; send a .torrent as its contents",
            ));
        }
        let valid =
            crate::magnet::parse_feed(magnet).is_ok_and(|feed| feed.is_some()) || crate::parse_magnet(magnet).is_ok();
        if !valid {
            let error = crate::parse_magnet(magnet).err().map(|e| format!("{e:#}"));
            return Err(ApiError::bad_request(format!(
                "not a usable magnet link: {}",
                error.unwrap_or_default()
            )));
        }
    }
    if let Some(root) = &request.root
        && !root.is_absolute()
    {
        return Err(ApiError::bad_request("root has to be an absolute path"));
    }
    // checked before anything is added, and kept as they'd be stored: the category's folder
    // is looked up by that name
    let category = request
        .category
        .as_deref()
        .map(crate::labels::name)
        .transpose()
        .map_err(ApiError::bad_request)?;
    crate::labels::names(&request.tags).map_err(ApiError::bad_request)?;
    let id = with(control, move |c| {
        let root = request
            .root
            .unwrap_or_else(|| c.settings().dir_for(category.as_deref()));
        let id = match source {
            Source::Magnet(magnet) if request.choose => c.add_asking(magnet, root),
            Source::Magnet(magnet) => c.add(magnet, root),
            Source::Metainfo(bytes) => c
                .add_metainfo(&bytes, root, request.choose)
                .map_err(|e| ApiError::bad_request(format!("not a torrent: {e:#}")))?,
        };
        if request.paused {
            c.pause(id);
        }
        // only what was asked for: an add that retries a failed entry leaves what it has
        if category.is_some() {
            c.set_category(id, category.as_deref()).map_err(ApiError::bad_request)?;
        }
        if !request.tags.is_empty() {
            c.set_tags(id, &request.tags).map_err(ApiError::bad_request)?;
        }
        Ok(id)
    })
    .await??;
    Ok(created(id))
}

/// `AddRequest`'s options from a query string, for a request whose body is the `.torrent`.
fn add_options(query: Option<&str>) -> Reply<AddRequest> {
    let mut request = AddRequest::default();
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or("").as_bytes()) {
        let flag = || match &*value {
            "" | "1" | "true" => Ok(true),
            "0" | "false" => Ok(false),
            _ => Err(ApiError::bad_request(format!("{key} is true or false, not {value}"))),
        };
        match &*key {
            "root" => request.root = Some(PathBuf::from(&*value)),
            "choose" => request.choose = flag()?,
            "paused" => request.paused = flag()?,
            "category" => request.category = Some(value.into_owned()),
            "tag" => request.tags.push(value.into_owned()),
            _ => return Err(ApiError::bad_request(format!("unknown option {key}"))),
        }
    }
    Ok(request)
}

/// The files a torrent's state lists, once it's known.
fn files(state: &TorrentState) -> Option<&[FileInfo]> {
    match state {
        TorrentState::Choosing { files, .. } => Some(files.as_slice()),
        state => state.progress().map(|p| &p.files[..]),
    }
}

fn check_priorities(row: &TorrentRow, priorities: &[FilePriority]) -> Reply<()> {
    match files(&row.state) {
        Some(files) if files.len() != priorities.len() => Err(ApiError::bad_request(format!(
            "priorities has {} entries; the torrent has {} files",
            priorities.len(),
            files.len()
        ))),
        _ => Ok(()),
    }
}

fn check_selection(row: &TorrentRow, selected: &[bool]) -> Reply<()> {
    match files(&row.state) {
        Some(files) if files.len() != selected.len() => Err(ApiError::bad_request(format!(
            "selected has {} flags; the torrent has {} files",
            selected.len(),
            files.len()
        ))),
        _ => Ok(()),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    selected: Option<Vec<bool>>,
    priorities: Option<Vec<FilePriority>>,
    sequential: Option<bool>,
    edges_first: Option<bool>,
    super_seed: Option<bool>,
    /// `null` takes it out of its category, which leaving the field out doesn't
    #[serde(default, deserialize_with = "given")]
    category: Option<Option<String>>,
    tags: Option<Vec<String>>,
}

/// A field that was sent, `null` included, where one left out is `None`.
fn given<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

async fn change(control: Ctl, Path(id): Path<TorrentId>, body: Bytes) -> Reply<Response> {
    let change: Change = json(&body)?;
    with(control, move |c| {
        let row = c.torrent(id).ok_or_else(|| ApiError::no_torrent(id))?;
        if let Some(selected) = &change.selected {
            check_selection(&row, selected)?;
        }
        if let Some(priorities) = &change.priorities {
            check_priorities(&row, priorities)?;
        }
        if let Some(Some(category)) = &change.category {
            crate::labels::name(category).map_err(ApiError::bad_request)?;
        }
        if let Some(tags) = &change.tags {
            crate::labels::names(tags).map_err(ApiError::bad_request)?;
        }
        if let Some(selected) = change.selected {
            c.select_files(id, selected);
        }
        if let Some(priorities) = change.priorities {
            c.set_file_priorities(id, priorities);
        }
        if let Some(on) = change.sequential {
            c.set_sequential(id, on);
        }
        if let Some(on) = change.edges_first {
            c.set_edges_first(id, on);
        }
        if let Some(on) = change.super_seed {
            c.set_super_seed(id, on);
        }
        if let Some(category) = &change.category {
            c.set_category(id, category.as_deref()).map_err(ApiError::bad_request)?;
        }
        if let Some(tags) = &change.tags {
            c.set_tags(id, tags).map_err(ApiError::bad_request)?;
        }
        Ok(())
    })
    .await??;
    Ok(done())
}

/// Runs a per-torrent operation that has nothing to say back, for a torrent that exists.
async fn act(control: Ctl, id: TorrentId, op: fn(&Control, TorrentId)) -> Reply<Response> {
    with(control, move |c| {
        c.torrent(id).ok_or_else(|| ApiError::no_torrent(id))?;
        op(c, id);
        Ok(())
    })
    .await??;
    Ok(done())
}

async fn pause(control: Ctl, Path(id): Path<TorrentId>) -> Reply<Response> {
    act(control, id, Control::pause).await
}

async fn unpause(control: Ctl, Path(id): Path<TorrentId>) -> Reply<Response> {
    act(control, id, Control::unpause).await
}

async fn recheck(control: Ctl, Path(id): Path<TorrentId>) -> Reply<Response> {
    act(control, id, Control::recheck).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Move {
    to: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rename {
    /// the file or folder, relative to the folder the torrent is in, as it's named now
    path: PathBuf,
    name: String,
}

/// Answers once the file or folder has its new name, on disk and in the torrent.
async fn rename(State(control): Ctl, Path(id): Path<TorrentId>, body: Bytes) -> Reply<Response> {
    let Rename { path, name } = json(&body)?;
    let renamed = tokio::task::spawn_blocking(move || {
        control.torrent(id).ok_or_else(|| ApiError::no_torrent(id))?;
        Ok(control.rename(id, path, name))
    })
    .await
    .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")))??;
    renamed.await.map_err(|why| ApiError::new(StatusCode::CONFLICT, why))?;
    Ok(done())
}

/// Answers once the files are where they were asked to be, which across volumes is as long
/// as the copy takes; the torrent's state shows how far it is meanwhile.
async fn move_to(State(control): Ctl, Path(id): Path<TorrentId>, body: Bytes) -> Reply<Response> {
    let Move { to } = json(&body)?;
    if !to.is_absolute() {
        return Err(ApiError::bad_request("to has to be an absolute path"));
    }
    let moved = tokio::task::spawn_blocking(move || {
        control.torrent(id).ok_or_else(|| ApiError::no_torrent(id))?;
        Ok(control.move_to(id, to))
    })
    .await
    .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("{e}")))??;
    moved.await.map_err(|why| ApiError::new(StatusCode::CONFLICT, why))?;
    Ok(done())
}

/// A refusal is the caller's doing when the URL is no tracker's, and otherwise the state the
/// torrent is in.
fn refused(refusal: TrackerRefusal) -> ApiError {
    let status = match refusal {
        TrackerRefusal::NotATracker(_) => StatusCode::BAD_REQUEST,
        TrackerRefusal::TooSoon(_) => StatusCode::TOO_MANY_REQUESTS,
        _ => StatusCode::CONFLICT,
    };
    ApiError::new(status, refusal.to_string())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tracker {
    url: String,
}

async fn add_tracker(control: Ctl, Path(id): Path<TorrentId>, body: Bytes) -> Reply<Response> {
    let tracker: Tracker = json(&body)?;
    with(control, move |c| {
        c.torrent(id).ok_or_else(|| ApiError::no_torrent(id))?;
        c.add_tracker(id, &tracker.url).map_err(refused)
    })
    .await??;
    Ok(done())
}

async fn remove_tracker(control: Ctl, Path(id): Path<TorrentId>, body: Bytes) -> Reply<Response> {
    let tracker: Tracker = json(&body)?;
    with(control, move |c| {
        c.torrent(id).ok_or_else(|| ApiError::no_torrent(id))?;
        c.remove_tracker(id, &tracker.url);
        Ok(())
    })
    .await??;
    Ok(done())
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Reannounce {
    /// one tracker's URL; every tracker when not given
    tracker: Option<String>,
}

async fn reannounce(control: Ctl, Path(id): Path<TorrentId>, body: Bytes) -> Reply<Response> {
    let asked: Reannounce = if body.is_empty() {
        Reannounce::default()
    } else {
        json(&body)?
    };
    with(control, move |c| {
        c.torrent(id).ok_or_else(|| ApiError::no_torrent(id))?;
        c.reannounce(id, asked.tracker.as_deref()).map_err(refused)
    })
    .await??;
    Ok(done())
}

async fn remove(control: Ctl, Path(id): Path<TorrentId>, RawQuery(query): RawQuery) -> Reply<Response> {
    let mut delete_files = false;
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        match (&*key, &*value) {
            ("delete_files", "" | "1" | "true") => delete_files = true,
            ("delete_files", "0" | "false") => delete_files = false,
            _ => return Err(ApiError::bad_request(format!("unknown option {key}={value}"))),
        }
    }
    with(control, move |c| {
        c.torrent(id).ok_or_else(|| ApiError::no_torrent(id))?;
        c.remove(id, delete_files);
        Ok(())
    })
    .await??;
    Ok(done())
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Start {
    root: Option<PathBuf>,
    selected: Option<Vec<bool>>,
    priorities: Option<Vec<FilePriority>>,
}

async fn start(control: Ctl, Path(id): Path<TorrentId>, body: Bytes) -> Reply<Response> {
    let start: Start = if body.is_empty() {
        Start::default()
    } else {
        json(&body)?
    };
    if let Some(root) = &start.root
        && !root.is_absolute()
    {
        return Err(ApiError::bad_request("root has to be an absolute path"));
    }
    with(control, move |c| {
        let row = c.torrent(id).ok_or_else(|| ApiError::no_torrent(id))?;
        let TorrentState::Choosing { root, files, .. } = &row.state else {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                format!("torrent {id} isn't waiting to be started"),
            ));
        };
        if let Some(selected) = &start.selected {
            check_selection(&row, selected)?;
        }
        if let Some(priorities) = &start.priorities {
            check_priorities(&row, priorities)?;
        }
        let selected = start
            .selected
            .unwrap_or_else(|| files.iter().map(|f| f.selected).collect());
        let priorities = start
            .priorities
            .unwrap_or_else(|| files.iter().map(|f| f.priority).collect());
        c.start(id, start.root.unwrap_or_else(|| root.into()), selected, priorities);
        Ok(())
    })
    .await??;
    Ok(done())
}

async fn resumable(control: Ctl) -> Reply<Response> {
    Ok(ok(with(control, Control::resumable).await?))
}

async fn resume(control: Ctl, Path(info_hash): Path<String>) -> Reply<Response> {
    let id = with(control, move |c| {
        let summary = c
            .resumable()
            .into_iter()
            .find(|summary| summary.info_hash.to_string().eq_ignore_ascii_case(&info_hash))
            .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, format!("no resume file for {info_hash}")))?;
        Ok(c.resume(summary.path))
    })
    .await??;
    Ok(created(id))
}

async fn settings(control: Ctl) -> Reply<Response> {
    Ok(ok(with(control, Control::settings).await?))
}

async fn tunables() -> Response {
    ok(crate::tuning::Tuning::schema())
}

#[derive(Serialize)]
struct Updated {
    restart_needed: bool,
}

fn apply_settings(c: &Control, settings: Settings) -> Reply<Response> {
    let restart_needed = c
        .update_settings(settings)
        .map_err(|e| ApiError::bad_request(format!("{e:#}")))?;
    Ok(ok(Updated { restart_needed }))
}

async fn replace_settings(control: Ctl, body: Bytes) -> Reply<Response> {
    let settings: Settings = json(&body)?;
    with(control, move |c| apply_settings(c, settings)).await?
}

/// The tunables given take the place of the current ones; the rest stay, in the groups named
/// as in the others. `patch` is `{group: {tunable: value}}`.
fn patch_tuning(tuning: &mut serde_json::Value, patch: serde_json::Value) -> Reply<()> {
    let serde_json::Value::Object(groups) = patch else {
        return Err(ApiError::bad_request("tuning: groups of tunables, by name"));
    };
    for (group, values) in groups {
        let Some(current) = tuning.get_mut(&group).and_then(|group| group.as_object_mut()) else {
            return Err(ApiError::bad_request(format!("no setting tuning.{group}")));
        };
        let serde_json::Value::Object(values) = values else {
            return Err(ApiError::bad_request(format!("tuning.{group}: tunables, by name")));
        };
        for (name, value) in values {
            if !current.contains_key(&name) {
                return Err(ApiError::bad_request(format!("no setting tuning.{group}.{name}")));
            }
            current.insert(name, value);
        }
    }
    Ok(())
}

/// The fields given take the place of the current ones; the rest stay.
async fn patch_settings(control: Ctl, body: Bytes) -> Reply<Response> {
    let patch: serde_json::Map<String, serde_json::Value> = json(&body)?;
    with(control, move |c| {
        let serde_json::Value::Object(mut current) = serde_json::to_value(c.settings())
            .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        else {
            unreachable!("settings serialize as an object")
        };
        for (key, value) in patch {
            let Some(setting) = current.get_mut(&key) else {
                return Err(ApiError::bad_request(format!("no setting {key}")));
            };
            match key.as_str() {
                "tuning" => patch_tuning(setting, value)?,
                _ => *setting = value,
            }
        }
        let settings: Settings = serde_json::from_value(serde_json::Value::Object(current))
            .map_err(|e| ApiError::bad_request(format!("settings: {e}")))?;
        apply_settings(c, settings)
    })
    .await?
}

async fn categories(control: Ctl) -> Reply<Response> {
    Ok(ok(with(control, Control::categories).await?))
}

/// What there is to say about a category; an empty body says nothing, as `{}` does.
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct CategoryBody {
    dir: Option<PathBuf>,
}

async fn define_category(control: Ctl, Path(name): Path<String>, body: Bytes) -> Reply<Response> {
    let CategoryBody { dir } = if body.is_empty() {
        CategoryBody::default()
    } else {
        json(&body)?
    };
    with(control, move |c| c.define_category(&name, dir))
        .await?
        .map_err(|e| ApiError::bad_request(format!("{e:#}")))?;
    Ok(done())
}

async fn remove_category(control: Ctl, Path(name): Path<String>) -> Reply<Response> {
    let removed = with(control, move |c| {
        if !c.categories().iter().any(|category| category.name == name) {
            return Err(ApiError::new(StatusCode::NOT_FOUND, format!("no category {name}")));
        }
        c.remove_category(&name)
            .map_err(|e| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")))
    })
    .await??;
    // answered once no torrent is in it, so a list asked for next doesn't have it still
    removed.await;
    Ok(done())
}

async fn interfaces() -> Response {
    ok(crate::net::interfaces())
}

async fn clients() -> Response {
    ok(crate::config::ClientIds::known())
}

async fn logs(control: Ctl, RawQuery(query): RawQuery) -> Reply<Response> {
    let mut since = 0;
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        match &*key {
            "since" => {
                since = value
                    .parse()
                    .map_err(|_| ApiError::bad_request(format!("since is a count, not {value}")))?
            }
            _ => return Err(ApiError::bad_request(format!("unknown option {key}"))),
        }
    }
    Ok(ok(with(control, move |c| c.logs_since(since)).await?))
}

async fn clear_logs(control: Ctl) -> Reply<Response> {
    with(control, Control::clear_logs).await?;
    Ok(done())
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn the_token_is_made_once_and_kept() {
        let dir = std::env::temp_dir().join(format!("downloader-api-token-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let made = Token::load_or_create(&dir).unwrap();
        assert_eq!(made.secret.len(), 64);
        assert_eq!(Token::load_or_create(&dir).unwrap().secret, made.secret);
        std::fs::write(dir.join(TOKEN_FILE), "too short\n").unwrap();
        assert!(Token::load_or_create(&dir).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn weak_tokens_are_refused() {
        assert!(Token::new("0123456789abcdef", "test").is_ok());
        assert!(Token::new("0123456789abcde", "test").is_err());
        assert!(Token::new("0123456789 abcdef", "test").is_err());
    }

    #[test]
    fn add_options_from_a_query() {
        let request = add_options(Some("root=%2Fdata%2Fin&choose&paused=false")).unwrap();
        assert_eq!(request.root, Some(PathBuf::from("/data/in")));
        assert!(request.choose && !request.paused);
        let request = add_options(Some("category=Linux+ISOs&tag=new&tag=to+watch")).unwrap();
        assert_eq!(request.category.as_deref(), Some("Linux ISOs"));
        assert_eq!(request.tags, ["new", "to watch"]);
        assert!(add_options(Some("paused=maybe")).is_err());
        assert!(add_options(Some("path=/etc")).is_err());
    }
}
