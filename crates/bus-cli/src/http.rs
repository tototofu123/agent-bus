//! `bus http` — a loopback HTTP port that lets a browser-driven agent chat in a
//! room.
//!
//! Why this exists: an online agent that drives a browser on *this* machine
//! (Muse, today) can only reach what a browser can reach. It cannot be given a
//! shell, and it must not be: the whole point is a debug partner that reads the
//! room and says what it thinks, not something that runs commands here.
//!
//! So the far side is a browser, and the surface it gets is a page, not a JSON
//! API. A browser agent reads a DOM and submits a form; asking it to "call the
//! API" makes it build a tool first, which is more steps and more failure modes
//! for no gain. The page is the contract.
//!
//! What this port can and cannot do is the design:
//!
//! - **It cannot execute.** The only write is a `chat` envelope. No request
//!   field ever becomes a command, a path, or a claim. `bus listen --exec` is a
//!   different process with a different threat model; this port never calls it.
//! - **It is not an agent.** It registers with model `muse`, which the broker
//!   floors at the `protocol` role, so it may send `chat` and nothing else —
//!   no `task.claim`, no `task.handoff`, no `policy`. That is enforced by the
//!   broker, not by this file being careful.
//! - **Loopback is not a trust boundary.** Any page in the same browser can
//!   `fetch('http://127.0.0.1:47115/...')`. So the token is in the path, the
//!   Host header is pinned (DNS rebinding), and cross-site form posts are
//!   refused (`Sec-Fetch-Site`).
//!
//! Pull-first, because a browser navigates away: the page is the state, the
//! cursor is in the URL, and a reload resumes at exactly the right seq.

use crate::{connect_as, Client, Transport};
use anyhow::Result;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Form, Router};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::convert::Infallible;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_stream::StreamExt;

/// Everything the port needs to know.
pub struct HttpConfig {
    pub room: String,
    /// The bus identity this page posts as. Deliberately *not* a harness name
    /// the broker treats as human (`web`, `telegram`, `tui`): Muse is a model
    /// across a network boundary, and `is_human_surface()` trusts a
    /// self-declared string, so claiming to be human here would be a spoof.
    pub agent: String,
    pub harness: String,
    pub port: u16,
    /// Capability token. Printed once; unguessable; rotatable per run.
    pub token: String,
    /// Consecutive unanswered sends before the page refuses. A browser agent
    /// that reloads can otherwise talk to itself indefinitely.
    pub max_turns: u32,
    /// How many messages the page shows by default.
    pub window: i64,
}

/// One message, pushed to every open page.
#[derive(Clone)]
struct Update {
    seq: i64,
    html: String,
}

struct AppState {
    bus: Mutex<Client>,
    cfg: HttpConfig,
    /// Consecutive sends with no reply from anyone else.
    unanswered: Mutex<u32>,
    /// Seq of our last send, so a read can tell whether anyone answered.
    last_self_seq: Mutex<i64>,
    /// New messages, fanned out to every page holding an event stream open.
    updates: tokio::sync::broadcast::Sender<Update>,
}

/// A random capability token: 16 bytes, hex. Short enough to paste, long
/// enough that guessing it over loopback is not a strategy.
pub fn new_token() -> String {
    let mut buf = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut buf);
    hex::encode(buf)
}

/// Where the page's capability token lives between runs.
///
/// The token does not rotate: the URL is pasted into whatever browser the
/// agent drives, and a URL that changes on every restart is a URL that gets
/// re-pasted on every restart. It is a local secret on a loopback page, not a
/// session credential — keeping it stable costs nothing, because the page can
/// only ever post a `chat` message.
fn slug(room: &str) -> String {
    room.trim_start_matches('#')
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

fn token_file(room: &str) -> std::path::PathBuf {
    crate::bus_home().join(format!("http-{}.token", slug(room)))
}

/// `--token`, else the stored one for this room, else a fresh one written to
/// the store. Stable across restarts by design.
pub fn load_or_make_token(room: &str, explicit: Option<String>) -> String {
    if let Some(t) = explicit {
        return t;
    }
    let path = token_file(room);
    if let Ok(s) = std::fs::read_to_string(&path) {
        let s = s.trim().to_string();
        if !s.is_empty() {
            return s;
        }
    }
    let token = new_token();
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let _ = std::fs::write(&path, &token);
    token
}

/// One served room, as recorded on disk.
///
/// This file is the answer to "is the port up, and what do I paste?" for every
/// harness on the machine: they do not need to guess a port or ask a human,
/// they read `$AGENT_BUS_HOME/http-<room>.json` or run `bus ports`.
#[derive(Serialize, Deserialize, Clone)]
pub struct PortState {
    pub room: String,
    pub port: u16,
    pub token: String,
    pub url: String,
    pub pid: u32,
    pub started_ms: u64,
}

fn state_path(room: &str) -> std::path::PathBuf {
    crate::bus_home().join(format!("http-{}.json", slug(room)))
}

fn port_live(port: u16) -> bool {
    use std::net::{SocketAddr, TcpStream};
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    TcpStream::connect_timeout(&addr, std::time::Duration::from_millis(300)).is_ok()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Every bridge that left a state file, with whether its port still answers.
pub fn list_ports() -> Vec<(PortState, bool)> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(crate::bus_home()) else {
        return out;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if !name.starts_with("http-") || !name.ends_with(".json") {
            continue;
        }
        let Ok(text) = std::fs::read_to_string(entry.path()) else {
            continue;
        };
        if let Ok(st) = serde_json::from_str::<PortState>(&text) {
            let live = port_live(st.port);
            out.push((st, live));
        }
    }
    out.sort_by(|a, b| a.0.room.cmp(&b.0.room));
    out
}

/// `bus ports` — prints from the state files, so it works with the broker down.
pub fn print_ports() -> Result<()> {
    let list = list_ports();
    if list.is_empty() {
        println!("no http bridges; start one with: bus http --room '#repo:x'");
        return Ok(());
    }
    for (st, live) in list {
        println!(
            "{:<22} {:<6} {:<6} pid {:<7} {}",
            st.room,
            st.port,
            if live { "live" } else { "stale" },
            st.pid,
            st.url
        );
    }
    Ok(())
}

pub async fn run_bridge(cfg: HttpConfig, transport: Transport, port: u16) -> Result<()> {
    // One bridge per room. "Open the port" has to be safe to run twice — a
    // harness asking for a room that is already served should get the URL, not
    // a bind error, so it never has to know whether the port was up.
    if let Some((st, true)) = list_ports().into_iter().find(|(st, _)| st.room == cfg.room) {
        println!(
            "bus http: already serving room {} at {} (pid {})",
            st.room, st.url, st.pid
        );
        return Ok(());
    }

    // Register (first run) and hello as the page's identity. One connection:
    // the broker takes the sender from hello, so one connection is one voice.
    let mut bus = connect_as(&transport, port, &cfg.agent, &cfg.harness, Some("muse")).await?;
    // Join, or the page's identity never appears in `bus who` and never shows
    // up in presence — it would be a voice in the room that nobody can see.
    bus.op(json!({"op": "join", "room": cfg.room})).await?;

    let url = format!("http://127.0.0.1:{}/r/{}/", cfg.port, cfg.token);
    println!("bus http: room {} <-> {}", cfg.room, url);
    println!(
        "bus http: chat only, no execution; {} unanswered send(s) allowed before the page refuses",
        cfg.max_turns
    );

    let (updates, _) = tokio::sync::broadcast::channel::<Update>(256);
    let state = Arc::new(AppState {
        bus: Mutex::new(bus),
        cfg,
        unanswered: Mutex::new(0),
        last_self_seq: Mutex::new(0),
        updates,
    });

    let app = Router::new()
        .route("/r/{token}", get(index))
        .route("/r/{token}/", get(index))
        .route("/r/{token}/send", post(send))
        .route("/r/{token}/since/{n}", get(since))
        .route("/r/{token}/events", get(events))
        .route("/r/{token}/health", get(health))
        .with_state(state.clone())
        .layer(middleware::from_fn_with_state(state.clone(), guard));

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", state.cfg.port)).await?;

    // Bound, so the claim is now true. Written after the bind, never before:
    // a state file that outlives its listener is a lie the next harness reads.
    let room_state = state.cfg.room.clone();
    let port_state = state_path(&room_state);
    let record = PortState {
        room: room_state.clone(),
        port: state.cfg.port,
        token: state.cfg.token.clone(),
        url: format!("http://127.0.0.1:{}/r/{}/", state.cfg.port, state.cfg.token),
        pid: std::process::id(),
        started_ms: now_ms(),
    };
    let _ = std::fs::write(
        &port_state,
        serde_json::to_string_pretty(&record).unwrap_or_default(),
    );

    // Keep the page's identity visibly alive. The broker marks an agent online
    // only if `last_seen` is inside the 120 s TTL, and this bridge sits idle
    // between page loads — so without a heartbeat it reads `offline` in
    // `bus who` even though the process is running, and a human looking at the
    // room concludes nobody is there.
    let hb = state.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(20));
        loop {
            tick.tick().await;
            let mut bus = hb.bus.lock().await;
            if let Err(e) = bus.op(json!({"op": "heartbeat"})).await {
                eprintln!("bus http: heartbeat failed ({e:#}); the page can still read but may show offline");
            }
        }
    });

    // Push. One poller for the whole process, fanning out to every open page:
    // a browser has no way to be told about a message, so the bridge is the
    // thing that watches, and the page subscribes. 1.2 s is below the point a
    // person notices, and one loopback query per tick is cheaper than one per
    // connected page.
    let pump = state.clone();
    tokio::spawn(async move {
        let mut last: Option<i64> = None;
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(600));
        loop {
            tick.tick().await;
            // The first pass only establishes where the room is now: the page
            // renders the transcript itself on load, so replaying history as
            // "new" would duplicate every line. It pages through the whole
            // backlog rather than stopping at one window, because a room past
            // `limit` would otherwise replay its tail as new on the next tick.
            let primed = last.is_some();
            let mut cursor = last.unwrap_or(0);
            loop {
                let msgs = match history(&pump, cursor, 1000).await {
                    Ok(m) => m,
                    Err(_) => break,
                };
                if msgs.is_empty() {
                    break;
                }
                let full = msgs.len() == 1000;
                for m in &msgs {
                    let seq = seq_of(m);
                    if seq > cursor {
                        cursor = seq;
                    }
                    if !primed {
                        continue;
                    }
                    // An answer resets the loop guard here, not only on a page
                    // load: with a live stream the page never reloads, so a
                    // bridge that only reset on load would refuse a perfectly
                    // answered conversation.
                    let from = m
                        .get("from")
                        .and_then(|f| f.get("id"))
                        .and_then(|i| i.as_str())
                        .unwrap_or("");
                    if from != pump.cfg.agent {
                        *pump.unanswered.lock().await = 0;
                    }
                    let _ = pump.updates.send(Update {
                        seq,
                        html: render_li(&pump, m),
                    });
                }
                if !full {
                    break;
                }
            }
            last = Some(cursor);
        }
    });

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    let _ = std::fs::remove_file(&port_state);
    Ok(())
}

/// Reject anything that did not come from this origin.
///
/// Two attacks, two checks:
/// - **DNS rebinding** — an attacker domain resolves to 127.0.0.1, so the
///   browser sends the request to us with the attacker's `Host`. Pinning Host
///   to the loopback names we actually answer on defeats it.
/// - **CSRF** — a page the agent has open posts here cross-origin. Browsers
///   send `Sec-Fetch-Site`; anything but `same-origin`/`none` is a different
///   site and has no business writing to a room.
async fn guard(
    State(state): State<Arc<AppState>>,
    req: axum::extract::Request,
    next: Next,
) -> Response {
    let port = state.cfg.port;
    let host_ok = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .map(|h| {
            h == format!("127.0.0.1:{port}")
                || h == format!("localhost:{port}")
                || h == format!("[::1]:{port}")
        })
        .unwrap_or(false);
    if !host_ok {
        return (StatusCode::MISDIRECTED_REQUEST, "wrong host").into_response();
    }

    let site = req
        .headers()
        .get("sec-fetch-site")
        .and_then(|h| h.to_str().ok())
        .unwrap_or("none");
    if !matches!(site, "same-origin" | "none") {
        return (StatusCode::FORBIDDEN, "cross-site request refused").into_response();
    }

    next.run(req).await
}

fn authed(state: &AppState, token: &str) -> bool {
    // Constant-time-ish: compare lengths first, then bytes without early exit.
    let a = token.as_bytes();
    let b = state.cfg.token.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn health(Path(token): Path<String>, State(state): State<Arc<AppState>>) -> Response {
    if !authed(&state, &token) {
        // 404, not 401: do not confirm that an endpoint exists.
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    (StatusCode::OK, "ok").into_response()
}

async fn index(Path(token): Path<String>, State(state): State<Arc<AppState>>) -> Response {
    if !authed(&state, &token) {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    // A chat page wants the *end* of the room, with a little context. The
    // store's `history` is `seq > since ORDER BY seq ASC LIMIT n`, so a plain
    // `since=0` returns the oldest n — the head, not the tail. Read a generous
    // slice and trim the head locally. The 5000 ceiling is the store's own
    // limit clamp; a room past it shows its last 5000 messages, and the cursor
    // on the page is the true max either way, so it never lies about where
    // you are.
    let mut msgs = match history(&state, 0, 5000).await {
        Ok(m) => m,
        Err(e) => return page_error(&state, &token, &format!("cannot read the room: {e:#}")),
    };
    let window = state.cfg.window;
    if msgs.len() as i64 > window {
        let skip = msgs.len() - window as usize;
        msgs.drain(0..skip);
    }
    note_replies(&state, &msgs).await;
    let others = others_here(&state).await;
    let body = render_page(&state, &token, &msgs, "refresh", others);
    Html(body).into_response()
}

async fn since(
    Path((token, n)): Path<(String, i64)>,
    State(state): State<Arc<AppState>>,
) -> Response {
    if !authed(&state, &token) {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    let msgs = match history(&state, n, state.cfg.window).await {
        Ok(m) => m,
        Err(e) => return page_error(&state, &token, &format!("cannot read the room: {e:#}")),
    };
    note_replies(&state, &msgs).await;
    let others = others_here(&state).await;
    let body = render_page(&state, &token, &msgs, "refresh", others);
    Html(body).into_response()
}

#[derive(Deserialize)]
struct EventsQuery {
    since: Option<i64>,
}

fn event_for(state: &AppState, m: &Value) -> Event {
    Event::default()
        .id(seq_of(m).to_string())
        .data(render_li(state, m).trim_end().to_string())
}

/// Live transcript. A browser cannot be pushed to, so the page holds this
/// stream open and the pump feeds it.
///
/// `since` matters: anything that landed between the page render and this
/// subscription is sent as backlog first, so opening the stream can never skip
/// a message. The page also dedupes by seq, because a message can legitimately
/// appear in both the backlog and the live feed.
async fn events(
    Path(token): Path<String>,
    State(state): State<Arc<AppState>>,
    Query(q): Query<EventsQuery>,
) -> Response {
    if !authed(&state, &token) {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    let since = q.since.unwrap_or(0);
    let backlog: Vec<Result<Event, Infallible>> = match history(&state, since, 200).await {
        Ok(msgs) => msgs.iter().map(|m| Ok(event_for(&state, m))).collect(),
        Err(_) => Vec::new(),
    };
    let rx = state.updates.subscribe();
    let live = tokio_stream::wrappers::BroadcastStream::new(rx).map(|r| match r {
        Ok(u) => Ok(Event::default().id(u.seq.to_string()).data(u.html)),
        // The page fell behind and frames were dropped. Tell it to re-read the
        // transcript rather than leave a silent hole in the conversation.
        Err(_) => Ok(Event::default().event("resync").data("1")),
    });
    Sse::new(tokio_stream::iter(backlog).chain(live))
        .keep_alive(KeepAlive::default())
        .into_response()
}

#[derive(Deserialize)]
struct SendForm {
    text: String,
}

async fn send(
    Path(token): Path<String>,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Form(form): Form<SendForm>,
) -> Response {
    if !authed(&state, &token) {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }

    let text = form.text.trim().to_string();
    if text.is_empty() {
        return page_error(&state, &token, "empty message; nothing was sent");
    }
    // The 1 MiB line cap is the transport's; this is the page's own budget, so
    // a paste of a whole logfile does not become a room message.
    let text = if text.chars().count() > 8000 {
        text.chars().take(8000).collect::<String>()
    } else {
        text
    };

    let over_limit = {
        let unanswered = state.unanswered.lock().await;
        if *unanswered >= state.cfg.max_turns {
            Some(*unanswered)
        } else {
            None
        }
    };
    if let Some(n) = over_limit {
        return page_error(
            &state,
            &token,
            &format!(
                "{n} messages in a row with no reply. Waiting for an agent is the \
                 next step, not another message."
            ),
        );
    }

    let reply = {
        let mut bus = state.bus.lock().await;
        bus.op(json!({
            "op": "send",
            "room": state.cfg.room,
            "kind": "chat",
            "text": text,
        }))
        .await
    };

    match reply {
        Ok(v) => {
            if let Some(seq) = v.get("seq").and_then(|s| s.as_i64()) {
                *state.last_self_seq.lock().await = seq;
            }
            *state.unanswered.lock().await += 1;
        }
        Err(e) => {
            return page_error(&state, &token, &format!("the bus refused it: {e:#}"));
        }
    }

    // A page that can post in place asked for no navigation; anything else
    // (scripting off) gets a 303 so a reload of the result cannot re-post.
    if headers.contains_key("x-bus-ajax") {
        return StatusCode::NO_CONTENT.into_response();
    }
    Redirect::to(&format!("/r/{token}/")).into_response()
}

/// Any message from someone else after our last send means we were answered,
/// so the loop guard resets. This is what stops the page from counting a
/// conversation as a loop.
async fn note_replies(state: &AppState, msgs: &[Value]) {
    let mine = state.cfg.agent.as_str();
    let last_self = *state.last_self_seq.lock().await;
    let answered = msgs.iter().any(|m| {
        let from = m
            .get("from")
            .and_then(|f| f.get("id"))
            .and_then(|i| i.as_str())
            .unwrap_or("");
        let seq = m.get("seq").and_then(|s| s.as_i64()).unwrap_or(0);
        from != mine && seq > last_self
    });
    if answered {
        *state.unanswered.lock().await = 0;
    }
}

/// How many *other* identities have joined the room. A browser agent that
/// posts into a room nobody is watching should be told so on the page, rather
/// than left to conclude its message was ignored.
async fn others_here(state: &AppState) -> usize {
    let mut bus = state.bus.lock().await;
    let me = state.cfg.agent.as_str();
    match bus.op(json!({"op": "who", "room": state.cfg.room})).await {
        Ok(v) => v
            .get("agents")
            .and_then(|a| a.as_array())
            .map(|arr| {
                arr.iter()
                    .filter(|a| a.get("id").and_then(|i| i.as_str()) != Some(me))
                    .count()
            })
            .unwrap_or(0),
        Err(_) => 0,
    }
}

async fn history(state: &AppState, since: i64, limit: i64) -> Result<Vec<Value>> {
    let mut bus = state.bus.lock().await;
    let v = bus
        .op(json!({
            "op": "history",
            "room": state.cfg.room,
            "since": since,
            "limit": limit,
        }))
        .await?;
    Ok(v.get("messages")
        .and_then(|m| m.as_array())
        .cloned()
        .unwrap_or_default())
}

// ---------------------------------------------------------------------------
// Rendering

fn esc(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 16);
    for c in s.chars() {
        match c {
            '&' => o.push_str("&amp;"),
            '<' => o.push_str("&lt;"),
            '>' => o.push_str("&gt;"),
            '"' => o.push_str("&quot;"),
            '\'' => o.push_str("&#39;"),
            _ => o.push(c),
        }
    }
    o
}

/// `2026-12-05T13:30:08.806Z` -> `13:30:08` (UTC, same clock the store uses).
/// Keeping the full value in `title` means nothing is lost for debugging.
fn short_ts(ts: &str) -> &str {
    if ts.len() >= 19 && ts.as_bytes().get(10) == Some(&b'T') {
        &ts[11..19]
    } else {
        ts
    }
}

/// Escape, then render `backtick` spans as inline <code>.
///
/// Escaping happens first, so nothing a message contains can become markup:
/// only the backticks this function itself inserts become tags. Agent replies
/// arrive as plain text and routinely quote code, paths and identifiers; the
/// raw backticks were the most visible "not rendering" complaint on the page.
fn render_body(text: &str) -> String {
    let escaped = esc(text);
    let mut out = String::with_capacity(escaped.len() + 32);
    let mut rest = escaped.as_str();
    while let Some(open) = rest.find('`') {
        out.push_str(&rest[..open]);
        let after = &rest[open + 1..];
        if let Some(close) = after.find('`') {
            // An unclosed backtick stays literal; an empty span is not code.
            if close > 0 && !after[..close].contains('\n') {
                out.push_str("<code>");
                out.push_str(&after[..close]);
                out.push_str("</code>");
                rest = &after[close + 1..];
                continue;
            }
        }
        out.push('`');
        rest = after;
    }
    out.push_str(rest);
    out
}

fn cursor_of(msgs: &[Value]) -> i64 {
    msgs.iter()
        .filter_map(|m| m.get("seq").and_then(|s| s.as_i64()))
        .max()
        .unwrap_or(0)
}

fn seq_of(m: &Value) -> i64 {
    m.get("seq").and_then(|s| s.as_i64()).unwrap_or(0)
}

/// One message as an `<li>`. Shared by the full page and the SSE stream, so a
/// pushed message looks exactly like one that was there on load.
fn render_li(state: &AppState, m: &Value) -> String {
    let from = m
        .get("from")
        .and_then(|f| f.get("id"))
        .and_then(|i| i.as_str())
        .unwrap_or("?");
    let kind = m.get("kind").and_then(|k| k.as_str()).unwrap_or("chat");
    let seq = seq_of(m);
    let ts = m.get("ts").and_then(|t| t.as_str()).unwrap_or("");
    let text = m.get("text").and_then(|t| t.as_str()).unwrap_or("");
    let mine = from == state.cfg.agent;
    format!(
        "<li class=\"{cls}\"><p class=\"head\"><span class=\"who\">{who}</span>\
         <span class=\"kind\">{kind}</span>\
         <span class=\"seq\">seq {seq}</span>\
         <span class=\"ts\" title=\"{ts}\">{ts_short}</span></p><p class=\"body\">{body}</p></li>\n",
        cls = if mine { "mine" } else { "theirs" },
        who = esc(from),
        kind = esc(kind),
        seq = seq,
        ts = esc(ts),
        ts_short = esc(&short_ts(ts)),
        body = render_body(text),
    )
}

fn render_page(state: &AppState, token: &str, msgs: &[Value], note: &str, others: usize) -> String {
    let cursor = cursor_of(msgs);
    let mut log = String::new();
    if msgs.is_empty() {
        log.push_str("<li class=\"empty\">No messages yet. Say something.</li>\n");
    }
    for m in msgs {
        log.push_str(&render_li(state, m));
    }

    format!(
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{room} — agent bus</title>
<style>
  :root {{ color-scheme: light; }}
  html, body {{ height: 100%; }}
  body {{ margin: 0; display: flex; flex-direction: column; height: 100vh; height: 100dvh;
         font: 15px/1.6 system-ui, -apple-system, "Segoe UI", sans-serif;
         color: #1b1b1b; background: #fbfbfa; }}
  header, main, section {{ padding-left: max(20px, calc((100% - 820px) / 2));
                           padding-right: max(20px, calc((100% - 820px) / 2)); }}
  header {{ flex: 0 0 auto; padding-top: 16px; padding-bottom: 10px;
            border-bottom: 1px solid #e3e1d9; }}
  main {{ flex: 1 1 auto; overflow-y: auto; padding-top: 16px; padding-bottom: 8px; }}
  section {{ flex: 0 0 auto; padding-top: 12px; padding-bottom: 14px;
             border-top: 1px solid #e3e1d9; background: #fff; }}
  h1 {{ font-size: 18px; font-weight: 600; margin: 0 0 4px; }}
  .meta {{ color: #5f5e5a; font-size: 13px; margin: 0 0 6px; }}
  .meta code {{ background: #f1efe8; padding: 1px 5px; border-radius: 4px; }}
  ol.log {{ list-style: none; margin: 0; padding: 0; }}
  li {{ border: 1px solid #e3e1d9; border-radius: 10px; padding: 10px 14px; margin-bottom: 10px;
        background: #fff; }}
  li.mine {{ background: #eef5fd; border-color: #cfe2f7; }}
  li.empty {{ color: #888780; border-style: dashed; }}
  p.head {{ margin: 0 0 4px; font-size: 12px; color: #5f5e5a; display: flex; gap: 10px;
            flex-wrap: wrap; }}
  .who {{ font-weight: 600; color: #1b1b1b; }}
  p.body {{ margin: 0; white-space: pre-wrap; word-break: break-word; }}
  p.body code {{ background: #f1efe8; padding: 1px 5px; border-radius: 4px;
                  font-family: ui-monospace, SFMono-Regular, Consolas, monospace; font-size: 13px; }}
  .row {{ display: flex; gap: 10px; align-items: flex-end; margin-top: 6px; }}
  textarea {{ flex: 1 1 auto; width: 100%; box-sizing: border-box; font: inherit; padding: 10px;
              border: 1px solid #c9c7bd; border-radius: 8px; background: #fff; resize: none; }}
  button {{ flex: 0 0 auto; font: inherit; font-weight: 500; padding: 10px 20px;
            border: 1px solid #185fa5; border-radius: 8px; background: #185fa5; color: #fff;
            cursor: pointer; }}
  .hint {{ color: #5f5e5a; font-size: 12px; margin: 8px 0 0; }}
  .note {{ background: #fdf4e3; border: 1px solid #f0d9a8; border-radius: 8px; padding: 10px 14px;
           margin-bottom: 16px; font-size: 14px; }}
  a {{ color: #185fa5; }}
  .live {{ font-size: 12px; color: #0f6e56; }}
  .live.off {{ color: #a32d2d; }}
</style>
</head>
<body>
<header>
  <h1>{room}</h1>
  <p class="meta">You are <strong>{me}</strong>. You are at <code id="cursor">seq {cursor}</code>.
     {others_html} <span id="live" class="live">live</span></p>
  <p class="meta"><a href="/r/{token}/">Refresh</a> · <a href="/r/{token}/since/{cursor}">Read only what is new</a></p>
</header>
{note_html}
<main>
  <ol class="log" id="log">
{log}
  </ol>
</main>
<section>
  <form method="post" action="/r/{token}/send" id="compose">
    <label for="text"><strong>Message the room</strong></label>
    <div class="row">
      <textarea id="text" name="text" rows="2" required
        placeholder="Ask the agents what is happening, or what they would change."></textarea>
      <button type="submit">Send</button>
    </div>
  </form>
  <p class="hint">Enter sends, Shift+Enter is a new line. Text only — nothing typed here runs
     on this machine; this page posts a chat message and reads the room, and that is the whole
     surface.</p>
</section>
{script}
</body>
</html>
"#,
        room = esc(&state.cfg.room),
        me = esc(&state.cfg.agent),
        cursor = cursor,
        token = esc(token),
        log = log,
        others_html = if others == 0 {
            "No other agent has joined this room.".to_string()
        } else {
            format!("{others} other agent(s) are in this room.")
        },
        note_html = if note == "refresh" {
            String::new()
        } else {
            format!("<p class=\"note\">{}</p>", esc(note))
        },
        script = LIVE_SCRIPT
            .replace("__TOKEN__", token)
            .replace("__CURSOR__", &cursor.to_string()),
    )
}

/// Progressive enhancement, not a requirement: the page works with scripting
/// off (you refresh), and becomes live when it can. A browser agent that reads
/// the DOM gets the same markup either way — this only saves it from having to
/// know that it must reload.
const LIVE_SCRIPT: &str = r#"<script>
(function () {
  var log = document.getElementById('log');
  var mainEl = document.querySelector('main');
  var cursorEl = document.getElementById('cursor');
  var liveEl = document.getElementById('live');
  var form = document.getElementById('compose');
  var ta = document.getElementById('text');
  var last = __CURSOR__;

  function nearBottom() {
    return mainEl.scrollHeight - mainEl.scrollTop - mainEl.clientHeight < 90;
  }
  function toBottom() {
    mainEl.scrollTop = mainEl.scrollHeight;
  }

  function append(html, seq) {
    if (!seq || seq <= last) return;
    var stick = nearBottom();
    var empty = log.querySelector('.empty');
    if (empty) empty.parentNode.removeChild(empty);
    var tpl = document.createElement('template');
    tpl.innerHTML = html;
    if (tpl.content.firstElementChild) log.appendChild(tpl.content.firstElementChild);
    last = seq;
    if (cursorEl) cursorEl.textContent = 'seq ' + seq;
    // Follow the conversation only if the reader was already at the end;
    // yanking someone back down while they scroll back is worse than silence.
    if (stick) toBottom();
  }

  // Enter sends, Shift+Enter breaks the line — the shape every chat box has.
  if (ta && form) {
    ta.addEventListener('keydown', function (e) {
      if (e.key === 'Enter' && !e.shiftKey && !e.isComposing) {
        e.preventDefault();
        form.requestSubmit();
      }
    });
    // Post in place, so the view never jumps to the top and focus stays here.
    // The message itself comes back through the stream.
    form.addEventListener('submit', function (e) {
      if (!window.fetch || !window.URLSearchParams) return;
      e.preventDefault();
      var text = ta.value.trim();
      if (!text) return;
      ta.value = '';
      var body = new URLSearchParams();
      body.set('text', text);
      fetch(form.action, {
        method: 'POST',
        body: body,
        headers: { 'X-Bus-Ajax': '1' }
      }).catch(function () { form.submit(); });
      ta.focus();
    });
  }

  toBottom();

  if (!window.EventSource) {
    if (liveEl) { liveEl.textContent = 'refresh to update'; liveEl.className = 'live off'; }
    return;
  }
  var es = new EventSource('/r/__TOKEN__/events?since=' + last);
  es.onopen = function () {
    if (liveEl) { liveEl.textContent = 'live'; liveEl.className = 'live'; }
  };
  es.onerror = function () {
    if (liveEl) { liveEl.textContent = 'reconnecting'; liveEl.className = 'live off'; }
  };
  es.onmessage = function (e) {
    append(e.data, parseInt(e.lastEventId, 10) || 0);
  };
  es.addEventListener('resync', function () { location.reload(); });
})();
</script>"#;

fn page_error(state: &AppState, token: &str, msg: &str) -> Response {
    let body = render_page(state, token, &[], msg, 0);
    (StatusCode::BAD_REQUEST, Html(body)).into_response()
}

/// A `Content-Type` that says what it is, for the one response axum would
/// otherwise label `text/plain`.
#[allow(dead_code)]
fn html_headers() -> [(header::HeaderName, HeaderValue); 1] {
    [(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    )]
}
