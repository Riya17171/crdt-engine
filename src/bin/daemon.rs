//! CRDTdb daemon: one peer, served over HTTP.
//!
//! The peer keeps its op-log in `DB_PATH` and, every `SYNC_INTERVAL_MS`, pulls
//! the ops it is missing from each URL in `PEERS`: it sends its frontier and
//! gets back what that peer has beyond it. Pulling from every other node is
//! enough for a full mesh to converge.
//!
//! Environment:
//! - `PEER_ID` (required, unique per node, never reused after data loss)
//! - `BIND_ADDR` (default `127.0.0.1:8080`)
//! - `DB_PATH` (default `./data`)
//! - `PEERS` comma-separated base URLs, e.g. `http://localhost:8081`
//! - `SYNC_INTERVAL_MS` (default 1000; 0 disables background sync)
//! - `FK_POLICY` `tombstone` (default), `cascade` or `orphan`
//!
//! Endpoints:
//! - `POST /sql` `{"stmt": "...", "params": [..]}`: run SQL, SELECTs return rows
//! - `GET /status`: peer id, snapshot hash, op count, frontier, conflict counts
//! - `GET /conflicts`: hidden rows (UNIQUE losers, cascades) and cells with
//!   concurrent values
//! - `POST /sync/pull` `{"frontier": ..}`: the ops the caller is missing
//! - `POST /sync/now`: pull from every peer right away
//! - `POST /admin/offline`, `POST /admin/online`: simulate a partition (an
//!   offline node neither serves nor makes pulls, but still takes writes)

use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    routing::{get, post},
    Router,
};
use crdtdb::sql::parser::SqlValue;
use crdtdb::sync::anti_entropy::{OpBatch, PullRequest};
use crdtdb::{Engine, FkPolicy};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};

#[derive(Clone)]
struct App {
    engine: Arc<Mutex<Engine>>,
    peers: Arc<Vec<String>>,
    offline: Arc<AtomicBool>,
    http: reqwest::Client,
}

#[derive(Deserialize)]
struct SqlRequest {
    stmt: String,
    #[serde(default)]
    params: Vec<Value>,
}

fn to_sql_value(v: &Value) -> SqlValue {
    match v {
        Value::Null => SqlValue::Null,
        Value::Bool(b) => SqlValue::Boolean(*b),
        Value::Number(n) => n.as_i64().map_or_else(
            || SqlValue::Float(n.as_f64().unwrap_or(0.0)),
            SqlValue::Integer,
        ),
        Value::String(s) => SqlValue::Text(s.clone()),
        other => SqlValue::Text(other.to_string()),
    }
}

fn error(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(json!({ "ok": false, "error": msg.into() }))).into_response()
}

async fn sql(State(app): State<App>, Json(req): Json<SqlRequest>) -> Response {
    let params: Vec<SqlValue> = req.params.iter().map(to_sql_value).collect();
    let is_select = req
        .stmt
        .trim_start()
        .to_ascii_uppercase()
        .starts_with("SELECT");
    let mut engine = app.engine.lock();
    let result = if is_select {
        engine
            .query_with_params(&req.stmt, &params)
            .map(|rows| json!({ "ok": true, "rows": rows.iter().map(|r| r.to_json()).collect::<Vec<_>>() }))
    } else {
        engine
            .execute_with_params(&req.stmt, &params)
            .map(|()| json!({ "ok": true }))
    };
    match result {
        Ok(body) => Json(body).into_response(),
        Err(e) => error(StatusCode::BAD_REQUEST, e),
    }
}

async fn status(State(app): State<App>) -> Json<Value> {
    let engine = app.engine.lock();
    Json(json!({
        "peer_id": engine.peer_id,
        "snapshot_hash": engine.snapshot_hash(),
        "ops": engine.log.len(),
        "frontier": engine.frontier(),
        "hidden_rows": engine.hidden_rows().len(),
        "cell_conflicts": engine.cell_conflicts().len(),
        "offline": app.offline.load(Ordering::Relaxed),
    }))
}

async fn conflicts(State(app): State<App>) -> Json<Value> {
    let engine = app.engine.lock();
    let text = |v: &Option<Vec<u8>>| v.as_ref().map(|b| String::from_utf8_lossy(b).into_owned());
    Json(json!({
        "hidden_rows": engine.hidden_rows().iter().map(|h| json!({
            "table": h.table, "row_id": h.row_id, "reason": format!("{:?}", h.reason),
        })).collect::<Vec<_>>(),
        "cell_conflicts": engine.cell_conflicts().iter().map(|c| json!({
            "table": c.table, "row_id": c.row_id, "column": c.column,
            "values": c.values.iter().map(text).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
    }))
}

async fn pull(State(app): State<App>, Json(req): Json<PullRequest>) -> Response {
    if app.offline.load(Ordering::Relaxed) {
        return error(StatusCode::SERVICE_UNAVAILABLE, "offline");
    }
    let ops = app.engine.lock().ops_missing_from(&req.frontier);
    Json(OpBatch { ops }).into_response()
}

/// Pull from one peer. The engine lock is not held during the request.
async fn pull_from(app: &App, peer: &str) -> Result<usize, String> {
    let frontier = app.engine.lock().frontier().clone();
    let resp = app
        .http
        .post(format!("{peer}/sync/pull"))
        .json(&PullRequest { frontier })
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("{peer} answered {}", resp.status()));
    }
    let batch: OpBatch = resp.json().await.map_err(|e| e.to_string())?;
    Ok(app.engine.lock().receive(batch.ops))
}

async fn sync_round(app: &App) -> Value {
    if app.offline.load(Ordering::Relaxed) {
        return json!({ "ok": false, "error": "offline" });
    }
    let mut results = serde_json::Map::new();
    for peer in app.peers.iter() {
        let r = match pull_from(app, peer).await {
            Ok(n) => json!({ "received": n }),
            Err(e) => json!({ "error": e }),
        };
        results.insert(peer.clone(), r);
    }
    json!({ "ok": true, "peers": results })
}

async fn sync_now(State(app): State<App>) -> Json<Value> {
    Json(sync_round(&app).await)
}

async fn set_offline(State(app): State<App>) -> Json<Value> {
    app.offline.store(true, Ordering::Relaxed);
    Json(json!({ "ok": true, "offline": true }))
}

async fn set_online(State(app): State<App>) -> Json<Value> {
    app.offline.store(false, Ordering::Relaxed);
    Json(json!({ "ok": true, "offline": false }))
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .init();

    let env = |key: &str, default: &str| std::env::var(key).unwrap_or_else(|_| default.to_string());
    let Ok(peer_id) = std::env::var("PEER_ID") else {
        eprintln!("PEER_ID must be set (unique per node)");
        std::process::exit(2);
    };
    let bind_addr = env("BIND_ADDR", "127.0.0.1:8080");
    let db_path = env("DB_PATH", "./data");
    let interval_ms: u64 = env("SYNC_INTERVAL_MS", "1000")
        .parse()
        .expect("SYNC_INTERVAL_MS");
    let policy = match env("FK_POLICY", "tombstone").as_str() {
        "tombstone" => FkPolicy::Tombstone,
        "cascade" => FkPolicy::Cascade,
        "orphan" => FkPolicy::Orphan,
        other => panic!("unknown FK_POLICY {other}"),
    };
    let peers: Vec<String> = env("PEERS", "")
        .split(',')
        .map(|p| p.trim().trim_end_matches('/').to_string())
        .filter(|p| !p.is_empty())
        .collect();

    let engine = Engine::open(&db_path, &peer_id, policy).expect("cannot open the database");
    info!(peer = %peer_id, ops = engine.log.len(), path = %db_path, "opened");

    let app = App {
        engine: Arc::new(Mutex::new(engine)),
        peers: Arc::new(peers),
        offline: Arc::new(AtomicBool::new(false)),
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("http client"),
    };

    if interval_ms > 0 && !app.peers.is_empty() {
        let app = app.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(interval_ms));
            loop {
                tick.tick().await;
                if app.offline.load(Ordering::Relaxed) {
                    continue;
                }
                for peer in app.peers.iter() {
                    match pull_from(&app, peer).await {
                        Ok(0) => {}
                        Ok(n) => info!(%peer, received = n, "synced"),
                        Err(e) => warn!(%peer, error = %e, "sync failed"),
                    }
                }
            }
        });
    }

    let router = Router::new()
        .route("/sql", post(sql))
        .route("/status", get(status))
        .route("/conflicts", get(conflicts))
        .route("/sync/pull", post(pull))
        .route("/sync/now", post(sync_now))
        .route("/admin/offline", post(set_offline))
        .route("/admin/online", post(set_online))
        .with_state(app);

    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .expect("bind");
    info!(addr = %bind_addr, "listening");
    axum::serve(listener, router).await.expect("server");
}
