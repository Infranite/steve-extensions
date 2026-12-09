//! Hermetic in-process mock `openlark-gateway` (`openlark/0`) + `ConformanceHarness`
//! using 100% synthetic mock data (zero network or real Feishu dependencies) and matching
//! real `openlark-protocol` v0 wire shapes with zero fictional fields or error codes.

#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Bytes;
use axum::extract::ws::{Message as WsMsg, WebSocket, WebSocketUpgrade};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use steve_channel_api::{
    AuthState, ChannelError, ChannelErrorCode, ContentBlock, DeleteReason, EmojiRef, ErrorDetail, ForwardExpandRef,
    ForwardedBundle, GapScope, InlineNode, InteractionEvent, InteractionId, MentionTarget, MessageContent,
    MessageLocator, ReactionOp, RemoteSpaceId, StreamGapReason, SyncCursor, SystemNoticeEvent, SystemNoticeKind,
    ThreadId, TimestampMs, WritePolicy,
};
use steve_channel_conformance::ConformanceHarness;
use steve_plugin_openlark::config::{Endpoints, Settings, Timing};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, broadcast, mpsc, watch};
use zeroize::Zeroizing;

pub const GW_TOKEN: &str = "olk_mock_gateway_token_0123456789";
pub const HUB_TOKEN: &str = "hub_mock_channel_v2_token_0123456789";
pub const ME: &str = "u_self_100";
pub const PEER: &str = "u_peer_200";
pub const MANAGER: &str = "u_mgr_050";
pub const TENANT_ID: &str = "acme";
pub const TENANT_NAME: &str = "Acme Labs";
/// Gateway internal id of the default mock Engineering group chat.
pub const SPACE_ID: &str = "chat_eng_1";
/// Shared open chat id (`oc_...`) of the default mock Engineering group chat.
pub const SPACE_OC_ID: &str = "oc_eng_shared_1";

#[derive(Clone)]
pub struct StoredMedia {
    pub bytes: Vec<u8>,
    pub mime: String,
}

#[derive(Clone, Default)]
pub struct GatewayFault {
    pub code: String,
    pub retry_after_ms: Option<u64>,
    pub lark_code: Option<i64>,
    pub field: Option<String>,
}

#[derive(Clone)]
pub struct UploadFault {
    pub status: StatusCode,
    pub retry_after_secs: Option<u64>,
    pub body: Value,
}

#[derive(Clone)]
pub struct OrgDeptPageFixture {
    pub sub_departments: Vec<Value>,
    pub members: Vec<Value>,
    pub cursor: Option<String>,
}

pub struct GatewayState {
    pub tenant_id: String,
    pub tenant_name: Option<String>,
    pub self_enterprise_email: Option<String>,
    pub features: Vec<String>,
    pub scopes: Vec<String>,
    pub write_mode: Option<String>,
    pub session: String,
    pub upstream: Option<Value>,
    saved_scopes: Option<Vec<String>>,
    saved_write_mode: Option<Option<String>>,
    pub chats: HashMap<String, Value>,
    pub members: HashMap<String, Vec<Value>>,
    /// Optional override for `chats.members` `complete` field (tests fail-closed `None` handling).
    pub members_complete_override: Option<Option<bool>>,
    pub org_departments: Vec<Value>,
    /// Real `openlark-protocol::org::Person` payloads keyed by user id.
    pub org_people: HashMap<String, Value>,
    /// Internal mock metadata used to synthesize real `people.get` / `org.report_line` / `org.reports`.
    pub org_titles: HashMap<String, String>,
    pub org_managers: HashMap<String, String>,
    pub org_dept_paths: HashMap<String, Vec<Value>>,
    pub org_dept_members: HashMap<String, Vec<Value>>,
    /// Optional per-`(department_id, cursor)` fixture override for multi-page `org.department` tests.
    pub org_dept_pages: HashMap<(String, Option<String>), OrgDeptPageFixture>,
    /// When true, subsequent fetches of an `org_dept_pages` entry truncate to `p.limit`.
    pub org_dept_strict_refetch: bool,
    org_dept_fixture_hits: HashMap<(String, Option<String>), usize>,
    pub messages: HashMap<String, Value>,
    pub reactions: HashMap<String, Vec<Value>>,
    pub reactions_list_faults: VecDeque<GatewayFault>,
    pub messages_get_faults: VecDeque<GatewayFault>,
    pub media: HashMap<String, StoredMedia>,
    pub media_get_requests: Vec<String>,
    pub upload_faults: VecDeque<UploadFault>,
    pub custom_rpc: HashMap<String, Value>,
    pub rpc_calls: Vec<(String, Value)>,
    pub rpc_started: Vec<(String, Value)>,
    pub rpc_started_notify: Arc<tokio::sync::Notify>,
    pub rpc_delays: HashMap<String, Duration>,
    pub send_faults: VecDeque<GatewayFault>,
    pub people_batch_faults: VecDeque<GatewayFault>,
    pub chats_get_faults: VecDeque<GatewayFault>,
    pub chats_get_delay: Option<Duration>,
    pub chats_resolve_delay: Option<Duration>,
    pub messages_get_delay: Option<Duration>,
    pub reactions_list_delay: Option<Duration>,
    pub reactions_list_gate: Option<tokio::sync::watch::Receiver<bool>>,
    /// When true, reject non-decimal `chat` parameters on gateway RPCs (`openlark-gateway::lark_id`).
    pub strict_decimal_chat_ids: bool,
    pub revoked_self: bool,
    pub subscribers: Vec<mpsc::UnboundedSender<Value>>,
    next_msg: u64,
    next_seq: u64,
    next_media: u64,
    next_ts: i64,
}

impl GatewayState {
    pub fn full() -> Self {
        let mut s = Self::minimal();
        s.features = vec![
            "im.v1",
            "changes.v1",
            "history_time.v1",
            "media.v1",
            "recall.v1",
            "edit.v1",
            "threads.v1",
            "reactions_events.v1",
            "chat_members.v1",
            "post_rich.v1",
            "system_messages.v1",
            "card_raw.v1",
            "outbound_rich.v1",
            "im_avatars.v1",
            "cred.v1",
            "calendar.v1",
            "search.v1",
            "docs.v1",
            "tasks.v1",
            "meetings.v1",
            "approval.v1",
            "mail.v1",
            "okr.v1",
            "org.v1",
            "push_status.v1",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        s.scopes = vec![
            "chats.read",
            "messages.read",
            "messages.send",
            "messages.recall",
            "reactions.write",
            "calendar.read",
            "search.read",
            "docs.read",
            "tasks.read",
            "meetings.read",
            "approvals.read",
            "mail.read",
            "okr.read",
            "people.read",
            "org.read",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        s.write_mode = Some("open".to_string());
        s
    }

    /// Mimics a real baseline `openlark-gateway` without optional v2 extensions.
    pub fn minimal() -> Self {
        let mut chats = HashMap::new();
        // Real `openlark-protocol::types::Chat`: `member_count` is human users only, `bot_count` is bots.
        chats.insert(
            SPACE_ID.to_string(),
            json!({
                "id": SPACE_ID,
                "oc": "oc_eng_shared_1",
                "kind": "group",
                "name": "Engineering",
                "external": false,
                "member_count": 2,
                "bot_count": 1,
            }),
        );
        let mut members = HashMap::new();
        members.insert(
            SPACE_ID.to_string(),
            vec![
                json!({"id": ME, "name": "Ada", "kind": "user", "role": "owner", "union_id": "on_self_100", "enterprise_email": "ada@acme.example"}),
                json!({"id": PEER, "name": "Bob", "kind": "user", "role": "member"}),
                json!({"id": "bot_ci", "name": "CI Bot", "kind": "bot", "role": "member"}),
            ],
        );
        let dept_eng = json!({"id": "dept_eng", "name": "Engineering", "parent": "0"});
        let dept_plat = json!({"id": "dept_platform", "name": "Platform", "parent": "dept_eng"});
        let dept_ops = json!({"id": "dept_ops", "name": "Operations", "parent": "dept_eng"});
        let org_departments = vec![dept_eng.clone(), dept_plat.clone(), dept_ops];

        let p_mgr = json!({
            "id": MANAGER,
            "name": "Grace",
            "kind": "user",
            "union_id": "on_mgr_050",
            "enterprise_email": "grace@acme.example",
            "tenant_id": TENANT_ID,
            "status": { "resigned": false, "frozen": false, "guest": false, "registered": true }
        });
        let p_me = json!({
            "id": ME,
            "name": "Ada",
            "kind": "user",
            "union_id": "on_self_100",
            "enterprise_email": "ada@acme.example",
            "tenant_id": TENANT_ID,
            "status": { "resigned": false, "frozen": false, "guest": false, "registered": true }
        });
        let p_peer = json!({
            "id": PEER,
            "name": "Bob",
            "kind": "user",
            "union_id": "on_peer_200",
            "enterprise_email": "bob@acme.example",
            "tenant_id": TENANT_ID,
            "status": { "resigned": false, "frozen": false, "guest": false, "registered": true }
        });
        let mut org_people = HashMap::new();
        org_people.insert(MANAGER.to_string(), p_mgr.clone());
        org_people.insert(ME.to_string(), p_me.clone());
        org_people.insert(PEER.to_string(), p_peer.clone());

        let mut org_titles = HashMap::new();
        org_titles.insert(MANAGER.to_string(), "VP Engineering".to_string());
        org_titles.insert(ME.to_string(), "Staff Engineer".to_string());
        org_titles.insert(PEER.to_string(), "Senior Engineer".to_string());

        let mut org_managers = HashMap::new();
        org_managers.insert(ME.to_string(), MANAGER.to_string());
        org_managers.insert(PEER.to_string(), ME.to_string());

        let mut org_dept_paths = HashMap::new();
        org_dept_paths.insert(MANAGER.to_string(), vec![dept_eng.clone()]);
        org_dept_paths.insert(ME.to_string(), vec![dept_eng.clone(), dept_plat.clone()]);
        org_dept_paths.insert(PEER.to_string(), vec![dept_eng.clone(), dept_plat.clone()]);

        let mut org_dept_members = HashMap::new();
        org_dept_members.insert("dept_eng".to_string(), vec![p_mgr, p_me.clone()]);
        org_dept_members.insert("dept_platform".to_string(), vec![p_me, p_peer]);

        Self {
            tenant_id: TENANT_ID.to_string(),
            tenant_name: Some(TENANT_NAME.to_string()),
            self_enterprise_email: Some("ada@acme.example".to_string()),
            features: vec!["im.v1", "changes.v1", "history_time.v1", "media.v1", "recall.v1"]
                .into_iter()
                .map(str::to_string)
                .collect(),
            scopes: vec!["chats.read", "messages.read", "messages.send", "messages.recall", "reactions.write"]
                .into_iter()
                .map(str::to_string)
                .collect(),
            write_mode: Some("self".to_string()),
            session: "ok".to_string(),
            upstream: Some(json!({ "status": "ok" })),
            saved_scopes: None,
            saved_write_mode: None,
            chats,
            members,
            members_complete_override: None,
            org_departments,
            org_people,
            org_titles,
            org_managers,
            org_dept_paths,
            org_dept_members,
            org_dept_pages: HashMap::new(),
            org_dept_strict_refetch: false,
            org_dept_fixture_hits: HashMap::new(),
            messages: HashMap::new(),
            reactions: HashMap::new(),
            reactions_list_faults: VecDeque::new(),
            messages_get_faults: VecDeque::new(),
            media: HashMap::new(),
            media_get_requests: Vec::new(),
            upload_faults: VecDeque::new(),
            custom_rpc: HashMap::new(),
            rpc_calls: Vec::new(),
            rpc_started: Vec::new(),
            rpc_started_notify: Arc::new(tokio::sync::Notify::new()),
            rpc_delays: HashMap::new(),
            send_faults: VecDeque::new(),
            people_batch_faults: VecDeque::new(),
            chats_get_faults: VecDeque::new(),
            chats_get_delay: None,
            chats_resolve_delay: None,
            messages_get_delay: None,
            reactions_list_delay: None,
            reactions_list_gate: None,
            strict_decimal_chat_ids: false,
            revoked_self: false,
            subscribers: Vec::new(),
            next_msg: 1,
            next_seq: 1,
            next_media: 1,
            next_ts: TimestampMs::now_utc().as_i64(),
        }
    }

    /// Mimics a personal / unverified Feishu account without a corporate `enterprise_email`
    /// (even when the gateway announces `org.v1` and grants `people.read`).
    pub fn personal() -> Self {
        let mut s = Self::full();
        s.tenant_id = "indiv-personal-1".to_string();
        s.tenant_name = Some("Ada's Personal Space".to_string());
        s.self_enterprise_email = None;
        s
    }

    fn alloc_ts(&mut self) -> i64 {
        let now = TimestampMs::now_utc().as_i64();
        self.next_ts = self.next_ts.max(now) + 2;
        self.next_ts
    }

    fn alloc_msg_id(&mut self) -> String {
        let id = self.next_msg;
        self.next_msg += 1;
        format!("om_mock_{id}")
    }

    fn alloc_seq(&mut self) -> u64 {
        let s = self.next_seq;
        self.next_seq += 1;
        s
    }

    pub fn broadcast_change(&mut self, mut item: Value) {
        let seq = self.alloc_seq();
        item["seq"] = json!(seq);
        let frame = json!({
            "jsonrpc": "2.0",
            "method": "changes.batch",
            "params": { "items": [item] }
        });
        self.subscribers.retain(|tx| tx.send(frame.clone()).is_ok());
    }

    pub fn broadcast_changes_batch(&mut self, mut items: Vec<Value>) {
        for item in &mut items {
            let seq = self.alloc_seq();
            item["seq"] = json!(seq);
        }
        let frame = json!({
            "jsonrpc": "2.0",
            "method": "changes.batch",
            "params": { "items": items }
        });
        self.subscribers.retain(|tx| tx.send(frame.clone()).is_ok());
    }

    fn known_user_name(&self, uid: &str) -> Option<&str> {
        if uid == ME {
            return Some("Ada");
        }
        if let Some(name) = self.org_people.get(uid).and_then(|p| p.get("name")).and_then(Value::as_str) {
            return Some(name);
        }
        self.members
            .values()
            .flatten()
            .find(|m| m.get("id").and_then(Value::as_str) == Some(uid))
            .and_then(|m| m.get("name"))
            .and_then(Value::as_str)
    }

    fn has_scope(&self, scope: &str) -> bool {
        self.scopes.iter().any(|s| s == scope)
    }

    fn has_feature(&self, feature: &str) -> bool {
        self.features.iter().any(|f| f == feature)
    }
}

pub struct MockGateway {
    pub addr: SocketAddr,
    pub state: Arc<Mutex<GatewayState>>,
    connections: Arc<AtomicUsize>,
    active_connections: Arc<AtomicUsize>,
    max_concurrent_connections: Arc<AtomicUsize>,
    hello_gen: watch::Sender<u64>,
    subscribe_gen: watch::Sender<u64>,
    ws_drop_tx: broadcast::Sender<()>,
    _task: tokio::task::JoinHandle<()>,
}

impl MockGateway {
    pub async fn start(initial: GatewayState) -> Arc<Self> {
        let state = Arc::new(Mutex::new(initial));
        let connections = Arc::new(AtomicUsize::new(0));
        let active_connections = Arc::new(AtomicUsize::new(0));
        let max_concurrent_connections = Arc::new(AtomicUsize::new(0));
        let (hello_gen, _) = watch::channel(0u64);
        let (subscribe_gen, _) = watch::channel(0u64);
        let (ws_drop_tx, _) = broadcast::channel(16);
        let app_state = AppState {
            state: state.clone(),
            connections: connections.clone(),
            active_connections: active_connections.clone(),
            max_concurrent_connections: max_concurrent_connections.clone(),
            hello_gen: hello_gen.clone(),
            subscribe_gen: subscribe_gen.clone(),
            ws_drop_tx: ws_drop_tx.clone(),
        };
        let app = Router::new()
            .route("/v0/agent", get(ws_agent))
            .route("/v0/media/{key}", get(http_media_get))
            .route("/v0/uploads", put(http_media_upload))
            .with_state(app_state);
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Arc::new(Self {
            addr,
            state,
            connections,
            active_connections,
            max_concurrent_connections,
            hello_gen,
            subscribe_gen,
            ws_drop_tx,
            _task: task,
        })
    }

    pub fn endpoints(&self) -> Endpoints {
        steve_plugin_openlark::config::endpoints(&format!("ws://{}", self.addr)).unwrap()
    }

    pub fn settings(&self, data_dir: &std::path::Path) -> Settings {
        Settings {
            gateway: self.endpoints(),
            gateway_token: Zeroizing::new(GW_TOKEN.to_string()),
            data: data_dir.to_path_buf(),
            timing: Timing {
                health_tick: Duration::from_secs(60),
                call_timeout: Duration::from_secs(5),
                reaction_hydrate_timeout: steve_plugin_openlark::config::DEFAULT_REACTION_HYDRATE_TIMEOUT,
                fallback_reaction_cooldown: steve_plugin_openlark::config::DEFAULT_FALLBACK_REACTION_COOLDOWN,
                fallback_reaction_window: steve_plugin_openlark::config::DEFAULT_FALLBACK_REACTION_WINDOW,
                reconnect_min: Duration::from_millis(5),
                reconnect_max: Duration::from_millis(20),
                hello_wait: Duration::from_secs(5),
                gateway_idle: Duration::from_secs(60),
                oc_miss_retry: steve_plugin_openlark::chat_map::OC_MISS_RETRY_TTL,
                realtime_enrich_budget: steve_plugin_openlark::config::DEFAULT_REALTIME_ENRICH_BUDGET,
                sender_miss_ttl: steve_plugin_openlark::config::DEFAULT_SENDER_MISS_TTL,
            },
            enabled_capabilities: None,
        }
    }

    pub fn connection_count(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    pub fn max_concurrent_connections(&self) -> usize {
        self.max_concurrent_connections.load(Ordering::SeqCst)
    }

    pub fn current_hello_gen(&self) -> u64 {
        *self.hello_gen.borrow()
    }

    pub async fn wait_for_hello_gen(&self, after: u64) {
        let mut rx = self.hello_gen.subscribe();
        tokio::time::timeout(Duration::from_secs(5), async {
            while *rx.borrow_and_update() <= after {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .expect("timed out waiting for gateway hello handshake");
    }

    pub fn current_subscribe_gen(&self) -> u64 {
        *self.subscribe_gen.borrow()
    }

    pub async fn wait_for_subscribe_gen(&self, after: u64) {
        let mut rx = self.subscribe_gen.subscribe();
        tokio::time::timeout(Duration::from_secs(5), async {
            while *rx.borrow_and_update() <= after {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .expect("timed out waiting for gateway changes.subscribe");
    }

    pub fn drop_active_connections(&self) {
        let _ = self.ws_drop_tx.send(());
    }

    pub fn harness(self: &Arc<Self>) -> GatewayHarness {
        GatewayHarness { gw: self.clone() }
    }
}

impl Drop for MockGateway {
    fn drop(&mut self) {
        self._task.abort();
    }
}

#[derive(Clone)]
struct AppState {
    state: Arc<Mutex<GatewayState>>,
    connections: Arc<AtomicUsize>,
    active_connections: Arc<AtomicUsize>,
    max_concurrent_connections: Arc<AtomicUsize>,
    hello_gen: watch::Sender<u64>,
    subscribe_gen: watch::Sender<u64>,
    ws_drop_tx: broadcast::Sender<()>,
}

fn check_auth(headers: &HeaderMap) -> bool {
    headers.get("authorization").and_then(|v| v.to_str().ok()).is_some_and(|v| v == format!("Bearer {GW_TOKEN}"))
}

async fn ws_agent(State(app): State<AppState>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    if !check_auth(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    app.connections.fetch_add(1, Ordering::SeqCst);
    ws.on_upgrade(move |socket| serve_ws(socket, app))
}

async fn serve_ws(socket: WebSocket, app: AppState) {
    let cur = app.active_connections.fetch_add(1, Ordering::SeqCst) + 1;
    app.max_concurrent_connections.fetch_max(cur, Ordering::SeqCst);
    let mut drop_rx = app.ws_drop_tx.subscribe();

    let (mut sink, mut stream) = socket.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Value>();
    let writer = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            if sink.send(WsMsg::Text(frame.to_string().into())).await.is_err() {
                break;
            }
        }
    });

    let mut rpc_tasks = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            _ = drop_rx.recv() => break,
            next = stream.next() => {
                let Some(Ok(msg)) = next else { break };
                let WsMsg::Text(txt) = msg else { continue };
                let Ok(req) = serde_json::from_str::<Value>(&txt) else { continue };
                let id = req.get("id").cloned().unwrap_or(Value::Null);
                let method = req.get("method").and_then(Value::as_str).unwrap_or("").to_string();
                let params = req.get("params").cloned().unwrap_or_else(|| json!({}));
                let app_task = app.clone();
                let out_tx_task = out_tx.clone();
                rpc_tasks.spawn(async move {
                    let reply = handle_rpc(&app_task.state, &method, params, &out_tx_task).await;
                    let ok = reply.is_ok();
                    let frame = match reply {
                        Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
                        Err(err) => json!({ "jsonrpc": "2.0", "id": id, "error": err }),
                    };
                    if out_tx_task.send(frame).is_err() {
                        return;
                    }
                    if ok && method == "hello" {
                        app_task.hello_gen.send_modify(|n| *n += 1);
                    } else if ok && method == "changes.subscribe" {
                        app_task.subscribe_gen.send_modify(|n| *n += 1);
                    }
                });
            }
        }
    }
    rpc_tasks.abort_all();
    writer.abort();
    app.active_connections.fetch_sub(1, Ordering::SeqCst);
}

fn gw_rpc_err(code: &str, retry_after_ms: Option<u64>, lark_code: Option<i64>, field: Option<&str>) -> Value {
    let mut data = serde_json::Map::new();
    data.insert("code".into(), json!(code));
    if let Some(ms) = retry_after_ms {
        data.insert("retry_after_ms".into(), json!(ms));
    }
    if let Some(lc) = lark_code {
        data.insert("lark_code".into(), json!(lc));
    }
    if let Some(f) = field {
        data.insert("field".into(), json!(f));
    }
    json!({ "code": -32000, "message": code, "data": data })
}

fn fault_to_rpc_err(fault: &GatewayFault) -> Value {
    gw_rpc_err(&fault.code, fault.retry_after_ms, fault.lark_code, fault.field.as_deref())
}

// ---------------------------------------------------------------------------
// Strict `#[serde(deny_unknown_fields)]` mirrors of `openlark-protocol` v0
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrictChangeKind {
    Message,
    Chat,
    Reaction,
    Calendar,
    Meeting,
    Person,
    Team,
    Gap,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictChangesSubscribe {
    #[serde(default)]
    pub after: Option<u64>,
    #[serde(default)]
    pub from_head: bool,
    #[serde(default)]
    pub kinds: Vec<StrictChangeKind>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictChatsGet {
    pub chat: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictChatsResolve {
    pub oc: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictChatsList {
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub limit: Option<u32>,
    #[serde(default)]
    pub kinds: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictChatsMembers {
    pub chat: String,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrictHistoryAtDirection {
    After,
    Before,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictMessagesHistory {
    pub chat: String,
    #[serde(default)]
    pub thread: Option<String>,
    #[serde(default)]
    pub before: Option<String>,
    #[serde(default)]
    pub after: Option<String>,
    #[serde(default)]
    pub at_ms: Option<i64>,
    #[serde(default)]
    pub at_direction: Option<StrictHistoryAtDirection>,
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictMessagesGet {
    pub message: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictMention {
    pub user: String,
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum StrictOutboundContent {
    Text {
        text: String,
    },
    Post {
        #[serde(default)]
        title: Option<String>,
        markdown: String,
        #[serde(default)]
        attachments: Vec<Value>,
    },
    Image {
        #[serde(rename = "ref")]
        media_ref: String,
        #[serde(default)]
        width: u32,
        #[serde(default)]
        height: u32,
    },
    File {
        #[serde(rename = "ref")]
        media_ref: String,
        name: String,
        #[serde(default)]
        size: u64,
        #[serde(default)]
        mime: Option<String>,
    },
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictMessagesSend {
    pub chat: String,
    #[serde(default)]
    pub thread: Option<String>,
    #[serde(default)]
    pub reply_to: Option<String>,
    pub content: StrictOutboundContent,
    #[serde(default)]
    pub mentions: Vec<StrictMention>,
    pub idempotency_key: String,
    #[serde(default)]
    pub expected_sender: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictMessagesReply {
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub in_thread: bool,
    #[serde(default)]
    pub thread: Option<String>,
    #[serde(default)]
    pub reply_to: Option<String>,
    pub content: StrictOutboundContent,
    #[serde(default)]
    pub mentions: Vec<StrictMention>,
    pub idempotency_key: String,
    #[serde(default)]
    pub expected_sender: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictMessagesEdit {
    pub message: String,
    pub content: StrictOutboundContent,
    #[serde(default)]
    pub mentions: Vec<StrictMention>,
    #[serde(default)]
    pub expected_sender: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictMessagesRecall {
    pub message: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictReactionParams {
    pub message: String,
    #[serde(alias = "reaction")]
    pub emoji: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictReactionsList {
    pub messages: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictPeopleBatch {
    pub users: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictPeopleGet {
    pub user: String,
    #[serde(default)]
    pub chat: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictPeopleSearch {
    pub query: String,
    #[serde(default)]
    pub limit: Option<u32>,
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictOrgRoot {}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictOrgDepartment {
    pub department: String,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictUserParams {
    pub user: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictOrgReports {
    pub user: String,
    #[serde(default)]
    pub cursor: Option<String>,
}

fn parse_strict<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, Value> {
    serde_json::from_value(params).map_err(|e| {
        json!({
            "code": -32602,
            "message": format!("invalid params: {e}"),
            "data": { "code": "invalid" }
        })
    })
}

fn validate_strict_outgoing(
    st: &GatewayState,
    content: &StrictOutboundContent,
    mentions: &[StrictMention],
    edit_only: bool,
) -> Result<(), Value> {
    match content {
        StrictOutboundContent::Text { text } => {
            if text.is_empty() {
                return Err(gw_rpc_err("invalid", None, None, Some("content")));
            }
        }
        StrictOutboundContent::Post { markdown, attachments, .. } => {
            if markdown.is_empty() || !attachments.is_empty() {
                return Err(gw_rpc_err("invalid", None, None, Some("content")));
            }
        }
        StrictOutboundContent::Image { .. } | StrictOutboundContent::File { .. } => {
            if edit_only || !mentions.is_empty() {
                return Err(gw_rpc_err("invalid", None, None, Some("content")));
            }
        }
    }
    // Mirror `openlark-gateway/src/methods/im.rs::resolve_mentions`: when caller passes
    // `Mention.name`, it must match the authoritative Lark user display name; omitting `name`
    // lets the gateway resolve it cleanly.
    for m in mentions {
        if m.user.trim().is_empty() {
            return Err(gw_rpc_err("invalid", None, None, Some("mentions")));
        }
        if let Some(given) = m.name.as_deref() {
            if given.trim().is_empty() {
                return Err(gw_rpc_err("invalid", None, None, Some("mentions")));
            }
            if let Some(canonical) = st.known_user_name(&m.user)
                && given != canonical
            {
                return Err(gw_rpc_err("invalid", None, None, Some("mentions")));
            }
        }
    }
    Ok(())
}

fn strict_content_to_wire(content: &StrictOutboundContent) -> Value {
    match content {
        StrictOutboundContent::Text { text } => json!({ "type": "text", "text": text }),
        StrictOutboundContent::Post { title, markdown, .. } => {
            let mut m = serde_json::Map::new();
            m.insert("type".into(), json!("post"));
            if let Some(t) = title {
                m.insert("title".into(), json!(t));
            }
            m.insert("markdown".into(), json!(markdown));
            Value::Object(m)
        }
        StrictOutboundContent::Image { media_ref, width, height } => {
            json!({ "type": "image", "ref": media_ref, "width": width, "height": height })
        }
        StrictOutboundContent::File { media_ref, name, size, mime } => {
            let mut m = serde_json::Map::new();
            m.insert("type".into(), json!("file"));
            m.insert("ref".into(), json!(media_ref));
            m.insert("name".into(), json!(name));
            m.insert("size".into(), json!(size));
            if let Some(mt) = mime {
                m.insert("mime".into(), json!(mt));
            }
            Value::Object(m)
        }
    }
}

fn check_idempotency_key(key: &str) -> Result<(), Value> {
    if key.is_empty() || key.len() > 64 || !key.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(gw_rpc_err("invalid", None, None, Some("idempotency_key")));
    }
    Ok(())
}

fn kind_permitted(st: &GatewayState, kind: StrictChangeKind) -> bool {
    match kind {
        StrictChangeKind::Message | StrictChangeKind::Reaction => st.has_scope("messages.read"),
        StrictChangeKind::Chat => st.has_scope("chats.read"),
        StrictChangeKind::Calendar => st.has_scope("calendar.read"),
        StrictChangeKind::Meeting => st.has_scope("meetings.read"),
        StrictChangeKind::Person => st.has_scope("people.read"),
        StrictChangeKind::Team => st.has_scope("org.read"),
        StrictChangeKind::Gap => true,
    }
}

fn resolve_gateway_chat_id(st: &GatewayState, space_id: &str) -> String {
    if st.chats.contains_key(space_id) {
        return space_id.to_string();
    }
    st.chats
        .values()
        .find(|c| c.get("oc").and_then(Value::as_str) == Some(space_id))
        .and_then(|c| c.get("id").and_then(Value::as_str))
        .map(str::to_string)
        .unwrap_or_else(|| space_id.to_string())
}

fn check_decimal_chat_id(st: &GatewayState, chat: &str) -> Result<(), Value> {
    if st.strict_decimal_chat_ids && (chat.is_empty() || !chat.bytes().all(|b| b.is_ascii_digit())) {
        return Err(gw_rpc_err("invalid", None, None, Some("chat")));
    }
    Ok(())
}

async fn handle_rpc(
    state: &Arc<Mutex<GatewayState>>,
    method: &str,
    params: Value,
    out_tx: &mpsc::UnboundedSender<Value>,
) -> Result<Value, Value> {
    let (pre_delay, gate, started_notify) = {
        let mut st = state.lock().await;
        st.rpc_started.push((method.to_string(), params.clone()));
        let notify = st.rpc_started_notify.clone();
        let delay = match method {
            "chats.get" => st.chats_get_delay.or_else(|| st.rpc_delays.get(method).copied()),
            "chats.resolve" => st.chats_resolve_delay.or_else(|| st.rpc_delays.get(method).copied()),
            "messages.get" => st.messages_get_delay.or_else(|| st.rpc_delays.get(method).copied()),
            "reactions.list" => st.reactions_list_delay.or_else(|| st.rpc_delays.get(method).copied()),
            _ => st.rpc_delays.get(method).copied(),
        };
        let gate = if method == "reactions.list" { st.reactions_list_gate.clone() } else { None };
        (delay, gate, notify)
    };
    started_notify.notify_waiters();
    if let Some(mut rx) = gate {
        let _ = rx.wait_for(|&released| released).await;
    }
    if let Some(delay) = pre_delay {
        tokio::time::sleep(delay).await;
    }

    let mut st = state.lock().await;
    st.rpc_calls.push((method.to_string(), params.clone()));

    if let Some(custom) = st.custom_rpc.get(method).cloned() {
        return Ok(custom);
    }

    match method {
        "hello" => {
            let mut res = json!({
                "protocol": "openlark/0",
                "gateway": { "version": "0.1.0" },
                "account": {
                    "user": {
                        "id": ME,
                        "name": "Ada",
                        "union_id": "on_self_100",
                        "enterprise_email": st.self_enterprise_email,
                        "kind": "user",
                    },
                    "tenant": {
                        "id": st.tenant_id,
                        "name": st.tenant_name,
                    },
                    "session": st.session,
                },
                "scopes": st.scopes,
                "features": st.features,
                "limits": {
                    "max_frame_bytes": 1_048_576,
                    "max_batch": 500,
                    "retention_ms": 604_800_000,
                },
                "write_mode": st.write_mode,
            });
            if let Some(up) = st.upstream.clone() {
                res["upstream"] = up;
            }
            Ok(res)
        }
        "me.get" => Ok(json!({
            "user": {
                "id": ME,
                "name": "Ada",
                "union_id": "on_self_100",
                "enterprise_email": st.self_enterprise_email,
                "kind": "user",
            },
            "tenant": {
                "id": st.tenant_id,
                "name": st.tenant_name,
            },
        })),
        "push.status" => {
            let up_status = st.upstream.as_ref().and_then(|u| u.get("status")).and_then(Value::as_str).unwrap_or("ok");
            let up_reason = st.upstream.as_ref().and_then(|u| u.get("reason")).and_then(Value::as_str);
            let mut res = json!({
                "connected": up_status == "ok",
                "status": up_status,
                "connects": 1,
                "packets": 0,
            });
            if let Some(r) = up_reason {
                res["reason"] = json!(r);
            }
            Ok(res)
        }
        "changes.subscribe" => {
            let p: StrictChangesSubscribe = parse_strict(params)?;
            if p.after.is_some() && p.from_head {
                return Err(gw_rpc_err("invalid", None, None, Some("from_head")));
            }
            // Enforce real `openlark-gateway/src/sync/deliver.rs::allowed_kinds` scope contract.
            for kind in &p.kinds {
                if !kind_permitted(&st, *kind) {
                    return Err(gw_rpc_err("scope", None, None, None));
                }
            }
            st.subscribers.push(out_tx.clone());
            let head = st.next_seq.saturating_sub(1);
            Ok(json!({ "after": head, "head": head, "earliest": 1 }))
        }
        "chats.get" => {
            if let Some(fault) = st.chats_get_faults.pop_front() {
                return Err(fault_to_rpc_err(&fault));
            }
            let p: StrictChatsGet = parse_strict(params)?;
            check_decimal_chat_id(&st, &p.chat)?;
            st.chats.get(&p.chat).cloned().ok_or_else(|| gw_rpc_err("not_found", None, None, None))
        }
        "chats.resolve" => {
            let p: StrictChatsResolve = parse_strict(params)?;
            if !st.has_scope("chats.read") {
                return Err(gw_rpc_err("scope", None, None, None));
            }
            let oc = p.oc.trim();
            if !oc.starts_with("oc_")
                || oc.len() <= 3
                || oc.len() > 128
                || !oc.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                return Err(gw_rpc_err("invalid", None, None, Some("oc")));
            }
            st.chats
                .values()
                .find(|c| c.get("oc").and_then(Value::as_str) == Some(oc))
                .cloned()
                .ok_or_else(|| gw_rpc_err("not_found", None, None, None))
        }
        "chats.list" => {
            let p: StrictChatsList = parse_strict(params)?;
            if p.limit.is_some_and(|l| l == 0 || l > 100) {
                return Err(gw_rpc_err("invalid", None, None, Some("limit")));
            }
            let mut all: Vec<Value> = st.chats.values().cloned().collect();
            all.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
            let start = p
                .cursor
                .as_deref()
                .and_then(|c| c.strip_prefix("c:"))
                .and_then(|n| n.parse::<usize>().ok())
                .unwrap_or(0)
                .min(all.len());
            let limit = p.limit.unwrap_or(100) as usize;
            let end = (start + limit).min(all.len());
            let next_cursor = (end < all.len()).then(|| format!("c:{end}"));
            let mut out = serde_json::Map::new();
            out.insert("items".into(), Value::Array(all[start..end].to_vec()));
            if let Some(nc) = next_cursor {
                out.insert("next_cursor".into(), json!(nc));
            }
            Ok(Value::Object(out))
        }
        "chats.members" => {
            let p: StrictChatsMembers = parse_strict(params)?;
            check_decimal_chat_id(&st, &p.chat)?;
            if p.limit.is_some_and(|l| l == 0 || l > 200) {
                return Err(gw_rpc_err("invalid", None, None, Some("limit")));
            }
            let all = st.members.get(&p.chat).cloned().ok_or_else(|| gw_rpc_err("not_found", None, None, None))?;
            let start = p
                .cursor
                .as_deref()
                .and_then(|c| c.strip_prefix("m:"))
                .and_then(|n| n.parse::<usize>().ok())
                .unwrap_or(0)
                .min(all.len());
            let limit = p.limit.unwrap_or(200) as usize;
            let end = (start + limit).min(all.len());
            let next_cursor = (end < all.len()).then(|| format!("m:{end}"));
            let complete_opt = st.members_complete_override.unwrap_or(Some(end >= all.len()));
            let mut out = serde_json::Map::new();
            out.insert("items".into(), Value::Array(all[start..end].to_vec()));
            if let Some(nc) = next_cursor {
                out.insert("next_cursor".into(), json!(nc));
            }
            if let Some(c) = complete_opt {
                out.insert("complete".into(), json!(c));
            }
            Ok(Value::Object(out))
        }
        "people.batch" => {
            if let Some(fault) = st.people_batch_faults.pop_front() {
                return Err(fault_to_rpc_err(&fault));
            }
            let p: StrictPeopleBatch = parse_strict(params)?;
            let mut people = Vec::new();
            for uid in &p.users {
                let found = st.org_people.get(uid).cloned().or_else(|| {
                    st.members.values().flatten().find(|m| m.get("id").and_then(Value::as_str) == Some(uid)).cloned()
                });
                if let Some(m) = found {
                    people.push(m);
                }
            }
            Ok(json!({ "people": people }))
        }
        "people.get" => {
            let p: StrictPeopleGet = parse_strict(params)?;
            if let Some(chat) = p.chat.as_deref() {
                check_decimal_chat_id(&st, chat)?;
            }
            let person =
                st.org_people.get(&p.user).cloned().ok_or_else(|| gw_rpc_err("not_found", None, None, None))?;
            let manager = st.org_managers.get(&p.user).cloned();
            let nodes: Vec<Value> = st
                .org_dept_paths
                .get(&p.user)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .map(|d| json!({ "id": d["id"], "name": d["name"] }))
                .collect();
            let mut res = json!({
                "person": person,
                "profile": "ok",
                "departments": { "state": "ok", "paths": [{ "accessible": true, "nodes": nodes }] }
            });
            if let Some(mgr) = manager {
                res["manager"] = json!(mgr);
            }
            Ok(res)
        }
        "people.search" => {
            let p: StrictPeopleSearch = parse_strict(params)?;
            if p.limit.is_some_and(|l| l == 0 || l > 50) {
                return Err(gw_rpc_err("invalid", None, None, Some("limit")));
            }
            let q = p.query.to_ascii_lowercase();
            let limit = p.limit.unwrap_or(20) as usize;
            let mut items: Vec<Value> = st
                .org_people
                .iter()
                .filter(|(uid, person)| {
                    person.get("name").and_then(Value::as_str).is_some_and(|n| n.to_ascii_lowercase().contains(&q))
                        || st.org_titles.get(*uid).is_some_and(|t| t.to_ascii_lowercase().contains(&q))
                })
                .map(|(_, person)| {
                    // Real `openlark-protocol::org::PersonHit` carries `user: User` (no `status` field).
                    let mut user_obj = person.as_object().cloned().unwrap_or_default();
                    user_obj.remove("status");
                    json!({ "user": Value::Object(user_obj) })
                })
                .collect();
            items.sort_by(|a, b| a["user"]["id"].as_str().cmp(&b["user"]["id"].as_str()));
            items.truncate(limit);
            Ok(json!({ "items": items }))
        }
        "org.root" => {
            let _p: StrictOrgRoot = parse_strict(params)?;
            Ok(json!({
                "departments": st.org_departments,
                "visibility": {
                    "subordinate": true,
                    "internal_collaboration": true,
                    "external_collaboration": false
                }
            }))
        }
        "org.department" => {
            let p: StrictOrgDepartment = parse_strict(params)?;
            if p.limit.is_some_and(|l| l == 0 || l > 100) {
                return Err(gw_rpc_err("invalid", None, None, Some("limit")));
            }
            let dept = st
                .org_departments
                .iter()
                .find(|d| d.get("id").and_then(Value::as_str) == Some(p.department.as_str()))
                .cloned()
                .unwrap_or_else(|| json!({ "id": p.department }));
            let page_key = (p.department.clone(), p.cursor.clone());
            if let Some(fixture) = st.org_dept_pages.get(&page_key).cloned() {
                let hits = st.org_dept_fixture_hits.entry(page_key).or_insert(0);
                let hit_index = *hits;
                *hits += 1;
                let mut sub_departments = fixture.sub_departments;
                let mut members = fixture.members;
                if st.org_dept_strict_refetch
                    && hit_index > 0
                    && let Some(lim) = p.limit
                {
                    let lim = lim as usize;
                    sub_departments.truncate(lim);
                    members.truncate(lim);
                }
                let mut res = json!({
                    "state": "ok",
                    "department": dept,
                    "sub_departments": sub_departments,
                    "members": members,
                });
                if let Some(cur) = fixture.cursor {
                    res["cursor"] = json!(cur);
                }
                return Ok(res);
            }
            let all_subs: Vec<Value> = st
                .org_departments
                .iter()
                .filter(|d| d.get("parent").and_then(Value::as_str) == Some(p.department.as_str()))
                .cloned()
                .collect();
            let all_members = st.org_dept_members.get(&p.department).cloned().unwrap_or_default();
            let offset = p.cursor.as_deref().and_then(|c| c.parse::<usize>().ok()).unwrap_or(0);
            let limit = p.limit.unwrap_or(50) as usize;
            let sub_end = (offset + limit).min(all_subs.len());
            let subs = if offset < all_subs.len() { all_subs[offset..sub_end].to_vec() } else { Vec::new() };
            let mem_end = (offset + limit).min(all_members.len());
            let members = if offset < all_members.len() { all_members[offset..mem_end].to_vec() } else { Vec::new() };
            let has_more = sub_end < all_subs.len() || mem_end < all_members.len();
            let mut res = json!({
                "state": "ok",
                "department": dept,
                "sub_departments": subs,
                "members": members,
            });
            if has_more {
                res["cursor"] = json!((offset + limit).to_string());
            }
            Ok(res)
        }
        "org.report_line" => {
            let p: StrictUserParams = parse_strict(params)?;
            let mut chain = Vec::new();
            let mut cur = st.org_managers.get(&p.user).cloned();
            while let Some(mid) = cur {
                if let Some(mgr) = st.org_people.get(&mid) {
                    chain.push(json!({ "person": mgr }));
                    cur = st.org_managers.get(&mid).cloned();
                } else {
                    break;
                }
            }
            Ok(json!({ "state": if chain.is_empty() { "empty" } else { "ok" }, "chain": chain }))
        }
        "org.reports" => {
            let p: StrictOrgReports = parse_strict(params)?;
            let mut items: Vec<Value> = st
                .org_managers
                .iter()
                .filter(|(_, mgr_id)| mgr_id.as_str() == p.user.as_str())
                .filter_map(|(uid, _)| {
                    st.org_people.get(uid).map(|person| json!({ "person": person, "kind": "direct" }))
                })
                .collect();
            items.sort_by(|a, b| a["person"]["id"].as_str().cmp(&b["person"]["id"].as_str()));
            let count = items.len() as i64;
            Ok(json!({
                "state": if items.is_empty() { "empty" } else { "ok" },
                "items": items,
                "counts": { "direct": count, "dotted": 0, "second_direct": 0 },
                "total": count
            }))
        }
        "messages.get" => {
            if let Some(fault) = st.messages_get_faults.pop_front() {
                return Err(fault_to_rpc_err(&fault));
            }
            let p: StrictMessagesGet = parse_strict(params)?;
            st.messages.get(&p.message).cloned().ok_or_else(|| gw_rpc_err("not_found", None, None, None))
        }
        "messages.history" => {
            let p: StrictMessagesHistory = parse_strict(params)?;
            check_decimal_chat_id(&st, &p.chat)?;
            if p.limit.is_some_and(|l| l == 0 || l > 100) {
                return Err(gw_rpc_err("invalid", None, None, Some("limit")));
            }
            let mode_count =
                usize::from(p.before.is_some()) + usize::from(p.after.is_some()) + usize::from(p.at_ms.is_some());
            if mode_count > 1 || (p.at_direction.is_some() && p.at_ms.is_none()) || p.at_ms.is_some_and(|ms| ms < 0) {
                return Err(gw_rpc_err("invalid", None, None, Some("at_ms")));
            }
            let mut all: Vec<Value> = st
                .messages
                .values()
                .filter(|m| {
                    m.get("chat").and_then(Value::as_str) == Some(p.chat.as_str())
                        && p.thread.as_deref().is_none_or(|t| m.get("thread").and_then(Value::as_str) == Some(t))
                })
                .cloned()
                .collect();
            all.sort_by(|a, b| {
                a["created_ms"]
                    .as_i64()
                    .unwrap_or(0)
                    .cmp(&b["created_ms"].as_i64().unwrap_or(0))
                    .then_with(|| a["id"].as_str().cmp(&b["id"].as_str()))
            });
            let limit = p.limit.unwrap_or(50) as usize;
            let prefix = if p.thread.is_some() { 't' } else { 'p' };
            let parse_cursor = |raw: &str| -> Result<usize, Value> {
                raw.strip_prefix(prefix)
                    .and_then(|s| s.parse::<usize>().ok())
                    .ok_or_else(|| gw_rpc_err("invalid", None, None, Some("cursor")))
            };
            let (start, end) = if let Some(after) = p.after.as_deref() {
                let idx = parse_cursor(after)?;
                let s = idx.saturating_add(1).min(all.len());
                (s, (s + limit).min(all.len()))
            } else if let Some(before) = p.before.as_deref() {
                let idx = parse_cursor(before)?.min(all.len());
                (idx.saturating_sub(limit), idx)
            } else if let Some(at_ms) = p.at_ms {
                match p.at_direction.unwrap_or(StrictHistoryAtDirection::After) {
                    StrictHistoryAtDirection::After => {
                        let s = all
                            .iter()
                            .position(|m| m["created_ms"].as_i64().unwrap_or(0) >= at_ms)
                            .unwrap_or(all.len());
                        (s, (s + limit).min(all.len()))
                    }
                    StrictHistoryAtDirection::Before => {
                        let e = all.iter().take_while(|m| m["created_ms"].as_i64().unwrap_or(0) < at_ms).count();
                        (e.saturating_sub(limit), e)
                    }
                }
            } else {
                let e = all.len();
                (e.saturating_sub(limit), e)
            };
            let slice = all[start..end].to_vec();
            let mut out = serde_json::Map::new();
            out.insert("items".into(), Value::Array(slice));
            if start > 0 {
                out.insert("prev".into(), json!(format!("{prefix}{start}")));
            }
            if end < all.len() && end > start {
                out.insert("next".into(), json!(format!("{prefix}{}", end - 1)));
            }
            Ok(Value::Object(out))
        }
        "search.messages" => {
            let q = params.get("query").and_then(Value::as_str).unwrap_or("").to_ascii_lowercase();
            let chat = params.get("chat").and_then(Value::as_str);
            if let Some(chat_id) = chat {
                check_decimal_chat_id(&st, chat_id)?;
            }
            let items: Vec<Value> = st
                .messages
                .values()
                .filter(|m| {
                    chat.is_none_or(|c| m.get("chat").and_then(Value::as_str) == Some(c))
                        && m.get("content")
                            .and_then(|c| c.get("text").or_else(|| c.get("markdown")))
                            .and_then(Value::as_str)
                            .is_some_and(|t| t.to_ascii_lowercase().contains(&q))
                })
                .map(|m| {
                    json!({
                        "message": m["id"],
                        "chat": m["chat"],
                        "sender": m["sender"]["id"],
                        "snippet": m["content"]["text"].as_str().or_else(|| m["content"]["markdown"].as_str()),
                        "created_ms": m["created_ms"],
                    })
                })
                .collect();
            Ok(json!({ "items": items }))
        }
        "search.docs" => {
            if let Some(chats) = params.get("chats").and_then(Value::as_array) {
                for item in chats {
                    let chat = item.as_str().ok_or_else(|| gw_rpc_err("invalid", None, None, Some("chats")))?;
                    check_decimal_chat_id(&st, chat)?;
                }
            }
            Ok(json!({ "items": [] }))
        }
        "messages.send" => {
            if let Some(fault) = st.send_faults.pop_front() {
                return Err(fault_to_rpc_err(&fault));
            }
            let p: StrictMessagesSend = parse_strict(params)?;
            check_decimal_chat_id(&st, &p.chat)?;
            if !st.has_feature("outbound_rich.v1") && (p.thread.is_some() || p.reply_to.is_some()) {
                return Err(gw_rpc_err("invalid", None, None, Some("thread")));
            }
            validate_strict_outgoing(&st, &p.content, &p.mentions, false)?;
            check_idempotency_key(&p.idempotency_key)?;
            if let Some(exp) = p.expected_sender.as_deref()
                && exp != ME
            {
                return Err(gw_rpc_err("sender_changed", None, None, None));
            }
            let content = strict_content_to_wire(&p.content);
            let id = st.alloc_msg_id();
            let ts = st.alloc_ts();
            let msg = json!({
                "id": id,
                "om": format!("om_open_{id}"),
                "chat": p.chat,
                "thread": p.thread,
                "parent": p.reply_to,
                "sender": { "id": ME, "name": "Ada", "kind": "user" },
                "created_ms": ts,
                "content": content,
            });
            st.messages.insert(id.clone(), msg.clone());
            st.broadcast_change(json!({
                "kind": "message",
                "op": "upsert",
                "chat": p.chat,
                "mine": true,
                "at_ms": ts,
                "message": msg,
            }));
            Ok(msg)
        }
        "messages.reply" => {
            if let Some(fault) = st.send_faults.pop_front() {
                return Err(fault_to_rpc_err(&fault));
            }
            let p: StrictMessagesReply = parse_strict(params)?;
            if !st.has_feature("outbound_rich.v1") && (p.thread.is_some() || p.reply_to.is_some()) {
                return Err(gw_rpc_err("invalid", None, None, Some("thread")));
            }
            validate_strict_outgoing(&st, &p.content, &p.mentions, false)?;
            check_idempotency_key(&p.idempotency_key)?;
            if let Some(exp) = p.expected_sender.as_deref()
                && exp != ME
            {
                return Err(gw_rpc_err("sender_changed", None, None, None));
            }
            let msg_opt = (!p.message.is_empty()).then_some(p.message);
            if let (Some(m), Some(r)) = (msg_opt.as_deref(), p.reply_to.as_deref())
                && m != r
            {
                return Err(gw_rpc_err("invalid", None, None, Some("reply_to")));
            }
            let quote_param = p.reply_to.or(msg_opt);
            if quote_param.is_none() && p.thread.is_none() {
                return Err(gw_rpc_err("invalid", None, None, Some("message")));
            }
            let chat = quote_param
                .as_deref()
                .and_then(|id| st.messages.get(id))
                .and_then(|m| m["chat"].as_str())
                .or_else(|| {
                    p.thread.as_deref().and_then(|t| {
                        st.messages
                            .get(t)
                            .or_else(|| st.messages.values().find(|m| m["thread"].as_str() == Some(t)))
                            .and_then(|m| m["chat"].as_str())
                    })
                })
                .unwrap_or(SPACE_ID)
                .to_string();
            let parent_msg = quote_param.as_deref().and_then(|id| st.messages.get(id));
            let parent_thread = parent_msg.and_then(|m| m["thread"].as_str()).map(str::to_string);
            let parent_root = parent_msg.and_then(|m| m["root"].as_str()).map(str::to_string);
            let is_topic_chat =
                st.chats.get(&chat).and_then(|c| c.get("kind").and_then(Value::as_str)) == Some("topic");
            let in_thread = p.in_thread || p.thread.is_some() || parent_thread.is_some() || is_topic_chat;
            let root = p.thread.clone().or(parent_root).or(parent_thread).or_else(|| quote_param.clone());
            let thread = if in_thread {
                p.thread.or(root.clone()).or_else(|| quote_param.as_ref().map(|m| format!("th_{m}")))
            } else {
                None
            };
            let parent = quote_param;
            let content = strict_content_to_wire(&p.content);
            let id = st.alloc_msg_id();
            let ts = st.alloc_ts();
            let msg = json!({
                "id": id,
                "om": format!("om_open_{id}"),
                "chat": chat,
                "root": root,
                "thread": thread,
                "parent": parent,
                "sender": { "id": ME, "name": "Ada", "kind": "user" },
                "created_ms": ts,
                "content": content,
            });
            st.messages.insert(id.clone(), msg.clone());
            st.broadcast_change(json!({
                "kind": "message",
                "op": "upsert",
                "chat": chat,
                "mine": true,
                "at_ms": ts,
                "message": msg,
            }));
            Ok(msg)
        }
        "messages.edit" => {
            let p: StrictMessagesEdit = parse_strict(params)?;
            if !st.has_feature("outbound_rich.v1") && p.expected_sender.is_some() {
                return Err(gw_rpc_err("invalid", None, None, Some("expected_sender")));
            }
            validate_strict_outgoing(&st, &p.content, &p.mentions, true)?;
            if let Some(exp) = p.expected_sender.as_deref()
                && exp != ME
            {
                return Err(gw_rpc_err("sender_changed", None, None, None));
            }
            let edited_ms = st.alloc_ts();
            if !st.messages.contains_key(&p.message) {
                return Err(gw_rpc_err("not_found", None, None, None));
            }
            let new_content = strict_content_to_wire(&p.content);
            let msg = st.messages.get_mut(&p.message).unwrap();
            msg["content"] = new_content;
            msg["edited_ms"] = json!(edited_ms);
            Ok(msg.clone())
        }
        "messages.recall" => {
            let p: StrictMessagesRecall = parse_strict(params)?;
            let Some(msg) = st.messages.get_mut(&p.message) else {
                return Err(gw_rpc_err("not_found", None, None, None));
            };
            msg["recalled"] = json!(true);
            Ok(json!({}))
        }
        "reactions.add" => {
            let p: StrictReactionParams = parse_strict(params)?;
            if p.message.is_empty() || p.emoji.is_empty() {
                return Err(gw_rpc_err("invalid", None, None, Some("emoji")));
            }
            Ok(json!({ "reaction": p.emoji, "count": 1 }))
        }
        "reactions.remove" => {
            let p: StrictReactionParams = parse_strict(params)?;
            if p.message.is_empty() || p.emoji.is_empty() {
                return Err(gw_rpc_err("invalid", None, None, Some("emoji")));
            }
            Ok(json!({ "reaction": p.emoji, "count": 0 }))
        }
        "reactions.list" => {
            if !st.has_scope("messages.read") {
                return Err(gw_rpc_err("scope", None, None, None));
            }
            if let Some(fault) = st.reactions_list_faults.pop_front() {
                return Err(fault_to_rpc_err(&fault));
            }
            let p: StrictReactionsList = parse_strict(params)?;
            if p.messages.is_empty() || p.messages.len() > 100 {
                return Err(gw_rpc_err("invalid", None, None, Some("messages")));
            }
            let mut items = Vec::new();
            for id in p.messages {
                if id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(gw_rpc_err("invalid", None, None, Some("messages")));
                }
                if let Some(reactions) = st.reactions.get(&id).filter(|list| !list.is_empty()) {
                    items.push(json!({ "message": id, "reactions": reactions }));
                }
            }
            Ok(json!({ "items": items }))
        }
        "cred.revoke_self" => {
            st.revoked_self = true;
            Ok(json!({ "revoked": true }))
        }
        _ => Err(gw_rpc_err("unsupported", None, None, None)),
    }
}

async fn http_media_get(State(app): State<AppState>, AxumPath(key): AxumPath<String>, headers: HeaderMap) -> Response {
    if !check_auth(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let mut st = app.state.lock().await;
    st.media_get_requests.push(key.clone());
    match st.media.get(&key) {
        Some(item) => (StatusCode::OK, [("content-type", item.mime.clone())], item.bytes.clone()).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn http_media_upload(
    State(app): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    if !check_auth(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let mut st = app.state.lock().await;
    if let Some(fault) = st.upload_faults.pop_front() {
        let mut resp = (fault.status, axum::Json(fault.body)).into_response();
        if let Some(secs) = fault.retry_after_secs
            && let Ok(hv) = HeaderValue::from_str(&secs.to_string())
        {
            resp.headers_mut().insert(header::RETRY_AFTER, hv);
        }
        return resp;
    }
    if !st.has_scope("messages.send") {
        return (StatusCode::FORBIDDEN, axum::Json(gw_rpc_err("scope", None, None, None))).into_response();
    }
    let Some(name) = query.get("name").map(|s| s.trim()).filter(|s| !s.is_empty()) else {
        return (StatusCode::BAD_REQUEST, axum::Json(gw_rpc_err("invalid", None, None, Some("name")))).into_response();
    };
    if body.is_empty() {
        return (StatusCode::BAD_REQUEST, axum::Json(gw_rpc_err("invalid", None, None, Some("body")))).into_response();
    }
    let mime =
        headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("application/octet-stream").to_string();
    let is_image = mime.starts_with("image/");
    let idx = st.next_media;
    st.next_media += 1;
    let key = if is_image { format!("u.i.up_{idx}") } else { format!("u.f.up_{idx}") };
    let size = body.len() as u64;
    st.media.insert(key.clone(), StoredMedia { bytes: body.to_vec(), mime: mime.clone() });
    (
        StatusCode::OK,
        axum::Json(json!({
            "upload_ref": key,
            "kind": if is_image { "image" } else { "file" },
            "name": name,
            "size": size,
            "mime": mime,
        })),
    )
        .into_response()
}

/// Side-channel `ConformanceHarness` driving `MockGateway` with authentic `openlark-protocol` payloads.
pub struct GatewayHarness {
    gw: Arc<MockGateway>,
}

fn content_to_gw_payload(content: &MessageContent) -> (Value, Vec<Value>) {
    if let Some(ContentBlock::Card { card }) = content.blocks.first() {
        let title = card.header.as_ref().map(|h| h.title.clone());
        let raw_header = card.header.as_ref().map(|h| {
            json!({
                "title": { "tag": "plain_text", "content": h.title },
                "subtitle": h.subtitle.as_ref().map(|s| json!({ "tag": "plain_text", "content": s })),
                "template": match h.tone {
                    steve_channel_api::CardTone::Danger => "red",
                    steve_channel_api::CardTone::Warn => "orange",
                    steve_channel_api::CardTone::Success => "green",
                    steve_channel_api::CardTone::Info => "blue",
                    steve_channel_api::CardTone::Neutral => "grey",
                }
            })
        });
        let md = card
            .body
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Paragraph { inlines } => Some(
                    inlines
                        .iter()
                        .filter_map(|n| match n {
                            InlineNode::Text { text } => Some(text.as_str()),
                            _ => None,
                        })
                        .collect::<String>(),
                ),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        let summary = title.clone().unwrap_or_else(|| md.clone());
        let mut actions = serde_json::Map::new();
        for (idx, act) in card.actions.iter().enumerate() {
            if let steve_channel_api::CardAction::Link { url, .. } = act {
                actions.insert(format!("act_{idx}"), json!({ "method": "open_url", "url": url }));
            }
        }
        return (
            json!({
                "type": "card",
                "title": title,
                "markdown": md,
                "summary": summary,
                "raw": {
                    "schema": "2.0",
                    "header": raw_header,
                    "body": { "elements": [{ "tag": "markdown", "content": md }] }
                },
                "schema": "2.0",
                "actions": actions,
            }),
            Vec::new(),
        );
    }

    if let Some(ContentBlock::Unsupported { unsupported }) = content.blocks.first() {
        let summary = match (unsupported.title.as_deref(), unsupported.summary.as_deref()) {
            (Some(t), Some(s)) => format!("{t}: {s}"),
            (Some(t), None) => t.to_string(),
            (None, Some(s)) => s.to_string(),
            (None, None) => unsupported.platform_type.clone(),
        };
        return (
            json!({
                "type": "other",
                "lark_type": unsupported.platform_type,
                "summary": summary,
            }),
            Vec::new(),
        );
    }

    let atts = content.attachments();
    if !atts.is_empty() {
        let attachments: Vec<Value> = atts
            .iter()
            .map(|a| {
                json!({
                    "ref": a.asset_id.as_str(),
                    "type": a.kind.code(),
                    "name": a.name,
                    "mime": a.mime,
                    "size": a.size_bytes,
                    "width": a.width,
                    "height": a.height,
                })
            })
            .collect();
        return (
            json!({
                "type": "post",
                "markdown": content.plain_fallback,
                "attachments": attachments,
            }),
            Vec::new(),
        );
    }

    // Emit authentic `openlark-protocol` `@Name` + `mentions: [{ user, name }]`.
    let mut mentions = Vec::new();
    let mut text = String::new();
    let mut has_mention = false;
    for block in &content.blocks {
        if let ContentBlock::Paragraph { inlines } = block {
            for node in inlines {
                match node {
                    InlineNode::Text { text: t } => text.push_str(t),
                    InlineNode::Mention { target: MentionTarget::User { principal, .. } } => {
                        has_mention = true;
                        let label = principal.readable_label().to_string();
                        mentions.push(json!({
                            "user": principal.id.as_str(),
                            "name": label,
                        }));
                        text.push('@');
                        text.push_str(&label);
                    }
                    _ => {}
                }
            }
        }
    }
    if has_mention {
        return (json!({ "type": "text", "text": text }), mentions);
    }
    (json!({ "type": "text", "text": content.plain_fallback }), Vec::new())
}

impl GatewayHarness {
    /// Inject a plain main-timeline peer quote reply carrying `root` + `parent` with `thread = null`.
    pub async fn inject_peer_quote_reply(
        &self,
        space_id: &RemoteSpaceId,
        content: MessageContent,
        root_id: &str,
        parent_id: &str,
    ) -> MessageLocator {
        let mut st = self.gw.state.lock().await;
        let gw_chat = resolve_gateway_chat_id(&st, space_id.as_str());
        let id = st.alloc_msg_id();
        let ts = st.alloc_ts();
        let (gw_content, mentions) = content_to_gw_payload(&content);
        let msg = json!({
            "id": id,
            "chat": gw_chat,
            "root": root_id,
            "thread": Value::Null,
            "parent": parent_id,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": ts,
            "content": gw_content,
            "mentions": mentions,
        });
        st.messages.insert(id.clone(), msg.clone());
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": gw_chat,
            "mine": false,
            "at_ms": ts,
            "message": msg,
        }));
        MessageLocator::from_source(space_id.clone(), id)
    }
}

#[async_trait]
impl ConformanceHarness for GatewayHarness {
    async fn inject_peer_message(
        &self,
        space_id: &RemoteSpaceId,
        content: MessageContent,
        thread_id: Option<ThreadId>,
        reply_to: Option<MessageLocator>,
    ) -> MessageLocator {
        let mut st = self.gw.state.lock().await;
        let gw_chat = resolve_gateway_chat_id(&st, space_id.as_str());
        let id = st.alloc_msg_id();
        let ts = st.alloc_ts();
        let (gw_content, mentions) = content_to_gw_payload(&content);
        let root = thread_id.as_ref().map(|t| t.as_str().to_string());
        let parent = reply_to.and_then(|l| l.source_id.map(|s| s.as_str().to_string()));
        let msg = json!({
            "id": id,
            "chat": gw_chat,
            "root": root,
            "thread": thread_id.map(|t| t.as_str().to_string()),
            "parent": parent,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": ts,
            "content": gw_content,
            "mentions": mentions,
        });
        st.messages.insert(id.clone(), msg.clone());
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": gw_chat,
            "mine": false,
            "at_ms": ts,
            "message": msg,
        }));
        MessageLocator::from_source(space_id.clone(), id)
    }

    async fn inject_self_manual_message(&self, space_id: &RemoteSpaceId, content: MessageContent) -> MessageLocator {
        let mut st = self.gw.state.lock().await;
        let gw_chat = resolve_gateway_chat_id(&st, space_id.as_str());
        let id = st.alloc_msg_id();
        let ts = st.alloc_ts();
        let (gw_content, mentions) = content_to_gw_payload(&content);
        let msg = json!({
            "id": id,
            "chat": gw_chat,
            "sender": { "id": ME, "name": "Ada", "kind": "user" },
            "created_ms": ts,
            "content": gw_content,
            "mentions": mentions,
        });
        st.messages.insert(id.clone(), msg.clone());
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": gw_chat,
            "mine": true,
            "at_ms": ts,
            "message": msg,
        }));
        MessageLocator::from_source(space_id.clone(), id)
    }

    async fn inject_peer_edit(&self, target: MessageLocator, new_content: MessageContent) {
        let mut st = self.gw.state.lock().await;
        let gw_chat = resolve_gateway_chat_id(&st, target.space_id.as_str());
        let ts = st.alloc_ts();
        let id = target.source_id.as_ref().map(|s| s.as_str().to_string()).unwrap_or_default();
        let msg = json!({
            "id": id,
            "chat": gw_chat,
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": ts - 10,
            "edited_ms": ts,
            "content": { "type": "text", "text": new_content.plain_fallback },
        });
        st.messages.insert(id, msg.clone());
        st.broadcast_change(json!({
            "kind": "message",
            "op": "update",
            "chat": gw_chat,
            "mine": false,
            "at_ms": ts,
            "edited_ms": ts,
            "message": msg,
        }));
    }

    async fn inject_peer_delete(&self, target: MessageLocator, _reason: DeleteReason) {
        let mut st = self.gw.state.lock().await;
        let gw_chat = resolve_gateway_chat_id(&st, target.space_id.as_str());
        let ts = st.alloc_ts();
        let id = target.source_id.as_ref().map(|s| s.as_str().to_string()).unwrap_or_default();
        st.broadcast_change(json!({
            "kind": "message",
            "op": "recall",
            "chat": gw_chat,
            "message_id": id,
            "mine": false,
            "at_ms": ts,
        }));
    }

    async fn inject_system_notice(&self, event: SystemNoticeEvent) -> bool {
        let mut st = self.gw.state.lock().await;
        let gw_chat = resolve_gateway_chat_id(&st, event.space_id.as_str());
        let id = st.alloc_msg_id();
        let ts = st.alloc_ts();
        let system_type: Option<i32> = match event.notice_kind {
            SystemNoticeKind::SpaceRenamed => Some(1),
            SystemNoticeKind::MemberJoined => Some(7),
            SystemNoticeKind::CallActivity => Some(96),
            _ => None,
        };
        let mut content = json!({ "type": "system", "text": event.content.plain_fallback });
        if let Some(code) = system_type {
            content["system_type"] = json!(code);
        }
        let msg = json!({
            "id": id,
            "chat": gw_chat,
            "sender": { "id": "0", "kind": "system" },
            "created_ms": ts,
            "content": content,
        });
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": gw_chat,
            "at_ms": ts,
            "message": msg,
        }));
        true
    }

    async fn inject_reaction(
        &self,
        target: MessageLocator,
        emoji: EmojiRef,
        op: ReactionOp,
        self_manual: bool,
    ) -> bool {
        let lark_key =
            steve_plugin_openlark::emoji::reaction_value_to_lark_key(&steve_channel_api::ReactionValue::Emoji {
                emoji,
            })
            .unwrap_or_else(|_| "OnIt".to_string());
        let mut st = self.gw.state.lock().await;
        let gw_chat = resolve_gateway_chat_id(&st, target.space_id.as_str());
        let ts = st.alloc_ts();
        let actor = if self_manual {
            json!({ "id": ME, "name": "Ada", "kind": "user" })
        } else {
            json!({ "id": PEER, "name": "Bob", "kind": "user" })
        };
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": if op == ReactionOp::Add { "upsert" } else { "delete" },
            "chat": gw_chat,
            "message_id": target.source_id.as_ref().map(|s| s.as_str()).unwrap_or(""),
            "mine": self_manual,
            "at_ms": ts,
            "reaction": {
                "action": if op == ReactionOp::Add { "add" } else { "remove" },
                "emoji": lark_key,
                "user": actor,
                "at_ms": ts,
                "mine": self_manual,
                "auto": false,
            },
        }));
        true
    }

    async fn mark_cursor_too_old(&self, _sync_token: SyncCursor) -> bool {
        // Real `openlark-protocol` has no `cursor_expired` push kind.
        false
    }

    async fn inject_stream_gap(
        &self,
        _reason: StreamGapReason,
        affected_spaces: GapScope,
        _from_ms: TimestampMs,
        to_ms: TimestampMs,
    ) -> bool {
        let mut st = self.gw.state.lock().await;
        let chats: Vec<String> = match affected_spaces {
            GapScope::All => Vec::new(),
            GapScope::List { spaces } => spaces.into_iter().map(|s| resolve_gateway_chat_id(&st, s.as_str())).collect(),
        };
        st.broadcast_change(json!({
            "kind": "gap",
            "from": 0,
            "to": 0,
            "chats": chats,
            "at_ms": to_ms.as_i64(),
        }));
        true
    }

    async fn fail_next_send_with(&self, error: ChannelError) -> bool {
        let fault = match error.code {
            ChannelErrorCode::RateLimited => {
                let retry_after_ms = match error.detail {
                    ErrorDetail::RateLimited { retry_after_ms } => retry_after_ms,
                    _ => None,
                };
                GatewayFault { code: "rate_limited".into(), retry_after_ms, ..GatewayFault::default() }
            }
            ChannelErrorCode::UpstreamUnavailable => {
                GatewayFault { code: "upstream".into(), ..GatewayFault::default() }
            }
            ChannelErrorCode::PermissionDenied => match error.detail {
                // Real `openlark-protocol::ErrorCode::Scope` carries no scope string on the wire;
                // `messages.send` maps it to the gateway's own `"messages.send"` scope.
                ErrorDetail::MissingScope { scope_code } if scope_code == "messages.send" => {
                    GatewayFault { code: "scope".into(), ..GatewayFault::default() }
                }
                _ => return false,
            },
            ChannelErrorCode::TargetForbidden => GatewayFault { code: "forbidden".into(), ..GatewayFault::default() },
            _ => return false,
        };
        self.gw.state.lock().await.send_faults.push_back(fault);
        true
    }

    async fn set_auth_and_write_policy(
        &self,
        auth_state: AuthState,
        write_policy: WritePolicy,
        reason_code: Option<String>,
    ) -> bool {
        let wait_subscribe = {
            let mut st = self.gw.state.lock().await;
            if st.saved_scopes.is_none() {
                st.saved_scopes = Some(st.scopes.clone());
                st.saved_write_mode = Some(st.write_mode.clone());
            }
            let base_scopes = st.saved_scopes.clone().unwrap_or_default();
            match auth_state {
                AuthState::Ready => {
                    st.session = "ok".to_string();
                    st.upstream = Some(json!({ "status": "ok" }));
                }
                AuthState::Degraded => {
                    st.session = "ok".to_string();
                    st.upstream = Some(json!({ "status": "degraded", "reason": reason_code }));
                }
                AuthState::AuthRequired => {
                    st.session = "expired".to_string();
                    st.upstream = Some(json!({ "status": "down", "reason": reason_code }));
                }
                AuthState::Locked => {
                    st.session = "locked".to_string();
                    st.upstream = Some(json!({ "status": "down", "reason": reason_code }));
                }
            }
            match write_policy {
                WritePolicy::Allowed => {
                    st.scopes = base_scopes;
                    if !st.has_scope("messages.send") {
                        st.scopes.push("messages.send".to_string());
                    }
                    st.write_mode = Some("open".to_string());
                }
                WritePolicy::Restricted => {
                    st.scopes = base_scopes;
                    if !st.has_scope("messages.send") {
                        st.scopes.push("messages.send".to_string());
                    }
                    st.write_mode = Some("self".to_string());
                }
                WritePolicy::Forbidden => {
                    st.scopes = base_scopes
                        .into_iter()
                        .filter(|s| !matches!(s.as_str(), "messages.send" | "messages.recall" | "reactions.write"))
                        .collect();
                    st.write_mode = None;
                }
            }
            st.session == "ok" && st.has_feature("changes.v1") && st.has_scope("messages.read")
        };

        let prev_hello = self.gw.current_hello_gen();
        let prev_sub = self.gw.current_subscribe_gen();
        self.gw.drop_active_connections();
        if wait_subscribe {
            self.gw.wait_for_subscribe_gen(prev_sub).await;
        } else {
            self.gw.wait_for_hello_gen(prev_hello).await;
        }
        true
    }

    async fn seed_forward(&self, _expand_ref: ForwardExpandRef, _bundle: ForwardedBundle) -> bool {
        // Real `openlark-gateway` has no `messages.expand_forward` RPC.
        false
    }

    async fn inject_interaction(&self, _event: InteractionEvent) -> bool {
        // Real `openlark-gateway` operates in delegated user mode with no card callback events.
        false
    }

    async fn mark_interaction_expired(&self, _id: InteractionId, _deadline_ms: u32, _elapsed_ms: u64) -> bool {
        false
    }
}

static COUNTER: AtomicU64 = AtomicU64::new(1);

pub fn unique_socket_path(dir: &std::path::Path) -> std::path::PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    dir.join(format!("openlark-{n}.sock"))
}
