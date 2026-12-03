//! Hermetic in-process mock `openlark-gateway` (`openlark/0`) + `ConformanceHarness`
//! using 100% synthetic mock data (zero network or real Feishu dependencies).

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
use axum::http::{HeaderMap, StatusCode};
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
use tokio::sync::{Mutex, mpsc};
use zeroize::Zeroizing;

pub const GW_TOKEN: &str = "olk_mock_gateway_token_0123456789";
pub const HUB_TOKEN: &str = "hub_mock_channel_v2_token_0123456789";
pub const ME: &str = "u_self_100";
pub const PEER: &str = "u_peer_200";
pub const MANAGER: &str = "u_mgr_050";
pub const TENANT_ID: &str = "acme";
pub const TENANT_NAME: &str = "Acme Labs";
pub const SPACE_ID: &str = "chat_eng_1";

#[derive(Clone)]
pub struct StoredMedia {
    pub bytes: Vec<u8>,
    pub mime: String,
}

#[derive(Clone)]
pub struct GatewayFault {
    pub code: String,
    pub retry_after_ms: Option<u64>,
    pub scope: Option<String>,
}

pub struct GatewayState {
    pub self_kind: String,
    pub tenant_id: String,
    pub tenant_name: Option<String>,
    pub tenant_kind: Option<String>,
    pub tenant_tag: Option<i32>,
    pub self_enterprise_email: Option<String>,
    pub features: Vec<String>,
    pub scopes: Vec<String>,
    pub write_mode: Option<String>,
    pub session: String,
    pub chats: HashMap<String, Value>,
    pub members: HashMap<String, Vec<Value>>,
    /// Optional override for `chats.members` `complete` field (tests fail-closed `None` handling).
    pub members_complete_override: Option<Option<bool>>,
    pub org_departments: Vec<Value>,
    pub org_people: HashMap<String, Value>,
    pub org_dept_members: HashMap<String, Vec<Value>>,
    pub messages: HashMap<String, Value>,
    pub cards: HashMap<String, Value>,
    pub interaction_acks: Vec<(String, Value)>,
    pub forwards: HashMap<String, Value>,
    pub media: HashMap<String, StoredMedia>,
    pub custom_rpc: HashMap<String, Value>,
    pub rpc_calls: Vec<(String, Value)>,
    pub send_faults: VecDeque<GatewayFault>,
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
            "forward_expand.v1",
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
        chats.insert(
            SPACE_ID.to_string(),
            json!({
                "id": SPACE_ID,
                "oc": "oc_eng_shared_1",
                "kind": "group",
                "name": "Engineering",
                "external": false,
                "member_count": 3,
                "human_member_count": 2,
                "bot_member_count": 1,
            }),
        );
        let mut members = HashMap::new();
        members.insert(
            SPACE_ID.to_string(),
            vec![
                json!({"id": ME, "name": "Ada", "kind": "user", "role": "owner", "union_id": "on_self_100", "enterprise_email": "ada@acme.example"}),
                json!({"id": PEER, "name": "Bob", "kind": "user", "role": "member"}),
                json!({"id": "bot_ci", "name": "CI Bot", "kind": "bot", "role": "bot"}),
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
            "title": "VP Engineering",
            "department_chain": [dept_eng.clone()],
            "active": true
        });
        let p_me = json!({
            "id": ME,
            "name": "Ada",
            "kind": "user",
            "union_id": "on_self_100",
            "enterprise_email": "ada@acme.example",
            "tenant_id": TENANT_ID,
            "title": "Staff Engineer",
            "manager_id": MANAGER,
            "department_chain": [dept_eng.clone(), dept_plat.clone()],
            "active": true
        });
        let p_peer = json!({
            "id": PEER,
            "name": "Bob",
            "kind": "user",
            "union_id": "on_peer_200",
            "enterprise_email": "bob@acme.example",
            "tenant_id": TENANT_ID,
            "title": "Senior Engineer",
            "manager_id": ME,
            "department_chain": [dept_eng.clone(), dept_plat.clone()],
            "active": true
        });
        let mut org_people = HashMap::new();
        org_people.insert(MANAGER.to_string(), p_mgr.clone());
        org_people.insert(ME.to_string(), p_me.clone());
        org_people.insert(PEER.to_string(), p_peer.clone());

        let mut org_dept_members = HashMap::new();
        org_dept_members.insert("dept_eng".to_string(), vec![p_mgr, p_me.clone()]);
        org_dept_members.insert("dept_platform".to_string(), vec![p_me, p_peer]);

        Self {
            self_kind: "user".to_string(),
            tenant_id: TENANT_ID.to_string(),
            tenant_name: Some(TENANT_NAME.to_string()),
            tenant_kind: None,
            tenant_tag: Some(0),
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
            chats,
            members,
            members_complete_override: None,
            org_departments,
            org_people,
            org_dept_members,
            messages: HashMap::new(),
            cards: HashMap::new(),
            interaction_acks: Vec::new(),
            forwards: HashMap::new(),
            media: HashMap::new(),
            custom_rpc: HashMap::new(),
            rpc_calls: Vec::new(),
            send_faults: VecDeque::new(),
            revoked_self: false,
            subscribers: Vec::new(),
            next_msg: 1,
            next_seq: 1,
            next_media: 1,
            next_ts: TimestampMs::now_utc().as_i64(),
        }
    }

    /// Mimics a Feishu App Bot account (`kind = "bot"`, `cards.v1`, `interactions.v1`, full `LiveTurn`).
    pub fn bot() -> Self {
        let mut s = Self::full();
        s.self_kind = "bot".to_string();
        s.features.push("cards.v1".to_string());
        s.features.push("interactions.v1".to_string());
        s
    }

    /// Mimics a Feishu personal / individual account (`tenant_tag = 2`, no corporate org directory).
    pub fn personal() -> Self {
        let mut s = Self::full();
        s.tenant_id = "indiv-personal-1".to_string();
        s.tenant_name = Some("Ada's Personal Space".to_string());
        s.tenant_kind = None;
        s.tenant_tag = Some(2);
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
}

pub struct MockGateway {
    pub addr: SocketAddr,
    pub state: Arc<Mutex<GatewayState>>,
    connections: Arc<AtomicUsize>,
    _task: tokio::task::JoinHandle<()>,
}

impl MockGateway {
    pub async fn start(initial: GatewayState) -> Arc<Self> {
        let state = Arc::new(Mutex::new(initial));
        let connections = Arc::new(AtomicUsize::new(0));
        let app_state = AppState { state: state.clone(), connections: connections.clone() };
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
        Arc::new(Self { addr, state, connections, _task: task })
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
                reconnect_min: Duration::from_millis(50),
                reconnect_max: Duration::from_millis(200),
                hello_wait: Duration::from_secs(5),
                gateway_idle: Duration::from_secs(60),
            },
            enabled_capabilities: None,
        }
    }

    pub fn connection_count(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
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
}

fn check_auth(headers: &HeaderMap) -> bool {
    headers.get("authorization").and_then(|v| v.to_str().ok()).is_some_and(|v| v == format!("Bearer {GW_TOKEN}"))
}

async fn ws_agent(State(app): State<AppState>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    if !check_auth(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    app.connections.fetch_add(1, Ordering::SeqCst);
    ws.on_upgrade(move |socket| serve_ws(socket, app.state))
}

async fn serve_ws(socket: WebSocket, state: Arc<Mutex<GatewayState>>) {
    let (mut sink, mut stream) = socket.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Value>();
    let writer = tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            if sink.send(WsMsg::Text(frame.to_string().into())).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(msg)) = stream.next().await {
        let WsMsg::Text(txt) = msg else { continue };
        let Ok(req) = serde_json::from_str::<Value>(&txt) else { continue };
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        let method = req.get("method").and_then(Value::as_str).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

        let reply = handle_rpc(&state, method, params, &out_tx).await;
        let frame = match reply {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err(err) => json!({ "jsonrpc": "2.0", "id": id, "error": err }),
        };
        if out_tx.send(frame).is_err() {
            break;
        }
    }
    writer.abort();
}

fn gw_rpc_err(code: &str, retry_after_ms: Option<u64>, scope: Option<&str>) -> Value {
    let mut data = serde_json::Map::new();
    data.insert("code".into(), json!(code));
    if let Some(ms) = retry_after_ms {
        data.insert("retry_after_ms".into(), json!(ms));
    }
    if let Some(sc) = scope {
        data.insert("scope".into(), json!(sc));
    }
    json!({ "code": -32000, "message": code, "data": data })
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
pub struct StrictBotCardSend {
    pub chat: String,
    #[serde(default)]
    pub thread: Option<String>,
    #[serde(default)]
    pub reply_to: Option<String>,
    pub card: Value,
    pub msg_type: String,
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
pub struct StrictBotCardReply {
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub in_thread: bool,
    #[serde(default)]
    pub thread: Option<String>,
    #[serde(default)]
    pub reply_to: Option<String>,
    pub card: Value,
    pub msg_type: String,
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
pub struct StrictBotCardEdit {
    pub message: String,
    pub card: Value,
    pub msg_type: String,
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
    content: &StrictOutboundContent,
    mentions: &[StrictMention],
    edit_only: bool,
) -> Result<(), Value> {
    match content {
        StrictOutboundContent::Text { text } => {
            if text.is_empty() {
                return Err(gw_rpc_err("invalid", None, None));
            }
        }
        StrictOutboundContent::Post { markdown, attachments, .. } => {
            if markdown.is_empty() || !attachments.is_empty() {
                return Err(gw_rpc_err("invalid", None, None));
            }
        }
        StrictOutboundContent::Image { .. } | StrictOutboundContent::File { .. } => {
            if edit_only || !mentions.is_empty() {
                return Err(gw_rpc_err("invalid", None, None));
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
        return Err(gw_rpc_err("invalid", None, None));
    }
    Ok(())
}

async fn handle_rpc(
    state: &Arc<Mutex<GatewayState>>,
    method: &str,
    params: Value,
    out_tx: &mpsc::UnboundedSender<Value>,
) -> Result<Value, Value> {
    let mut st = state.lock().await;
    st.rpc_calls.push((method.to_string(), params.clone()));

    if let Some(custom) = st.custom_rpc.get(method).cloned() {
        return Ok(custom);
    }

    match method {
        "hello" => Ok(json!({
            "protocol": "openlark/0",
            "account": {
                "user": {
                    "id": ME,
                    "name": "Ada",
                    "union_id": "on_self_100",
                    "enterprise_email": st.self_enterprise_email,
                    "kind": st.self_kind,
                },
                "tenant": {
                    "id": st.tenant_id,
                    "name": st.tenant_name,
                    "kind": st.tenant_kind,
                    "tenant_tag": st.tenant_tag,
                },
                "session": st.session,
            },
            "scopes": st.scopes,
            "features": st.features,
            "write_mode": st.write_mode,
        })),
        "me.get" => Ok(json!({
            "user": {
                "id": ME,
                "name": "Ada",
                "union_id": "on_self_100",
                "enterprise_email": st.self_enterprise_email,
                "kind": st.self_kind,
            },
            "tenant": {
                "id": st.tenant_id,
                "name": st.tenant_name,
                "kind": st.tenant_kind,
                "tenant_tag": st.tenant_tag,
            },
        })),
        "push.status" => Ok(json!({ "connected": true })),
        "changes.subscribe" => {
            let p: StrictChangesSubscribe = parse_strict(params)?;
            if p.after.is_some() && p.from_head {
                return Err(gw_rpc_err("invalid", None, None));
            }
            st.subscribers.push(out_tx.clone());
            let head = st.next_seq.saturating_sub(1);
            Ok(json!({ "after": head, "head": head, "earliest": 1 }))
        }
        "chats.get" => {
            let p: StrictChatsGet = parse_strict(params)?;
            st.chats.get(&p.chat).cloned().ok_or_else(|| gw_rpc_err("not_found", None, None))
        }
        "chats.list" => {
            let p: StrictChatsList = parse_strict(params)?;
            if p.limit.is_some_and(|l| l == 0 || l > 100) {
                return Err(gw_rpc_err("invalid", None, None));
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
            if p.limit.is_some_and(|l| l == 0 || l > 200) {
                return Err(gw_rpc_err("invalid", None, None));
            }
            let all = st.members.get(&p.chat).cloned().ok_or_else(|| gw_rpc_err("not_found", None, None))?;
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
            let person = st.org_people.get(&p.user).cloned().ok_or_else(|| gw_rpc_err("not_found", None, None))?;
            let manager = person.get("manager_id").cloned().unwrap_or(Value::Null);
            let chain = person.get("department_chain").cloned().unwrap_or_else(|| json!([]));
            Ok(json!({
                "person": person,
                "profile": "ok",
                "manager": manager,
                "title": person.get("title").cloned().unwrap_or(Value::Null),
                "departments": { "state": "ok", "paths": [{ "accessible": true, "nodes": chain }] }
            }))
        }
        "people.search" => {
            let p: StrictPeopleSearch = parse_strict(params)?;
            if p.limit.is_some_and(|l| l == 0 || l > 50) {
                return Err(gw_rpc_err("invalid", None, None));
            }
            let q = p.query.to_ascii_lowercase();
            let limit = p.limit.unwrap_or(20) as usize;
            let mut items: Vec<Value> = st
                .org_people
                .values()
                .filter(|person| {
                    person.get("name").and_then(Value::as_str).is_some_and(|n| n.to_ascii_lowercase().contains(&q))
                        || person
                            .get("title")
                            .and_then(Value::as_str)
                            .is_some_and(|t| t.to_ascii_lowercase().contains(&q))
                })
                .map(|person| json!({ "user": person }))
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
                return Err(gw_rpc_err("invalid", None, None));
            }
            let sub_departments: Vec<Value> = st
                .org_departments
                .iter()
                .filter(|d| {
                    d.get("parent").or_else(|| d.get("parent_id")).and_then(Value::as_str)
                        == Some(p.department.as_str())
                })
                .cloned()
                .collect();
            let members = st.org_dept_members.get(&p.department).cloned().unwrap_or_default();
            let dept = st
                .org_departments
                .iter()
                .find(|d| d.get("id").and_then(Value::as_str) == Some(p.department.as_str()))
                .cloned()
                .unwrap_or_else(|| json!({ "id": p.department }));
            Ok(json!({
                "state": "ok",
                "department": dept,
                "sub_departments": sub_departments,
                "members": members
            }))
        }
        "org.report_line" => {
            let p: StrictUserParams = parse_strict(params)?;
            let mut chain = Vec::new();
            let mut cur = st
                .org_people
                .get(&p.user)
                .and_then(|person| person.get("manager_id"))
                .and_then(Value::as_str)
                .map(str::to_string);
            while let Some(mid) = cur {
                if let Some(mgr) = st.org_people.get(&mid) {
                    chain.push(json!({ "person": mgr }));
                    cur = mgr.get("manager_id").and_then(Value::as_str).map(str::to_string);
                } else {
                    break;
                }
            }
            Ok(json!({ "state": if chain.is_empty() { "empty" } else { "ok" }, "chain": chain }))
        }
        "org.reports" => {
            let p: StrictOrgReports = parse_strict(params)?;
            let mut items: Vec<Value> = st
                .org_people
                .values()
                .filter(|person| person.get("manager_id").and_then(Value::as_str) == Some(p.user.as_str()))
                .map(|person| json!({ "person": person, "kind": "direct" }))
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
            let p: StrictMessagesGet = parse_strict(params)?;
            st.messages.get(&p.message).cloned().ok_or_else(|| gw_rpc_err("not_found", None, None))
        }
        "messages.history" => {
            let p: StrictMessagesHistory = parse_strict(params)?;
            if p.limit.is_some_and(|l| l == 0 || l > 100) {
                return Err(gw_rpc_err("invalid", None, None));
            }
            let mode_count =
                usize::from(p.before.is_some()) + usize::from(p.after.is_some()) + usize::from(p.at_ms.is_some());
            if mode_count > 1 || (p.at_direction.is_some() && p.at_ms.is_none()) || p.at_ms.is_some_and(|ms| ms < 0) {
                return Err(gw_rpc_err("invalid", None, None));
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
                    .ok_or_else(|| gw_rpc_err("invalid", None, None))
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
        "messages.expand_forward" => {
            let key = params.get("expand_ref").and_then(Value::as_str).unwrap_or("");
            st.forwards.get(key).cloned().ok_or_else(|| gw_rpc_err("not_found", None, None))
        }
        "search.messages" => {
            let q = params.get("query").and_then(Value::as_str).unwrap_or("").to_ascii_lowercase();
            let chat = params.get("chat").and_then(Value::as_str);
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
        "messages.send" => {
            if let Some(fault) = st.send_faults.pop_front() {
                return Err(gw_rpc_err(&fault.code, fault.retry_after_ms, fault.scope.as_deref()));
            }
            let is_card = params.get("card").is_some();
            let (chat, thread, parent, content, card_val, expected_sender, idempotency_key) = if is_card {
                let p: StrictBotCardSend = parse_strict(params)?;
                let summary = p
                    .card
                    .get("config")
                    .and_then(|c| c.get("summary"))
                    .and_then(|s| s.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or("Interactive card")
                    .to_string();
                let title = p
                    .card
                    .get("header")
                    .and_then(|h| h.get("title"))
                    .and_then(|t| t.get("content"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let content = json!({
                    "type": "card",
                    "title": title,
                    "markdown": summary,
                    "summary": summary,
                    "raw": p.card,
                    "schema": "2.0",
                    "actions": {}
                });
                (p.chat, p.thread, p.reply_to, content, Some(p.card), p.expected_sender, p.idempotency_key)
            } else {
                let p: StrictMessagesSend = parse_strict(params)?;
                validate_strict_outgoing(&p.content, &p.mentions, false)?;
                (
                    p.chat,
                    p.thread,
                    p.reply_to,
                    strict_content_to_wire(&p.content),
                    None,
                    p.expected_sender,
                    p.idempotency_key,
                )
            };
            check_idempotency_key(&idempotency_key)?;
            if let Some(exp) = expected_sender.as_deref()
                && exp != ME
            {
                return Err(gw_rpc_err("sender_changed", None, None));
            }
            let id = st.alloc_msg_id();
            let ts = st.alloc_ts();
            if let Some(card) = card_val {
                st.cards.insert(id.clone(), card);
            }
            let msg = json!({
                "id": id,
                "om": format!("om_open_{id}"),
                "chat": chat,
                "thread": thread,
                "parent": parent,
                "sender": { "id": ME, "name": "Ada", "kind": st.self_kind },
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
        "messages.reply" => {
            if let Some(fault) = st.send_faults.pop_front() {
                return Err(gw_rpc_err(&fault.code, fault.retry_after_ms, fault.scope.as_deref()));
            }
            let is_card = params.get("card").is_some();
            let (
                msg_param,
                in_thread,
                thread_param,
                reply_to_param,
                content,
                card_val,
                expected_sender,
                idempotency_key,
            ) = if is_card {
                let p: StrictBotCardReply = parse_strict(params)?;
                let summary = p
                    .card
                    .get("config")
                    .and_then(|c| c.get("summary"))
                    .and_then(|s| s.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or("Interactive card")
                    .to_string();
                let content = json!({
                    "type": "card",
                    "markdown": summary,
                    "summary": summary,
                    "raw": p.card,
                    "schema": "2.0",
                    "actions": {}
                });
                (
                    p.message,
                    p.in_thread,
                    p.thread,
                    p.reply_to,
                    content,
                    Some(p.card),
                    p.expected_sender,
                    p.idempotency_key,
                )
            } else {
                let p: StrictMessagesReply = parse_strict(params)?;
                validate_strict_outgoing(&p.content, &p.mentions, false)?;
                (
                    p.message,
                    p.in_thread,
                    p.thread,
                    p.reply_to,
                    strict_content_to_wire(&p.content),
                    None,
                    p.expected_sender,
                    p.idempotency_key,
                )
            };
            check_idempotency_key(&idempotency_key)?;
            if let Some(exp) = expected_sender.as_deref()
                && exp != ME
            {
                return Err(gw_rpc_err("sender_changed", None, None));
            }
            let msg_opt = (!msg_param.is_empty()).then_some(msg_param);
            if let (Some(m), Some(r)) = (msg_opt.as_deref(), reply_to_param.as_deref())
                && m != r
            {
                return Err(gw_rpc_err("invalid", None, None));
            }
            let quote_param = reply_to_param.or(msg_opt);
            if quote_param.is_none() && thread_param.is_none() {
                return Err(gw_rpc_err("invalid", None, None));
            }
            let chat = quote_param
                .as_deref()
                .and_then(|id| st.messages.get(id))
                .and_then(|m| m["chat"].as_str())
                .or_else(|| {
                    thread_param.as_deref().and_then(|t| {
                        st.messages
                            .get(t)
                            .or_else(|| st.messages.values().find(|m| m["thread"].as_str() == Some(t)))
                            .and_then(|m| m["chat"].as_str())
                    })
                })
                .unwrap_or(SPACE_ID)
                .to_string();
            let thread =
                thread_param.or_else(|| if in_thread { quote_param.as_ref().map(|m| format!("th_{m}")) } else { None });
            let parent = quote_param;
            let id = st.alloc_msg_id();
            let ts = st.alloc_ts();
            if let Some(card) = card_val {
                st.cards.insert(id.clone(), card);
            }
            let msg = json!({
                "id": id,
                "om": format!("om_open_{id}"),
                "chat": chat,
                "thread": thread,
                "parent": parent,
                "sender": { "id": ME, "name": "Ada", "kind": st.self_kind },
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
            let is_card = params.get("card").is_some();
            let (id, new_content, card_val, expected_sender) = if is_card {
                let p: StrictBotCardEdit = parse_strict(params)?;
                let summary = p
                    .card
                    .get("config")
                    .and_then(|c| c.get("summary"))
                    .and_then(|s| s.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or("Interactive card")
                    .to_string();
                let content = json!({
                    "type": "card",
                    "markdown": summary,
                    "summary": summary,
                    "raw": p.card,
                    "schema": "2.0",
                    "actions": {}
                });
                (p.message, content, Some(p.card), None)
            } else {
                let p: StrictMessagesEdit = parse_strict(params)?;
                validate_strict_outgoing(&p.content, &p.mentions, true)?;
                (p.message, strict_content_to_wire(&p.content), None, p.expected_sender)
            };
            if let Some(exp) = expected_sender.as_deref()
                && exp != ME
            {
                return Err(gw_rpc_err("sender_changed", None, None));
            }
            let edited_ms = st.alloc_ts();
            if !st.messages.contains_key(&id) {
                return Err(gw_rpc_err("message_not_found", None, None));
            }
            if let Some(card) = card_val {
                st.cards.insert(id.clone(), card);
            }
            let msg = st.messages.get_mut(&id).unwrap();
            msg["content"] = new_content;
            msg["edited_ms"] = json!(edited_ms);
            Ok(msg.clone())
        }
        "interactions.ack" => {
            let id = params.get("interaction_id").and_then(Value::as_str).unwrap_or("").to_string();
            st.interaction_acks.push((id, params));
            Ok(json!({ "ok": true }))
        }
        "messages.recall" => {
            let p: StrictMessagesRecall = parse_strict(params)?;
            let deleted_ms = st.alloc_ts();
            let Some(msg) = st.messages.get_mut(&p.message) else {
                return Err(gw_rpc_err("message_not_found", None, None));
            };
            msg["recalled"] = json!(true);
            msg["deleted_ms"] = json!(deleted_ms);
            Ok(json!({}))
        }
        "reactions.add" => {
            let p: StrictReactionParams = parse_strict(params)?;
            if p.message.is_empty() || p.emoji.is_empty() {
                return Err(gw_rpc_err("invalid", None, None));
            }
            Ok(json!({ "reaction": p.emoji, "count": 1 }))
        }
        "reactions.remove" => {
            let p: StrictReactionParams = parse_strict(params)?;
            if p.message.is_empty() || p.emoji.is_empty() {
                return Err(gw_rpc_err("invalid", None, None));
            }
            Ok(json!({ "reaction": p.emoji, "count": 0 }))
        }
        "cred.revoke_self" => {
            st.revoked_self = true;
            Ok(json!({ "revoked": true }))
        }
        _ => Err(gw_rpc_err("unsupported", None, None)),
    }
}

async fn http_media_get(State(app): State<AppState>, AxumPath(key): AxumPath<String>, headers: HeaderMap) -> Response {
    if !check_auth(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let st = app.state.lock().await;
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
    let Some(name) = query.get("name").map(|s| s.trim()).filter(|s| !s.is_empty()) else {
        return (StatusCode::BAD_REQUEST, axum::Json(gw_rpc_err("invalid", None, None))).into_response();
    };
    let mime =
        headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("application/octet-stream").to_string();
    let is_image = mime.starts_with("image/");
    let mut st = app.state.lock().await;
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

/// Side-channel `ConformanceHarness` driving `MockGateway` with realistic Feishu payloads.
pub struct GatewayHarness {
    gw: Arc<MockGateway>,
}

fn content_to_gw_payload(content: &MessageContent) -> (Value, Vec<Value>) {
    // Convert channel.v2 test stimuli into realistic Feishu gateway payloads to prove real translation!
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
                "native_url": content.provenance.native_url,
            }),
            Vec::new(),
        );
    }

    if let Some(ContentBlock::Unsupported { unsupported }) = content.blocks.first() {
        return (
            json!({
                "type": "other",
                "lark_type": unsupported.platform_type,
                "title": unsupported.title,
                "summary": unsupported.summary,
                "native_url": unsupported.native_url,
            }),
            Vec::new(),
        );
    }

    let atts = content.attachments();
    if !atts.is_empty() {
        let images: Vec<Value> = atts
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
                "images": images,
            }),
            Vec::new(),
        );
    }

    // Check if any paragraph contains mentions -> emit authentic Feishu `@_user_1` + mentions array!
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
                        let key = format!("@_user_{}", mentions.len() + 1);
                        mentions.push(json!({
                            "user": principal.id.as_str(),
                            "name": principal.readable_label(),
                            "key": key,
                        }));
                        text.push_str(&key);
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
        let id = st.alloc_msg_id();
        let ts = st.alloc_ts();
        let (gw_content, mentions) = content_to_gw_payload(&content);
        let parent = reply_to.and_then(|l| l.source_id.map(|s| s.as_str().to_string()));
        let msg = json!({
            "id": id,
            "chat": space_id.as_str(),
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
            "chat": space_id.as_str(),
            "mine": false,
            "at_ms": ts,
            "message": msg,
        }));
        MessageLocator::from_source(space_id.clone(), id)
    }

    async fn inject_self_manual_message(&self, space_id: &RemoteSpaceId, content: MessageContent) -> MessageLocator {
        let mut st = self.gw.state.lock().await;
        let id = st.alloc_msg_id();
        let ts = st.alloc_ts();
        let (gw_content, mentions) = content_to_gw_payload(&content);
        let msg = json!({
            "id": id,
            "chat": space_id.as_str(),
            "sender": { "id": ME, "name": "Ada", "kind": "user" },
            "created_ms": ts,
            "content": gw_content,
            "mentions": mentions,
        });
        st.messages.insert(id.clone(), msg.clone());
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": space_id.as_str(),
            "mine": true,
            "at_ms": ts,
            "message": msg,
        }));
        MessageLocator::from_source(space_id.clone(), id)
    }

    async fn inject_peer_edit(&self, target: MessageLocator, new_content: MessageContent) {
        let mut st = self.gw.state.lock().await;
        let ts = st.alloc_ts();
        let id = target.source_id.as_ref().map(|s| s.as_str().to_string()).unwrap_or_default();
        let msg = json!({
            "id": id,
            "chat": target.space_id.as_str(),
            "sender": { "id": PEER, "name": "Bob", "kind": "user" },
            "created_ms": ts - 10,
            "edited_ms": ts,
            "content": { "type": "text", "text": new_content.plain_fallback },
        });
        st.messages.insert(id, msg.clone());
        st.broadcast_change(json!({
            "kind": "message",
            "op": "update",
            "chat": target.space_id.as_str(),
            "mine": false,
            "at_ms": ts,
            "edited_ms": ts,
            "message": msg,
        }));
    }

    async fn inject_peer_delete(&self, target: MessageLocator, reason: DeleteReason) {
        let mut st = self.gw.state.lock().await;
        let ts = st.alloc_ts();
        let id = target.source_id.as_ref().map(|s| s.as_str().to_string()).unwrap_or_default();
        let reason_str = match reason {
            DeleteReason::RecalledBySender => "recalled_by_sender",
            DeleteReason::RemovedByModerator => "removed_by_moderator",
            DeleteReason::Expired => "expired",
            DeleteReason::Unknown => "unknown",
        };
        st.broadcast_change(json!({
            "kind": "message",
            "op": "recall",
            "chat": target.space_id.as_str(),
            "message_id": id,
            "mine": false,
            "at_ms": ts,
            "reason": reason_str,
            "actor": { "id": PEER, "name": "Bob", "kind": "user" },
        }));
    }

    async fn inject_system_notice(&self, event: SystemNoticeEvent) -> bool {
        let mut st = self.gw.state.lock().await;
        let id = st.alloc_msg_id();
        let ts = st.alloc_ts();
        let notice_kind = match event.notice_kind {
            SystemNoticeKind::MemberJoined => "member_joined",
            SystemNoticeKind::MemberLeft => "member_left",
            SystemNoticeKind::SpaceRenamed => "space_renamed",
            SystemNoticeKind::PinNotice => "pin_notice",
            SystemNoticeKind::Announcement => "announcement",
            SystemNoticeKind::CallActivity => "call_activity",
            SystemNoticeKind::Other => "other",
        };
        // Emit as an authentic Feishu system message (`sender.kind == "system"` & `content.type == "system"`).
        let msg = json!({
            "id": id,
            "chat": event.space_id.as_str(),
            "sender": { "id": "system", "kind": "system" },
            "created_ms": ts,
            "content": { "type": "system", "text": event.content.plain_fallback },
        });
        st.broadcast_change(json!({
            "kind": "message",
            "op": "upsert",
            "chat": event.space_id.as_str(),
            "at_ms": ts,
            "notice_kind": notice_kind,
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
        let ts = st.alloc_ts();
        let actor = if self_manual {
            json!({ "id": ME, "name": "Ada", "kind": "user" })
        } else {
            json!({ "id": PEER, "name": "Bob", "kind": "user" })
        };
        st.broadcast_change(json!({
            "kind": "reaction",
            "op": if op == ReactionOp::Add { "upsert" } else { "delete" },
            "chat": target.space_id.as_str(),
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

    async fn mark_cursor_too_old(&self, sync_token: SyncCursor) -> bool {
        {
            let mut st = self.gw.state.lock().await;
            let ts = st.alloc_ts();
            st.broadcast_change(json!({
                "kind": "cursor_expired",
                "message_id": sync_token.as_str(),
                "at_ms": ts,
            }));
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
        true
    }

    async fn inject_stream_gap(
        &self,
        reason: StreamGapReason,
        affected_spaces: GapScope,
        from_ms: TimestampMs,
        to_ms: TimestampMs,
    ) -> bool {
        let mut st = self.gw.state.lock().await;
        let reason_str = match reason {
            StreamGapReason::UpstreamReconnect => "upstream_reconnect",
            StreamGapReason::BufferOverflow => "buffer_overflow",
            StreamGapReason::CursorExpired => "cursor_expired",
            StreamGapReason::PermissionChanged => "permission_changed",
        };
        let chats: Vec<String> = match affected_spaces {
            GapScope::All => Vec::new(),
            GapScope::List { spaces } => spaces.into_iter().map(|s| s.as_str().to_string()).collect(),
        };
        st.broadcast_change(json!({
            "kind": "gap",
            "reason": reason_str,
            "chats": chats,
            "from_ms": from_ms.as_i64(),
            "to_ms": to_ms.as_i64(),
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
                GatewayFault { code: "rate_limited".into(), retry_after_ms, scope: None }
            }
            ChannelErrorCode::UpstreamUnavailable => {
                GatewayFault { code: "upstream_unavailable".into(), retry_after_ms: None, scope: None }
            }
            ChannelErrorCode::PermissionDenied => {
                let scope = match error.detail {
                    ErrorDetail::MissingScope { scope_code } => Some(scope_code),
                    _ => None,
                };
                GatewayFault { code: "missing_scope".into(), retry_after_ms: None, scope }
            }
            ChannelErrorCode::TargetForbidden => {
                GatewayFault { code: "target_forbidden".into(), retry_after_ms: None, scope: None }
            }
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
        {
            let mut st = self.gw.state.lock().await;
            let ts = st.alloc_ts();
            let auth_str = match auth_state {
                AuthState::Ready => "ready",
                AuthState::AuthRequired => "auth_required",
                AuthState::Locked => "locked",
                AuthState::Degraded => "degraded",
            };
            let wp_str = match write_policy {
                WritePolicy::Allowed => "allowed",
                WritePolicy::Restricted => "restricted",
                WritePolicy::Forbidden => "forbidden",
            };
            st.broadcast_change(json!({
                "kind": "auth_state",
                "auth_state": auth_str,
                "write_mode": wp_str,
                "reason_code": reason_code,
                "at_ms": ts,
            }));
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
        true
    }

    async fn seed_forward(&self, expand_ref: ForwardExpandRef, bundle: ForwardedBundle) -> bool {
        let items: Vec<Value> = bundle
            .items
            .iter()
            .enumerate()
            .map(|(i, item)| {
                json!({
                    "id": format!("fwd_item_{i}"),
                    "chat": SPACE_ID,
                    "sender": { "id": item.sender.id.as_str(), "name": item.sender.readable_label(), "kind": "user" },
                    "created_ms": item.created_at.as_i64(),
                    "content": { "type": "text", "text": item.content.plain_fallback },
                })
            })
            .collect();
        self.gw.state.lock().await.forwards.insert(
            expand_ref.as_str().to_string(),
            json!({
                "title": bundle.title,
                "item_count": bundle.item_count,
                "items": items,
                "native_url": bundle.native_url,
            }),
        );
        true
    }

    async fn inject_interaction(&self, event: InteractionEvent) -> bool {
        let mut st = self.gw.state.lock().await;
        let ts = st.alloc_ts();
        let mid = event
            .target
            .source_id
            .as_ref()
            .map(|s| s.as_str().to_string())
            .or_else(|| event.target.platform_id.as_ref().map(|p| p.as_str().to_string()));
        st.broadcast_change(json!({
            "kind": "interaction",
            "chat": event.space_id.as_str(),
            "thread": event.thread_id.as_ref().map(|t| t.as_str()),
            "message_id": mid,
            "interaction_id": event.interaction_id.as_str(),
            "deadline_ms": event.deadline_ms,
            "action_id": event.action_id.as_str(),
            "values": event.values,
            "actor": {
                "id": event.actor.id.as_str(),
                "name": event.actor.readable_label(),
                "kind": "user",
            },
            "at_ms": ts,
        }));
        true
    }

    async fn mark_interaction_expired(&self, id: InteractionId, deadline_ms: u32, _elapsed_ms: u64) -> bool {
        {
            let mut st = self.gw.state.lock().await;
            let ts = st.alloc_ts();
            st.broadcast_change(json!({
                "kind": "interaction_expired",
                "interaction_id": id.as_str(),
                "deadline_ms": deadline_ms,
                "at_ms": ts,
            }));
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
        true
    }
}

static COUNTER: AtomicU64 = AtomicU64::new(1);

pub fn unique_socket_path(dir: &std::path::Path) -> std::path::PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    dir.join(format!("openlark-{n}.sock"))
}
