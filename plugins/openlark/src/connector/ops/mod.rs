//! Read-only multi-domain Connector v2 operations (`search`/`docs`/`tasks`/`meetings`/`approval`/`mail`/`okr`/`org`).

pub mod catalog;
pub mod refs;

use serde_json::{Map, Value};
use steve_channel_api::{
    CapabilityGapReason, CapabilityKey, ChannelError, ChannelErrorCode, ErrorScope, MAX_FRAME_BYTES_CEILING,
    RemoteSpaceId, RetryDirective,
};

use crate::driver::OpenLarkDriver;
use crate::gateway::client::GwError;
use crate::gateway::link::LinkState;

/// Reserve headroom for the surrounding JSON-RPC response envelope inside `MAX_FRAME_BYTES_CEILING`.
const MAX_RESULT_BYTES: usize = MAX_FRAME_BYTES_CEILING - 4096;

/// Profile identifier for read-only multi-domain workplace ops on `channel.v2` `profile.call`.
pub const PROFILE_ID: &str = "workspace_ops.v1";

type OpResult<T = Value> = Result<T, ChannelError>;

/// Lists all read-only multi-domain operations active for `st`.
pub fn operations(st: &LinkState) -> Vec<Value> {
    catalog::manifest_operations(st)
}

/// Lists active operation names advertised in `ChannelHello.profiles` for `workspace_ops.v1`.
pub fn active_op_names(st: &LinkState) -> Vec<String> {
    catalog::ALL.iter().filter(|spec| spec.available(st)).map(|spec| spec.name.to_string()).collect()
}

impl OpenLarkDriver {
    /// Dispatches `profile.call` for `workspace_ops.v1` (`ops.manifest`, `ops.call`, or direct op name).
    pub(crate) async fn workspace_ops_profile(&self, method: &str, args: &Value) -> OpResult {
        if method == "ops.manifest" {
            let st = self.link.state();
            return Ok(serde_json::json!({ "operations": operations(&st) }));
        }
        let (name, arguments) = if method == "ops.call" {
            let Some(name) = args.get("name").and_then(Value::as_str).filter(|s| !s.is_empty()) else {
                return Err(ChannelError::invalid_field("name", "expected_non_empty_string"));
            };
            let arguments = match args.get("arguments") {
                None | Some(Value::Null) => Value::Object(Map::new()),
                Some(v @ Value::Object(_)) => v.clone(),
                Some(_) => return Err(ChannelError::invalid_field("arguments", "expected_object")),
            };
            (name, arguments)
        } else {
            let arguments = match args {
                Value::Null => Value::Object(Map::new()),
                v @ Value::Object(_) => v.clone(),
                _ => return Err(ChannelError::invalid_field("arguments", "expected_object")),
            };
            (method, arguments)
        };
        self.call_workspace_op(name, &arguments).await
    }

    pub(crate) async fn call_workspace_op(&self, name: &str, arguments: &Value) -> OpResult {
        let Some(spec) = catalog::find(name) else {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Signals,
                CapabilityGapReason::PlatformUnsupported,
            ));
        };
        let st = self.link.state();
        if !spec.available(&st) {
            let reason = if !st.has_feature(spec.feature) {
                CapabilityGapReason::PlatformUnsupported
            } else {
                CapabilityGapReason::MissingPermission { scope_code: spec.scope.to_string() }
            };
            return Err(ChannelError::capability_unsupported(CapabilityKey::Signals, reason));
        }

        let mut gw_params = build_gateway_params(spec.name, arguments)?;
        self.resolve_workspace_op_chat_ids(spec.name, &mut gw_params).await?;
        let mut result = match self.link.call::<Value>(spec.gw_method, gw_params).await {
            Ok(v) => v,
            Err(GwError::Rpc { code, .. }) if code == "forbidden" => {
                return Err(ChannelError::simple(
                    ChannelErrorCode::PermissionDenied,
                    RetryDirective::Never,
                    ErrorScope::Operation,
                )
                .with_platform_raw_code("forbidden"));
            }
            Err(e) => return Err(self.gw_err_with(e, crate::map::NotFoundKind::Message, Some(spec.scope)).await),
        };

        let Some(obj) = result.as_object_mut() else {
            return Err(ChannelError::simple(
                ChannelErrorCode::InternalError,
                RetryDirective::Never,
                ErrorScope::Operation,
            ));
        };
        obj.remove("references");

        let me = self.identity().ok();
        let extracted = refs::extract_references(spec.name, &result, me.as_ref());
        attach_references(&mut result, extracted);
        Ok(result)
    }

    async fn resolve_workspace_op_chat_ids(&self, op_name: &str, gw_params: &mut Value) -> OpResult<()> {
        let Some(obj) = gw_params.as_object_mut() else {
            return Ok(());
        };
        match op_name {
            "search_messages" | "people_get" => {
                if let Some(Value::String(raw)) = obj.get_mut("chat") {
                    let resolved = self.resolve_internal_space_id(&RemoteSpaceId::from(raw.as_str()), "chat").await?;
                    if resolved != *raw {
                        tracing::debug!(
                            op = op_name,
                            field = "chat",
                            "resolved workspace_ops open chat id to internal id"
                        );
                        *raw = resolved;
                    }
                }
            }
            "search_docs" => {
                if let Some(Value::Array(items)) = obj.get_mut("chats") {
                    for item in items {
                        if let Some(raw) = item.as_str().map(str::to_owned) {
                            let resolved =
                                self.resolve_internal_space_id(&RemoteSpaceId::from(raw.as_str()), "chats").await?;
                            if resolved != raw {
                                tracing::debug!(
                                    op = op_name,
                                    field = "chats",
                                    "resolved workspace_ops open chat id to internal id"
                                );
                                *item = Value::String(resolved);
                            }
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}

fn attach_references(result: &mut Value, references: Vec<Value>) {
    if references.is_empty() {
        return;
    }
    let Some(obj) = result.as_object_mut() else {
        return;
    };
    obj.insert("references".into(), Value::Array(references.clone()));
    if json_byte_len(obj) <= MAX_RESULT_BYTES {
        return;
    }

    // Trim references so normal response content is not pushed over the frame cap by metadata.
    let mut low = 0usize;
    let mut high = references.len();
    while low < high {
        let mid = (low + high).div_ceil(2);
        obj.insert("references".into(), Value::Array(references[..mid].to_vec()));
        if json_byte_len(obj) <= MAX_RESULT_BYTES {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    if low == 0 {
        obj.remove("references");
    } else {
        obj.insert("references".into(), Value::Array(references[..low].to_vec()));
    }
}

fn json_byte_len(obj: &Map<String, Value>) -> usize {
    serde_json::to_string(obj).map_or(usize::MAX, |s| s.len())
}

fn reject_unknown(obj: &Map<String, Value>, allowed: &[&str]) -> OpResult<()> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(ChannelError::invalid_field(key.clone(), "unknown_argument"));
        }
    }
    Ok(())
}

fn req_str<'a>(obj: &'a Map<String, Value>, key: &str) -> OpResult<&'a str> {
    match obj.get(key) {
        Some(Value::String(s)) => Ok(s.as_str()),
        _ => Err(ChannelError::invalid_field(key, "expected_string")),
    }
}

fn opt_str<'a>(obj: &'a Map<String, Value>, key: &str) -> OpResult<Option<&'a str>> {
    match obj.get(key) {
        None => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(ChannelError::invalid_field(key, "expected_string")),
    }
}

fn opt_bool(obj: &Map<String, Value>, key: &str) -> OpResult<Option<bool>> {
    match obj.get(key) {
        None => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(ChannelError::invalid_field(key, "expected_boolean")),
    }
}

fn opt_i64(obj: &Map<String, Value>, key: &str) -> OpResult<Option<i64>> {
    match obj.get(key) {
        None => Ok(None),
        Some(v) => v.as_i64().map(Some).ok_or_else(|| ChannelError::invalid_field(key, "expected_integer")),
    }
}

fn opt_u64_range(obj: &Map<String, Value>, key: &str, min: u64, max: u64) -> OpResult<Option<u64>> {
    match obj.get(key) {
        None => Ok(None),
        Some(v) => match v.as_u64() {
            Some(n) if (min..=max).contains(&n) => Ok(Some(n)),
            _ => Err(ChannelError::invalid_field(key, "out_of_range")),
        },
    }
}

fn opt_enum<'a>(obj: &'a Map<String, Value>, key: &str, allowed: &[&str]) -> OpResult<Option<&'a str>> {
    match opt_str(obj, key)? {
        None => Ok(None),
        Some(s) if allowed.contains(&s) => Ok(Some(s)),
        Some(_) => Err(ChannelError::invalid_field(key, "unsupported_enum_value")),
    }
}

fn req_enum<'a>(obj: &'a Map<String, Value>, key: &str, allowed: &[&str]) -> OpResult<&'a str> {
    let s = req_str(obj, key)?;
    if allowed.contains(&s) { Ok(s) } else { Err(ChannelError::invalid_field(key, "unsupported_enum_value")) }
}

fn str_array_items(val: &Value, key: &str) -> OpResult<Vec<String>> {
    let Some(arr) = val.as_array() else {
        return Err(ChannelError::invalid_field(key, "expected_string_array"));
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(s) = item.as_str() else {
            return Err(ChannelError::invalid_field(key, "expected_string_array_element"));
        };
        out.push(s.to_string());
    }
    Ok(out)
}

fn opt_str_array(obj: &Map<String, Value>, key: &str) -> OpResult<Option<Vec<String>>> {
    obj.get(key).map(|v| str_array_items(v, key)).transpose()
}

fn req_str_array(obj: &Map<String, Value>, key: &str, min: usize, max: usize) -> OpResult<Vec<String>> {
    let Some(val) = obj.get(key) else {
        return Err(ChannelError::invalid_field(key, "required"));
    };
    let items = str_array_items(val, key)?;
    if !(min..=max).contains(&items.len()) || items.iter().any(|s| s.trim().is_empty()) {
        return Err(ChannelError::invalid_field(key, "invalid_array_length_or_empty_entry"));
    }
    Ok(items)
}

fn opt_enum_array(obj: &Map<String, Value>, key: &str, allowed: &[&str]) -> OpResult<Option<Vec<String>>> {
    let Some(items) = opt_str_array(obj, key)? else {
        return Ok(None);
    };
    if items.iter().any(|s| !allowed.contains(&s.as_str())) {
        return Err(ChannelError::invalid_field(key, "unsupported_enum_value"));
    }
    Ok(Some(items))
}

fn put_opt<T: Into<Value>>(out: &mut Map<String, Value>, key: &str, val: Option<T>) {
    if let Some(v) = val {
        out.insert(key.to_string(), v.into());
    }
}

fn doc_target_map(target: refs::DocTarget) -> Map<String, Value> {
    let mut out = Map::new();
    match target {
        refs::DocTarget::Url(u) => {
            out.insert("url".into(), u.into());
        }
        refs::DocTarget::KindToken { kind, token } => {
            out.insert("kind".into(), kind.into());
            out.insert("token".into(), token.into());
        }
    }
    out
}

pub(crate) fn build_gateway_params(op_name: &str, arguments: &Value) -> OpResult {
    let obj = arguments.as_object().ok_or_else(|| ChannelError::invalid_field("arguments", "expected_object"))?;
    let mut out = Map::new();
    match op_name {
        // --- search ---
        "search_messages" => {
            reject_unknown(
                obj,
                &[
                    "query",
                    "chat",
                    "senders",
                    "mentions",
                    "with",
                    "chat_type",
                    "from_type",
                    "attachment_types",
                    "start_ms",
                    "end_ms",
                    "all_history",
                    "limit",
                    "cursor",
                ],
            )?;
            put_opt(&mut out, "query", opt_str(obj, "query")?);
            put_opt(&mut out, "chat", opt_str(obj, "chat")?);
            put_opt(&mut out, "senders", opt_str_array(obj, "senders")?);
            put_opt(&mut out, "mentions", opt_str_array(obj, "mentions")?);
            put_opt(&mut out, "with", opt_str_array(obj, "with")?);
            put_opt(&mut out, "chat_type", opt_enum(obj, "chat_type", &["group", "p2p"])?);
            put_opt(&mut out, "from_type", opt_enum(obj, "from_type", &["user", "bot"])?);
            put_opt(
                &mut out,
                "attachment_types",
                opt_enum_array(obj, "attachment_types", &["image", "video", "file", "link", "folder"])?,
            );
            put_opt(&mut out, "start_ms", opt_i64(obj, "start_ms")?);
            put_opt(&mut out, "end_ms", opt_i64(obj, "end_ms")?);
            put_opt(&mut out, "all_history", opt_bool(obj, "all_history")?);
            put_opt(&mut out, "limit", opt_u64_range(obj, "limit", 1, 50)?);
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "search_mentions" => {
            reject_unknown(obj, &["start_ms", "end_ms", "limit", "cursor"])?;
            put_opt(&mut out, "start_ms", opt_i64(obj, "start_ms")?);
            put_opt(&mut out, "end_ms", opt_i64(obj, "end_ms")?);
            put_opt(&mut out, "limit", opt_u64_range(obj, "limit", 1, 50)?);
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "search_chats" => {
            reject_unknown(obj, &["query", "members", "joined", "public", "sort", "limit", "cursor"])?;
            out.insert("query".into(), req_str(obj, "query")?.into());
            put_opt(&mut out, "members", opt_str_array(obj, "members")?);
            put_opt(&mut out, "joined", opt_bool(obj, "joined")?);
            put_opt(&mut out, "public", opt_bool(obj, "public")?);
            put_opt(&mut out, "sort", opt_enum(obj, "sort", &["default", "updated", "created", "members"])?);
            put_opt(&mut out, "limit", opt_u64_range(obj, "limit", 1, 50)?);
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "search_docs" => {
            reject_unknown(
                obj,
                &[
                    "query",
                    "owners",
                    "sharers",
                    "chats",
                    "types",
                    "opened_from_ms",
                    "opened_until_ms",
                    "sort",
                    "folders",
                    "spaces",
                    "limit",
                    "cursor",
                ],
            )?;
            out.insert("query".into(), req_str(obj, "query")?.into());
            put_opt(&mut out, "owners", opt_str_array(obj, "owners")?);
            put_opt(&mut out, "sharers", opt_str_array(obj, "sharers")?);
            put_opt(&mut out, "chats", opt_str_array(obj, "chats")?);
            put_opt(
                &mut out,
                "types",
                opt_enum_array(
                    obj,
                    "types",
                    &[
                        "doc", "sheet", "bitable", "mindnote", "file", "slide", "wiki", "docx", "folder", "catalog",
                        "slides", "shortcut",
                    ],
                )?,
            );
            put_opt(&mut out, "opened_from_ms", opt_i64(obj, "opened_from_ms")?);
            put_opt(&mut out, "opened_until_ms", opt_i64(obj, "opened_until_ms")?);
            put_opt(&mut out, "sort", opt_enum(obj, "sort", &["default", "opened", "edited", "created"])?);
            put_opt(&mut out, "folders", opt_str_array(obj, "folders")?);
            put_opt(&mut out, "spaces", opt_str_array(obj, "spaces")?);
            put_opt(&mut out, "limit", opt_u64_range(obj, "limit", 1, 50)?);
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }

        // --- docs ---
        "docs_recent" | "org_user_groups" | "teams_list" => {
            reject_unknown(obj, &["cursor"])?;
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "docs_meta" => {
            reject_unknown(obj, &["reference", "url", "kind", "token"])?;
            match (opt_str(obj, "reference")?, opt_str(obj, "url")?, opt_str(obj, "kind")?, opt_str(obj, "token")?) {
                (Some(r), None, None, None) => {
                    out = doc_target_map(refs::decode_doc_target(r)?);
                }
                (None, Some(u), None, None) => {
                    let valid = refs::safe_url(u).ok_or_else(|| ChannelError::invalid_field("url", "invalid_url"))?;
                    out.insert("url".into(), valid.into());
                }
                (None, None, Some(k), Some(t)) => {
                    let canonical = refs::doc_link_kind(k)
                        .ok_or_else(|| ChannelError::invalid_field("kind", "unsupported_doc_kind"))?;
                    let token = t.trim();
                    if !refs::component_ok(token) {
                        return Err(ChannelError::invalid_field("token", "invalid_token"));
                    }
                    out.insert("kind".into(), canonical.into());
                    out.insert("token".into(), token.into());
                }
                _ => {
                    return Err(ChannelError::invalid_field("arguments", "expected_one_doc_target"));
                }
            }
        }
        "docs_read" => {
            reject_unknown(obj, &["reference", "format"])?;
            out = doc_target_map(refs::decode_doc_target(req_str(obj, "reference")?)?);
            put_opt(&mut out, "format", opt_enum(obj, "format", &["markdown", "text"])?);
        }
        "wiki_spaces" => {
            reject_unknown(obj, &["scope", "cursor"])?;
            put_opt(&mut out, "scope", opt_enum(obj, "scope", &["all", "starred", "recent"])?);
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "wiki_tree" => {
            reject_unknown(obj, &["reference"])?;
            match refs::decode_wiki_tree(req_str(obj, "reference")?)? {
                refs::WikiTreeTarget::Space(space) => {
                    out.insert("space".into(), space.into());
                }
                refs::WikiTreeTarget::Node { space, token } => {
                    out.insert("space".into(), space.into());
                    out.insert("token".into(), token.into());
                }
            }
        }
        "wiki_children" => {
            reject_unknown(obj, &["reference", "cursor"])?;
            let (space, token) = refs::decode_wiki_node(req_str(obj, "reference")?)?;
            out.insert("space".into(), space.into());
            out.insert("token".into(), token.into());
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "wiki_path" => {
            reject_unknown(obj, &["reference"])?;
            let token = refs::decode_wiki_path_token(req_str(obj, "reference")?)?;
            out.insert("token".into(), token.into());
        }
        "drive_list" => {
            reject_unknown(obj, &["view", "folder", "cursor", "sort", "ascending"])?;
            put_opt(
                &mut out,
                "view",
                opt_enum(obj, "view", &["mine", "shared", "starred", "pinned", "unsorted", "trash"])?,
            );
            if let Some(folder) = opt_str(obj, "folder")? {
                out.insert("folder".into(), refs::decode_drive_folder(folder)?.into());
            }
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
            put_opt(&mut out, "sort", opt_enum(obj, "sort", &["edited", "created", "owner", "name"])?);
            put_opt(&mut out, "ascending", opt_bool(obj, "ascending")?);
        }

        // --- tasks ---
        "tasks_list" => {
            reject_unknown(obj, &["status", "count", "cursor"])?;
            put_opt(&mut out, "status", opt_enum(obj, "status", &["open", "completed", "documents"])?);
            put_opt(&mut out, "count", opt_u64_range(obj, "count", 1, 200)?);
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "tasks_search" | "minutes_search" => {
            reject_unknown(obj, &["query", "cursor"])?;
            out.insert("query".into(), req_str(obj, "query")?.into());
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "tasks_get" => {
            reject_unknown(obj, &["reference"])?;
            out.insert("guid".into(), refs::decode_task(req_str(obj, "reference")?)?.into());
        }
        "tasks_subtasks" | "tasks_activity" | "tasks_comments" => {
            reject_unknown(obj, &["reference", "cursor"])?;
            out.insert("guid".into(), refs::decode_task(req_str(obj, "reference")?)?.into());
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "task_lists_list" => {
            reject_unknown(obj, &["tab", "archived"])?;
            put_opt(
                &mut out,
                "tab",
                opt_enum(
                    obj,
                    "tab",
                    &["all", "created_by_me", "managed_by_me", "collaborated", "from_chat", "from_doc"],
                )?,
            );
            put_opt(&mut out, "archived", opt_bool(obj, "archived")?);
        }
        "task_lists_get" => {
            reject_unknown(obj, &["reference"])?;
            out.insert("guid".into(), refs::decode_task_list(req_str(obj, "reference")?)?.into());
        }
        "task_lists_members" | "task_lists_activity" => {
            reject_unknown(obj, &["reference", "cursor"])?;
            out.insert("guid".into(), refs::decode_task_list(req_str(obj, "reference")?)?.into());
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }

        // --- meetings ---
        "meetings_history" => {
            reject_unknown(obj, &["cursor", "limit", "calls_only"])?;
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
            put_opt(&mut out, "limit", opt_u64_range(obj, "limit", 1, 50)?);
            put_opt(&mut out, "calls_only", opt_bool(obj, "calls_only")?);
        }
        "meetings_ongoing"
        | "meetings_missed_calls"
        | "approval_counts"
        | "mail_labels"
        | "okr_people"
        | "org_root" => {
            reject_unknown(obj, &[])?;
        }
        "meetings_get" => {
            reject_unknown(obj, &["reference"])?;
            out.insert("history_id".into(), refs::decode_meeting_history(req_str(obj, "reference")?)?.into());
        }
        "meetings_ai_summary" => {
            reject_unknown(obj, &["reference"])?;
            out.insert("history_id".into(), refs::decode_meeting_history(req_str(obj, "reference")?)?.into());
        }
        "minutes_list" => {
            reject_unknown(obj, &["scope", "cursor"])?;
            put_opt(&mut out, "scope", opt_enum(obj, "scope", &["all", "owned", "shared", "trash"])?);
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "minutes_get" => {
            reject_unknown(obj, &["reference"])?;
            out.insert("token".into(), refs::decode_minutes(req_str(obj, "reference")?)?.into());
        }
        "minutes_transcript" => {
            reject_unknown(obj, &["reference", "lang"])?;
            out.insert("token".into(), refs::decode_minutes(req_str(obj, "reference")?)?.into());
            put_opt(&mut out, "lang", opt_str(obj, "lang")?);
        }

        // --- approval ---
        "approval_types" => {
            reject_unknown(obj, &["tab"])?;
            out.insert(
                "tab".into(),
                req_enum(obj, "tab", &["todo", "done", "initiated", "cc_unread", "cc_read"])?.into(),
            );
        }
        "approval_list" => {
            reject_unknown(obj, &["tab", "cursor", "status", "range", "order", "types", "query", "locale"])?;
            out.insert(
                "tab".into(),
                req_enum(obj, "tab", &["todo", "done", "initiated", "cc_unread", "cc_read"])?.into(),
            );
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
            put_opt(
                &mut out,
                "status",
                opt_enum(obj, "status", &["running", "approved", "rejected", "canceled", "terminated", "recalled"])?,
            );
            put_opt(&mut out, "range", opt_enum(obj, "range", &["day", "week", "month"])?);
            put_opt(&mut out, "order", opt_enum(obj, "order", &["newest", "oldest"])?);
            put_opt(&mut out, "types", opt_str_array(obj, "types")?);
            put_opt(&mut out, "query", opt_str(obj, "query")?);
            put_opt(&mut out, "locale", opt_enum(obj, "locale", &["zh-CN", "en-US"])?);
        }
        "approval_get" => {
            reject_unknown(obj, &["reference", "locale"])?;
            let (instance, task) = refs::decode_approval(req_str(obj, "reference")?)?;
            out.insert("instance".into(), instance.into());
            put_opt(&mut out, "task", task);
            put_opt(&mut out, "locale", opt_enum(obj, "locale", &["zh-CN", "en-US"])?);
        }

        // --- mail ---
        "mail_threads" => {
            reject_unknown(obj, &["label", "unread_only", "limit", "cursor"])?;
            let label = req_str(obj, "label")?;
            if label.trim().is_empty() {
                return Err(ChannelError::invalid_field("label", "empty"));
            }
            out.insert("label".into(), label.into());
            put_opt(&mut out, "unread_only", opt_bool(obj, "unread_only")?);
            put_opt(&mut out, "limit", opt_u64_range(obj, "limit", 1, 30)?);
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "mail_thread" => {
            reject_unknown(obj, &["reference"])?;
            out.insert("thread_id".into(), refs::decode_mail_thread(req_str(obj, "reference")?)?.into());
        }
        "mail_message" => {
            reject_unknown(obj, &["reference"])?;
            out.insert("message_id".into(), refs::decode_mail_message(req_str(obj, "reference")?)?.into());
        }

        // --- okr ---
        "okr_periods" => {
            reject_unknown(obj, &["owner"])?;
            let owner = match opt_str(obj, "owner")? {
                Some(r) => refs::decode_okr_owner(r)?,
                None => "me".to_string(),
            };
            out.insert("owner".into(), owner.into());
        }
        "okr_get" => {
            reject_unknown(obj, &["reference", "alignment"])?;
            out.insert("okr".into(), refs::decode_okr(req_str(obj, "reference")?)?.into());
            put_opt(&mut out, "alignment", opt_enum(obj, "alignment", &["none", "ids", "named"])?);
        }
        "okr_progress" => {
            reject_unknown(obj, &["reference"])?;
            let (target, id) = refs::decode_okr_progress(req_str(obj, "reference")?)?;
            out.insert("target".into(), target.into());
            out.insert("id".into(), id.into());
        }
        "okr_resolve" => {
            reject_unknown(obj, &["user", "keywords"])?;
            out.insert("user".into(), refs::decode_person(req_str(obj, "user")?)?.into());
            put_opt(&mut out, "keywords", opt_str_array(obj, "keywords")?);
        }

        // --- org ---
        "people_search" => {
            reject_unknown(obj, &["query", "limit", "cursor"])?;
            out.insert("query".into(), req_str(obj, "query")?.into());
            put_opt(&mut out, "limit", opt_u64_range(obj, "limit", 1, 50)?);
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "people_batch" => {
            reject_unknown(obj, &["users"])?;
            out.insert("users".into(), req_str_array(obj, "users", 1, 200)?.into());
        }
        "people_get" => {
            reject_unknown(obj, &["reference", "chat"])?;
            out.insert("user".into(), refs::decode_person(req_str(obj, "reference")?)?.into());
            put_opt(&mut out, "chat", opt_str(obj, "chat")?);
        }
        "org_department" => {
            reject_unknown(obj, &["reference", "cursor", "limit"])?;
            let dept = match opt_str(obj, "reference")? {
                Some(r) => refs::decode_department(r)?,
                None => "0".to_string(),
            };
            out.insert("department".into(), dept.into());
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
            put_opt(&mut out, "limit", opt_u64_range(obj, "limit", 1, 100)?);
        }
        "org_report_line" => {
            reject_unknown(obj, &["reference"])?;
            out.insert("user".into(), refs::decode_person(req_str(obj, "reference")?)?.into());
        }
        "org_reports" => {
            reject_unknown(obj, &["reference", "cursor"])?;
            out.insert("user".into(), refs::decode_person(req_str(obj, "reference")?)?.into());
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        "org_user_group_members" => {
            reject_unknown(obj, &["reference"])?;
            out.insert("group".into(), refs::decode_user_group(req_str(obj, "reference")?)?.into());
        }
        "teams_get" => {
            reject_unknown(obj, &["reference"])?;
            out.insert("team".into(), refs::decode_team(req_str(obj, "reference")?)?.into());
        }
        "teams_members" | "teams_people" => {
            reject_unknown(obj, &["reference", "cursor"])?;
            out.insert("team".into(), refs::decode_team(req_str(obj, "reference")?)?.into());
            put_opt(&mut out, "cursor", opt_str(obj, "cursor")?);
        }
        _ => {
            return Err(ChannelError::capability_unsupported(
                CapabilityKey::Signals,
                CapabilityGapReason::PlatformUnsupported,
            ));
        }
    }
    Ok(Value::Object(out))
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use serde_json::json;

    use super::*;
    use crate::gateway::link::{Identity, LinkState, LinkStatus, Session};
    use crate::gateway::wire::User;

    fn all_features_and_scopes() -> LinkState {
        LinkState {
            status: LinkStatus::Up,
            session: Session::Ok,
            upstream: None,
            push_connected: Some(true),
            identity: Some(Identity {
                user: User { id: "100".into(), name: Some("Ada".into()), ..Default::default() },
                tenant_id: "t1".into(),
                tenant_name: Some("Acme".into()),
            }),
            features: vec![
                "calendar.v1",
                "changes.v1",
                "search.v1",
                "docs.v1",
                "tasks.v1",
                "meetings.v1",
                "approval.v1",
                "mail.v1",
                "okr.v1",
                "org.v1",
            ]
            .into_iter()
            .map(str::to_string)
            .collect(),
            scopes: vec![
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
            .collect(),
            conn: None,
        }
    }

    fn op_name_ok(s: &str) -> bool {
        !s.is_empty() && s.len() <= 40 && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    }

    #[test]
    fn full_manifest_satisfies_hub_connector_v2_invariants() {
        let st = all_features_and_scopes();
        let manifest = crate::connector::manifest(&st);
        let serialized = serde_json::to_string(&manifest).unwrap();
        assert!(serialized.len() <= 256 * 1024, "manifest too large: {}", serialized.len());

        let ops = manifest["operations"].as_array().unwrap();
        assert_eq!(ops.len(), 57);
        assert!(ops.len() <= 64);
        assert!(!op_name_ok("People_Get"));
        assert!(!op_name_ok("people-get"));

        let mut names = HashSet::new();
        for op in ops {
            let obj = op.as_object().unwrap();
            for key in obj.keys() {
                assert!(
                    matches!(
                        key.as_str(),
                        "name" | "description" | "capability" | "inputSchema" | "annotations" | "bindings"
                    ),
                    "unexpected Operation key {key}"
                );
            }
            let name = obj["name"].as_str().unwrap();
            assert!(op_name_ok(name), "invalid op name: {name}");
            assert!(names.insert(name.to_string()), "duplicate op name: {name}");
            assert!(obj["description"].as_str().unwrap().len() <= 8192);

            let cap = obj["capability"].as_str().unwrap();
            assert!(matches!(cap, "search" | "read"), "unexpected capability {cap} for {name}");
            assert_eq!(obj["annotations"]["readOnlyHint"], Value::Bool(true), "{name}");
            assert_eq!(obj["annotations"]["idempotentHint"], Value::Bool(true), "{name}");
            assert_eq!(obj["annotations"]["steve"]["asYou"], Value::Bool(false), "{name}");
            assert!(!obj["annotations"]["steve"]["resources"].as_array().unwrap().is_empty(), "{name}");

            let schema = &obj["inputSchema"];
            assert_eq!(schema["type"], "object", "{name}");
            assert_eq!(schema["additionalProperties"], Value::Bool(false), "{name}");
            let props = schema["properties"].as_object().unwrap();

            if let Some(bindings) = obj.get("bindings").and_then(Value::as_object) {
                for (arg, kind) in bindings {
                    assert!(matches!(kind.as_str(), Some("conversation" | "message" | "topic" | "reference")));
                    assert_eq!(props.get(arg).and_then(|p| p.get("type")), Some(&json!("string")), "{name}.{arg}");
                }
                if cap == "read" {
                    let req = schema["required"].as_array().expect("read op must have required");
                    assert!(
                        bindings.keys().any(|arg| req.iter().any(|r| r == arg)),
                        "read op {name} must require at least one bound arg"
                    );
                }
            } else {
                assert_ne!(cap, "read", "read op {name} missing bindings");
            }
        }
    }

    #[test]
    fn operations_gate_strictly_by_feature_and_scope() {
        let mut st = all_features_and_scopes();
        st.scopes.retain(|s| s != "org.read");
        let ops = operations(&st);
        assert_eq!(ops.len(), 47);
        assert!(ops.iter().any(|o| o["name"] == "people_get"));
        assert!(!ops.iter().any(|o| o["name"] == "org_root"));

        st.scopes = vec!["org.read".into()];
        let org_only = operations(&st);
        assert_eq!(org_only.len(), 10);
        assert!(org_only.iter().any(|o| o["name"] == "org_root"));
        assert!(!org_only.iter().any(|o| o["name"] == "people_get"));

        // Approval requires `approvals.read` (plural).
        st.scopes = vec!["approval.read".into()];
        assert!(operations(&st).is_empty());
        st.scopes = vec!["approvals.read".into()];
        assert_eq!(operations(&st).len(), 4);
    }

    #[test]
    fn reference_encoding_and_decoding_handles_prefixes_urls_and_rejects_mismatches() {
        // Docs URL vs kind+token vs wiki_node.
        let url_ref =
            refs::encode_doc(Some("https://acme.feishu.cn/wiki/wikcn123"), Some("docx"), Some("doccn1")).unwrap();
        assert_eq!(url_ref, "doc:url:https://acme.feishu.cn/wiki/wikcn123");
        assert_eq!(
            refs::decode_doc_target(&url_ref).unwrap(),
            refs::DocTarget::Url("https://acme.feishu.cn/wiki/wikcn123".into())
        );
        assert_eq!(refs::decode_wiki_path_token(&url_ref).unwrap(), "wikcn123");

        let kt_ref = refs::encode_doc(Some("javascript:alert(1)"), Some("sheet"), Some("shtcn1")).unwrap();
        assert_eq!(kt_ref, "doc:kt:sheets:shtcn1");
        assert_eq!(
            refs::decode_doc_target(&kt_ref).unwrap(),
            refs::DocTarget::KindToken { kind: "sheets".into(), token: "shtcn1".into() }
        );
        assert!(refs::decode_wiki_path_token(&kt_ref).is_err());

        let node_ref = refs::encode_pair("wiki_node", "123", "wikcn456").unwrap();
        assert_eq!(
            refs::decode_doc_target(&node_ref).unwrap(),
            refs::DocTarget::KindToken { kind: "wiki".into(), token: "wikcn456".into() }
        );
        assert_eq!(
            refs::decode_wiki_tree(&node_ref).unwrap(),
            refs::WikiTreeTarget::Node { space: "123".into(), token: "wikcn456".into() }
        );
        assert_eq!(refs::decode_wiki_path_token(&node_ref).unwrap(), "wikcn456");

        // Delimiter injection rejected.
        assert!(refs::encode_pair("wiki_node", "12:3", "tok").is_none());
        assert!(refs::decode_wiki_node("wiki_node:123:tok:extra").is_err());

        // Approval with/without task, and OKR objective/kr.
        assert_eq!(refs::encode_approval("901", Some("77")).unwrap(), "approval:901:77");
        assert_eq!(refs::decode_approval("approval:901:77").unwrap(), ("901".into(), Some("77".into())));
        assert_eq!(refs::decode_approval("approval:901").unwrap(), ("901".into(), None));
        assert_eq!(refs::decode_okr_progress("okr_objective:11").unwrap(), ("objective", "11".into()));
        assert_eq!(refs::decode_okr_progress("okr_kr:22").unwrap(), ("kr", "22".into()));
        assert!(refs::decode_okr_progress("okr_owner:33").is_err());
        assert!(refs::decode_task("mail_thread:abc").is_err());
    }

    #[test]
    fn references_deduplicate_cap_at_200_sanitize_labels_and_respect_frame_limit() {
        let items: Vec<Value> = (0..250)
            .map(|i| {
                json!({
                    "guid": format!("task_{}", i % 220),
                    "summary": format!("Title\n{}\t{}", i, "字".repeat(400)),
                    "app_link": if i == 0 { "http://user:pass@evil.example/x" } else { "https://acme.feishu.cn/task/1" },
                })
            })
            .collect();
        let extracted = refs::extract_references("tasks_list", &json!({"items": items}), None);
        assert_eq!(extracted.len(), 200);
        assert!(extracted[0].get("url").is_none(), "userinfo URL must be dropped");
        assert_eq!(extracted[1]["url"], "https://acme.feishu.cn/task/1");
        let title = extracted[0]["title"].as_str().unwrap();
        assert!(!title.contains('\n') && !title.contains('\t'));
        assert!(title.len() <= 1024);

        // Large body keeps payload intact and trims references to stay within MAX_RESULT_BYTES.
        let mut big_res = json!({"content": "a".repeat(MAX_RESULT_BYTES - 512)});
        attach_references(&mut big_res, extracted);
        let total = serde_json::to_string(&big_res).unwrap().len();
        assert!(total <= MAX_RESULT_BYTES, "total {total} exceeded {MAX_RESULT_BYTES}");
        assert!(big_res["references"].as_array().is_none_or(|a| a.len() < 200));
    }

    #[test]
    fn docs_meta_mutual_exclusion_and_gateway_param_validation() {
        assert!(build_gateway_params("docs_meta", &json!({})).is_err());
        assert!(
            build_gateway_params(
                "docs_meta",
                &json!({"url": "https://a.feishu.cn/docx/1", "kind": "docx", "token": "t"})
            )
            .is_err()
        );
        assert!(
            build_gateway_params(
                "docs_meta",
                &json!({"reference": "doc:kt:docx:t", "url": "https://a.feishu.cn/docx/1"})
            )
            .is_err()
        );
        assert!(build_gateway_params("docs_meta", &json!({"kind": "docx"})).is_err());

        let m1 = build_gateway_params("docs_meta", &json!({"reference": "wiki_node:9:wik1"})).unwrap();
        assert_eq!(m1, json!({"kind": "wiki", "token": "wik1"}));
        let m2 = build_gateway_params("docs_meta", &json!({"url": "https://a.feishu.cn/docx/1"})).unwrap();
        assert_eq!(m2, json!({"url": "https://a.feishu.cn/docx/1"}));
        let m3 = build_gateway_params("docs_meta", &json!({"kind": "sheet", "token": "shtcn1"})).unwrap();
        assert_eq!(m3, json!({"kind": "sheets", "token": "shtcn1"}));

        // PR #10 follow-up: docs_meta rejects unsafe URLs, unknown kinds, and invalid tokens.
        assert!(build_gateway_params("docs_meta", &json!({"url": "javascript:alert(1)"})).is_err());
        assert!(build_gateway_params("docs_meta", &json!({"url": "http://user:pass@acme.feishu.cn/docx/1"})).is_err());
        assert!(build_gateway_params("docs_meta", &json!({"kind": "evil", "token": "doccn1"})).is_err());
        assert!(build_gateway_params("docs_meta", &json!({"kind": "docx", "token": "doc:bad"})).is_err());
        assert!(build_gateway_params("docs_meta", &json!({"kind": "docx", "token": "doc bad"})).is_err());
        assert!(build_gateway_params("meetings_ai_summary", &json!({"reference": "meeting_id:99"})).is_err());
        assert_eq!(
            build_gateway_params("meetings_ai_summary", &json!({"reference": "meeting:h1"})).unwrap(),
            json!({"history_id": "h1"})
        );

        assert!(build_gateway_params("approval_get", &json!({"reference": "approval:1", "file_urls": true})).is_err());
        assert!(build_gateway_params("people_batch", &json!({"users": []})).is_err());
        assert!(build_gateway_params("people_batch", &json!({"users": vec!["1"; 201]})).is_err());
        assert_eq!(build_gateway_params("org_department", &json!({})).unwrap(), json!({"department": "0"}));
        assert_eq!(build_gateway_params("okr_periods", &json!({})).unwrap(), json!({"owner": "me"}));
    }
}
