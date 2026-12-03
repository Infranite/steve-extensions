//! Typed `external_id` reference encoding, decoding, sanitization, and per-domain extraction.

use std::collections::HashSet;

use serde_json::{Value, json};
use steve_channel_api::ChannelError;

use crate::gateway::link::Identity;
use crate::map;

/// Hub `register_connector_result` enforces at most 200 references per response.
pub const MAX_REFERENCES: usize = 200;
const MAX_EXTERNAL_ID_BYTES: usize = 512;
const MAX_LABEL_BYTES: usize = 1024;
const MAX_URL_BYTES: usize = 2048;

const RESERVED_WIKI_PATH_SEGMENTS: &[&str] = &["space", "spaces", "settings", "home", "search"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DocTarget {
    Url(String),
    KindToken { kind: String, token: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WikiTreeTarget {
    Space(String),
    Node { space: String, token: String },
}

fn invalid_ref(reason_code: &'static str) -> ChannelError {
    ChannelError::invalid_field("reference", reason_code)
}

pub fn component_ok(s: &str) -> bool {
    !s.is_empty() && !s.contains(':') && !s.chars().any(|c| c.is_control() || c.is_whitespace())
}

pub fn external_id_ok(s: &str) -> bool {
    !s.is_empty() && s.len() <= MAX_EXTERNAL_ID_BYTES && !s.chars().any(char::is_control)
}

pub fn safe_url(raw: &str) -> Option<&str> {
    let s = raw.trim();
    if s.is_empty() || s.len() > MAX_URL_BYTES || s.chars().any(char::is_control) {
        return None;
    }
    url::Url::parse(s)
        .ok()
        .filter(|u| matches!(u.scheme(), "http" | "https") && u.username().is_empty() && u.password().is_none())
        .map(|_| s)
}

pub fn clean_label(raw: &str) -> Option<String> {
    let filtered: String = raw.chars().filter(|c| !c.is_control()).collect();
    let trimmed = filtered.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut out = trimmed.to_string();
    if out.len() > MAX_LABEL_BYTES {
        let mut end = MAX_LABEL_BYTES;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
        let trimmed_end = out.trim_end().len();
        out.truncate(trimmed_end);
    }
    (!out.is_empty()).then_some(out)
}

pub fn doc_link_kind(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "wiki" => Some("wiki"),
        "docx" => Some("docx"),
        "doc" | "docs" => Some("docs"),
        "sheet" | "sheets" => Some("sheets"),
        "base" | "bitable" => Some("base"),
        "app" => Some("app"),
        "mindnote" | "mindnotes" => Some("mindnote"),
        "slide" | "slides" => Some("slides"),
        "file" => Some("file"),
        "whiteboard" => Some("whiteboard"),
        "record" => Some("record"),
        _ => None,
    }
}

pub fn encode_single(prefix: &str, id: &str) -> Option<String> {
    if !component_ok(id) {
        return None;
    }
    let ext = format!("{prefix}:{id}");
    external_id_ok(&ext).then_some(ext)
}

pub fn encode_pair(prefix: &str, a: &str, b: &str) -> Option<String> {
    if !component_ok(a) || !component_ok(b) {
        return None;
    }
    let ext = format!("{prefix}:{a}:{b}");
    external_id_ok(&ext).then_some(ext)
}

pub fn encode_doc(url: Option<&str>, kind: Option<&str>, token: Option<&str>) -> Option<String> {
    if let Some(u) = url.and_then(safe_url) {
        let ext = format!("doc:url:{u}");
        if external_id_ok(&ext) {
            return Some(ext);
        }
    }
    let kind = kind.and_then(doc_link_kind)?;
    let token = token.map(str::trim).filter(|t| component_ok(t))?;
    let ext = format!("doc:kt:{kind}:{token}");
    external_id_ok(&ext).then_some(ext)
}

pub fn encode_approval(instance: &str, task: Option<&str>) -> Option<String> {
    match task.map(str::trim).filter(|t| !t.is_empty()) {
        Some(t) if component_ok(t) => {
            encode_pair("approval", instance, t).or_else(|| encode_single("approval", instance))
        }
        _ => encode_single("approval", instance),
    }
}

fn decode_single<'a>(s: &'a str, prefix: &str, reason_code: &'static str) -> Result<&'a str, ChannelError> {
    let invalid = || invalid_ref(reason_code);
    let rest = s.strip_prefix(prefix).and_then(|r| r.strip_prefix(':')).ok_or_else(invalid)?;
    if !component_ok(rest) {
        return Err(invalid());
    }
    Ok(rest)
}

fn decode_pair<'a>(s: &'a str, prefix: &str, reason_code: &'static str) -> Result<(&'a str, &'a str), ChannelError> {
    let invalid = || invalid_ref(reason_code);
    let rest = s.strip_prefix(prefix).and_then(|r| r.strip_prefix(':')).ok_or_else(invalid)?;
    let (a, b) = rest.split_once(':').ok_or_else(invalid)?;
    if !component_ok(a) || !component_ok(b) {
        return Err(invalid());
    }
    Ok((a, b))
}

pub fn decode_doc_target(s: &str) -> Result<DocTarget, ChannelError> {
    if let Some(url) = s.strip_prefix("doc:url:") {
        let valid = safe_url(url).ok_or_else(|| invalid_ref("invalid_doc_url_reference"))?;
        return Ok(DocTarget::Url(valid.to_string()));
    }
    if let Some(rest) = s.strip_prefix("doc:kt:") {
        let (kind, token) = rest.split_once(':').ok_or_else(|| invalid_ref("invalid_doc_token_reference"))?;
        let Some(canonical) = doc_link_kind(kind).filter(|_| component_ok(token)) else {
            return Err(invalid_ref("invalid_doc_kind_or_token_reference"));
        };
        return Ok(DocTarget::KindToken { kind: canonical.to_string(), token: token.to_string() });
    }
    if let Ok((_, token)) = decode_pair(s, "wiki_node", "expected_wiki_node_reference") {
        return Ok(DocTarget::KindToken { kind: "wiki".to_string(), token: token.to_string() });
    }
    Err(invalid_ref("expected_doc_or_wiki_node_reference"))
}

pub fn decode_wiki_tree(s: &str) -> Result<WikiTreeTarget, ChannelError> {
    if let Ok(space) = decode_single(s, "wiki_space", "expected_wiki_space_reference") {
        return Ok(WikiTreeTarget::Space(space.to_string()));
    }
    if let Ok((space, token)) = decode_pair(s, "wiki_node", "expected_wiki_node_reference") {
        return Ok(WikiTreeTarget::Node { space: space.to_string(), token: token.to_string() });
    }
    Err(invalid_ref("expected_wiki_space_or_node_reference"))
}

pub fn decode_wiki_node(s: &str) -> Result<(String, String), ChannelError> {
    let (space, token) = decode_pair(s, "wiki_node", "expected_wiki_node_reference")?;
    Ok((space.to_string(), token.to_string()))
}

pub fn decode_wiki_path_token(s: &str) -> Result<String, ChannelError> {
    if let Ok((_, token)) = decode_pair(s, "wiki_node", "expected_wiki_node_reference") {
        return Ok(token.to_string());
    }
    if let Some(rest) = s.strip_prefix("doc:kt:")
        && let Some((kind, token)) = rest.split_once(':')
        && kind == "wiki"
        && component_ok(token)
    {
        return Ok(token.to_string());
    }
    if let Some(url) = s.strip_prefix("doc:url:").and_then(safe_url)
        && let Ok(parsed) = url::Url::parse(url)
        && let Some(segs) = parsed.path_segments()
    {
        let parts: Vec<&str> = segs.filter(|seg| !seg.is_empty()).collect();
        if let ["wiki", token] = parts.as_slice()
            && component_ok(token)
            && !token.contains('%')
            && !RESERVED_WIKI_PATH_SEGMENTS.iter().any(|r| r.eq_ignore_ascii_case(token))
        {
            return Ok((*token).to_string());
        }
    }
    Err(invalid_ref("expected_wiki_node_reference"))
}

pub fn decode_drive_folder(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "drive_folder", "expected_drive_folder_reference").map(str::to_string)
}

pub fn decode_task(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "task", "expected_task_reference").map(str::to_string)
}

pub fn decode_task_list(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "task_list", "expected_task_list_reference").map(str::to_string)
}

pub fn decode_meeting_history(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "meeting", "expected_meeting_reference").map(str::to_string)
}

pub fn decode_minutes(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "minutes", "expected_minutes_reference").map(str::to_string)
}

pub fn decode_approval(s: &str) -> Result<(String, Option<String>), ChannelError> {
    if let Ok((inst, task)) = decode_pair(s, "approval", "expected_approval_reference") {
        return Ok((inst.to_string(), Some(task.to_string())));
    }
    let inst = decode_single(s, "approval", "expected_approval_reference")?;
    Ok((inst.to_string(), None))
}

pub fn decode_mail_thread(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "mail_thread", "expected_mail_thread_reference").map(str::to_string)
}

pub fn decode_mail_message(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "mail_message", "expected_mail_message_reference").map(str::to_string)
}

pub fn decode_okr_owner(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "okr_owner", "expected_okr_owner_reference").map(str::to_string)
}

pub fn decode_okr(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "okr", "expected_okr_reference").map(str::to_string)
}

pub fn decode_okr_progress(s: &str) -> Result<(&'static str, String), ChannelError> {
    if let Ok(id) = decode_single(s, "okr_objective", "expected_okr_objective_reference") {
        return Ok(("objective", id.to_string()));
    }
    if let Ok(id) = decode_single(s, "okr_kr", "expected_okr_kr_reference") {
        return Ok(("kr", id.to_string()));
    }
    Err(invalid_ref("expected_okr_objective_or_kr_reference"))
}

pub fn decode_person(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "person", "expected_person_reference").map(str::to_string)
}

pub fn decode_department(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "department", "expected_department_reference").map(str::to_string)
}

pub fn decode_user_group(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "user_group", "expected_user_group_reference").map(str::to_string)
}

pub fn decode_team(s: &str) -> Result<String, ChannelError> {
    decode_single(s, "team", "expected_team_reference").map(str::to_string)
}

#[derive(Default)]
pub struct RefCollector {
    seen: HashSet<String>,
    items: Vec<Value>,
}

impl RefCollector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(
        &mut self,
        external_id: Option<String>,
        original_type: &str,
        title: Option<&str>,
        name: Option<&str>,
        url: Option<&str>,
    ) {
        if self.items.len() >= MAX_REFERENCES {
            return;
        }
        let Some(ext) = external_id.filter(|s| external_id_ok(s)) else {
            return;
        };
        if !external_id_ok(original_type) || !self.seen.insert(ext.clone()) {
            return;
        }
        let mut entry = json!({
            "kind": "reference",
            "external_id": ext,
            "original_type": original_type,
        });
        if let Some(t) = title.and_then(clean_label) {
            entry["title"] = t.into();
        }
        if let Some(n) = name.and_then(clean_label) {
            entry["name"] = n.into();
        }
        if let Some(u) = url.and_then(safe_url) {
            entry["url"] = u.into();
        }
        self.items.push(entry);
    }

    fn person(&mut self, id: Option<&str>, name: Option<&str>) {
        if let Some(id) = id.map(str::trim).filter(|s| !s.is_empty()) {
            self.push(encode_single("person", id), "person", None, name, None);
        }
    }

    fn single(
        &mut self,
        prefix: &str,
        orig_type: &str,
        id: Option<&str>,
        title: Option<&str>,
        name: Option<&str>,
        url: Option<&str>,
    ) {
        if let Some(id) = id.map(str::trim).filter(|s| !s.is_empty()) {
            self.push(encode_single(prefix, id), orig_type, title, name, url);
        }
    }

    pub fn into_vec(self) -> Vec<Value> {
        self.items
    }
}

fn str_field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())
}

fn arr_field<'a>(v: &'a Value, key: &str) -> &'a [Value] {
    v.get(key).and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[])
}

fn user_display(u: &Value) -> Option<&str> {
    str_field(u, "name").or_else(|| str_field(u, "en_name"))
}

fn extract_task(c: &mut RefCollector, t: &Value, include_people: bool) {
    let guid = str_field(t, "guid");
    c.single("task", "task", guid, str_field(t, "summary"), None, str_field(t, "app_link"));
    c.single("task", "task", str_field(t, "parent"), None, None, None);
    for l in arr_field(t, "lists") {
        c.single("task_list", "task_list", str_field(l, "guid"), None, str_field(l, "name"), None);
    }
    if include_people {
        c.person(str_field(t, "creator"), None);
        for a in arr_field(t, "assignees") {
            if str_field(a, "kind") == Some("user") {
                c.person(str_field(a, "id"), None);
            }
            c.person(str_field(a, "assigner"), None);
        }
        for f in arr_field(t, "followers") {
            c.person(f.as_str(), None);
        }
    }
}

fn extract_meeting_person(c: &mut RefCollector, p: &Value) {
    if matches!(str_field(p, "kind"), None | Some("person")) {
        c.person(str_field(p, "id"), str_field(p, "name"));
    }
}

fn extract_meeting_detail(c: &mut RefCollector, m: &Value) {
    for r in arr_field(m, "recordings") {
        c.single("minutes", "minutes", str_field(r, "token"), str_field(r, "title"), None, str_field(r, "url"));
        if let Some(owner) = r.get("owner") {
            extract_meeting_person(c, owner);
        }
    }
    for n in arr_field(m, "notes") {
        let ext = encode_doc(str_field(n, "url"), str_field(n, "object_type"), str_field(n, "token"));
        c.push(ext, "doc", str_field(n, "title"), None, str_field(n, "url"));
        if let Some(owner) = n.get("owner") {
            extract_meeting_person(c, owner);
        }
    }
    for d in arr_field(m, "shared_docs") {
        let ext = encode_doc(str_field(d, "url"), None, None);
        c.push(ext, "doc", str_field(d, "title"), None, str_field(d, "url"));
        for p in arr_field(d, "presenters") {
            extract_meeting_person(c, p);
        }
    }
    if let Some(cr) = m.get("chat_record") {
        let ext = encode_doc(str_field(cr, "url"), None, None);
        c.push(ext, "doc", str_field(cr, "title"), None, str_field(cr, "url"));
    }
    if let Some(host) = m.get("host") {
        extract_meeting_person(c, host);
    }
    for p in arr_field(m, "participants") {
        extract_meeting_person(c, p);
    }
}

fn extract_approval_form_refs(c: &mut RefCollector, fields: &[Value]) {
    for f in fields {
        for link in arr_field(f, "links") {
            c.single("approval", "approval", str_field(link, "instance"), str_field(link, "title"), None, None);
        }
        for p in arr_field(f, "people") {
            c.person(str_field(p, "user"), str_field(p, "name"));
        }
        for row in arr_field(f, "rows") {
            if let Some(sub) = row.as_array() {
                extract_approval_form_refs(c, sub);
            }
        }
    }
}

fn extract_wiki_node(c: &mut RefCollector, n: &Value) {
    if let (Some(space), Some(token)) = (str_field(n, "space"), str_field(n, "token")) {
        c.push(encode_pair("wiki_node", space, token), "wiki_node", str_field(n, "title"), None, str_field(n, "url"));
    }
    if let Some(sc) = n.get("shortcut_of")
        && let (Some(space), Some(token)) = (str_field(sc, "space"), str_field(sc, "token"))
    {
        c.push(encode_pair("wiki_node", space, token), "wiki_node", str_field(n, "title"), None, None);
    }
}

fn extract_okr_person(c: &mut RefCollector, p: &Value, owners_first: bool) {
    if owners_first {
        c.single("okr_owner", "okr_owner", str_field(p, "id"), None, str_field(p, "name"), None);
    } else {
        c.person(str_field(p, "lark_user"), str_field(p, "name"));
    }
}

/// Extracts Hub-bound `references` from a gateway read response (`<= 200` unique entries).
pub fn extract_references(op_name: &str, result: &Value, me: Option<&Identity>) -> Vec<Value> {
    let mut c = RefCollector::new();
    match op_name {
        "search_messages" | "search_mentions" => {
            for item in arr_field(result, "items") {
                c.person(str_field(item, "sender"), str_field(item, "sender_name"));
            }
        }
        "search_docs" => {
            for item in arr_field(result, "items") {
                let raw_kinds = [str_field(item, "doc_type"), str_field(item, "obj_type"), str_field(item, "kind")];
                let is_folder = raw_kinds.into_iter().flatten().any(|k| k.eq_ignore_ascii_case("folder"));
                let url = str_field(item, "url");
                let title = str_field(item, "title");
                let token = str_field(item, "token");
                if is_folder {
                    c.single("drive_folder", "drive_folder", token, None, title, url);
                } else {
                    let kind_hint = raw_kinds.into_iter().flatten().find_map(doc_link_kind);
                    c.push(encode_doc(url, kind_hint, token), "doc", title, None, url);
                }
            }
            for item in arr_field(result, "items") {
                c.single(
                    "wiki_space",
                    "wiki_space",
                    str_field(item, "space"),
                    None,
                    str_field(item, "space_name"),
                    None,
                );
                c.person(str_field(item, "owner"), str_field(item, "owner_name"));
            }
        }
        "docs_recent" => {
            for item in arr_field(result, "items") {
                let obj_type = str_field(item, "obj_type");
                let url = str_field(item, "url");
                let title = str_field(item, "title");
                let token = str_field(item, "token");
                if obj_type == Some("folder") {
                    c.single("drive_folder", "drive_folder", token, None, title, url);
                } else {
                    c.push(encode_doc(url, obj_type, token), "doc", title, None, url);
                }
            }
            for item in arr_field(result, "items") {
                if let Some(owner) = item.get("owner") {
                    c.person(str_field(owner, "id"), str_field(owner, "name"));
                }
            }
        }
        "docs_meta" => {
            let obj_type = str_field(result, "obj_type");
            let url = str_field(result, "url");
            let title = str_field(result, "title");
            let token = str_field(result, "token");
            if obj_type == Some("folder") {
                c.single("drive_folder", "drive_folder", token, None, title, url);
            } else {
                c.push(encode_doc(url, obj_type, token), "doc", title, None, url);
            }
            if let Some(wiki) = result.get("wiki")
                && let (Some(space), Some(wtoken)) = (str_field(wiki, "space"), str_field(wiki, "token"))
            {
                c.push(encode_pair("wiki_node", space, wtoken), "wiki_node", title, None, url);
                c.single("wiki_space", "wiki_space", Some(space), None, None, None);
            }
            let path = arr_field(result, "path");
            // In docs.meta, the final `path` entry is the document itself; earlier entries are parent folders.
            for folder in path.iter().take(path.len().saturating_sub(1)) {
                c.single(
                    "drive_folder",
                    "drive_folder",
                    str_field(folder, "token"),
                    None,
                    str_field(folder, "name"),
                    None,
                );
            }
            if let Some(owner) = result.get("owner") {
                c.person(str_field(owner, "id"), str_field(owner, "name"));
            }
        }
        "docs_read" => {
            let url = str_field(result, "url");
            let title = str_field(result, "title");
            c.push(encode_doc(url, Some("docx"), str_field(result, "token")), "doc", title, None, url);
            if let Some(wiki) = result.get("wiki")
                && let (Some(space), Some(wtoken)) = (str_field(wiki, "space"), str_field(wiki, "token"))
            {
                c.push(encode_pair("wiki_node", space, wtoken), "wiki_node", title, None, url);
                c.single("wiki_space", "wiki_space", Some(space), None, None, None);
            }
            if let Some(owner) = result.get("owner") {
                c.person(str_field(owner, "id"), str_field(owner, "name"));
            }
        }
        "wiki_spaces" => {
            for s in arr_field(result, "spaces") {
                let id = str_field(s, "id");
                let name = str_field(s, "name");
                c.single("wiki_space", "wiki_space", id, None, name, None);
            }
            for s in arr_field(result, "spaces") {
                if let (Some(id), Some(home)) = (str_field(s, "id"), str_field(s, "home")) {
                    c.push(encode_pair("wiki_node", id, home), "wiki_node", str_field(s, "name"), None, None);
                }
            }
        }
        "wiki_tree" => {
            for n in arr_field(result, "roots") {
                extract_wiki_node(&mut c, n);
            }
            if let Some(children) = result.get("children").and_then(Value::as_object) {
                for list in children.values() {
                    if let Some(nodes) = list.as_array() {
                        for n in nodes {
                            extract_wiki_node(&mut c, n);
                        }
                    }
                }
            }
            if let Some(s) = result.get("space") {
                c.single("wiki_space", "wiki_space", str_field(s, "id"), None, str_field(s, "name"), None);
            }
        }
        "wiki_children" => {
            for n in arr_field(result, "nodes") {
                extract_wiki_node(&mut c, n);
            }
        }
        "wiki_path" => {
            for n in arr_field(result, "nodes") {
                extract_wiki_node(&mut c, n);
            }
            if let Some(s) = result.get("space") {
                c.single("wiki_space", "wiki_space", str_field(s, "id"), None, str_field(s, "name"), None);
            }
        }
        "drive_list" => {
            for item in arr_field(result, "items") {
                let url = str_field(item, "url");
                let title = str_field(item, "title");
                let token = str_field(item, "token");
                if str_field(item, "kind") == Some("folder") {
                    c.single("drive_folder", "drive_folder", token, None, title, url);
                } else {
                    c.push(encode_doc(url, str_field(item, "obj_type"), token), "doc", title, None, url);
                }
            }
            for folder in arr_field(result, "path") {
                c.single(
                    "drive_folder",
                    "drive_folder",
                    str_field(folder, "token"),
                    None,
                    str_field(folder, "name"),
                    None,
                );
            }
            for item in arr_field(result, "items") {
                if let Some(owner) = item.get("owner") {
                    c.person(str_field(owner, "id"), str_field(owner, "name"));
                }
            }
        }
        "tasks_list" | "tasks_subtasks" => {
            for t in arr_field(result, "items") {
                extract_task(&mut c, t, false);
            }
            for t in arr_field(result, "items") {
                extract_task(&mut c, t, true);
            }
        }
        "tasks_search" => {
            for hit in arr_field(result, "items") {
                if let Some(t) = hit.get("task") {
                    extract_task(&mut c, t, false);
                }
            }
            for hit in arr_field(result, "items") {
                if let Some(t) = hit.get("task") {
                    extract_task(&mut c, t, true);
                }
            }
        }
        "tasks_get" => extract_task(&mut c, result, true),
        "tasks_activity" | "task_lists_activity" => {
            for item in arr_field(result, "items") {
                c.single("task", "task", str_field(item, "task"), None, None, None);
                for l in arr_field(item, "lists") {
                    c.single("task_list", "task_list", str_field(l, "guid"), None, str_field(l, "name"), None);
                }
                c.person(str_field(item, "operator"), None);
            }
        }
        "tasks_comments" => {
            for item in arr_field(result, "items") {
                c.person(str_field(item, "author"), None);
            }
        }
        "task_lists_list" => {
            for item in arr_field(result, "items") {
                c.single("task_list", "task_list", str_field(item, "guid"), None, str_field(item, "name"), None);
            }
            for item in arr_field(result, "items") {
                c.person(str_field(item, "owner"), None);
            }
        }
        "task_lists_get" => {
            c.single("task_list", "task_list", str_field(result, "guid"), None, str_field(result, "name"), None);
            for sec in arr_field(result, "sections") {
                for t in arr_field(sec, "tasks") {
                    extract_task(&mut c, t, false);
                }
            }
            c.person(str_field(result, "owner"), None);
            for sec in arr_field(result, "sections") {
                for t in arr_field(sec, "tasks") {
                    extract_task(&mut c, t, true);
                }
            }
        }
        "task_lists_members" => {
            for item in arr_field(result, "items") {
                if str_field(item, "kind") == Some("user") {
                    c.person(str_field(item, "id"), str_field(item, "name"));
                }
            }
        }
        "meetings_history" => {
            for item in arr_field(result, "items") {
                c.single("meeting", "meeting", str_field(item, "history_id"), str_field(item, "topic"), None, None);
            }
            for item in arr_field(result, "items") {
                if let Some(call) = item.get("call") {
                    c.person(str_field(call, "peer"), None);
                }
            }
        }
        "meetings_ongoing" => {
            for m in arr_field(result, "items") {
                c.single("meeting", "meeting", str_field(m, "history_id"), str_field(m, "topic"), None, None);
            }
            for m in arr_field(result, "items") {
                extract_meeting_detail(&mut c, m);
            }
        }
        "meetings_get" => extract_meeting_detail(&mut c, result),
        "meetings_ai_summary" => {
            for sp in arr_field(result, "speakers") {
                if let Some(person) = sp.get("speaker") {
                    extract_meeting_person(&mut c, person);
                }
            }
            for hl in arr_field(result, "highlights") {
                if let Some(person) = hl.get("speaker") {
                    extract_meeting_person(&mut c, person);
                }
            }
            for td in arr_field(result, "todos") {
                for p in arr_field(td, "assignees") {
                    extract_meeting_person(&mut c, p);
                }
            }
        }
        "minutes_list" | "minutes_search" => {
            for item in arr_field(result, "items") {
                c.single(
                    "minutes",
                    "minutes",
                    str_field(item, "token"),
                    str_field(item, "topic"),
                    None,
                    str_field(item, "url"),
                );
            }
        }
        "minutes_get" => {
            c.single(
                "minutes",
                "minutes",
                str_field(result, "token"),
                str_field(result, "topic"),
                None,
                str_field(result, "url"),
            );
            if let Some(owner) = result.get("owner") {
                extract_meeting_person(&mut c, owner);
            }
            for p in arr_field(result, "participants") {
                extract_meeting_person(&mut c, p);
            }
        }
        "minutes_transcript" => {
            for sp in arr_field(result, "speakers") {
                extract_meeting_person(&mut c, sp);
            }
        }
        "approval_list" => {
            for item in arr_field(result, "items") {
                if item.get("native").and_then(Value::as_bool) == Some(true)
                    && let Some(inst) = str_field(item, "instance")
                {
                    let ext = encode_approval(inst, str_field(item, "task"));
                    c.push(ext, "approval", str_field(item, "title"), None, str_field(item, "lark_url"));
                }
            }
            for item in arr_field(result, "items") {
                if let Some(init) = item.get("initiator") {
                    c.person(str_field(init, "user"), str_field(init, "name"));
                }
            }
        }
        "approval_get" => {
            extract_approval_form_refs(&mut c, arr_field(result, "form"));
            if let Some(init) = result.get("initiator") {
                c.person(str_field(init, "user"), str_field(init, "name"));
            }
            for step in arr_field(result, "process") {
                if let Some(nodes) = step.as_array() {
                    for node in nodes {
                        for p in arr_field(node, "operators").iter().chain(arr_field(node, "targets")) {
                            c.person(str_field(p, "user"), str_field(p, "name"));
                        }
                    }
                }
            }
        }
        "mail_threads" => {
            for t in arr_field(result, "threads") {
                c.single("mail_thread", "mail_thread", str_field(t, "thread_id"), str_field(t, "subject"), None, None);
            }
            for t in arr_field(result, "threads") {
                c.single(
                    "mail_message",
                    "mail_message",
                    str_field(t, "message_id"),
                    str_field(t, "subject"),
                    None,
                    None,
                );
            }
        }
        "mail_thread" => {
            for m in arr_field(result, "messages") {
                c.single(
                    "mail_message",
                    "mail_message",
                    str_field(m, "message_id"),
                    str_field(m, "subject"),
                    None,
                    None,
                );
            }
        }
        "mail_message" => {
            c.single(
                "mail_thread",
                "mail_thread",
                str_field(result, "thread_id"),
                str_field(result, "subject"),
                None,
                None,
            );
        }
        "okr_people" => {
            for owners_first in [true, false] {
                if let Some(s) = result.get("self") {
                    extract_okr_person(&mut c, s, owners_first);
                }
                if let Some(l) = result.get("leader") {
                    extract_okr_person(&mut c, l, owners_first);
                }
                for list in ["dotted_leaders", "peers", "underlings"] {
                    for p in arr_field(result, list) {
                        extract_okr_person(&mut c, p, owners_first);
                    }
                }
            }
        }
        "okr_periods" => {
            for p in arr_field(result, "periods") {
                c.single("okr", "okr", str_field(p, "okr"), None, str_field(p, "name"), None);
            }
            c.single("okr_owner", "okr_owner", str_field(result, "owner"), None, None, None);
        }
        "okr_get" => {
            for obj in arr_field(result, "objectives") {
                c.single("okr_objective", "okr_objective", str_field(obj, "id"), str_field(obj, "text"), None, None);
                for kr in arr_field(obj, "key_results") {
                    c.single("okr_kr", "okr_kr", str_field(kr, "id"), str_field(kr, "text"), None, None);
                }
            }
            for obj in arr_field(result, "objectives") {
                for aligned in arr_field(obj, "aligned_to").iter().chain(arr_field(obj, "aligned_from")) {
                    c.single("okr", "okr", str_field(aligned, "okr"), None, str_field(aligned, "period_name"), None);
                    c.single(
                        "okr_objective",
                        "okr_objective",
                        str_field(aligned, "id"),
                        str_field(aligned, "text"),
                        None,
                        None,
                    );
                    c.single("okr_owner", "okr_owner", str_field(aligned, "owner_id"), None, None, None);
                }
            }
            if let Some(owner) = result.get("owner") {
                extract_okr_person(&mut c, owner, true);
                extract_okr_person(&mut c, owner, false);
            } else {
                c.single("okr_owner", "okr_owner", str_field(result, "owner_id"), None, None, None);
            }
        }
        "okr_resolve" => {
            c.single("okr_owner", "okr_owner", str_field(result, "owner"), None, None, None);
            c.person(str_field(result, "user"), None);
        }
        "people_search" => {
            for hit in arr_field(result, "items") {
                if let Some(u) = hit.get("user") {
                    c.person(str_field(u, "id"), user_display(u));
                }
            }
        }
        "people_batch" => {
            for p in arr_field(result, "people") {
                c.person(str_field(p, "id"), user_display(p));
            }
        }
        "people_get" => {
            if let Some(p) = result.get("person") {
                c.person(str_field(p, "id"), user_display(p));
            }
            c.person(str_field(result, "manager"), None);
            if let Some(depts) = result.get("departments") {
                for path in arr_field(depts, "paths") {
                    if path.get("accessible").and_then(Value::as_bool) == Some(true) {
                        for node in arr_field(path, "nodes") {
                            c.single(
                                "department",
                                "department",
                                str_field(node, "id"),
                                None,
                                str_field(node, "name"),
                                None,
                            );
                        }
                    }
                }
            }
        }
        "org_root" => {
            for d in arr_field(result, "departments") {
                c.single("department", "department", str_field(d, "id"), None, str_field(d, "name"), None);
            }
            if let Some(identity) = me {
                let name = map::display(&identity.user);
                c.person(Some(&identity.user.id), name.as_deref().or(Some("self")));
            }
            for d in arr_field(result, "departments") {
                c.person(str_field(d, "leader"), None);
                for l in arr_field(d, "leaders") {
                    c.person(str_field(l, "user"), None);
                }
            }
        }
        "org_department" => {
            for d in arr_field(result, "sub_departments") {
                c.single("department", "department", str_field(d, "id"), None, str_field(d, "name"), None);
            }
            for m in arr_field(result, "members") {
                c.person(str_field(m, "id"), user_display(m));
            }
            if let Some(leader) = result.get("leader") {
                c.person(str_field(leader, "id"), user_display(leader));
            }
            for d in arr_field(result, "path") {
                c.single("department", "department", str_field(d, "id"), None, str_field(d, "name"), None);
            }
            if let Some(dept) = result.get("department")
                && let Some(id) = str_field(dept, "id").filter(|id| *id != "0")
            {
                c.single("department", "department", Some(id), None, str_field(dept, "name"), None);
            }
        }
        "org_report_line" => {
            for entry in arr_field(result, "chain") {
                if let Some(p) = entry.get("person") {
                    c.person(str_field(p, "id"), user_display(p));
                }
            }
        }
        "org_reports" => {
            for entry in arr_field(result, "items") {
                if let Some(p) = entry.get("person") {
                    c.person(str_field(p, "id"), user_display(p));
                }
            }
            if let Some(leader) = result.get("leader") {
                c.person(str_field(leader, "id"), user_display(leader));
            }
        }
        "org_user_groups" => {
            for g in arr_field(result, "groups") {
                c.single("user_group", "user_group", str_field(g, "id"), None, str_field(g, "name"), None);
            }
        }
        "org_user_group_members" => {
            for u in arr_field(result, "members") {
                c.person(str_field(u, "id"), user_display(u));
            }
        }
        "teams_list" => {
            for t in arr_field(result, "teams") {
                c.single("team", "team", str_field(t, "id"), None, str_field(t, "name"), None);
            }
            for t in arr_field(result, "teams") {
                c.person(str_field(t, "owner"), None);
            }
        }
        "teams_get" => {
            if let Some(t) = result.get("team") {
                c.single("team", "team", str_field(t, "id"), None, str_field(t, "name"), None);
                c.person(str_field(t, "owner"), None);
            }
        }
        "teams_members" => {
            for m in arr_field(result, "members") {
                if str_field(m, "kind") == Some("user")
                    && let Some(u) = m.get("user")
                {
                    c.person(str_field(u, "id"), user_display(u));
                }
            }
        }
        "teams_people" => {
            for tp in arr_field(result, "people") {
                if let Some(u) = tp.get("user") {
                    c.person(str_field(u, "id"), user_display(u));
                }
            }
        }
        _ => {}
    }
    c.into_vec()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        DocTarget, component_ok, decode_doc_target, decode_meeting_history, decode_wiki_path_token, extract_references,
    };

    #[test]
    fn decode_doc_target_normalizes_alias_kinds() {
        assert_eq!(
            decode_doc_target("doc:kt:sheet:shtcn1").unwrap(),
            DocTarget::KindToken { kind: "sheets".into(), token: "shtcn1".into() }
        );
        assert_eq!(
            decode_doc_target("doc:kt:doc:doccn1").unwrap(),
            DocTarget::KindToken { kind: "docs".into(), token: "doccn1".into() }
        );
        assert_eq!(
            decode_doc_target("doc:kt:bitable:bascn1").unwrap(),
            DocTarget::KindToken { kind: "base".into(), token: "bascn1".into() }
        );
        assert!(decode_doc_target("doc:kt:unknown:tok1").is_err());
        assert!(decode_doc_target("doc:kt:sheet:tok:extra").is_err());
        assert!(decode_doc_target("doc:kt:sheet:").is_err());
        assert!(decode_doc_target("doc:kt:sheet:tok with space").is_err());
    }

    #[test]
    fn component_ok_rejects_whitespace_colons_and_controls() {
        assert!(component_ok("wikcn_123-abc"));
        assert!(!component_ok(""));
        assert!(!component_ok("   "));
        assert!(!component_ok("tok 1"));
        assert!(!component_ok("tok\t1"));
        assert!(!component_ok("tok:1"));
        assert!(!component_ok("tok\n1"));
    }

    #[test]
    fn decode_wiki_path_token_requires_exact_wiki_node_path() {
        assert_eq!(decode_wiki_path_token("doc:url:https://acme.feishu.cn/wiki/wikcn123").unwrap(), "wikcn123");
        assert_eq!(decode_wiki_path_token("doc:url:https://acme.feishu.cn/wiki/wikcn123/").unwrap(), "wikcn123");
        assert_eq!(decode_wiki_path_token("doc:kt:wiki:wikcn123").unwrap(), "wikcn123");
        assert_eq!(decode_wiki_path_token("wiki_node:sp1:wikcn123").unwrap(), "wikcn123");

        // Tightened rejections: extra prefix/suffix segments, reserved routes, colons, percent encodings.
        assert!(decode_wiki_path_token("doc:url:https://acme.feishu.cn/foo/wiki/wikcn123").is_err());
        assert!(decode_wiki_path_token("doc:url:https://acme.feishu.cn/wiki/wikcn123/extra").is_err());
        assert!(decode_wiki_path_token("doc:url:https://acme.feishu.cn/wiki/space/123").is_err());
        assert!(decode_wiki_path_token("doc:url:https://acme.feishu.cn/wiki/settings").is_err());
        assert!(decode_wiki_path_token("doc:url:https://acme.feishu.cn/wiki/tok:bad").is_err());
        assert!(decode_wiki_path_token("doc:url:https://acme.feishu.cn/wiki/tok%20bad").is_err());
        assert!(decode_meeting_history("meeting_id:99").is_err());
    }

    #[test]
    fn search_docs_resolves_folder_and_falls_back_through_kind_hints() {
        let extracted = extract_references(
            "search_docs",
            &json!({
                "items": [
                    {"token": "fld_a", "kind": "folder", "doc_type": "shortcut", "title": "Shared"},
                    {"token": "wik_b", "kind": "wiki", "doc_type": "shortcut", "title": "Wiki Shortcut"},
                    {"token": "sht_c", "obj_type": "Sheet", "title": "Quarterly"}
                ]
            }),
            None,
        );
        let ids: Vec<&str> = extracted.iter().filter_map(|v| v["external_id"].as_str()).collect();
        assert_eq!(ids, vec!["drive_folder:fld_a", "doc:kt:wiki:wik_b", "doc:kt:sheets:sht_c"]);
    }
}
