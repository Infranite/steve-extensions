//! Static catalog of read-only multi-domain Connector v2 operations and dynamic gating.

use serde_json::{Value, json};

use crate::gateway::link::LinkState;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Capability {
    Search,
    Read,
}

impl Capability {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Search => "search",
            Self::Read => "read",
        }
    }
}

pub struct OpSpec {
    pub name: &'static str,
    pub gw_method: &'static str,
    pub feature: &'static str,
    pub scope: &'static str,
    pub capability: Capability,
    pub bindings: &'static [(&'static str, &'static str)],
    pub resources: &'static [&'static str],
    pub description: &'static str,
    pub schema: fn() -> Value,
}

impl OpSpec {
    pub fn available(&self, st: &LinkState) -> bool {
        st.has_feature(self.feature) && st.has_scope(self.scope)
    }

    pub fn to_manifest_json(&self) -> Value {
        let mut obj = json!({
            "name": self.name,
            "description": self.description,
            "capability": self.capability.as_str(),
            "inputSchema": (self.schema)(),
            "annotations": {
                "readOnlyHint": true,
                "idempotentHint": true,
                "steve": {
                    "resources": self.resources,
                    "asYou": false,
                }
            }
        });
        if !self.bindings.is_empty() {
            let mut map = serde_json::Map::new();
            for &(arg, kind) in self.bindings {
                map.insert(arg.to_string(), Value::String(kind.to_string()));
            }
            obj["bindings"] = Value::Object(map);
        }
        obj
    }
}

pub fn find(name: &str) -> Option<&'static OpSpec> {
    ALL.iter().find(|op| op.name == name)
}

pub fn manifest_operations(st: &LinkState) -> Vec<Value> {
    ALL.iter().filter(|op| op.available(st)).map(OpSpec::to_manifest_json).collect()
}

fn obj_schema(props: Value, required: &[&str]) -> Value {
    let mut schema = json!({
        "type": "object",
        "properties": props,
        "additionalProperties": false,
    });
    if !required.is_empty() {
        schema["required"] = json!(required);
    }
    schema
}

fn empty_schema() -> Value {
    obj_schema(json!({}), &[])
}

fn cursor_schema() -> Value {
    obj_schema(json!({"cursor": {"type": "string"}}), &[])
}

fn ref_only_schema() -> Value {
    obj_schema(json!({"reference": {"type": "string"}}), &["reference"])
}

fn ref_cursor_schema() -> Value {
    obj_schema(json!({"reference": {"type": "string"}, "cursor": {"type": "string"}}), &["reference"])
}

fn search_messages_schema() -> Value {
    obj_schema(
        json!({
            "query": {"type": "string"},
            "chat": {"type": "string"},
            "senders": {"type": "array", "items": {"type": "string"}},
            "mentions": {"type": "array", "items": {"type": "string"}},
            "with": {"type": "array", "items": {"type": "string"}},
            "chat_type": {"type": "string", "enum": ["group", "p2p"]},
            "from_type": {"type": "string", "enum": ["user", "bot"]},
            "attachment_types": {"type": "array", "items": {"type": "string", "enum": ["image", "video", "file", "link", "folder"]}},
            "start_ms": {"type": "integer"},
            "end_ms": {"type": "integer"},
            "all_history": {"type": "boolean"},
            "limit": {"type": "integer", "minimum": 1, "maximum": 50},
            "cursor": {"type": "string"},
        }),
        &[],
    )
}

fn search_mentions_schema() -> Value {
    obj_schema(
        json!({
            "start_ms": {"type": "integer"},
            "end_ms": {"type": "integer"},
            "limit": {"type": "integer", "minimum": 1, "maximum": 50},
            "cursor": {"type": "string"},
        }),
        &[],
    )
}

fn search_chats_schema() -> Value {
    obj_schema(
        json!({
            "query": {"type": "string"},
            "members": {"type": "array", "items": {"type": "string"}},
            "joined": {"type": "boolean"},
            "public": {"type": "boolean"},
            "sort": {"type": "string", "enum": ["default", "updated", "created", "members"]},
            "limit": {"type": "integer", "minimum": 1, "maximum": 50},
            "cursor": {"type": "string"},
        }),
        &["query"],
    )
}

fn search_docs_schema() -> Value {
    obj_schema(
        json!({
            "query": {"type": "string"},
            "owners": {"type": "array", "items": {"type": "string"}},
            "sharers": {"type": "array", "items": {"type": "string"}},
            "chats": {"type": "array", "items": {"type": "string"}},
            "types": {
                "type": "array",
                "items": {
                    "type": "string",
                    "enum": ["doc", "sheet", "bitable", "mindnote", "file", "slide", "wiki", "docx", "folder", "catalog", "slides", "shortcut"]
                }
            },
            "opened_from_ms": {"type": "integer"},
            "opened_until_ms": {"type": "integer"},
            "sort": {"type": "string", "enum": ["default", "opened", "edited", "created"]},
            "folders": {"type": "array", "items": {"type": "string"}},
            "spaces": {"type": "array", "items": {"type": "string"}},
            "limit": {"type": "integer", "minimum": 1, "maximum": 50},
            "cursor": {"type": "string"},
        }),
        &["query"],
    )
}

fn docs_meta_schema() -> Value {
    obj_schema(
        json!({
            "reference": {"type": "string"},
            "url": {"type": "string"},
            "kind": {"type": "string"},
            "token": {"type": "string"},
        }),
        &[],
    )
}

fn docs_read_schema() -> Value {
    obj_schema(
        json!({
            "reference": {"type": "string"},
            "format": {"type": "string", "enum": ["markdown", "text"]},
        }),
        &["reference"],
    )
}

fn wiki_spaces_schema() -> Value {
    obj_schema(
        json!({
            "scope": {"type": "string", "enum": ["all", "starred", "recent"]},
            "cursor": {"type": "string"},
        }),
        &[],
    )
}

fn drive_list_schema() -> Value {
    obj_schema(
        json!({
            "view": {"type": "string", "enum": ["mine", "shared", "starred", "pinned", "unsorted", "trash"]},
            "folder": {"type": "string"},
            "cursor": {"type": "string"},
            "sort": {"type": "string", "enum": ["edited", "created", "owner", "name"]},
            "ascending": {"type": "boolean"},
        }),
        &[],
    )
}

fn tasks_list_schema() -> Value {
    obj_schema(
        json!({
            "status": {"type": "string", "enum": ["open", "completed", "documents"]},
            "count": {"type": "integer", "minimum": 1, "maximum": 200},
            "cursor": {"type": "string"},
        }),
        &[],
    )
}

fn query_cursor_schema() -> Value {
    obj_schema(json!({"query": {"type": "string"}, "cursor": {"type": "string"}}), &["query"])
}

fn task_lists_list_schema() -> Value {
    obj_schema(
        json!({
            "tab": {"type": "string", "enum": ["all", "created_by_me", "managed_by_me", "collaborated", "from_chat", "from_doc"]},
            "archived": {"type": "boolean"},
        }),
        &[],
    )
}

fn meetings_history_schema() -> Value {
    obj_schema(
        json!({
            "cursor": {"type": "string"},
            "limit": {"type": "integer", "minimum": 1, "maximum": 50},
            "calls_only": {"type": "boolean"},
        }),
        &[],
    )
}

fn minutes_list_schema() -> Value {
    obj_schema(
        json!({
            "scope": {"type": "string", "enum": ["all", "owned", "shared", "trash"]},
            "cursor": {"type": "string"},
        }),
        &[],
    )
}

fn minutes_transcript_schema() -> Value {
    obj_schema(
        json!({
            "reference": {"type": "string"},
            "lang": {"type": "string"},
        }),
        &["reference"],
    )
}

fn approval_types_schema() -> Value {
    obj_schema(
        json!({
            "tab": {"type": "string", "enum": ["todo", "done", "initiated", "cc_unread", "cc_read"]},
        }),
        &["tab"],
    )
}

fn approval_list_schema() -> Value {
    obj_schema(
        json!({
            "tab": {"type": "string", "enum": ["todo", "done", "initiated", "cc_unread", "cc_read"]},
            "cursor": {"type": "string"},
            "status": {"type": "string", "enum": ["running", "approved", "rejected", "canceled", "terminated", "recalled"]},
            "range": {"type": "string", "enum": ["day", "week", "month"]},
            "order": {"type": "string", "enum": ["newest", "oldest"]},
            "types": {"type": "array", "items": {"type": "string"}},
            "query": {"type": "string"},
            "locale": {"type": "string", "enum": ["zh-CN", "en-US"]},
        }),
        &["tab"],
    )
}

fn approval_get_schema() -> Value {
    obj_schema(
        json!({
            "reference": {"type": "string"},
            "locale": {"type": "string", "enum": ["zh-CN", "en-US"]},
        }),
        &["reference"],
    )
}

fn mail_threads_schema() -> Value {
    obj_schema(
        json!({
            "label": {"type": "string"},
            "unread_only": {"type": "boolean"},
            "limit": {"type": "integer", "minimum": 1, "maximum": 30},
            "cursor": {"type": "string"},
        }),
        &["label"],
    )
}

fn okr_periods_schema() -> Value {
    obj_schema(json!({"owner": {"type": "string"}}), &[])
}

fn okr_get_schema() -> Value {
    obj_schema(
        json!({
            "reference": {"type": "string"},
            "alignment": {"type": "string", "enum": ["none", "ids", "named"]},
        }),
        &["reference"],
    )
}

fn okr_resolve_schema() -> Value {
    obj_schema(
        json!({
            "user": {"type": "string"},
            "keywords": {"type": "array", "items": {"type": "string"}},
        }),
        &["user"],
    )
}

fn people_search_schema() -> Value {
    obj_schema(
        json!({
            "query": {"type": "string"},
            "limit": {"type": "integer", "minimum": 1, "maximum": 50},
            "cursor": {"type": "string"},
        }),
        &["query"],
    )
}

fn people_batch_schema() -> Value {
    obj_schema(
        json!({
            "users": {"type": "array", "items": {"type": "string"}, "minItems": 1, "maxItems": 200},
        }),
        &["users"],
    )
}

fn people_get_schema() -> Value {
    obj_schema(
        json!({
            "reference": {"type": "string"},
            "chat": {"type": "string"},
        }),
        &["reference"],
    )
}

fn org_department_schema() -> Value {
    obj_schema(
        json!({
            "reference": {"type": "string"},
            "cursor": {"type": "string"},
            "limit": {"type": "integer", "minimum": 1, "maximum": 100},
        }),
        &[],
    )
}

pub const ALL: &[OpSpec] = &[
    // --- search (4) ---
    OpSpec {
        name: "search_messages",
        gw_method: "search.messages",
        feature: "search.v1",
        scope: "search.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["message", "search"],
        description: "Search Lark messages across chats or inside one chat (read-only).",
        schema: search_messages_schema,
    },
    OpSpec {
        name: "search_mentions",
        gw_method: "search.mentions",
        feature: "search.v1",
        scope: "search.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["message", "search"],
        description: "List messages that @mention the signed-in account, newest first.",
        schema: search_mentions_schema,
    },
    OpSpec {
        name: "search_chats",
        gw_method: "search.chats",
        feature: "search.v1",
        scope: "search.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["chat", "search"],
        description: "Search Lark group chats visible to the signed-in account.",
        schema: search_chats_schema,
    },
    OpSpec {
        name: "search_docs",
        gw_method: "search.docs",
        feature: "search.v1",
        scope: "search.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["document", "wiki", "search"],
        description: "Search Lark Drive documents and Wiki pages (metadata and snippets).",
        schema: search_docs_schema,
    },
    // --- docs (8) ---
    OpSpec {
        name: "docs_recent",
        gw_method: "docs.recent",
        feature: "docs.v1",
        scope: "docs.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["document"],
        description: "List recently opened Lark documents.",
        schema: cursor_schema,
    },
    OpSpec {
        name: "docs_meta",
        gw_method: "docs.meta",
        feature: "docs.v1",
        scope: "docs.read",
        capability: Capability::Search,
        bindings: &[("reference", "reference")],
        resources: &["document"],
        description: "Read metadata and permissions for a Lark document by reference, URL, or kind+token.",
        schema: docs_meta_schema,
    },
    OpSpec {
        name: "docs_read",
        gw_method: "docs.read",
        feature: "docs.v1",
        scope: "docs.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["document"],
        description: "Read a referenced Lark docx or wiki docx as Markdown or plain text.",
        schema: docs_read_schema,
    },
    OpSpec {
        name: "wiki_spaces",
        gw_method: "wiki.spaces",
        feature: "docs.v1",
        scope: "docs.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["wiki", "document"],
        description: "List Lark Wiki spaces (all, starred, or recent).",
        schema: wiki_spaces_schema,
    },
    OpSpec {
        name: "wiki_tree",
        gw_method: "wiki.tree",
        feature: "docs.v1",
        scope: "docs.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["wiki", "document"],
        description: "Read the top-level directory tree of a referenced Wiki space or expand to a Wiki node.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "wiki_children",
        gw_method: "wiki.children",
        feature: "docs.v1",
        scope: "docs.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["wiki", "document"],
        description: "List child nodes under a referenced Wiki node.",
        schema: ref_cursor_schema,
    },
    OpSpec {
        name: "wiki_path",
        gw_method: "wiki.path",
        feature: "docs.v1",
        scope: "docs.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["wiki", "document"],
        description: "Read the Wiki space and ancestor path for a referenced Wiki node.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "drive_list",
        gw_method: "drive.list",
        feature: "docs.v1",
        scope: "docs.read",
        capability: Capability::Search,
        bindings: &[("folder", "reference")],
        resources: &["document", "drive"],
        description: "List a Lark Drive view (mine/shared/starred/pinned/unsorted/trash) or a referenced folder.",
        schema: drive_list_schema,
    },
    // --- tasks (10) ---
    OpSpec {
        name: "tasks_list",
        gw_method: "tasks.list",
        feature: "tasks.v1",
        scope: "tasks.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["task"],
        description: "List tasks assigned to the signed-in account or document checkbox todos.",
        schema: tasks_list_schema,
    },
    OpSpec {
        name: "tasks_search",
        gw_method: "tasks.search",
        feature: "tasks.v1",
        scope: "tasks.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["task", "search"],
        description: "Search visible Lark tasks by title.",
        schema: query_cursor_schema,
    },
    OpSpec {
        name: "tasks_get",
        gw_method: "tasks.get",
        feature: "tasks.v1",
        scope: "tasks.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["task"],
        description: "Read full details of a referenced task.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "tasks_subtasks",
        gw_method: "tasks.subtasks",
        feature: "tasks.v1",
        scope: "tasks.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["task"],
        description: "List subtasks of a referenced task.",
        schema: ref_cursor_schema,
    },
    OpSpec {
        name: "tasks_activity",
        gw_method: "tasks.activity",
        feature: "tasks.v1",
        scope: "tasks.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["task"],
        description: "Read activity records for a referenced task.",
        schema: ref_cursor_schema,
    },
    OpSpec {
        name: "tasks_comments",
        gw_method: "tasks.comments",
        feature: "tasks.v1",
        scope: "tasks.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["task"],
        description: "Read comments on a referenced task.",
        schema: ref_cursor_schema,
    },
    OpSpec {
        name: "task_lists_list",
        gw_method: "task_lists.list",
        feature: "tasks.v1",
        scope: "tasks.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["task"],
        description: "List task lists visible to the signed-in account.",
        schema: task_lists_list_schema,
    },
    OpSpec {
        name: "task_lists_get",
        gw_method: "task_lists.get",
        feature: "tasks.v1",
        scope: "tasks.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["task"],
        description: "Read sections and tasks in a referenced task list.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "task_lists_members",
        gw_method: "task_lists.members",
        feature: "tasks.v1",
        scope: "tasks.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["task"],
        description: "List members of a referenced task list.",
        schema: ref_cursor_schema,
    },
    OpSpec {
        name: "task_lists_activity",
        gw_method: "task_lists.activity",
        feature: "tasks.v1",
        scope: "tasks.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["task"],
        description: "Read activity records for a referenced task list.",
        schema: ref_cursor_schema,
    },
    // --- meetings (9) ---
    OpSpec {
        name: "meetings_history",
        gw_method: "meetings.history",
        feature: "meetings.v1",
        scope: "meetings.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["meeting"],
        description: "List past and recent Lark video meetings and calls.",
        schema: meetings_history_schema,
    },
    OpSpec {
        name: "meetings_ongoing",
        gw_method: "meetings.ongoing",
        feature: "meetings.v1",
        scope: "meetings.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["meeting"],
        description: "List currently ongoing Lark meetings.",
        schema: empty_schema,
    },
    OpSpec {
        name: "meetings_missed_calls",
        gw_method: "meetings.missed_calls",
        feature: "meetings.v1",
        scope: "meetings.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["meeting"],
        description: "Read missed call badge counts (read-only).",
        schema: empty_schema,
    },
    OpSpec {
        name: "meetings_get",
        gw_method: "meetings.get",
        feature: "meetings.v1",
        scope: "meetings.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["meeting"],
        description: "Read details, participants, notes, and recordings of a referenced meeting.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "meetings_ai_summary",
        gw_method: "meetings.ai_summary",
        feature: "meetings.v1",
        scope: "meetings.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["meeting"],
        description: "Read AI meeting assistant summary for a referenced meeting.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "minutes_list",
        gw_method: "minutes.list",
        feature: "meetings.v1",
        scope: "meetings.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["meeting", "minutes"],
        description: "List Lark Minutes recordings.",
        schema: minutes_list_schema,
    },
    OpSpec {
        name: "minutes_search",
        gw_method: "minutes.search",
        feature: "meetings.v1",
        scope: "meetings.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["meeting", "minutes", "search"],
        description: "Search Lark Minutes titles, summaries, and transcripts.",
        schema: query_cursor_schema,
    },
    OpSpec {
        name: "minutes_get",
        gw_method: "minutes.get",
        feature: "meetings.v1",
        scope: "meetings.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["meeting", "minutes"],
        description: "Read summary, chapters, todos, and languages of a referenced Minutes recording.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "minutes_transcript",
        gw_method: "minutes.transcript",
        feature: "meetings.v1",
        scope: "meetings.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["meeting", "minutes"],
        description: "Read transcript paragraphs of a referenced Minutes recording.",
        schema: minutes_transcript_schema,
    },
    // --- approval (4) ---
    OpSpec {
        name: "approval_counts",
        gw_method: "approval.counts",
        feature: "approval.v1",
        scope: "approvals.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["approval"],
        description: "Read approval counts per tab (todo, done, initiated, cc).",
        schema: empty_schema,
    },
    OpSpec {
        name: "approval_types",
        gw_method: "approval.types",
        feature: "approval.v1",
        scope: "approvals.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["approval"],
        description: "List approval definition types appearing in a given tab.",
        schema: approval_types_schema,
    },
    OpSpec {
        name: "approval_list",
        gw_method: "approval.list",
        feature: "approval.v1",
        scope: "approvals.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["approval"],
        description: "List or search approval items in a tab.",
        schema: approval_list_schema,
    },
    OpSpec {
        name: "approval_get",
        gw_method: "approval.get",
        feature: "approval.v1",
        scope: "approvals.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["approval"],
        description: "Read form fields, timeline, and process steps of a referenced native approval.",
        schema: approval_get_schema,
    },
    // --- mail (4) ---
    OpSpec {
        name: "mail_labels",
        gw_method: "mail.labels",
        feature: "mail.v1",
        scope: "mail.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["mail"],
        description: "List Lark Mail system mailboxes, user labels, and folders with unread counts.",
        schema: empty_schema,
    },
    OpSpec {
        name: "mail_threads",
        gw_method: "mail.threads",
        feature: "mail.v1",
        scope: "mail.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["mail"],
        description: "List mail threads in a mailbox label or folder.",
        schema: mail_threads_schema,
    },
    OpSpec {
        name: "mail_thread",
        gw_method: "mail.thread",
        feature: "mail.v1",
        scope: "mail.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["mail"],
        description: "Read all messages in a referenced mail thread as plain text.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "mail_message",
        gw_method: "mail.message",
        feature: "mail.v1",
        scope: "mail.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["mail"],
        description: "Read metadata and plain preview of a referenced mail message.",
        schema: ref_only_schema,
    },
    // --- okr (5) ---
    OpSpec {
        name: "okr_people",
        gw_method: "okr.people",
        feature: "okr.v1",
        scope: "okr.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["okr", "person"],
        description: "List the signed-in user's OKR person record and reporting peers/reports.",
        schema: empty_schema,
    },
    OpSpec {
        name: "okr_periods",
        gw_method: "okr.periods",
        feature: "okr.v1",
        scope: "okr.read",
        capability: Capability::Search,
        bindings: &[("owner", "reference")],
        resources: &["okr"],
        description: "List OKR periods for the signed-in user or a referenced OKR owner.",
        schema: okr_periods_schema,
    },
    OpSpec {
        name: "okr_get",
        gw_method: "okr.get",
        feature: "okr.v1",
        scope: "okr.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["okr"],
        description: "Read objectives, key results, scores, and alignments for a referenced OKR.",
        schema: okr_get_schema,
    },
    OpSpec {
        name: "okr_progress",
        gw_method: "okr.progress",
        feature: "okr.v1",
        scope: "okr.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["okr"],
        description: "Read progress check-in records for a referenced OKR objective or key result.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "okr_resolve",
        gw_method: "okr.resolve",
        feature: "okr.v1",
        scope: "okr.read",
        capability: Capability::Read,
        bindings: &[("user", "reference")],
        resources: &["okr", "person"],
        description: "Resolve a referenced Lark person to their OKR owner reference.",
        schema: okr_resolve_schema,
    },
    // --- org: people (3) ---
    OpSpec {
        name: "people_search",
        gw_method: "people.search",
        feature: "org.v1",
        scope: "people.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["person", "search"],
        description: "Search people in the Lark directory.",
        schema: people_search_schema,
    },
    OpSpec {
        name: "people_batch",
        gw_method: "people.batch",
        feature: "org.v1",
        scope: "people.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["person"],
        description: "Batch-read directory summaries for up to 200 user ids.",
        schema: people_batch_schema,
    },
    OpSpec {
        name: "people_get",
        gw_method: "people.get",
        feature: "org.v1",
        scope: "people.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["person"],
        description: "Read a referenced person's profile card, manager, and departments.",
        schema: people_get_schema,
    },
    // --- org: org & teams (10) ---
    OpSpec {
        name: "org_root",
        gw_method: "org.root",
        feature: "org.v1",
        scope: "org.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["org", "department"],
        description: "Read top-level accessible departments, tenant info, and org visibility.",
        schema: empty_schema,
    },
    OpSpec {
        name: "org_department",
        gw_method: "org.department",
        feature: "org.v1",
        scope: "org.read",
        capability: Capability::Search,
        bindings: &[("reference", "reference")],
        resources: &["org", "department"],
        description: "List members and sub-departments of a referenced department or the virtual root.",
        schema: org_department_schema,
    },
    OpSpec {
        name: "org_report_line",
        gw_method: "org.report_line",
        feature: "org.v1",
        scope: "org.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["org", "person"],
        description: "Read the reporting chain above a referenced person.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "org_reports",
        gw_method: "org.reports",
        feature: "org.v1",
        scope: "org.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["org", "person"],
        description: "List direct, dotted-line, and second-level reports of a referenced person.",
        schema: ref_cursor_schema,
    },
    OpSpec {
        name: "org_user_groups",
        gw_method: "org.user_groups",
        feature: "org.v1",
        scope: "org.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["org"],
        description: "List visible directory user groups.",
        schema: cursor_schema,
    },
    OpSpec {
        name: "org_user_group_members",
        gw_method: "org.user_group_members",
        feature: "org.v1",
        scope: "org.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["org", "person"],
        description: "List members of a referenced directory user group.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "teams_list",
        gw_method: "teams.list",
        feature: "org.v1",
        scope: "org.read",
        capability: Capability::Search,
        bindings: &[],
        resources: &["org", "team"],
        description: "List Lark teams visible to the signed-in account.",
        schema: cursor_schema,
    },
    OpSpec {
        name: "teams_get",
        gw_method: "teams.get",
        feature: "org.v1",
        scope: "org.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["org", "team"],
        description: "Read details and chats of a referenced Lark team.",
        schema: ref_only_schema,
    },
    OpSpec {
        name: "teams_members",
        gw_method: "teams.members",
        feature: "org.v1",
        scope: "org.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["org", "team"],
        description: "List direct user and chat members of a referenced Lark team.",
        schema: ref_cursor_schema,
    },
    OpSpec {
        name: "teams_people",
        gw_method: "teams.people",
        feature: "org.v1",
        scope: "org.read",
        capability: Capability::Read,
        bindings: &[("reference", "reference")],
        resources: &["org", "team", "person"],
        description: "List all expanded people in a referenced Lark team.",
        schema: ref_cursor_schema,
    },
];
