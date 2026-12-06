use serde_json::json;
use steve_channel_api::{
    ActorOrigin, ContentBlock, ContentFidelity, ContentProvenance, EmojiRef, InlineNode, MessageContent,
    UnsupportedCategory,
};
use steve_plugin_openlark::gateway::wire::{Content, Message};
use steve_plugin_openlark::map::message_content;

fn msg_with_content(content: Content) -> Message {
    Message { id: "7200000000000099001".to_string(), content, ..Default::default() }
}

#[test]
fn gateway_sticker_maps_to_clean_placeholder_without_unsupported_action_card() {
    let gw_msg = msg_with_content(Content {
        kind: "other".to_string(),
        lark_type: Some("sticker".to_string()),
        summary: Some("[sticker]".to_string()),
        ..Default::default()
    });
    let (mapped, mentions_self) = message_content(&gw_msg, "u_self");
    assert!(!mentions_self);
    assert_eq!(mapped.validate(), Ok(()));
    assert_eq!(mapped.plain_fallback, "[表情包]");
    assert!(mapped.attachments().is_empty());
    assert_eq!(
        mapped.provenance,
        ContentProvenance {
            fidelity: ContentFidelity::SummaryOnly,
            native_url: None,
            platform_type: Some("sticker".to_string()),
        }
    );
    assert_eq!(mapped.blocks, vec![ContentBlock::Paragraph { inlines: vec![InlineNode::text("[表情包]")] }]);

    // Direct `type: "sticker"` and uppercase `STICKER` map identically.
    for (kind, lark_type) in [("sticker", None), ("other", Some("STICKER"))] {
        let direct = msg_with_content(Content {
            kind: kind.to_string(),
            lark_type: lark_type.map(str::to_string),
            ..Default::default()
        });
        let (direct_mapped, _) = message_content(&direct, "u_self");
        assert_eq!(direct_mapped.plain_fallback, "[表情包]");
        assert_eq!(direct_mapped.blocks, vec![ContentBlock::Paragraph { inlines: vec![InlineNode::text("[表情包]")] }]);
    }
}

#[test]
fn non_sticker_unsupported_media_keeps_media_category_card() {
    for lark_type in ["audio", "video"] {
        let msg = msg_with_content(Content {
            kind: "other".to_string(),
            lark_type: Some(lark_type.to_string()),
            summary: Some(format!("[{lark_type}]")),
            ..Default::default()
        });
        let (mapped, _) = message_content(&msg, "u_self");
        assert!(matches!(
            mapped.blocks.as_slice(),
            [ContentBlock::Unsupported { unsupported }]
                if unsupported.platform_type == lark_type && unsupported.category == UnsupportedCategory::Media
        ));
    }
}

#[test]
fn inline_lark_emoji_resource_tokens_and_new_keys_render_in_text_and_post_without_touching_code() {
    let text = "收到 [Lark_Emoji_Glance_0] [BEAR] [INNOCENTSMILE] [LIGHTTHUMBSUP] `[Lark_Emoji_Glance_0]`\n```\n[Lark_Emoji_Glance_0]\n```";
    for content in [
        Content { kind: "text".to_string(), text: Some(text.to_string()), ..Default::default() },
        Content { kind: "post".to_string(), markdown: Some(text.to_string()), ..Default::default() },
    ] {
        let (mapped, _) = message_content(&msg_with_content(content), "u_self");
        assert_eq!(mapped.validate(), Ok(()));
        assert_eq!(mapped.blocks.len(), 2);
        let ContentBlock::Paragraph { inlines } = &mapped.blocks[0] else {
            panic!("expected paragraph: {:?}", mapped.blocks);
        };
        assert!(inlines.contains(&InlineNode::Emoji { emoji: EmojiRef::unicode("👀") }));
        assert!(inlines.contains(&InlineNode::Emoji { emoji: EmojiRef::unicode("🐻") }));
        assert!(inlines.contains(&InlineNode::Emoji { emoji: EmojiRef::unicode("😇") }));
        assert!(inlines.contains(&InlineNode::Emoji { emoji: EmojiRef::unicode("👍🏻") }));
        assert!(inlines.iter().any(|n| matches!(
            n,
            InlineNode::Styled { children, .. }
                if children.as_slice() == [InlineNode::text("[Lark_Emoji_Glance_0]")]
        )));
        assert!(matches!(
            &mapped.blocks[1],
            ContentBlock::CodeBlock { code, .. } if code == "[Lark_Emoji_Glance_0]"
        ));
        assert!(mapped.plain_fallback.contains("👀"));
        assert!(mapped.plain_fallback.contains("🐻"));
        assert!(mapped.plain_fallback.contains("😇"));
        assert!(mapped.plain_fallback.contains("👍🏻"));
    }
}

#[test]
fn card_v2_emoji_elements_resolve_through_lark_emoji_mapping() {
    let raw_card = json!({
        "schema": "2.0",
        "body": {
            "elements": [
                {
                    "tag": "markdown",
                    "content": "status"
                },
                {
                    "tag": "emoji",
                    "key": "BEAR"
                },
                {
                    "tag": "emoji",
                    "key": "JIAYI"
                },
                {
                    "tag": "emoji",
                    "key": "LIGHTTHUMBSUP"
                },
                {
                    "tag": "emoji",
                    "key": "Lark_Emoji_Glance_0"
                }
            ]
        }
    });
    let card_msg = msg_with_content(Content {
        kind: "card".to_string(),
        schema: Some("2.0".to_string()),
        raw: Some(raw_card),
        ..Default::default()
    });
    let (mapped, _) = message_content(&card_msg, "u_self");
    assert_eq!(mapped.validate(), Ok(()));
    let [ContentBlock::Card { card }] = mapped.blocks.as_slice() else {
        panic!("expected semantic card: {:?}", mapped.blocks);
    };
    let collect_emojis = |c: &steve_channel_api::SemanticCard| -> Vec<EmojiRef> {
        let mut found = Vec::new();
        for b in &c.body {
            if let ContentBlock::Paragraph { inlines } = b {
                for n in inlines {
                    if let InlineNode::Emoji { emoji } = n {
                        found.push(emoji.clone());
                    }
                }
            }
        }
        found
    };
    let emojis = collect_emojis(card);
    assert_eq!(
        emojis,
        vec![
            EmojiRef::unicode("🐻"),
            EmojiRef::custom("JIAYI", "+1"),
            EmojiRef::unicode("👍🏻"),
            EmojiRef::unicode("👀"),
        ]
    );
    let _unused: (ActorOrigin, MessageContent) = (ActorOrigin::Peer, mapped);
}
