//! Golden input/output fixture tests for Layer 1 Feishu `post` Markdown adaptation.

use steve_channel_api::{
    ChannelLimits, ContentBlock, ContentProvenance, InlineNode, MessageContent, PrincipalRef, TextStyleFlags,
};
use steve_plugin_openlark::map::{attach_outbound_body, render_outbound_content};
use steve_plugin_openlark::post_markdown::adapt_post_markdown;

#[test]
fn golden_daily_report_fixture_matches_expected_output() {
    let input = include_str!("fixtures/post_markdown/daily_report.in.md");
    let expected = include_str!("fixtures/post_markdown/daily_report.out.md");
    assert_eq!(adapt_post_markdown(input).as_ref(), expected);
}

#[test]
fn golden_comparison_table_fixture_matches_expected_output() {
    let input = include_str!("fixtures/post_markdown/comparison_table.in.md");
    let expected = include_str!("fixtures/post_markdown/comparison_table.out.md");
    assert_eq!(adapt_post_markdown(input).as_ref(), expected);
}

#[test]
fn golden_step_checklist_fixture_matches_expected_output() {
    let input = include_str!("fixtures/post_markdown/step_checklist.in.md");
    let expected = include_str!("fixtures/post_markdown/step_checklist.out.md");
    assert_eq!(adapt_post_markdown(input).as_ref(), expected);
}

#[test]
fn golden_outbound_pipeline_preserves_post_and_mentions_contract() {
    let input = include_str!("fixtures/post_markdown/daily_report.in.md");
    let expected = include_str!("fixtures/post_markdown/daily_report.out.md");

    let content = MessageContent::from_blocks(
        vec![
            ContentBlock::Paragraph {
                inlines: vec![
                    InlineNode::text("抄送 "),
                    InlineNode::mention_user(PrincipalRef::human("71001", "Alice"), false),
                    InlineNode::text("\n\n"),
                    InlineNode::text(input),
                ],
            },
            ContentBlock::Paragraph {
                inlines: vec![InlineNode::styled(TextStyleFlags::NONE.bold(), vec![InlineNode::text("完成")])],
            },
        ],
        ContentProvenance::default(),
    );

    let rendered = render_outbound_content(&content, &ChannelLimits::default()).expect("render outbound");
    assert_eq!(rendered.mentions.len(), 1);
    assert_eq!(rendered.mentions[0].user, "71001");
    let md = rendered.markdown.as_deref().expect("post markdown");
    assert!(md.starts_with("抄送 @Alice\n\n"));
    assert!(md.contains(expected));
    assert!(md.ends_with("\n\n**完成**"));

    let mut params = serde_json::Map::new();
    attach_outbound_body(&mut params, &rendered, true);
    assert_eq!(params["content"]["type"], "post");
    assert_eq!(params["mentions"][0]["user"], "71001");
}
