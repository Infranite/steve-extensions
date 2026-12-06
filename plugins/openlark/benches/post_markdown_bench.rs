//! Single-threaded release benchmark for Layer 1 Feishu `post` Markdown adaptation.
//!
//! Measures `adapt_post_markdown` alone, the pre-adapter `assemble_outbound_raw` +
//! `check_outbound_limits` baseline, and full `render_outbound_content` across ~200 B, ~2 KB, and
//! ~16 KB synthetic inputs.

use std::borrow::Cow;
use std::hint::black_box;
use std::time::{Duration, Instant};

use steve_channel_api::{
    ChannelLimits, ContentBlock, ContentProvenance, InlineNode, MAX_TEXT_BYTES_CEILING, MAX_TEXT_CHARS_CEILING,
    MessageContent, PrincipalRef, TextStyleFlags,
};
use steve_plugin_openlark::map::{
    RenderedOutbound, assemble_outbound_raw, check_outbound_limits, render_outbound_content,
};
use steve_plugin_openlark::post_markdown::adapt_post_markdown;

const WARMUP_ITERS: usize = 200;
const SAMPLE_ITERS: usize = 2_000;

struct BenchCase {
    name: &'static str,
    expect_borrowed: bool,
    content: MessageContent,
    raw_markdown: String,
}

fn build_plain_200b() -> BenchCase {
    let content = MessageContent::from_blocks(
        vec![ContentBlock::Paragraph {
            inlines: vec![
                InlineNode::text("你好 "),
                InlineNode::mention_user(PrincipalRef::human("71001", "Alice"), false),
                InlineNode::text("，本次发布已完成："),
                InlineNode::styled(TextStyleFlags::NONE.bold(), vec![InlineNode::text("全量检查通过")]),
                InlineNode::text("，核心指标稳定，详见 "),
                InlineNode::link("https://example.com/r/1", vec![InlineNode::text("发布说明")]),
                InlineNode::text("，如有疑问请反馈给 "),
                InlineNode::styled(TextStyleFlags::NONE.code(), vec![InlineNode::text("oncall")]),
                InlineNode::text(" 同学跟进确认并同步。"),
            ],
        }],
        ContentProvenance::default(),
    );
    let raw_markdown = assemble_outbound_raw(&content).expect("plain raw").text;
    BenchCase { name: "plain_200b", expect_borrowed: true, content, raw_markdown }
}

fn build_table_2kb() -> BenchCase {
    let mut table = String::from(
        "本次构建与回归测试结果汇总如下，请各位同学逐项核对各服务模块的运行环境、实时延迟指标以及值班负责人确认状态：\n\n\
         | 模块名称 | 运行环境 | 当前状态 | P99 延迟 | 负责人与巡检备注 |\n\
         |---|---|---|---|---|\n",
    );
    for idx in 1..=10 {
        table.push_str(&format!(
            "| svc-worker-{idx:02} | prod-cn-east-1 | **正常** | `{lat}ms` | [Alice](https://example.com/users/{idx:02}) @Alice 例行发布巡检与系统健康检查指标全部通过 🚀 |\n",
            lat = 10 + idx * 3
        ));
    }
    let content = MessageContent::from_blocks(
        vec![ContentBlock::Paragraph {
            inlines: vec![
                InlineNode::mention_user(PrincipalRef::human("71001", "Alice"), false),
                InlineNode::text(" "),
                InlineNode::text(table),
            ],
        }],
        ContentProvenance::default(),
    );
    let raw_markdown = assemble_outbound_raw(&content).expect("table 2kb raw").text;
    BenchCase { name: "table_2kb", expect_borrowed: false, content, raw_markdown }
}

fn build_long_16kb() -> BenchCase {
    let mut blocks = Vec::new();
    for sec in 1..=11 {
        blocks.push(ContentBlock::Heading {
            level: 2,
            inlines: vec![InlineNode::text(format!("第 {sec:02} 阶段：发布检查与集群容量状态核对"))],
        });
        let mut compact = String::from(
            "| 检查项 | 结果 | 耗时 | 备注说明 |\n\
             |---|---|---|---|\n",
        );
        for r in 1..=4 {
            compact.push_str(&format!(
                "| stage-{sec:02}-item-{r} | **通过** | `{ms}ms` | [报告](https://example.com/stage/{sec}/{r}) 各项基线指标均符合预期 ✅ |\n",
                ms = sec * 5 + r
            ));
        }
        blocks.push(ContentBlock::Paragraph { inlines: vec![InlineNode::text(compact)] });

        let mut wide = String::from(
            "| 服务节点 | 所在区域 | 当前状态 | 吞吐 QPS | 值班负责人 |\n\
             |---|---|---|---|---|\n",
        );
        for r in 1..=5 {
            wide.push_str(&format!(
                "| node-{sec:02}-{r} | cn-east-zone-a | 运行稳定 | `{qps}` | @Alice [值班手册](https://example.com/runbook/{r}) |\n",
                qps = 1200 + sec * 100 + r * 17
            ));
        }
        blocks.push(ContentBlock::Paragraph {
            inlines: vec![
                InlineNode::text(wide),
                InlineNode::text(
                    "\n- [x] 已完成基线核对\n- [ ] 待观察灰度指标\n\n> **提示**：以上全部内容均为合成压测数据。",
                ),
            ],
        });
        blocks.push(ContentBlock::CodeBlock {
            language: Some("markdown".to_string()),
            code: format!("# 代码块内标题第 {sec} 节\n| raw | keep |\n|---|---|\n| #literal | {sec} |"),
        });
    }
    let content = MessageContent::from_blocks(blocks, ContentProvenance::default());
    let raw_markdown = assemble_outbound_raw(&content).expect("long 16kb raw").text;
    BenchCase { name: "long_16kb", expect_borrowed: false, content, raw_markdown }
}

fn measure_us<F>(mut f: F) -> (f64, f64, f64, f64)
where
    F: FnMut(),
{
    for _ in 0..WARMUP_ITERS {
        f();
    }
    let mut samples = Vec::with_capacity(SAMPLE_ITERS);
    for _ in 0..SAMPLE_ITERS {
        let start = Instant::now();
        f();
        samples.push(start.elapsed());
    }
    samples.sort_unstable();
    let median = percentile_us(&samples, 50);
    let p99 = percentile_us(&samples, 99);
    let min = samples.first().map_or(0.0, Duration::as_secs_f64) * 1_000_000.0;
    let max = samples.last().map_or(0.0, Duration::as_secs_f64) * 1_000_000.0;
    (median, p99, min, max)
}

fn percentile_us(sorted: &[Duration], pct: usize) -> f64 {
    let idx = (sorted.len().saturating_sub(1) * pct) / 100;
    sorted[idx].as_secs_f64() * 1_000_000.0
}

fn baseline_render_no_adapter(content: &MessageContent, limits: &ChannelLimits) -> RenderedOutbound {
    let raw = assemble_outbound_raw(content).expect("baseline assemble");
    check_outbound_limits(&raw.text, limits).expect("baseline limits");
    let markdown = raw.has_rich.then(|| raw.text.clone());
    RenderedOutbound {
        text: raw.text,
        title: None,
        markdown,
        mentions: raw.mentions,
        attachments: raw.attachments,
        degradations: raw.degradations,
    }
}

struct ProbeCase {
    name: &'static str,
    expect_borrowed: bool,
    raw_markdown: String,
}

fn build_unclosed_lt_probe(name: &'static str, lt_bytes: usize, closed_div: bool) -> ProbeCase {
    let lt = "<".repeat(lt_bytes);
    let raw_markdown = if closed_div { format!("<div>\n{lt}\n</div>") } else { format!("<div>\n{lt}") };
    ProbeCase { name, expect_borrowed: !closed_div, raw_markdown }
}

fn build_many_html_tags_16kb() -> ProbeCase {
    ProbeCase { name: "many_html_tags_16kb", expect_borrowed: false, raw_markdown: "<span>a</span>".repeat(1_150) }
}

fn build_empty_anchors_probe(name: &'static str, count: usize) -> ProbeCase {
    let anchors = "<a href=x></a>".repeat(count);
    ProbeCase { name, expect_borrowed: false, raw_markdown: format!("<div>\n{anchors}\n</div>") }
}

fn build_sub_4k_wide_table_probe() -> ProbeCase {
    const COLS: usize = 20;
    const ROWS: usize = 22;
    let mut raw_markdown = String::from("|");
    for c in 0..COLS {
        raw_markdown.push_str(&format!(" Col{c:02}_LongMonitorMetricHeaderX |"));
    }
    raw_markdown.push_str("\n|");
    for _ in 0..COLS {
        raw_markdown.push_str("---|");
    }
    for _ in 0..ROWS {
        raw_markdown.push_str("\n|");
        for _ in 0..COLS {
            raw_markdown.push_str(" 1 |");
        }
    }
    ProbeCase { name: "sub_4k_wide_table", expect_borrowed: false, raw_markdown }
}

fn build_header_amp_table_16kb() -> ProbeCase {
    const COLS: usize = 20;
    const ROWS: usize = 80;
    let mut raw_markdown = String::new();
    raw_markdown.push('|');
    for c in 0..COLS {
        raw_markdown.push_str(&format!(" col_{c:02}_{}|", "h".repeat(42)));
    }
    raw_markdown.push('\n');
    raw_markdown.push('|');
    for _ in 0..COLS {
        raw_markdown.push_str("---|");
    }
    raw_markdown.push('\n');
    for r in 0..ROWS {
        raw_markdown.push('|');
        for c in 0..COLS {
            raw_markdown.push_str(&format!(" r{r}c{c} |"));
        }
        raw_markdown.push('\n');
    }
    ProbeCase { name: "header_amp_table_16kb", expect_borrowed: false, raw_markdown }
}

fn main() {
    let limits = ChannelLimits {
        max_text_chars: MAX_TEXT_CHARS_CEILING,
        max_text_bytes: MAX_TEXT_BYTES_CEILING,
        ..Default::default()
    };

    let cases = [build_plain_200b(), build_table_2kb(), build_long_16kb()];

    println!("openlark post_markdown benchmark (warmup={}, samples={})", WARMUP_ITERS, SAMPLE_ITERS);
    for case in &cases {
        let check = adapt_post_markdown(&case.raw_markdown);
        assert_eq!(matches!(check, Cow::Borrowed(_)), case.expect_borrowed, "unexpected Cow variant for {}", case.name);
        let out_bytes = check.len();

        let (ad_med, ad_p99, ad_min, ad_max) = measure_us(|| {
            let adapted = adapt_post_markdown(black_box(&case.raw_markdown));
            black_box(adapted);
        });
        let (base_med, base_p99, _, _) = measure_us(|| {
            let rendered = baseline_render_no_adapter(black_box(&case.content), black_box(&limits));
            black_box(rendered);
        });
        let (full_med, full_p99, _, _) = measure_us(|| {
            let rendered = render_outbound_content(black_box(&case.content), black_box(&limits)).expect("full render");
            black_box(rendered);
        });

        println!(
            "case={}: raw_bytes={} adapted_bytes={} borrowed={}",
            case.name,
            case.raw_markdown.len(),
            out_bytes,
            case.expect_borrowed
        );
        println!(
            "  adapt_post_markdown : median={:.2}us  p99={:.2}us  min={:.2}us  max={:.2}us",
            ad_med, ad_p99, ad_min, ad_max
        );
        println!("  baseline_no_adapter : median={:.2}us  p99={:.2}us", base_med, base_p99);
        println!(
            "  render_outbound_full: median={:.2}us  p99={:.2}us  (delta median={:+.2}us, p99={:+.2}us)",
            full_med,
            full_p99,
            full_med - base_med,
            full_p99 - base_p99
        );
    }

    let probes = [
        build_unclosed_lt_probe("unclosed_lt_4kb", 4_000, false),
        build_unclosed_lt_probe("unclosed_lt_8kb", 8_000, false),
        build_unclosed_lt_probe("unclosed_lt_16kb", 16_000, false),
        build_unclosed_lt_probe("unclosed_lt_closed_div_4kb", 4_000, true),
        build_unclosed_lt_probe("unclosed_lt_closed_div_8kb", 8_000, true),
        build_unclosed_lt_probe("unclosed_lt_closed_div_16kb", 16_000, true),
        build_many_html_tags_16kb(),
        build_empty_anchors_probe("empty_anchors_4kb", 285),
        build_empty_anchors_probe("empty_anchors_8kb", 570),
        build_empty_anchors_probe("empty_anchors_16kb", 1_140),
        build_empty_anchors_probe("empty_anchors_32kb", 2_280),
        build_sub_4k_wide_table_probe(),
        build_header_amp_table_16kb(),
    ];

    println!("openlark post_markdown worst-case probes (warmup={}, samples={})", WARMUP_ITERS, SAMPLE_ITERS);
    for probe in &probes {
        let check = adapt_post_markdown(&probe.raw_markdown);
        assert_eq!(
            matches!(check, Cow::Borrowed(_)),
            probe.expect_borrowed,
            "unexpected Cow variant for {}",
            probe.name
        );
        let out_bytes = check.len();
        let (med, p99, min, max) = measure_us(|| {
            let adapted = adapt_post_markdown(black_box(&probe.raw_markdown));
            black_box(adapted);
        });
        println!(
            "probe={}: raw_bytes={} adapted_bytes={} borrowed={} median={:.2}us  p99={:.2}us  min={:.2}us  max={:.2}us",
            probe.name,
            probe.raw_markdown.len(),
            out_bytes,
            probe.expect_borrowed,
            med,
            p99,
            min,
            max
        );
    }

    let wide_table_probe = build_sub_4k_wide_table_probe();
    let wide_content = MessageContent::plain(&wide_table_probe.raw_markdown);
    let wide_default_limits = ChannelLimits::default();
    let wide_adapted = adapt_post_markdown(&wide_table_probe.raw_markdown);
    let wide_rendered =
        render_outbound_content(&wide_content, &wide_default_limits).expect("wide table falls back to raw");
    assert_eq!(wide_rendered.text, wide_table_probe.raw_markdown);
    assert!(wide_rendered.markdown.is_none());
    let (wide_med, wide_p99, wide_min, wide_max) = measure_us(|| {
        let rendered = render_outbound_content(black_box(&wide_content), black_box(&wide_default_limits))
            .expect("wide table render");
        black_box(rendered);
    });
    println!(
        "wide_table_fallback=sub_4k_wide_table: raw_bytes={} raw_chars={} adapted_bytes={} adapted_chars={} fallback=true median={:.2}us  p99={:.2}us  min={:.2}us  max={:.2}us",
        wide_table_probe.raw_markdown.len(),
        wide_table_probe.raw_markdown.chars().count(),
        wide_adapted.len(),
        wide_adapted.chars().count(),
        wide_med,
        wide_p99,
        wide_min,
        wide_max
    );
}
