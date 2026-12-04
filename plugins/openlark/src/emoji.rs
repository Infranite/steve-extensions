//! Bidirectional Feishu / Lark emoji mapping for `channel.v2`.
//!
//! All Feishu-specific reaction key knowledge lives inside this plugin; Steve Hub and Web UI only
//! see platform-agnostic [`EmojiRef`] and [`SemanticReaction`] primitives.

use steve_channel_api::{
    ChannelError, ChannelErrorCode, EmojiRef, ErrorScope, ReactionValue, RetryDirective, SemanticReaction,
};

/// Canonical mapping between Feishu reaction keys and standard Unicode emoji glyphs.
///
/// The first entry matching a Unicode glyph is chosen when translating outbound Unicode reactions
/// to Feishu keys; additional aliases (e.g. `EYES`, `GLANCE`, `CheckMark`, `ERROR`) still decode
/// cleanly on inbound events.
const LARK_EMOJI_TABLE: &[(&str, &str)] = &[
    ("OnIt", "👀"),
    ("EYES", "👀"),
    ("GLANCE", "👀"),
    ("DONE", "✅"),
    ("CheckMark", "✅"),
    ("YES", "✅"),
    ("CrossMark", "❌"),
    ("ERROR", "❌"),
    ("NO", "❌"),
    ("THUMBSUP", "👍"),
    ("ThumbsDown", "👎"),
    ("MinusOne", "👎"),
    ("OK", "👌"),
    ("HEART", "❤️"),
    ("HEARTBROKEN", "💔"),
    ("SMILE", "😄"),
    ("LAUGH", "😂"),
    ("LOL", "🤣"),
    ("JOYFUL", "😊"),
    ("WINK", "😉"),
    ("BLUSH", "😳"),
    ("LOVE", "😍"),
    ("THINKING", "🤔"),
    ("WOW", "😮"),
    ("CRY", "😢"),
    ("SOB", "😭"),
    ("ANGRY", "😠"),
    ("FACEPALM", "🤦"),
    ("SWEAT", "😅"),
    ("SLEEP", "😴"),
    ("HUG", "🤗"),
    ("WAVE", "👋"),
    ("APPLAUSE", "👏"),
    ("CLAP", "👏"),
    ("THANKS", "🙏"),
    ("PRAY", "🙏"),
    ("MUSCLE", "💪"),
    ("FISTBUMP", "👊"),
    ("FIRE", "🔥"),
    ("Fire", "🔥"),
    ("PARTY", "🎉"),
    ("TADA", "🎉"),
    ("FIREWORKS", "🎆"),
    ("TROPHY", "🏆"),
    ("Trophy", "🏆"),
    ("ROCKET", "🚀"),
    ("STAR", "⭐"),
    ("Hundred", "💯"),
    ("100", "💯"),
    ("Pin", "📌"),
    ("Alarm", "⏰"),
    ("Loudspeaker", "📢"),
    ("WARNING", "⚠️"),
    ("QUESTION", "❓"),
    ("EXCLAMATION", "❗"),
    ("ROSE", "🌹"),
    ("CAKE", "🎂"),
    ("COFFEE", "☕"),
    ("BEER", "🍺"),
    ("BOMB", "💣"),
    ("POOP", "💩"),
    ("SKULL", "💀"),
    ("MONEY", "💰"),
    ("Music", "🎵"),
    ("CHECKMARK", "✔️"),
    // Additional Feishu EMOJI_TYPES with standard Unicode glyphs (appended after canonical keys so
    // reverse lookup in `reaction_value_to_lark_key` preserves every existing primary key).
    ("FullMoonFace", "🌝"),
    ("BeamingFace", "😁"),
    ("Delighted", "😊"),
    ("ColdSweat", "😰"),
    ("Partying", "🥳"),
    ("SaluteFace", "🫡"),
    ("SALUTE", "🫡"),
    ("Shrug", "🤷"),
    ("ClownFace", "🤡"),
    ("HappyDragon", "🐲"),
    ("Coffee", "☕"),
    ("SMIRK", "😏"),
    ("PROUD", "😤"),
    ("WITTY", "😜"),
    ("SMART", "🤓"),
    ("SCOWL", "😠"),
    ("TEARS", "🥹"),
    ("EMBARRASSED", "😅"),
    ("KISS", "😘"),
    ("SMOOCH", "😗"),
    ("DROOL", "🤤"),
    ("TEASE", "😛"),
    ("SILENT", "😶"),
    ("FROWN", "🙁"),
    ("SHY", "😳"),
    ("DIZZY", "😵"),
    ("WAIL", "😩"),
    ("CRAZY", "🤪"),
    ("BLUBBER", "😭"),
    ("SHHH", "🤫"),
    ("SMUG", "😏"),
    ("HAMMER", "🔨"),
    ("SHOCKED", "😲"),
    ("TERROR", "😱"),
    ("SPEECHLESS", "😶"),
    ("DULL", "😑"),
    ("INNOCENTSMILE", "😇"),
    ("DROWSY", "😪"),
    ("YAWN", "🥱"),
    ("SICK", "😷"),
    ("PUKE", "🤮"),
    ("RAINBOWPUKE", "🤮"),
    ("Lemon", "🍋"),
    ("SHAKE", "🤝"),
    ("HIGHFIVE", "🙌"),
    ("SLIGHT", "🙂"),
    ("TONGUE", "😛"),
    ("EYESCLOSED", "😌"),
    ("LIPS", "💋"),
    ("GIFT", "🎁"),
    ("CUCUMBER", "🥒"),
    ("Drumstick", "🍗"),
    ("Pepper", "🌶️"),
    ("BubbleTea", "🧋"),
    ("CLEAVER", "🔪"),
    ("Soccer", "⚽"),
    ("Basketball", "🏀"),
    ("MoonRabbit", "🐰"),
    ("Mooncake", "🥮"),
    ("JubilantRabbit", "🐇"),
    ("Pumpkin", "🎃"),
    ("XmasTree", "🎄"),
    ("Snowman", "☃️"),
    ("XmasHat", "🎅"),
    ("REDPACKET", "🧧"),
    ("FORTUNE", "🧧"),
    ("LUCK", "🍀"),
    ("FIRECRACKER", "🧨"),
];

/// Bracketed English/numeric tokens that collide with ordinary prose, checklists, or log levels and
/// MUST stay literal text when scanning inline message bodies (while still valid for reactions).
const INLINE_EMOJI_TEXT_EXCLUSIONS: &[&str] =
    &["OK", "DONE", "YES", "NO", "ERROR", "WARNING", "QUESTION", "EXCLAMATION", "100", "Pin", "Alarm", "Fire"];

/// Chinese inline Feishu `[名称]` emoji tokens mapped to standard Unicode glyphs.
const LARK_TEXT_EMOJI_ZH: &[(&str, &str)] = &[
    ("微笑", "😄"),
    ("大笑", "😂"),
    ("笑哭", "😂"),
    ("捂脸", "🤦"),
    ("赞", "👍"),
    ("强", "👍"),
    ("谢谢", "🙏"),
    ("加油", "💪"),
    ("比心", "🫶"),
    ("鼓掌", "👏"),
    ("碰拳", "👊"),
    ("完成", "✅"),
    ("害羞", "😳"),
    ("偷笑", "🤭"),
    ("呲牙", "😁"),
    ("憨笑", "😄"),
    ("坏笑", "😏"),
    ("调皮", "😜"),
    ("得意", "😎"),
    ("酷", "😎"),
    ("爱心", "❤️"),
    ("心碎", "💔"),
    ("玫瑰", "🌹"),
    ("思考", "🤔"),
    ("流泪", "😢"),
    ("大哭", "😭"),
    ("委屈", "🥺"),
    ("可怜", "🥺"),
    ("难过", "😞"),
    ("撇嘴", "😒"),
    ("白眼", "🙄"),
    ("吐血", "🤮"),
    ("晕", "😵"),
    ("汗", "😅"),
    ("冷汗", "😰"),
    ("尴尬", "😅"),
    ("无语", "😑"),
    ("呆", "😶"),
    ("发呆", "😶"),
    ("惊讶", "😲"),
    ("震惊", "😱"),
    ("抓狂", "😫"),
    ("生气", "😠"),
    ("发怒", "😡"),
    ("敲打", "🔨"),
    ("拥抱", "🤗"),
    ("握手", "🤝"),
    ("抱拳", "🙏"),
    ("敬礼", "🫡"),
    ("亲亲", "😘"),
    ("飞吻", "😘"),
    ("色", "😍"),
    ("庆祝", "🎉"),
    ("啤酒", "🍺"),
    ("蛋糕", "🎂"),
    ("礼物", "🎁"),
    ("红包", "🧧"),
    ("胜利", "✌️"),
    ("再见", "👋"),
];

/// Parses a Feishu `[Key]` or `[名称]` emoji token at the start of `slice` (case-sensitive for ASCII).
///
/// Unknown/sticker-only keys (e.g. `[LGTM]`, `[JIAYI]`) and common prose/log tags return `None` so
/// callers keep them as literal text.
pub(crate) fn parse_inline_lark_emoji(slice: &str) -> Option<(usize, EmojiRef)> {
    let rest = slice.strip_prefix('[')?;
    let close_rel = rest.find(']')?;
    let key = &rest[..close_rel];
    if key.is_empty() || key.contains('[') || key.contains('\n') || key.contains('\r') {
        return None;
    }
    if INLINE_EMOJI_TEXT_EXCLUSIONS.contains(&key) {
        return None;
    }
    if let Some(&(_, glyph)) = LARK_EMOJI_TABLE.iter().find(|&&(k, _)| k == key) {
        return Some((close_rel + 2, EmojiRef::unicode(glyph)));
    }
    if let Some(&(_, glyph)) = LARK_TEXT_EMOJI_ZH.iter().find(|&&(k, _)| k == key) {
        return Some((close_rel + 2, EmojiRef::unicode(glyph)));
    }
    None
}

/// Strips Unicode variation selector-16 (`U+FE0F`) so `❤️` and `❤` match uniformly.
fn normalize_unicode_glyph(raw: &str) -> String {
    raw.trim().chars().filter(|&c| c != '\u{fe0f}').collect()
}

/// Converts a Feishu reaction key (or already-Unicode glyph) into a platform-agnostic [`EmojiRef`].
pub fn lark_key_to_emoji_ref(raw: &str) -> EmojiRef {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return EmojiRef::custom("unknown", "unknown");
    }
    for &(lark_key, glyph) in LARK_EMOJI_TABLE {
        if lark_key.eq_ignore_ascii_case(trimmed) {
            return EmojiRef::unicode(glyph);
        }
    }
    // If upstream already sent a non-ASCII Unicode emoji, preserve it as Unicode.
    if !trimmed.is_ascii() {
        return EmojiRef::unicode(trimmed);
    }
    EmojiRef::custom(trimmed, trimmed.to_ascii_lowercase())
}

/// Converts an outbound [`ReactionValue`] into the exact Feishu reaction key expected by
/// `openlark-gateway` (`reactions.add` / `reactions.remove`).
pub fn reaction_value_to_lark_key(value: &ReactionValue) -> Result<String, ChannelError> {
    match value {
        ReactionValue::Semantic { semantic } => Ok(match semantic {
            SemanticReaction::Ack => "OnIt",
            SemanticReaction::Done => "DONE",
            SemanticReaction::Failed => "CrossMark",
        }
        .to_string()),
        ReactionValue::Emoji { emoji } => match emoji {
            EmojiRef::Unicode { glyph } => {
                let norm = normalize_unicode_glyph(glyph);
                if norm.is_empty() {
                    return Err(ChannelError::invalid_field("reaction", "empty_emoji"));
                }
                for &(lark_key, known_glyph) in LARK_EMOJI_TABLE {
                    if normalize_unicode_glyph(known_glyph) == norm {
                        return Ok(lark_key.to_string());
                    }
                }
                Err(ChannelError::simple(
                    ChannelErrorCode::UnsupportedContent,
                    RetryDirective::Never,
                    ErrorScope::Operation,
                )
                .with_platform_raw_code("unsupported_lark_emoji"))
            }
            EmojiRef::Custom { key, .. } => {
                let trimmed = key.trim();
                if trimmed.is_empty()
                    || trimmed.len() > 64
                    || !trimmed.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                {
                    return Err(ChannelError::invalid_field("reaction", "invalid_custom_emoji_key"));
                }
                Ok(trimmed.to_string())
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semantic_and_unicode_reactions_map_to_canonical_lark_keys() {
        assert_eq!(
            reaction_value_to_lark_key(&ReactionValue::Semantic { semantic: SemanticReaction::Ack }).unwrap(),
            "OnIt"
        );
        assert_eq!(
            reaction_value_to_lark_key(&ReactionValue::Semantic { semantic: SemanticReaction::Done }).unwrap(),
            "DONE"
        );
        assert_eq!(
            reaction_value_to_lark_key(&ReactionValue::Semantic { semantic: SemanticReaction::Failed }).unwrap(),
            "CrossMark"
        );
        assert_eq!(
            reaction_value_to_lark_key(&ReactionValue::Emoji { emoji: EmojiRef::unicode("👍") }).unwrap(),
            "THUMBSUP"
        );
        assert_eq!(
            reaction_value_to_lark_key(&ReactionValue::Emoji { emoji: EmojiRef::unicode("❤") }).unwrap(),
            "HEART"
        );
        assert_eq!(
            reaction_value_to_lark_key(&ReactionValue::Emoji { emoji: EmojiRef::custom("LGTM", "lgtm") }).unwrap(),
            "LGTM"
        );
        assert_eq!(
            reaction_value_to_lark_key(&ReactionValue::Emoji { emoji: EmojiRef::unicode("🪐") }).unwrap_err().code,
            ChannelErrorCode::UnsupportedContent
        );
    }

    #[test]
    fn lark_keys_decode_to_unicode_or_custom_emoji_ref() {
        assert_eq!(lark_key_to_emoji_ref("THUMBSUP"), EmojiRef::unicode("👍"));
        assert_eq!(lark_key_to_emoji_ref("OnIt"), EmojiRef::unicode("👀"));
        assert_eq!(lark_key_to_emoji_ref("EYES"), EmojiRef::unicode("👀"));
        assert_eq!(lark_key_to_emoji_ref("DONE"), EmojiRef::unicode("✅"));
        assert_eq!(lark_key_to_emoji_ref("CrossMark"), EmojiRef::unicode("❌"));
        assert_eq!(lark_key_to_emoji_ref("JIAYI"), EmojiRef::custom("JIAYI", "jiayi"));
        assert_eq!(lark_key_to_emoji_ref("👍"), EmojiRef::unicode("👍"));
    }

    #[test]
    fn inline_emoji_maps_canonical_and_chinese_keys_while_preserving_tags_and_stickers() {
        assert_eq!(parse_inline_lark_emoji("[FullMoonFace]"), Some((14, EmojiRef::unicode("🌝"))));
        assert_eq!(parse_inline_lark_emoji("[THUMBSUP] hi"), Some((10, EmojiRef::unicode("👍"))));
        assert_eq!(parse_inline_lark_emoji("[微笑]"), Some(("[微笑]".len(), EmojiRef::unicode("😄"))));
        assert_eq!(parse_inline_lark_emoji("[捂脸]!"), Some(("[捂脸]".len(), EmojiRef::unicode("🤦"))));

        // Excluded prose/log words, lowercase words, nested brackets, stickers, and unknown keys stay text.
        for literal in [
            "[fullmoonface]",
            "[card]",
            "[image]",
            "[fire]",
            "[Fire]",
            "[OK]",
            "[DONE]",
            "[ERROR]",
            "[WARNING]",
            "[100]",
            "[Pin]",
            "[Alarm]",
            "[LGTM]",
            "[JIAYI]",
            "[AWESOMEN]",
            "[UnknownKey]",
            "[outer [FullMoonFace]]",
            "[]",
        ] {
            assert_eq!(parse_inline_lark_emoji(literal), None, "must stay literal: {literal}");
        }
    }
}
