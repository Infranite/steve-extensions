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
];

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
}
