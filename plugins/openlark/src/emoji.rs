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
    ("Yes", "✅"),
    ("CrossMark", "❌"),
    ("ERROR", "❌"),
    ("No", "❌"),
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
    ("Fire", "🔥"),
    ("PARTY", "🎉"),
    ("TADA", "🎉"),
    ("FIREWORKS", "🎆"),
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
    ("Coffee", "☕"),
    ("BEER", "🍺"),
    ("BOMB", "💣"),
    ("POOP", "💩"),
    ("SKULL", "💀"),
    ("MONEY", "💰"),
    ("Music", "🎵"),
    ("CheckMark", "✔️"),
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
    // Remaining official Feishu reaction keys mapped to distinct primary Unicode glyphs.
    ("FINGERHEART", "🫰"),
    ("HAUGHTY", "😒"),
    ("YEAH", "✌️"),
    ("ENOUGH", "😆"),
    ("SHOWOFF", "😎"),
    ("WHAT", "😕"),
    ("LOOKDOWN", "😖"),
    ("CHUCKLE", "🤭"),
    ("WRONGED", "🥺"),
    ("HUSKY", "🙄"),
    ("HEADSET", "🎧"),
    ("EatingFood", "😋"),
    ("Sigh", "😮‍💨"),
    ("Typing", "⌨️"),
    ("VRHeadset", "🥽"),
    ("YouAreTheBest", "🌺"),
    ("UPPERLEFT", "👆"),
    ("CALF", "🐮"),
    ("BEAR", "🐻"),
    ("BULL", "🐂"),
    ("CANDIEDHAWS", "🍡"),
    ("AWESOMEN", "🆒"),
    ("StatusFlashOfInspiration", "💡"),
    ("18X", "🔞"),
    ("GeneralDoNotDisturb", "🔕"),
    ("Status_PrivateMessage", "💬"),
    ("GeneralInMeetingBusy", "📅"),
    ("StatusReading", "📖"),
    ("StatusInFlight", "✈️"),
    ("GeneralBusinessTrip", "🧳"),
    ("GeneralWorkFromHome", "🏠"),
    ("StatusEnjoyLife", "🏖️"),
    ("GeneralTravellingCar", "🚗"),
    ("StatusBus", "🚌"),
    ("GeneralSun", "☀️"),
    ("GeneralMoonRest", "🌙"),
    ("TV", "📺"),
    ("Movie", "🎬"),
    // Secondary official Unicode aliases appended after primary glyphs so outbound translation
    // keeps distinct canonical keys.
    ("TRICK", "😁"),
    ("OBSESSED", "😍"),
    ("XBLUSH", "😳"),
    ("WHIMPER", "🥺"),
    ("ThanksFace", "🙏"),
];

/// Feishu-specific reaction keys without an exact Unicode glyph: paired with a concise
/// human-readable label for [`EmojiRef::custom`] while preserving the canonical key for outbound
/// API calls and Hub reaction deduplication.
const LARK_CUSTOM_EMOJI_LABELS: &[(&str, &str)] = &[
    ("JIAYI", "+1"),
    ("NOSEPICK", "抠鼻"),
    ("SLAP", "打脸"),
    ("SPITBLOOD", "吐血"),
    ("TOASTED", "焦了"),
    ("COMFORT", "安慰"),
    ("PRAISE", "夸奖"),
    ("STRIVE", "奋斗"),
    ("PETRIFIED", "石化"),
    ("BETRAYED", "背叛"),
    ("MeMeMe", "选我"),
    ("Get", "GET"),
    ("LGTM", "LGTM"),
    ("OneSecond", "稍等"),
    ("RoarForYou", "打call"),
    ("OKR", "OKR"),
    ("2022", "2022"),
    ("StickyRiceBalls", "汤圆"),
    ("GoGoGo", "冲呀"),
];

/// Internal client resource token prefix emitted verbatim by `openlark-gateway` (`[Lark_Emoji_Glance_0]`).
const LARK_EMOJI_RESOURCE_PREFIX: &str = "Lark_Emoji_";

/// Feishu V5.14 default yellow skin-tone prefix.
const SKIN_TONE_YELLOW_PREFIX: &str = "YELLOW";

/// Feishu V5.14 skin-tone prefixes paired with Unicode Fitzpatrick modifiers (longest prefix first).
const SKIN_TONE_MODIFIERS: &[(&str, char)] = &[
    ("MEDIUMLIGHT", '\u{1F3FC}'),
    ("MEDIUMDARK", '\u{1F3FE}'),
    ("LIGHT", '\u{1F3FB}'),
    ("MEDIUM", '\u{1F3FD}'),
    ("DARK", '\u{1F3FF}'),
];

/// The 11 bare-hand Feishu gesture emojis that support V5.14 skin-tone selection.
const SKIN_TONE_GESTURES: &[(&str, &str)] = &[
    ("OK", "👌"),
    ("THUMBSUP", "👍"),
    ("THANKS", "🙏"),
    ("MUSCLE", "💪"),
    ("FINGERHEART", "🫰"),
    ("APPLAUSE", "👏"),
    ("FISTBUMP", "👊"),
    ("SHAKE", "🤝"),
    ("HIGHFIVE", "🙌"),
    ("UPPERLEFT", "👆"),
    ("ThumbsDown", "👎"),
];

/// Bracketed English/numeric tokens that collide with ordinary prose, checklists, or log levels and
/// MUST stay literal text when scanning bare `[Key]` inline tokens (while still valid for reactions
/// and explicit `[Lark_Emoji_*]` resource tokens).
const INLINE_EMOJI_TEXT_EXCLUSIONS: &[&str] = &[
    "OK",
    "DONE",
    "YES",
    "Yes",
    "NO",
    "No",
    "ERROR",
    "WARNING",
    "QUESTION",
    "EXCLAMATION",
    "100",
    "Pin",
    "Alarm",
    "Fire",
    "FIRE",
    "WHAT",
    "YEAH",
    "ENOUGH",
    "Sigh",
    "Typing",
    "TV",
    "Movie",
    "18X",
    "AWESOMEN",
];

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

fn strip_ascii_prefix_ignore_case<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() >= prefix.len() && s.is_char_boundary(prefix.len()) && s[..prefix.len()].eq_ignore_ascii_case(prefix) {
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

/// Unwraps internal Feishu client resource keys such as `Lark_Emoji_Glance_0` or
/// `Lark_Emoji_Status_PrivateMessage_0` into the underlying Feishu `emoji_type` token.
fn unwrap_lark_emoji_resource_key(raw: &str) -> Option<&str> {
    let rest = strip_ascii_prefix_ignore_case(raw, LARK_EMOJI_RESOURCE_PREFIX)?;
    if rest.is_empty() {
        return None;
    }
    if let Some((head, suffix)) = rest.rsplit_once('_')
        && !head.is_empty()
        && !suffix.is_empty()
        && suffix.bytes().all(|b| b.is_ascii_digit())
    {
        return Some(head);
    }
    Some(rest)
}

/// Maps Feishu V5.14 skin-tone gesture keys (e.g. `LIGHTTHUMBSUP`, `LIGHT_THUMBSUP`,
/// `YELLOWTHUMBSUP`, `DARKOK`) into standard Unicode emoji sequences.
fn resolve_skin_tone_key(raw: &str) -> Option<String> {
    if let Some(rem) = strip_ascii_prefix_ignore_case(raw, SKIN_TONE_YELLOW_PREFIX) {
        let base_candidate = rem.strip_prefix('_').unwrap_or(rem);
        if let Some(&(_, base_glyph)) =
            SKIN_TONE_GESTURES.iter().find(|&&(k, _)| k.eq_ignore_ascii_case(base_candidate))
        {
            return Some(base_glyph.to_string());
        }
    }
    for &(prefix, modifier) in SKIN_TONE_MODIFIERS {
        if let Some(rem) = strip_ascii_prefix_ignore_case(raw, prefix) {
            let base_candidate = rem.strip_prefix('_').unwrap_or(rem);
            if let Some(&(_, base_glyph)) =
                SKIN_TONE_GESTURES.iter().find(|&&(k, _)| k.eq_ignore_ascii_case(base_candidate))
            {
                return Some(format!("{base_glyph}{modifier}"));
            }
        }
    }
    None
}

/// Translates a skin-toned Unicode gesture emoji (after `\u{FE0F}` normalization) into its
/// Feishu uppercase skin-tone `emoji_type` key (e.g. `👍🏻` -> `LIGHTTHUMBSUP`).
fn resolve_skin_tone_unicode(norm_glyph: &str) -> Option<String> {
    for &(prefix, modifier) in SKIN_TONE_MODIFIERS {
        if let Some(base) = norm_glyph.strip_suffix(modifier) {
            for &(base_key, base_glyph) in SKIN_TONE_GESTURES {
                if normalize_unicode_glyph(base_glyph) == base {
                    return Some(format!("{prefix}{}", base_key.to_ascii_uppercase()));
                }
            }
        }
    }
    None
}

/// Resolves a Feishu `[Key]`, `[Lark_Emoji_Name_0]`, or `[名称]` emoji token at the start of `slice`.
///
/// Explicit `[Lark_Emoji_*]` resource tokens resolve case-insensitively and bypass prose
/// exclusions. Bare `[Key]` / `[名称]` tokens are case-sensitive (`LIGHTTHUMBSUP` allowed;
/// lowercase prose/log words and Feishu custom words such as `[LGTM]` / `[JIAYI]` stay literal).
pub(crate) fn parse_inline_lark_emoji(slice: &str) -> Option<(usize, EmojiRef)> {
    let rest = slice.strip_prefix('[')?;
    let close_rel = rest.find(']')?;
    let key = &rest[..close_rel];
    if key.is_empty() || key.contains('[') || key.contains('\n') || key.contains('\r') {
        return None;
    }
    if let Some(inner) = unwrap_lark_emoji_resource_key(key) {
        if let Some(&(_, glyph)) = LARK_EMOJI_TABLE.iter().find(|&&(k, _)| k.eq_ignore_ascii_case(inner)) {
            return Some((close_rel + 2, EmojiRef::unicode(glyph)));
        }
        if let Some(glyph) = resolve_skin_tone_key(inner) {
            return Some((close_rel + 2, EmojiRef::unicode(glyph)));
        }
        if let Some(&(canon_key, label)) =
            LARK_CUSTOM_EMOJI_LABELS.iter().find(|&&(k, _)| k.eq_ignore_ascii_case(inner))
        {
            return Some((close_rel + 2, EmojiRef::custom(canon_key, label)));
        }
        return None;
    }
    if INLINE_EMOJI_TEXT_EXCLUSIONS.contains(&key) {
        return None;
    }
    if let Some(&(_, glyph)) = LARK_EMOJI_TABLE.iter().find(|&&(k, _)| k == key) {
        return Some((close_rel + 2, EmojiRef::unicode(glyph)));
    }
    if key.bytes().all(|b| b.is_ascii_uppercase() || b == b'_')
        && let Some(glyph) = resolve_skin_tone_key(key)
    {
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
    let lookup = unwrap_lark_emoji_resource_key(trimmed).unwrap_or(trimmed);
    for &(lark_key, glyph) in LARK_EMOJI_TABLE {
        if lark_key.eq_ignore_ascii_case(lookup) {
            return EmojiRef::unicode(glyph);
        }
    }
    if let Some(glyph) = resolve_skin_tone_key(lookup) {
        return EmojiRef::unicode(glyph);
    }
    for &(canon_key, label) in LARK_CUSTOM_EMOJI_LABELS {
        if canon_key.eq_ignore_ascii_case(lookup) {
            return EmojiRef::custom(canon_key, label);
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
                if let Some(key) = resolve_skin_tone_unicode(&norm) {
                    return Ok(key);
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
                if let Some(&(canon_key, _)) =
                    LARK_CUSTOM_EMOJI_LABELS.iter().find(|&&(k, _)| k.eq_ignore_ascii_case(trimmed))
                {
                    return Ok(canon_key.to_string());
                }
                if let Some(&(canon_key, _)) = LARK_EMOJI_TABLE.iter().find(|&&(k, _)| k.eq_ignore_ascii_case(trimmed))
                {
                    return Ok(canon_key.to_string());
                }
                if let Some(glyph) = resolve_skin_tone_key(trimmed)
                    && let Some(canon_key) = resolve_skin_tone_unicode(&normalize_unicode_glyph(&glyph))
                {
                    return Ok(canon_key);
                }
                Ok(trimmed.to_string())
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use super::*;

    /// All 182 official Feishu reaction keys from
    /// `https://open.feishu.cn/document/server-docs/im-v1/message-reaction/emojis-introduce`.
    const OFFICIAL_FEISHU_EMOJI_TYPES: [&str; 182] = [
        "OK",
        "THUMBSUP",
        "THANKS",
        "MUSCLE",
        "FINGERHEART",
        "APPLAUSE",
        "FISTBUMP",
        "JIAYI",
        "DONE",
        "SMILE",
        "BLUSH",
        "LAUGH",
        "SMIRK",
        "LOL",
        "FACEPALM",
        "LOVE",
        "WINK",
        "PROUD",
        "WITTY",
        "SMART",
        "SCOWL",
        "THINKING",
        "SOB",
        "CRY",
        "ERROR",
        "NOSEPICK",
        "HAUGHTY",
        "SLAP",
        "SPITBLOOD",
        "TOASTED",
        "GLANCE",
        "DULL",
        "INNOCENTSMILE",
        "JOYFUL",
        "WOW",
        "TRICK",
        "YEAH",
        "ENOUGH",
        "TEARS",
        "EMBARRASSED",
        "KISS",
        "SMOOCH",
        "DROOL",
        "OBSESSED",
        "MONEY",
        "TEASE",
        "SHOWOFF",
        "COMFORT",
        "CLAP",
        "PRAISE",
        "STRIVE",
        "XBLUSH",
        "SILENT",
        "WAVE",
        "WHAT",
        "FROWN",
        "SHY",
        "DIZZY",
        "LOOKDOWN",
        "CHUCKLE",
        "WAIL",
        "CRAZY",
        "WHIMPER",
        "HUG",
        "BLUBBER",
        "WRONGED",
        "HUSKY",
        "SHHH",
        "SMUG",
        "ANGRY",
        "HAMMER",
        "SHOCKED",
        "TERROR",
        "PETRIFIED",
        "SKULL",
        "SWEAT",
        "SPEECHLESS",
        "SLEEP",
        "DROWSY",
        "YAWN",
        "SICK",
        "PUKE",
        "BETRAYED",
        "HEADSET",
        "EatingFood",
        "MeMeMe",
        "Sigh",
        "Typing",
        "Lemon",
        "Get",
        "LGTM",
        "OnIt",
        "OneSecond",
        "VRHeadset",
        "YouAreTheBest",
        "SALUTE",
        "SHAKE",
        "HIGHFIVE",
        "UPPERLEFT",
        "ThumbsDown",
        "SLIGHT",
        "TONGUE",
        "EYESCLOSED",
        "RoarForYou",
        "CALF",
        "BEAR",
        "BULL",
        "RAINBOWPUKE",
        "ROSE",
        "HEART",
        "PARTY",
        "LIPS",
        "BEER",
        "CAKE",
        "GIFT",
        "CUCUMBER",
        "Drumstick",
        "Pepper",
        "CANDIEDHAWS",
        "BubbleTea",
        "Coffee",
        "Yes",
        "No",
        "OKR",
        "CheckMark",
        "CrossMark",
        "MinusOne",
        "Hundred",
        "AWESOMEN",
        "Pin",
        "Alarm",
        "Loudspeaker",
        "Trophy",
        "Fire",
        "BOMB",
        "Music",
        "XmasTree",
        "Snowman",
        "XmasHat",
        "FIREWORKS",
        "2022",
        "REDPACKET",
        "FORTUNE",
        "LUCK",
        "FIRECRACKER",
        "StickyRiceBalls",
        "HEARTBROKEN",
        "POOP",
        "StatusFlashOfInspiration",
        "18X",
        "CLEAVER",
        "Soccer",
        "Basketball",
        "GeneralDoNotDisturb",
        "Status_PrivateMessage",
        "GeneralInMeetingBusy",
        "StatusReading",
        "StatusInFlight",
        "GeneralBusinessTrip",
        "GeneralWorkFromHome",
        "StatusEnjoyLife",
        "GeneralTravellingCar",
        "StatusBus",
        "GeneralSun",
        "GeneralMoonRest",
        "MoonRabbit",
        "Mooncake",
        "JubilantRabbit",
        "TV",
        "Movie",
        "Pumpkin",
        "BeamingFace",
        "Delighted",
        "ColdSweat",
        "FullMoonFace",
        "Partying",
        "GoGoGo",
        "ThanksFace",
        "SaluteFace",
        "Shrug",
        "ClownFace",
        "HappyDragon",
    ];

    #[test]
    fn all_182_official_feishu_emoji_types_are_mapped_without_raw_fallback() {
        let mut unicode_counts = HashMap::<String, usize>::new();
        for &(k, _) in LARK_EMOJI_TABLE {
            *unicode_counts.entry(k.to_ascii_lowercase()).or_default() += 1;
        }
        for (k_lower, count) in &unicode_counts {
            if k_lower != "checkmark" {
                assert_eq!(*count, 1, "unexpected duplicate key in LARK_EMOJI_TABLE: {k_lower}");
            }
        }
        let mut custom_keys = HashSet::new();
        for &(k, label) in LARK_CUSTOM_EMOJI_LABELS {
            assert!(!label.is_empty() && !label.starts_with(':') && !label.ends_with(':'));
            assert!(custom_keys.insert(k.to_ascii_lowercase()), "duplicate custom key: {k}");
            assert!(!unicode_counts.contains_key(&k.to_ascii_lowercase()), "overlap between tables: {k}");
        }

        for key in OFFICIAL_FEISHU_EMOJI_TYPES {
            let decoded = lark_key_to_emoji_ref(key);
            match &decoded {
                EmojiRef::Unicode { glyph } => assert!(!glyph.is_empty()),
                EmojiRef::Custom { key: dk, shortcode, .. } => {
                    assert_eq!(dk, key);
                    assert!(
                        LARK_CUSTOM_EMOJI_LABELS.iter().any(|&(k, l)| k == key && l == shortcode),
                        "official key {key} unexpectedly fell back to {shortcode:?}"
                    );
                }
            }
            let outbound = reaction_value_to_lark_key(&ReactionValue::Emoji { emoji: decoded.clone() })
                .expect("every decoded official emoji must round-trip outbound");
            assert_eq!(
                lark_key_to_emoji_ref(&outbound),
                decoded,
                "round-trip mismatch for {key} -> {decoded:?} -> {outbound}"
            );
        }
    }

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
        for (glyph, expected_key) in [
            ("👍", "THUMBSUP"),
            ("❤", "HEART"),
            ("🔥", "Fire"),
            ("🏆", "Trophy"),
            ("☕", "Coffee"),
            ("✔️", "CheckMark"),
            ("✅", "DONE"),
            ("🐻", "BEAR"),
            ("🫰", "FINGERHEART"),
            ("🆒", "AWESOMEN"),
            ("😮‍💨", "Sigh"),
            ("👍🏻", "LIGHTTHUMBSUP"),
            ("👍🏼", "MEDIUMLIGHTTHUMBSUP"),
            ("👍🏽", "MEDIUMTHUMBSUP"),
            ("👍🏾", "MEDIUMDARKTHUMBSUP"),
            ("👍🏿", "DARKTHUMBSUP"),
        ] {
            assert_eq!(
                reaction_value_to_lark_key(&ReactionValue::Emoji { emoji: EmojiRef::unicode(glyph) }).unwrap(),
                expected_key,
                "glyph {glyph}"
            );
        }
        assert_eq!(
            reaction_value_to_lark_key(&ReactionValue::Emoji { emoji: EmojiRef::custom("LGTM", "LGTM") }).unwrap(),
            "LGTM"
        );
        assert_eq!(
            reaction_value_to_lark_key(&ReactionValue::Emoji { emoji: EmojiRef::custom("jiayi", "+1") }).unwrap(),
            "JIAYI"
        );
        assert_eq!(
            reaction_value_to_lark_key(&ReactionValue::Emoji {
                emoji: EmojiRef::custom("FutureTenantEmoji", "custom")
            })
            .unwrap(),
            "FutureTenantEmoji"
        );
        assert_eq!(
            reaction_value_to_lark_key(&ReactionValue::Emoji { emoji: EmojiRef::unicode("🪐") }).unwrap_err().code,
            ChannelErrorCode::UnsupportedContent
        );
    }

    #[test]
    fn all_new_official_unicode_and_custom_mappings_decode_explicitly() {
        for (key, glyph) in [
            ("FINGERHEART", "🫰"),
            ("HAUGHTY", "😒"),
            ("TRICK", "😁"),
            ("YEAH", "✌️"),
            ("ENOUGH", "😆"),
            ("OBSESSED", "😍"),
            ("SHOWOFF", "😎"),
            ("XBLUSH", "😳"),
            ("WHAT", "😕"),
            ("LOOKDOWN", "😖"),
            ("CHUCKLE", "🤭"),
            ("WHIMPER", "🥺"),
            ("WRONGED", "🥺"),
            ("HUSKY", "🙄"),
            ("HEADSET", "🎧"),
            ("EatingFood", "😋"),
            ("Sigh", "😮‍💨"),
            ("Typing", "⌨️"),
            ("VRHeadset", "🥽"),
            ("YouAreTheBest", "🌺"),
            ("UPPERLEFT", "👆"),
            ("CALF", "🐮"),
            ("BEAR", "🐻"),
            ("BULL", "🐂"),
            ("CANDIEDHAWS", "🍡"),
            ("AWESOMEN", "🆒"),
            ("StatusFlashOfInspiration", "💡"),
            ("18X", "🔞"),
            ("GeneralDoNotDisturb", "🔕"),
            ("Status_PrivateMessage", "💬"),
            ("GeneralInMeetingBusy", "📅"),
            ("StatusReading", "📖"),
            ("StatusInFlight", "✈️"),
            ("GeneralBusinessTrip", "🧳"),
            ("GeneralWorkFromHome", "🏠"),
            ("StatusEnjoyLife", "🏖️"),
            ("GeneralTravellingCar", "🚗"),
            ("StatusBus", "🚌"),
            ("GeneralSun", "☀️"),
            ("GeneralMoonRest", "🌙"),
            ("TV", "📺"),
            ("Movie", "🎬"),
            ("ThanksFace", "🙏"),
        ] {
            assert_eq!(lark_key_to_emoji_ref(key), EmojiRef::unicode(glyph), "official key {key}");
        }

        for (key, label) in [
            ("JIAYI", "+1"),
            ("NOSEPICK", "抠鼻"),
            ("SLAP", "打脸"),
            ("SPITBLOOD", "吐血"),
            ("TOASTED", "焦了"),
            ("COMFORT", "安慰"),
            ("PRAISE", "夸奖"),
            ("STRIVE", "奋斗"),
            ("PETRIFIED", "石化"),
            ("BETRAYED", "背叛"),
            ("MeMeMe", "选我"),
            ("Get", "GET"),
            ("LGTM", "LGTM"),
            ("OneSecond", "稍等"),
            ("RoarForYou", "打call"),
            ("OKR", "OKR"),
            ("2022", "2022"),
            ("StickyRiceBalls", "汤圆"),
            ("GoGoGo", "冲呀"),
        ] {
            assert_eq!(lark_key_to_emoji_ref(key), EmojiRef::custom(key, label), "custom key {key}");
        }
    }

    #[test]
    fn lark_keys_and_skin_tone_variants_decode_and_roundtrip() {
        assert_eq!(lark_key_to_emoji_ref("THUMBSUP"), EmojiRef::unicode("👍"));
        assert_eq!(lark_key_to_emoji_ref("OnIt"), EmojiRef::unicode("👀"));
        assert_eq!(lark_key_to_emoji_ref("EYES"), EmojiRef::unicode("👀"));
        assert_eq!(lark_key_to_emoji_ref("DONE"), EmojiRef::unicode("✅"));
        assert_eq!(lark_key_to_emoji_ref("CrossMark"), EmojiRef::unicode("❌"));
        assert_eq!(lark_key_to_emoji_ref("INNOCENTSMILE"), EmojiRef::unicode("😇"));
        assert_eq!(lark_key_to_emoji_ref("JIAYI"), EmojiRef::custom("JIAYI", "+1"));
        assert_eq!(
            lark_key_to_emoji_ref("FutureTenantEmoji"),
            EmojiRef::custom("FutureTenantEmoji", "futuretenantemoji")
        );
        assert_eq!(lark_key_to_emoji_ref("👍"), EmojiRef::unicode("👍"));

        // Skin-tone variants produced by Feishu clients V5.14+
        assert_eq!(lark_key_to_emoji_ref("LIGHTTHUMBSUP"), EmojiRef::unicode("👍🏻"));
        assert_eq!(lark_key_to_emoji_ref("LIGHT_THUMBSUP"), EmojiRef::unicode("👍🏻"));
        assert_eq!(lark_key_to_emoji_ref("YELLOWTHUMBSUP"), EmojiRef::unicode("👍"));
        for &(base_key, base_glyph) in SKIN_TONE_GESTURES {
            assert_eq!(
                lark_key_to_emoji_ref(&format!("{SKIN_TONE_YELLOW_PREFIX}{base_key}")),
                EmojiRef::unicode(base_glyph)
            );
            for &(prefix, modifier) in SKIN_TONE_MODIFIERS {
                let raw = format!("{prefix}{base_key}");
                let expected_glyph = format!("{base_glyph}{modifier}");
                let decoded = lark_key_to_emoji_ref(&raw);
                assert_eq!(decoded, EmojiRef::unicode(expected_glyph.clone()), "skin tone {raw}");
                let outbound = reaction_value_to_lark_key(&ReactionValue::Emoji { emoji: decoded }).unwrap();
                assert_eq!(outbound, format!("{prefix}{}", base_key.to_ascii_uppercase()));
                assert_eq!(lark_key_to_emoji_ref(&outbound), EmojiRef::unicode(expected_glyph));
            }
        }
    }

    #[test]
    fn inline_emoji_maps_canonical_resource_and_chinese_keys_while_preserving_tags() {
        assert_eq!(parse_inline_lark_emoji("[FullMoonFace]"), Some((14, EmojiRef::unicode("🌝"))));
        assert_eq!(parse_inline_lark_emoji("[THUMBSUP] hi"), Some((10, EmojiRef::unicode("👍"))));
        assert_eq!(parse_inline_lark_emoji("[BEAR]"), Some((6, EmojiRef::unicode("🐻"))));
        assert_eq!(parse_inline_lark_emoji("[INNOCENTSMILE]"), Some((15, EmojiRef::unicode("😇"))));
        assert_eq!(parse_inline_lark_emoji("[LIGHTTHUMBSUP]"), Some((15, EmojiRef::unicode("👍🏻"))));
        assert_eq!(parse_inline_lark_emoji("[微笑]"), Some(("[微笑]".len(), EmojiRef::unicode("😄"))));
        assert_eq!(parse_inline_lark_emoji("[捂脸]!"), Some(("[捂脸]".len(), EmojiRef::unicode("🤦"))));

        // Gateway `EmotionProperty` resource keys (`[Lark_Emoji_Glance_0]` etc.) unwrap cleanly and
        // bypass prose exclusions.
        assert_eq!(
            parse_inline_lark_emoji("[Lark_Emoji_Glance_0]"),
            Some(("[Lark_Emoji_Glance_0]".len(), EmojiRef::unicode("👀")))
        );
        assert_eq!(
            parse_inline_lark_emoji("[Lark_Emoji_Smile_0]"),
            Some(("[Lark_Emoji_Smile_0]".len(), EmojiRef::unicode("😄")))
        );
        assert_eq!(
            parse_inline_lark_emoji("[Lark_Emoji_OK_0]"),
            Some(("[Lark_Emoji_OK_0]".len(), EmojiRef::unicode("👌")))
        );
        assert_eq!(
            parse_inline_lark_emoji("[Lark_Emoji_Jiayi_0]"),
            Some(("[Lark_Emoji_Jiayi_0]".len(), EmojiRef::custom("JIAYI", "+1")))
        );
        assert_eq!(
            parse_inline_lark_emoji("[Lark_Emoji_LightThumbsUp_0]"),
            Some(("[Lark_Emoji_LightThumbsUp_0]".len(), EmojiRef::unicode("👍🏻")))
        );
        assert_eq!(
            parse_inline_lark_emoji("[Lark_Emoji_Status_PrivateMessage_0]"),
            Some(("[Lark_Emoji_Status_PrivateMessage_0]".len(), EmojiRef::unicode("💬")))
        );
        assert_eq!(
            parse_inline_lark_emoji("[Lark_Emoji_2022_0]"),
            Some(("[Lark_Emoji_2022_0]".len(), EmojiRef::custom("2022", "2022")))
        );
        assert_eq!(parse_inline_lark_emoji("[Lark_Emoji_UnknownFuture_0]"), None);

        // Excluded prose/log words, lowercase words, nested brackets, stickers, custom bare words, and unknown keys stay text.
        for literal in [
            "[fullmoonface]",
            "[lightthumbsup]",
            "[card]",
            "[image]",
            "[fire]",
            "[Fire]",
            "[FIRE]",
            "[OK]",
            "[DONE]",
            "[ERROR]",
            "[WARNING]",
            "[Yes]",
            "[No]",
            "[WHAT]",
            "[YEAH]",
            "[ENOUGH]",
            "[Sigh]",
            "[Typing]",
            "[TV]",
            "[Movie]",
            "[18X]",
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
