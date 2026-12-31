//! Reading the JSON a store holds.
//!
//! The raw writes (`Append`, `Edit`, `Set`, and in Node `appendToState`,
//! `editStateItem`, `setState`) store the caller's bytes unread, and
//! JavaScript's `JSON.stringify` writes half of a surrogate pair as an escape
//! of its own (`"\ud800"`), which serde_json refuses to decode into a string.
//! One such record in a state's chain would fail every read that replays it,
//! so whatever decodes stored item or state bytes does it through
//! [`from_stored`]. A field query, which decodes only the field, uses
//! [`replace_lone_halves`] itself. Splitting a list into its items' bytes
//! decodes no string, so that stays on serde_json.

use serde::de::DeserializeOwned;

/// `serde_json::from_slice`, with the escape of a lone surrogate half read as
/// U+FFFD, which is what Node's JSON setters store for one in a string value.
/// The bytes are copied only if they don't parse as they are and hold such an
/// escape.
pub(crate) fn from_stored<T: DeserializeOwned>(bytes: &[u8]) -> serde_json::Result<T> {
    serde_json::from_slice(bytes).or_else(|error| {
        // A lone half is a syntax error, not a value of another type (a data
        // error) or a text cut short.
        let replaced = if error.is_syntax() { replace_lone_halves(bytes) } else { None };
        replaced.map_or(Err(error), |replaced| serde_json::from_slice(&replaced))
    })
}

/// The JSON text `bytes` with each escape of a lone surrogate half changed to
/// `\ufffd`, or `None` if it has none. Each keeps its length, so an error in
/// the result is at its place in `bytes`.
pub(crate) fn replace_lone_halves(bytes: &[u8]) -> Option<Vec<u8>> {
    let unit = |at: usize| -> Option<u16> {
        let digits = bytes.get(at..at + 6)?.strip_prefix(b"\\u")?;
        u16::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok()
    };
    let mut replaced: Option<Vec<u8>> = None;
    let mut at = 0;
    while let Some(backslash) = bytes[at..].iter().position(|&byte| byte == b'\\') {
        at += backslash;
        at += match unit(at) {
            Some(0xD800..=0xDBFF) if matches!(unit(at + 6), Some(0xDC00..=0xDFFF)) => 12,
            Some(0xD800..=0xDFFF) => {
                replaced.get_or_insert_with(|| bytes.to_vec())[at + 2..at + 6].copy_from_slice(b"fffd");
                6
            }
            // Any other escape, an escaped backslash among them: what follows
            // its two bytes holds no backslash of its own.
            _ => 2,
        };
        at = at.min(bytes.len());
    }
    replaced
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn read(text: &str) -> String {
        from_stored(text.as_bytes()).unwrap()
    }

    #[test]
    fn a_lone_half_reads_as_the_replacement_character() {
        for (text, expected) in [
            (r#""a\ud800b""#, "a\u{fffd}b"),
            (r#""a\udc00b""#, "a\u{fffd}b"),
            (r#""a\uDBFFb\uDFFF""#, "a\u{fffd}b\u{fffd}"),
            (r#""\ud800""#, "\u{fffd}"),
            // Halves in the wrong order, and a half before a whole pair.
            (r#""\ude00\ud83d""#, "\u{fffd}\u{fffd}"),
            (r#""\ud83d\ud83d\ude00\ude00""#, "\u{fffd}\u{1f600}\u{fffd}"),
            // A half beside another escape, and a character that isn't ASCII.
            (r#""\ud800\n\ud800\u0041\ud800\\é""#, "\u{fffd}\n\u{fffd}A\u{fffd}\\é"),
            // An escaped backslash before the same letters, beside a half.
            (r#""\\ud800 \\\ud800 \\\\ud800""#, "\\ud800 \\\u{fffd} \\\\ud800"),
        ] {
            assert_eq!(read(text), expected, "{text}");
        }
        let keyed: Value = from_stored(br#"{"k\ud800":[{"\udc00":1}]}"#).unwrap();
        assert_eq!(keyed, serde_json::json!({ "k\u{fffd}": [{ "\u{fffd}": 1 }] }));
    }

    #[test]
    fn text_without_a_lone_half_is_left_alone() {
        for text in [r#""\ud83d\ude00""#, r#""\\ud800""#, r#""\\\\udc00""#, r#""\ufffd\u0041""#, r#""plain""#, "", "\\", "\\u", r"\ud8"] {
            assert_eq!(replace_lone_halves(text.as_bytes()), None, "{text}");
        }
        assert_eq!(read(r#""\ud83d\ude00""#), "\u{1f600}");
        assert_eq!(read(r#""\\ud800""#), "\\ud800");
    }

    #[test]
    fn malformed_text_is_still_an_error() {
        for text in [r#""\ud800"#, r#""\ud80""#, r#""\ud800" x"#, r#"{"a":"\ud800",}"#, r#"["\udc00""#, ""] {
            assert!(from_stored::<Value>(text.as_bytes()).is_err(), "{text}");
        }
        // The error is the one left once the half is read, at its own place.
        let error = from_stored::<Value>(br#"["\ud800",x]"#).unwrap_err();
        assert_eq!((error.line(), error.column()), (1, 11));
    }
}
