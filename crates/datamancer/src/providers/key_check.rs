//! What a check of a provider's key answers with: the closed set of outcomes
//! ([`KeyCheck`]), why a key is never sent ([`Unsendable`]) and a
//! refusal made safe to show ([`ShownReason`]). Each provider's own check,
//! such as [`alpaca::check_key`](super::alpaca::check_key), makes the request.

use super::credentials::{KeyParts, KeyShape, ProviderKey};

/// What one key check against a provider came to: one closed set, so a
/// caller maps every outcome and a new one is a compile error, never a silent
/// fallback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyCheck {
    /// The provider accepted the key.
    Accepted,
    /// The provider refused the key (HTTP 401 or 403).
    Rejected {
        /// Why the provider refused it, made safe to show (see
        /// [`ShownReason`]).
        reason: ShownReason,
    },
    /// The key cannot work and was never sent.
    Unsendable {
        /// Why. Names no part of the key.
        why: Unsendable,
    },
    /// The provider could not be reached or did not take the request: a
    /// network or TLS failure, a 429, a 5xx or another status.
    Unreachable {
        /// Why the provider did not take the request.
        cause: UnreachableCause,
    },
}

/// Why a key was refused, made safe to show: the provider's response body
/// with no control or default-ignorable character and no quote of the key's
/// secret, which is masked wherever the body held it; or datamancer's own
/// sentence, with nothing of the body, for a key that is all secret
/// ([`KeyShape::ApiKey`]), a body longer than [`MAX_REFUSAL_BODY_BYTES`] or
/// one whose cleaning failed.
/// Only the check that sent the key builds one, so the text is safe whoever
/// reads it. The body it comes from is bounded; the text is not, since
/// masking can lengthen it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShownReason(String);

impl ShownReason {
    /// The reason the `body` of a refusal of `key` gives, redacted against
    /// its secret as [`redact`] does; for a body longer than
    /// [`MAX_REFUSAL_BODY_BYTES`], the sentence saying so. That masks quotes
    /// of the whole secret alone, and a provider may quote a key cut short,
    /// so a key that is all secret has none of the body shown.
    pub(crate) fn of_refusal<K: ProviderKey>(body: &str, key: &K) -> Self {
        if body.len() > MAX_REFUSAL_BODY_BYTES {
            return Self(format!(
                "the refusal's body was longer than {MAX_REFUSAL_BODY_BYTES} bytes"
            ));
        }
        let parts = KeyParts::of(key);
        Self(parts.shape().told(|| redact(body, parts.secret().expose())))
    }

    /// The reason of a refusal whose body could not be cleaned: a sentence
    /// saying so.
    pub(crate) fn unshown() -> Self {
        Self("the refusal's words could not be shown".to_owned())
    }

    /// `text` taken as already safe to show. For a test that fakes a check;
    /// behind the off-by-default `test-support` feature.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    #[must_use]
    pub fn for_tests(text: impl Into<String>) -> Self {
        Self(text.into())
    }

    /// The text to show.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The text cut to at most `max_chars` characters, never inside a JSON
    /// escape (`\n`, `\u003C`, a surrogate pair), so every reading of what
    /// is left is the start of a reading of the whole text and quotes the
    /// secret no more than the whole does. A cut inside an escape would
    /// leave its backslash bare, reading as text the whole never held.
    ///
    /// # Arguments
    ///
    /// - `max_chars`: the most characters to keep.
    #[must_use]
    pub fn cut(&self, max_chars: usize) -> &str {
        let limit = self
            .0
            .char_indices()
            .nth(max_chars)
            .map_or(self.0.len(), |(at, _)| at);
        let end = decoded_spans(&self.0)
            .map(|(_, _, end)| end)
            .take_while(|&end| end <= limit)
            .last()
            .unwrap_or(0);
        &self.0[..end]
    }
}

/// Why a key check could not reach the provider, or the provider did not
/// take the request. Shown as one word, such as `rate_limited`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UnreachableCause {
    /// A network or TLS failure: the request was not answered.
    Network,
    /// HTTP 429.
    RateLimited,
    /// An HTTP 5xx.
    ProviderError,
    /// Another status that says nothing about the key.
    UnexpectedStatus,
    /// Any other failure of the request.
    Other,
}

impl std::fmt::Display for UnreachableCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Network => "network",
            Self::RateLimited => "rate_limited",
            Self::ProviderError => "provider_error",
            Self::UnexpectedStatus => "unexpected_status",
            Self::Other => "other",
        })
    }
}

/// What is wrong with a key that cannot be a provider's key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UnsendableCause {
    /// A part of it (a key id, a secret or a single API key) is longer than
    /// [`MAX_KEY_BYTES`].
    TooLong,
    /// A part of it is blank: only spaces and tabs, or nothing.
    Blank,
    /// A part of it starts or ends with a space or tab: a header carries the
    /// key trimmed and another way of sending it, such as a stream's JSON
    /// auth, does not, so a check could accept a key the stream then refuses.
    EdgeWhitespace,
    /// It holds a character no provider's key holds, anything but visible
    /// ASCII, a space or a tab: a pasted line break, a non-ASCII letter.
    Character,
}

/// Why a key is never sent: the [`UnsendableCause`] and the shape of the key
/// it was found in. `Display` says it as a sentence naming no part of the
/// key. [`unsendable`] alone makes one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unsendable {
    cause: UnsendableCause,
    shape: KeyShape,
}

impl Unsendable {
    /// What is wrong with the key.
    #[must_use]
    pub const fn cause(self) -> UnsendableCause {
        self.cause
    }
}

impl std::fmt::Display for Unsendable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use UnsendableCause::{Blank, Character, EdgeWhitespace, TooLong};
        match (self.shape, self.cause) {
            (KeyShape::ApiKeyPair, TooLong) => write!(
                f,
                "a key id or secret longer than {MAX_KEY_BYTES} bytes is no brokerage's key"
            ),
            (KeyShape::ApiKeyPair, Blank) => f.write_str("the key id or secret is blank"),
            (KeyShape::ApiKeyPair, EdgeWhitespace) => f.write_str(
                "the key id or secret starts or ends with a space or tab, which no brokerage's key does",
            ),
            (KeyShape::ApiKeyPair, Character) => f.write_str(
                "the key holds a character no brokerage's key holds, such as a line break",
            ),
            (KeyShape::ApiKey, TooLong) => {
                write!(f, "an API key longer than {MAX_KEY_BYTES} bytes is no provider's key")
            }
            (KeyShape::ApiKey, Blank) => f.write_str("the API key is blank"),
            (KeyShape::ApiKey, EdgeWhitespace) => f.write_str(
                "the API key starts or ends with a space or tab, which no provider's key does",
            ),
            (KeyShape::ApiKey, Character) => f.write_str(
                "the API key holds a character no provider's key holds, such as a line break",
            ),
        }
    }
}

/// The longest part of a key (a key id, a secret or a single API key), in
/// bytes, a check sends. No provider issues one near this long.
pub const MAX_KEY_BYTES: usize = 1024;

/// The longest refusal body, in bytes, a check cleans and shows. A longer
/// one is neither cleaned nor shown: the [`Rejected`](KeyCheck::Rejected)
/// reason says it was too long.
pub const MAX_REFUSAL_BODY_BYTES: usize = 64 * 1024;

/// Why no check would send `key`: the first [`UnsendableCause`], in that
/// enum's order, that holds for any of its [`parts`](ProviderKey::parts).
/// `None` when a check would send each of them.
///
/// # Arguments
///
/// - `key`: the key to judge.
#[must_use]
pub fn unsendable<K: ProviderKey>(key: &K) -> Option<Unsendable> {
    let parts = KeyParts::of(key);
    let texts = parts.texts();
    let any = |fault: fn(&str) -> bool| texts.iter().any(|text| fault(text));
    let cause = if any(|text| text.len() > MAX_KEY_BYTES) {
        UnsendableCause::TooLong
    } else if any(|text| text.trim_matches([' ', '\t']).is_empty()) {
        // Also why a blank secret is never sent: `redact` leaves tabs out of
        // every reading of a reply, so it could not find one quoted there.
        UnsendableCause::Blank
    } else if any(|text| text.starts_with([' ', '\t']) || text.ends_with([' ', '\t'])) {
        UnsendableCause::EdgeWhitespace
    } else if any(|text| !sendable(text)) {
        UnsendableCause::Character
    } else {
        return None;
    };
    Some(Unsendable {
        cause,
        shape: parts.shape(),
    })
}

/// Whether `text` is sent: visible ASCII, spaces and tabs, the characters a
/// provider's key is made of. Anything else is a paste gone wrong: a line
/// break fails the request before it is sent, and a non-ASCII letter, which
/// a header may still carry, is in no provider's key.
fn sendable(text: &str) -> bool {
    text.chars().all(|c| c == '\t' || (' '..='~').contains(&c))
}

/// `body` fit to pass on: every control and default-ignorable character
/// removed, then `secret` replaced by `********` wherever the rest quotes
/// it, quotes that overlap replaced as one. For a secret holding a `*`, as it
/// stands or read as JSON, the placeholder is eight of the first character
/// it holds in neither reading (`•`, U+2022, when it can), so it never
/// spells the secret with the text beside it. A secret that itself reads
/// as JSON (holding text such as `\u0041`) is also sought as it reads, in
/// the decoded reading, so a quote that writes some of it as it stands and
/// some as escapes is found. A quote is found in two
/// readings of that text, as it stands and decoded as JSON (`\/`, `\"`,
/// `\u003C` or `\u003c`, a surrogate pair), so a secret split by an unseen
/// character, or written as an escape that one split, is found whole: the
/// readings are of the very text the reason keeps. Each reading is
/// searched once for every quote, overlapping ones included, in time
/// linear in its length and the secret's.
///
/// Cutting a quote can leave text that reads as one where none was (a
/// quote cut from inside an escape leaves its backslash bare), so the pass
/// repeats until it finds nothing. Each pass that finds a quote turns text
/// the secret could be read from into placeholder, which no reading of the
/// secret holds, so the passes end.
fn redact(body: &str, secret: &str) -> String {
    let mut reason = body.to_owned();
    loop {
        let again = redact_once(&reason, secret);
        if again == reason {
            return reason;
        }
        reason = again;
    }
}

/// One pass of [`redact`].
fn redact_once(body: &str, secret: &str) -> String {
    let visible: String = body.chars().filter(|c| !is_unseen(*c)).collect();
    let wanted: Vec<char> = secret.chars().filter(|c| !is_unseen(*c)).collect();
    if wanted.is_empty() {
        return visible;
    }
    let wanted_as_json = Reading::decoded(secret).chars;
    // Eight of a character neither reading of the secret holds, so the
    // placeholder never joins the text beside it into a quote: `*`, else
    // `•`, else the first such character from U+25A0 on. A secret holds
    // finitely many characters, so one is always found.
    let placeholder = ['*', '\u{2022}']
        .into_iter()
        .chain('\u{25A0}'..=char::MAX)
        .find(|c| !wanted.contains(c) && !wanted_as_json.contains(c))
        .map_or_else(String::new, |c| c.to_string().repeat(8));
    let as_json = Reading::decoded(&visible);
    let mut quotes: Vec<_> = Reading::literal(&visible).quotes_of(&wanted).collect();
    quotes.extend(as_json.quotes_of(&wanted));
    if !wanted_as_json.is_empty() && wanted_as_json != wanted {
        quotes.extend(as_json.quotes_of(&wanted_as_json));
    }
    quotes.sort_unstable();
    let mut redacted = String::with_capacity(visible.len());
    let mut at = 0;
    for (start, end) in quotes {
        if start < at {
            at = at.max(end);
            continue;
        }
        redacted.push_str(&visible[at..start]);
        redacted.push_str(&placeholder);
        at = end;
    }
    redacted.push_str(&visible[at..]);
    redacted
}

/// A reading of a body: the characters it reads as, unseen ones left out,
/// and for each the span of the body it was read from.
struct Reading {
    chars: Vec<char>,
    /// Per character of `chars`: the start and end of the body it was read
    /// from.
    spans: Vec<(usize, usize)>,
}

impl Reading {
    /// The body as it stands.
    fn literal(body: &str) -> Self {
        let mut reading = Self::empty(body.len());
        for (at, c) in body.char_indices() {
            reading.push(c, at, at + c.len_utf8());
        }
        reading
    }

    /// The body with each JSON escape read as the character it stands
    /// for; a backslash that starts no escape reads as itself.
    fn decoded(body: &str) -> Self {
        let mut reading = Self::empty(body.len());
        for (read, start, end) in decoded_spans(body) {
            reading.push(read, start, end);
        }
        reading
    }

    fn empty(capacity: usize) -> Self {
        Self {
            chars: Vec::with_capacity(capacity),
            spans: Vec::with_capacity(capacity),
        }
    }

    fn push(&mut self, c: char, start: usize, end: usize) {
        if !is_unseen(c) {
            self.spans.push((start, end));
            self.chars.push(c);
        }
    }

    /// The span of the body each quote of `wanted` was read from, left to
    /// right, overlapping ones included.
    fn quotes_of<'a>(&'a self, wanted: &'a [char]) -> impl Iterator<Item = (usize, usize)> + 'a {
        occurrences(&self.chars, wanted)
            .into_iter()
            .map(move |first| (self.spans[first].0, self.spans[first + wanted.len() - 1].1))
    }
}

/// Where `pattern` (not empty) starts in `text`, every occurrence,
/// overlapping ones included: Knuth, Morris and Pratt's search, linear in
/// the two lengths.
fn occurrences(text: &[char], pattern: &[char]) -> Vec<usize> {
    let mut border = vec![0; pattern.len()];
    let mut matched = 0;
    for (at, c) in pattern.iter().enumerate().skip(1) {
        while matched > 0 && *c != pattern[matched] {
            matched = border[matched - 1];
        }
        if *c == pattern[matched] {
            matched += 1;
        }
        border[at] = matched;
    }
    let mut found = Vec::new();
    matched = 0;
    for (at, c) in text.iter().enumerate() {
        while matched > 0 && *c != pattern[matched] {
            matched = border[matched - 1];
        }
        if *c == pattern[matched] {
            matched += 1;
        }
        if matched == pattern.len() {
            found.push(at + 1 - matched);
            matched = border[matched - 1];
        }
    }
    found
}

/// Each character `body` reads as with every JSON escape read as the
/// character it stands for, and the start and end of the span it was read
/// from; a backslash that starts no escape reads as itself.
fn decoded_spans(body: &str) -> impl Iterator<Item = (char, usize, usize)> + '_ {
    let mut at = 0;
    std::iter::from_fn(move || {
        let c = body[at..].chars().next()?;
        let (read, len) = escape_at(&body[at..]).unwrap_or((c, c.len_utf8()));
        let start = at;
        at += len;
        Some((read, start, at))
    })
}

/// The character a JSON escape at the start of `text` stands for, and the
/// escape's length: a short one (`\/`, `\n`) or `\u` with four hex digits
/// of either case, a pair of them for a character beyond the basic plane.
fn escape_at(text: &str) -> Option<(char, usize)> {
    let escape = text.strip_prefix('\\')?;
    let short = match escape.chars().next()? {
        '"' => Some('"'),
        '\\' => Some('\\'),
        '/' => Some('/'),
        'b' => Some('\u{8}'),
        'f' => Some('\u{c}'),
        'n' => Some('\n'),
        'r' => Some('\r'),
        't' => Some('\t'),
        _ => None,
    };
    if let Some(c) = short {
        return Some((c, 2));
    }
    let unit = |at: usize| -> Option<u16> {
        let hex = text.get(at..)?.strip_prefix("\\u")?.get(..4)?;
        if hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            u16::from_str_radix(hex, 16).ok()
        } else {
            None
        }
    };
    let high = unit(0)?;
    if let Some(c) = char::from_u32(u32::from(high)) {
        return Some((c, 6));
    }
    let low = unit(6)?;
    let c = char::decode_utf16([high, low]).next()?.ok()?;
    Some((c, 12))
}

/// Whether `c` is left out of a reason: a control or default-ignorable
/// character, which renders as nothing or moves the text, so a reason
/// holding one can read as other text.
fn is_unseen(c: char) -> bool {
    c.is_control()
        || matches!(
            u32::from(c),
            0x00AD
                | 0x034F
                | 0x061C
                | 0x115F..=0x1160
                | 0x17B4..=0x17B5
                | 0x180B..=0x180F
                | 0x200B..=0x200F
                | 0x202A..=0x202E
                | 0x2060..=0x206F
                | 0x3164
                | 0xFE00..=0xFE0F
                | 0xFEFF
                | 0xFFA0
                | 0xFFF0..=0xFFF8
                | 0x1BCA0..=0x1BCA3
                | 0x1D173..=0x1D17A
                | 0xE0000..=0xE0FFF
        )
}

#[cfg(test)]
mod tests {
    use super::{ShownReason, UnreachableCause, Unsendable, UnsendableCause, redact};
    use crate::providers::credentials::KeyShape;
    use crate::providers::credentials::tests::{SingleKey, pair};

    #[test]
    fn a_key_pair_has_its_own_sentences() {
        for (cause, sentence) in [
            (
                UnsendableCause::TooLong,
                "a key id or secret longer than 1024 bytes is no brokerage's key",
            ),
            (UnsendableCause::Blank, "the key id or secret is blank"),
            (
                UnsendableCause::EdgeWhitespace,
                "the key id or secret starts or ends with a space or tab, which no brokerage's key does",
            ),
            (
                UnsendableCause::Character,
                "the key holds a character no brokerage's key holds, such as a line break",
            ),
        ] {
            let shape = KeyShape::ApiKeyPair;
            assert_eq!(Unsendable { cause, shape }.to_string(), sentence);
        }
    }

    #[test]
    fn a_single_key_has_its_own_sentences() {
        for (cause, sentence) in [
            (
                UnsendableCause::TooLong,
                "an API key longer than 1024 bytes is no provider's key",
            ),
            (UnsendableCause::Blank, "the API key is blank"),
            (
                UnsendableCause::EdgeWhitespace,
                "the API key starts or ends with a space or tab, which no provider's key does",
            ),
            (
                UnsendableCause::Character,
                "the API key holds a character no provider's key holds, such as a line break",
            ),
        ] {
            let shape = KeyShape::ApiKey;
            assert_eq!(Unsendable { cause, shape }.to_string(), sentence);
        }
    }

    /// A provider may quote a key it refused cut short, so a refusal of a
    /// key that is all secret shows none of the provider's words.
    #[test]
    fn no_part_of_a_quoted_single_key_is_shown() {
        let key = "db-AbCdEfGhIjKlMnOpQrStUvWxYz01";
        for quoted in [key, "db-AbCdEfGhIjKl...", "...Yz01"] {
            let body = format!(r#"{{"message":"unknown key {quoted}"}}"#);
            let reason = ShownReason::of_refusal(&body, &SingleKey::new(key));
            assert!(!reason.as_str().contains(quoted), "{reason:?}");
        }
    }

    #[test]
    fn a_too_long_refusal_says_so_whatever_the_key_is() {
        let body = "x".repeat(super::MAX_REFUSAL_BODY_BYTES + 1);
        for reason in [
            ShownReason::of_refusal(&body, &pair("AK1", "s3cret")),
            ShownReason::of_refusal(&body, &SingleKey::new("db-s3cret")),
        ] {
            assert!(reason.as_str().contains("was longer than"), "{reason:?}");
        }
    }

    #[test]
    fn the_reason_cut_to_its_bound_still_quotes_no_secret() {
        // Visible ASCII, so `unsendable` lets it be sent.
        let secret = "Zq9/Kp2Lm7X\\";
        let quoted = r"Zq9\/Kp2Lm7X\";
        let filler = "x".repeat(200 - quoted.chars().count());
        let body = format!("{filler}{quoted}n is not valid");
        let reason = ShownReason::of_refusal(&body, &pair("AK1", secret));
        assert_eq!(reason.as_str(), body, "the whole body quotes no secret");
        let cut = reason.cut(200);
        assert!(cut.chars().count() <= 200);
        assert!(
            !cut.ends_with(quoted),
            "the cut stops short of the escape: {cut}"
        );
        assert_eq!(
            redact(cut, secret),
            cut,
            "the sent reason quotes the secret: {cut:?}"
        );
    }

    #[test]
    fn a_secret_quoted_with_any_json_escape_is_redacted() {
        for (secret, quoted) in [
            ("Zq9/Kp2Lm7Xw", r"Zq9\/Kp2Lm7Xw"),
            ("Zq9<Kp2Lm7Xw", r"Zq9\u003CKp2Lm7Xw"),
            ("Zq9Kp2Lm7Xw", r"\u005aq9Kp2Lm7Xw"),
        ] {
            let body = format!(r#"{{"message":"secret {quoted} is not valid"}}"#);
            let redacted = redact(&body, secret);
            assert!(!redacted.contains("Kp2Lm7Xw"), "{redacted}");
            assert!(redacted.contains("********"), "{redacted}");
        }
    }

    #[test]
    fn a_secret_of_backslashes_is_redacted_in_bounded_time() {
        let secret = "\\".repeat(48);
        let started = std::time::Instant::now();
        let redacted = redact(&"\\".repeat(4096), &secret);
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert!(!redacted.contains(&secret), "{redacted}");
    }

    #[test]
    fn a_secret_and_body_of_backslashes_are_redacted_in_bounded_time() {
        let started = std::time::Instant::now();
        let _ = redact(&"\\".repeat(20_000), &format!("{}X", "\\".repeat(1023)));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn controls_and_invisible_characters_are_removed() {
        assert_eq!(
            redact("bad\u{0} key\n\u{200B}id\u{FEFF}\u{AD}\u{E0041}", "s3"),
            "bad keyid"
        );
    }

    #[test]
    fn a_secret_split_by_an_invisible_character_is_redacted() {
        let secret = "Zq9Kp2Lm7XwAb3Cd4Ef5Gh6Ij7Kl8Mn9Op0Qr1St";
        let split = format!("{}\u{200B}{}", &secret[..1], &secret[1..]);
        let reason = redact(&format!("{}x{}", split.repeat(16), split), secret);
        assert!(!reason.contains(&secret[1..]), "{reason}");
        assert_eq!(reason, format!("{}x********", "********".repeat(16)));
        let reason = redact("bad key AK1 s3\u{200B}cr\n3t", "s3cr3t");
        assert_eq!(reason, "bad key AK1 ********");
    }

    #[test]
    fn a_secret_that_reads_as_json_is_found_however_its_quote_mixes_forms() {
        let secret = "\\u0041Kp2Lm7Xw";
        let reason = redact("bad secret \\u0041\\u004bp2Lm7Xw", secret);
        assert_eq!(reason, "bad secret ********");
    }

    #[test]
    fn the_placeholder_never_spells_a_secret_holding_a_star() {
        let secret = "Kp2Lm*";
        let reason = redact("bad secret Kp2LmKp2Lm*", secret);
        assert!(!reason.contains(secret), "{reason}");
        assert_eq!(redact(&reason, secret), reason);
    }

    #[test]
    fn the_placeholder_never_spells_a_secret_read_as_json() {
        let secret = "*\\u2022";
        let reason = redact(&format!("bad secret *{secret}"), secret);
        assert_eq!(redact(&reason, secret), reason, "{reason:?}");
    }

    #[test]
    fn a_quote_cut_from_an_escape_leaves_no_quote_in_the_reason() {
        let secret = "n/\\";
        let reason = redact("n\\u200B/\\n/\\", secret);
        assert_eq!(redact(&reason, secret), reason, "{reason:?}");
    }

    #[test]
    fn a_quote_overlapping_another_is_redacted() {
        assert_eq!(
            redact("bad secret XabcXabcX", "XabcX"),
            "bad secret ********"
        );
    }

    #[test]
    fn an_escape_split_by_an_unseen_character_is_redacted() {
        let secret = "Zq9Kp2Lm7Xw";
        for body in [
            "secret Zq9\\\u{200B}u004bp2Lm7Xw is not valid",
            "secret Zq9\\u00\u{AD}4bp2Lm7Xw is not valid",
        ] {
            assert_eq!(
                redact(body, secret),
                "secret ******** is not valid",
                "{body:?}"
            );
        }
    }

    #[test]
    fn a_secret_split_at_any_point_leaves_no_part_of_it() {
        let secret = "SECRETabcdefghijklmnopqrstuvwxyz0123456789";
        let reason = redact(
            &format!("{}SE\u{200B}{}", "x".repeat(190), &secret[2..]),
            secret,
        );
        assert_eq!(reason, format!("{}********", "x".repeat(190)));
    }

    #[test]
    fn a_secret_of_stars_is_redacted_in_linear_time() {
        let started = std::time::Instant::now();
        let redacted = redact(&format!("bad secret {}", "*".repeat(4096)), "*");
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert_eq!(redacted.chars().count(), "bad secret ".len() + 4096 * 8);
        assert!(!redacted.contains('*'), "{redacted}");
    }

    #[test]
    fn a_secret_quoted_escaped_in_a_json_body_is_redacted() {
        for (secret, quoted) in [
            (r#"Ab"Cd/Ef12"#, r#"Ab\"Cd/Ef12"#),
            (r"Ab\Cd/Ef12", r"Ab\\Cd/Ef12"),
            ("Ab\tCd/Ef12", r"Ab\tCd/Ef12"),
            ("Ab&Cd<Ef>12", r"Ab\u0026Cd\u003cEf\u003e12"),
        ] {
            let body = format!(r#"{{"message":"invalid secret {quoted}"}}"#);
            let reason = redact(&body, secret);
            assert!(!reason.contains(quoted), "{secret:?} survives: {reason}");
            assert!(reason.contains("********"), "{reason}");
        }
    }

    #[test]
    fn a_cause_shows_as_one_word() {
        for (cause, word) in [
            (UnreachableCause::Network, "network"),
            (UnreachableCause::RateLimited, "rate_limited"),
            (UnreachableCause::ProviderError, "provider_error"),
            (UnreachableCause::UnexpectedStatus, "unexpected_status"),
            (UnreachableCause::Other, "other"),
        ] {
            assert_eq!(cause.to_string(), word);
        }
    }

    #[test]
    fn a_body_that_quotes_the_secret_is_redacted() {
        assert_eq!(
            redact("bad secret s3cr3t for AK1 (s3cr3t)", "s3cr3t"),
            "bad secret ******** for AK1 (********)"
        );
        assert_eq!(redact("no secret\n here", ""), "no secret here");
    }
}
