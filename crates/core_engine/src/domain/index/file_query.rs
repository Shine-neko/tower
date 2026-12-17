//! File-name query for `find_file`: plain text or glob, plus match classification.
//!
//! A [`FileQuery`] is parsed once per call (a glob is compiled once) and then
//! classifies each candidate path in O(path length), so a search stays linear
//! in the number of indexed paths. Pure domain: no I/O.
//!
//! # Ranking
//!
//! [`FileMatchKind`] orders matches, best first:
//!
//! | Kind | Condition (text query) |
//! |------|------------------------|
//! | `ExactName` | the file name equals the query |
//! | `ExactNameIgnoreCase` | the file name equals the query, ignoring case |
//! | `PathSuffix` | the query has a `/` and the path ends with it at a component boundary (case-insensitive) |
//! | `NamePrefix` | the file name starts with the query (case-insensitive) |
//! | `Substring` | the path contains the query (case-insensitive) |
//! | `Fuzzy` | the path shares at least one word with the query (token index) |
//!
//! A glob query yields only `Glob` matches.
//!
//! # Decision: glob detection
//!
//! A query is a glob when it contains `*` or `?`. Other glob syntax (`[a-z]`,
//! `{a,b}`) is honoured inside a glob but does not switch a query to glob
//! mode on its own, so a literal name such as `[id].tsx` keeps working as text.
//! Braces are expanded first (at most 1024 alternatives and 16 Ki characters
//! in all, with a matching budget on the regex source), and each alternative
//! is then judged on its own: one without a `/` outside a class matches the
//! file name anywhere (like `.gitignore`); one with a `/` matches the whole
//! workspace-relative path, where `*` and `?` stop at `/` and `**` crosses
//! directories, so `src/{**,gen}/lib.rs` also finds `src/lib.rs`. Matching is
//! case-sensitive and works on characters, so `?` matches `é` in `café.rs`.
//!
//! # Decision: own glob translation on top of `regex`
//!
//! The glob is translated to an anchored Unicode regex and compiled with the
//! `regex` crate (already a dependency) under an explicit size limit, so an
//! oversized pattern is an [`InvalidFileQuery`], never a panic, and `?` or a
//! class matches one character rather than one byte. `globset` was rejected:
//! it compiles byte-oriented regexes (`?` matches one UTF-8 byte) and its
//! `compile_matcher` panics when a valid glob exceeds its automaton limit.
#![forbid(unsafe_code)]

use regex::{Regex, RegexBuilder};

use crate::domain::RelativePath;

/// Longest glob accepted, in bytes; a longer pattern is rejected before compiling.
pub const MAX_GLOB_LEN: usize = 1024;

/// Compiled-size budget for a glob's regex. Real globs use a few KiB.
const GLOB_REGEX_SIZE_LIMIT: usize = 256 * 1024;

/// Most brace alternatives one glob may expand to.
const MAX_BRACE_ALTERNATIVES: usize = 1024;

/// Most characters across all brace alternatives of one glob. The length and
/// alternative caps alone allow 1024 copies of a 1000-character tail.
const MAX_EXPANDED_GLOB_CHARS: usize = 16 * 1024;

/// Most bytes of regex source across all alternatives, checked before the
/// regex is joined or parsed (`size_limit` only bounds the compiled program).
/// A brace-free glob within [`MAX_GLOB_LEN`] translates to about 5 KiB at most.
const MAX_GLOB_REGEX_LEN: usize = 16 * 1024;

/// How a path matched a [`FileQuery`]. Ordered best first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FileMatchKind {
    ExactName,
    ExactNameIgnoreCase,
    PathSuffix,
    NamePrefix,
    Substring,
    Fuzzy,
    Glob,
}

impl FileMatchKind {
    /// Stable wire name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExactName => "exact_name",
            Self::ExactNameIgnoreCase => "exact_name_ignore_case",
            Self::PathSuffix => "path_suffix",
            Self::NamePrefix => "name_prefix",
            Self::Substring => "substring",
            Self::Fuzzy => "fuzzy",
            Self::Glob => "glob",
        }
    }
}

/// One `find_file` hit and how it matched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileMatch {
    pub path: RelativePath,
    pub kind: FileMatchKind,
    /// How many whole query words the path shares; ranks hits of one kind.
    pub shared_words: u32,
}

/// Ranked `find_file` hits, best first, possibly cut to a limit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RankedFiles {
    pub matches: Vec<FileMatch>,
    /// Number of hits before the limit was applied.
    pub total: usize,
}

/// The query text could not be compiled as a glob.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvalidFileQuery(pub String);

impl core::fmt::Display for InvalidFileQuery {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "invalid glob pattern: {}", self.0)
    }
}

/// A parsed `find_file` query.
#[derive(Clone, Debug)]
pub enum FileQuery {
    Text(TextQuery),
    Glob(GlobQuery),
}

#[derive(Clone, Debug)]
pub struct TextQuery {
    raw: String,
    lower: String,
}

#[derive(Clone, Debug)]
pub struct GlobQuery {
    /// Alternatives without a separator, matched against the file name.
    name: Option<Regex>,
    /// Alternatives with a separator, matched against the whole path.
    path: Option<Regex>,
}

impl FileQuery {
    /// Parse `query`: a glob when it contains `*` or `?`, plain text otherwise.
    ///
    /// Surrounding whitespace and a leading `./` or `/` are ignored.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidFileQuery`] when a glob does not compile (for example
    /// an unclosed `[`).
    ///
    /// # Examples
    ///
    /// ```
    /// use core_engine::domain::index::{FileMatchKind, FileQuery};
    ///
    /// let glob = FileQuery::parse("**/Handler.php").unwrap();
    /// assert!(glob.is_glob());
    /// assert_eq!(glob.classify("src/Handler.php"), Some(FileMatchKind::Glob));
    ///
    /// let text = FileQuery::parse("Handler.php").unwrap();
    /// assert_eq!(text.classify("src/Handler.php"), Some(FileMatchKind::ExactName));
    /// ```
    pub fn parse(query: &str) -> Result<Self, InvalidFileQuery> {
        let normalized = normalize(query);
        if !normalized.contains(['*', '?']) {
            return Ok(Self::text(normalized));
        }
        if normalized.len() > MAX_GLOB_LEN {
            return Err(InvalidFileQuery(format!(
                "too long ({} bytes, at most {MAX_GLOB_LEN})",
                normalized.len()
            )));
        }
        let chars: Vec<char> = normalized.chars().collect();
        let mut names = Vec::new();
        let mut paths = Vec::new();
        let mut regex_len = 0;
        for glob in expand_braces(&chars, &mut 0, false)? {
            let (re, has_separator) = translate(&glob)?;
            regex_len += re.len() + 1;
            if regex_len > MAX_GLOB_REGEX_LEN {
                return Err(InvalidFileQuery(format!(
                    "too complex (its regex exceeds {MAX_GLOB_REGEX_LEN} bytes)"
                )));
            }
            if has_separator {
                paths.push(re);
            } else {
                names.push(re);
            }
        }
        Ok(Self::Glob(GlobQuery {
            name: compile_alternatives(&names)?,
            path: compile_alternatives(&paths)?,
        }))
    }

    /// Build a plain-text query, never a glob (used where an invalid glob must
    /// still search literally).
    #[must_use]
    pub fn text(query: &str) -> Self {
        let raw = normalize(query).to_owned();
        let lower = fold_case(&raw);
        Self::Text(TextQuery { raw, lower })
    }

    #[must_use]
    pub fn is_glob(&self) -> bool {
        matches!(self, Self::Glob(_))
    }

    /// True for a text query with nothing to match.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Text(text) if text.raw.is_empty())
    }

    /// The text to look up in the token index, `None` for a glob.
    #[must_use]
    pub fn text_str(&self) -> Option<&str> {
        match self {
            Self::Text(text) => Some(&text.raw),
            Self::Glob(_) => None,
        }
    }

    /// Classify a workspace-relative `path` by string structure alone.
    ///
    /// Returns `None` when the path does not match structurally; for a text
    /// query the caller may still keep it as [`FileMatchKind::Fuzzy`] through
    /// the token index.
    #[must_use]
    pub fn classify(&self, path: &str) -> Option<FileMatchKind> {
        match self {
            Self::Glob(glob) => {
                let by_name = glob
                    .name
                    .as_ref()
                    .is_some_and(|re| re.is_match(file_name(path)));
                let by_path = || glob.path.as_ref().is_some_and(|re| re.is_match(path));
                (by_name || by_path()).then_some(FileMatchKind::Glob)
            }
            Self::Text(text) => text.classify(path),
        }
    }
}

impl TextQuery {
    fn classify(&self, path: &str) -> Option<FileMatchKind> {
        if self.raw.is_empty() {
            return None;
        }
        let lower = self.lower.as_str();
        let folded_path = Folded::new(path);
        // Every structural kind implies the path contains the query, so one
        // prefiltered scan rejects most paths before any finer check.
        if !folded_path.contains(lower) {
            return None;
        }
        let name = file_name(path);
        if name == self.raw {
            return Some(FileMatchKind::ExactName);
        }
        let name = Folded::new(name);
        if name.eq(lower) {
            return Some(FileMatchKind::ExactNameIgnoreCase);
        }
        if self.raw.contains('/') && folded_path.ends_with_component(lower) {
            return Some(FileMatchKind::PathSuffix);
        }
        if name.starts_with(lower) {
            return Some(FileMatchKind::NamePrefix);
        }
        Some(FileMatchKind::Substring)
    }
}

/// Fold `s` for case-insensitive comparison, one character at a time.
///
/// `str::to_lowercase` is context-sensitive (a capital sigma at the end of a
/// word becomes `ς`, elsewhere `σ`), so a query and a longer path holding it
/// could fold differently. Per-character lowercasing, with final sigma mapped
/// to `σ` as Unicode case folding does, gives both the same result.
fn fold_case(s: &str) -> String {
    s.chars()
        .flat_map(char::to_lowercase)
        .map(|c| if c == 'ς' { 'σ' } else { c })
        .collect()
}

/// A string compared case-insensitively against an already folded needle.
///
/// ASCII input (the common case for paths) is compared in place, ignoring
/// ASCII case; anything else is lowercased once. Either way no allocation
/// happens for an ASCII path, which keeps the per-path cost of a search low.
enum Folded<'a> {
    Ascii(&'a [u8]),
    Lowered(String),
}

impl<'a> Folded<'a> {
    fn new(s: &'a str) -> Self {
        if s.is_ascii() {
            Self::Ascii(s.as_bytes())
        } else {
            Self::Lowered(fold_case(s))
        }
    }

    fn bytes(&self) -> &[u8] {
        match self {
            Self::Ascii(bytes) => bytes,
            Self::Lowered(s) => s.as_bytes(),
        }
    }

    fn matches_at(&self, start: usize, needle: &str) -> bool {
        let hay = &self.bytes()[start..start + needle.len()];
        match self {
            Self::Ascii(_) => hay.eq_ignore_ascii_case(needle.as_bytes()),
            Self::Lowered(_) => hay == needle.as_bytes(),
        }
    }

    fn eq(&self, needle: &str) -> bool {
        self.bytes().len() == needle.len() && self.matches_at(0, needle)
    }

    fn starts_with(&self, needle: &str) -> bool {
        self.bytes().len() >= needle.len() && self.matches_at(0, needle)
    }

    /// Equal to `needle`, or ends with `/` followed by `needle`.
    fn ends_with_component(&self, needle: &str) -> bool {
        let len = self.bytes().len();
        if len < needle.len() {
            return false;
        }
        let start = len - needle.len();
        (start == 0 || self.bytes()[start - 1] == b'/') && self.matches_at(start, needle)
    }

    fn contains(&self, needle: &str) -> bool {
        let hay = self.bytes();
        let Some(&first) = needle.as_bytes().first() else {
            return true;
        };
        if hay.len() < needle.len() {
            return false;
        }
        let window = &hay[..=hay.len() - needle.len()];
        // Jump between occurrences of the needle's first byte (either ASCII
        // case) instead of comparing at every offset.
        let upper = match self {
            Self::Ascii(_) => first.to_ascii_uppercase(),
            Self::Lowered(_) => first,
        };
        memchr::memchr2_iter(first, upper, window).any(|start| self.matches_at(start, needle))
    }
}

/// Expand the brace alternatives of `chars` from `pos` into brace-free globs.
///
/// Escapes and classes are copied verbatim (a `{` inside them is literal), so
/// [`translate`] sees the same syntax minus braces. Expanding first lets `**`
/// and the separator decision see the alternative in its real context: in
/// `src/{**,gen}/lib.rs` the `**` is followed by `/`. When `nested`, stops
/// before the `,` or `}` that ends the current alternative.
fn expand_braces(
    chars: &[char],
    pos: &mut usize,
    nested: bool,
) -> Result<Vec<Vec<char>>, InvalidFileQuery> {
    let mut out: Vec<Vec<char>> = vec![Vec::new()];
    // Characters across `out`, kept within `MAX_EXPANDED_GLOB_CHARS`.
    let mut size = 0;
    let append = |out: &mut Vec<Vec<char>>, size: &mut usize, piece: &[char]| {
        *size = checked_expanded_size(out.len().saturating_mul(piece.len()), *size)?;
        for glob in out.iter_mut() {
            glob.extend_from_slice(piece);
        }
        Ok::<(), InvalidFileQuery>(())
    };
    while let Some(&c) = chars.get(*pos) {
        if nested && matches!(c, ',' | '}') {
            return Ok(out);
        }
        *pos += 1;
        match c {
            '\\' => {
                let Some(&next) = chars.get(*pos) else {
                    return Err(InvalidFileQuery("dangling escape `\\`".to_owned()));
                };
                *pos += 1;
                append(&mut out, &mut size, &['\\', next])?;
            }
            '[' => {
                let end = class_end(chars, *pos)?;
                append(&mut out, &mut size, &chars[*pos - 1..end])?;
                *pos = end;
            }
            '{' => {
                let mut alternatives: Vec<Vec<char>> = Vec::new();
                let mut alternatives_size = 0;
                loop {
                    let inner = expand_braces(chars, pos, true)?;
                    alternatives_size =
                        checked_expanded_size(inner.iter().map(Vec::len).sum(), alternatives_size)?;
                    alternatives.extend(inner);
                    if alternatives.len() > MAX_BRACE_ALTERNATIVES {
                        return Err(too_many_alternatives());
                    }
                    match chars.get(*pos) {
                        Some(',') => *pos += 1,
                        Some('}') => {
                            *pos += 1;
                            break;
                        }
                        _ => return Err(InvalidFileQuery("unclosed `{`".to_owned())),
                    }
                }
                if out.len() * alternatives.len() > MAX_BRACE_ALTERNATIVES {
                    return Err(too_many_alternatives());
                }
                // Each prefix is copied once per alternative, and each
                // alternative once per prefix.
                size = checked_expanded_size(
                    size.saturating_mul(alternatives.len()),
                    out.len().saturating_mul(alternatives_size),
                )?;
                out = out
                    .iter()
                    .flat_map(|prefix| {
                        alternatives
                            .iter()
                            .map(move |alternative| [prefix.as_slice(), alternative].concat())
                    })
                    .collect();
            }
            other => append(&mut out, &mut size, &[other])?,
        }
    }
    if nested {
        return Err(InvalidFileQuery("unclosed `{`".to_owned()));
    }
    Ok(out)
}

/// `a + b` when it stays within [`MAX_EXPANDED_GLOB_CHARS`].
fn checked_expanded_size(a: usize, b: usize) -> Result<usize, InvalidFileQuery> {
    a.checked_add(b)
        .filter(|&size| size <= MAX_EXPANDED_GLOB_CHARS)
        .ok_or_else(|| {
            InvalidFileQuery(format!(
                "too complex (its braces expand past {MAX_EXPANDED_GLOB_CHARS} characters)"
            ))
        })
}

fn too_many_alternatives() -> InvalidFileQuery {
    InvalidFileQuery(format!(
        "too many brace alternatives (at most {MAX_BRACE_ALTERNATIVES})"
    ))
}

/// Compile translated alternatives into one anchored regex, `None` when empty.
fn compile_alternatives(alternatives: &[String]) -> Result<Option<Regex>, InvalidFileQuery> {
    if alternatives.is_empty() {
        return Ok(None);
    }
    // `(?s)` lets a globstar's `.` cross a newline in a name.
    let pattern = format!("(?s)^(?:{})$", alternatives.join("|"));
    RegexBuilder::new(&pattern)
        .size_limit(GLOB_REGEX_SIZE_LIMIT)
        .dfa_size_limit(GLOB_REGEX_SIZE_LIMIT)
        .build()
        .map(Some)
        .map_err(|err| InvalidFileQuery(err.to_string()))
}

/// Index after the `]` closing the class that starts after `[` at `start`,
/// read with the same rules as [`push_class`].
fn class_end(chars: &[char], start: usize) -> Result<usize, InvalidFileQuery> {
    let mut i = start;
    if matches!(chars.get(i), Some('!' | '^')) {
        i += 1;
    }
    let mut first = true;
    loop {
        let Some(&c) = chars.get(i) else {
            return Err(InvalidFileQuery("unclosed `[`".to_owned()));
        };
        i += 1;
        if c == ']' && !first {
            return Ok(i);
        }
        first = false;
    }
}

/// Translate a brace-free glob into an unanchored regex, and say whether it
/// has a path separator (a `/` outside any class), which makes it match the
/// whole path rather than the file name.
///
/// `?` is one character other than `/`, `*` any run of them, `**` as a whole
/// path segment any number of directories (`**/` may match none), `[...]` and
/// `[!...]` a character class that never matches `/`, and a backslash escapes
/// the next character. Anything else is literal. The `.` of a globstar is
/// meant to run with `(?s)`, so it also crosses a newline like `[^/]` does.
fn translate(chars: &[char]) -> Result<(String, bool), InvalidFileQuery> {
    let mut re = String::new();
    let mut has_separator = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let segment_start = i == 0 || chars[i - 1] == '/';
        i += 1;
        match c {
            '\\' => {
                let Some(&next) = chars.get(i) else {
                    return Err(InvalidFileQuery("dangling escape `\\`".to_owned()));
                };
                i += 1;
                has_separator |= next == '/';
                re.push_str(&regex::escape(next.encode_utf8(&mut [0; 4])));
            }
            '?' => re.push_str("[^/]"),
            '*' => {
                let mut stars = 1;
                while chars.get(i) == Some(&'*') {
                    stars += 1;
                    i += 1;
                }
                let next = chars.get(i).copied();
                let globstar = stars >= 2 && segment_start;
                if globstar && next == Some('/') {
                    i += 1;
                    has_separator = true;
                    re.push_str("(?:.*/)?");
                } else if globstar && next.is_none() {
                    re.push_str(".*");
                } else {
                    re.push_str("[^/]*");
                }
            }
            '[' => i = push_class(chars, i, &mut re)?,
            '/' => {
                has_separator = true;
                re.push('/');
            }
            other => re.push_str(&regex::escape(other.encode_utf8(&mut [0; 4]))),
        }
    }
    Ok((re, has_separator))
}

/// Translate the class starting after `[` at `start`; return the index after
/// its closing `]`.
fn push_class(chars: &[char], start: usize, re: &mut String) -> Result<usize, InvalidFileQuery> {
    let mut i = start;
    let negated = matches!(chars.get(i), Some('!' | '^'));
    if negated {
        i += 1;
    }
    let mut items = String::new();
    let mut first = true;
    loop {
        let Some(&c) = chars.get(i) else {
            return Err(InvalidFileQuery("unclosed `[`".to_owned()));
        };
        i += 1;
        if c == ']' && !first {
            break;
        }
        first = false;
        let escaped = |c: char| regex::escape(c.encode_utf8(&mut [0; 4]));
        if chars.get(i) == Some(&'-') && chars.get(i + 1).is_some_and(|&end| end != ']') {
            let end = chars[i + 1];
            if end < c {
                return Err(InvalidFileQuery(format!("invalid range `{c}-{end}`")));
            }
            items.push_str(&escaped(c));
            items.push('-');
            items.push_str(&escaped(end));
            i += 2;
        } else {
            items.push_str(&escaped(c));
        }
    }
    if negated {
        re.push_str("[^/");
        re.push_str(&items);
        re.push(']');
    } else {
        re.push_str("[[");
        re.push_str(&items);
        re.push_str("]&&[^/]]");
    }
    Ok(i)
}

fn normalize(query: &str) -> &str {
    let mut q = query.trim();
    loop {
        if let Some(rest) = q.strip_prefix("./") {
            q = rest;
        } else if let Some(rest) = q.strip_prefix('/') {
            q = rest;
        } else {
            return q;
        }
    }
}

/// Last path component of a slash-separated path.
fn file_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

#[cfg(test)]
mod tests {
    use super::{FileMatchKind, FileQuery};

    fn classify(query: &str, path: &str) -> Option<FileMatchKind> {
        FileQuery::parse(query).unwrap().classify(path)
    }

    #[test]
    fn exact_name_is_case_sensitive_first_then_case_insensitive() {
        assert_eq!(
            classify("Handler.php", "src/Handler.php"),
            Some(FileMatchKind::ExactName)
        );
        assert_eq!(
            classify("handler.php", "src/Handler.php"),
            Some(FileMatchKind::ExactNameIgnoreCase)
        );
        assert!(FileMatchKind::ExactName < FileMatchKind::ExactNameIgnoreCase);
    }

    #[test]
    fn path_suffix_needs_a_slash_and_a_component_boundary() {
        assert_eq!(
            classify(
                "MessageHandler/Handler.php",
                "src/MessageHandler/Handler.php"
            ),
            Some(FileMatchKind::PathSuffix)
        );
        assert_eq!(
            classify(
                "src/MessageHandler/Handler.php",
                "src/MessageHandler/Handler.php"
            ),
            Some(FileMatchKind::PathSuffix)
        );
        // "ageHandler/Handler.php" is a raw suffix but not at a boundary.
        assert_eq!(
            classify("ageHandler/Handler.php", "src/MessageHandler/Handler.php"),
            Some(FileMatchKind::Substring)
        );
    }

    #[test]
    fn name_prefix_and_substring_are_case_insensitive() {
        assert_eq!(
            classify("refspushed", "src/RefsPushedHandler.php"),
            Some(FileMatchKind::NamePrefix)
        );
        assert_eq!(
            classify("pushedhandler", "src/RefsPushedHandler.php"),
            Some(FileMatchKind::Substring)
        );
        assert_eq!(classify("Unrelated", "src/RefsPushedHandler.php"), None);
    }

    #[test]
    fn ranking_order_is_exact_then_suffix_then_prefix_then_substring_then_fuzzy() {
        let mut kinds = vec![
            FileMatchKind::Fuzzy,
            FileMatchKind::Substring,
            FileMatchKind::NamePrefix,
            FileMatchKind::PathSuffix,
            FileMatchKind::ExactNameIgnoreCase,
            FileMatchKind::ExactName,
        ];
        kinds.sort();
        assert_eq!(
            kinds,
            [
                FileMatchKind::ExactName,
                FileMatchKind::ExactNameIgnoreCase,
                FileMatchKind::PathSuffix,
                FileMatchKind::NamePrefix,
                FileMatchKind::Substring,
                FileMatchKind::Fuzzy,
            ]
        );
    }

    #[test]
    fn star_or_question_mark_switches_to_glob_mode() {
        assert!(FileQuery::parse("**/Handler.php").unwrap().is_glob());
        assert!(FileQuery::parse("Handl?r.php").unwrap().is_glob());
        assert!(!FileQuery::parse("Handler.php").unwrap().is_glob());
        // Brackets alone stay literal text, so route files like `[id].tsx` work.
        assert!(!FileQuery::parse("[id].tsx").unwrap().is_glob());
    }

    #[test]
    fn double_star_glob_matches_at_any_depth_including_root() {
        let glob = FileQuery::parse("**/Handler.php").unwrap();
        assert_eq!(glob.classify("Handler.php"), Some(FileMatchKind::Glob));
        assert_eq!(
            glob.classify("src/a/b/Handler.php"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(glob.classify("src/OtherHandler.php"), None);
        assert_eq!(glob.classify("src/Handler.php.bak"), None);
    }

    #[test]
    fn single_star_does_not_cross_directories_in_a_path_glob() {
        let glob = FileQuery::parse("src/*.php").unwrap();
        assert_eq!(glob.classify("src/a.php"), Some(FileMatchKind::Glob));
        assert_eq!(glob.classify("src/sub/a.php"), None);
    }

    #[test]
    fn glob_without_slash_matches_the_file_name_anywhere() {
        let glob = FileQuery::parse("*Handler.php").unwrap();
        assert_eq!(
            glob.classify("src/MessageHandler/RefsPushedHandler.php"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(glob.classify("config/bundles.php"), None);
        let question = FileQuery::parse("?.rs").unwrap();
        assert_eq!(question.classify("src/a.rs"), Some(FileMatchKind::Glob));
        assert_eq!(question.classify("src/ab.rs"), None);
    }

    #[test]
    fn leading_dot_slash_and_whitespace_are_ignored() {
        assert_eq!(
            classify("  ./src/*.php ", "src/a.php"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(
            classify("/src/a.php", "src/a.php"),
            Some(FileMatchKind::PathSuffix)
        );
    }

    #[test]
    fn invalid_glob_is_an_error_and_text_builds_a_literal_query() {
        let err = FileQuery::parse("src/[*.php").unwrap_err();
        assert!(err.to_string().contains("invalid glob pattern"), "{err}");
        let literal = FileQuery::text("src/[*.php");
        assert!(!literal.is_glob());
        assert_eq!(
            literal.classify("src/[*.php"),
            Some(FileMatchKind::PathSuffix)
        );
    }

    #[test]
    fn empty_query_matches_nothing() {
        let query = FileQuery::parse("   ").unwrap();
        assert!(query.is_empty());
        assert_eq!(query.classify("src/a.rs"), None);
    }

    #[test]
    fn question_mark_and_classes_match_one_unicode_character() {
        let glob = FileQuery::parse("caf?.rs").unwrap();
        assert_eq!(glob.classify("src/café.rs"), Some(FileMatchKind::Glob));
        assert_eq!(glob.classify("src/cafés.rs"), None);
        assert_eq!(
            classify("docs/?.md", "docs/é.md"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(
            classify("[éè]t?.md", "docs/été.md"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(
            classify("[!é]*.md", "docs/été.md"),
            None,
            "a negated class excludes a multibyte character"
        );
        assert_eq!(
            classify("été*.md", "docs/été2.md"),
            Some(FileMatchKind::Glob)
        );
    }

    #[test]
    fn braces_escapes_and_classes_follow_glob_syntax() {
        let glob = FileQuery::parse("*.{rs,toml}").unwrap();
        assert_eq!(glob.classify("Cargo.toml"), Some(FileMatchKind::Glob));
        assert_eq!(glob.classify("src/lib.rs"), Some(FileMatchKind::Glob));
        assert_eq!(glob.classify("README.md"), None);
        assert_eq!(
            classify("src/\\*.rs", "src/*.rs"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(classify("src/\\*.rs", "src/a.rs"), None);
        assert_eq!(
            classify("file[0-9].?s", "file7.rs"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(classify("src/[a/]*", "src/x"), None);
        assert_eq!(classify("**", "a/b/c.rs"), Some(FileMatchKind::Glob));
        assert_eq!(classify("src/**", "src/a/b.rs"), Some(FileMatchKind::Glob));
        assert_eq!(
            classify("src/**/b.rs", "src/b.rs"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(
            classify("src/**/b.rs", "src/x/y/b.rs"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(classify("src/**/b.rs", "srcb.rs"), None);
        assert!(FileQuery::parse("*.{rs,toml").is_err(), "unclosed brace");
        assert!(FileQuery::parse("*[a").is_err(), "unclosed class");
    }

    #[test]
    fn globstar_inside_a_brace_alternative_may_match_no_directory() {
        let glob = FileQuery::parse("src/{**,generated}/lib.rs").unwrap();
        assert_eq!(glob.classify("src/lib.rs"), Some(FileMatchKind::Glob));
        assert_eq!(glob.classify("src/a/b/lib.rs"), Some(FileMatchKind::Glob));
        assert_eq!(
            glob.classify("src/generated/lib.rs"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(glob.classify("srclib.rs"), None);
        assert_eq!(glob.classify("src/lib.rs.bak"), None);
    }

    #[test]
    fn slash_inside_a_class_does_not_make_a_path_glob() {
        let glob = FileQuery::parse("[!/]*.rs").unwrap();
        assert_eq!(glob.classify("src/main.rs"), Some(FileMatchKind::Glob));
        assert_eq!(glob.classify("main.rs"), Some(FileMatchKind::Glob));
        assert_eq!(glob.classify("src/main.md"), None);
    }

    #[test]
    fn each_brace_alternative_decides_name_or_path_matching() {
        let glob = FileQuery::parse("{src/*.rs,*.md}").unwrap();
        assert_eq!(glob.classify("src/a.rs"), Some(FileMatchKind::Glob));
        assert_eq!(glob.classify("src/sub/a.rs"), None);
        assert_eq!(glob.classify("docs/deep/x.md"), Some(FileMatchKind::Glob));
        assert_eq!(glob.classify("docs/x.rs"), None);
    }

    #[test]
    fn globstar_crosses_directory_names_containing_a_newline() {
        assert_eq!(
            classify("**/lib.rs", "a\nb/lib.rs"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(
            classify("src/**", "src/a\nb/c.rs"),
            Some(FileMatchKind::Glob)
        );
        assert_eq!(
            classify("src/**/c.rs", "src/a\nb/c.rs"),
            Some(FileMatchKind::Glob)
        );
    }

    #[test]
    fn brace_expansion_that_multiplies_a_long_glob_is_rejected_before_compiling() {
        // Under both the length cap and the alternative cap, but 1024 copies
        // of 970 `?` would be about four million regex characters.
        let glob = format!("{}{}", "{a,b}".repeat(10), "?".repeat(970));
        assert!(glob.len() <= super::MAX_GLOB_LEN);
        let err = FileQuery::parse(&glob).unwrap_err();
        assert!(err.to_string().contains("too complex"), "{err}");

        // Few enough expanded characters, but `?` translates to four bytes.
        let glob = format!("{}{}", "{a,b}".repeat(3), "?".repeat(1000));
        let err = FileQuery::parse(&glob).unwrap_err();
        assert!(err.to_string().contains("too complex"), "{err}");

        assert!(FileQuery::parse("src/{a,b,c}/{x,y}/*.{rs,toml,md}").is_ok());
    }

    #[test]
    fn case_insensitive_matching_folds_each_character_independently() {
        // `to_lowercase` on a whole string turns a final capital sigma into
        // `ς`, so `ΟΣ` and the start of `ΟΣΑ.rs` would lowercase differently.
        assert_eq!(
            classify("ΟΣ", "src/ΟΣΑ.rs"),
            Some(FileMatchKind::NamePrefix)
        );
        assert_eq!(classify("ΟΣ", "src/ος.rs"), Some(FileMatchKind::NamePrefix));
        assert_eq!(
            classify("οσα.rs", "src/ΟΣΑ.rs"),
            Some(FileMatchKind::ExactNameIgnoreCase)
        );
        assert_eq!(
            classify("ΟΣΑ.rs", "src/ΟΣΑ.rs"),
            Some(FileMatchKind::ExactName)
        );
    }

    #[test]
    fn too_many_brace_alternatives_are_rejected() {
        let glob = format!("*{}", "{a,b}".repeat(11));
        let err = FileQuery::parse(&glob).unwrap_err();
        assert!(err.to_string().contains("brace alternatives"), "{err}");
    }

    #[test]
    fn oversized_glob_is_rejected_instead_of_panicking() {
        let too_long = format!("*{}", "a".repeat(super::MAX_GLOB_LEN));
        let err = FileQuery::parse(&too_long).unwrap_err();
        assert!(err.to_string().contains("too long"), "{err}");

        // Short enough to pass the length check, but its compiled automaton is
        // far past the size limit.
        let heavy = "?".repeat(1000);
        assert!(heavy.len() <= super::MAX_GLOB_LEN);
        let err = FileQuery::parse(&heavy).unwrap_err();
        assert!(err.to_string().contains("invalid glob pattern"), "{err}");
    }

    #[test]
    fn unicode_names_compare_case_insensitively() {
        assert_eq!(
            classify("ÉTÉ.md", "docs/été.md"),
            Some(FileMatchKind::ExactNameIgnoreCase)
        );
    }
}
