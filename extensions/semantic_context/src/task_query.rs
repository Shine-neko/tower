//! Pure query planning for `context_for_task`.
//!
//! Embedding a long, multi-topic task as one vector averages its topics away,
//! so a task longer than one short query is split into a bounded list of
//! focused sub-queries, and the code identifiers it names (types, methods,
//! snake_case names, paths) are collected to promote chunks that mention them.

use std::collections::HashSet;

use crate::SemanticChunk;

/// Most sub-queries a task is split into (one batched embedding call).
pub const MAX_TASK_QUERIES: usize = 8;
/// A task at most this long (in chars) stays one query, exactly as given.
/// Longer sub-queries are cut at a word boundary to this length.
pub const MAX_TASK_QUERY_CHARS: usize = 240;
/// Sub-queries shorter than this (in chars) carry no topic and are dropped.
const MIN_TASK_QUERY_CHARS: usize = 12;
/// Most identifiers kept from one task.
const MAX_TASK_IDENTIFIERS: usize = 32;
/// Identifier mentions in a chunk which earn the full symbol score.
const SYMBOL_SATURATION: usize = 3;
/// Share of the identifier score earned by a chunk whose file the task names.
const PATH_WEIGHT: f32 = 0.6;

/// Split a task into the sub-queries to embed. A short task, or one which
/// yields fewer than two topical segments, is returned unchanged as the only
/// query. Otherwise the result holds, in task order, the non-empty lines
/// (headings and list markers stripped), long lines split into sentences,
/// each cut to [`MAX_TASK_QUERY_CHARS`], deduplicated and capped at
/// [`MAX_TASK_QUERIES`].
pub fn split_task_queries(task: &str) -> Vec<String> {
    if task.trim().chars().count() <= MAX_TASK_QUERY_CHARS {
        return vec![task.to_owned()];
    }
    let mut queries: Vec<String> = Vec::new();
    for line in task.lines() {
        if queries.len() == MAX_TASK_QUERIES {
            break;
        }
        for segment in line_segments(strip_line_markers(line)) {
            if queries.len() == MAX_TASK_QUERIES {
                break;
            }
            if segment.chars().count() < MIN_TASK_QUERY_CHARS
                || !segment.chars().any(char::is_alphabetic)
                || queries
                    .iter()
                    .any(|query| query.eq_ignore_ascii_case(&segment))
            {
                continue;
            }
            queries.push(segment);
        }
    }
    if queries.len() < 2 {
        return vec![task.to_owned()];
    }
    queries
}

fn strip_line_markers(line: &str) -> &str {
    let line = line.trim().trim_start_matches('#').trim_start();
    if let Some(rest) = line
        .strip_prefix("- ")
        .or_else(|| line.strip_prefix("* "))
        .or_else(|| line.strip_prefix("+ "))
    {
        return rest.trim_start();
    }
    let digits = line.chars().take_while(char::is_ascii_digit).count();
    if digits > 0
        && let Some(rest) = line[digits..]
            .strip_prefix(". ")
            .or_else(|| line[digits..].strip_prefix(") "))
    {
        return rest.trim_start();
    }
    line
}

/// One line as segments: the whole line when short enough, else its
/// sentences, greedily merged back while they fit, each cut to the bound.
fn line_segments(line: &str) -> Vec<String> {
    if line.chars().count() <= MAX_TASK_QUERY_CHARS {
        return vec![line.to_owned()];
    }
    let mut segments = Vec::new();
    let mut current = String::new();
    for sentence in sentences(line) {
        if !current.is_empty()
            && current.chars().count() + 1 + sentence.chars().count() > MAX_TASK_QUERY_CHARS
        {
            segments.push(cut_at_word(&current));
            current.clear();
        }
        if !current.is_empty() {
            current.push(' ');
        }
        current.push_str(sentence);
    }
    if !current.is_empty() {
        segments.push(cut_at_word(&current));
    }
    segments
}

/// Sentences end at `.`, `!`, `?` or `;` followed by whitespace, so dotted
/// names, versions and paths stay whole.
fn sentences(line: &str) -> Vec<&str> {
    let mut sentences = Vec::new();
    let mut start = 0;
    let mut chars = line.char_indices().peekable();
    while let Some((index, character)) = chars.next() {
        let ends = matches!(character, '.' | '!' | '?' | ';')
            && chars.peek().is_some_and(|(_, next)| next.is_whitespace());
        if ends {
            let end = index + character.len_utf8();
            let sentence = line[start..end].trim();
            if !sentence.is_empty() {
                sentences.push(sentence);
            }
            start = end;
        }
    }
    let rest = line[start..].trim();
    if !rest.is_empty() {
        sentences.push(rest);
    }
    sentences
}

fn cut_at_word(text: &str) -> String {
    if text.chars().count() <= MAX_TASK_QUERY_CHARS {
        return text.to_owned();
    }
    let end = text
        .char_indices()
        .nth(MAX_TASK_QUERY_CHARS)
        .map_or(text.len(), |(index, _)| index);
    let head = &text[..end];
    head.rfind(char::is_whitespace)
        .filter(|&space| space > 0)
        .map_or(head, |space| &head[..space])
        .trim_end()
        .to_owned()
}

/// Code identifiers and paths a task names, used to promote chunks which
/// contain them or belong to the files they name.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TaskIdentifiers {
    symbols: Vec<String>,
    /// The same symbols, for one lookup per snippet token.
    symbol_lookup: HashSet<String>,
    paths: Vec<String>,
}

impl TaskIdentifiers {
    /// CamelCase, camelCase, acronym-led PascalCase (`HTTPServer`) and
    /// snake_case names, plus capitalized words used mid-sentence
    /// (`the Space resource`), in task order.
    pub fn symbols(&self) -> &[String] {
        &self.symbols
    }

    /// Workspace-style paths (`src/PullRequest/PushTracker`), lowercased.
    pub fn paths(&self) -> &[String] {
        &self.paths
    }

    pub fn is_empty(&self) -> bool {
        self.symbols.is_empty() && self.paths.is_empty()
    }

    /// Score in `[0, 1]`: [`PATH_WEIGHT`] when the chunk's file is named by
    /// the task (its stem equals a symbol or its path contains a named path),
    /// plus the rest for the named symbols the snippet mentions, saturating
    /// at [`SYMBOL_SATURATION`] mentions.
    pub fn score(&self, chunk: &SemanticChunk) -> f32 {
        if self.is_empty() {
            return 0.0;
        }
        let path = chunk.path.as_str();
        let file_name = path.rsplit('/').next().unwrap_or(path);
        let stem = file_name.split('.').next().unwrap_or(file_name);
        let lowered_path = path.to_ascii_lowercase();
        let named_file = self
            .symbols
            .iter()
            .any(|symbol| symbol.eq_ignore_ascii_case(stem))
            || self
                .paths
                .iter()
                .any(|named| lowered_path.contains(named.as_str()));
        // One scan of the snippet, stopping at the saturating count of
        // distinct named symbols.
        let mut mentioned: Vec<&str> = Vec::with_capacity(SYMBOL_SATURATION);
        for token in chunk
            .snippet
            .as_str()
            .split(|character: char| !is_identifier_char(character))
        {
            if !token.is_empty()
                && self.symbol_lookup.contains(token)
                && !mentioned.contains(&token)
            {
                mentioned.push(token);
                if mentioned.len() == SYMBOL_SATURATION {
                    break;
                }
            }
        }
        let mentioned = mentioned.len();
        let symbols = mentioned.min(SYMBOL_SATURATION) as f32 / SYMBOL_SATURATION as f32;
        let path_score = if named_file { 1.0 } else { 0.0 };
        PATH_WEIGHT * path_score + (1.0 - PATH_WEIGHT) * symbols
    }
}

/// Collect the identifiers a task names. Plain words are ignored, as are
/// capitalized words opening a line or a sentence and all-caps words.
pub fn task_identifiers(task: &str) -> TaskIdentifiers {
    let mut identifiers = TaskIdentifiers::default();
    let mut seen_paths = HashSet::new();
    for line in task.lines() {
        if identifiers.symbols.len() == MAX_TASK_IDENTIFIERS
            && identifiers.paths.len() == MAX_TASK_IDENTIFIERS
        {
            break;
        }
        let mut sentence_start = true;
        for word in strip_line_markers(line).split_whitespace() {
            let trimmed = word.trim_matches(|character: char| {
                !(is_identifier_char(character) || character == '/')
            });
            if identifiers.paths.len() < MAX_TASK_IDENTIFIERS
                && trimmed.contains('/')
                && trimmed.split('/').filter(|s| !s.is_empty()).count() > 1
            {
                let path = trimmed.trim_matches('/').to_ascii_lowercase();
                if seen_paths.insert(path.clone()) {
                    identifiers.paths.push(path);
                }
            }
            for (position, token) in word
                .split(|character: char| !is_identifier_char(character))
                .filter(|token| !token.is_empty())
                .enumerate()
            {
                if identifiers.symbols.len() == MAX_TASK_IDENTIFIERS {
                    break;
                }
                let opens_sentence = sentence_start && position == 0;
                if (is_code_identifier(token) || (!opens_sentence && is_proper_name(token)))
                    && !identifiers.symbol_lookup.contains(token)
                {
                    identifiers.symbol_lookup.insert(token.to_owned());
                    identifiers.symbols.push(token.to_owned());
                }
            }
            sentence_start = word.ends_with(['.', ':', '!', '?', ';']);
        }
    }
    identifiers
}

fn is_identifier_char(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

/// `camelCase`, `PascalCase` with two humps or more, acronym-led
/// `PascalCase` (`HTTPServer`: an acronym, then a capitalized word of two
/// lowercase letters or more, so `IDs` stays a plain acronym), and
/// `snake_case`.
fn is_code_identifier(token: &str) -> bool {
    let bytes = token.as_bytes();
    let camel = bytes
        .windows(2)
        .any(|pair| pair[0].is_ascii_lowercase() && pair[1].is_ascii_uppercase());
    let acronym_led = bytes.windows(4).any(|window| {
        window[0].is_ascii_uppercase()
            && window[1].is_ascii_uppercase()
            && window[2].is_ascii_lowercase()
            && window[3].is_ascii_lowercase()
    });
    let snake = token
        .split('_')
        .filter(|part| part.chars().any(|c| c.is_ascii_alphabetic()))
        .count()
        > 1;
    camel || acronym_led || snake
}

/// A capitalized word such as `Space`: one capital then lowercase letters.
fn is_proper_name(token: &str) -> bool {
    let mut chars = token.chars();
    token.len() >= 3
        && chars.next().is_some_and(|c| c.is_ascii_uppercase())
        && chars.all(|c| c.is_ascii_lowercase())
}
