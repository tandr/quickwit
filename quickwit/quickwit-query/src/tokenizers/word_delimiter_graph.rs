// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::ops::Range;

use tantivy::tokenizer::{Token, TokenFilter, TokenStream, Tokenizer};

use super::CodeTokenizer;

/// Preserve each input token alongside its parts and uninterrupted runs of words.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WordDelimiterGraphFilter {
    pub min_length: usize,
    pub preserve_original: bool,
    pub split_on_case_change: bool,
    pub split_on_numerics: bool,
    pub catenate_alpha: bool,
    pub catenate_alphanumeric: bool,
    pub email_aliases: bool,
}

impl Default for WordDelimiterGraphFilter {
    fn default() -> Self {
        Self {
            min_length: 0,
            preserve_original: true,
            split_on_case_change: true,
            split_on_numerics: true,
            catenate_alpha: true,
            catenate_alphanumeric: false,
            email_aliases: false,
        }
    }
}

impl WordDelimiterGraphFilter {
    pub(crate) fn accepts(&self, text: &str) -> bool {
        self.min_length == 0 || text.chars().nth(self.min_length - 1).is_some()
    }

    fn split(&self, text: &str, splitter: &mut CodeTokenizer, parts: &mut Vec<Range<usize>>) {
        parts.clear();
        // NUL guards mark artificial boundaries of overlapping oversized chunks.
        if text.starts_with('\0') || text.ends_with('\0') {
            return;
        }
        let mut stream = splitter.token_stream(text);
        while let Some(part) = stream.next_offsets() {
            if (!self.split_on_case_change || !self.split_on_numerics)
                && let Some(previous) = parts.last_mut()
                && previous.end == part.start
            {
                let numeric = text[..previous.end].ends_with(CodeTokenizer::is_numeric)
                    || text[part.start..].starts_with(CodeTokenizer::is_numeric);
                if (numeric && !self.split_on_numerics) || (!numeric && !self.split_on_case_change)
                {
                    previous.end = part.end;
                    continue;
                }
            }
            parts.push(part);
        }
    }
}

impl TokenFilter for WordDelimiterGraphFilter {
    type Tokenizer<T: Tokenizer> = WordDelimiterTokenizer<T>;

    fn transform<T: Tokenizer>(self, tokenizer: T) -> Self::Tokenizer<T> {
        WordDelimiterTokenizer {
            tokenizer,
            filter: self,
            splitter: CodeTokenizer::default(),
            parts: Vec::new(),
            output: Output::default(),
        }
    }
}

#[derive(Clone)]
pub struct WordDelimiterTokenizer<T> {
    tokenizer: T,
    filter: WordDelimiterGraphFilter,
    splitter: CodeTokenizer,
    parts: Vec<Range<usize>>,
    output: Output,
}

impl<T: Tokenizer> Tokenizer for WordDelimiterTokenizer<T> {
    type TokenStream<'a> = WordDelimiterStream<'a, T::TokenStream<'a>>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        self.output.edges.clear();
        WordDelimiterStream {
            input: self.tokenizer.token_stream(text),
            filter: self.filter,
            splitter: &mut self.splitter,
            parts: &mut self.parts,
            output: &mut self.output,
            current: 0,
            extra_positions: 0,
        }
    }
}

pub struct WordDelimiterStream<'a, T> {
    input: T,
    filter: WordDelimiterGraphFilter,
    splitter: &'a mut CodeTokenizer,
    parts: &'a mut Vec<Range<usize>>,
    output: &'a mut Output,
    current: usize,
    extra_positions: usize,
}

// These ASCII forms are a single component for every combination of split options.
fn plain_word(text: &str) -> bool {
    let Some((first, rest)) = text.as_bytes().split_first() else {
        return false;
    };
    if first.is_ascii_digit() {
        return rest.iter().all(u8::is_ascii_digit);
    }
    first.is_ascii_alphabetic()
        && (rest.iter().all(u8::is_ascii_lowercase)
            || (first.is_ascii_uppercase() && rest.iter().all(u8::is_ascii_uppercase)))
}

#[derive(Clone, Default)]
struct Output {
    edges: Vec<Edge>,
    gmail: String,
    token: Token,
}

#[derive(Clone)]
struct Edge {
    offsets: Range<usize>,
    position: usize,
    position_length: usize,
    spelling: Spelling,
}

#[derive(Clone)]
enum Spelling {
    Source,
    GmailAddress,
    GmailMailbox(usize),
    Literal(&'static str),
}

impl Edge {
    fn text<'a>(&self, source: &'a str, gmail: &'a str) -> &'a str {
        match self.spelling {
            Spelling::Source => &source[self.offsets.clone()],
            Spelling::GmailAddress => gmail,
            Spelling::GmailMailbox(end) => &gmail[..end],
            Spelling::Literal(text) => text,
        }
    }
}

impl<T: TokenStream> TokenStream for WordDelimiterStream<'_, T> {
    fn advance(&mut self) -> bool {
        while self.current == self.output.edges.len() {
            if !self.input.advance() {
                return false;
            }
            let input = self.input.token_mut();
            let position = input.position + self.extra_positions;
            if plain_word(&input.text) {
                if input.text.len() < self.filter.min_length {
                    continue;
                }
                let token = &mut self.output.token;
                token.position = position;
                token.position_length = 1;
                token.offset_from = input.offset_from;
                token.offset_to = input.offset_to;
                std::mem::swap(&mut token.text, &mut input.text);
                return true;
            }
            self.filter.split(&input.text, self.splitter, self.parts);
            self.output.edges.clear();
            self.current = 0;
            let mut graph = Graph {
                input: &input.text,
                filter: self.filter,
                position,
                parts: self.parts,
                output: self.output,
            };
            graph.expand();
            // Filtering terms never closes a gap in the underlying component sequence.
            self.extra_positions += self.parts.len().saturating_sub(1);
        }
        let input = self.input.token();
        let edge = &self.output.edges[self.current];
        self.current += 1;
        let token = &mut self.output.token;
        token.offset_from = input.offset_from + edge.offsets.start;
        token.offset_to = input.offset_from + edge.offsets.end;
        token.position = edge.position;
        token.position_length = edge.position_length;
        token.text.clear();
        token
            .text
            .push_str(edge.text(&input.text, &self.output.gmail));
        true
    }

    fn token(&self) -> &Token {
        &self.output.token
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.output.token
    }
}

struct Graph<'a> {
    input: &'a str,
    filter: WordDelimiterGraphFilter,
    position: usize,
    parts: &'a [Range<usize>],
    output: &'a mut Output,
}

impl Graph<'_> {
    fn emit(&mut self, offsets: Range<usize>, span: Range<usize>, spelling: Spelling) {
        let edge = Edge {
            offsets,
            position: self.position + span.start,
            position_length: span.len(),
            spelling,
        };
        let text = edge.text(self.input, &self.output.gmail);
        if !self.filter.accepts(text) {
            return;
        }
        // Only aliases at this position can be duplicates. Keep repeated words elsewhere.
        if self
            .output
            .edges
            .iter()
            .rev()
            .take_while(|other| other.position == edge.position)
            .any(|other| other.text(self.input, &self.output.gmail) == text)
        {
            return;
        }
        self.output.edges.push(edge);
    }

    fn expand(&mut self) {
        let text = self.input;
        // Queries follow the first surviving edge at each position.
        if self.filter.preserve_original {
            self.emit(0..text.len(), 0..self.parts.len().max(1), Spelling::Source);
        }
        if self.parts.is_empty() {
            return;
        }
        let email = if self.filter.email_aliases {
            Email::parse(text)
        } else {
            None
        };
        let domain = email.map(|address| {
            let host = self
                .parts
                .partition_point(|part| part.end <= address.local.len());
            self.local_aliases(&address, host);
            (address, host)
        });
        let mut alpha_end = 0;
        let mut alphanumeric_end = 0;
        for (index, part) in self.parts.iter().enumerate() {
            if let Some((address, host)) = &domain
                && index == *host
            {
                self.host_aliases(address, index);
            }
            if self.filter.catenate_alphanumeric && index >= alphanumeric_end {
                alphanumeric_end = self.emit_run(index, false);
            }
            if self.filter.catenate_alpha && index >= alpha_end {
                alpha_end = self.emit_run(index, true);
            }
            self.emit(part.clone(), index..index + 1, Spelling::Source);
        }
    }

    fn emit_run(&mut self, start: usize, letters_only: bool) -> usize {
        let text = self.input;
        let mut end = start;
        while end < self.parts.len() {
            let part = &self.parts[end];
            if end > start && self.parts[end - 1].end != part.start {
                break;
            }
            if letters_only && !text[part.clone()].chars().all(char::is_alphabetic) {
                break;
            }
            end += 1;
        }
        if end > start + 1 {
            let offsets = self.parts[start].start..self.parts[end - 1].end;
            self.emit(offsets, start..end, Spelling::Source);
        }
        end
    }

    fn local_aliases(&mut self, email: &Email, host: usize) {
        let local = 0..email.local.len();
        let Some(mailbox_end) = email.write_gmail_address(&mut self.output.gmail) else {
            self.emit(local, 0..host, Spelling::Source);
            return;
        };
        // Without an original, query the complete alias before the local and host edges.
        if !self.filter.preserve_original {
            self.emit(
                0..self.input.len(),
                0..self.parts.len(),
                Spelling::GmailAddress,
            );
        }
        self.emit(local.clone(), 0..host, Spelling::Source);
        self.emit(local, 0..host, Spelling::GmailMailbox(mailbox_end));
        if self.filter.preserve_original {
            self.emit(
                0..self.input.len(),
                0..self.parts.len(),
                Spelling::GmailAddress,
            );
        }
    }

    fn host_aliases(&mut self, email: &Email, host: usize) {
        let span = host..self.parts.len();
        let at = email.local.len();
        let end = self.input.len();
        self.emit(at..end, span.clone(), Spelling::Source);
        self.emit(at + 1..end, span.clone(), Spelling::Source);
        if email.host.eq_ignore_ascii_case("googlemail.com") {
            self.emit(at..end, span.clone(), Spelling::Literal("@gmail.com"));
            self.emit(at + 1..end, span, Spelling::Literal("gmail.com"));
        }
    }
}

struct Email<'a> {
    local: &'a str,
    host: &'a str,
}

impl<'a> Email<'a> {
    fn parse(text: &'a str) -> Option<Self> {
        let (local, host) = text.split_once('@')?;
        if host.contains('@')
            || text.contains(char::is_whitespace)
            || text.contains('\0')
            || !local.contains(char::is_alphanumeric)
            || !host.contains(char::is_alphanumeric)
        {
            return None;
        }
        Some(Self { local, host })
    }

    fn canonical_host(&self) -> &'a str {
        if self.host.eq_ignore_ascii_case("googlemail.com") {
            "gmail.com"
        } else {
            self.host
        }
    }

    fn write_gmail_address(&self, address: &mut String) -> Option<usize> {
        let host = self.canonical_host();
        if !host.eq_ignore_ascii_case("gmail.com") {
            return None;
        }
        address.clear();
        address.reserve(self.local.len() + 1 + host.len());
        let tag = self.local.find('+').unwrap_or(self.local.len());
        for part in self.local[..tag].split('.') {
            address.push_str(part);
        }
        address.push_str(&self.local[tag..]);
        let mailbox_end = address.len();
        address.push('@');
        address.push_str(host);
        Some(mailbox_end)
    }
}

pub(crate) fn gmail_address(text: &str) -> Option<String> {
    let mut address = String::new();
    Email::parse(text)?.write_gmail_address(&mut address)?;
    Some(address)
}

#[cfg(test)]
mod tests;
