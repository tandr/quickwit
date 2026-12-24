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

use tantivy::tokenizer::{LowerCaser, RegexTokenizer, TextAnalyzer};

use super::*;

fn analyze(text: &str, email_aliases: bool) -> Vec<Token> {
    let mut analyzer = TextAnalyzer::builder(RegexTokenizer::new(r"\S+").unwrap())
        .filter(WordDelimiterGraphFilter {
            email_aliases,
            ..Default::default()
        })
        .filter(LowerCaser)
        .build();
    let mut tokens = Vec::new();
    analyzer
        .token_stream(text)
        .process(&mut |token| tokens.push(token.clone()));
    tokens
}

#[test]
fn test_word_delimiter_roman_numeral_is_alphabetic() {
    let mut splitter = CodeTokenizer::default();
    let mut parts = Vec::new();
    for (split_on_case_change, split_on_numerics, expected) in [
        (false, true, vec!["abcⅣ", "9", "ⅣAbc"]),
        (true, false, vec!["abc", "Ⅳ9", "Ⅳ", "Abc"]),
    ] {
        let filter = WordDelimiterGraphFilter {
            split_on_case_change,
            split_on_numerics,
            ..Default::default()
        };
        let text = "abcⅣ9 ⅣAbc";
        filter.split(text, &mut splitter, &mut parts);
        let words: Vec<_> = parts.drain(..).map(|range| &text[range]).collect();
        assert_eq!(words, expected);
    }
}

#[test]
fn test_word_delimiter_graph_edges() {
    let tokens = analyze("  MariaHesus42xmas HTTPŻaba2", false);
    let edges: Vec<_> = tokens
        .iter()
        .map(|token| {
            (
                token.text.as_str(),
                token.position,
                token.position_length,
                token.offset_from,
                token.offset_to,
            )
        })
        .collect();
    assert_eq!(
        edges,
        [
            ("mariahesus42xmas", 0, 4, 2, 18),
            ("mariahesus", 0, 2, 2, 12),
            ("maria", 0, 1, 2, 7),
            ("hesus", 1, 1, 7, 12),
            ("42", 2, 1, 12, 14),
            ("xmas", 3, 1, 14, 18),
            ("httpżaba2", 4, 3, 19, 29),
            ("httpżaba", 4, 2, 19, 28),
            ("http", 4, 1, 19, 23),
            ("żaba", 5, 1, 23, 28),
            ("2", 6, 1, 28, 29),
        ]
    );
}

#[test]
fn test_word_delimiter_repeats_and_separators() {
    let tokens = analyze("A-a !! A-B-123_٤٥ AaaBbb", false);
    let edges: Vec<_> = tokens
        .iter()
        .map(|token| (token.text.as_str(), token.position))
        .collect();
    assert_eq!(
        edges,
        [
            ("a-a", 0),
            ("a", 0),
            ("a", 1),
            ("!!", 2),
            ("a-b-123_٤٥", 3),
            ("a", 3),
            ("b", 4),
            ("123", 5),
            ("٤٥", 6),
            ("aaabbb", 7),
            ("aaa", 7),
            ("bbb", 8)
        ]
    );
}

#[test]
fn test_word_delimiter_chunk_guards() {
    let tokens = analyze("\0User42@Gmail.com end21\0 tail", true);
    let edges: Vec<_> = tokens
        .iter()
        .map(|token| (token.text.as_str(), token.position))
        .collect();
    assert_eq!(
        edges,
        [("\0user42@gmail.com", 0), ("end21\0", 1), ("tail", 2)]
    );
}

#[test]
fn test_word_delimiter_email_aliases() {
    let input = "  A.n.D+Group.Tag@Googlemail.com";
    let tokens = analyze(input, true);
    for (text, source, start, len) in [
        ("a.n.d+group.tag@googlemail.com", &input[2..], 0, 7),
        ("and+group.tag@gmail.com", &input[2..], 0, 7),
        ("and+group.tag", "A.n.D+Group.Tag", 0, 5),
        ("a.n.d+group.tag", "A.n.D+Group.Tag", 0, 5),
        ("@googlemail.com", "@Googlemail.com", 5, 2),
        ("googlemail.com", "Googlemail.com", 5, 2),
        ("@gmail.com", "@Googlemail.com", 5, 2),
        ("gmail.com", "Googlemail.com", 5, 2),
    ] {
        let mut matches = tokens.iter().filter(|token| token.text == text);
        let token = matches.next().unwrap_or_else(|| panic!("missing {text}"));
        assert_eq!(&input[token.offset_from..token.offset_to], source);
        assert_eq!((token.position, token.position_length), (start, len));
        assert!(matches.next().is_none());
    }
    for ordinary in ["a@@example.com", "@example.com", "a@", "...@example.com"] {
        assert_eq!(analyze(ordinary, true), analyze(ordinary, false));
    }
    assert!(
        !analyze("a.b@gmail.com", false)
            .iter()
            .any(|token| token.text == "ab")
    );
    assert!(
        !analyze("a.b@example.com", true)
            .iter()
            .any(|token| token.text == "ab")
    );
    let plain = analyze("Name@GMAIL.COM", true);
    assert_eq!(
        plain
            .iter()
            .filter(|token| token.text == "name@gmail.com")
            .count(),
        1
    );
    assert_eq!(plain.iter().filter(|token| token.text == "name").count(), 1);
}

#[test]
fn test_word_delimiter_plain_words_and_buffer_reuse() {
    for plain in ["a", "A", "abc", "Title", "HTTP", "0", "123"] {
        assert!(plain_word(plain));
    }
    for compound in [
        "",
        "UserName",
        "HTTPServer",
        "abcD",
        "B2",
        "2b",
        "abc.",
        "élan",
    ] {
        assert!(!plain_word(compound));
    }

    let mut analyzer = TextAnalyzer::builder(RegexTokenizer::new(r"\S+").unwrap())
        .filter(WordDelimiterGraphFilter {
            min_length: 3,
            preserve_original: false,
            email_aliases: true,
            ..Default::default()
        })
        .filter(LowerCaser)
        .build();
    // Drop one stream with pending aliases, then reuse both text buffers across values.
    assert!(analyzer.token_stream("a.b@gmail.com").advance());
    let mut tokens = Vec::new();
    analyzer
        .token_stream("FooBar 12 Title HTTP 123 éàà a.b+foo@googlemail.com")
        .process(&mut |token| tokens.push(token.clone()));
    let edges: Vec<_> = tokens
        .iter()
        .take(8)
        .map(|token| {
            (
                token.text.as_str(),
                token.position,
                token.offset_from,
                token.offset_to,
            )
        })
        .collect();
    assert_eq!(
        edges,
        [
            ("foobar", 0, 0, 6),
            ("foo", 0, 0, 3),
            ("bar", 1, 3, 6),
            ("title", 3, 10, 15),
            ("http", 4, 16, 20),
            ("123", 5, 21, 24),
            ("éàà", 6, 25, 31),
            ("ab+foo@gmail.com", 7, 32, 54)
        ]
    );
    let mut stream = analyzer.token_stream("abc x c.d@gmail.com xyz");
    assert_eq!(stream.next().unwrap().text, "abc");
    assert_eq!(stream.next().unwrap().text, "cd@gmail.com");
    let mut last = None;
    stream.process(&mut |token| last = Some((token.text.clone(), token.position)));
    assert_eq!(last, Some(("xyz".to_string(), 6)));
}
