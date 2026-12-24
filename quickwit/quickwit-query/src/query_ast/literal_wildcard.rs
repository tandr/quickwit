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

use memchr::memmem::Finder;

/// A normalized literal protected by a leading wildcard.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LiteralWildcard {
    Infix(String),
    Suffix(String),
}

impl LiteralWildcard {
    /// Match an entire dictionary key, stripping the encoded path from JSON string terms.
    pub fn matcher(&self, path: Vec<u8>) -> impl Fn(&[u8]) -> bool + Send + 'static {
        enum Match {
            Infix(Finder<'static>),
            Suffix(Vec<u8>),
        }

        let pattern = match self {
            Self::Infix(literal) => Match::Infix(Finder::new(literal.as_bytes()).into_owned()),
            Self::Suffix(literal) => Match::Suffix(literal.as_bytes().to_vec()),
        };
        move |key| {
            let Some(text) = key.strip_prefix(path.as_slice()) else {
                return false;
            };
            let matches = match &pattern {
                Match::Infix(finder) => finder.find(text).is_some(),
                Match::Suffix(suffix) => text.ends_with(suffix),
            };
            // The FST regex is anchored and its wildcards cannot consume LF.
            matches && !text.contains(&b'\n')
        }
    }
}

#[cfg(test)]
mod tests {
    use tantivy_fst::{Automaton, Regex};

    use super::*;
    use crate::query_ast::JsonPathPrefix;

    #[test]
    fn test_literal_wildcard_matches_regex() {
        for literal in ["abc", "ababac", "ab.é", "K水", "\r"] {
            for suffix in [false, true] {
                let pattern = if suffix {
                    LiteralWildcard::Suffix(literal.to_owned())
                } else {
                    LiteralWildcard::Infix(literal.to_owned())
                };
                let trailing = if suffix { "" } else { ".*" };
                let regex = format!(".*{}{trailing}", regex::escape(literal));
                for path in [&b""[..], b"field\nscope\0s"] {
                    let matcher = pattern.matcher(path.to_vec());
                    let automaton = JsonPathPrefix {
                        prefix: path.to_vec(),
                        automaton: Regex::new(&regex).unwrap().into(),
                    };
                    for input in [
                        literal.to_owned(),
                        format!("x{literal}x"),
                        format!("{literal}\n"),
                        format!("\n{literal}"),
                        "unrelated".to_owned(),
                    ] {
                        for key_path in [path, b"other\0s"] {
                            let key = [key_path, input.as_bytes()].concat();
                            let state = key.iter().fold(automaton.start(), |state, &byte| {
                                automaton.accept(&state, byte)
                            });
                            assert_eq!(matcher(&key), automaton.is_match(&state));
                        }
                    }
                }
            }
        }
    }
}
