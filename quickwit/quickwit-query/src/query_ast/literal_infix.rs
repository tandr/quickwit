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

use tantivy_fst::Automaton;

/// A small byte DFA for a wildcard on UTF-8 terms, including a JSON string path if present.
/// State zero rejects the term. Each remaining state records how much of the prefix and
/// literal has matched, so the SST stream only needs one byte per shared key byte.
pub struct LiteralInfix {
    transitions: Vec<[u8; 256]>,
    matched: u8,
}

impl LiteralInfix {
    pub fn new(path: &[u8], literal: &str) -> Option<Self> {
        // Bound construction and keep the table within 32 KiB.
        if literal.is_empty() || literal.contains('\n') || path.len() + literal.len() > 126 {
            return None;
        }
        let matched = (1 + path.len() + literal.len()) as u8;
        let mut transitions = vec![[0u8; 256]; matched as usize + 1];
        for (i, &byte) in path.iter().enumerate() {
            transitions[i + 1][byte as usize] = (i + 2) as u8;
        }
        let start = path.len() + 1;
        let mut row = [start as u8; 256];
        row[b'\n' as usize] = 0;
        for (i, byte) in literal.bytes().enumerate() {
            // Inherit failure transitions from the longest matching proper suffix.
            let fallback = row[byte as usize];
            row[byte as usize] = (start + i + 1) as u8;
            transitions[start + i] = row;
            row = transitions[fallback as usize];
        }
        // The FST regex is anchored and its trailing .* cannot consume LF.
        transitions[matched as usize] = [matched; 256];
        transitions[matched as usize][b'\n' as usize] = 0;
        Some(Self {
            transitions,
            matched,
        })
    }
}

impl Automaton for LiteralInfix {
    type State = u8;

    fn start(&self) -> u8 {
        1
    }

    fn is_match(&self, state: &u8) -> bool {
        *state == self.matched
    }

    fn can_match(&self, state: &u8) -> bool {
        *state != 0
    }

    #[inline]
    fn accept(&self, state: &u8, byte: u8) -> u8 {
        self.transitions[*state as usize][byte as usize]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_ast::JsonPathPrefix;

    fn matches(automaton: &impl Automaton, key: &[u8]) -> bool {
        let state = key.iter().fold(automaton.start(), |state, &byte| {
            automaton.accept(&state, byte)
        });
        automaton.is_match(&state)
    }

    #[test]
    fn test_literal_infix_matches_regex() {
        for path in [&b""[..], b"name\0s", b"nested\nfield\0s"] {
            for literal in ["a", "aab", "ababac", "ab.é", "K水", "\r"] {
                let compact = LiteralInfix::new(path, literal).unwrap();
                let regex = format!(".*{}.*", regex::escape(literal));
                let reference = JsonPathPrefix {
                    prefix: path.to_vec(),
                    automaton: tantivy_fst::Regex::new(&regex).unwrap().into(),
                };
                for text in [
                    "",
                    "aaaab",
                    "abababac",
                    "xxab.é..",
                    "K水水",
                    "a\raab",
                    "\naab",
                    "aab\n",
                ] {
                    for key_path in [path, b"name\0i", b"other\0s"] {
                        let key = [key_path, text.as_bytes()].concat();
                        assert_eq!(
                            matches(&compact, &key),
                            matches(&reference, &key),
                            "{literal:?} {key:?}"
                        );
                    }
                }
            }
        }
        assert!(LiteralInfix::new(b"", "").is_none());
        assert!(LiteralInfix::new(b"", "a\nb").is_none());
        assert!(LiteralInfix::new(b"path", &"a".repeat(122)).is_some());
        assert!(LiteralInfix::new(b"path", &"a".repeat(123)).is_none());
    }
}
