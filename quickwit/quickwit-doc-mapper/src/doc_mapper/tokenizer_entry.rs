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

use anyhow::Context;
use quickwit_common::true_fn;
use quickwit_query::tokenizers::WordDelimiterGraphFilter;
use quickwit_query::{CodeTokenizer, DEFAULT_REMOVE_TOKEN_LENGTH};
use serde::{Deserialize, Serialize};
use tantivy::tokenizer::{
    AsciiFoldingFilter, LowerCaser, NgramTokenizer, RegexTokenizer, RemoveLongFilter,
    SimpleTokenizer, TextAnalyzer, Token,
};

use super::unicode_whitespace_tokenizer::UnicodeWhitespaceTokenizer;

/// A `TokenizerEntry` defines a custom tokenizer with its name and configuration.
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq, Hash, utoipa::ToSchema)]
pub struct TokenizerEntry {
    /// Tokenizer name.
    pub name: String,
    /// Tokenizer configuration.
    #[serde(flatten)]
    pub(crate) config: TokenizerConfig,
}

/// Tokenizer configuration.
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq, Hash, utoipa::ToSchema)]
pub struct TokenizerConfig {
    #[serde(flatten)]
    pub(crate) tokenizer_type: TokenizerType,
    #[serde(default)]
    pub(crate) filters: Vec<TokenFilterType>,
}

impl TokenizerConfig {
    /// Build a `TextAnalyzer` from a `TokenizerConfig`.
    pub fn text_analyzer(&self) -> anyhow::Result<TextAnalyzer> {
        self.build_analyzer(self.word_delimiter())
    }

    pub(crate) fn prefix_analyzer(&self) -> anyhow::Result<Option<TextAnalyzer>> {
        let Some(mut graph) = self.word_delimiter().filter(|graph| graph.min_length > 1) else {
            return Ok(None);
        };
        graph.min_length = 0;
        self.build_analyzer(Some(graph)).map(Some)
    }

    fn build_analyzer(
        &self,
        graph: Option<WordDelimiterGraphFilter>,
    ) -> anyhow::Result<TextAnalyzer> {
        let mut text_analyzer_builder = match &self.tokenizer_type {
            TokenizerType::Simple => TextAnalyzer::builder(SimpleTokenizer::default()).dynamic(),
            TokenizerType::SourceCode => TextAnalyzer::builder(CodeTokenizer::default()).dynamic(),
            TokenizerType::Ngram(options) => {
                let tokenizer =
                    NgramTokenizer::new(options.min_gram, options.max_gram, options.prefix_only)
                        .with_context(|| "invalid ngram tokenizer".to_string())?;
                TextAnalyzer::builder(tokenizer).dynamic()
            }
            TokenizerType::Regex(options)
                if options.pattern == r"\S+" && self.word_delimiter().is_some() =>
            {
                TextAnalyzer::builder(UnicodeWhitespaceTokenizer::default()).dynamic()
            }
            TokenizerType::Regex(options) => {
                let tokenizer = RegexTokenizer::new(&options.pattern)
                    .with_context(|| "invalid regex tokenizer".to_string())?;
                TextAnalyzer::builder(tokenizer).dynamic()
            }
        };
        for (index, filter) in self.filters.iter().enumerate() {
            text_analyzer_builder = match filter {
                TokenFilterType::RemoveLong => text_analyzer_builder
                    .filter_dynamic(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH)),
                TokenFilterType::LowerCaser => text_analyzer_builder.filter_dynamic(LowerCaser),
                TokenFilterType::AsciiFolding => {
                    text_analyzer_builder.filter_dynamic(AsciiFoldingFilter)
                }
                TokenFilterType::WordDelimiterGraph
                | TokenFilterType::WordDelimiterGraphEmail
                | TokenFilterType::Configured(_) => {
                    anyhow::ensure!(
                        self.filters[..index]
                            .iter()
                            .all(|filter| *filter == TokenFilterType::RemoveLong)
                            && matches!(self.tokenizer_type, TokenizerType::Regex(_)),
                        "word_delimiter_graph requires a regex tokenizer and must precede text transformations"
                    );
                    // Dropping only the original would make a component the query literal.
                    anyhow::ensure!(
                        !self.filters[index + 1..].contains(&TokenFilterType::RemoveLong),
                        "remove_long must precede word_delimiter_graph"
                    );
                    text_analyzer_builder
                        .filter_dynamic(graph.context("missing word delimiter options")?)
                }
            };
        }
        Ok(text_analyzer_builder.build())
    }

    pub(crate) fn word_delimiter(&self) -> Option<WordDelimiterGraphFilter> {
        match self
            .filters
            .iter()
            .find(|filter| **filter != TokenFilterType::RemoveLong)?
        {
            TokenFilterType::WordDelimiterGraph => Some(WordDelimiterGraphFilter::default()),
            TokenFilterType::WordDelimiterGraphEmail => Some(WordDelimiterGraphFilter {
                email_aliases: true,
                ..Default::default()
            }),
            TokenFilterType::Configured(ConfiguredTokenFilter::WordDelimiterGraph {
                min_length,
                preserve_original,
                split_on_case_change,
                split_on_numerics,
                catenate_alpha,
                catenate_alphanumeric,
                email_aliases,
            }) => Some(WordDelimiterGraphFilter {
                min_length: *min_length,
                preserve_original: *preserve_original,
                split_on_case_change: *split_on_case_change,
                split_on_numerics: *split_on_numerics,
                catenate_alpha: *catenate_alpha,
                catenate_alphanumeric: *catenate_alphanumeric,
                email_aliases: *email_aliases,
            }),
            _ => None,
        }
    }
}

/// Helper function to analyze a text with a given `TokenizerConfig`.
pub fn analyze_text(text: &str, tokenizer: &TokenizerConfig) -> anyhow::Result<Vec<Token>> {
    let mut text_analyzer = tokenizer.text_analyzer()?;
    let mut token_stream = text_analyzer.token_stream(text);
    let mut tokens = Vec::new();
    token_stream.process(&mut |token| {
        tokens.push(token.clone());
    });
    Ok(tokens)
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TokenFilterType {
    RemoveLong,
    LowerCaser,
    AsciiFolding,
    WordDelimiterGraph,
    WordDelimiterGraphEmail,
    #[serde(untagged)]
    Configured(ConfiguredTokenFilter),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ConfiguredTokenFilter {
    WordDelimiterGraph {
        #[serde(default)]
        min_length: usize,
        #[serde(default = "true_fn")]
        preserve_original: bool,
        #[serde(default = "true_fn")]
        split_on_case_change: bool,
        #[serde(default = "true_fn")]
        split_on_numerics: bool,
        #[serde(default = "true_fn")]
        catenate_alpha: bool,
        #[serde(default)]
        catenate_alphanumeric: bool,
        #[serde(default)]
        email_aliases: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TokenizerType {
    Ngram(NgramTokenizerOption),
    Regex(RegexTokenizerOption),
    Simple,
    SourceCode,
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq, Hash, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct NgramTokenizerOption {
    pub min_gram: usize,
    pub max_gram: usize,
    #[serde(default)]
    pub prefix_only: bool,
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq, Hash, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct RegexTokenizerOption {
    pub pattern: String,
}

#[cfg(test)]
mod word_delimiter_tests;

#[cfg(test)]
mod tests {
    use super::{NgramTokenizerOption, TokenizerType};
    use crate::TokenizerEntry;
    use crate::doc_mapper::RegexTokenizerOption;

    #[test]
    fn test_word_delimiter_unicode_whitespace_regex_parity() {
        use quickwit_query::tokenizers::WordDelimiterGraphFilter;
        use tantivy::tokenizer::{LowerCaser, RegexTokenizer, TextAnalyzer, Token};

        let config: super::TokenizerConfig = serde_json::from_str(
            r#"{"type":"regex","pattern":"\\S+","filters":["word_delimiter_graph_email","lower_caser"]}"#,
        )
        .unwrap();
        let mut fast = config.text_analyzer().unwrap();
        let mut reference = TextAnalyzer::builder(RegexTokenizer::new(r"\S+").unwrap())
            .filter(WordDelimiterGraphFilter {
                email_aliases: true,
                ..Default::default()
            })
            .filter(LowerCaser)
            .build();
        let whitespace = "\t\n\r\x0b\x0c \u{85}\u{a0}\u{1680}\u{2000}\u{2001}\u{2002}\u{2003}\u{2004}\u{2005}\u{2006}\u{2007}\u{2008}\u{2009}\u{200a}\u{2028}\u{2029}\u{202f}\u{205f}\u{3000}";
        let separated: String = whitespace.chars().flat_map(|ch| [ch, 'é']).collect();
        let collect = |analyzer: &mut TextAnalyzer, input: &str| -> Vec<Token> {
            let mut tokens = Vec::new();
            analyzer
                .token_stream(input)
                .process(&mut |token| tokens.push(token.clone()));
            tokens
        };
        for input in [
            "",
            whitespace,
            &separated,
            "  repeat\x0brepeat \u{a0}repeat  ",
            "\0guarded-first some\0value x--\0",
            "x\u{180e}y\u{200b}z\u{feff}w HTTPŻaba2 A.n.D+Group.Tag@Googlemail.com",
        ] {
            assert_eq!(
                collect(&mut fast, input),
                collect(&mut reference, input),
                "{input:?}"
            );
        }
    }

    #[test]
    fn test_word_delimiter_queries() {
        use quickwit_query::query_ast::query_ast_from_user_text;
        use tantivy::collector::Count;
        use tantivy::{Index, doc};

        let mapper: crate::DocMapper = serde_json::from_str(r#"{
            "tokenizers": [{
                "name": "parts",
                "type": "regex",
                "pattern": "\\S+",
                "filters": ["word_delimiter_graph_email", "lower_caser"]
            }],
            "field_mappings": [
                {"name": "custom", "type": "array<text>", "tokenizer": "parts", "record": "position"},
                {"name": "metadata", "type": "json", "tokenizer": "parts", "record": "position"}
            ]
        }"#).unwrap();
        let schema = mapper.schema();
        let field = schema.get_field("custom").unwrap();
        let mut index = Index::create_in_ram(schema.clone());
        index.set_tokenizers(mapper.tokenizer_manager().tantivy_manager().clone());
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
        writer
            .add_document(doc!(
                field => "MariaHesus42xmas first second",
                field => "third A.n.D+Group.Tag@Googlemail.com"
            ))
            .unwrap();
        writer
            .add_document(doc!(field => "MariaHesus 42 other"))
            .unwrap();
        let json_doc = tantivy::TantivyDocument::parse_json(
            &schema,
            r#"{"metadata":{"arbitrary":"FirstName42 A.n.D+Group.Tag@Googlemail.com"}}"#,
        )
        .unwrap();
        writer.add_document(json_doc).unwrap();
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        for (text, expected) in [
            ("custom:maria", 2),
            ("custom:mariahesus", 2),
            ("custom:mariahesusxmas", 0),
            ("custom:42", 2),
            ("custom:mariahesus42xmas", 1),
            (r#"custom:"MariaHesus42xmas first""#, 1),
            (r#"custom:"MariaHesus 42""#, 2),
            (r#"custom:"MariaHesus hesus""#, 0),
            (r#"custom:"maria hesus 42 xmas first""#, 1),
            (r#"custom:"second third""#, 0),
            ("custom:@gmail.com", 1),
            ("custom:gmail.com", 1),
            ("custom:@googlemail.com", 1),
            (r#"custom:"A.n.D+Group.Tag@Googlemail.com""#, 1),
            (r#"custom:"An.D+Group.Tag@Googlemail.com""#, 0),
            ("custom:An.D+Group.Tag@Gmail.com", 1),
            ("custom:and+grouptag@gmail.com", 0),
            (r#"custom:"a.n.d+group.tag@goog"*"#, 1),
            (r#"custom:"mariahesus42x"*"#, 1),
            (r#"custom:"first sec"*"#, 1),
            ("custom:*GOOGLEMAIL.COM", 1),
            ("metadata.arbitrary:firstname", 1),
            (r#"metadata.arbitrary:"first name 42""#, 1),
            (r#"metadata.arbitrary:"A.n.D+Group.Tag@Google"*"#, 1),
            ("metadata.arbitrary:An.D+Group.Tag@gmail.com", 1),
        ] {
            let ast = query_ast_from_user_text(text, None)
                .parse_user_query(mapper.default_search_fields())
                .unwrap();
            let (query, _) = mapper.query(schema.clone(), ast, true).unwrap();
            assert_eq!(
                searcher.search(&*query, &Count).unwrap(),
                expected,
                "{text}: {query:?}"
            );
        }
    }

    #[test]
    fn test_word_delimiter_whole_value() {
        let mut config: super::TokenizerConfig = serde_json::from_str(
            r#"{
            "type": "regex", "pattern": "(?s).+",
            "filters": ["word_delimiter_graph", "lower_caser"]
        }"#,
        )
        .unwrap();
        let tokens = super::analyze_text("First Name", &config).unwrap();
        assert_eq!(tokens[0].text, "first name");
        assert_eq!(tokens[0].position_length, 2);
        assert_eq!(tokens[1].text, "first");
        assert_eq!(tokens[2].text, "name");
        config.filters.push(super::TokenFilterType::RemoveLong);
        assert!(config.text_analyzer().is_err());
        config.filters.rotate_right(1);
        assert!(config.text_analyzer().is_ok());
        config.filters.reverse();
        assert!(config.text_analyzer().is_err());
    }

    #[test]
    fn test_deserialize_tokenizer_entry() {
        let result: Result<TokenizerEntry, serde_json::Error> =
            serde_json::from_str::<TokenizerEntry>(
                r#"
            {
                "name": "my_tokenizer",
                "type": "ngram",
                "min_gram": 1,
                "max_gram": 3,
                "filters": [
                    "remove_long",
                    "lower_caser",
                    "ascii_folding"
                ]
            }
            "#,
            );
        assert!(result.is_ok());
        let tokenizer_config_entry = result.unwrap();
        assert_eq!(tokenizer_config_entry.config.filters.len(), 3);
        match tokenizer_config_entry.config.tokenizer_type {
            TokenizerType::Ngram(options) => {
                assert_eq!(
                    options,
                    NgramTokenizerOption {
                        min_gram: 1,
                        max_gram: 3,
                        prefix_only: false,
                    }
                )
            }
            _ => panic!("Unexpected tokenizer type"),
        }
    }

    #[test]
    fn test_deserialize_tokenizer_entry_failed_with_wrong_key() {
        let result: Result<TokenizerEntry, serde_json::Error> =
            serde_json::from_str::<TokenizerEntry>(
                r#"
            {
                "name": "my_tokenizer",
                "type": "ngram",
                "min_gram": 1,
                "max_gram": 3,
                "filters": [
                    "remove_long",
                    "lower_caser",
                    "ascii_folding"
                ],
                "abc": 123
            }
            "#,
            );
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("unknown field `abc`")
        );
    }

    #[test]
    fn test_tokenizer_entry_regex() {
        let result: Result<TokenizerEntry, serde_json::Error> =
            serde_json::from_str::<TokenizerEntry>(
                r#"
            {
                "name": "my_tokenizer",
                "type": "regex",
                "pattern": "(my_pattern)"
            }
            "#,
            );
        assert!(result.is_ok());
        let tokenizer_config_entry = result.unwrap();
        assert_eq!(tokenizer_config_entry.config.filters.len(), 0);
        match tokenizer_config_entry.config.tokenizer_type {
            TokenizerType::Regex(options) => {
                assert_eq!(
                    options,
                    RegexTokenizerOption {
                        pattern: "(my_pattern)".to_string(),
                    }
                )
            }
            _ => panic!("Unexpected tokenizer type"),
        }
    }
}
