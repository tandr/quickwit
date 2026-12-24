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

fn configured_filter(options: serde_json::Value) -> super::TokenizerConfig {
    serde_json::from_value(serde_json::json!({
        "type": "regex", "pattern": r"\S+", "filters": [options, "lower_caser"]
    }))
    .unwrap()
}

#[test]
fn test_word_delimiter_config() {
    use serde_json::json;

    let options = json!({
        "type": "word_delimiter_graph",
        "min_length": 3,
        "preserve_original": true,
        "split_on_case_change": true,
        "split_on_numerics": true,
        "catenate_alpha": true,
        "catenate_alphanumeric": false,
        "email_aliases": true
    });
    let config = configured_filter(options.clone());
    let serialized = serde_json::to_value(&config).unwrap();
    assert_eq!(serialized["filters"][0], options);
    assert_eq!(
        serde_json::from_value::<super::TokenizerConfig>(serialized).unwrap(),
        config
    );
    let tokens = super::analyze_text("ThIs Is T0TaL MeSs", &config).unwrap();
    let edges: Vec<_> = tokens
        .iter()
        .map(|token| (token.text.as_str(), token.position, token.position_length))
        .collect();
    assert_eq!(
        edges,
        [
            ("this", 0, 2),
            ("t0tal", 3, 4),
            ("tal", 5, 2),
            ("mess", 7, 2)
        ]
    );
    let tokens = super::analyze_text("Жя ёжик a@ex.org", &config).unwrap();
    assert_eq!(tokens[0].text, "ёжик");
    assert_eq!(tokens[0].position, 1);
    assert!(tokens.iter().any(|token| token.text == "@ex.org"));
    assert!(tokens.iter().all(|token| token.text.chars().count() >= 3));
    assert!(super::analyze_text("Я 12 !!", &config).unwrap().is_empty());

    for invalid in [
        json!({"type":"word_delimiter_graph","unknown":true}),
        json!({"type":"word_delimiter_graph","min_length":-1}),
        json!({"type":"word_delimiter_graph","split_on_numerics":"false"}),
        json!({"type":"word_delimiter_graph_email"}),
    ] {
        assert!(serde_json::from_value::<super::TokenFilterType>(invalid).is_err());
    }
    for (name, email_aliases) in [
        ("word_delimiter_graph", false),
        ("word_delimiter_graph_email", true),
    ] {
        let legacy = configured_filter(json!(name));
        let mut options = json!({"type":"word_delimiter_graph"});
        if email_aliases {
            options["email_aliases"] = json!(true);
        }
        let configured = configured_filter(options);
        assert_eq!(legacy.word_delimiter(), configured.word_delimiter());
        assert_eq!(serde_json::to_value(&legacy).unwrap()["filters"][0], name);
        let text = "X MeSs-2 a.b@gmail.com";
        assert_eq!(
            super::analyze_text(text, &legacy).unwrap(),
            super::analyze_text(text, &configured).unwrap()
        );
    }
}

#[test]
fn test_word_delimiter_toggles() {
    use serde_json::json;

    let terms = |mut options: serde_json::Value| {
        options["type"] = json!("word_delimiter_graph");
        options["preserve_original"] = json!(false);
        super::analyze_text("FooBar42Baz-Qux", &configured_filter(options))
            .unwrap()
            .into_iter()
            .map(|token| token.text)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        terms(json!({})),
        ["foobar", "foo", "bar", "42", "baz", "qux"]
    );
    assert_eq!(
        terms(json!({"split_on_case_change":false})),
        ["foobar", "42", "baz", "qux"]
    );
    assert_eq!(
        terms(json!({"split_on_numerics":false})),
        ["foo", "bar42baz", "qux"]
    );
    assert_eq!(
        terms(json!({"split_on_numerics":false,"split_on_case_change":false})),
        ["foobar42baz", "qux"]
    );
    assert_eq!(
        terms(json!({"catenate_alpha":false})),
        ["foo", "bar", "42", "baz", "qux"]
    );
    assert_eq!(
        terms(json!({"catenate_alphanumeric":true})),
        ["foobar42baz", "foobar", "foo", "bar", "42", "baz", "qux"]
    );
}

#[test]
fn test_word_delimiter_filtered_queries() {
    use quickwit_query::query_ast::query_ast_from_user_text;
    use tantivy::collector::Count;
    use tantivy::{Index, TantivyDocument};

    let mapper: crate::DocMapper = serde_json::from_str(
        r#"{
        "tokenizers": [{
            "name": "parts", "type": "regex", "pattern": "\\S+",
            "filters": [{"type":"word_delimiter_graph","min_length":3,"preserve_original":false,
                         "catenate_alpha":false,"email_aliases":true}, "lower_caser"]
        }, {
            "name": "whole", "type": "regex", "pattern": "\\S+",
            "filters": [{"type":"word_delimiter_graph","min_length":3}, "lower_caser"]
        }],
        "field_mappings": [
            {"name":"custom","type":"text","tokenizer":"parts","record":"position"},
            {"name":"meta","type":"json","tokenizer":"parts","record":"position"},
            {"name":"identifier","type":"text","tokenizer":"whole","record":"position"}
        ]
    }"#,
    )
    .unwrap();
    let schema = mapper.schema();
    let mut index = Index::create_in_ram(schema.clone());
    index.set_tokenizers(mapper.tokenizer_manager().tantivy_manager().clone());
    let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
    for value in [
        "one is two ApplePie",
        "one two apple",
        "one is other",
        "A.b@googlemail.com",
    ] {
        let doc = serde_json::json!({"custom":value,"meta":{"child":value}});
        writer
            .add_document(TantivyDocument::parse_json(&schema, &doc.to_string()).unwrap())
            .unwrap();
    }
    writer
        .add_document(
            TantivyDocument::parse_json(&schema, r#"{"identifier":"myxerox53"}"#).unwrap(),
        )
        .unwrap();
    writer.commit().unwrap();
    let searcher = index.reader().unwrap().searcher();
    for (input, count) in [
        ("identifier:*xerox", 1),
        ("identifier:*xerox53", 1),
        ("identifier:xerox*", 0),
        ("identifier:53", 0),
    ] {
        let ast = query_ast_from_user_text(input, None)
            .parse_user_query(mapper.default_search_fields())
            .unwrap();
        let (query, _) = mapper.query(schema.clone(), ast, true).unwrap();
        assert_eq!(searcher.search(&*query, &Count).unwrap(), count, "{input}");
    }
    for field in ["custom", "meta.child"] {
        use quickwit_query::query_ast::{FullTextMode, FullTextParams, FullTextQuery};
        let prefix = FullTextQuery {
            field: field.to_string(),
            text: "ap".to_string(),
            params: FullTextParams {
                mode: FullTextMode::BoolPrefix {
                    operator: quickwit_query::BooleanOperand::And,
                    max_expansions: 50,
                },
                tokenizer: None,
                zero_terms_query: quickwit_query::MatchAllOrNone::MatchNone,
            },
            lenient: false,
        };
        let (query, _) = mapper.query(schema.clone(), prefix.into(), true).unwrap();
        assert_eq!(searcher.search(&*query, &Count).unwrap(), 2);
        for (text, count) in [
            ("is", 0),
            ("ApplePie", 1),
            ("apple", 2),
            ("pie", 1),
            ("ab@gmail.com", 1),
            (r#""one is two""#, 1),
            (r#""one two""#, 1),
            (r#""one is tw"*"#, 1),
            (r#""one tw"*"#, 1),
            (r#""ap"*"#, 2),
            (r#""one z"*"#, 0),
        ] {
            let input = format!("{field}:{text}");
            let ast = query_ast_from_user_text(&input, None)
                .parse_user_query(mapper.default_search_fields())
                .unwrap();
            let (query, _) = mapper.query(schema.clone(), ast, true).unwrap();
            assert_eq!(
                searcher.search(&*query, &Count).unwrap(),
                count,
                "{input}: {query:?}"
            );
        }
    }
}

#[test]
fn test_escaped_wildcard_query_with_word_delimiter() {
    use quickwit_query::query_ast::query_ast_from_user_text;
    use tantivy::collector::DocSetCollector;
    use tantivy::{Index, doc};

    let mapper: crate::DocMapper = serde_json::from_str(
        r#"{
        "tokenizers": [{
            "name": "words",
            "type": "regex",
            "pattern": "\\S+",
            "filters": [
                {"type": "word_delimiter_graph", "min_length": 3,
                 "preserve_original": true, "email_aliases": true},
                "lower_caser"
            ]
        }],
        "field_mappings": [
            {"name": "body", "type": "array<text>", "tokenizer": "words", "record": "position"}
        ]
    }"#,
    )
    .unwrap();
    let schema = mapper.schema();
    let field = schema.get_field("body").unwrap();
    let mut index = Index::create_in_ram(schema.clone());
    index.set_tokenizers(mapper.tokenizer_manager().tantivy_manager().clone());
    let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
    for text in [
        "foo*bar foo?baz",
        "fooxbar fooybaz",
        "foo bar foo baz",
        "foo-bar foo-baz",
        r"plainword plain\slash",
        r"foo\*bar foo\?baz",
    ] {
        writer.add_document(doc!(field => text)).unwrap();
    }
    writer.commit().unwrap();

    let searcher = index.reader().unwrap().searcher();
    for (text, expected) in [
        (r"body:foo\*bar", &[0][..]),
        (r"body:foo\?baz", &[0]),
        (r#"body:"foo\*bar""#, &[0]),
        (r#"body:"foo\?baz""#, &[0]),
        (r"body:foo\*ba?", &[0]),
        (r"body:foo\?ba*", &[0]),
        ("body:foo?bar", &[0, 1, 3]),
        ("body:foo?baz", &[0, 1, 3]),
        ("body:fooxbar", &[1]),
        ("body:plainword", &[4]),
        (r"body:plain\\slash", &[4]),
    ] {
        let ast = query_ast_from_user_text(text, None)
            .parse_user_query(mapper.default_search_fields())
            .unwrap();
        let (query, _) = mapper.query(schema.clone(), ast, true).unwrap();
        let matches = searcher.search(&*query, &DocSetCollector).unwrap();
        let mut ids: Vec<_> = matches.into_iter().map(|addr| addr.doc_id).collect();
        ids.sort_unstable();
        assert_eq!(ids, expected, "{text}: {query:?}");
    }
}
