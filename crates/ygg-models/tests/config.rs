//! Config parsing, the builders and the confidential filter check.

use ygg_core::Error;
use ygg_models::config::{
    DeciderConfig, Effort, EmbedderConfig, Fallbacks, JsonMode, WriterConfig, build_decider,
    build_embedder, build_writer, check_confidential,
};

fn yaml<T: serde::de::DeserializeOwned>(s: &str) -> Result<T, serde_yaml_ng::Error> {
    serde_yaml_ng::from_str(s)
}

fn no_env(_: &str) -> Option<String> {
    None
}

const OPENAI: &str = "kind: openai-compatible\nbase_url: http://localhost:8000/v1\nmodel: m\n";
const ANTHROPIC: &str = "kind: anthropic\nmodel: claude-opus-5-5\n";
const HTTP: &str = "kind: http-decide\nurl: http://decider.internal:9000/decide\n";
const EMBED: &str =
    "kind: openai-compatible\nbase_url: http://localhost:8001/v1\nmodel: e\ndim: 8\n";

#[test]
fn every_kind_parses() {
    assert_eq!(
        yaml::<DeciderConfig>("kind: baseline").unwrap(),
        DeciderConfig::Baseline {}
    );
    assert_eq!(
        yaml::<WriterConfig>("kind: baseline").unwrap(),
        WriterConfig::Baseline {}
    );
    assert_eq!(
        yaml::<EmbedderConfig>("kind: baseline").unwrap(),
        EmbedderConfig::Baseline {}
    );

    let DeciderConfig::OpenaiCompatible(c) = yaml::<DeciderConfig>(OPENAI).unwrap() else {
        panic!("openai-compatible")
    };
    assert_eq!(c.json_mode, JsonMode::JsonSchema);
    assert_eq!(c.api_key_env, None);
    assert!(!c.self_hosted);
    let c = yaml::<WriterConfig>(&format!("{OPENAI}json_mode: json_object")).unwrap();
    assert!(matches!(c, WriterConfig::OpenaiCompatible(c) if c.json_mode == JsonMode::JsonObject));

    let DeciderConfig::Anthropic(a) = yaml::<DeciderConfig>(ANTHROPIC).unwrap() else {
        panic!("anthropic")
    };
    assert_eq!(a.model, "claude-opus-5-5");
    assert_eq!(a.base_url, "https://api.anthropic.com/v1");
    assert_eq!(a.api_key_env, "ANTHROPIC_API_KEY");
    assert_eq!(a.max_tokens, 16000);
    assert_eq!(a.timeout_secs, 600);
    assert_eq!(a.effort, None);
    assert_eq!(a.fallbacks(), Fallbacks::Default);
    let w =
        yaml::<WriterConfig>("kind: anthropic\nmodel: claude-haiku-5-5\neffort: xhigh").unwrap();
    let WriterConfig::Anthropic(w) = w else {
        panic!()
    };
    assert_eq!(w.effort, Some(Effort::Xhigh));
    assert_eq!(w.fallbacks(), Fallbacks::Off);
    let w = yaml::<WriterConfig>(&format!("{ANTHROPIC}fallbacks: off")).unwrap();
    let WriterConfig::Anthropic(w) = w else {
        panic!()
    };
    assert_eq!(w.fallbacks(), Fallbacks::Off);

    let DeciderConfig::HttpDecide(h) = yaml::<DeciderConfig>(HTTP).unwrap() else {
        panic!("http-decide")
    };
    assert_eq!(h.timeout_secs, 120);

    let EmbedderConfig::OpenaiCompatible(e) = yaml::<EmbedderConfig>(EMBED).unwrap() else {
        panic!("embedder")
    };
    assert_eq!((e.dim, e.batch_size), (8, 64));

    // Kinds that a slot does not have are refused.
    assert!(yaml::<WriterConfig>(HTTP).is_err());
    assert!(yaml::<EmbedderConfig>(ANTHROPIC).is_err());
    assert!(yaml::<DeciderConfig>("kind: something-else").is_err());
}

#[test]
fn unknown_fields_are_refused_for_every_kind() {
    let cases: Vec<(&str, String)> = vec![
        ("decider baseline", "kind: baseline\n".into()),
        ("decider openai-compatible", OPENAI.into()),
        ("decider anthropic", ANTHROPIC.into()),
        ("decider http-decide", HTTP.into()),
    ];
    for (name, base) in &cases {
        assert!(yaml::<DeciderConfig>(base).is_ok(), "{name} parses");
        let bad = format!("{base}api_kee_env: X\n");
        assert!(
            yaml::<DeciderConfig>(&bad).is_err(),
            "{name} refuses an unknown field"
        );
    }
    for (name, base) in [
        ("writer baseline", "kind: baseline\n"),
        ("writer openai-compatible", OPENAI),
        ("writer anthropic", ANTHROPIC),
    ] {
        assert!(yaml::<WriterConfig>(base).is_ok(), "{name} parses");
        let bad = format!("{base}temperature: 0.2\n");
        assert!(
            yaml::<WriterConfig>(&bad).is_err(),
            "{name} refuses an unknown field"
        );
    }
    for (name, base) in [
        ("embedder baseline", "kind: baseline\n"),
        ("embedder openai-compatible", EMBED),
    ] {
        assert!(yaml::<EmbedderConfig>(base).is_ok(), "{name} parses");
        let bad = format!("{base}api_key: secret\n");
        assert!(
            yaml::<EmbedderConfig>(&bad).is_err(),
            "{name} refuses an unknown field"
        );
    }
}

#[test]
fn config_round_trips() {
    let c = yaml::<DeciderConfig>(&format!("{HTTP}self_hosted: true")).unwrap();
    let back = serde_yaml_ng::to_string(&c).unwrap();
    assert!(back.contains("kind: http-decide"));
    assert_eq!(yaml::<DeciderConfig>(&back).unwrap(), c);
}

#[test]
fn builders_read_keys_through_the_lookup() {
    // A missing variable names the variable.
    let Err(e) = build_writer(&yaml::<WriterConfig>(ANTHROPIC).unwrap(), &no_env) else {
        panic!("a missing key must fail")
    };
    assert!(
        matches!(&e, Error::Invalid(m) if m.contains("ANTHROPIC_API_KEY")),
        "{e}"
    );
    let c = yaml::<DeciderConfig>(&format!("{OPENAI}api_key_env: EXAMPLE_KEY")).unwrap();
    let Err(e) = build_decider(&c, &no_env) else {
        panic!("a missing key must fail")
    };
    assert!(e.to_string().contains("EXAMPLE_KEY"));
    // An empty variable counts as missing.
    let empty = |_: &str| Some("  ".to_string());
    assert!(build_decider(&c, &empty).is_err());

    let secret = ["value", "from", "env"].join("-");
    let s = secret.clone();
    let env = move |name: &str| (name == "ANTHROPIC_API_KEY").then(|| s.clone());
    let w = build_writer(&yaml::<WriterConfig>(ANTHROPIC).unwrap(), &env).unwrap();
    assert_eq!(w.id(), "anthropic/claude-opus-5-5");
    let WriterConfig::Anthropic(config) = yaml(ANTHROPIC).unwrap() else {
        panic!("anthropic")
    };
    let client =
        ygg_models::AnthropicChat::new(config, ygg_models::chat::Secret::new(secret.clone()))
            .unwrap();
    let debug = format!("{client:?}");
    assert!(debug.contains("claude-opus-5-5"));
    assert!(
        !debug.contains(&secret),
        "a secret never shows in debug output"
    );

    assert_eq!(
        build_decider(&DeciderConfig::Baseline {}, &no_env)
            .unwrap()
            .id(),
        "baseline/overlap-decider"
    );
    assert!(
        !build_decider(&DeciderConfig::Baseline {}, &no_env)
            .unwrap()
            .semantic()
    );
    assert_eq!(
        build_writer(&WriterConfig::Baseline {}, &no_env)
            .unwrap()
            .prompt_version(),
        "baseline-1"
    );
    assert_eq!(
        build_embedder(&EmbedderConfig::Baseline {}, &no_env)
            .unwrap()
            .dim(),
        1024
    );
    let h = build_decider(&yaml::<DeciderConfig>(HTTP).unwrap(), &no_env).unwrap();
    assert_eq!(h.id(), "http-decide/decider.internal");
}

#[test]
fn builders_check_values() {
    let bad_url = "kind: openai-compatible\nbase_url: localhost:8000\nmodel: m\n";
    assert!(build_writer(&yaml::<WriterConfig>(bad_url).unwrap(), &no_env).is_err());
    let ftp = "kind: http-decide\nurl: ftp://example.com/decide\n";
    assert!(build_decider(&yaml::<DeciderConfig>(ftp).unwrap(), &no_env).is_err());
    let zero_dim = EMBED.replace("dim: 8", "dim: 0");
    assert!(build_embedder(&yaml::<EmbedderConfig>(&zero_dim).unwrap(), &no_env).is_err());
    let bad_threshold = format!("{EMBED}duplicate_threshold: 1.5\n");
    assert!(build_embedder(&yaml::<EmbedderConfig>(&bad_threshold).unwrap(), &no_env).is_err());
}

#[test]
fn the_anthropic_kind_has_no_default_model() {
    let env = |_: &str| Some("k".to_string());
    for text in [
        "kind: anthropic",
        "kind: anthropic\nmodel: ''",
        "kind: anthropic\nmodel: '  '",
    ] {
        // Also when the key is missing: the model comes first.
        for env in [&env as &dyn Fn(&str) -> Option<String>, &no_env] {
            for e in [
                build_writer(&yaml(text).unwrap(), env).err(),
                build_decider(&yaml(text).unwrap(), env).err(),
            ] {
                let e = e.expect("a missing model is refused");
                assert!(
                    matches!(&e, Error::Invalid(m) if m.contains("needs the field model")),
                    "{e}"
                );
            }
        }
    }
    assert!(build_decider(&yaml(ANTHROPIC).unwrap(), &env).is_ok());
}

#[test]
fn the_confidential_filter_must_be_self_hosted() {
    let ok = |s: &str| check_confidential(&yaml::<DeciderConfig>(s).unwrap());
    let msg = |s: &str| ok(s).unwrap_err().to_string();

    ok("kind: baseline").unwrap();
    assert!(msg(ANTHROPIC).contains("anthropic"));
    assert!(msg("kind: anthropic\nbase_url: http://10.0.0.5/v1").contains("self-hosted"));

    // self_hosted must be stated.
    assert!(msg(OPENAI).contains("self_hosted: true"));
    assert!(msg(HTTP).contains("self_hosted: true"));
    ok(&format!("{OPENAI}self_hosted: true")).unwrap();
    ok(&format!("{HTTP}self_hosted: true")).unwrap();

    // Well-known hosted API hosts are refused even with self_hosted: true.
    for host in [
        "https://api.openai.com/v1",
        "https://API.Anthropic.com/v1",
        "https://generativelanguage.googleapis.com/v1beta/openai",
        "https://example-resource.openai.azure.com/openai/v1",
        "https://openrouter.ai/api/v1",
        "https://api.mistral.ai/v1",
    ] {
        let c = format!("kind: openai-compatible\nbase_url: {host}\nmodel: m\nself_hosted: true");
        let m = msg(&c);
        assert!(m.contains("hosted API host"), "{host}: {m}");
    }
    let c = "kind: http-decide\nurl: https://api.openai.com/decide\nself_hosted: true";
    assert!(msg(c).contains("api.openai.com"));
    // A look-alike host of the organization is fine.
    ok("kind: openai-compatible\nbase_url: https://openai.com.models.example.com/v1\nmodel: m\nself_hosted: true").unwrap();
}

#[test]
fn a_url_with_credentials_is_refused_and_never_shown() {
    let password = ["not", "for", "logs"].join("-");
    let env = |_: &str| Some("k".to_string());
    for (scheme, tail) in [("http", "v1"), ("ftp", "v1"), ("http", "v1?x=1")] {
        let url = format!("{scheme}://user:{password}@models.example.com/{tail}");
        let chat = format!("kind: openai-compatible\nbase_url: {url}\nmodel: m\n");
        let embed = format!("{chat}dim: 8\n");
        let http = format!("kind: http-decide\nurl: {url}\nself_hosted: true\n");
        let anthropic = format!("{ANTHROPIC}base_url: {url}\n");
        let errors = [
            build_decider(&yaml(&chat).unwrap(), &env).err(),
            build_decider(&yaml(&http).unwrap(), &env).err(),
            build_writer(&yaml(&anthropic).unwrap(), &env).err(),
            build_embedder(&yaml(&embed).unwrap(), &env).err(),
            check_confidential(&yaml(&http).unwrap()).err(),
        ];
        for e in errors {
            let e = e.unwrap_or_else(|| panic!("credentials in a URL must be refused: {scheme}"));
            assert!(!e.to_string().contains(&password), "{scheme}");
        }
    }
}

#[test]
fn a_base_url_must_be_a_plain_root() {
    // The client adds a path to base_url. After a query that gives a broken URL.
    let env = |_: &str| Some("k".to_string());
    for tail in ["?api-version=1", "#part"] {
        let chat =
            format!("kind: openai-compatible\nbase_url: 'http://example.com/v1{tail}'\nmodel: m\n");
        assert!(build_writer(&yaml(&chat).unwrap(), &env).is_err(), "{tail}");
        let embed = format!("{chat}dim: 8\n");
        assert!(
            build_embedder(&yaml(&embed).unwrap(), &env).is_err(),
            "{tail}"
        );
        let anthropic = format!("{ANTHROPIC}base_url: 'http://example.com/v1{tail}'\n");
        assert!(
            build_writer(&yaml(&anthropic).unwrap(), &env).is_err(),
            "{tail}"
        );
    }
    // The decide URL is used as it is: a query is fine.
    let http = "kind: http-decide\nurl: 'http://example.com/decide?version=2'\n";
    assert!(build_decider(&yaml(http).unwrap(), &env).is_ok());
}

#[test]
fn a_bad_key_or_key_name_is_a_clear_error_without_the_value() {
    // A key with a line break inside cannot be sent in a header.
    let bad = ["part-one", "part-two"].join("\n");
    let b = bad.clone();
    let env = move |_: &str| Some(b.clone());
    let Err(e) = build_writer(&yaml(ANTHROPIC).unwrap(), &env) else {
        panic!("a key with a line break must fail at the start")
    };
    let text = e.to_string();
    assert!(text.contains("ANTHROPIC_API_KEY"), "{text}");
    assert!(
        !text.contains("part-one") && !text.contains("part-two"),
        "{text}"
    );

    // Someone writes the key itself where its variable name belongs.
    let key = ["zz", "0123", "abcdef"].join("-");
    for base in [OPENAI, HTTP] {
        let c = yaml::<DeciderConfig>(&format!("{base}api_key_env: {key}")).unwrap();
        let text = build_decider(&c, &no_env).err().unwrap().to_string();
        assert!(!text.contains(&key), "{text}");
        assert!(text.contains("api_key_env"), "{text}");
    }
}

#[test]
fn zero_limits_are_refused() {
    let env = |_: &str| Some("k".to_string());
    assert!(build_decider(&yaml(&format!("{OPENAI}timeout_secs: 0")).unwrap(), &env).is_err());
    assert!(build_decider(&yaml(&format!("{OPENAI}max_tokens: 0")).unwrap(), &env).is_err());
    assert!(build_decider(&yaml(&format!("{HTTP}timeout_secs: 0")).unwrap(), &env).is_err());
    assert!(build_writer(&yaml(&format!("{ANTHROPIC}timeout_secs: 0")).unwrap(), &env).is_err());
    assert!(build_embedder(&yaml(&format!("{EMBED}timeout_secs: 0")).unwrap(), &env).is_err());
    assert!(build_embedder(&yaml(&format!("{EMBED}max_input_chars: 0")).unwrap(), &env).is_err());
}

#[test]
fn extra_fields_cannot_replace_the_fields_of_the_client() {
    let env = |_: &str| Some("k".to_string());
    let build = |extra: &str| {
        let c = yaml::<DeciderConfig>(&format!("{OPENAI}extra_body: {extra}")).unwrap();
        build_decider(&c, &env)
            .map(|_| ())
            .map_err(|e| e.to_string())
    };
    build("{ chat_template_kwargs: { enable_thinking: false } }").unwrap();
    for name in [
        "model",
        "messages",
        "response_format",
        "max_tokens",
        "stream",
    ] {
        let said = build(&format!("{{ {name}: canary }}")).unwrap_err();
        assert!(
            said.contains(&format!("extra_body cannot set {name}")),
            "{said}"
        );
        assert!(!said.contains("canary"), "{said}");
    }
}

#[test]
fn more_hosted_apis_are_refused_for_the_confidential_filter() {
    for host in [
        "https://bedrock-runtime.us-east-1.amazonaws.com/openai/v1",
        "https://bedrock-mantle.us-east-1.api.aws/v1",
        "https://example-resource.cognitiveservices.azure.com/openai/v1",
        "https://ollama.com/v1",
    ] {
        let c = format!("kind: openai-compatible\nbase_url: {host}\nmodel: m\nself_hosted: true");
        let e = check_confidential(&yaml(&c).unwrap());
        assert!(e.is_err(), "{host}");
    }
    // The organization's own machines at a cloud provider are self-hosted.
    let own = "kind: http-decide\nurl: http://ec2-192-0-2-1.compute-1.amazonaws.com:9000/decide\nself_hosted: true";
    check_confidential(&yaml(own).unwrap()).unwrap();
}
