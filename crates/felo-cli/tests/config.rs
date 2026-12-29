use std::{fs, path::Path};

use felo::core::Session;
use felo_cli::{
    CliConfig, DefaultPaths, Launch, ModelConfig, RunTarget, StorageMode, ThinkingMode,
};

fn defaults(dir: &Path) -> DefaultPaths {
    DefaultPaths {
        db_path: Some(dir.join("sessions.db")),
        global_instruction_file: Some(dir.join("AGENTS.md")),
    }
}

fn provider_env(key: &str) -> Option<String> {
    match key {
        "OPENAI_MODEL" => Some("env-model".into()),
        "OPENAI_BASE_URL" => Some("http://localhost:8000/v1".into()),
        "OPENAI_API_KEY" => Some("env-key".into()),
        "ANTHROPIC_MODEL" => Some("env-claude".into()),
        "ANTHROPIC_BASE_URL" => Some("https://anthropic.example/v1".into()),
        "ANTHROPIC_API_KEY" => Some("anthropic-key".into()),
        _ => None,
    }
}

fn parse(
    args: &[&str],
    paths: DefaultPaths,
    env: impl Fn(&str) -> Option<String>,
) -> Result<Launch, String> {
    CliConfig::parse_with_paths(args.iter().map(ToString::to_string), env, paths)
}

fn run(result: Result<Launch, String>) -> CliConfig {
    let Launch::Run(config) = result.unwrap() else {
        panic!("expected run");
    };
    config
}

fn new_model(config: CliConfig) -> ModelConfig {
    let RunTarget::New { model, .. } = config.target else {
        panic!("expected new session");
    };
    model
}

#[test]
fn defaults_and_environment_fallbacks() {
    let dir = tempfile::tempdir().unwrap();
    let paths = || defaults(dir.path());
    let config = run(parse(&[], paths(), provider_env));
    assert_eq!(config.storage, StorageMode::InMemory);
    assert_eq!(
        config.global_instruction_file,
        paths().global_instruction_file
    );
    assert!(!config.yolo);
    assert!(config.prompt.is_none());
    let RunTarget::New { workspace, model } = config.target else {
        panic!("expected new session");
    };
    assert_eq!(workspace, fs::canonicalize(".").unwrap());
    assert_eq!(model.provider, "openai_chat");
    assert_eq!(model.model, "env-model");
    assert_eq!(model.base_url, "http://localhost:8000/v1");
    assert_eq!(model.api_key.as_deref(), Some("env-key"));

    let model = new_model(run(parse(&["--model", "model"], paths(), |_| None)));
    assert_eq!(model.base_url, "https://api.openai.com/v1");
    assert!(model.api_key.is_none());

    let model = new_model(run(parse(
        &["--provider", "anthropic", "--model", "model"],
        paths(),
        |_| None,
    )));
    assert_eq!(model.base_url, "https://api.anthropic.com/v1");
    assert!(model.api_key.is_none());
}

#[test]
fn flags_override_environment_and_normalize_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join(".");
    let config = run(parse(
        &[
            "--workspace",
            workspace.to_str().unwrap(),
            "--model",
            "cli-model",
            "--base-url",
            "https://example.test/v1",
            "--api-key",
            "cli-key",
            "--prompt",
            "two words",
            "--yolo",
        ],
        defaults(dir.path()),
        provider_env,
    ));
    let RunTarget::New { workspace, model } = config.target else {
        panic!("expected new session");
    };
    assert_eq!(workspace, dir.path().canonicalize().unwrap());
    assert_eq!(model.model, "cli-model");
    assert_eq!(model.base_url, "https://example.test/v1");
    assert_eq!(model.api_key.as_deref(), Some("cli-key"));
    assert_eq!(config.prompt.as_deref(), Some("two words"));
    assert!(config.yolo);
}

#[test]
fn help_and_invalid_arguments() {
    let dir = tempfile::tempdir().unwrap();
    let paths = || defaults(dir.path());
    for help in ["-h", "--help"] {
        assert!(
            matches!(parse(&[help], paths(), |_| None), Ok(Launch::Help(help)) if help.starts_with("Usage: felo "))
        );
    }
    for flag in [
        "--workspace",
        "--model",
        "--base-url",
        "--api-key",
        "--prompt",
        "--provider",
        "--db",
        "--session",
        "--global-instructions",
        "--thinking",
        "--max-tokens",
    ] {
        let expected = format!("Missing value for {flag}");
        assert_eq!(
            parse(&[flag], paths(), provider_env).err().unwrap(),
            expected
        );
        assert_eq!(
            parse(&[flag, "--yolo"], paths(), provider_env)
                .err()
                .unwrap(),
            expected
        );
    }
    assert!(
        parse(&["--unknown"], paths(), provider_env)
            .err()
            .unwrap()
            .contains("--unknown")
    );
    assert!(
        parse(&[], paths(), |_| None)
            .err()
            .unwrap()
            .contains("OPENAI_MODEL")
    );

    let missing = dir.path().join("missing");
    assert!(
        parse(
            &["--workspace", missing.to_str().unwrap()],
            paths(),
            provider_env
        )
        .err()
        .unwrap()
        .contains("Invalid workspace")
    );
    fs::write(&missing, "").unwrap();
    assert!(
        parse(
            &["--workspace", missing.to_str().unwrap()],
            paths(),
            provider_env
        )
        .err()
        .unwrap()
        .contains("not a directory")
    );
}

#[test]
fn provider_selection_uses_matching_environment() {
    let dir = tempfile::tempdir().unwrap();
    let paths = || defaults(dir.path());
    let env = |key: &str| match key {
        "FELO_PROVIDER" => Some("anthropic".into()),
        _ => provider_env(key),
    };
    for alias in ["openai", "openai_chat"] {
        let model = new_model(run(parse(&["--provider", alias], paths(), env)));
        assert_eq!(model.provider, "openai_chat");
        assert_eq!(model.model, "env-model");
        assert_eq!(model.base_url, "http://localhost:8000/v1");
        assert_eq!(model.api_key.as_deref(), Some("env-key"));
    }
    for args in [&[][..], &["--provider", "anthropic"][..]] {
        let model = new_model(run(parse(args, paths(), env)));
        assert_eq!(model.provider, "anthropic");
        assert_eq!(model.model, "env-claude");
        assert_eq!(model.base_url, "https://anthropic.example/v1");
        assert_eq!(model.api_key.as_deref(), Some("anthropic-key"));
    }
    assert!(
        parse(&["--provider", "other"], paths(), env)
            .err()
            .unwrap()
            .contains("Unknown provider")
    );
    assert!(
        parse(&[], paths(), |_| Some("other".into()))
            .err()
            .unwrap()
            .contains("Unknown provider")
    );
}

#[test]
fn file_storage_and_global_instruction_precedence() {
    let dir = tempfile::tempdir().unwrap();
    let paths = || defaults(dir.path());
    let explicit_db = dir.path().join("explicit.db");
    let env_db = dir.path().join("env.db");
    let explicit_instructions = dir.path().join("explicit.md");
    let env_instructions = dir.path().join("env.md");
    let env = |key: &str| match key {
        "FELO_DB_PATH" => Some(env_db.to_str().unwrap().into()),
        "FELO_GLOBAL_INSTRUCTIONS" => Some(env_instructions.to_str().unwrap().into()),
        _ => provider_env(key),
    };

    let config = run(parse(&["--persist"], paths(), provider_env));
    assert_eq!(config.storage, StorageMode::File(paths().db_path.unwrap()));
    let config = run(parse(&[], paths(), env));
    assert_eq!(config.storage, StorageMode::File(env_db.clone()));
    assert_eq!(
        config.global_instruction_file.as_ref(),
        Some(&env_instructions)
    );
    let config = run(parse(
        &[
            "--persist",
            "--db",
            explicit_db.to_str().unwrap(),
            "--global-instructions",
            explicit_instructions.to_str().unwrap(),
        ],
        paths(),
        env,
    ));
    assert_eq!(config.storage, StorageMode::File(explicit_db));
    assert_eq!(config.global_instruction_file, Some(explicit_instructions));

    let config = run(parse(&["--global-instructions", "  "], paths(), env));
    assert_eq!(config.global_instruction_file, Some(env_instructions));
    let config = run(parse(&[], paths(), |key| match key {
        "FELO_GLOBAL_INSTRUCTIONS" => Some(" \t".into()),
        _ => provider_env(key),
    }));
    assert_eq!(
        config.global_instruction_file,
        paths().global_instruction_file
    );
    assert!(
        parse(&["--persist"], DefaultPaths::default(), provider_env)
            .err()
            .unwrap()
            .contains("database path")
    );
    assert!(
        run(parse(&[], DefaultPaths::default(), provider_env))
            .global_instruction_file
            .is_none()
    );
}

#[test]
fn listing_uses_database_without_requiring_model_or_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let paths = || defaults(dir.path());
    let env_db = dir.path().join("env.db");
    let cli_db = dir.path().join("cli.db");
    let env = |key: &str| (key == "FELO_DB_PATH").then(|| env_db.to_str().unwrap().into());

    for (args, expected) in [
        (
            vec!["--list-sessions", "--db", cli_db.to_str().unwrap()],
            cli_db.clone(),
        ),
        (vec!["--list-sessions"], env_db.clone()),
    ] {
        assert!(
            matches!(parse(&args, paths(), env), Ok(Launch::ListSessions { db_path }) if db_path == expected)
        );
    }
    assert!(
        matches!(parse(&["--list-sessions"], paths(), |_| None), Ok(Launch::ListSessions { db_path }) if Some(db_path.clone()) == paths().db_path)
    );
    assert!(
        parse(&["--list-sessions"], DefaultPaths::default(), |_| None)
            .err()
            .unwrap()
            .contains("database path")
    );
    for flag in ["--session", "--prompt"] {
        let error = parse(&["--list-sessions", flag, "value"], paths(), |_| None)
            .err()
            .unwrap();
        assert!(error.contains("cannot be combined"));
    }
}

#[test]
fn resume_uses_saved_settings_and_tracks_explicit_switches() {
    let dir = tempfile::tempdir().unwrap();
    let paths = || defaults(dir.path());
    let env = |key: &str| match key {
        "FELO_PROVIDER" => Some("anthropic".into()),
        _ => provider_env(key),
    };
    let session = Session {
        id: "saved".into(),
        provider: "openai_chat".into(),
        model: "saved-model".into(),
        workspace_path: dir.path().to_str().unwrap().into(),
        created_at_ms: 0,
        updated_at_ms: 0,
    };
    let overrides = |args: &[&str], env: fn(&str) -> Option<String>| {
        let config = run(parse(args, paths(), env));
        assert_eq!(config.storage, StorageMode::File(paths().db_path.unwrap()));
        let RunTarget::Resume(resume) = config.target else {
            panic!("expected resume");
        };
        assert_eq!(resume.session_id, session.id);
        resume.resolve(&session)
    };

    let model = overrides(&["--session", "saved"], |_| None).unwrap();
    assert_eq!(model.model, "saved-model");
    let model = overrides(&["--session", "saved"], env).unwrap();
    assert_eq!(
        (model.provider, model.model.as_str()),
        ("openai_chat", "saved-model")
    );
    assert_eq!(model.base_url, "http://localhost:8000/v1");
    assert_eq!(model.api_key.as_deref(), Some("env-key"));
    let model = overrides(&["--session", "saved", "--model", "explicit"], env).unwrap();
    assert_eq!(model.provider, "openai_chat");
    assert_eq!(model.model, "explicit");

    let args = ["--session", "saved", "--provider", "anthropic"];
    let model = overrides(&args, env).unwrap();
    assert_eq!(model.provider, "anthropic");
    assert_eq!(model.model, "env-claude");
    assert_eq!(model.base_url, "https://anthropic.example/v1");
    assert_eq!(model.api_key.as_deref(), Some("anthropic-key"));
    assert!(
        overrides(&args, |_| None)
            .err()
            .unwrap()
            .contains("--model")
    );
    let model = overrides(
        &[
            "--session",
            "saved",
            "--provider",
            "anthropic",
            "--model",
            "other",
            "--base-url",
            "https://explicit.example/v1",
            "--api-key",
            "explicit-key",
        ],
        |_| None,
    )
    .unwrap();
    assert_eq!(model.model, "other");
    assert_eq!(model.base_url, "https://explicit.example/v1");
    assert_eq!(model.api_key.as_deref(), Some("explicit-key"));

    assert!(
        overrides(&["--session", "saved", "--thinking", "auto"], env)
            .err()
            .unwrap()
            .contains("require the anthropic provider")
    );
    assert!(
        parse(&["--session", "saved", "--workspace", "."], paths(), env)
            .err()
            .unwrap()
            .contains("--workspace cannot be overridden")
    );
    assert!(
        parse(&["--session", "saved"], DefaultPaths::default(), env)
            .err()
            .unwrap()
            .contains("database path")
    );
}

#[test]
fn thinking_and_max_tokens_require_anthropic_and_positive_numbers() {
    let dir = tempfile::tempdir().unwrap();
    let paths = || defaults(dir.path());
    for (value, expected) in [
        ("auto", ThinkingMode::Auto),
        ("adaptive", ThinkingMode::Adaptive),
        ("4096", ThinkingMode::Budget(4096)),
    ] {
        let model = new_model(run(parse(
            &[
                "--provider",
                "anthropic",
                "--thinking",
                value,
                "--max-tokens",
                "8192",
            ],
            paths(),
            provider_env,
        )));
        assert_eq!(model.thinking, Some(expected));
        assert_eq!(model.max_tokens, Some(8192));
    }
    for flag in ["--thinking", "--max-tokens"] {
        for value in ["invalid", "0", "-5", "4294967296"] {
            assert!(
                parse(
                    &["--provider", "anthropic", flag, value],
                    paths(),
                    provider_env
                )
                .err()
                .unwrap()
                .contains("positive integer")
            );
        }
        assert!(
            parse(&[flag, "4096"], paths(), provider_env)
                .err()
                .unwrap()
                .contains("require the anthropic provider")
        );
    }
}
