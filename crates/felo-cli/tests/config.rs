use std::fs;

use felo_cli::{CliConfig, Launch};

fn parse(args: &[&str]) -> Result<CliConfig, String> {
    let launch = CliConfig::parse(args.iter().map(ToString::to_string), |key| match key {
        "OPENAI_MODEL" => Some("env-model".into()),
        "OPENAI_BASE_URL" => Some("http://localhost:8000/v1".into()),
        "OPENAI_API_KEY" => Some("env-key".into()),
        _ => None,
    })?;
    match launch {
        Launch::Run(config) => Ok(config),
        Launch::Help(_) => panic!("expected configuration"),
    }
}

#[test]
fn defaults_and_environment_fallbacks() {
    let config = parse(&[]).unwrap();
    assert_eq!(config.workspace, fs::canonicalize(".").unwrap());
    assert_eq!(config.model, "env-model");
    assert_eq!(config.base_url, "http://localhost:8000/v1");
    assert_eq!(config.api_key.as_deref(), Some("env-key"));
    assert!(!config.yolo);
    assert!(config.prompt.is_none());

    let Launch::Run(config) =
        CliConfig::parse(["--model".into(), "model".into()], |_| None).unwrap()
    else {
        panic!("expected configuration");
    };
    assert_eq!(config.base_url, "https://api.openai.com/v1");
    assert!(config.api_key.is_none());
}

#[test]
fn flags_override_environment_and_normalize_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let workspace = dir.path().join(".");
    let config = parse(&[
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
    ])
    .unwrap();
    assert_eq!(config.workspace, dir.path().canonicalize().unwrap());
    assert_eq!(config.model, "cli-model");
    assert_eq!(config.base_url, "https://example.test/v1");
    assert_eq!(config.api_key.as_deref(), Some("cli-key"));
    assert_eq!(config.prompt.as_deref(), Some("two words"));
    assert!(config.yolo);
}

#[test]
fn help_and_invalid_arguments() {
    for help in ["-h", "--help"] {
        assert!(
            matches!(CliConfig::parse([help.into()], |_| None), Ok(Launch::Help(help)) if help.contains("Usage:"))
        );
    }
    for flag in [
        "--workspace",
        "--model",
        "--base-url",
        "--api-key",
        "--prompt",
    ] {
        let expected = format!("Missing value for {flag}");
        assert_eq!(parse(&[flag]).err().unwrap(), expected);
        assert_eq!(parse(&[flag, "--yolo"]).err().unwrap(), expected);
    }
    assert!(parse(&["--unknown"]).err().unwrap().contains("--unknown"));
    assert!(
        CliConfig::parse([], |_| None)
            .err()
            .unwrap()
            .contains("OPENAI_MODEL")
    );

    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    assert!(
        parse(&["--workspace", missing.to_str().unwrap()])
            .err()
            .unwrap()
            .contains("Invalid workspace")
    );
    fs::write(&missing, "").unwrap();
    assert!(
        parse(&["--workspace", missing.to_str().unwrap()])
            .err()
            .unwrap()
            .contains("not a directory")
    );
}
