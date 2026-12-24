//! Parses startup arguments and validates the workspace.

use std::{fs, path::PathBuf};

const USAGE: &str = "Usage: felo-cli [--workspace DIR] [--model MODEL] [--base-url URL]
                [--api-key KEY] [--yolo] [--prompt TEXT]
       felo-cli -h|--help

Workspace defaults to the current directory.
Model is required. Environment fallbacks: OPENAI_MODEL, OPENAI_BASE_URL, OPENAI_API_KEY.
The default base URL is https://api.openai.com/v1.
--yolo automatically approves tools that require confirmation.
Omit --prompt for interactive mode (/exit or /quit to leave).";

/// Action selected by the command-line arguments.
pub enum Launch {
    Run(CliConfig),
    Help(&'static str),
}

/// Startup options used to assemble the CLI.
pub struct CliConfig {
    pub workspace: PathBuf,
    pub model: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub yolo: bool,
    pub prompt: Option<String>,
}

impl CliConfig {
    /// Pass arguments without the program name. Help skips environment and workspace checks.
    pub fn parse(
        args: impl IntoIterator<Item = String>,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Launch, String> {
        let (mut workspace, mut model, mut base_url, mut api_key, mut prompt) =
            (None, None, None, None, None);
        let mut yolo = false;
        let mut args = args.into_iter().peekable();
        while let Some(arg) = args.next() {
            let slot = match arg.as_str() {
                "-h" | "--help" => return Ok(Launch::Help(USAGE)),
                "--yolo" => {
                    yolo = true;
                    continue;
                }
                "--workspace" => &mut workspace,
                "--model" => &mut model,
                "--base-url" => &mut base_url,
                "--api-key" => &mut api_key,
                "--prompt" => &mut prompt,
                _ => return Err(format!("Unknown argument: {arg}. See --help.")),
            };
            if args
                .peek()
                .is_none_or(|value| value.starts_with("--") || value == "-h")
            {
                return Err(format!("Missing value for {arg}"));
            }
            *slot = args.next();
        }
        let model = model
            .or_else(|| env("OPENAI_MODEL"))
            .filter(|value| !value.trim().is_empty())
            .ok_or("Specify --model or set OPENAI_MODEL")?;
        let path = workspace.as_deref().unwrap_or(".");
        let workspace = fs::canonicalize(path)
            .map_err(|error| format!("Invalid workspace {path:?}: {error}"))?;
        if !workspace.is_dir() {
            return Err(format!("Workspace {path:?} is not a directory"));
        }
        Ok(Launch::Run(Self {
            workspace,
            model,
            base_url: base_url
                .or_else(|| env("OPENAI_BASE_URL"))
                .unwrap_or_else(|| "https://api.openai.com/v1".into()),
            api_key: api_key.or_else(|| env("OPENAI_API_KEY")),
            yolo,
            prompt,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
