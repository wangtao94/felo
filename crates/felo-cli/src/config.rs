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
