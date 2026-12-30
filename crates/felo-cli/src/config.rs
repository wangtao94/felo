//! Parses startup arguments and resolves provider settings.

use std::{fs, path::PathBuf};

use directories::ProjectDirs;
use felo::{
    core::Session,
    protocol::SessionId,
    providers::{AnthropicConfig, AnthropicProvider, OpenAiChatConfig, OpenAiChatProvider},
};

const OPENAI: &str = OpenAiChatProvider::PROVIDER_NAME;
const ANTHROPIC: &str = AnthropicProvider::PROVIDER_NAME;

const USAGE: &str = "Usage: felo [OPTIONS]
       felo --list-sessions [--db PATH]
       felo -h|--help

  --provider openai_chat|openai|anthropic  Provider for a new session (default: openai_chat)
  --model MODEL                         Model ID (required for new sessions without an env model)
  --workspace DIR                       Workspace for a new session (default: current directory)
  --base-url URL                        Override the provider endpoint
  --api-key KEY                         Override the provider API key
  --thinking auto|adaptive|BUDGET_TOKENS Enable Anthropic thinking
  --max-tokens N                        Limit Anthropic output tokens
  --persist                             Save the session in the platform's local data directory
  --db PATH                             Use a specific SQLite database
  --list-sessions                       List saved sessions
  --session ID                          Resume a saved session (with optional provider/model overrides)
  --global-instructions PATH            Override the platform config directory's AGENTS.md
  --prompt TEXT                         Run one turn (default: interactive, /exit or /quit to leave)
  --yolo                                Automatically approve tools requiring confirmation
  -h, --help                            Show this help

Environment: FELO_PROVIDER, FELO_DB_PATH, FELO_GLOBAL_INSTRUCTIONS,
             OPENAI_MODEL, OPENAI_BASE_URL, OPENAI_API_KEY,
             ANTHROPIC_MODEL, ANTHROPIC_BASE_URL, ANTHROPIC_API_KEY.
Sessions use in-memory SQLite unless --persist, --db, FELO_DB_PATH, or --session is set.";

/// Platform defaults, injectable for callers that own their data and config paths.
#[derive(Default)]
pub struct DefaultPaths {
    pub db_path: Option<PathBuf>,
    pub global_instruction_file: Option<PathBuf>,
}

impl DefaultPaths {
    /// Returns paths under the platform's local data and config directories.
    pub fn system() -> Self {
        ProjectDirs::from("", "", "felo").map_or_else(Self::default, |dirs| Self {
            db_path: Some(dirs.data_local_dir().join("sessions.db")),
            global_instruction_file: Some(dirs.config_dir().join("AGENTS.md")),
        })
    }
}

/// Action selected by the command-line arguments.
pub enum Launch {
    Help(&'static str),
    ListSessions { db_path: PathBuf },
    Run(CliConfig),
}

/// SQLite storage for a run.
#[derive(Debug, PartialEq, Eq)]
pub enum StorageMode {
    InMemory,
    File(PathBuf),
}

impl StorageMode {
    /// Returns a persistent location shared by runs that open the same database.
    pub fn task_log_root(&self) -> Option<PathBuf> {
        match self {
            Self::InMemory => None,
            Self::File(path) => Some(path.with_file_name("task-logs")),
        }
    }
}

/// Requested Anthropic thinking behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThinkingMode {
    Auto,
    Adaptive,
    Budget(u32),
}

/// Startup options used to assemble the CLI.
pub struct CliConfig {
    pub target: RunTarget,
    pub storage: StorageMode,
    pub global_instruction_file: Option<PathBuf>,
    pub yolo: bool,
    pub prompt: Option<String>,
}

/// Session selection and its provider configuration.
pub enum RunTarget {
    New {
        workspace: PathBuf,
        model: ModelConfig,
    },
    Resume(Box<ResumeConfig>),
}

/// Provider settings resolved for the selected session.
pub struct ModelConfig {
    pub provider: &'static str,
    pub model: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub thinking: Option<ThinkingMode>,
    pub max_tokens: Option<u32>,
}

/// Settings whose environment fallbacks depend on the saved session's provider.
pub struct ResumeConfig {
    pub session_id: SessionId,
    options: ModelOptions,
    openai: ProviderEnv,
    anthropic: ProviderEnv,
}

impl ResumeConfig {
    /// Resolves explicit overrides against the loaded session and the target provider's environment.
    pub fn resolve(self, session: &Session) -> Result<ModelConfig, String> {
        let provider = match self.options.provider {
            Some(provider) => provider,
            None => normalize_provider(&session.provider)?,
        };
        let saved_model = (provider == session.provider).then(|| session.model.clone());
        let env = if provider == ANTHROPIC {
            self.anthropic
        } else {
            self.openai
        };
        self.options.resolve(provider, saved_model, env)
    }
}

#[derive(Default)]
struct ModelOptions {
    provider: Option<&'static str>,
    model: Option<String>,
    base_url: Option<String>,
    api_key: Option<String>,
    thinking: Option<ThinkingMode>,
    max_tokens: Option<u32>,
}

impl ModelOptions {
    fn resolve(
        self,
        provider: &'static str,
        saved_model: Option<String>,
        env: ProviderEnv,
    ) -> Result<ModelConfig, String> {
        if provider != ANTHROPIC && (self.thinking.is_some() || self.max_tokens.is_some()) {
            return Err("--thinking and --max-tokens require the anthropic provider".into());
        }
        let model = self
            .model
            .or(saved_model)
            .or(env.model)
            .filter(|model| !model.trim().is_empty())
            .ok_or_else(|| format!("Specify --model or set {}_MODEL", env.prefix))?;
        Ok(ModelConfig {
            provider,
            model,
            base_url: self.base_url.or(env.base_url).unwrap_or_else(|| {
                if provider == ANTHROPIC {
                    AnthropicConfig::default().base_url
                } else {
                    OpenAiChatConfig::default().base_url
                }
            }),
            api_key: self.api_key.or(env.api_key),
            thinking: self.thinking,
            max_tokens: self.max_tokens,
        })
    }
}

struct ProviderEnv {
    prefix: &'static str,
    model: Option<String>,
    base_url: Option<String>,
    api_key: Option<String>,
}

impl ProviderEnv {
    fn read(provider: &str, env: &impl Fn(&str) -> Option<String>) -> Self {
        let prefix = if provider == ANTHROPIC {
            "ANTHROPIC"
        } else {
            "OPENAI"
        };
        Self {
            prefix,
            model: env(&format!("{prefix}_MODEL")),
            base_url: env(&format!("{prefix}_BASE_URL")),
            api_key: env(&format!("{prefix}_API_KEY")),
        }
    }
}

impl CliConfig {
    /// Parses arguments without the program name using platform defaults.
    pub fn parse(
        args: impl IntoIterator<Item = String>,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Launch, String> {
        Self::parse_with_paths(args, env, DefaultPaths::system())
    }

    /// Parses startup options with caller-supplied default paths.
    pub fn parse_with_paths(
        args: impl IntoIterator<Item = String>,
        env: impl Fn(&str) -> Option<String>,
        default_paths: DefaultPaths,
    ) -> Result<Launch, String> {
        let mut options = ModelOptions::default();
        let (mut workspace, mut prompt, mut db, mut session, mut instructions) =
            (None, None, None, None, None);
        let (mut yolo, mut persist, mut list) = (false, false, false);
        let mut args = args.into_iter().peekable();
        while let Some(arg) = args.next() {
            let mut value = || {
                args.next_if(|value| !value.starts_with("--") && value != "-h")
                    .ok_or_else(|| format!("Missing value for {arg}"))
            };
            match arg.as_str() {
                "-h" | "--help" => return Ok(Launch::Help(USAGE)),
                "--yolo" => yolo = true,
                "--persist" => persist = true,
                "--list-sessions" => list = true,
                "--workspace" => workspace = Some(value()?),
                "--prompt" => prompt = Some(value()?),
                "--db" => db = Some(value()?),
                "--session" => session = Some(SessionId::new(value()?)),
                "--global-instructions" => instructions = Some(value()?),
                "--provider" => options.provider = Some(normalize_provider(&value()?)?),
                "--model" => options.model = Some(value()?),
                "--base-url" => options.base_url = Some(value()?),
                "--api-key" => options.api_key = Some(value()?),
                "--thinking" => {
                    options.thinking = Some(match value()?.as_str() {
                        "auto" => ThinkingMode::Auto,
                        "adaptive" => ThinkingMode::Adaptive,
                        budget => ThinkingMode::Budget(positive(budget, "--thinking budget")?),
                    });
                }
                "--max-tokens" => options.max_tokens = Some(positive(&value()?, "--max-tokens")?),
                _ => return Err(format!("Unknown argument: {arg}. See --help.")),
            }
        }

        let explicit_db = db
            .filter(|value| !value.trim().is_empty())
            .or_else(|| env("FELO_DB_PATH").filter(|value| !value.trim().is_empty()))
            .map(PathBuf::from);
        let file_storage = persist || session.is_some() || explicit_db.is_some();
        let database = || {
            explicit_db.or(default_paths.db_path).ok_or(
                "No default SQLite database path is available. Specify --db or set FELO_DB_PATH.",
            )
        };
        if list {
            if session.is_some() || prompt.is_some() {
                return Err("--list-sessions cannot be combined with --session or --prompt".into());
            }
            return Ok(Launch::ListSessions {
                db_path: database()?,
            });
        }
        let storage = if file_storage {
            StorageMode::File(database()?)
        } else {
            StorageMode::InMemory
        };
        let target = if let Some(session_id) = session {
            if workspace.is_some() {
                return Err("--workspace cannot be overridden when resuming a session".into());
            }
            RunTarget::Resume(Box::new(ResumeConfig {
                session_id,
                options,
                openai: ProviderEnv::read(OPENAI, &env),
                anthropic: ProviderEnv::read(ANTHROPIC, &env),
            }))
        } else {
            let provider = match options.provider {
                Some(provider) => provider,
                None => normalize_provider(
                    &env("FELO_PROVIDER")
                        .filter(|value| !value.trim().is_empty())
                        .unwrap_or_else(|| OPENAI.into()),
                )?,
            };
            let model = options.resolve(provider, None, ProviderEnv::read(provider, &env))?;
            let path = workspace.as_deref().unwrap_or(".");
            let workspace = fs::canonicalize(path)
                .map_err(|error| format!("Invalid workspace {path:?}: {error}"))?;
            if !workspace.is_dir() {
                return Err(format!("Workspace {path:?} is not a directory"));
            }
            RunTarget::New { workspace, model }
        };
        let global_instruction_file = instructions
            .filter(|value| !value.trim().is_empty())
            .or_else(|| env("FELO_GLOBAL_INSTRUCTIONS").filter(|value| !value.trim().is_empty()))
            .map(PathBuf::from)
            .or(default_paths.global_instruction_file);
        Ok(Launch::Run(Self {
            target,
            storage,
            global_instruction_file,
            yolo,
            prompt,
        }))
    }
}

fn normalize_provider(value: &str) -> Result<&'static str, String> {
    match value {
        OPENAI | "openai" => Ok(OPENAI),
        ANTHROPIC => Ok(ANTHROPIC),
        _ => Err(format!(
            "Unknown provider {value:?}. Use openai_chat, openai, or anthropic."
        )),
    }
}

fn positive(value: &str, option: &str) -> Result<u32, String> {
    value
        .parse()
        .ok()
        .filter(|&n| n > 0)
        .ok_or_else(|| format!("{option} requires a positive integer, got {value:?}"))
}
