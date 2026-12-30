#![forbid(unsafe_code)]

use felo::{
    core::{ModelProvider, ModelProviderRouter, SessionStore, SqliteDb, SqliteSessionStore},
    protocol::{Command, CommandId},
    providers::{
        AnthropicConfig, AnthropicProvider, AnthropicThinking, OpenAiChatConfig, OpenAiChatProvider,
    },
};
use felo_cli::{
    CliApp, CliConfig, Launch, ModelConfig, RunTarget, SessionTarget, StorageMode, ThinkingMode,
    build_harness_with_task_logs,
};
use std::{
    env, fs,
    io::{self, IsTerminal},
    path::Path,
    process::ExitCode,
    sync::Arc,
    thread,
};
use tokio::{runtime::Handle, signal, sync::mpsc};

type MainResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[tokio::main]
async fn main() -> MainResult<ExitCode> {
    match CliConfig::parse(env::args().skip(1), |key| env::var(key).ok())? {
        Launch::Run(config) => run(config).await,
        Launch::Help(help) => {
            println!("{help}");
            Ok(ExitCode::SUCCESS)
        }
        Launch::ListSessions { db_path } => {
            list_sessions(&db_path).await?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

async fn run(config: CliConfig) -> MainResult<ExitCode> {
    let temp_logs;
    let task_log_root = if let Some(path) = config.storage.task_log_root() {
        std::path::absolute(path)?
    } else {
        temp_logs = tempfile::Builder::new()
            .prefix("felo-task-logs-")
            .tempdir()?;
        temp_logs.path().to_path_buf()
    };
    let db = match config.storage {
        StorageMode::InMemory => SqliteDb::open_in_memory()?,
        StorageMode::File(path) => {
            if let Some(parent) = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
            {
                fs::create_dir_all(parent)?;
            }
            SqliteDb::open(&path)?
        }
    };
    let store = Arc::new(SqliteSessionStore::new(db));

    let (workspace, model, saved) = match config.target {
        RunTarget::New { workspace, model } => (workspace, model, None),
        RunTarget::Resume(resume) => {
            let session = store.get_session(&resume.session_id).await?;
            let workspace = Path::new(&session.workspace_path);
            if !workspace.is_dir() {
                return Err(format!(
                    "Saved workspace {workspace:?} is missing or is not a directory"
                )
                .into());
            }
            (
                workspace.to_path_buf(),
                resume.resolve(&session)?,
                Some(session),
            )
        }
    };
    let provider = build_provider(&model)?;
    let router = ModelProviderRouter::new().with_provider(model.provider, provider);
    let handle = build_harness_with_task_logs(
        Arc::new(router),
        store,
        &workspace,
        config.global_instruction_file,
        config.yolo,
        &Handle::current(),
        task_log_root,
    );
    let target = if let Some(session) = saved {
        if model.provider != session.provider || model.model != session.model {
            let result = handle
                .send(Command::UpdateSessionModel {
                    command_id: CommandId::new("cli-update-model"),
                    session_id: session.id.clone(),
                    provider: model.provider.into(),
                    model: model.model,
                })
                .await;
            if let Err(error) = result {
                handle.shutdown().await?;
                return Err(error.into());
            }
        }
        SessionTarget::Resume(session.id)
    } else {
        SessionTarget::New {
            workspace: &workspace,
            provider: model.provider,
            model: &model.model,
        }
    };

    let (input_tx, input) = mpsc::unbounded_channel();
    thread::spawn(move || {
        for line in io::stdin().lines() {
            let Ok(line) = line.inspect_err(|error| eprintln!("stdin: {error}")) else {
                break;
            };
            if input_tx.send(line).is_err() {
                break;
            }
        }
    });
    let (cancel_tx, cancel) = mpsc::unbounded_channel();
    let signals = tokio::spawn(async move {
        loop {
            if let Err(error) = signal::ctrl_c().await {
                eprintln!("Ctrl-C: {error}");
                break;
            }
            if cancel_tx.send(()).is_err() {
                break;
            }
        }
    });
    let tty = io::stdout().is_terminal();
    let color = tty && env::var_os("NO_COLOR").is_none_or(|v| v.is_empty());
    let result = CliApp {
        handle: &handle,
        input,
        cancel,
        out: &mut io::stdout(),
        err: &mut io::stderr(),
        yolo: config.yolo,
        tty,
        color,
    }
    .run(target, config.prompt)
    .await;
    let shutdown = handle.shutdown().await;
    signals.abort();
    let exit_code = result?;
    shutdown?;
    Ok(exit_code)
}

fn build_provider(model: &ModelConfig) -> MainResult<Arc<dyn ModelProvider>> {
    if model.provider == AnthropicProvider::PROVIDER_NAME {
        let mut config = AnthropicConfig {
            base_url: model.base_url.clone(),
            api_key: model.api_key.clone(),
            ..Default::default()
        };
        if let Some(max_tokens) = model.max_tokens {
            config.max_tokens = max_tokens;
        }
        config.thinking = match model.thinking {
            Some(ThinkingMode::Auto) => {
                let suggested = AnthropicThinking::suggested_for_model(&model.model);
                if suggested.is_none() {
                    eprintln!(
                        "[thinking] unrecognized model {:?}; omitting thinking parameter (use --thinking adaptive|<tokens> to force)",
                        model.model
                    );
                }
                suggested
            }
            Some(ThinkingMode::Adaptive) => Some(AnthropicThinking::Adaptive),
            Some(ThinkingMode::Budget(budget_tokens)) => {
                Some(AnthropicThinking::Budget { budget_tokens })
            }
            None => None,
        };
        Ok(Arc::new(AnthropicProvider::new(config)?))
    } else {
        Ok(Arc::new(OpenAiChatProvider::new(OpenAiChatConfig {
            base_url: model.base_url.clone(),
            api_key: model.api_key.clone(),
            ..Default::default()
        })?))
    }
}

async fn list_sessions(path: &Path) -> MainResult<()> {
    if !path.try_exists()? {
        println!("No sessions found.");
        return Ok(());
    }
    let store = SqliteSessionStore::new(SqliteDb::open(path)?);
    let sessions = store.list_sessions().await?;
    if sessions.is_empty() {
        println!("No sessions found.");
        return Ok(());
    }
    let cell = |value: &str| {
        let mut escaped = String::new();
        for c in value.chars() {
            if c.is_control() {
                escaped.extend(c.escape_default());
            } else {
                escaped.push(c);
            }
        }
        escaped
    };
    let mut rows =
        vec![["SESSION_ID", "UPDATED_AT", "PROVIDER", "MODEL", "WORKSPACE"].map(str::to_owned)];
    rows.extend(sessions.into_iter().map(|session| {
        [
            cell(session.id.as_str()),
            utc_timestamp(session.updated_at_ms),
            cell(&session.provider),
            cell(&session.model),
            cell(&session.workspace_path),
        ]
    }));
    let widths: [usize; 4] = std::array::from_fn(|i| {
        rows.iter()
            .map(|row| row[i].chars().count())
            .max()
            .unwrap_or_default()
    });
    for [id, updated, provider, model, workspace] in rows {
        let [id_width, updated_width, provider_width, model_width] = widths;
        println!(
            "{id:<id_width$}  {updated:<updated_width$}  {provider:<provider_width$}  {model:<model_width$}  {workspace}"
        );
    }
    Ok(())
}

fn utc_timestamp(ms: i64) -> String {
    let seconds = ms.div_euclid(1000);
    let time = seconds.rem_euclid(86_400);
    let (hour, minute, second) = (time / 3600, time / 60 % 60, time % 60);

    // Convert Unix days to a March-based Gregorian calendar in 400-year cycles.
    let days = seconds.div_euclid(86_400) + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let march_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * march_month + 2) / 5 + 1;
    let month = (march_month + 2) % 12 + 1;
    let year = era * 400 + year_of_era + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}Z")
}
