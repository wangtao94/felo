use felo::providers::{OpenAiChatConfig, OpenAiChatProvider};
use felo_cli::{CliApp, CliConfig, Launch, build_harness};
use std::{
    env,
    io::{self, IsTerminal},
    process::ExitCode,
    sync::Arc,
    thread,
};
use tokio::{runtime::Handle, signal, sync::mpsc};

#[tokio::main]
async fn main() -> Result<ExitCode, Box<dyn std::error::Error + Send + Sync>> {
    let config = match CliConfig::parse(env::args().skip(1), |key| env::var(key).ok())? {
        Launch::Run(config) => config,
        Launch::Help(help) => {
            println!("{help}");
            return Ok(ExitCode::SUCCESS);
        }
    };
    let provider = OpenAiChatProvider::new(OpenAiChatConfig {
        api_key: config.api_key,
        base_url: config.base_url,
        ..Default::default()
    })?;
    let handle = build_harness(
        Arc::new(provider),
        &config.workspace,
        config.yolo,
        &Handle::current(),
    );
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
    let result = CliApp {
        handle: &handle,
        input,
        cancel,
        out: &mut io::stdout(),
        err: &mut io::stderr(),
        yolo: config.yolo,
        tty: io::stdout().is_terminal(),
    }
    .run(
        &config.workspace,
        OpenAiChatProvider::PROVIDER_NAME,
        &config.model,
        config.prompt,
    )
    .await;
    let shutdown = handle.shutdown().await;
    signals.abort();
    let exit_code = result?;
    shutdown?;
    Ok(exit_code)
}
