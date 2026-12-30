//! Embeddable agent harness with a data protocol, runtime, optional tools, and model providers.

#![cfg_attr(
    all(feature = "tools", feature = "providers"),
    doc = r#"

## Embedding with Tokio

This example streams text for a single turn and denies requests that require approval.

```no_run
use felo::core::{
    EventRecvError, Harness, InMemorySessionStore, InteractiveApprovalGate, StaticToolProvider,
    Tool,
};
use felo::protocol::{ApprovalDecision, Command, CommandId, Event};
use felo::providers::{OpenAiChatConfig, OpenAiChatProvider};
use felo::tools::{EditTool, GlobTool, GrepTool, ReadTool, ShellTool, WriteTool};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let provider = Arc::new(OpenAiChatProvider::new(OpenAiChatConfig {
        api_key: std::env::var("OPENAI_API_KEY").ok(),
        base_url: "https://api.openai.com/v1".into(),
        ..Default::default()
    })?);

    let tools: [Arc<dyn Tool>; 6] = [
        Arc::new(ReadTool),
        Arc::new(GlobTool::new()),
        Arc::new(GrepTool::new()),
        Arc::new(EditTool),
        Arc::new(WriteTool),
        Arc::new(ShellTool::default()),
    ];

    let harness = Harness::builder(provider, Arc::new(InMemorySessionStore::new()))
        .tools(Arc::new(StaticToolProvider::from_tools(tools)))
        .approval_gate(Arc::new(InteractiveApprovalGate::new()))
        .system_prompt("Inspect the workspace, make minimal edits, and verify with tests.")
        .spawn(&tokio::runtime::Handle::current());

    let session = harness.create_session(".", OpenAiChatProvider::PROVIDER_NAME, "gpt-4o").await?;
    let (_snapshot, mut events) = harness.subscribe(&session.id).await?;

    harness
        .send(Command::Submit {
            command_id: CommandId::new("cmd-1"),
            session_id: session.id.clone(),
            mode: Default::default(),
            text: "List the crates in this workspace.".into(),
        })
        .await?;

    loop {
        let pending_approval = match events.recv().await {
            Ok(envelope) => match envelope.payload {
                Event::TextDelta { delta, .. } => {
                    print!("{delta}");
                    None
                }
                Event::ApprovalRequested { request } => Some(request),
                Event::TurnFinished { .. } => break,
                _ => None,
            },
            Err(EventRecvError::Lagged(skipped)) => {
                eprintln!("Missed {skipped} events. Resubscribing.");
                let (snapshot, receiver) = harness.subscribe(&session.id).await?;
                events = receiver;
                if snapshot.active_turn.is_none() && snapshot.last_turn.is_some() {
                    break;
                }
                snapshot.pending_approval
            }
            Err(error) => return Err(error.into()),
        };

        if let Some(request) = pending_approval {
            harness
                .send(Command::ResolveApproval {
                    command_id: CommandId::new(format!("resolve-{}", request.approval_id)),
                    approval_id: request.approval_id,
                    decision: ApprovalDecision::Deny { reason: None },
                })
                .await?;
        }
    }

    harness.shutdown().await?;
    Ok(())
}
```
"#
)]
#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

pub use felo_core as core;
pub use felo_protocol as protocol;
#[cfg(feature = "providers")]
pub use felo_providers as providers;
#[cfg(feature = "tools")]
pub use felo_tools as tools;
