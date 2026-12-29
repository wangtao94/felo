//! OpenAI Chat Completions and Anthropic Messages adapters for the felo agent harness.

#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

mod anthropic;
mod http;
mod openai_chat;
mod sse;

pub use anthropic::{AnthropicConfig, AnthropicProvider, AnthropicThinking};
pub use openai_chat::{OpenAiChatConfig, OpenAiChatProvider};

use felo_protocol::ToolCallOutcome;
use serde_json::json;

fn tool_result_content(outcome: ToolCallOutcome) -> String {
    match outcome {
        ToolCallOutcome::Succeeded { output } => output.content,
        ToolCallOutcome::InterruptedUnknown => json!({
            "type": "interrupted_unknown", "message": "Side effect status is unknown."
        })
        .to_string(),
        outcome => json!(outcome).to_string(),
    }
}
