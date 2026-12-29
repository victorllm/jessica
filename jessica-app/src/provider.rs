//! Provider selection and optional reliability wrapping for the CLI.

use std::sync::Arc;

use jessica_config::ReliabilityConfig as CliReliabilityConfig;
use jessica_core::llm::LlmProvider;
use jessica_providers::{AnthropicProvider, ClassifiedProvider, OpenAiProvider, ReliableProvider};

use crate::config_map;
use crate::error::AppError;

/// Environment variable selecting which provider the CLI assembles.
const PROVIDER_ENV: &str = "JESSICA_PROVIDER";

/// Provider families the CLI can assemble.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProviderKind {
    /// OpenAI-compatible chat completions, configured by `OPENAI_*`.
    OpenAi,
    /// Anthropic-compatible Messages API, configured by `ANTHROPIC_*`.
    Anthropic,
}

impl ProviderKind {
    /// Parses a `JESSICA_PROVIDER` value; `None` means the variable is unset.
    fn from_env_value(value: Option<&str>) -> Result<Self, AppError> {
        match value.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
            None | Some("openai") => Ok(Self::OpenAi),
            Some("anthropic") => Ok(Self::Anthropic),
            Some(other) => Err(AppError::InvalidProvider {
                name: other.to_owned(),
            }),
        }
    }
}

/// Builds the provider selected by `JESSICA_PROVIDER`.
pub fn build_provider(
    reliability: &CliReliabilityConfig,
) -> Result<Arc<dyn LlmProvider>, AppError> {
    let selection = match std::env::var(PROVIDER_ENV) {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(AppError::InvalidProvider {
                name: "<non-Unicode>".to_owned(),
            });
        }
    };

    match ProviderKind::from_env_value(selection.as_deref())? {
        ProviderKind::OpenAi => {
            assemble_provider(Arc::new(OpenAiProvider::from_env()?), reliability)
        }
        ProviderKind::Anthropic => {
            assemble_provider(Arc::new(AnthropicProvider::from_env()?), reliability)
        }
    }
}

/// Optionally wraps a concrete base provider with the reliability layer.
fn assemble_provider<T>(
    base: Arc<T>,
    reliability: &CliReliabilityConfig,
) -> Result<Arc<dyn LlmProvider>, AppError>
where
    T: LlmProvider + ClassifiedProvider + 'static,
{
    if !reliability.enabled {
        return Ok(base);
    }

    let wrapped = ReliableProvider::new(base, config_map::provider_reliability(reliability))?;
    Ok(Arc::new(wrapped))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use async_trait::async_trait;
    use futures::StreamExt;
    use jessica_config::ReliabilityConfig as CliReliabilityConfig;
    use jessica_core::llm::{LlmError, LlmEvent, LlmProvider, LlmStream};
    use jessica_core::tool::ToolSchema;
    use jessica_core::types::Message;
    use jessica_providers::{ClassifiedProvider, ClassifiedStream, ProviderFailure};

    use super::*;

    /// Concrete provider that distinguishes the legacy and classified paths.
    #[derive(Default)]
    struct DualProvider {
        legacy_calls: AtomicU32,
        classified_calls: AtomicU32,
    }

    #[async_trait]
    impl LlmProvider for DualProvider {
        async fn stream_chat(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
        ) -> Result<LlmStream, LlmError> {
            self.legacy_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Box::pin(futures::stream::iter(vec![
                LlmEvent::TextDelta {
                    text: "legacy".to_owned(),
                },
                LlmEvent::Done { usage: None },
            ])))
        }
    }

    #[async_trait]
    impl ClassifiedProvider for DualProvider {
        async fn stream_chat_classified(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
        ) -> Result<ClassifiedStream, ProviderFailure> {
            self.classified_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Box::pin(futures::stream::iter(vec![
                Ok(LlmEvent::TextDelta {
                    text: "classified".to_owned(),
                }),
                Ok(LlmEvent::Done { usage: None }),
            ])))
        }
    }
    #[test]
    fn provider_selection_defaults_to_openai_when_unset() {
        assert_eq!(
            ProviderKind::from_env_value(None).expect("unset selection must parse"),
            ProviderKind::OpenAi
        );
        assert_eq!(
            ProviderKind::from_env_value(Some("openai")).expect("explicit selection must parse"),
            ProviderKind::OpenAi
        );
    }

    #[test]
    fn provider_selection_accepts_anthropic_case_insensitively() {
        assert_eq!(
            ProviderKind::from_env_value(Some(" Anthropic ")).expect("selection must parse"),
            ProviderKind::Anthropic
        );
    }

    #[test]
    fn provider_selection_rejects_unknown_names() {
        let error = ProviderKind::from_env_value(Some("gemini"))
            .expect_err("unsupported providers must be rejected");
        let message = error.to_string();
        assert!(message.contains("JESSICA_PROVIDER"));
        assert!(message.contains("gemini"));
    }

    #[tokio::test]
    async fn disabled_reliability_returns_the_base_provider_without_wrapping() {
        let base = Arc::new(DualProvider::default());
        let observer = Arc::clone(&base);
        let reliability = CliReliabilityConfig {
            enabled: false,
            ..CliReliabilityConfig::default()
        };

        let provider = assemble_provider(base, &reliability).expect("assembly should succeed");
        let events = provider
            .stream_chat(&[Message::user("hello")], &[])
            .await
            .expect("base provider should stream")
            .collect::<Vec<_>>()
            .await;

        assert_eq!(
            events,
            vec![
                LlmEvent::TextDelta {
                    text: "legacy".to_owned()
                },
                LlmEvent::Done { usage: None },
            ]
        );
        assert_eq!(observer.legacy_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            observer.classified_calls.load(Ordering::SeqCst),
            0,
            "disabled reliability must not route through ClassifiedProvider"
        );
    }

    #[tokio::test]
    async fn enabled_reliability_wraps_the_base_provider_once() {
        let base = Arc::new(DualProvider::default());
        let observer = Arc::clone(&base);
        let reliability = CliReliabilityConfig {
            enabled: true,
            max_attempts: 1,
            ..CliReliabilityConfig::default()
        };

        let provider = assemble_provider(base, &reliability).expect("assembly should succeed");
        let events = provider
            .stream_chat(&[Message::user("hello")], &[])
            .await
            .expect("wrapped provider should stream")
            .collect::<Vec<_>>()
            .await;

        assert_eq!(
            events,
            vec![
                LlmEvent::TextDelta {
                    text: "classified".to_owned()
                },
                LlmEvent::Done { usage: None },
            ]
        );
        assert_eq!(observer.classified_calls.load(Ordering::SeqCst), 1);
        assert_eq!(observer.legacy_calls.load(Ordering::SeqCst), 0);
    }
}
