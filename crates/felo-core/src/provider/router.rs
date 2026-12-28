use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use super::{ModelProvider, ModelRequest, ModelStream};
use crate::ProviderError;

/// Routes model requests to configured endpoints by name.
#[derive(Default)]
pub struct ModelProviderRouter {
    providers: BTreeMap<String, Arc<dyn ModelProvider>>,
}

impl ModelProviderRouter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an endpoint, replacing any previous registration with the same name.
    pub fn register(
        &mut self,
        name: impl Into<String>,
        provider: Arc<dyn ModelProvider>,
    ) -> &mut Self {
        self.providers.insert(name.into(), provider);
        self
    }

    pub fn with_provider(
        mut self,
        name: impl Into<String>,
        provider: Arc<dyn ModelProvider>,
    ) -> Self {
        self.register(name, provider);
        self
    }
}

#[async_trait]
impl ModelProvider for ModelProviderRouter {
    fn supports_provider(&self, provider: &str) -> bool {
        self.providers.contains_key(provider)
    }

    async fn stream(
        &self,
        request: ModelRequest,
        cancel: CancellationToken,
    ) -> Result<ModelStream, ProviderError> {
        let provider = self.providers.get(&request.provider).ok_or_else(|| {
            ProviderError::Protocol(format!("unsupported provider: {}", request.provider))
        })?;
        provider.stream(request, cancel).await
    }
}
