mod api;
mod download;
mod error;
mod folder;
mod list;
mod model;
mod rename;
mod transfer;
mod upload;

#[cfg(not(any(
    feature = "default-tls",
    feature = "native-tls",
    feature = "native-tls-vendored",
    feature = "rustls",
    feature = "rustls-no-provider",
)))]
compile_error!("enable exactly one TLS backend feature for libquarkpan");

#[cfg(any(
    all(feature = "default-tls", feature = "native-tls"),
    all(feature = "default-tls", feature = "native-tls-vendored"),
    all(feature = "default-tls", feature = "rustls"),
    all(feature = "default-tls", feature = "rustls-no-provider"),
    all(feature = "native-tls", feature = "native-tls-vendored"),
    all(feature = "native-tls", feature = "rustls"),
    all(feature = "native-tls", feature = "rustls-no-provider"),
    all(feature = "native-tls-vendored", feature = "rustls"),
    all(feature = "native-tls-vendored", feature = "rustls-no-provider"),
    all(feature = "rustls", feature = "rustls-no-provider"),
))]
compile_error!("enable only one TLS backend feature for libquarkpan");

pub use crate::download::{DownloadBuilder, DownloadRequest};
pub use crate::error::{QuarkPanError, Result};
pub use crate::folder::CreateFolderBuilder;
pub use crate::list::{ListBuilder, ListRequest};
pub use crate::model::{
    DownloadInfo, Fid, ListPage, QuarkEntry, UploadComplete, UploadPrepareResult, UploadResume,
    UploadResumeState, UploadSession,
};
pub use crate::rename::{RenameBuilder, RenameRequest};
pub use crate::transfer::{ProgressStream, TransferControl, TransferProgress};
pub use crate::upload::UploadBuilder;

use std::sync::Arc;

use api::{ApiClient, ApiConfig};
use dashmap::DashMap;

#[derive(Clone)]
pub struct QuarkPan {
    inner: Arc<QuarkPanInner>,
}

struct QuarkPanInner {
    api: ApiClient,
}

/// Returns the client builder preconfigured with Quark's required defaults.
///
/// Applications may add proxy, TLS or pool settings before calling `build`
/// and inject the resulting client with [`QuarkPanBuilder::http_client`].
pub fn http_client_builder() -> reqwest::ClientBuilder {
    ApiClient::client_builder()
}

impl QuarkPan {
    /// Creates a builder for constructing a [`QuarkPan`] client.
    pub fn builder() -> QuarkPanBuilder {
        QuarkPanBuilder::default()
    }

    /// Creates a builder for downloading by fid.
    pub fn download(&self) -> DownloadBuilder {
        DownloadBuilder::new(self.inner.clone())
    }

    /// Creates a builder for preparing a file upload.
    pub fn upload(&self) -> UploadBuilder {
        UploadBuilder::new(self.inner.clone())
    }

    /// Creates a builder for creating a folder in Quark Drive.
    pub fn create_folder(&self) -> CreateFolderBuilder {
        CreateFolderBuilder::new(self.inner.clone())
    }

    /// Creates a builder for listing entries by parent directory fid.
    pub fn list(&self) -> ListBuilder {
        ListBuilder::new(self.inner.clone())
    }

    /// Creates a builder for renaming an entry by fid.
    pub fn rename(&self) -> RenameBuilder {
        RenameBuilder::new(self.inner.clone())
    }

    /// Deletes one or more entries by fid.
    pub async fn delete<S>(&self, fids: &[S]) -> Result<()>
    where
        S: AsRef<str>,
    {
        self.inner.api.delete(fids).await
    }
}

#[derive(Default)]
pub struct QuarkPanBuilder {
    cookie: Option<String>,
    cookie_provider: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    http_client: Option<reqwest::Client>,
    http_client_provider: Option<Arc<dyn Fn() -> reqwest::Client + Send + Sync>>,
    api_base_url: Option<String>,
    oss_base_url: Option<String>,
}

impl QuarkPanBuilder {
    /// Sets the Quark cookie used for all authenticated requests.
    pub fn cookie(mut self, cookie: impl Into<String>) -> Self {
        self.cookie = Some(cookie.into());
        self
    }

    /// Supplies a fresh Cookie header for every request.
    ///
    /// Set-Cookie rotations returned by Quark are overlaid on the provider
    /// value until the provider itself publishes the rotated value.
    pub fn cookie_provider<F>(mut self, provider: F) -> Self
    where
        F: Fn() -> String + Send + Sync + 'static,
    {
        self.cookie_provider = Some(Arc::new(provider));
        self
    }

    /// Reuses an application-owned HTTP client.
    ///
    /// The injected client must already carry the browser User-Agent, Origin
    /// and Referer defaults expected by Quark's web API.
    pub fn http_client(mut self, client: reqwest::Client) -> Self {
        self.http_client = Some(client);
        self
    }

    /// Resolves the HTTP client for every request.
    ///
    /// This lets a long-running upload pick up an application-rebuilt client
    /// after a proxy or network change.
    pub fn http_client_provider<F>(mut self, provider: F) -> Self
    where
        F: Fn() -> reqwest::Client + Send + Sync + 'static,
    {
        self.http_client_provider = Some(Arc::new(provider));
        self
    }

    /// Overrides the default Quark Drive API base url.
    pub fn api_base_url(mut self, api_base_url: impl Into<String>) -> Self {
        self.api_base_url = Some(api_base_url.into());
        self
    }

    /// Overrides the OSS origin for local protocol tests.
    ///
    /// Production callers should leave this unset so object URLs come from
    /// the signed upload session returned by Quark.
    pub fn oss_base_url(mut self, oss_base_url: impl Into<String>) -> Self {
        self.oss_base_url = Some(oss_base_url.into());
        self
    }

    /// Prepares the final [`QuarkPan`] client.
    pub fn prepare(self) -> Result<QuarkPan> {
        let cookie = match (&self.cookie, &self.cookie_provider) {
            (Some(cookie), _) => cookie.clone(),
            (None, Some(provider)) => provider(),
            (None, None) => return Err(QuarkPanError::missing_field("cookie")),
        };
        let cookie_map = Arc::new(DashMap::new());
        if self.cookie_provider.is_none() {
            for pair in cookie.split(';') {
                if let Some((k, v)) = pair.trim().split_once('=') {
                    cookie_map.insert(k.trim().to_string(), v.trim().to_string());
                }
            }
        }
        if cookie.trim().is_empty() && self.cookie_provider.is_none() {
            return Err(QuarkPanError::invalid_argument(
                "cookie must contain at least one key=value pair",
            ));
        }
        let api_config = ApiConfig {
            api_base_url: self
                .api_base_url
                .unwrap_or_else(|| "https://drive.quark.cn".to_string()),
            oss_base_url: self.oss_base_url,
            cookie: cookie_map,
            cookie_provider: self.cookie_provider,
        };
        let api = match (self.http_client_provider, self.http_client) {
            (Some(provider), _) => ApiClient::with_client_provider(api_config, provider)?,
            (None, Some(client)) => ApiClient::with_client(api_config, Some(client))?,
            (None, None) => ApiClient::new(api_config)?,
        };
        Ok(QuarkPan {
            inner: Arc::new(QuarkPanInner { api }),
        })
    }
}
