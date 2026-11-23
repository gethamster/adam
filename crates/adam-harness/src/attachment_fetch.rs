//! Bounded public HTTPS fallback after an attachment's channel resolver declines it.

use std::collections::BTreeMap;
use std::time::Duration;

use adam_channel::adapter::FetchFileResult;
use adam_channel::attachment_error::EveAttachmentError;
use adam_channel::upload_policy::{UploadPolicy, default_upload_policy};
use adam_model::http::public_url::{
    PublicUrlNetwork, PublicUrlRequestOptions, request_public_url_with,
};
use bytes::Bytes;

const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_DOWNLOADS_PER_MESSAGE: usize = 10;

pub(crate) struct PublicDownloads {
    network: PublicUrlNetwork,
    started: usize,
    max_bytes: usize,
}

impl PublicDownloads {
    pub(crate) fn new(policy: Option<&UploadPolicy>, network: PublicUrlNetwork) -> Self {
        let max_bytes = match policy {
            Some(UploadPolicy::Disabled) => 0,
            Some(UploadPolicy::Config(config)) => config.max_bytes,
            None => default_upload_policy().max_bytes,
        };
        Self {
            network,
            started: 0,
            max_bytes: usize::try_from(max_bytes).unwrap_or(usize::MAX),
        }
    }

    pub(crate) async fn fetch(
        &mut self,
        url: &url::Url,
        adapter_kind: &str,
    ) -> Result<FetchFileResult, EveAttachmentError> {
        let refusal = |message| EveAttachmentError::resolver_threw(Some(adapter_kind), message);
        if url.scheme() != "https" {
            return Err(refusal("Only public https:// links can be downloaded."));
        }
        self.started += 1;
        if self.started > MAX_DOWNLOADS_PER_MESSAGE {
            return Err(refusal("At most 10 links can be downloaded per message."));
        }
        if self.max_bytes == 0 {
            return Err(refusal("This channel does not accept file uploads."));
        }
        let response = request_public_url_with(
            &self.network,
            url.as_str(),
            &PublicUrlRequestOptions {
                headers: BTreeMap::new(),
                max_response_size: self.max_bytes,
                timeout: DOWNLOAD_TIMEOUT,
                abort: None,
            },
        )
        .await
        .map_err(|cause| EveAttachmentError {
            cause: Some(Box::new(cause)),
            ..refusal("The link could not be downloaded.")
        })?;
        if !response.ok() {
            return Err(EveAttachmentError::resolver_threw(
                Some(adapter_kind),
                format!("The link returned HTTP {}.", response.status),
            ));
        }
        let media_type = response
            .header("content-type")
            .and_then(|header| header.split(';').next())
            .map(|value| value.trim().to_ascii_lowercase())
            .filter(|value| {
                !matches!(
                    value.as_str(),
                    "" | "application/octet-stream" | "binary/octet-stream"
                )
            });
        if media_type.as_deref() == Some("text/html") {
            return Err(refusal("The link returned a web page instead of a file."));
        }
        Ok(FetchFileResult {
            bytes: Bytes::from(response.body),
            filename: None,
            media_type,
        })
    }
}
