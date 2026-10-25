//! Typed Files upload foundation; not a durable attachment representation.
mod media;
mod types;
use crate::{ModelError, ModelResult};
pub(crate) use media::decode;
pub(crate) use types::UploadSourceGuard;
pub use types::*;

/// Upload through a required Files interface or an explicit optional capability.
pub async fn upload_file(
    api: UploadApi<'_>,
    options: UploadFileOptions,
) -> ModelResult<UploadFileResult> {
    let (data, mut cleanup) = types::UploadSourceGuard::wrap(options.data);
    let media_type = match options.media_type {
        Some(media_type) => media_type,
        None => media::infer(&data)?.to_owned(),
    };
    let files = match api {
        UploadApi::Files(files) => files,
        UploadApi::Provider(provider) => provider
            .files()
            .ok_or_else(|| ModelError::config("The provider does not support file uploads."))?,
    };
    let result = files
        .upload_file(UploadFileCall {
            data,
            media_type,
            filename: options.filename,
            headers: options.headers,
            provider_options: options.provider_options,
            abort: options.abort,
        })
        .await;
    if result.is_ok() {
        // A successful provider may legitimately retain the original input.
        cleanup.disarm();
    }
    result
}
