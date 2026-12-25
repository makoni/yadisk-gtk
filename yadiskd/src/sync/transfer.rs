use std::{
    env, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use super::paths::PARTIAL_COPY_PREFIX;
use futures_util::StreamExt;
use md5::Context;
use reqwest::Client;
use thiserror::Error;
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;
use tokio_util::io::ReaderStream;
use tokio_util::sync::CancellationToken;
use url::Url;

#[derive(Debug, Error)]
pub enum TransferError {
    #[error("request failed: {}", yadisk_core::describe_request_error(.0))]
    Request(reqwest::Error),
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("invalid url: {0}")]
    Url(#[from] url::ParseError),
    #[error("concurrency limiter is closed")]
    ConcurrencyClosed,
    #[error("transfer stalled: no data for too long")]
    Stalled,
    #[error("transfer cancelled")]
    Cancelled,
    #[error("download integrity check failed: expected {expected_md5}, got {actual_md5}")]
    IntegrityMismatch {
        expected_md5: String,
        actual_md5: String,
    },
}

impl From<reqwest::Error> for TransferError {
    /// Whoever knows the address of a transfer can read or replace the file.
    fn from(err: reqwest::Error) -> Self {
        Self::Request(err.without_url())
    }
}

#[derive(Clone)]
pub struct TransferClient {
    http: Client,
    download_limit: Arc<Semaphore>,
    upload_limit: Arc<Semaphore>,
    idle_timeout: Duration,
}

#[derive(Debug, Clone, Copy)]
pub struct TransferConfig {
    pub download_concurrency: usize,
    pub upload_concurrency: usize,
    /// Longest time a transfer may go without moving any data.
    pub idle_timeout: Duration,
}

impl Default for TransferConfig {
    fn default() -> Self {
        Self {
            download_concurrency: read_limit("YADISK_DOWNLOAD_CONCURRENCY", 4),
            upload_concurrency: read_limit("YADISK_UPLOAD_CONCURRENCY", 2),
            idle_timeout: Duration::from_secs(120),
        }
    }
}

impl TransferClient {
    pub fn new() -> Self {
        Self::with_config(TransferConfig::default())
    }

    pub fn with_config(config: TransferConfig) -> Self {
        Self {
            http: Client::builder()
                .connect_timeout(Duration::from_secs(30))
                .build()
                .unwrap_or_default(),
            download_limit: Arc::new(Semaphore::new(config.download_concurrency.max(1))),
            upload_limit: Arc::new(Semaphore::new(config.upload_concurrency.max(1))),
            idle_timeout: config.idle_timeout,
        }
    }

    #[allow(dead_code)]
    pub async fn download_to_path(&self, href: &str, target: &Path) -> Result<(), TransferError> {
        self.download_to_path_checked(href, target, None).await
    }

    pub async fn download_to_path_checked(
        &self,
        href: &str,
        target: &Path,
        expected_md5: Option<&str>,
    ) -> Result<(), TransferError> {
        self.download_to_path_checked_cancellable(href, target, expected_md5, None)
            .await
    }

    pub async fn download_to_path_checked_cancellable(
        &self,
        href: &str,
        target: &Path,
        expected_md5: Option<&str>,
        cancel: Option<&CancellationToken>,
    ) -> Result<(), TransferError> {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(TransferError::Cancelled);
        }
        let _permit = self
            .download_limit
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| TransferError::ConcurrencyClosed)?;
        let url = Url::parse(href)?;
        let response = self
            .guard(cancel, self.http.get(url).send())
            .await??
            .error_for_status()?;

        if let Some(parent) = target.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let partial = partial_path(target);
        let mut file = tokio::fs::File::create(&partial).await?;
        let mut stream = response.bytes_stream();
        let mut md5 = expected_md5.map(|_| Context::new());

        loop {
            let chunk = match self.guard(cancel, stream.next()).await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                Err(err) => {
                    let _ = tokio::fs::remove_file(&partial).await;
                    return Err(err);
                }
            };
            let chunk = chunk?;
            file.write_all(&chunk).await?;
            if let Some(ctx) = md5.as_mut() {
                ctx.consume(&chunk);
            }
        }

        file.flush().await?;
        file.sync_all().await?;

        if let Some(expected_md5) = expected_md5 {
            let actual_md5 = format!("{:x}", md5.expect("md5 initialized").finalize());
            if actual_md5 != expected_md5.to_ascii_lowercase() {
                let _ = tokio::fs::remove_file(&partial).await;
                return Err(TransferError::IntegrityMismatch {
                    expected_md5: expected_md5.to_ascii_lowercase(),
                    actual_md5,
                });
            }
        }

        tokio::fs::rename(partial, target).await?;
        Ok(())
    }

    pub async fn upload_from_path(&self, href: &str, source: &Path) -> Result<(), TransferError> {
        self.upload_from_path_cancellable(href, source, None).await
    }

    pub async fn upload_from_path_cancellable(
        &self,
        href: &str,
        source: &Path,
        cancel: Option<&CancellationToken>,
    ) -> Result<(), TransferError> {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(TransferError::Cancelled);
        }
        let _permit = self
            .upload_limit
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| TransferError::ConcurrencyClosed)?;
        let url = Url::parse(href)?;
        let file = tokio::fs::File::open(source).await?;
        let last_progress = Arc::new(Mutex::new(Instant::now()));
        let progress = Arc::clone(&last_progress);
        let stream = ReaderStream::new(file).inspect(move |_| {
            *progress.lock().expect("progress mutex poisoned") = Instant::now();
        });
        let body = reqwest::Body::wrap_stream(stream);
        let stalled = async {
            loop {
                let idle = last_progress
                    .lock()
                    .expect("progress mutex poisoned")
                    .elapsed();
                let Some(left) = self.idle_timeout.checked_sub(idle) else {
                    return;
                };
                tokio::time::sleep(left.max(Duration::from_millis(1))).await;
            }
        };
        let cancelled = async {
            match cancel {
                Some(token) => token.cancelled().await,
                None => std::future::pending().await,
            }
        };
        let response = tokio::select! {
            _ = cancelled => return Err(TransferError::Cancelled),
            _ = stalled => return Err(TransferError::Stalled),
            response = self.http.put(url).body(body).send() => response?,
        };
        response.error_for_status()?;
        Ok(())
    }

    /// Waits for one step of a download, unless it is cancelled or takes too long.
    async fn guard<T>(
        &self,
        cancel: Option<&CancellationToken>,
        step: impl Future<Output = T>,
    ) -> Result<T, TransferError> {
        let cancelled = async {
            match cancel {
                Some(token) => token.cancelled().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = cancelled => Err(TransferError::Cancelled),
            _ = tokio::time::sleep(self.idle_timeout) => Err(TransferError::Stalled),
            value = step => Ok(value),
        }
    }

    #[allow(dead_code)]
    pub fn with_http(http: Client) -> Self {
        let config = TransferConfig::default();
        Self {
            http,
            download_limit: Arc::new(Semaphore::new(config.download_concurrency.max(1))),
            upload_limit: Arc::new(Semaphore::new(config.upload_concurrency.max(1))),
            idle_timeout: config.idle_timeout,
        }
    }

    #[allow(dead_code)]
    pub fn download_target_path(&self, root: &Path, remote_path: &str) -> PathBuf {
        root.join(remote_path.trim_start_matches('/'))
    }
}

impl Default for TransferClient {
    fn default() -> Self {
        Self::new()
    }
}

/// No name a user may have, and not longer than allowed for any file name.
fn partial_path(target: &Path) -> PathBuf {
    use std::os::unix::ffi::OsStrExt;
    let name = target.file_name().unwrap_or_default();
    let hash = md5::compute(name.as_bytes());
    target.with_file_name(format!("{PARTIAL_COPY_PREFIX}{hash:x}"))
}

fn read_limit(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;
    use wiremock::matchers::{body_bytes, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn downloads_file_to_target_path() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/file"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"hello"))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let target = dir.path().join("nested/out.txt");
        let client = TransferClient::new();

        client
            .download_to_path(&format!("{}/file", server.uri()), &target)
            .await
            .unwrap();

        assert_eq!(std::fs::read(target).unwrap(), b"hello");
    }

    #[tokio::test]
    async fn errors_do_not_contain_the_signed_link() {
        let server = MockServer::start().await;
        let dir = tempdir().unwrap();
        let file = dir.path().join("a");
        std::fs::write(&file, b"a").unwrap();
        let client = TransferClient::new();
        // Nobody listens on the second address.
        for base in [server.uri(), "http://127.0.0.1:1".to_string()] {
            let link = format!("{base}/secret-path?token=secret");
            for err in [
                client.download_to_path(&link, &file).await.unwrap_err(),
                client.upload_from_path(&link, &file).await.unwrap_err(),
            ] {
                let text = format!("{err} {err:?}");
                assert!(!text.contains("secret"), "{text}");
            }
        }
        let err = client
            .download_to_path("http://127.0.0.1:1/a", &file)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("refused"), "{err}");
    }

    #[tokio::test]
    async fn uploads_file_contents() {
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path("/upload"))
            .and(body_bytes(b"payload"))
            .respond_with(ResponseTemplate::new(201))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let source = dir.path().join("in.bin");
        std::fs::write(&source, b"payload").unwrap();

        let client = TransferClient::new();
        client
            .upload_from_path(&format!("{}/upload", server.uri()), &source)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn fails_when_md5_does_not_match() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/file"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"hello"))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let target = dir.path().join("bad.txt");
        let client = TransferClient::new();

        let err = client
            .download_to_path_checked(&format!("{}/file", server.uri()), &target, Some("deadbeef"))
            .await
            .expect_err("expected md5 mismatch");

        assert!(matches!(err, TransferError::IntegrityMismatch { .. }));
        assert!(!target.exists());
    }

    #[tokio::test]
    async fn silent_connections_do_not_hang_transfers() {
        // Accepts connections and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let href = format!("http://{}/file", listener.local_addr().unwrap());
        let dir = tempdir().unwrap();
        let file = dir.path().join("file.bin");
        std::fs::write(&file, b"payload").unwrap();
        let client = TransferClient::with_config(TransferConfig {
            idle_timeout: Duration::from_millis(200),
            ..TransferConfig::default()
        });

        let download = client
            .download_to_path(&href, &dir.path().join("out"))
            .await;
        assert!(matches!(download, Err(TransferError::Stalled)));
        let upload = client.upload_from_path(&href, &file).await;
        assert!(matches!(upload, Err(TransferError::Stalled)));
    }

    #[tokio::test]
    async fn upload_can_be_cancelled_before_start() {
        let server = MockServer::start().await;
        let dir = tempdir().unwrap();
        let source = dir.path().join("in.bin");
        std::fs::write(&source, b"payload").unwrap();
        let token = CancellationToken::new();
        token.cancel();

        let client = TransferClient::new();
        let err = client
            .upload_from_path_cancellable(
                &format!("{}/upload", server.uri()),
                &source,
                Some(&token),
            )
            .await
            .expect_err("expected cancellation");
        assert!(matches!(err, TransferError::Cancelled));
    }

    #[tokio::test]
    async fn download_can_be_cancelled_before_start() {
        let server = MockServer::start().await;
        let dir = tempdir().unwrap();
        let target = dir.path().join("out.bin");
        let token = CancellationToken::new();
        token.cancel();

        let client = TransferClient::new();
        let err = client
            .download_to_path_checked_cancellable(
                &format!("{}/file", server.uri()),
                &target,
                None,
                Some(&token),
            )
            .await
            .expect_err("expected cancellation");
        assert!(matches!(err, TransferError::Cancelled));
        assert!(!target.exists());
    }
}
