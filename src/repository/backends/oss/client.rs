use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use bytes::Bytes;
use futures::{stream, TryStreamExt};
use object_store_operator::{
    build_object_store_operator, credential_source_from_fields, detect_addressing_style,
    normalized_credential, run_with_refresh, AddressingStyle, CachedCredentialSource,
    CredentialFields, CredentialSource, CredentialSourceOptions, ObjectStoreOperatorConfig,
    ObjectStoreOperatorError, OperatorWithCredential,
};
use opendal::{Error as OpenDalError, ErrorKind as OpenDalErrorKind, Operator};
use overlaybd::backend::oss::upload_file_streaming;
use tokio::io::AsyncWriteExt;
use tokio::sync::RwLock;
use tracing::info;

use crate::cfg::{OssAddressingStyle, OssBackendConfig};
use crate::prometheus::MetricGuard;

/// Multipart part size for streaming file uploads. S3/OSS caps a multipart
/// upload at 10,000 parts, so this bounds the largest uploadable object
/// (~625 GiB at 64 MiB). Must be passed explicitly to opendal via
/// `writer_with().chunk()`: without it opendal falls back to the service's
/// minimum multipart part size (5 MiB), capping uploads at ~50 GiB.
///
/// Upload memory is bounded by `CHUNK_SIZE` and the upload concurrency, not by
/// the layer size. See `overlaybd::backend::oss::upload_file_streaming` for why.
/// Deliberately left as it was when the upload loop moved there: shrinking it
/// would also shrink the largest uploadable object.
const CHUNK_SIZE: usize = 64 * 1024 * 1024;
/// Default number of multipart parts uploaded concurrently per file. A single
/// sequential stream tops out at roughly 100 MB/s to the OSS internal
/// endpoint; concurrent parts multiply effective throughput.
pub(super) const UPLOAD_CONCURRENCY: usize = 8;
const OSS_OPERATION_DURATION: &str = "agentenv_snapshot_oss_operation_duration_seconds";
/// Maximum duration of a single non-retried delete attempt (GC sweeps).
const SINGLE_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(4);

/// An operator configuration and the operator last built from it.
#[derive(Clone, Debug)]
struct CachedOperator {
    config: ObjectStoreOperatorConfig,
    operator: Arc<RwLock<Option<OperatorWithCredential>>>,
}

impl CachedOperator {
    fn new(config: ObjectStoreOperatorConfig) -> Self {
        Self {
            config,
            operator: Arc::new(RwLock::new(None)),
        }
    }
}

/// SHA-256 digest and leading/trailing byte slices captured from one streamed OSS read.
pub(crate) struct StreamedObjectHash {
    pub(crate) size: u64,
    pub(crate) sha256: String,
    pub(crate) head: Bytes,
    pub(crate) tail: Bytes,
}

/// Thin wrapper around the OSS client used by the repository and resolver.
#[derive(Clone, Debug)]
pub(crate) struct OssClient {
    default_operator: CachedOperator,
    prefix: String,
    credentials: Arc<CachedCredentialSource>,
    /// Non-retried operator for GC deletion calls bounded by [`SINGLE_ATTEMPT_TIMEOUT`].
    single_attempt: CachedOperator,
    /// Multipart parts of one file upload in flight at once.
    upload_concurrency: usize,
}

impl OssClient {
    pub(crate) fn from_config(config: &OssBackendConfig) -> Result<Self> {
        let bucket = normalized_credential(Some(config.bucket.as_str()))
            .context("backend.oss.bucket cannot be empty")?
            .to_string();
        let endpoint = normalized_credential(Some(config.endpoint.as_str()))
            .context("backend.oss.endpoint cannot be empty")?
            .to_string();
        // Region is only consumed later by overlaybd global-config generation.
        // The runtime backend keeps the validation here so incomplete OSS config
        // still fails fast during backend construction.
        let region = normalized_credential(config.region.as_deref())
            .context("backend.oss.region is required")?
            .to_string();
        let prefix = config
            .prefix
            .as_deref()
            .map(str::trim)
            .unwrap_or("")
            .trim_matches('/')
            .to_string();
        let credential_source = credential_source_from_fields(
            CredentialFields {
                access_key_id: config.access_key_id.as_deref(),
                secret_access_key: config.access_key_secret.as_deref(),
                security_token: config.security_token.as_deref(),
                credential_process: config.credential_process.as_deref(),
            },
            CredentialSourceOptions {
                scope: "backend.oss",
                allow_anonymous: false,
                required_access_key_id_label: "backend.oss.access_key_id",
                required_secret_access_key_label: "backend.oss.access_key_secret",
            },
        )?;
        let addressing_style = config.addressing_style.map(|style| match style {
            OssAddressingStyle::Path => AddressingStyle::Path,
            OssAddressingStyle::Virtual => AddressingStyle::Virtual,
        });
        let upload_concurrency = config.upload_concurrency.unwrap_or(UPLOAD_CONCURRENCY);
        // Each part in flight holds a 64 MiB buffer and a connection to the
        // store, so 32 parts are about 2 GiB for one upload.
        anyhow::ensure!(
            (1..=32).contains(&upload_concurrency),
            "backend.oss.upload_concurrency must be from 1 to 32, got {upload_concurrency}"
        );
        Self::new(
            bucket,
            endpoint,
            region,
            prefix,
            credential_source,
            addressing_style,
        )
        .map(|client| client.with_upload_concurrency(upload_concurrency))
    }

    pub(crate) fn new(
        bucket: String,
        endpoint: String,
        region: String,
        prefix: String,
        credential_source: CredentialSource,
        addressing_override: Option<AddressingStyle>,
    ) -> Result<Self> {
        // Detection also validates the endpoint URL, so it always runs; an
        // explicit config override then wins over the detected style.
        let detected_style = detect_addressing_style(&endpoint, &bucket)?;
        let addressing_style = addressing_override.unwrap_or(detected_style);
        let operator_config = ObjectStoreOperatorConfig {
            addressing_style,
            bucket,
            endpoint,
            region,
            timeout: None,
            max_retries: None,
        };
        let single_attempt = CachedOperator::new(ObjectStoreOperatorConfig {
            timeout: Some(SINGLE_ATTEMPT_TIMEOUT),
            max_retries: Some(0),
            ..operator_config.clone()
        });
        Ok(Self {
            default_operator: CachedOperator::new(operator_config),
            prefix,
            credentials: Arc::new(CachedCredentialSource::new(credential_source)),
            single_attempt,
            upload_concurrency: UPLOAD_CONCURRENCY,
        })
    }

    pub(crate) fn with_upload_concurrency(mut self, upload_concurrency: usize) -> Self {
        self.upload_concurrency = upload_concurrency;
        self
    }

    #[cfg(test)]
    pub(super) fn upload_concurrency(&self) -> usize {
        self.upload_concurrency
    }
    fn full_key(&self, key: &str) -> String {
        if self.prefix.is_empty() {
            key.to_string()
        } else {
            format!("{}/{}", self.prefix, key)
        }
    }

    fn strip_prefix_keys(&self, keys: Vec<String>) -> Vec<String> {
        if self.prefix.is_empty() {
            return keys;
        }
        let strip = format!("{}/", self.prefix);
        keys.into_iter()
            .map(|key| key.strip_prefix(&strip).unwrap_or(&key).to_string())
            .collect()
    }

    /// The `s3://` URL overlaybd reads an object or prefix from. overlaybd
    /// expects S3-compatible URLs, including for Alibaba OSS.
    pub(crate) fn object_url(&self, key: &str) -> String {
        format!(
            "s3://{}/{}",
            self.default_operator.config.bucket,
            self.full_key(key)
        )
    }

    /// Read a small object entirely into memory.
    pub(crate) async fn get_bytes(&self, key: &str) -> Result<Bytes> {
        let mut metric = MetricGuard::operation(OSS_OPERATION_DURATION, "get_bytes");
        let result = self
            .run_with_key(key, |operator, key| async move {
                operator.read(&key).await.map(|buffer| buffer.to_bytes())
            })
            .await
            .with_context(|| format!("oss get '{key}'"));
        metric.finish(&result);
        result
    }

    /// Read a byte range `[start, end)` from an object into memory.
    pub(crate) async fn get_range(&self, key: &str, range: std::ops::Range<u64>) -> Result<Bytes> {
        let mut metric = MetricGuard::operation(OSS_OPERATION_DURATION, "get_range");
        let result = self
            .run_with_key(key, move |operator, key| {
                let range = range.clone();
                async move {
                    operator
                        .read_with(&key)
                        .range(range)
                        .await
                        .map(|buffer| buffer.to_bytes())
                }
            })
            .await
            .with_context(|| format!("oss get range '{key}'"));
        metric.finish(&result);
        result
    }

    /// Stream an object directly into SHA-256 without writing a local file,
    /// retaining at most `head_len` leading bytes and `tail_len` trailing bytes.
    pub(crate) async fn stream_hash_with_edges(
        &self,
        key: &str,
        head_len: usize,
        tail_len: usize,
    ) -> Result<StreamedObjectHash> {
        let mut metric = MetricGuard::operation(OSS_OPERATION_DURATION, "stream_hash");
        let result = self
            .run_with_key(key, move |operator, key| async move {
                stream_object_hash(&operator, &key, head_len, tail_len).await
            })
            .await
            .with_context(|| format!("oss stream hash '{key}'"));
        metric.finish(&result);
        result
    }

    /// Download an object directly to a local file (atomic: temp + rename).
    pub(crate) async fn get_to_file(&self, key: &str, dest: &Path) -> Result<u64> {
        let mut metric = MetricGuard::operation(OSS_OPERATION_DURATION, "get_to_file");
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .with_context(|| format!("create cache dir '{}'", parent.display()))?;
        }

        let dest = dest.to_path_buf();
        let oss_key = self.full_key(key);
        let result = self
            .run_with_operator(|operator| {
                let dest = dest.clone();
                let oss_key = oss_key.clone();
                async move { download_object_to_file(&operator, &oss_key, &dest).await }
            })
            .await
            .with_context(|| format!("oss download '{key}'"));
        metric.finish(&result);
        result
    }

    /// Check whether an object exists.
    pub(crate) async fn exists(&self, key: &str) -> Result<bool> {
        let mut metric = MetricGuard::operation(OSS_OPERATION_DURATION, "exists");
        let result = self
            .run_with_key(
                key,
                |operator, key| async move { operator.exists(&key).await },
            )
            .await
            .with_context(|| format!("oss exists '{key}'"));
        metric.finish(&result);
        result
    }

    /// Return the byte size of an object, or `None` when absent.
    pub(crate) async fn stat_size(&self, key: &str) -> Result<Option<u64>> {
        let mut metric = MetricGuard::operation(OSS_OPERATION_DURATION, "stat");
        let result = self
            .run_with_key(key, |operator, key| async move {
                match operator.stat(&key).await {
                    Ok(metadata) => Ok(Some(metadata.content_length())),
                    Err(error) if error.kind() == OpenDalErrorKind::NotFound => Ok(None),
                    Err(error) => Err(error),
                }
            })
            .await
            .with_context(|| format!("oss stat '{key}'"));
        metric.finish(&result);
        result
    }

    /// List all files recursively under a prefix.
    async fn list_keys_recursive(&self, prefix: &str) -> Result<Vec<String>> {
        let keys = self
            .run_with_key(prefix, |operator, prefix| async move {
                let entries = operator.list_with(&prefix).recursive(true).await?;

                Ok(entries
                    .into_iter()
                    .filter(|entry| !entry.metadata().mode().is_dir())
                    .map(|entry| entry.path().to_string())
                    .collect())
            })
            .await
            .with_context(|| format!("oss list '{prefix}'"))?;

        Ok(self.strip_prefix_keys(keys))
    }

    /// Lists at most `limit` files after a repository-relative key.
    pub(crate) async fn list_keys_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        let full_prefix = self.full_key(prefix);
        let full_start_after = start_after.map(|key| self.full_key(key));
        let keys = self
            .run_with_operator(|operator| {
                let full_prefix = full_prefix.clone();
                let full_start_after = full_start_after.clone();
                async move {
                    let builder = operator
                        .lister_with(&full_prefix)
                        .recursive(true)
                        .limit(limit);
                    let mut lister = match full_start_after.as_deref() {
                        Some(key) => builder.start_after(key).await?,
                        None => builder.await?,
                    };
                    let mut keys = Vec::with_capacity(limit);
                    while keys.len() < limit {
                        let Some(entry) = lister.try_next().await? else {
                            break;
                        };
                        if !entry.metadata().mode().is_dir() {
                            keys.push(entry.path().to_string());
                        }
                    }
                    Ok(keys)
                }
            })
            .await
            .with_context(|| format!("oss list page '{prefix}'"))?;

        Ok(self.strip_prefix_keys(keys))
    }

    /// Write small data (catalog JSON, alias JSON, etc.).
    pub(crate) async fn put_bytes(
        &self,
        key: &str,
        data: impl Into<Bytes>,
        artifact: &'static str,
    ) -> Result<()> {
        let data = data.into();
        let size = data.len() as u64;
        let oss_key = self.full_key(key);
        let mut metric =
            MetricGuard::operation_artifact(OSS_OPERATION_DURATION, "put_bytes", artifact);
        let result = self
            .run_with_operator(|operator| {
                let data = data.clone();
                let oss_key = oss_key.clone();
                async move { operator.write(&oss_key, data).await.map(|_| ()) }
            })
            .await
            .with_context(|| format!("oss put '{key}'"));
        metric.finish(&result);
        if result.is_ok() {
            metrics::counter!(
                "agentenv_snapshot_oss_upload_bytes_total",
                "operation" => "put_bytes",
                "artifact" => artifact,
            )
            .increment(size);
        }
        result?;
        Ok(())
    }

    /// Upload a local file to OSS.
    pub(crate) async fn put_file(
        &self,
        key: &str,
        path: &Path,
        artifact: &'static str,
    ) -> Result<()> {
        let oss_key = self.full_key(key);
        let path = path.to_path_buf();
        let upload_concurrency = self.upload_concurrency;
        let mut metric =
            MetricGuard::operation_artifact(OSS_OPERATION_DURATION, "put_file", artifact);
        let start = Instant::now();
        let result: Result<u64> = async {
            let size = tokio::fs::metadata(&path)
                .await
                .with_context(|| format!("stat oss upload source file '{}'", path.display()))?
                .len();
            self.run_with_operator(|operator| {
                let oss_key = oss_key.clone();
                let path = path.clone();
                async move {
                    upload_file_streaming(
                        &operator,
                        &oss_key,
                        &path,
                        CHUNK_SIZE,
                        upload_concurrency,
                        None,
                    )
                    .await
                }
            })
            .await
            .with_context(|| format!("oss put file '{key}'"))?;
            Ok(size)
        }
        .await;
        metric.finish(&result);
        match result {
            Ok(size) => {
                metrics::counter!(
                    "agentenv_snapshot_oss_upload_bytes_total",
                    "operation" => "put_file",
                    "artifact" => artifact,
                )
                .increment(size);
                info!(
                    key = %oss_key,
                    artifact,
                    size_bytes = size,
                    // A u64, because the JSON log format writes a u128 as
                    // text, and text cannot be summed or averaged.
                    elapsed_ms = start.elapsed().as_millis() as u64,
                    "oss file uploaded"
                );
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    /// Delete a single object. Idempotent – missing objects are not errors.
    pub(crate) async fn delete(&self, key: &str) -> Result<()> {
        self.run_with_key(key, |operator, key| async move {
            match operator.delete(&key).await {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == OpenDalErrorKind::NotFound => Ok(()),
                Err(err) => Err(err),
            }
        })
        .await
        .with_context(|| format!("oss delete '{key}'"))
    }

    async fn delete_once(&self, key: &str) -> Result<()> {
        let operator = self.ensure_fresh_operator(&self.single_attempt).await?;
        match operator.operator().delete(&self.full_key(key)).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == OpenDalErrorKind::NotFound => Ok(()),
            Err(error) => Err(error).with_context(|| format!("oss delete '{key}'")),
        }
    }

    /// Batch-delete keys without retries (so delayed retries cannot outlive the call),
    /// falling back to per-key `delete_once` on batch error so healthy keys still succeed.
    pub(crate) async fn delete_batch_once(&self, keys: &[String]) -> Vec<Result<()>> {
        if keys.is_empty() {
            return Vec::new();
        }
        if let Ok(operator) = self.ensure_fresh_operator(&self.single_attempt).await {
            let full_keys: Vec<String> = keys.iter().map(|key| self.full_key(key)).collect();
            if operator.operator().delete_iter(full_keys).await.is_ok() {
                return (0..keys.len()).map(|_| Ok(())).collect();
            }
        }
        let mut results = Vec::with_capacity(keys.len());
        for key in keys {
            results.push(self.delete_once(key).await);
        }
        results
    }

    /// Delete all objects under a prefix.
    pub(crate) async fn delete_prefix(&self, prefix: &str) -> Result<()> {
        // `list_keys_recursive()` returns repository-relative keys with the
        // configured backend prefix stripped, while `delete()` expects that
        // same repository-relative form and re-applies the backend prefix.
        let keys = self.list_keys_recursive(prefix).await?;
        stream::iter(keys.into_iter().map(Ok::<_, anyhow::Error>))
            .try_for_each_concurrent(16, |key| async move { self.delete(&key).await })
            .await
    }

    pub(crate) fn is_not_found_error(error: &anyhow::Error) -> bool {
        error.chain().any(|cause| {
            if let Some(opendal_error) = cause.downcast_ref::<OpenDalError>() {
                return opendal_error.kind() == OpenDalErrorKind::NotFound;
            }
            if let Some(ObjectStoreOperatorError::OpenDal(opendal_error)) =
                cause.downcast_ref::<ObjectStoreOperatorError>()
            {
                return opendal_error.kind() == OpenDalErrorKind::NotFound;
            }
            false
        })
    }

    async fn run_with_key<T, F, Fut>(&self, key: &str, operation: F) -> Result<T>
    where
        F: Fn(Operator, String) -> Fut,
        Fut: std::future::Future<Output = opendal::Result<T>>,
    {
        let key = self.full_key(key);
        self.run_with_operator(|operator| {
            let key = key.clone();
            operation(operator, key)
        })
        .await
    }

    async fn run_with_operator<T, F, Fut>(&self, operation: F) -> Result<T>
    where
        F: Fn(Operator) -> Fut,
        Fut: std::future::Future<Output = opendal::Result<T>>,
    {
        // Centralizes one-shot operator construction plus credential-refresh
        // retry semantics so individual OSS operations don't each have to
        // reason about cached credentials and operator replacement.
        let current = self.ensure_fresh_operator(&self.default_operator).await?;
        let (value, refreshed) = run_with_refresh(
            &current,
            Some(self.credentials.as_ref()),
            &self.default_operator.config,
            operation,
        )
        .await
        .map_err(anyhow::Error::from)?;
        if let Some(refreshed) = refreshed {
            *self.default_operator.operator.write().await = Some(refreshed);
        }
        Ok(value)
    }

    async fn ensure_fresh_operator(
        &self,
        target: &CachedOperator,
    ) -> Result<OperatorWithCredential> {
        let credential = self.credentials.current().await?.ok_or_else(|| {
            anyhow::anyhow!("snapshot OSS client requires non-anonymous credentials")
        })?;

        {
            let cached = target.operator.read().await;
            if let Some(state) = cached.as_ref() {
                if state.credential() == Some(&credential) {
                    return Ok(state.clone());
                }
            }
        }

        let entry = OperatorWithCredential::new(
            build_object_store_operator(&target.config, Some(&credential))?,
            Some(credential),
        );
        *target.operator.write().await = Some(entry.clone());
        Ok(entry)
    }
}

async fn download_object_to_file(
    operator: &Operator,
    key: &str,
    dest: &Path,
) -> opendal::Result<u64> {
    // Keep the tempfile handle alive until the final rename so any early
    // return still benefits from `NamedTempFile`'s automatic cleanup.
    let tmp = tempfile::NamedTempFile::new_in(dest.parent().unwrap_or_else(|| Path::new(".")))
        .map_err(|err| io_error_to_opendal(err, "create temporary download file"))?;
    let tmp_path = tmp.path().to_path_buf();
    let std_file = tmp
        .reopen()
        .map_err(|err| io_error_to_opendal(err, "reopen temporary download file"))?;
    let mut file = tokio::fs::File::from_std(std_file);
    let mut size = 0_u64;
    let mut stream = operator.reader(key).await?.into_stream(..).await?;
    while let Some(buffer) = stream.try_next().await? {
        for chunk in buffer {
            size += chunk.len() as u64;
            file.write_all(chunk.as_ref())
                .await
                .map_err(|err| io_error_to_opendal(err, "write downloaded object chunk"))?;
        }
    }

    file.flush()
        .await
        .map_err(|err| io_error_to_opendal(err, "flush downloaded object file"))?;
    file.sync_all()
        .await
        .map_err(|err| io_error_to_opendal(err, "sync downloaded object file"))?;
    drop(file);
    tokio::fs::rename(&tmp_path, dest)
        .await
        .map_err(|err| io_error_to_opendal(err, "rename downloaded object into place"))?;

    Ok(size)
}

async fn stream_object_hash(
    operator: &Operator,
    key: &str,
    head_len: usize,
    tail_len: usize,
) -> opendal::Result<StreamedObjectHash> {
    let mut hasher = openssl::sha::Sha256::new();
    let mut size = 0_u64;
    let mut head = Vec::with_capacity(head_len);
    let mut tail = Vec::with_capacity(tail_len);
    let mut stream = operator.reader(key).await?.into_stream(..).await?;
    while let Some(buffer) = stream.try_next().await? {
        for chunk in buffer {
            let bytes = chunk.as_ref();
            if bytes.is_empty() {
                continue;
            }
            hasher.update(bytes);
            if head.len() < head_len {
                let need = (head_len - head.len()).min(bytes.len());
                head.extend_from_slice(&bytes[..need]);
            }
            if tail_len > 0 {
                if bytes.len() >= tail_len {
                    tail.clear();
                    tail.extend_from_slice(&bytes[bytes.len() - tail_len..]);
                } else {
                    let overflow = (tail.len() + bytes.len()).saturating_sub(tail_len);
                    if overflow > 0 {
                        tail.drain(..overflow);
                    }
                    tail.extend_from_slice(bytes);
                }
            }
            size += bytes.len() as u64;
        }
    }

    Ok(StreamedObjectHash {
        size,
        sha256: format!("sha256:{}", hex::encode(hasher.finish())),
        head: Bytes::from(head),
        tail: Bytes::from(tail),
    })
}

fn io_error_to_opendal(error: std::io::Error, message: &'static str) -> OpenDalError {
    OpenDalError::new(OpenDalErrorKind::Unexpected, message).set_source(error)
}

#[cfg(test)]
mod tests {
    use super::OssClient;
    use crate::cfg::OssBackendConfig;
    use object_store_operator::{AddressingStyle, CredentialSource};

    fn sample_config() -> OssBackendConfig {
        OssBackendConfig {
            endpoint: " https://oss-cn-hangzhou.aliyuncs.com ".to_string(),
            bucket: " demo-bucket ".to_string(),
            prefix: Some(" /snapshots/managed/ ".to_string()),
            credential_process: None,
            access_key_id: Some(" ak ".to_string()),
            access_key_secret: Some(" sk ".to_string()),
            security_token: Some(" token ".to_string()),
            region: Some(" cn-hangzhou ".to_string()),
            addressing_style: None,
            cache_max_size_gb: Some(8),
            upload_concurrency: None,
        }
    }

    #[test]
    fn from_config_reads_upload_concurrency_from_1_to_32() {
        let from_config = |upload_concurrency| {
            let config = OssBackendConfig {
                upload_concurrency,
                ..sample_config()
            };
            OssClient::from_config(&config)
        };
        assert_eq!(from_config(None).expect("default").upload_concurrency(), 8);
        assert_eq!(from_config(Some(1)).expect("1").upload_concurrency(), 1);
        assert_eq!(from_config(Some(32)).expect("32").upload_concurrency(), 32);
        for out_of_range in [0, 33] {
            let error = from_config(Some(out_of_range)).expect_err("out of range");
            let expected = format!("upload_concurrency must be from 1 to 32, got {out_of_range}");
            assert!(error.to_string().contains(&expected), "{error}");
        }
    }

    #[test]
    fn from_config_and_addressing_validation() {
        let client = OssClient::from_config(&sample_config()).expect("build client from config");
        assert_eq!(client.default_operator.config.bucket, "demo-bucket");
        assert_eq!(
            client.default_operator.config.endpoint,
            "https://oss-cn-hangzhou.aliyuncs.com"
        );
        assert_eq!(client.default_operator.config.region, "cn-hangzhou");
        assert_eq!(client.prefix, "snapshots/managed");

        let mut mixed = sample_config();
        mixed.credential_process = Some("echo creds".to_string());
        assert!(OssClient::from_config(&mixed)
            .unwrap_err()
            .to_string()
            .contains("credential_process cannot be combined"));

        let mut blank_region = sample_config();
        blank_region.region = Some(" ".to_string());
        assert!(OssClient::from_config(&blank_region)
            .unwrap_err()
            .to_string()
            .contains("backend.oss.region is required"));

        let detected = OssClient::new(
            "snapshots".to_string(),
            "https://t3.storage.dev".to_string(),
            "auto".to_string(),
            String::new(),
            CredentialSource::Anonymous,
            None,
        )
        .expect("detected style");
        assert_eq!(
            detected.default_operator.config.addressing_style,
            AddressingStyle::Path
        );
        let overridden = OssClient::new(
            "snapshots".to_string(),
            "https://t3.storage.dev".to_string(),
            "auto".to_string(),
            String::new(),
            CredentialSource::Anonymous,
            Some(AddressingStyle::Virtual),
        )
        .expect("override style");
        assert_eq!(
            overridden.default_operator.config.addressing_style,
            AddressingStyle::Virtual
        );
        assert!(OssClient::new(
            "snapshots".to_string(),
            "not a valid endpoint".to_string(),
            "auto".to_string(),
            String::new(),
            CredentialSource::Anonymous,
            Some(AddressingStyle::Virtual),
        )
        .is_err());
    }
}
