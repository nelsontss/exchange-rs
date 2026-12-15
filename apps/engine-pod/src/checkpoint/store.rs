//! Durable checkpoint storage backed by the `object_store` crate.

use std::sync::Arc;

use async_trait::async_trait;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};

use super::CheckpointError;
use super::CheckpointStore;

/// Checkpoint store bound to one symbol's object key.
pub(crate) struct ObjectStoreCheckpointStore {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
}

impl ObjectStoreCheckpointStore {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, path: ObjectPath) -> Self {
        Self { store, path }
    }
}

#[async_trait]
impl CheckpointStore for ObjectStoreCheckpointStore {
    async fn load(&self) -> Result<Option<Vec<u8>>, CheckpointError> {
        match self.store.get(&self.path).await {
            Ok(result) => {
                let bytes = result.bytes().await.map_err(store_error)?;
                Ok(Some(bytes.to_vec()))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(store_error(error)),
        }
    }

    async fn store(&self, bytes: Vec<u8>) -> Result<(), CheckpointError> {
        self.store
            .put(&self.path, bytes.into())
            .await
            .map(|_| ())
            .map_err(store_error)
    }
}

/// Builds an object store and base path from a URL such as `s3://bucket/prefix`
/// or `file:///tmp/checkpoints`, passing process environment options to the
/// builder.
pub(crate) fn object_store_from_url(
    url: &str,
) -> Result<(Arc<dyn ObjectStore>, ObjectPath), CheckpointError> {
    let parsed = url::Url::parse(url).map_err(|error| {
        CheckpointError::Storage(format!("invalid checkpoint store url {url}: {error}"))
    })?;
    let (store, path) =
        object_store::parse_url_opts(&parsed, std::env::vars()).map_err(|error| {
            CheckpointError::Storage(format!("open checkpoint store {url}: {error}"))
        })?;
    Ok((Arc::from(store), path))
}

fn store_error(error: object_store::Error) -> CheckpointError {
    CheckpointError::Storage(format!("checkpoint object store: {error}"))
}
