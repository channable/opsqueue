use pyo3::{
    create_exception,
    exceptions::{PyException, PyStopAsyncIteration},
    prelude::*,
    types::PyIterator,
};
use std::time::TryFromFloatSecsError;
use std::{future::IntoFuture, sync::Arc, time::Duration};

use crate::{
    async_util,
    common::{
        InitialSubmissionStatus, SubmissionId, SubmissionStatus, run_unless_interrupted,
        start_runtime,
    },
    errors::{self, CError, CPyResult, FatalPythonException},
};
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use opsqueue::common::chunk::ChunkIndex;
use opsqueue::{
    E,
    common::errors::E::{self, L, R},
    common::errors::{SubmissionNotCancellable, SubmissionNotFound, TooManyMatchingSubmissions},
    common::{StrategicMetadataMap, chunk, submission},
    object_store::{ChunkRetrievalError, ChunkType, ChunksStorageError, NewObjectStoreClientError},
    producer::ChunkContents,
    producer::client::{Client as ActualClient, InternalProducerClientError},
    tracing::CarrierMap,
};
use tokio::time::error::Elapsed;
use ux::u63;

create_exception!(opsqueue_internal, ProducerClientError, PyException);

const SUBMISSION_POLLING_INTERVAL: Duration = Duration::from_secs(5);

// NOTE: ProducerClient is reasonably cheap to clone, as most of its fields are behind Arcs.
#[pyclass(from_py_object, module = "opsqueue")]
#[derive(Debug, Clone)]
pub struct ProducerClient {
    client: ActualClient,
    object_store_client: opsqueue::object_store::ObjectStoreClient,
    runtime: Arc<tokio::runtime::Runtime>,
}

#[pymethods]
impl ProducerClient {
    /// Create a new client instance.
    ///
    /// :param address: The HTTP address where the opsqueue instance is running.
    ///
    /// :param `object_store_url`: The URL used to upload/download objects from e.g. GCS.
    ///   use `file:///tmp/my/local/path` to use a local file when running small examples in development.
    ///   use `gs://bucket-name/path/inside/bucket` to connect to GCS in production.
    ///   Supports the formats listed here: <https://docs.rs/object_store/0.11.1/object_store/enum.ObjectStoreScheme.html#method.parse>
    /// :param `object_store_options`: A list of key-value strings as extra options for the chosen object store.
    ///        For example, for GCS, see <https://docs.rs/object_store/0.11.2/object_store/gcp/enum.GoogleConfigKey.html#variants>
    ///
    /// # Errors
    ///
    /// Returns an error if object store client initialization fails.
    #[new]
    #[pyo3(signature = (address, object_store_url, object_store_options=vec![]))]
    pub fn new(
        address: &str,
        object_store_url: &str,
        object_store_options: Vec<(String, String)>,
    ) -> CPyResult<Self, NewObjectStoreClientError> {
        tracing::info!(
            "Initializing Opsqueue ProducerClient (Opsqueue version: {})",
            opsqueue::version_info()
        );
        let runtime = start_runtime();
        let client = ActualClient::new(address);
        let object_store_client =
            opsqueue::object_store::ObjectStoreClient::new(object_store_url, object_store_options)?;

        tracing::info!("Opsqueue ProducerClient initialized");

        Ok(ProducerClient {
            client,
            object_store_client,
            runtime,
        })
    }

    #[must_use]
    pub fn __repr__(&self) -> String {
        format!(
            "<opsqueue_producer.ProducerClient(address={:?}, object_store_url={:?})>",
            self.client.base_url(),
            self.object_store_client.url()
        )
    }

    /// Return the Opsqueue server's version information
    ///
    /// # Errors
    ///
    /// Returns an error if contacting the server fails.
    pub fn server_version(
        &self,
        py: Python<'_>,
    ) -> CPyResult<String, E<FatalPythonException, InternalProducerClientError>> {
        py.detach(|| {
            self.block_unless_interrupted(async {
                self.client.server_version().await.map_err(|e| CError(R(e)))
            })
        })
    }

    /// Counts the number of ongoing submissions in the queue.
    ///
    /// Completed and failed submissions are not included in the count.
    ///
    /// # Errors
    ///
    /// Returns an error if contacting the server fails.
    pub fn count_submissions(
        &self,
        py: Python<'_>,
    ) -> CPyResult<u32, E<FatalPythonException, InternalProducerClientError>> {
        py.detach(|| {
            self.block_unless_interrupted(async {
                self.client
                    .count_submissions()
                    .await
                    .map_err(|e| CError(R(e)))
            })
        })
    }

    /// Cancel a submission.
    ///
    /// Will return an error if the submission is already complete, failed, or
    /// cancelled, or if the submission could not be found.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission cannot be cancelled or if the request fails.
    #[allow(clippy::result_large_err, clippy::type_complexity)]
    #[pyo3(signature = (id))]
    pub fn cancel_submission(
        &self,
        py: Python<'_>,
        id: SubmissionId,
    ) -> CPyResult<
        (),
        E![
            FatalPythonException,
            SubmissionNotFound,
            SubmissionNotCancellable,
            InternalProducerClientError
        ],
    > {
        py.detach(|| {
            self.block_unless_interrupted(async {
                self.client
                    .cancel_submission(id.into())
                    .await
                    .map_err(|e| CError(R(e)))
            })
        })
    }

    /// Unpause a paused submission, making it available to consumers.
    ///
    /// Will return an error if the submission is not currently paused.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission is not found or if an internal client error occurs.
    #[allow(clippy::result_large_err, clippy::type_complexity)]
    #[pyo3(signature = (id))]
    pub fn unpause_submission(
        &self,
        py: Python<'_>,
        id: SubmissionId,
    ) -> CPyResult<
        (),
        E![
            FatalPythonException,
            SubmissionNotFound,
            InternalProducerClientError
        ],
    > {
        py.detach(|| {
            self.block_unless_interrupted(async {
                self.client
                    .unpause_submission(id.into())
                    .await
                    .map_err(|e| CError(R(e)))
            })
        })
    }

    /// Retrieve the status (in progress, completed or failed) of a specific submission.
    ///
    /// The returned `SubmissionStatus` object also includes the number of chunks finished so far,
    /// when the submission was started/completed/failed, etc.
    ///
    /// This call does _not_ fetch the submission's chunk contents on its own.
    ///
    /// # Errors
    ///
    /// Returns an error if contacting the server fails.
    #[pyo3(signature = (id))]
    pub fn get_submission_status(
        &self,
        py: Python<'_>,
        id: SubmissionId,
    ) -> CPyResult<Option<SubmissionStatus>, E<FatalPythonException, InternalProducerClientError>>
    {
        py.detach(|| {
            self.block_unless_interrupted(async {
                self.client
                    .get_submission(id.into())
                    .await
                    .map_err(|e| CError(R(e)))
            })
            .map(|opt| opt.map(Into::into))
            // .map_err(|e| ProducerClientError::new_err(e.to_string()))
        })
    }

    /// Attempts to find the submission ID if only the prefix of the submission
    /// (AKA the path at which the submission's chunks are stored in the object store)
    /// is known.
    ///
    /// # Errors
    ///
    /// Returns an error if contacting the server fails.
    #[pyo3(signature = (prefix))]
    pub fn lookup_submission_id_by_prefix(
        &self,
        py: Python<'_>,
        prefix: &str,
    ) -> CPyResult<Option<SubmissionId>, E<FatalPythonException, InternalProducerClientError>> {
        py.detach(|| {
            self.block_unless_interrupted(async {
                self.client
                    .lookup_submission_id_by_prefix(prefix)
                    .await
                    .map(|opt| opt.map(Into::into))
                    .map_err(|e| CError(R(e)))
            })
        })
    }

    /// Attempts to find the IDs of submission matching ALL key-values pairs of
    /// the given strategic metadata.
    ///
    /// # Errors
    ///
    /// Returns an error if too many submissions match or if the request fails.
    #[allow(clippy::needless_pass_by_value)]
    #[pyo3(signature = (strategic_metadata))]
    pub fn lookup_submission_ids_by_strategic_metadata(
        &self,
        py: Python<'_>,
        strategic_metadata: StrategicMetadataMap,
    ) -> CPyResult<
        Vec<SubmissionId>,
        E![
            FatalPythonException,
            TooManyMatchingSubmissions,
            InternalProducerClientError
        ],
    > {
        py.detach(|| {
            self.block_unless_interrupted(async {
                self.client
                    .lookup_submission_ids_by_strategic_metadata(&strategic_metadata)
                    .await
                    .map(|res| res.into_iter().map(Into::into).collect())
                    .map_err(|e| CError(R(e)))
            })
        })
    }

    /// Directly inserts a submission without sending the chunks to GCS
    /// (but immediately embedding them in the DB).
    /// NOTE: This does not support `StrategicMetadata` currently
    ///
    /// # Errors
    ///
    /// Returns an error if submission insertion fails.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (chunk_contents, metadata=None, strategic_metadata=None, chunk_size=None, otel_trace_carrier=CarrierMap::default(), initial_status=InitialSubmissionStatus::default())
    )]
    pub fn insert_submission_direct(
        &self,
        py: Python<'_>,
        chunk_contents: Vec<chunk::Content>,
        metadata: Option<submission::Metadata>,
        strategic_metadata: Option<StrategicMetadataMap>,
        chunk_size: Option<u64>,
        otel_trace_carrier: CarrierMap,
        initial_status: InitialSubmissionStatus,
    ) -> CPyResult<SubmissionId, E<FatalPythonException, InternalProducerClientError>> {
        py.detach(|| {
            let submission = opsqueue::producer::InsertSubmission {
                chunk_size: chunk_size.map(|n| chunk::ChunkSize(n.cast_signed())),
                chunk_contents: ChunkContents::Direct {
                    contents: chunk_contents,
                },
                metadata,
                strategic_metadata: strategic_metadata.unwrap_or_default(),
                initial_status: initial_status.into(),
            };
            self.block_unless_interrupted(async move {
                self.client
                    .insert_submission(&submission, &otel_trace_carrier)
                    .await
                    .map_err(|e| R(e).into())
            })
            .map(Into::into)
        })
    }

    /// Insert submission chunks via object storage.
    ///
    /// Returns the prefix and the chunk count.
    ///
    /// # Errors
    ///
    /// Returns an error if chunk upload fails.
    #[pyo3(signature = (chunk_contents, prefix=None))]
    pub fn store_chunks(
        &self,
        py: Python<'_>,
        chunk_contents: Py<PyIterator>,
        prefix: Option<String>,
    ) -> CPyResult<(String, u64), E![FatalPythonException, ChunksStorageError]> {
        // We don't need the GIL to upload to GCS, `store_chunks_inner` will reacquire the GIL to
        // consume the PyIterator as needed.
        py.detach(|| {
            let (prefix, chunk_count) = self.store_chunks_inner(chunk_contents, prefix)?;
            Ok((prefix, chunk_count.into()))
        })
    }

    /// Insert submission chunks via object storage and enqueue the submission.
    ///
    /// # Errors
    ///
    /// Returns an error if chunk upload or submission insertion fails.
    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    #[pyo3(signature = (chunk_contents, metadata=None, strategic_metadata=None, chunk_size=None, otel_trace_carrier=CarrierMap::default(), initial_status=InitialSubmissionStatus::default())
    )]
    pub fn insert_submission_chunks(
        &self,
        py: Python<'_>,
        chunk_contents: Py<PyIterator>,
        metadata: Option<submission::Metadata>,
        strategic_metadata: Option<StrategicMetadataMap>,
        chunk_size: Option<i64>,
        otel_trace_carrier: CarrierMap,
        initial_status: InitialSubmissionStatus,
    ) -> CPyResult<
        SubmissionId,
        E![
            FatalPythonException,
            ChunksStorageError,
            InternalProducerClientError,
        ],
    > {
        // We don't need the GIL to upload to GCS or insert the submission, `store_chunks_inner`
        // will reacquire the GIL to consume the PyIterator as needed.
        py.detach(|| {
            let (prefix, chunk_count ) = self
                .store_chunks_inner(chunk_contents, None)
                .map_err(|err| match err.0 {
                L(e) => CError(L(e)),
                R(e) => CError(R(L(e))),
            })?;
            let chunk_count = ChunkIndex::from(chunk_count);

            self.block_unless_interrupted(async move {
                let submission = opsqueue::producer::InsertSubmission {
                    chunk_size: chunk_size.map(chunk::ChunkSize),
                    chunk_contents: ChunkContents::SeeObjectStorage {
                        prefix: prefix.clone(),
                        count: chunk_count,
                    },
                    metadata,
                    strategic_metadata: strategic_metadata.unwrap_or_default(),
                    initial_status: initial_status.into(),
                };
                self.client
                    .insert_submission(&submission, &otel_trace_carrier)
                    .await
                    .map(|submission_id| {
                        tracing::debug!("Submitting finished; Submission ID {submission_id} assigned to subfolder {prefix}");
                        submission_id.into()
                    })
                    .map_err(|e| R(R(e)).into())
            })
        })
    }

    /// Try streaming completed submission chunks without waiting.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission is incomplete/failed or if the request fails.
    #[allow(clippy::result_large_err, clippy::type_complexity)]
    #[pyo3(signature = (id))]
    pub fn try_stream_completed_submission_chunks(
        &self,
        py: Python<'_>,
        id: SubmissionId,
    ) -> CPyResult<
        PyChunksIter,
        E![
            FatalPythonException,
            SubmissionNotCompletedYetError,
            errors::SubmissionFailed,
            InternalProducerClientError,
        ],
    > {
        py.detach(|| {
            self.block_unless_interrupted(async move {
                match self
                    .maybe_stream_completed_submission(id)
                    .await
                    .map_err(|CError(e)| CError(R(R(e))))?
                {
                    None => Err(CError(R(L(SubmissionNotCompletedYetError(id)))))?,
                    Some(py_iter) => Ok(py_iter),
                }
            })
        })
    }

    /// Blocks (and short-polls) until the submission is completed.
    ///
    /// We start with a small short-polling interval
    /// to reduce the latency of tiny submissions.
    /// This interval is then doubled for each subsequent poll,
    /// until we check every few seconds.
    ///
    /// # Errors
    ///
    /// Returns an error if polling or output streaming fails.
    #[allow(clippy::result_large_err, clippy::type_complexity)]
    #[pyo3(signature = (submission_id, timeout=None))]
    pub fn blocking_stream_completed_submission_chunks(
        &self,
        py: Python<'_>,
        submission_id: SubmissionId,
        timeout: Option<f64>,
    ) -> CPyResult<
        PyChunksIter,
        E![
            FatalPythonException,
            TryFromFloatSecsError,
            Elapsed,
            errors::SubmissionFailed,
            InternalProducerClientError
        ],
    > {
        py.detach(|| {
            self.block_unless_interrupted(async move {
                let fut = self.stream_completed_submission_chunks(submission_id);
                match timeout {
                    Some(duration) => {
                        let duration = Duration::try_from_secs_f64(duration)
                            .map_err(|err| CError(R(L(err))))?;
                        tokio::time::timeout(duration, fut)
                            .await
                            .map_err(|err| CError(R(R(L(err)))))
                            .and_then(|err| {
                                err.map_err(|err| match err.0 {
                                    L(err) => CError(L(err)),
                                    R(err) => CError(R(R(R(err)))),
                                })
                            })
                    }
                    None => fut.await.map_err(|err| match err.0 {
                        L(err) => CError(L(err)),
                        R(err) => CError(R(R(R(err)))),
                    }),
                }
            })
        })
    }

    /// Return an awaitable that resolves to an async iterator of output chunks.
    ///
    /// # Errors
    ///
    /// Returns a Python error if creating the awaitable fails.
    #[pyo3(signature = (submission_id))]
    pub fn async_stream_completed_submission_chunks<'p>(
        &self,
        py: Python<'p>,
        submission_id: SubmissionId,
    ) -> PyResult<Bound<'p, PyAny>> {
        let me = self.clone();
        let _tokio_active_runtime_guard = me.runtime.enter();
        async_util::future_into_py(
            py,
            async_util::async_detach(Box::pin(async move {
                match me.stream_completed_submission_chunks(submission_id).await {
                    Ok(iter) => {
                        let async_iter = PyChunksAsyncIter::from(iter);
                        Ok(async_iter)
                    }
                    Err(e) => PyResult::Err(e.into()),
                }
            })),
        )
    }
}

#[derive(thiserror::Error, Debug)]
#[error("The submission with ID {0:?} is not completed yet. ")]
pub struct SubmissionNotCompletedYetError(pub SubmissionId);

// What follows are internal helper functions
// that are not available from Python
impl ProducerClient {
    fn block_unless_interrupted<T, E>(
        &self,
        future: impl IntoFuture<Output = Result<T, E>>,
    ) -> Result<T, E>
    where
        E: From<FatalPythonException>,
    {
        self.runtime.block_on(run_unless_interrupted(future))
    }

    #[allow(clippy::result_large_err)]
    async fn stream_completed_submission_chunks(
        &self,
        submission_id: SubmissionId,
    ) -> CPyResult<
        PyChunksIter,
        E![
            FatalPythonException,
            errors::SubmissionFailed,
            InternalProducerClientError
        ],
    > {
        let mut interval = Duration::from_millis(10);
        loop {
            if let Some(py_stream) = self
                .maybe_stream_completed_submission(submission_id)
                .await
                .map_err(|CError(e)| CError(R(e)))?
            {
                return Ok(py_stream);
            }
            tracing::info!(
                "Submission {} not completed yet. Sleeping for {interval:?}...",
                submission_id.id
            );
            tokio::time::sleep(interval).await;
            if interval < SUBMISSION_POLLING_INTERVAL {
                interval *= 2;
                interval = interval.min(SUBMISSION_POLLING_INTERVAL);
            }
        }
    }

    #[allow(clippy::result_large_err)]
    async fn maybe_stream_completed_submission(
        &self,
        id: SubmissionId,
    ) -> CPyResult<
        Option<PyChunksIter>,
        E![crate::errors::SubmissionFailed, InternalProducerClientError],
    > {
        match self.client.get_submission(id.into()).await.map_err(R)? {
            Some(submission::SubmissionStatus::Completed(submission)) => {
                tracing::debug!(
                    "Submission {} completed! Streaming result-chunks from object store",
                    id.id
                );
                let prefix = submission.prefix.unwrap_or_default();
                let py_chunks_iter =
                    PyChunksIter::new(self, prefix, submission.chunks_total.into());

                Ok(Some(py_chunks_iter))
            }
            Some(submission::SubmissionStatus::Failed(submission, chunk)) => {
                let chunk_failed = crate::common::ChunkFailed::from_internal(chunk, &submission);
                let submission_failed = submission.into();
                Err(CError(L(crate::errors::SubmissionFailed(
                    submission_failed,
                    chunk_failed,
                ))))
            }
            _ => Ok(None),
        }
    }

    fn store_chunks_inner(
        &self,
        chunk_contents: Py<PyIterator>,
        prefix: Option<String>,
    ) -> CPyResult<(String, u63), E![FatalPythonException, ChunksStorageError]> {
        let prefix = prefix.unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
        tracing::debug!("Uploading submission chunks to object store subfolder {prefix}...");
        let chunk_count = self.block_unless_interrupted(async {
            let chunk_contents = std::iter::from_fn(move || {
                // We need the GIL for producing the next item of the Python iterator.
                Python::attach(|py| {
                    chunk_contents
                        .bind(py)
                        .clone()
                        .next()
                        .map(|item| item.and_then(|item| item.extract()).map_err(Into::into))
                })
            });
            let stream = futures::stream::iter(chunk_contents);
            self.object_store_client
                .store_chunks(&prefix, ChunkType::Input, stream)
                .await
                .map_err(|e| CError(R(e)))
        })?;
        tracing::debug!(
            "Finished uploading to object store. {prefix} contains {chunk_count} chunks"
        );
        Ok((prefix, chunk_count))
    }
}

pub type ChunksStream = BoxStream<'static, CPyResult<Vec<u8>, ChunkRetrievalError>>;

#[pyclass(module = "opsqueue")]
pub struct PyChunksIter {
    stream: Arc<tokio::sync::Mutex<ChunksStream>>,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl PyChunksIter {
    pub(crate) fn new(client: &ProducerClient, prefix: String, chunks_total: u63) -> Self {
        let stream = client
            .object_store_client
            .retrieve_chunks(prefix, chunks_total, ChunkType::Output)
            .map_err(CError)
            .boxed();
        Self {
            stream: Arc::new(tokio::sync::Mutex::new(stream)),
            runtime: client.runtime.clone(),
        }
    }
}

#[pymethods]
impl PyChunksIter {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> Option<CPyResult<Vec<u8>, ChunkRetrievalError>> {
        // The only time we need the GIL is when turning the result back.
        // By unlocking here, we reduce the chance of deadlocks.
        py.detach(move || {
            let runtime = self.runtime.clone();
            let stream = self.stream.clone();
            runtime.block_on(async {
                // We lock the stream in a separate Tokio task
                // that explicitly runs on the runtime thread rather than on the main Python thread.
                // This reduces the possibility for deadlocks even further.
                tokio::task::spawn(async move { stream.lock().await.next().await })
                    .await
                    .expect("Top-level spawn to succeed")
            })
        })
    }

    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
}

#[pyclass(module = "opsqueue")]
pub struct PyChunksAsyncIter {
    stream: Arc<tokio::sync::Mutex<ChunksStream>>,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl From<PyChunksIter> for PyChunksAsyncIter {
    fn from(iter: PyChunksIter) -> Self {
        Self {
            stream: iter.stream,
            runtime: iter.runtime,
        }
    }
}

#[pymethods]
impl PyChunksAsyncIter {
    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.stream.clone();
        let _tokio_active_runtime_guard = self.runtime.enter();

        async_util::future_into_py(
            py,
            // The only time we need the GIL is when turning the result into Python datatypes.
            // By unlocking here, we reduce the chance of deadlocks.
            async_util::async_detach(Box::pin(async move {
                // We lock the stream in a separate Tokio task
                // that explicitly runs on the runtime thread rather than on the main Python thread.
                // This reduces the possibility for deadlocks even further.
                let res = tokio::task::spawn(async move { stream.lock().await.next().await })
                    .await
                    .expect("Top-level spawn to succeed");
                match res {
                    None => Err(PyStopAsyncIteration::new_err(())),
                    Some(Ok(val)) => Ok(Some(val)),
                    Some(Err(e)) => Err(e.into()),
                }
            })),
        )
    }
}
