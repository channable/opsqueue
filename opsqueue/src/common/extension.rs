use crate::E;
use crate::common::errors::{DatabaseError, E, SubmissionNotCancellable, SubmissionNotFound};
use crate::common::submission::db::{
    cancel_submission, insert_submission_from_chunks, submission_status, unpause_submission,
};
use crate::common::submission::{SubmissionId, SubmissionStatus};
use crate::db;
use crate::db::{Connection, DBPools, True, WriterConnection};
use crate::producer::InsertSubmission;
use std::sync::Arc;

use async_trait::async_trait;
use axum::Router;
use tokio::sync::Notify;

#[async_trait]
pub trait Extension: Send + Sync {
    /// Returns whether the extension references the given submission.
    /// Used to e.g. check if old submissions can be deleted safely.
    async fn references_submission(
        &self,
        submission: SubmissionId,
        conn: &mut db::conn::Writer<db::conn::NoTransaction>,
    ) -> sqlx::Result<bool>;

    /// Allows the Extension to register HTTP handlers.
    /// Defaults to not registering anything.
    fn bind_router(&self, router: Router) -> Router {
        router
    }
}

#[derive(Debug, Clone)]
pub struct CoreApi {
    pool: DBPools,
    notify_on_insert: Arc<Notify>,
    submission_status_changed_tx: tokio::sync::broadcast::Sender<SubmissionId>,
}

/// Interface exposed by `OpsQueue` Core and made available to extensions to interact with database
/// tables which are the responsibility of `OpsQueue` core.
impl CoreApi {
    #[must_use]
    pub fn new(
        pool: DBPools,
        notify_on_insert: Arc<Notify>,
        submission_status_changed_tx: tokio::sync::broadcast::Sender<SubmissionId>,
    ) -> Self {
        Self {
            pool,
            notify_on_insert,
            submission_status_changed_tx,
        }
    }

    /// Get a `DBPools` instance that can be used to interact with the database.
    #[must_use]
    pub fn get_db_pools(&self) -> &DBPools {
        &self.pool
    }

    /// Subscribe to submission status change events.
    #[must_use]
    pub fn subscribe_submission_status_changes(
        &self,
    ) -> tokio::sync::broadcast::Receiver<SubmissionId> {
        self.submission_status_changed_tx.subscribe()
    }

    /// Schedule a submission status change event after the transaction commits.
    pub(crate) fn notify_submission_status_changed_on_commit(
        &self,
        id: SubmissionId,
        conn: &mut impl WriterConnection<Transaction = True>,
    ) {
        let submission_status_changed_tx = self.submission_status_changed_tx.clone();
        conn.on_commit(move || {
            let _ = submission_status_changed_tx.send(id);
        });
    }

    /// Creates a new submission using the same options as the producer API.
    ///
    /// # Errors
    ///
    /// Returns a database error if insertion fails.
    pub async fn insert_submission(
        &self,
        request: InsertSubmission,
        conn: impl WriterConnection,
    ) -> Result<SubmissionId, DatabaseError> {
        let InsertSubmission {
            chunk_contents,
            metadata,
            strategic_metadata,
            chunk_size,
            initial_status,
        } = request;
        let (prefix, chunks) = chunk_contents.into_parts();

        insert_submission_from_chunks(
            prefix,
            chunks,
            metadata,
            strategic_metadata,
            chunk_size.unwrap_or_default(),
            initial_status,
            conn,
            self.notify_on_insert.clone(),
        )
        .await
    }

    /// Unpauses the given submission.
    ///
    /// # Errors
    ///
    /// Returns a database error if the update fails, or `SubmissionNotFound` if the
    /// submission is not paused.
    pub async fn unpause_submission(
        &self,
        id: SubmissionId,
        conn: impl WriterConnection,
    ) -> Result<(), E<DatabaseError, SubmissionNotFound>> {
        unpause_submission(
            id,
            conn,
            self.notify_on_insert.clone(),
            &self.submission_status_changed_tx,
        )
        .await
    }

    /// Cancels the given submission.
    ///
    /// # Errors
    ///
    /// Returns a database error if the update fails, `SubmissionNotFound` if the
    /// submission is missing, or `SubmissionNotCancellable` if it cannot be cancelled.
    #[allow(clippy::result_large_err)]
    pub async fn cancel_submission(
        &self,
        id: SubmissionId,
        conn: impl WriterConnection,
    ) -> Result<(), E![DatabaseError, SubmissionNotFound, SubmissionNotCancellable]> {
        cancel_submission(id, conn, &self.submission_status_changed_tx).await
    }

    /// Gets the current status for the given submission.
    ///
    /// # Errors
    ///
    /// Returns a database error if the lookup fails.
    pub async fn submission_status(
        &self,
        id: SubmissionId,
        mut conn: impl Connection,
    ) -> Result<Option<SubmissionStatus>, DatabaseError> {
        submission_status(id, &mut conn).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::StrategicMetadataMap;
    use crate::common::chunk::ChunkSize;
    use crate::common::submission::InitialSubmissionStatus;
    use crate::common::submission::db::{
        cleanup_old, insert_submission_from_chunks, submission_status,
    };
    use crate::db::DBPools;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Notify;

    #[sqlx::test(migrator = "crate::MIGRATOR")]
    async fn periodic_cleanup_respects_external_task_references(
        pool_opts: sqlx::pool::PoolOptions<sqlx::Sqlite>,
        conn_opts: sqlx::sqlite::SqliteConnectOptions,
    ) {
        struct TestExtension(Arc<AtomicBool>);

        #[async_trait]
        impl Extension for TestExtension {
            async fn references_submission(
                &self,
                _submission: SubmissionId,
                _conn: &mut db::conn::Writer<db::conn::NoTransaction>,
            ) -> sqlx::Result<bool> {
                Ok(self.0.load(Ordering::Relaxed))
            }
        }

        let db = DBPools::from_test_options(pool_opts, conn_opts).await;

        let submission = {
            let mut conn = db.writer_conn().await.unwrap();
            let submission = insert_submission_from_chunks(
                None,
                vec![],
                None,
                StrategicMetadataMap::default(),
                ChunkSize::default(),
                InitialSubmissionStatus::InProgress,
                &mut conn,
                Arc::new(Notify::new()),
            )
            .await
            .unwrap();
            sqlx::query!(
                "UPDATE submissions_completed SET completed_at = julianday('now', '-1 day')"
            )
            .execute(conn.get_inner())
            .await
            .unwrap();

            submission
        };

        let is_referenced = Arc::new(AtomicBool::new(true));
        let extensions: Vec<Box<dyn Extension>> =
            vec![Box::new(TestExtension(Arc::clone(&is_referenced)))];
        cleanup_old(&db, chrono::Utc::now(), &extensions)
            .await
            .unwrap();

        {
            let mut conn = db.reader_conn().await.unwrap();
            assert!(
                submission_status(submission, &mut conn)
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        is_referenced.store(false, Ordering::Relaxed);
        cleanup_old(&db, chrono::Utc::now(), &extensions)
            .await
            .unwrap();

        let mut conn = db.reader_conn().await.unwrap();
        assert!(
            submission_status(submission, &mut conn)
                .await
                .unwrap()
                .is_none()
        );
    }
}
