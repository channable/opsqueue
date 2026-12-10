//! Dealing with `Chunk`s, the most fine-grained datatype the queue itself works with.
//!
//! While the smallest datatype is the 'Operation', the Opsqueue queue binary itself
//! only deals with _chunks_ of them. The operations inside of them are hidden and only read/written
//! from/to object store all the way in the client.
use chrono::{DateTime, Utc};

use serde::{Deserialize, Serialize};
use ux::u63;

use super::errors::TryFromIntError;
use super::submission::SubmissionId;

/// Index of this particular chunk in a submission.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChunkIndex(u63);

impl std::fmt::Debug for ChunkIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ChunkIndex").field(&self.0).finish()
    }
}

impl serde::Serialize for ChunkIndex {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        u64::from(*self).serialize(serializer)
    }
}

impl<'a> serde::Deserialize<'a> for ChunkIndex {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'a>,
    {
        let value = u64::deserialize(deserializer)?;

        value.try_into().map_err(serde::de::Error::custom)
    }
}

/// Another name for `ChunkIndex`, indicating that we're dealing with the _total count_ of chunks.
/// i.e. when you have a value of type `ChunkCount`, there is a high likelihood
/// that there are `[0..chunk_count)` (note the half-open range) chunks to select from.
pub type ChunkCount = ChunkIndex;

/// The count of entries in each chunk.
///
/// Defaults to 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChunkSize(pub i64);

impl Default for ChunkSize {
    fn default() -> Self {
        ChunkSize(1)
    }
}

#[cfg(feature = "server-logic")]
impl sqlx::Type<sqlx::Sqlite> for ChunkSize {
    fn type_info() -> sqlx::sqlite::SqliteTypeInfo {
        <i64 as sqlx::Type<sqlx::Sqlite>>::type_info()
    }
}

#[cfg(feature = "server-logic")]
impl sqlx::Decode<'_, sqlx::Sqlite> for ChunkSize {
    fn decode(
        value: <sqlx::Sqlite as sqlx::Database>::ValueRef<'_>,
    ) -> Result<Self, sqlx::error::BoxDynError> {
        let inner = <Option<i64> as sqlx::Decode<'_, sqlx::Sqlite>>::decode(value)?;
        Ok(inner.map_or_default(ChunkSize))
    }
}

impl From<Option<ChunkSize>> for ChunkSize {
    fn from(value: Option<ChunkSize>) -> Self {
        value.unwrap_or_default()
    }
}

impl ChunkIndex {
    /// Create a `ChunkIndex` from an integer-like value.
    ///
    /// # Errors
    ///
    /// Returns an error if `index` does not fit within the allowed range.
    pub fn new<T>(index: T) -> Result<Self, TryFromIntError>
    where
        Self: TryFrom<T, Error = TryFromIntError>,
    {
        Self::try_from(index)
    }
    #[must_use]
    pub fn zero() -> Self {
        Self(u63::new(0))
    }
}

impl PartialEq<u64> for ChunkIndex {
    fn eq(&self, other: &u64) -> bool {
        u64::from(*self) == *other
    }
}

impl std::fmt::Display for ChunkIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl From<ChunkIndex> for u63 {
    fn from(value: ChunkIndex) -> Self {
        value.0
    }
}

impl From<u63> for ChunkIndex {
    fn from(value: u63) -> Self {
        ChunkIndex(value)
    }
}

impl From<ChunkIndex> for u64 {
    fn from(value: ChunkIndex) -> Self {
        value.0.into()
    }
}

impl From<ChunkIndex> for i64 {
    fn from(value: ChunkIndex) -> Self {
        let inner: u64 = value.0.into();
        // Guaranteed to fit positive signed range
        inner.cast_signed()
    }
}

impl TryFrom<i64> for ChunkIndex {
    type Error = crate::common::errors::TryFromIntError;

    fn try_from(value: i64) -> Result<Self, Self::Error> {
        if value < 0 {
            return Err(crate::common::errors::TryFromIntError(()));
        }

        Ok(Self(u63::new(value.cast_unsigned())))
    }
}

impl TryFrom<u64> for ChunkIndex {
    type Error = crate::common::errors::TryFromIntError;
    fn try_from(value: u64) -> Result<Self, Self::Error> {
        if value > u63::MAX.into() {
            return Err(crate::common::errors::TryFromIntError(()));
        }
        Ok(Self(u63::new(value)))
    }
}

impl TryFrom<usize> for ChunkIndex {
    type Error = crate::common::errors::TryFromIntError;
    fn try_from(value: usize) -> Result<Self, Self::Error> {
        Self::try_from(value as u64)
    }
}

#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "server-logic", derive(sqlx::FromRow))]
pub struct ChunkId {
    pub submission_id: SubmissionId,
    pub chunk_index: ChunkIndex,
}

impl From<(SubmissionId, ChunkIndex)> for ChunkId {
    fn from(value: (SubmissionId, ChunkIndex)) -> Self {
        Self {
            submission_id: value.0,
            chunk_index: value.1,
        }
    }
}

impl From<ChunkId> for (SubmissionId, ChunkIndex) {
    fn from(value: ChunkId) -> Self {
        (value.submission_id, value.chunk_index)
    }
}

impl std::fmt::Debug for ChunkId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkId")
            .field("submission_id", &u64::from(self.submission_id))
            .field("chunk_index", &u64::from(self.chunk_index.0))
            .finish()
    }
}

pub type Content = Option<Vec<u8>>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "server-logic", derive(sqlx::FromRow))]
pub struct Chunk {
    pub submission_id: SubmissionId,
    pub chunk_index: ChunkIndex,
    pub input_content: Content,
    pub retries: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "server-logic", derive(sqlx::FromRow))]
pub struct ChunkCompleted {
    pub submission_id: SubmissionId,
    pub chunk_index: ChunkIndex,
    pub output_content: Content,
    pub completed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "server-logic", derive(sqlx::FromRow))]
pub struct ChunkFailed {
    pub submission_id: SubmissionId,
    pub chunk_index: ChunkIndex,
    pub input_content: Content,
    pub failure: String,
    pub failed_at: DateTime<Utc>,
}

impl Chunk {
    #[must_use]
    pub fn new(submission_id: SubmissionId, chunk_index: ChunkIndex, uri: Content) -> Self {
        Chunk {
            submission_id,
            chunk_index,
            input_content: uri,
            retries: 0,
        }
    }
}

#[cfg(feature = "server-logic")]
pub mod db {
    use super::{
        Chunk, ChunkCompleted, ChunkFailed, ChunkId, ChunkIndex, DateTime, SubmissionId, Utc,
    };
    use crate::common::errors::{DatabaseError, E, SubmissionNotFound};
    use crate::db::{Connection, True, WriterConnection};
    use axum_prometheus::metrics::counter;
    use sqlx::{QueryBuilder, Sqlite};
    use sqlx::{query, query_as, query_scalar};

    impl<'q> sqlx::Encode<'q, Sqlite> for ChunkIndex {
        fn encode_by_ref(
            &self,
            buf: &mut <Sqlite as sqlx::Database>::ArgumentBuffer,
        ) -> Result<sqlx::encode::IsNull, sqlx::error::BoxDynError> {
            <i64 as sqlx::Encode<'q, Sqlite>>::encode_by_ref(&i64::from(*self), buf)
        }

        fn encode(
            self,
            buf: &mut <Sqlite as sqlx::Database>::ArgumentBuffer,
        ) -> Result<sqlx::encode::IsNull, sqlx::error::BoxDynError>
        where
            Self: Sized,
        {
            <i64 as sqlx::Encode<'q, Sqlite>>::encode(i64::from(self), buf)
        }
    }

    impl sqlx::Type<Sqlite> for ChunkIndex {
        fn compatible(ty: &<Sqlite as sqlx::Database>::TypeInfo) -> bool {
            <u64 as sqlx::Type<Sqlite>>::compatible(ty)
        }
        fn type_info() -> <Sqlite as sqlx::Database>::TypeInfo {
            <u64 as sqlx::Type<Sqlite>>::type_info()
        }
    }

    impl<'q> sqlx::Decode<'q, Sqlite> for ChunkIndex {
        fn decode(
            value: <Sqlite as sqlx::Database>::ValueRef<'q>,
        ) -> Result<Self, sqlx::error::BoxDynError> {
            let inner = <u64 as sqlx::Decode<'q, Sqlite>>::decode(value)?;
            let x = ChunkIndex::try_from(inner)?;
            Ok(x)
        }
    }

    /// Mark a chunk as completed and update related submission state.
    ///
    /// If the submission is completed then a notification is sent via `submission_status_changed`.
    ///
    /// # Errors
    ///
    /// Returns an error if the chunk/submission cannot be updated in the database.
    #[tracing::instrument(skip(conn))]
    pub async fn complete_chunk(
        chunk_id: ChunkId,
        output_content: Option<Vec<u8>>,
        mut conn: impl WriterConnection,
        submission_status_changed: &tokio::sync::broadcast::Sender<SubmissionId>,
    ) -> Result<(), E<DatabaseError, SubmissionNotFound>> {
        let submission_status_changed = submission_status_changed.clone();
        conn.transaction(move |mut tx| {
            Box::pin(async move {
                let chunk_moved = complete_chunk_raw(chunk_id, output_content, &mut tx).await?;

                if chunk_moved {
                    let completed_submission =
                        crate::common::submission::db::maybe_complete_submission(
                            chunk_id.submission_id,
                            &mut tx,
                        )
                        .await?;
                    if completed_submission {
                        let submission_status_changed = submission_status_changed.clone();
                        tx.on_commit(move || {
                            let _ = submission_status_changed.send(chunk_id.submission_id);
                        });
                    }
                } else {
                    tracing::warn!(
                        "Could not complete chunk {:?} because it was either: \
            completed, failed, or cancelled before. Ignoring.",
                        chunk_id
                    );
                }

                Result::<(), E<DatabaseError, SubmissionNotFound>>::Ok(())
            })
        })
        .await?;
        Ok(())
    }

    /// This function MUST be called inside a transaction.
    ///
    /// # Errors
    ///
    /// Returns an error if the chunk transition cannot be persisted.
    #[tracing::instrument(skip(tx))]
    pub async fn complete_chunk_raw(
        chunk_id: ChunkId,
        output_content: Option<Vec<u8>>,
        mut tx: impl WriterConnection<Transaction = True>,
    ) -> Result<bool, DatabaseError> {
        let now = chrono::prelude::Utc::now();
        let chunk_moved = query!(
            "
        INSERT INTO chunks_completed
        (submission_id, chunk_index, output_content, completed_at)
        SELECT submission_id, chunk_index, $1, julianday($2) FROM chunks
        WHERE chunks.submission_id = $3 AND chunks.chunk_index = $4;

        DELETE FROM chunks WHERE chunks.submission_id = $5 AND chunks.chunk_index = $6;
        ",
            output_content,
            now,
            chunk_id.submission_id,
            chunk_id.chunk_index,
            chunk_id.submission_id,
            chunk_id.chunk_index,
        )
        .execute(tx.get_inner())
        .await?
        .rows_affected()
            > 0;
        // Defense in depth: Above query could be called twice on the same chunk. For instance,
        // when the server was restarted and the reservations are forgotten, and the same chunk
        // was reserved again.
        //
        // In addition, cancelling a submission while a chunk is reserved also results in the chunk
        // not being in the `chunks` table. Which is fine, because cancelled submissions count as
        // failed.
        //
        // By only updating `chunks_done` when we actually moved a chunk, we ensure that we never
        // mess up the submission's `chunks_done` counter.
        //
        // This does mean we potentially run the same chunk twice, but that is fine because we
        // assume chunks to be processed idempotently.
        //
        // (Not doing that resulted in a hard-to-track-down bug in the past.
        // https://github.com/channable/opsqueue/issues/76
        // )
        if chunk_moved {
            sqlx::query_scalar!(
                "UPDATE submissions SET chunks_done = chunks_done + 1 WHERE submissions.id = $1 RETURNING submissions.chunk_size;",
                chunk_id.submission_id,
            )
            .fetch_one(tx.get_inner())
            .await
            .map_err(|err| {
                DatabaseError(err, Some(format!("Failed to increment chunks_done for {chunk_id:?}")))
            })?;

            tx.on_commit(|| counter!(crate::prometheus::CHUNKS_COMPLETED_COUNTER).increment(1));
        }
        Ok(chunk_moved)
    }

    /// Increment retries for a chunk.
    ///
    /// If the submission has failed permanently (no more retries) then mark the submission as
    /// failed and notify on the provided broadcast channel '`submission_status_changed`'.
    ///
    /// # Errors
    ///
    /// Returns an error if the database transaction fails.
    #[tracing::instrument(skip(conn))]
    pub async fn retry_or_fail_chunk(
        chunk_id: ChunkId,
        failure: String,
        mut conn: impl WriterConnection,
        max_retries: u32,
        submission_status_changed: &tokio::sync::broadcast::Sender<SubmissionId>,
    ) -> Result<bool, DatabaseError> {
        let submission_status_changed = submission_status_changed.clone();
        let failed_permanently = conn
            .transaction(move |mut tx| {
                Box::pin(async move {
                    let ChunkId {
                        submission_id,
                        chunk_index,
                    } = chunk_id;
                    let retries = query_scalar!(
                        "
        UPDATE chunks SET retries = retries + 1
        WHERE submission_id = $1 AND chunk_index = $2
        RETURNING retries;
        ",
                        submission_id,
                        chunk_index
                    )
                    .fetch_optional(tx.get_inner())
                    .await?;
                    if let Some(retries) = retries {
                        tracing::trace!("Retries: {}", retries);
                        if retries >= max_retries.into() {
                            crate::common::submission::db::fail_submission_notx(
                                submission_id,
                                chunk_index,
                                failure,
                                &mut tx,
                            )
                            .await?;

                            let submission_status_changed = submission_status_changed.clone();
                            tx.on_commit(move || {
                                let _ = submission_status_changed.send(submission_id);
                            });

                            Ok::<_, DatabaseError>(true)
                        } else {
                            tx.on_commit(|| {
                                counter!(crate::prometheus::CHUNKS_RETRIED_COUNTER).increment(1);
                            });
                            // When retrying, the chunk re-enters ('stays') in the backlog,
                            // so we *don't* decrement the backlog gauge here.
                            Ok::<_, DatabaseError>(false)
                        }
                    } else {
                        tracing::warn!(
                            "Could not fail chunk {:?} because it was either: \
                            completed, failed, or cancelled before. Ignoring.",
                            chunk_id
                        );
                        Ok::<_, DatabaseError>(false)
                    }
                })
            })
            .await?;

        Ok(failed_permanently)
    }

    /// Move an in-progress chunk to failed chunks storage.
    ///
    /// # Errors
    ///
    /// Returns an error if any database statement fails.
    #[tracing::instrument(skip(conn))]
    pub async fn move_chunk_to_failed_chunks(
        chunk_id: ChunkId,
        failure: String,
        mut conn: impl WriterConnection,
    ) -> Result<(), DatabaseError> {
        let now = chrono::prelude::Utc::now();
        let ChunkId {
            submission_id,
            chunk_index,
        } = chunk_id;
        conn.transaction(move |mut tx| Box::pin(async move {
            query!("
            INSERT INTO chunks_failed
                (submission_id, chunk_index, input_content, failure, failed_at)
            SELECT submission_id, chunk_index, input_content, $1, julianday($2) FROM chunks WHERE chunks.submission_id = $3 AND chunks.chunk_index = $4;

            DELETE FROM chunks WHERE chunks.submission_id = $5 AND chunks.chunk_index = $6 RETURNING *;
            ",
    failure,
    now,
    submission_id,
    chunk_index,
    submission_id,
    chunk_index,
        ).fetch_one(tx.get_inner())
         .await
         .map_err(|err| {
            DatabaseError(err, Some(format!("Failed to move chunk {chunk_id:?} to chunks_failed")))
        })?;

        tx.on_commit(|| {
            counter!(crate::prometheus::CHUNKS_FAILED_COUNTER).increment(1);
        });
        Ok(())
        })).await
    }

    /// Fetch a chunk by id.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or the row does not exist.
    #[tracing::instrument(skip(conn))]
    pub async fn get_chunk(
        full_chunk_id: ChunkId,
        mut conn: impl Connection,
    ) -> sqlx::Result<Chunk> {
        query_as!(
            Chunk,
            r#"
        SELECT
            submission_id AS "submission_id: SubmissionId"
            , chunk_index AS "chunk_index: ChunkIndex"
            , input_content
            , retries
        FROM chunks WHERE submission_id = $1 AND chunk_index = $2
        "#,
            full_chunk_id.submission_id,
            full_chunk_id.chunk_index
        )
        .fetch_one(conn.get_inner())
        .await
    }

    /// Fetch a completed chunk by id.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or the row does not exist.
    #[tracing::instrument(skip(conn))]
    pub async fn get_chunk_completed(
        full_chunk_id: ChunkId,
        mut conn: impl Connection,
    ) -> sqlx::Result<ChunkCompleted> {
        query_as!(
            ChunkCompleted,
            r#"
        SELECT
            submission_id AS "submission_id: SubmissionId"
            , chunk_index AS "chunk_index: ChunkIndex"
            , output_content
            , completed_at AS "completed_at: DateTime<Utc>"
        FROM chunks_completed WHERE submission_id = $1 AND chunk_index = $2
        "#,
            full_chunk_id.submission_id,
            full_chunk_id.chunk_index
        )
        .fetch_one(conn.get_inner())
        .await
    }

    /// Fetch a failed chunk by id.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or the row does not exist.
    #[tracing::instrument(skip(conn))]
    pub async fn get_chunk_failed(
        full_chunk_id: ChunkId,
        mut conn: impl Connection,
    ) -> sqlx::Result<ChunkFailed> {
        query_as!(
            ChunkFailed,
            r#"
        SELECT
            submission_id AS "submission_id: SubmissionId"
            , chunk_index AS "chunk_index: ChunkIndex"
            , input_content
            , failure AS "failure: String"
            , failed_at AS "failed_at: DateTime<Utc>"
        FROM chunks_failed WHERE submission_id = $1 AND chunk_index = $2
        "#,
            full_chunk_id.submission_id,
            full_chunk_id.chunk_index
        )
        .fetch_one(conn.get_inner())
        .await
    }

    /// Insert many chunks in batches.
    ///
    /// # Errors
    ///
    /// Returns an error if any batch insert fails.
    #[tracing::instrument(skip(chunks, conn))]
    pub async fn insert_many_chunks(
        chunks: impl IntoIterator<Item = Chunk, IntoIter: ExactSizeIterator<Item = Chunk>>,
        mut conn: impl WriterConnection<Transaction = True>,
    ) -> sqlx::Result<()> {
        const ROWS_PER_QUERY: usize = 1000;

        let mut iter = chunks.into_iter().peekable();
        let chunks_total = iter.len();
        while iter.peek().is_some() {
            let query_chunks = iter.by_ref().take(ROWS_PER_QUERY);

            let mut query_builder: QueryBuilder<Sqlite> = QueryBuilder::new(
                "INSERT INTO chunks (submission_id, chunk_index, input_content) ",
            );
            query_builder.push_values(query_chunks, |mut b, chunk| {
                b.push_bind(chunk.submission_id)
                    .push_bind(chunk.chunk_index)
                    .push_bind(chunk.input_content);
            });
            let query = query_builder.build();

            query.execute(conn.get_inner()).await?;
        }

        conn.on_commit(move || {
            counter!(crate::prometheus::CHUNKS_TOTAL_COUNTER).increment(chunks_total as u64);
        });

        Ok(())
    }

    /// # Errors
    ///
    /// Returns an error if a SQL query fails.
    #[tracing::instrument(skip(chunks, conn))]
    pub async fn insert_many_paused_chunks(
        chunks: impl IntoIterator<Item = Chunk, IntoIter: ExactSizeIterator<Item = Chunk>>,
        mut conn: impl WriterConnection<Transaction = True>,
    ) -> sqlx::Result<()> {
        const ROWS_PER_QUERY: usize = 1000;

        let mut iter = chunks.into_iter().peekable();
        let chunks_total = iter.len();
        while iter.peek().is_some() {
            let query_chunks = iter.by_ref().take(ROWS_PER_QUERY);

            let mut query_builder: QueryBuilder<Sqlite> = QueryBuilder::new(
                "INSERT INTO chunks_paused (submission_id, chunk_index, input_content) ",
            );
            query_builder.push_values(query_chunks, |mut b, chunk| {
                b.push_bind(chunk.submission_id)
                    .push_bind(chunk.chunk_index)
                    .push_bind(chunk.input_content.clone());
            });
            let query = query_builder.build();

            query.execute(conn.get_inner()).await?;
        }

        conn.on_commit(move || {
            counter!(crate::prometheus::CHUNKS_TOTAL_COUNTER).increment(chunks_total as u64);
        });

        Ok(())
    }

    /// Move all chunks of a paused submission from `chunks_paused` to `chunks`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL query fails.
    #[tracing::instrument(skip(conn))]
    pub async fn restore_paused_chunks(
        submission_id: SubmissionId,
        mut conn: impl WriterConnection,
    ) -> sqlx::Result<()> {
        sqlx::query!(
            "
    INSERT INTO chunks (submission_id, chunk_index, input_content, retries)
    SELECT submission_id, chunk_index, input_content, retries FROM chunks_paused WHERE submission_id = $1;

    DELETE FROM chunks_paused WHERE submission_id = $2;
    ",
            submission_id,
            submission_id,
        )
            .execute(conn.get_inner())
            .await?;
        Ok(())
    }

    /// Skip (cancel) all chunks of a paused submission by moving them from
    /// `chunks_paused` to `chunks_failed` with `skipped = true`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL query fails.
    #[tracing::instrument(skip(conn))]
    pub async fn skip_remaining_paused_chunks(
        submission_id: SubmissionId,
        mut conn: impl WriterConnection<Transaction = True>,
    ) -> sqlx::Result<()> {
        let now = chrono::prelude::Utc::now();

        let query_res = sqlx::query!(
            "
    INSERT INTO chunks_failed
    (submission_id, chunk_index, input_content, failure, skipped, failed_at)
    SELECT submission_id, chunk_index, input_content, '', TRUE, julianday($1) FROM chunks_paused WHERE submission_id = $2;

    DELETE FROM chunks_paused WHERE submission_id = $3;
    ",
            now,
            submission_id,
            submission_id,
        )
            .execute(conn.get_inner())
            .await?;

        let chunks_skipped_count = query_res.rows_affected();
        conn.on_commit(move || {
            counter!(crate::prometheus::CHUNKS_SKIPPED_COUNTER).increment(chunks_skipped_count);
        });
        Ok(())
    }

    /// Mark all remaining chunks for a submission as skipped/failed.
    ///
    /// # Errors
    ///
    /// Returns an error if the savepoint transaction fails.
    #[tracing::instrument(skip(conn))]
    pub async fn skip_remaining_chunks(
        submission_id: SubmissionId,
        mut conn: impl WriterConnection<Transaction = True>,
    ) -> sqlx::Result<()> {
        let now = chrono::prelude::Utc::now();

        let query_res = sqlx::query!("
    SAVEPOINT skip_remaining_chunks;

    INSERT INTO chunks_failed
    (submission_id, chunk_index, input_content, failure, skipped, failed_at)
    SELECT submission_id, chunk_index, input_content, '', TRUE, julianday($1) FROM chunks WHERE chunks.submission_id = $2;

    DELETE FROM chunks WHERE chunks.submission_id = $3;

    RELEASE SAVEPOINT skip_remaining_chunks;
    ",
    now,
    submission_id,
    submission_id,
    ).execute(conn.get_inner()).await?;

        let chunks_skipped_count = query_res.rows_affected();
        conn.on_commit(move || {
            counter!(crate::prometheus::CHUNKS_SKIPPED_COUNTER).increment(chunks_skipped_count);
        });
        Ok(())
    }

    /// Delete all chunks belonging to the given submission.
    ///
    /// Do not call directly! Must be called inside a transaction.
    ///
    /// # Errors
    ///
    /// Returns an error if deletion failed.
    #[tracing::instrument(skip(conn))]
    pub async fn delete_chunks_notx(
        submission_id: SubmissionId,
        mut conn: impl WriterConnection,
    ) -> sqlx::Result<()> {
        sqlx::query!(
            "
            DELETE FROM chunks WHERE chunks.submission_id = $1;
            DELETE FROM chunks_paused WHERE chunks_paused.submission_id = $2;
            DELETE FROM chunks_completed WHERE chunks_completed.submission_id = $3;
            DELETE FROM chunks_failed WHERE chunks_failed.submission_id = $4;
            ",
            submission_id,
            submission_id,
            submission_id,
            submission_id,
        )
        .execute(conn.get_inner())
        .await?;
        Ok(())
    }

    /// Count chunks currently in progress.
    ///
    /// # Errors
    ///
    /// Returns an error if the count query fails.
    ///
    /// # Panics
    ///
    /// Panics if `COUNT(*)` returns a negative value, which `SQLite` never does.
    #[tracing::instrument(skip(db))]
    pub async fn count_chunks(mut db: impl Connection) -> sqlx::Result<u64> {
        let count = sqlx::query_scalar!("SELECT COUNT(1) as count FROM chunks;")
            .fetch_one(db.get_inner())
            .await?;
        Ok(u64::try_from(count).expect("COUNT(*) is always non-negative"))
    }

    /// Count completed chunks.
    ///
    /// # Errors
    ///
    /// Returns an error if the count query fails.
    ///
    /// # Panics
    ///
    /// Panics if `COUNT(*)` returns a negative value, which `SQLite` never does.
    #[tracing::instrument(skip(db))]
    pub async fn count_chunks_completed(mut db: impl Connection) -> sqlx::Result<u64> {
        let count = sqlx::query_scalar!("SELECT COUNT(1) as count FROM chunks_completed;")
            .fetch_one(db.get_inner())
            .await?;
        Ok(u64::try_from(count).expect("COUNT(*) is always non-negative"))
    }

    /// Count failed chunks.
    ///
    /// # Errors
    ///
    /// Returns an error if the count query fails.
    ///
    /// # Panics
    ///
    /// Panics if `COUNT(*)` returns a negative value, which `SQLite` never does.
    #[tracing::instrument(skip(db))]
    pub async fn count_chunks_failed(mut db: impl Connection) -> sqlx::Result<u64> {
        let count = sqlx::query_scalar!("SELECT COUNT(1) as count FROM chunks_failed;")
            .fetch_one(db.get_inner())
            .await?;
        Ok(u64::try_from(count).expect("COUNT(*) is always non-negative"))
    }

    /// Count paused chunks.
    ///
    /// # Errors
    ///
    /// Returns an error if the count query fails.
    ///
    /// # Panics
    ///
    /// Panics if `COUNT(*)` returns a negative value, which `SQLite` never does.
    #[tracing::instrument(skip(db))]
    pub async fn count_chunks_paused(mut db: impl Connection) -> sqlx::Result<u64> {
        let count = sqlx::query_scalar!("SELECT COUNT(1) as count FROM chunks_paused;")
            .fetch_one(db.get_inner())
            .await?;
        Ok(u64::try_from(count).expect("COUNT(*) is always non-negative"))
    }

    /// Looks up the number of operations in the backlog.
    ///
    /// An estimation that returns a slightly too high number,
    /// since we just count the number of chunks times their chunk size,
    /// meaning that we over-estimate the size of any 'final' chunk that is not full.
    ///
    /// # Errors
    ///
    /// Returns an error if the aggregation query fails.
    pub async fn count_ops_in_backlog_estimate(mut db: impl Connection) -> sqlx::Result<f64> {
        sqlx::query_scalar!("SELECT COALESCE(SUM(chunk_size * 1.0), 0.0) as count FROM chunks INNER JOIN submissions ON chunks.submission_id = submissions.id").fetch_one(db.get_inner()).await
    }
}

#[cfg(test)]
#[cfg(feature = "server-logic")]
pub mod test {
    use super::db::*;
    use super::*;
    use crate::common::StrategicMetadataMap;
    use crate::common::submission::db::{insert_submission, insert_submission_raw};
    use crate::common::submission::{InitialSubmissionStatus, Submission, SubmissionStatus};
    use crate::db::{Connection as _, WriterPool};
    use std::assert_matches;
    use std::sync::Arc;
    use tokio::sync::Notify;

    #[sqlx::test(migrator = "crate::MIGRATOR")]
    pub async fn test_insert_many_chunks(db: sqlx::SqlitePool) {
        let db = WriterPool::new(db);
        let mut conn = db.writer_conn().await.unwrap();
        let chunks = [
            Chunk::new(
                u63::new(1).into(),
                u63::new(0).into(),
                vec![1, 2, 3, 4, 5].into(),
            ),
            Chunk::new(
                u63::new(1).into(),
                u63::new(1).into(),
                vec![6, 7, 8, 9, 10].into(),
            ),
        ];

        assert_eq!(count_chunks(&mut conn).await.unwrap(), 0);
        conn.transaction(move |mut tx| {
            Box::pin(async move { insert_many_chunks(chunks, &mut tx).await })
        })
        .await
        .unwrap();
        assert_eq!(count_chunks(&mut conn).await.unwrap(), 2);
    }

    #[sqlx::test(migrator = "crate::MIGRATOR")]
    pub async fn test_delete_chunks_removes_all_states(db: sqlx::SqlitePool) {
        let db = WriterPool::new(db);
        let mut conn = db.writer_conn().await.unwrap();
        let deleted_submission = SubmissionId::new();
        let retained_submission = SubmissionId::new();

        for submission_id in [deleted_submission, retained_submission] {
            sqlx::query!(
                "
                INSERT INTO chunks (submission_id, chunk_index) VALUES ($1, 0);
                INSERT INTO chunks_paused (submission_id, chunk_index) VALUES ($2, 1);
                INSERT INTO chunks_completed (submission_id, chunk_index, completed_at)
                    VALUES ($3, 2, julianday('now'));
                INSERT INTO chunks_failed (submission_id, chunk_index, failed_at)
                    VALUES ($4, 3, julianday('now'));
                ",
                submission_id,
                submission_id,
                submission_id,
                submission_id,
            )
            .execute(conn.get_inner())
            .await
            .unwrap();
        }

        delete_chunks_notx(deleted_submission, &mut conn)
            .await
            .unwrap();

        let remaining = sqlx::query!(
            r#"
            SELECT submission_id AS "submission_id: SubmissionId" FROM chunks
            UNION ALL SELECT submission_id FROM chunks_paused
            UNION ALL SELECT submission_id FROM chunks_completed
            UNION ALL SELECT submission_id FROM chunks_failed
            "#
        )
        .fetch_all(conn.get_inner())
        .await
        .unwrap();
        assert!(
            remaining
                .iter()
                .map(|row| row.submission_id)
                .eq([retained_submission; 4])
        );
    }

    #[sqlx::test(migrator = "crate::MIGRATOR")]
    pub async fn test_get_chunk(db: sqlx::SqlitePool) {
        let db = WriterPool::new(db);
        let mut conn = db.writer_conn().await.unwrap();

        let chunk = Chunk::new(
            u63::new(1).into(),
            u63::new(0).into(),
            vec![1, 2, 3, 4, 5].into(),
        );
        let chunk_to_insert = chunk.clone();
        conn.transaction(move |mut tx| {
            Box::pin(async move { insert_many_chunks([chunk_to_insert], &mut tx).await })
        })
        .await
        .unwrap();

        let fetched_chunk = get_chunk((chunk.submission_id, chunk.chunk_index).into(), &mut conn)
            .await
            .unwrap();
        assert_eq!(chunk, fetched_chunk);
    }

    #[sqlx::test(migrator = "crate::MIGRATOR")]
    pub async fn test_complete_chunk_raw(db: sqlx::SqlitePool) {
        let db = WriterPool::new(db);
        let mut conn = db.writer_conn().await.unwrap();

        let mut submission = Submission::new();
        submission.chunks_total = u63::new(1).into();
        submission.id = SubmissionId::new();
        let chunk = Chunk::new(
            submission.id,
            u63::new(0).into(),
            vec![1, 2, 3, 4, 5].into(),
        );

        let chunk_to_insert = chunk.clone();
        let submission_to_insert = submission.clone();
        conn.transaction(move |mut tx| {
            Box::pin(async move {
                insert_many_chunks([chunk_to_insert], &mut tx).await?;
                insert_submission_raw(&submission_to_insert, &mut tx).await
            })
        })
        .await
        .unwrap();

        conn.transaction(move |mut tx| {
            Box::pin(async move {
                complete_chunk_raw(
                    (chunk.submission_id, chunk.chunk_index).into(),
                    Some(vec![6, 7, 8, 9]),
                    &mut tx,
                )
                .await
            })
        })
        .await
        .expect("complete chunk failed");

        assert_eq!(count_chunks(&mut conn).await.unwrap(), 0);
        assert_eq!(count_chunks_completed(&mut conn).await.unwrap(), 1);
        assert_eq!(count_chunks_failed(&mut conn).await.unwrap(), 0);
    }

    #[sqlx::test(migrator = "crate::MIGRATOR")]
    pub async fn test_complete_chunk_raw_updates_submissions_chunk_total(db: sqlx::SqlitePool) {
        let db = WriterPool::new(db);
        let mut conn = db.writer_conn().await.unwrap();
        let notify_on_available = Arc::new(Notify::new());
        let submission_id = crate::common::submission::db::insert_submission_from_chunks(
            None,
            vec![Some("first".into())],
            None,
            StrategicMetadataMap::default(),
            ChunkSize::default(),
            InitialSubmissionStatus::default(),
            &mut conn,
            notify_on_available,
        )
        .await
        .unwrap();

        assert_eq!(count_chunks(&mut conn).await.unwrap(), 1);

        conn.transaction(move |mut tx| {
            Box::pin(async move {
                complete_chunk_raw(
                    (submission_id, u63::new(0).into()).into(),
                    Some(vec![6, 7, 8, 9]),
                    &mut tx,
                )
                .await
            })
        })
        .await
        .expect("complete chunk failed");

        let submission_status =
            crate::common::submission::db::submission_status(submission_id, &mut conn)
                .await
                .unwrap()
                .unwrap();
        match submission_status {
            SubmissionStatus::InProgress(submission) => {
                assert_eq!(submission.chunks_done, 1);
            }
            _ => panic!("Expected InProgress"),
        }
    }

    #[sqlx::test(migrator = "crate::MIGRATOR")]
    pub async fn test_calling_complete_chunk_twice_for_same_chunk_does_not_error(
        db: sqlx::SqlitePool,
    ) {
        let db = WriterPool::new(db);
        let mut conn = db.writer_conn().await.unwrap();
        let (submission_status_changed_tx, submission_status_changed_rx) =
            tokio::sync::broadcast::channel(10);

        let (submission, chunks) = Submission::from_vec(
            vec![Some("foo".into()), Some("bar".into()), Some("baz".into())],
            None,
            ChunkSize::default(),
        )
        .unwrap();

        let chunk_id = ChunkId {
            submission_id: chunks[0].submission_id,
            chunk_index: chunks[0].chunk_index,
        };
        let notify_on_available = Arc::new(Notify::new());
        insert_submission(submission.clone(), chunks, &mut conn, notify_on_available)
            .await
            .expect("insertion failed");

        let res = complete_chunk(chunk_id, None, &mut conn, &submission_status_changed_tx).await;
        assert!(res.is_ok());
        assert!(submission_status_changed_rx.is_empty());

        let res = complete_chunk(chunk_id, None, &mut conn, &submission_status_changed_tx).await;
        assert!(res.is_ok());
        assert!(submission_status_changed_rx.is_empty());
    }

    #[sqlx::test(migrator = "crate::MIGRATOR")]
    pub async fn test_fail_chunk(db: sqlx::SqlitePool) {
        let db = WriterPool::new(db);
        let mut conn = db.writer_conn().await.unwrap();
        let chunk = Chunk::new(
            u63::new(1).into(),
            u63::new(0).into(),
            vec![1, 2, 3, 4, 5].into(),
        );

        let chunk_to_insert = chunk.clone();
        conn.transaction(move |mut tx| {
            Box::pin(async move { insert_many_chunks([chunk_to_insert], &mut tx).await })
        })
        .await
        .unwrap();
        move_chunk_to_failed_chunks(
            (chunk.submission_id, chunk.chunk_index).into(),
            "Boom!".to_string(),
            &mut conn,
        )
        .await
        .expect("Succeed chunk failed");

        assert_eq!(count_chunks(&mut conn).await.unwrap(), 0);
        assert_eq!(count_chunks_completed(&mut conn).await.unwrap(), 0);
        assert_eq!(count_chunks_failed(&mut conn).await.unwrap(), 1);
    }

    #[sqlx::test(migrator = "crate::MIGRATOR")]
    pub async fn test_calling_fail_chunk_after_exceeding_retries_does_not_error(
        db: sqlx::SqlitePool,
    ) {
        let db = WriterPool::new(db);
        let mut conn = db.writer_conn().await.unwrap();
        let (submission_status_changed_tx, mut submission_status_changed_rx) =
            tokio::sync::broadcast::channel(10);

        let (submission, chunks) = Submission::from_vec(
            vec![Some("foo".into()), Some("bar".into()), Some("baz".into())],
            None,
            ChunkSize::default(),
        )
        .unwrap();

        let chunk_id = ChunkId {
            submission_id: chunks[0].submission_id,
            chunk_index: chunks[0].chunk_index,
        };
        let notify_on_available = Arc::new(Notify::new());
        insert_submission(submission.clone(), chunks, &mut conn, notify_on_available)
            .await
            .expect("insertion failed");

        let max_retries = 2;

        let res = retry_or_fail_chunk(
            chunk_id,
            "kapot".into(),
            &mut conn,
            max_retries,
            &submission_status_changed_tx,
        )
        .await;
        assert_matches!(res, Ok(false)); // Retry limit not yet reached.
        assert!(submission_status_changed_rx.is_empty());

        let res = retry_or_fail_chunk(
            chunk_id,
            "kapot".into(),
            &mut conn,
            max_retries,
            &submission_status_changed_tx,
        )
        .await;
        assert_matches!(res, Ok(true)); // Retry limit reached, submission is now permanently failed.
        assert_eq!(submission_status_changed_rx.try_recv(), Ok(submission.id));

        let res = retry_or_fail_chunk(
            chunk_id,
            "kapot".into(),
            &mut conn,
            max_retries,
            &submission_status_changed_tx,
        )
        .await;
        assert_matches!(res, Ok(false)); // Submission was already failed, check that we ignore.
        assert!(submission_status_changed_rx.is_empty());
    }
}
