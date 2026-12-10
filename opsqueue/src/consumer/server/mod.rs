use crate::tracing::{anyhow_as_dyn_error, as_dyn_error};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    extract::{State, WebSocketUpgrade},
    routing::get,
};
use axum_prometheus::metrics::{gauge, histogram};
use tokio::{select, sync::Notify};
use tokio_util::sync::CancellationToken;

use crate::{
    common::chunk::ChunkId,
    config::Config,
    db::{self, DBPools},
};

use super::dispatcher::Dispatcher;

pub mod conn;
pub mod state;

/// Run a test-only consumer websocket server.
///
/// # Panics
///
/// Panics if binding the server socket fails or if serving fails unexpectedly.
pub async fn serve_for_tests(
    pool: DBPools,
    server_addr: Box<str>,
    cancellation_token: CancellationToken,
    reservation_expiration: Duration,
    config: Config,
) {
    let notify_on_available = Arc::new(Notify::new());
    let config = Box::leak(Box::new(config));
    let state = ServerState::new(
        pool,
        notify_on_available,
        cancellation_token.clone(),
        reservation_expiration,
        config,
    );
    let router = ServerState::build_router(state.run_background());
    let app = Router::new().nest("/consumer", router);
    let listener = tokio::net::TcpListener::bind(&*server_addr)
        .await
        .expect("Failed to bind to consumer server address");

    tracing::info!("Consumer WebSocket server listening at {server_addr}...");
    select! {
      () = cancellation_token.cancelled() => {},
      res = axum::serve(listener, app) => res.expect("Failed to start consumer server"),
    }
}

#[derive(Debug)]
pub struct ServerState {
    pool: DBPools,
    dispatcher: Dispatcher,
    completer: Option<Completer>,
    completer_tx: tokio::sync::mpsc::Sender<CompleterMessage>,
    notify_on_available: Arc<Notify>,
    cancellation_token: CancellationToken,
    config: &'static Config,
}

impl ServerState {
    pub fn new(
        pool: DBPools,
        notify_on_available: Arc<Notify>,
        cancellation_token: CancellationToken,
        reservation_expiration: Duration,
        config: &'static Config,
    ) -> Self {
        let dispatcher = Dispatcher::new(reservation_expiration);
        let (completer, completer_tx) = Completer::new(
            pool.writer_pool(),
            &dispatcher,
            config.max_chunk_retries,
            notify_on_available.clone(),
        );
        Self {
            pool,
            completer: Some(completer),
            completer_tx,
            notify_on_available,
            cancellation_token,
            dispatcher,
            config,
        }
    }

    #[must_use]
    /// Start background maintenance tasks for the consumer server state.
    ///
    /// # Panics
    ///
    /// Panics if called more than once for the same state instance.
    pub fn run_background(mut self) -> Self {
        self.dispatcher
            .run_pending_tasks_periodically(self.cancellation_token.clone());
        let completer = std::mem::take(&mut self.completer)
            .expect("Error: Completer not available. Was `run_background` called twice?");
        completer.run(self.cancellation_token.clone());
        self
    }

    pub fn build_router(self: ServerState) -> Router<()> {
        Router::new()
            .route("/", get(ws_accept_handler))
            .with_state(Arc::new(self))
    }
}

async fn ws_accept_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<ServerState>>,
) -> axum::response::Response {
    ws.on_upgrade(|ws_stream| async move {
        gauge!(crate::prometheus::CONSUMERS_CONNECTED_GAUGE).increment(1);

        let res = conn::ConsumerConn::new(&state, ws_stream).run().await;
        match res {
            Ok(()) => {}
            Err(e) if e.is_internal_error() => {
                tracing::error!(
                    error = as_dyn_error(&e),
                    "Closed websocket connection because of internal error"
                );
            }
            Err(e) => {
                tracing::warn!(
                    error = as_dyn_error(&e),
                    "Closed websocket connection because of client error"
                );
            }
        }

        gauge!(crate::prometheus::CONSUMERS_CONNECTED_GAUGE).decrement(1);
    })
}

pub enum CompleterMessage {
    Complete {
        id: ChunkId,
        output_content: crate::common::chunk::Content,
        reservations: Arc<Mutex<HashSet<ChunkId>>>,
    },
    Fail {
        id: ChunkId,
        failure: String,
        reservations: Arc<Mutex<HashSet<ChunkId>>>,
    },
}

impl std::fmt::Debug for CompleterMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Complete {
                id,
                output_content,
                reservations: _,
            } => f
                .debug_struct("Complete")
                .field("id", id)
                .field("output_content", output_content)
                .finish_non_exhaustive(),
            Self::Fail {
                id,
                failure,
                reservations: _,
            } => f
                .debug_struct("Fail")
                .field("id", id)
                .field("failure", failure)
                .finish_non_exhaustive(),
        }
    }
}

#[derive(Debug)]
pub struct Completer {
    mailbox: tokio::sync::mpsc::Receiver<CompleterMessage>,
    pool: db::WriterPool,
    dispatcher: Dispatcher,
    count: usize,
    max_chunk_retries: u32,
    notify_on_available: Arc<Notify>,
}

impl Completer {
    #[must_use]
    pub fn new(
        pool: &db::WriterPool,
        dispatcher: &Dispatcher,
        max_chunk_retries: u32,
        notify_on_available: Arc<Notify>,
    ) -> (Self, tokio::sync::mpsc::Sender<CompleterMessage>) {
        let (tx, rx) = tokio::sync::mpsc::channel(1024);
        let pool = pool.clone();
        let me = Self {
            mailbox: rx,
            pool: pool.clone(),
            dispatcher: dispatcher.clone(),
            count: 0,
            max_chunk_retries,
            notify_on_available,
        };
        (me, tx)
    }
    pub fn run(mut self, cancellation_token: CancellationToken) {
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = cancellation_token.cancelled() => break,
                    Some(msg) = self.mailbox.recv() => self.handle_message(msg).await,
                }
                self.count = self.count.saturating_add(1);
                // Log some indication of progress every so often:
                if self.count.is_multiple_of(1000) {
                    tracing::info!("Processed {} chunks", self.count);
                }
            }
        });
    }

    #[tracing::instrument(name = "Completer::handle_message", level = "info", skip(self))]
    async fn handle_message(&mut self, msg: CompleterMessage) {
        let start = tokio::time::Instant::now();

        let res: anyhow::Result<()> = async move {
            let mut conn = self.pool.writer_conn().await?;

            match msg {
                CompleterMessage::Complete {
                    id,
                    output_content,
                    reservations,
                } => {
                    let db_res =
                        crate::common::chunk::db::complete_chunk(id, output_content, &mut conn)
                            .await;
                    // Even in the unlikely event that the DB write fails,
                    // we still want to unreserve the chunk
                    reservations.lock().expect("No poison").remove(&id);
                    if let Some(started_at) = self
                        .dispatcher
                        .finish_reservation(
                            &mut conn,
                            id,
                            // We remove the reservation with a slight delay if the chunk was
                            // completed. We do this because a concurrent thread in
                            // `ConsumerState::fetch_and_reserve_chunks` might otherwise
                            // re-reserve completed chunks (that it sees as incomplete due to
                            // starting to read from the DB before the chunk was completed).
                            //
                            // We don't delay when there was an error, and thus the completion
                            // wasn't successful. Otherwise (if we delayed), the consumers
                            // notified below would see the chunk as still reserved in memory
                            // and would go back to sleep.
                            db_res.is_ok(),
                        )
                        .await
                    {
                        histogram!(crate::prometheus::CHUNKS_DURATION_COMPLETED_HISTOGRAM)
                            .record(started_at.elapsed());
                    }
                    histogram!(crate::prometheus::CONSUMER_COMPLETE_CHUNK_DURATION)
                        .record(start.elapsed());

                    // Notify consumers if something went wrong and thus the chunk is ready to
                    // be picked up again.
                    if db_res.is_err() {
                        self.notify_on_available.notify_waiters();
                    }

                    // And while we have the connection already,
                    // let's make an extra WAL checkpoint every so often
                    if self.count.is_multiple_of(100) {
                        let _ = db::perform_explicit_wal_checkpoint(conn).await;
                    }

                    db_res?;
                    Ok(())
                }
                CompleterMessage::Fail {
                    id,
                    failure,
                    reservations,
                } => {
                    let failed_permanently = crate::common::chunk::db::retry_or_fail_chunk(
                        id,
                        failure,
                        &mut conn,
                        self.max_chunk_retries,
                    )
                    .await;
                    // Even in the unlikely event that the DB write fails,
                    // we still want to unreserve the chunk
                    reservations.lock().expect("No poison").remove(&id);
                    let maybe_started_at = self
                        .dispatcher
                        .finish_reservation(
                            &mut conn,
                            id,
                            *failed_permanently.as_ref().unwrap_or(&false),
                        )
                        .await;
                    if let Some(started_at) = maybe_started_at {
                        histogram!(crate::prometheus::CHUNKS_DURATION_FAILED_HISTOGRAM)
                            .record(started_at.elapsed());
                    }

                    histogram!(crate::prometheus::CONSUMER_FAIL_CHUNK_DURATION)
                        .record(start.elapsed());

                    // Notify consumers if this chunk needs to be retried.
                    if !matches!(failed_permanently.as_ref(), Ok(true)) {
                        self.notify_on_available.notify_waiters();
                    }

                    failed_permanently?;
                    Ok(())
                }
            }
        }
        .await;
        match res {
            Ok(()) => {}
            Err(err) => tracing::error!(
                error = anyhow_as_dyn_error(&err),
                "Error in chunk completer"
            ),
        }
    }
}
