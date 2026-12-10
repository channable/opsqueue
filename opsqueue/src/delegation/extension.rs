use crate::common::extension::{CoreApi, Extension};
use crate::common::submission::SubmissionId;
use crate::db::Connection;
use crate::db::conn::{NoTransaction, Writer};
use crate::delegation::server::ServerState;
use async_trait::async_trait;
use axum::Router;
use sqlx::query_scalar;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

pub struct DelegationExtension {
    cancellation_token: CancellationToken,
    core_api: CoreApi,
    delegation_server_url: url::Url,
    full_scan_period: Duration,
    debounce_period: Duration,
    batch_size: usize,
}

impl DelegationExtension {
    #[must_use]
    pub fn new(
        cancellation_token: CancellationToken,
        core_api: CoreApi,
        delegation_server_url: url::Url,
        full_scan_period: Duration,
        debounce_period: Duration,
        batch_size: usize,
    ) -> Self {
        DelegationExtension {
            cancellation_token,
            core_api,
            delegation_server_url,
            full_scan_period,
            debounce_period,
            batch_size,
        }
    }
}
#[async_trait]
impl Extension for DelegationExtension {
    async fn references_submission(
        &self,
        submission: SubmissionId,
        conn: &mut Writer<NoTransaction>,
    ) -> sqlx::Result<bool> {
        query_scalar!(
            r#"
            SELECT EXISTS(SELECT 1 FROM delegated_submissions WHERE submission_id = $1) AS "exists: bool"
            "#,
            submission
        )
            .fetch_one(conn.get_inner())
            .await
    }

    fn bind_router(&self, router: Router) -> Router {
        let delegation_routes = ServerState::new(
            self.cancellation_token.clone(),
            self.core_api.clone(),
            self.delegation_server_url.clone(),
            self.full_scan_period,
            self.debounce_period,
            self.batch_size,
        )
        .run_background()
        .build_router();

        router.nest("/delegation", delegation_routes)
    }
}
