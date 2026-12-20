//! Task propagation (P2, T3.5): a task that outlives its caller keeps the caller's operation.

use std::future::Future;

use opentelemetry::{Context, context::FutureExt};
use tokio::task::JoinHandle;

/// Spawns `future` inside the `Context` of the caller, so the task reads the caller's
/// operation. A plain `tokio::spawn` task starts with an empty `Context`.
pub fn spawn_in_context<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::spawn(future.with_context(Context::current()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operation::{OperationContext, current_operation, with_operation};

    #[tokio::test]
    async fn spawned_task_keeps_operation() {
        let op = OperationContext::mint();
        let cx = with_operation(&Context::new(), op.clone());
        let (kept, plain) = async {
            let kept = spawn_in_context(async { current_operation() })
                .await
                .unwrap();
            let plain = tokio::spawn(async { current_operation() }).await.unwrap();
            (kept, plain)
        }
        .with_context(cx)
        .await;
        assert_eq!(kept, Some(op));
        assert_eq!(plain, None);
    }
}
