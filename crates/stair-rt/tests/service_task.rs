// SPDX-License-Identifier: Apache-2.0
//! Public-API integration tests for [`stair_rt::ServiceTask`].
//!
//! These exercise composition the way a binary would — reverse-order join,
//! named handles, sibling isolation, spawn kinds — without re-testing the
//! unit cases in `src/task.rs`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use stair_rt::{CancellationToken, ServiceTask, catch_unwind_async};

#[tokio::test(start_paused = true)]
async fn shutdown_in_reverse_start_order_drains_last_spawned_first() {
    // Arrange
    let root = CancellationToken::new();
    let order = Arc::new(AtomicUsize::new(0));

    let first = {
        let order = Arc::clone(&order);
        ServiceTask::spawn_child("first", &root, |token| async move {
            token.cancelled().await;
            // Slow drain so a wrong shutdown order would finish "second" first.
            tokio::time::sleep(Duration::from_millis(50)).await;
            order
                .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
                .expect("first must drain after second");
        })
    };

    let second = {
        let order = Arc::clone(&order);
        ServiceTask::spawn_temporary("second", &root, |token| async move {
            token.cancelled().await;
            order
                .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
                .expect("second must drain first");
        })
    };

    // Act — reverse start order: second then first
    assert!(second.shutdown().await.is_ok());
    assert!(first.shutdown().await.is_ok());

    // Assert
    assert_eq!(order.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn name_is_preserved_on_the_public_handle() {
    // Arrange
    let root = CancellationToken::new();
    let task = ServiceTask::spawn_child("heartbeat", &root, |token| async move {
        token.cancelled().await;
    });

    // Act / Assert
    assert_eq!(task.name(), "heartbeat");
    assert!(task.shutdown().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn shutting_down_one_task_does_not_cancel_a_sibling() {
    // Arrange
    let root = CancellationToken::new();
    let sibling_cancelled = Arc::new(AtomicBool::new(false));

    let target = ServiceTask::spawn_temporary("target", &root, |token| async move {
        token.cancelled().await;
    });

    let sibling = {
        let sibling_cancelled = Arc::clone(&sibling_cancelled);
        ServiceTask::spawn_child("sibling", &root, |token| async move {
            tokio::select! {
                () = token.cancelled() => {
                    sibling_cancelled.store(true, Ordering::SeqCst);
                }
                () = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
        })
    };

    // Act
    assert!(target.shutdown().await.is_ok());
    // Give the sibling a moment; if its token were cancelled it would flag.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Assert — sibling still running (its child token was not cancelled)
    assert!(
        !sibling_cancelled.load(Ordering::SeqCst),
        "shutting down one ServiceTask must not cancel a sibling's child token"
    );
    assert!(sibling.shutdown().await.is_ok());
    assert!(
        sibling_cancelled.load(Ordering::SeqCst),
        "sibling must observe cancel once its own shutdown runs"
    );
}

#[tokio::test]
async fn disposable_job_boundary_composes_with_spawn_temporary() {
    // Arrange — multi-job worker pattern: temporary slot + catch_unwind_async
    let root = CancellationToken::new();
    let saw_job_failure = Arc::new(AtomicBool::new(false));

    let job = {
        let saw_job_failure = Arc::clone(&saw_job_failure);
        ServiceTask::spawn_temporary("actor", &root, |_token| async move {
            if catch_unwind_async(async {
                panic!("one job");
            })
            .await
            .is_err()
            {
                saw_job_failure.store(true, Ordering::SeqCst);
            }
        })
    };

    // Act / Assert — joins Ok; failure is data, not JoinError::is_panic
    assert!(job.shutdown().await.is_ok());
    assert!(saw_job_failure.load(Ordering::SeqCst));
}
