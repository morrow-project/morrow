use super::work_scheduler::*;
use std::sync::Arc;

#[test]
fn control_and_foreground_budgets_are_independent() {
    let mut scheduler = WorkScheduler::new([
        (
            WorkClass::Control,
            WorkBudget {
                max_records: 1,
                max_bytes: 10,
                max_concurrency: 1,
            },
        ),
        (
            WorkClass::Foreground,
            WorkBudget {
                max_records: 1,
                max_bytes: 10,
                max_concurrency: 1,
            },
        ),
    ]);
    assert!(scheduler.try_reserve(WorkClass::Control, 1, 10));
    assert!(scheduler.try_reserve(WorkClass::Foreground, 1, 10));
    assert!(!scheduler.try_reserve(WorkClass::Foreground, 1, 1));
    assert_eq!(scheduler.usage(WorkClass::Foreground).rejected, 1);
    scheduler.release(WorkClass::Foreground, 1, 10);
    assert!(scheduler.try_reserve(WorkClass::Foreground, 1, 1));
}

#[test]
fn retention_budget_saturates_and_releases() {
    let mut scheduler = WorkScheduler::new([(
        WorkClass::Retention,
        WorkBudget {
            max_records: u64::MAX,
            max_bytes: u64::MAX,
            max_concurrency: 1,
        },
    )]);
    assert!(scheduler.try_reserve(WorkClass::Retention, 0, 0));
    assert!(!scheduler.try_reserve(WorkClass::Retention, 0, 0));
    assert_eq!(scheduler.usage(WorkClass::Retention).rejected, 1);
    scheduler.release(WorkClass::Retention, 0, 0);
    assert!(scheduler.try_reserve(WorkClass::Retention, 0, 0));
}

#[test]
fn catch_up_budget_limits_concurrent_recovery() {
    let mut scheduler = WorkScheduler::new([(
        WorkClass::CatchUp,
        WorkBudget {
            max_records: 4,
            max_bytes: 256,
            max_concurrency: 1,
        },
    )]);
    assert!(scheduler.try_reserve(WorkClass::CatchUp, 4, 128));
    assert!(!scheduler.try_reserve(WorkClass::CatchUp, 1, 1));
    assert_eq!(scheduler.usage(WorkClass::CatchUp).rejected, 1);
    scheduler.release(WorkClass::CatchUp, 4, 128);
    assert!(scheduler.try_reserve(WorkClass::CatchUp, 2, 64));
}

#[tokio::test]
async fn waiting_acquire_resumes_when_capacity_is_released_without_counting_rejections() {
    let scheduler = Arc::new(tokio::sync::Mutex::new(WorkScheduler::new([(
        WorkClass::Foreground,
        WorkBudget {
            max_records: u64::MAX,
            max_bytes: u64::MAX,
            max_concurrency: 1,
        },
    )])));
    let first = WorkReservation::try_acquire(scheduler.clone(), WorkClass::Foreground, 1, 10)
        .await
        .unwrap();
    let waiter = tokio::spawn(WorkReservation::acquire_waiting(
        scheduler.clone(),
        WorkClass::Foreground,
        1,
        10,
    ));

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert!(
        !waiter.is_finished(),
        "waiter must block while the budget is full"
    );

    drop(first);
    let second = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
        .await
        .expect("waiter resumes after release")
        .unwrap();
    assert_eq!(
        scheduler
            .lock()
            .await
            .usage(WorkClass::Foreground)
            .concurrency,
        1
    );
    drop(second);
    assert_eq!(
        scheduler.lock().await.usage(WorkClass::Foreground).rejected,
        0
    );
}
