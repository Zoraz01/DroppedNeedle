// Fork comparison: keep a provider search parked while another recording finishes.
async fn finish_during_lookup(notify: bool) {
    use crate::common::auth::{test_principal, with_test_principal};
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use droppedneedle_acquire::downloads::worker::spawn_download_worker;
    use droppedneedle_auth::{Role, session::store::SessionKind};
    use droppedneedle_kernel::{
        clock::SystemClock,
        jobs::{CancellationToken, Supervisor},
    };
    use tower::ServiceExt;
    let gate = Arc::new(Semaphore::new(0));
    let rig = Rig::new(2, [Duration::ZERO; 2], Some(gate.clone())).await;
    let supervisor = Supervisor::new(Arc::new(SystemClock), CancellationToken::new());
    spawn_download_worker(rig.worker.clone(), &supervisor).unwrap();
    tokio::time::timeout(Duration::from_secs(10), rig.traffic.slow_entered.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), rig.traffic.fast_added.notified())
        .await
        .unwrap();
    rig.wait_for_attempt(SONGS[1]).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(rig.verified().is_empty());
    let router = droppedneedle_acquire::test_support::downloads_router(rig.worker.clone()).unwrap();
    let admin = with_test_principal(
        router,
        test_principal("u-ada", Role::Admin, "timing", SessionKind::Standard),
    );
    let finished = Instant::now();
    if notify {
        let response = admin
            .oneshot(
                Request::post("/api/v3/downloads/client-complete")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
    }
    tokio::time::timeout(Duration::from_secs(if notify { 12 } else { 45 }), async {
        loop {
            if rig.verified().contains(&mbid(3, 1)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("independent exact recording was published while lookup was held");
    let elapsed = finished.elapsed();
    let adds = rig.traffic.adds.lock().unwrap().clone();
    assert_eq!(adds, [SONGS[1]]);
    assert_eq!(rig.verified(), BTreeSet::from([mbid(3, 1)]));
    println!(
        "completion-contention notification={notify} finish_to_verified_ms={} client_adds={} indexed=1",
        elapsed.as_millis(),
        adds.len()
    );
    rig.acquire.dispatch.cancel(SONGS[0]).await.unwrap();
    gate.add_permits(1);
    supervisor.shutdown(Duration::from_secs(8)).await;
}

#[tokio::test]
#[ignore]
async fn blocked_search_periodic_completion() {
    finish_during_lookup(false).await;
}

#[tokio::test]
#[ignore]
async fn blocked_search_notified_completion() {
    finish_during_lookup(true).await;
}
