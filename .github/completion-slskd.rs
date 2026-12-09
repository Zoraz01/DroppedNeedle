// Deliver the same event body slskd sends. One file finishes before the
// requested recording in the same transfer batch.
#[tokio::test]
#[ignore]
async fn slskd_file_event_waits_for_the_requested_recording() {
    use droppedneedle_testkit::slskd::MockSlskd;
    let e = editions(19, &fixture_lengths());
    let rig = join_rig(vec![e.new.clone()]).await;
    let recording = &e.new.tracks[1].recording_id;
    let wanted = stage_song(
        &rig,
        TASK,
        &e,
        (&e.new.id, &e.group),
        Some(recording),
        "user",
    )
    .await;
    let other = rig.landed(TASK, &e.new, 0, FIXTURES[0]);
    let platform = &rig._grounds.0;
    let mock = MockSlskd::start().await.unwrap();
    save_slskd(&platform.settings, &mock.base_url());
    save_policy(&platform.settings, |p| p.max_concurrent_downloads = 1);
    let worker = worker_with(
        platform,
        rig.fixed.host.clone(),
        rig.acquire.journal.clone(),
        &platform.settings,
        rig.downloads.clone(),
        rig.targets.clone(),
        rig.acquire.landing.clone(),
        Default::default(),
        platform.events.clone(),
    );
    let peer = "fixture-peer";
    let remote = |p: &Path| {
        format!(
            r"@@music\{TASK}\{}",
            p.file_name().unwrap().to_str().unwrap()
        )
    };
    let r1 = remote(&other);
    let r2 = remote(&wanted);
    let n1 = std::fs::metadata(&other).unwrap().len() as i64;
    let n2 = std::fs::metadata(&wanted).unwrap().len() as i64;
    let pending = rig
        .downloads
        .parent()
        .unwrap()
        .join("still-downloading.flac");
    std::fs::rename(&wanted, &pending).unwrap();
    mock.inject_transfer(peer, &r1, n1, "Completed, Succeeded", None, None);
    mock.inject_transfer_progress(peer, &r2, n2, n2 / 2, "InProgress", None, None);
    let handle = SourceHandle {
        username: peer.into(),
        job_name: JOB.into(),
        filenames: vec![r1.clone(), r2.clone()],
        sizes: vec![n1, n2],
        ..SourceHandle::new(SourceTag::Soulseek)
    };
    let now = platform.clock.now_secs();
    rig.acquire
        .journal
        .run("test.slskd_live", move |store| {
            store.insert_attempt(
                "soulseek-a0",
                TASK,
                "soulseek",
                0,
                JOB,
                &serde_json::to_string(&handle).unwrap(),
                AttemptState::Acquiring,
                now,
            )?;
            store.set_task_source(TASK, "soulseek", Some(peer), now)?;
            store.transition_task(TASK, TaskStatus::Downloading, now, None)
        })
        .await
        .unwrap();
    let admin = with_test_principal(
        downloads_router(worker.clone()).unwrap(),
        test_principal("u-ada", Role::Admin, "timing", SessionKind::Standard),
    );
    spawn_download_worker(worker.clone(), &platform.supervisor).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while rig.task(TASK).await.last_polled_at.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let before = mock.statuses().requests();
    assert_eq!(post(&admin).await, StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(8), async {
        while mock.statuses().requests() == before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(decisions(&rig.acquire, TASK).is_empty());
    assert!(files_under(&rig.music, "flac").is_empty());
    mock.reset();
    std::fs::rename(&pending, &wanted).unwrap();
    mock.inject_transfer(peer, &r1, n1, "Completed, Succeeded", None, None);
    mock.inject_transfer(peer, &r2, n2, "Completed, Succeeded", None, None);
    let finish = Instant::now();
    assert_eq!(post(&admin).await, StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(12), async {
        while decisions(&rig.acquire, TASK).is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("slskd completed batch imports before the normal poll");
    let elapsed = finish.elapsed();
    worker.wait_for_landings().await;
    platform.supervisor.shutdown(Duration::from_secs(5)).await;
    assert_eq!(decisions(&rig.acquire, TASK), imported());
    let published = files_under(&rig.music, "flac");
    let [path] = published.as_slice() else {
        panic!("expected exactly the requested song: {published:?}")
    };
    let (tags, _) = droppedneedle_library::tags::read::read_scan_metadata(
        track_file(path),
        droppedneedle_library::tags::format_for_path(path).unwrap(),
    )
    .unwrap();
    assert_eq!(tags.musicbrainz_recording_id.as_ref(), Some(recording));
    assert_eq!(
        rig.acquire.journal.read_attempts(TASK).await.unwrap().len(),
        1
    );
    println!(
        "completion-slskd finish_to_verified_ms={} batch_files=2 indexed=1 attempts=1",
        elapsed.as_millis()
    );
}
