use super::*;
use crate::diagnostics::safe_label;

fn entry(seq: u64) -> Record {
    Record {
        at: "2026-11-29T00:00:00.000Z".into(),
        launch_id: "first".into(),
        sequence: seq,
        event: Event::queued("Error", "queue-full-peer-id-9", 2),
    }
}

#[test]
fn rotates_at_exact_byte_boundary_and_midnight_and_prunes_only_owned_segments() {
    let dir = tempfile::tempdir().unwrap();
    let day: NaiveDate = "2026-11-28".parse().unwrap();
    let bytes = serde_json::to_vec(&entry(1)).unwrap().len() as u64 + 1;
    let archive = Archive {
        dir: dir.path().into(),
        segment: bytes * 2,
        budget: bytes * 4,
    };
    let other = dir.path().join("someone-elses-log.jsonl");
    fs::write(&other, "keep").unwrap();
    archive.append_on(&entry(1), day).unwrap();
    archive.append_on(&entry(2), day).unwrap();
    assert_eq!(archive.segments().unwrap()[0].3, bytes * 2);
    archive.append_on(&entry(3), day).unwrap();
    let next = day.succ_opt().unwrap();
    archive.append_on(&entry(4), next).unwrap();
    let segments = archive.segments().unwrap();
    assert_eq!(
        segments.iter().map(|s| (s.0, s.1)).collect::<Vec<_>>(),
        [(day, 1), (day, 2), (next, 1)]
    );
    archive.append_on(&entry(5), next).unwrap();
    let segments = archive.segments().unwrap();
    assert_eq!(segments.len(), 2);
    assert_eq!(segments[0].1, 2);
    assert!(segments.iter().map(|s| s.3).sum::<u64>() <= archive.budget);
    archive
        .append_on(&entry(6), day.checked_add_days(Days::new(14)).unwrap())
        .unwrap();
    let segments = archive.segments().unwrap();
    assert_eq!(segments[0].0, next);
    assert_eq!(fs::read_to_string(other).unwrap(), "keep");
}

#[test]
fn simultaneous_launches_reuse_the_daily_segment_and_export_their_own_history() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("logs");
    {
        let barrier = std::sync::Barrier::new(2);
        let run = |i| {
            let log = DesktopLog::start(dir.clone(), |_| {}).unwrap();
            barrier.wait();
            for n in 0..100 {
                log.record(Event::info("queue.added", "Added a song.").field("position", n));
            }
            let export = root.path().join(format!("launch-{i}.jsonl"));
            log.export(export.clone()).unwrap();
            let exported = fs::read_to_string(export).unwrap();
            let rows = exported
                .lines()
                .map(|s| serde_json::from_str::<Record>(s).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(rows.len(), 101);
            assert!(
                rows.iter()
                    .enumerate()
                    .all(|(i, r)| r.launch_id == log.launch_id && r.sequence == i as u64 + 1)
            );
            log.close();
        };
        thread::scope(|threads| {
            let left = threads.spawn(|| run(1));
            run(2);
            left.join().unwrap();
        });
    }
    let log = DesktopLog::start(dir.clone(), |_| {}).unwrap();
    let id = log.launch_id.clone();
    log.close();
    let archive = Archive::new(dir);
    let segments = archive.segments().unwrap();
    assert_eq!(segments.len(), 1);
    assert_eq!(
        fs::read_to_string(&segments[0].2).unwrap().lines().count(),
        206
    );
    let rows = archive.records(&id).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[&2].event.code, "system.stopped");
}

#[test]
fn restart_repairs_a_partial_line_and_reports_the_loss() {
    let temp = tempfile::tempdir().unwrap();
    let archive = Archive::new(temp.path().into());
    archive.append(&entry(1)).unwrap();
    let path = &archive.segments().unwrap()[0].2;
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(b"{\"at\":\"unfinished").unwrap();
    drop(file);
    let log = DesktopLog::start(temp.path().into(), |_| {}).unwrap();
    let id = log.launch_id.clone();
    log.close();
    assert_eq!(archive.records("first").unwrap().len(), 1);
    assert_eq!(
        archive
            .records(&id)
            .unwrap()
            .values()
            .filter(|r| r.event.code == "system.partial_record")
            .count(),
        1
    );
    assert!(
        fs::read_to_string(path)
            .unwrap()
            .lines()
            .all(|line| serde_json::from_str::<Record>(line).is_ok())
    );
}

#[test]
fn queue_popup_keeps_the_title_while_the_journal_only_receives_safe_labels() {
    let title = "歌手 A & B / 100%: Encore? #2";
    let event = Event::queued(title, "queue-item", 3);
    let feedback = event.live_feedback().unwrap();
    let popup = serde_json::to_value(crate::core::FrontendEvent::Log(feedback)).unwrap();
    assert_eq!(popup["type"], "log");
    assert_eq!(
        popup["payload"]["message"],
        format!("Added “{title}” at queue position 3.")
    );
    assert_eq!(popup["payload"]["details"]["track"], "[private label]");
    assert!(!format!("{event:?}").contains(title));
    assert!(!serde_json::to_string(&event).unwrap().contains(title));
    assert!(
        Event::info("playback.waiting", "Waiting")
            .live_feedback()
            .is_none()
    );
    assert!(
        Event::detail("network.link_closed", "Closed")
            .live_feedback()
            .is_none()
    );

    let temp = tempfile::tempdir().unwrap();
    let log = DesktopLog::start(temp.path().join("logs"), |_| {}).unwrap();
    log.record(event);
    let snapshot = log.snapshot().unwrap();
    let queued = &snapshot
        .iter()
        .find(|r| r.event.code == "queue.added")
        .unwrap()
        .event;
    assert_eq!(
        queued.message,
        "Added “[private label]” at queue position 3."
    );
    assert_eq!(queued.live_feedback().unwrap().message, queued.message);
    let path = temp.path().join("report.jsonl");
    log.export(path.clone()).unwrap();
    log.close();
    let archive = Archive::new(temp.path().join("logs"));
    for file in [&archive.segments().unwrap()[0].2, &path] {
        let text = fs::read_to_string(file).unwrap();
        assert!(text.contains(&queued.message));
        assert!(!text.contains(title));
    }
}

#[test]
fn disk_and_export_have_the_same_private_structured_records() {
    let temp = tempfile::tempdir().unwrap();
    let log = DesktopLog::start(temp.path().join("logs"), |_| {}).unwrap();
    let peer = "12D3KooWSensitivePeer012345678901234567890123456789";
    let raw = r"C:\Users\SecretUser\Song.mp3";
    let url = "https://secret.example/media?token=private";
    let secret = format!(
        "decode failed at {raw} from 192.0.2.142, {url}, Authorization: Bearer PrivateToken"
    );
    let track = Event::queued("Error", peer, 1);
    assert_eq!(track.level, Level::Info);
    assert!(!track.diagnostic);
    log.record(track);
    log.record(
        Event::error("playback.listener_failed", "Local playback stopped.")
            .cause(&secret)
            .label("room", "Listening room")
            .label("track", raw)
            .reference("operation", format!("op-{peer}")),
    );
    log.record(Event::detail("network.link_closed", "A peer link closed.").reference("peer", peer));
    for label in [raw, url, "::1", "192.0.2.142", "Bearer PrivateToken", peer] {
        assert_eq!(safe_label(label), "[private label]");
    }
    let path = temp.path().join("report.jsonl");
    log.export(path.clone()).unwrap();
    let id = log.launch_id.clone();
    log.close();
    let archive = Archive::new(temp.path().join("logs"));
    let native = fs::read_to_string(&archive.segments().unwrap()[0].2).unwrap();
    let exported = fs::read_to_string(path).unwrap();
    assert!(native.starts_with(&exported));
    for forbidden in [peer, raw, url, "SecretUser", "192.0.2.142", "PrivateToken"] {
        assert!(!native.contains(forbidden));
        assert!(!exported.contains(forbidden));
    }
    let records = archive.records(&id).unwrap();
    assert_eq!(records[&3].event.details["cause"], "Audio decoding failed");
    assert!(records[&4].event.diagnostic);
    assert_eq!(records[&3].event.details["room"], "Listening room");
}

#[test]
fn storage_failure_keeps_the_live_timeline_and_replays_it_on_recovery() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("logs");
    fs::write(&path, b"not a directory").unwrap();
    let (tx, rx) = mpsc::channel();
    let log = DesktopLog::start(path.clone(), move |r| {
        tx.send(r.event.code.clone()).unwrap();
    })
    .unwrap();
    log.record(Event::info("queue.added", "Added a song."));
    let snapshot = log.snapshot().unwrap();
    assert_eq!(
        snapshot
            .iter()
            .filter(|r| r.event.code == "system.storage_failed")
            .count(),
        1
    );
    assert!(snapshot.iter().any(|r| r.event.code == "queue.added"));
    log.export(temp.path().join("offline-export.jsonl"))
        .unwrap();
    fs::remove_file(&path).unwrap();
    while rx.recv_timeout(Duration::from_secs(4)).unwrap() != "system.storage_recovered" {}
    let id = log.launch_id.clone();
    log.close();
    let persisted = Archive::new(path).records(&id).unwrap();
    assert_eq!(persisted.len(), 5);
    assert_eq!(persisted[&3].event.code, "queue.added");
}

#[test]
fn repeats_are_scoped_and_recovery_reports_total_and_elapsed_time() {
    let start = Instant::now();
    for (code, resolved, key) in [
        ("network.peer_dial_failed", "network.peer_connected", "peer"),
        ("playback.waiting", "playback.committed", "operation"),
        ("media.source_missing", "media.source_recovered", "source"),
        ("network.relay_repair", "network.circuit_connected", "peer"),
        ("output.unavailable", "output.recovered", ""),
    ] {
        let mut repeats = Repeats::default();
        let event = |id| {
            let e = Event::warn(code, "Waiting for recovery.").cause("suspended by remote");
            if key.is_empty() {
                e
            } else {
                e.reference(key, id)
            }
        };
        assert!(repeats.accept(event("a"), start).is_some());
        if !key.is_empty() {
            assert!(repeats.accept(event("b"), start).is_some());
        }
        for sec in 1..30 {
            assert!(
                repeats
                    .accept(event("a"), start + Duration::from_secs(sec))
                    .is_none()
            );
        }
        assert!(
            repeats
                .summaries(start + Duration::from_secs(29), false)
                .is_empty()
        );
        let summary = repeats.summaries(start + WINDOW, false);
        assert_eq!(summary.len(), 1);
        assert_eq!(summary[0].details["additional_occurrences"], 29);
        let mut recovery = Event::info(resolved, "Recovered.").recovers(code);
        if !key.is_empty() {
            recovery = recovery.reference(key, "a");
        }
        let e = repeats
            .accept(recovery, start + Duration::from_secs(42))
            .unwrap();
        assert_eq!(e.details["occurrences"], 30);
        assert_eq!(e.details["elapsed_ms"], 42000);
        assert!(
            repeats
                .accept(event("a"), start + Duration::from_secs(43))
                .is_some()
        );
    }
}

#[test]
fn export_includes_persisted_rows_older_than_the_live_buffer() {
    let root = tempfile::tempdir().unwrap();
    let log = DesktopLog::start(root.path().join("logs"), |_| {}).unwrap();
    let count = MEMORY_LIMIT + 20;
    for n in 0..count {
        log.record(Event::info("queue.added", "Added a song.").field("position", n));
    }
    let export = root.path().join("launch.jsonl");
    log.export(export.clone()).unwrap();
    let text = fs::read_to_string(export).unwrap();
    assert_eq!(text.lines().count(), count + 1);
    assert!(text.lines().next().unwrap().contains("system.started"));
    assert_eq!(
        serde_json::from_str::<Record>(text.lines().last().unwrap())
            .unwrap()
            .event
            .details["position"],
        count - 1
    );
    log.close();
}
