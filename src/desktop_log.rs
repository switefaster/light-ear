//! Single-writer desktop journal. The interprocess file lock covers rotation,
//! pruning, append and export snapshots, including partial-line recovery.
#[cfg(test)]
mod tests;
use crate::diagnostics::{Event, Level};
use chrono::{Days, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

const MIB: u64 = 1024 * 1024;
const MEMORY_LIMIT: usize = 2048;
const WINDOW: Duration = Duration::from_secs(30);
#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct Record {
    pub at: String,
    pub launch_id: String,
    pub sequence: u64,
    #[serde(flatten)]
    pub event: Event,
}

struct Archive {
    dir: PathBuf,
    segment: u64,
    budget: u64,
}
impl Archive {
    fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            segment: 5 * MIB,
            budget: 50 * MIB,
        }
    }
    fn lock(&self) -> io::Result<File> {
        fs::create_dir_all(&self.dir)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.dir.join("desktop-journal.lock"))?;
        // Queue for the OS lock. Dropping a batch on a short lock timeout would
        // lose the end of a launch if another instance were exporting or flushing.
        lock.lock()?;
        Ok(lock)
    }
    fn segments(&self) -> io::Result<Vec<(NaiveDate, u32, PathBuf, u64)>> {
        let mut segments = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            let Some((day, index)) = name.to_str().and_then(segment_name) else {
                continue;
            };
            segments.push((day, index, entry.path(), entry.metadata()?.len()));
        }
        segments.sort_unstable();
        Ok(segments)
    }
    fn append(&self, record: &Record) -> io::Result<bool> {
        self.append_on(record, Utc::now().date_naive())
    }
    fn append_on(&self, record: &Record, day: NaiveDate) -> io::Result<bool> {
        let mut line = serde_json::to_vec(record)?;
        line.push(b'\n');
        let size = line.len() as u64;
        if size > self.segment {
            return Err(io::Error::other("oversize log event"));
        }
        let _guard = self.lock()?;
        let mut segments = self.segments()?;
        let mut total: u64 = segments.iter().map(|s| s.3).sum();
        let mut index = 1;
        let mut repaired = false;
        let mut reuse = false;
        if let Some((_, last_index, path, length)) = segments.iter_mut().rev().find(|s| s.0 == day)
        {
            let used = repair_tail(path, *length)?;
            repaired = used < *length;
            total -= *length - used;
            *length = used;
            reuse = used + size <= self.segment;
            index = *last_index + u32::from(!reuse);
        } else if let Some((_, _, path, length)) = segments.last_mut() {
            // A crash just before midnight can leave yesterday's segment incomplete.
            let used = repair_tail(path, *length)?;
            repaired = used < *length;
            total -= *length - used;
            *length = used;
        }
        for (date, _, path, length) in segments {
            if date
                .checked_add_days(Days::new(14))
                .is_some_and(|expiry| expiry <= day)
                || total + size > self.budget
            {
                fs::remove_file(path)?;
                total -= length;
            }
        }
        let path = self.dir.join(format!("desktop-{day}-{index:06}.jsonl"));
        let mut file = if reuse {
            OpenOptions::new().append(true).open(path)?
        } else {
            OpenOptions::new()
                .append(true)
                .create_new(true)
                .open(path)?
        };
        let start = file.metadata()?.len();
        if let Err(err) = file.write_all(&line).and_then(|_| file.flush()) {
            file.set_len(start)?;
            return Err(err);
        }
        Ok(repaired)
    }
    fn records(&self, launch: &str) -> io::Result<BTreeMap<u64, Record>> {
        // Pin handles and lengths while pruning is excluded. Parse outside the
        // lock so a large export does not delay another instance's shutdown.
        let files = {
            let _guard = self.lock()?;
            self.segments()?
                .into_iter()
                .map(|(_, _, path, len)| Ok(File::open(path)?.take(len)))
                .collect::<io::Result<Vec<_>>>()?
        };
        let mut out = BTreeMap::new();
        for file in files {
            let mut reader = BufReader::new(file);
            let mut line = Vec::new();
            loop {
                line.clear();
                if reader.read_until(b'\n', &mut line)? == 0 {
                    break;
                }
                if line.last() != Some(&b'\n') {
                    break;
                }
                let record: Record = serde_json::from_slice(&line)?;
                if record.launch_id == launch {
                    out.insert(record.sequence, record);
                }
            }
        }
        Ok(out)
    }
}
fn segment_name(name: &str) -> Option<(NaiveDate, u32)> {
    let stem = name.strip_prefix("desktop-")?.strip_suffix(".jsonl")?;
    let (date, index) = stem.rsplit_once('-')?;
    if date.len() != 10 || index.len() != 6 || !index.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((date.parse().ok()?, index.parse().ok()?))
}
fn repair_tail(path: &Path, length: u64) -> io::Result<u64> {
    if length == 0 {
        return Ok(0);
    }
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    file.seek(SeekFrom::End(-1))?;
    let mut last = [0; 1];
    file.read_exact(&mut last)?;
    if last[0] == b'\n' {
        return Ok(length);
    }
    let mut end = length;
    let mut block = [0; 4096];
    while end > 0 {
        let start = end.saturating_sub(block.len() as u64);
        let bytes = &mut block[..(end - start) as usize];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(bytes)?;
        if let Some(pos) = bytes.iter().rposition(|b| *b == b'\n') {
            let valid = start + pos as u64 + 1;
            if valid < length {
                file.set_len(valid)?;
            }
            return Ok(valid);
        }
        end = start;
    }
    file.set_len(0)?;
    Ok(0)
}

#[derive(Default)]
struct Repeats(HashMap<(String, String), Occurrences>);
struct Occurrences {
    first: Instant,
    reported: Instant,
    last: Instant,
    count: u64,
    pending: u64,
    sample: Event,
}
fn scope(event: &Event) -> String {
    [
        "operation",
        "vote",
        "session",
        "peer",
        "source",
        "track",
        "room",
    ]
    .iter()
    .filter_map(|key| event.details.get(*key))
    .next()
    .map(|v| v.to_string())
    .unwrap_or_default()
}
impl Repeats {
    fn accept(&mut self, mut event: Event, now: Instant) -> Option<Event> {
        let scope = format!(
            "{}|{}",
            event
                .details
                .get("room")
                .and_then(|v| v.as_str())
                .unwrap_or(""),
            scope(&event)
        );
        if let Some(code) = event.resolves {
            if let Some(series) = self.0.remove(&(code.into(), scope.clone())) {
                let elapsed = now.duration_since(series.first);
                event = event
                    .field("occurrences", series.count)
                    .field("elapsed_ms", elapsed.as_millis() as u64);
                if series.count > 1 {
                    event
                        .message
                        .push_str(&format!(" Reported {} times.", series.count));
                }
                if elapsed.as_secs() > 0 {
                    event
                        .message
                        .push_str(&format!(" Waited {} s.", elapsed.as_secs()));
                }
                return Some(event);
            }
        }
        if event.recovery_only {
            return None;
        }
        if event.level != Level::Info || event.diagnostic || event.code == "playback.waiting" {
            let key = (event.code.clone(), scope);
            if let Some(series) = self.0.get_mut(&key) {
                series.count += 1;
                series.pending += 1;
                series.last = now;
                series.sample = event;
                return None;
            }
            self.0.insert(
                key,
                Occurrences {
                    first: now,
                    reported: now,
                    last: now,
                    count: 1,
                    pending: 0,
                    sample: event.clone(),
                },
            );
        }
        Some(event)
    }
    fn summaries(&mut self, now: Instant, closing: bool) -> Vec<Event> {
        let mut events = Vec::new();
        self.0.retain(|_, s| {
            if s.pending > 0 && (closing || now.duration_since(s.reported) >= WINDOW) {
                let mut e = s
                    .sample
                    .clone()
                    .field("additional_occurrences", s.pending)
                    .field("occurrences", s.count);
                e.message = format!(
                    "{} Repeated {} more {}.",
                    e.message,
                    s.pending,
                    if s.pending == 1 { "time" } else { "times" }
                );
                events.push(e);
                s.pending = 0;
                s.reported = now;
            }
            let open_incident = matches!(
                s.sample.code.as_str(),
                "output.unavailable"
                    | "network.member_unreachable"
                    | "network.isolated"
                    | "playback.quorum_lost"
                    | "media.source_missing"
            );
            !closing && (open_incident || now.duration_since(s.last) < Duration::from_secs(600))
        });
        events
    }
}

type Reply<T> = mpsc::Sender<T>;
enum Command {
    Event {
        event: Event,
        at: chrono::DateTime<Utc>,
        observed: Instant,
    },
    Snapshot(Reply<Vec<Record>>),
    Export(PathBuf, Reply<io::Result<()>>),
    Stop(Reply<()>),
}
pub struct DesktopLog {
    tx: mpsc::SyncSender<Command>,
    dropped: Arc<AtomicU64>,
    pub directory: PathBuf,
    pub launch_id: String,
}
impl DesktopLog {
    pub fn start(
        directory: PathBuf,
        notify: impl Fn(&Record) + Send + 'static,
    ) -> io::Result<Self> {
        let (tx, rx) = mpsc::sync_channel(4096);
        let dropped = Arc::new(AtomicU64::new(0));
        let launch_id = format!("{:032x}", rand::random::<u128>());
        let mut writer = Writer {
            archive: Archive::new(directory.clone()),
            launch: launch_id.clone(),
            sequence: 0,
            recent: VecDeque::new(),
            pending: VecDeque::new(),
            failed: false,
            lost: 0,
            repeats: Repeats::default(),
            room: None,
            notify,
        };
        let lost = dropped.clone();
        thread::Builder::new()
            .name("desktop-log".into())
            .spawn(move || writer.run(rx, lost))?;
        Ok(Self {
            tx,
            dropped,
            directory,
            launch_id,
        })
    }
    pub fn record(&self, event: Event) {
        if self
            .tx
            .try_send(Command::Event {
                event: event.into_log(),
                at: Utc::now(),
                observed: Instant::now(),
            })
            .is_err()
        {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn snapshot(&self) -> io::Result<Vec<Record>> {
        self.request(Command::Snapshot)
    }
    pub fn export(&self, path: PathBuf) -> io::Result<()> {
        self.request(|reply| Command::Export(path, reply))?
    }
    pub fn close(&self) {
        let _ = self.request(Command::Stop);
    }
    fn request<T>(&self, command: impl FnOnce(Reply<T>) -> Command) -> io::Result<T> {
        let (tx, rx) = mpsc::channel();
        self.tx
            .send(command(tx))
            .map_err(|_| io::Error::other("Log writer stopped"))?;
        rx.recv()
            .map_err(|_| io::Error::other("Log writer stopped"))
    }
}
struct Writer<F> {
    archive: Archive,
    launch: String,
    sequence: u64,
    recent: VecDeque<Record>,
    pending: VecDeque<Record>,
    failed: bool,
    lost: u64,
    repeats: Repeats,
    room: Option<String>,
    notify: F,
}
impl<F: Fn(&Record)> Writer<F> {
    fn push(&mut self, event: Event) {
        self.push_at(event, Utc::now());
    }
    fn push_at(&mut self, event: Event, at: chrono::DateTime<Utc>) {
        self.sequence += 1;
        let record = Record {
            at: at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            launch_id: self.launch.clone(),
            sequence: self.sequence,
            event,
        };
        (self.notify)(&record);
        if self.recent.len() == MEMORY_LIMIT {
            self.recent.pop_front();
        }
        self.recent.push_back(record.clone());
        if self.pending.len() == MEMORY_LIMIT {
            self.pending.pop_front();
            self.lost += 1;
        }
        self.pending.push_back(record);
    }
    fn flush(&mut self) {
        while let Some(record) = self.pending.front() {
            match self.archive.append(record) {
                Err(_) => {
                    if !self.failed {
                        self.failed = true;
                        self.push(Event::warn(
                                "system.storage_failed",
                                "Cannot save logs. Check free space and folder permissions. The live log remains available while saving retries."));
                    }
                    return;
                }
                Ok(repaired) => {
                    self.pending.pop_front();
                    if repaired {
                        self.push(Event::warn(
                                "system.partial_record",
                                "An interrupted write left an incomplete log entry. The incomplete entry was discarded."));
                    }
                    if self.failed {
                        self.failed = false;
                        self.push(Event::info(
                            "system.storage_recovered",
                            "Automatic log saving resumed.",
                        ));
                    }
                }
            }
        }
    }
    fn timeline(&self) -> io::Result<Vec<Record>> {
        let mut records = self.archive.records(&self.launch)?;
        for r in &self.recent {
            records.insert(r.sequence, r.clone());
        }
        Ok(records.into_values().collect())
    }
    fn export(&self, path: PathBuf) -> io::Result<()> {
        let parent = path
            .parent()
            .ok_or_else(|| io::Error::other("Select a file"))?;
        if parent.canonicalize().ok() == self.archive.dir.canonicalize().ok()
            && path.file_name().and_then(|s| s.to_str()).is_some_and(|s| {
                segment_name(&s.to_ascii_lowercase()).is_some()
                    || s.eq_ignore_ascii_case("desktop-journal.lock")
            })
        {
            return Err(io::Error::other(
                "Choose a file outside the managed log segments",
            ));
        }
        let records = match self.timeline() {
            Ok(records) => records,
            Err(_) if self.sequence == self.recent.len() as u64 => {
                self.recent.iter().cloned().collect()
            }
            Err(e) => return Err(e),
        };
        let mut temp = tempfile::NamedTempFile::new_in(parent)?;
        for r in records {
            serde_json::to_writer(&mut temp, &r)?;
            temp.write_all(b"\n")?;
        }
        temp.flush()?;
        temp.persist(path)?;
        Ok(())
    }
    fn run(&mut self, rx: mpsc::Receiver<Command>, dropped: Arc<AtomicU64>) {
        self.push(
            Event::info("system.started", "Light-ear started.")
                .label("version", env!("CARGO_PKG_VERSION")),
        );
        self.flush();
        let mut last = Instant::now();
        loop {
            let command = rx.recv_timeout(Duration::from_secs(1).saturating_sub(last.elapsed()));
            let now = Instant::now();
            let lost = dropped.swap(0, Ordering::Relaxed);
            if lost > 0 {
                self.push(loss(lost));
            }
            let mut closing = None;
            match command {
                Ok(Command::Event {
                    event: mut e,
                    at,
                    observed,
                }) => {
                    match e.code.as_str() {
                        "network.room_joined" => {
                            self.room = e
                                .details
                                .get("room")
                                .and_then(|v| v.as_str())
                                .map(str::to_owned)
                        }
                        "network.room_left" => self.room = None,
                        _ => {}
                    }
                    if matches!(
                        e.category.as_str(),
                        "playback" | "media" | "vote" | "queue" | "sync"
                    ) && let Some(room) = &self.room
                    {
                        e.details.insert("room".into(), room.clone().into());
                    }
                    if let Some(e) = self.repeats.accept(e, observed) {
                        let urgent = e.level == Level::Error;
                        self.push_at(e, at);
                        if !self.failed && (urgent || self.pending.len() >= 128) {
                            self.flush();
                        }
                    }
                }
                Ok(Command::Snapshot(reply)) => {
                    let records = self
                        .timeline()
                        .unwrap_or_else(|_| self.recent.iter().cloned().collect());
                    let _ = reply.send(records);
                }
                Ok(Command::Export(path, reply)) => {
                    let result = self.export(path);
                    let _ = reply.send(result);
                }
                Ok(Command::Stop(reply)) => closing = Some(Some(reply)),
                Err(mpsc::RecvTimeoutError::Disconnected) => closing = Some(None),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
            if last.elapsed() >= Duration::from_secs(1) || closing.is_some() {
                if self.lost > 0 {
                    let count = std::mem::take(&mut self.lost);
                    // Reserve space for the loss notice itself before reporting the exact total.
                    let extra = if self.pending.len() == MEMORY_LIMIT {
                        self.pending.pop_front();
                        1
                    } else {
                        0
                    };
                    self.push(loss(count + extra));
                }
                for e in self.repeats.summaries(now, closing.is_some()) {
                    self.push(e);
                }
                if closing.is_some() {
                    self.push(Event::info("system.stopped", "Light-ear closed."));
                }
                self.flush();
                last = Instant::now();
            }
            if let Some(reply) = closing {
                if !self.pending.is_empty() {
                    let count = self.pending.len() as u64 + self.lost;
                    let warning = loss(count);
                    eprintln!("{}", warning.message);
                    self.push(warning);
                }
                if let Some(reply) = reply {
                    let _ = reply.send(());
                }
                break;
            }
        }
    }
}
fn loss(count: u64) -> Event {
    Event::warn(
        "system.records_lost",
        format!("{count} log entries could not be saved."),
    )
    .field("lost_records", count)
}
