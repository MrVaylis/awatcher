//! Локальная очередь: принятие только после commit, удаление только после ACK.

use anyhow::{anyhow, ensure, Context, Result};
use aw_client_rust::Event;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::ErrorKind,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::Semaphore;
use uuid::Uuid;

const APPLICATION_ID: i32 = 0x41574f31;
const SCHEMA_VERSION: i32 = 1;
const MAX_RECORDS: i64 = 4096;
const MAX_BYTES: i64 = 16 * 1024 * 1024;
const MAX_BODY_BYTES: usize = 256 * 1024;

#[derive(Serialize, Deserialize)]
pub(crate) struct Pulse {
    pub request_id: String,
    pub event: Event,
    pub pulsetime: f64,
}

pub(crate) struct Pending {
    pub sequence: i64,
    pub body: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    Accepted,
    Full,
}

struct Store {
    db: Connection,
    _lock: Option<File>,
}

fn verify_private(path: &Path, directory: bool) -> Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    ensure!(
        (if directory {
            metadata.is_dir()
        } else {
            metadata.is_file() && metadata.nlink() == 1
        }) && metadata.mode() & 0o077 == 0
            && metadata.uid() == unsafe { libc::geteuid() },
        "Outbox path is not a private regular {}: {}",
        if directory { "directory" } else { "file" },
        path.display()
    );
    Ok(())
}

fn private_dir(path: &Path) -> Result<()> {
    match DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => {
            File::open(path.parent().context("Outbox has no parent")?)?.sync_all()?;
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    verify_private(path, true)
}

fn private_file(path: &Path, create: bool) -> Result<File> {
    if path.exists() || fs::symlink_metadata(path).is_ok() {
        verify_private(path, false)?;
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(create)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)?;
    verify_private(path, false)?;
    Ok(file)
}

impl Store {
    fn open(root: &Path, identity: &str, policy: &str) -> Result<Self> {
        ensure!(root.is_absolute(), "Outbox root must be absolute");
        fs::create_dir_all(root.parent().context("Outbox root has no parent")?)?;
        private_dir(root)?;
        let directory = root.join(format!("{:x}", Sha256::digest(identity.as_bytes())));
        private_dir(&directory)?;
        let lock = private_file(&directory.join("queue.lock"), true)?;
        lock.try_lock()
            .context("Another process owns this outbox")?;
        let path = directory.join("queue.sqlite3");
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            ensure!(
                matches!(
                    entry.file_name().to_str(),
                    Some("queue.lock" | "queue.sqlite3" | "queue.sqlite3-journal")
                ),
                "Unexpected entry in outbox directory"
            );
            verify_private(&entry.path(), false)?;
        }
        let file = private_file(&path, true)?;
        let fresh = file.metadata()?.len() == 0;
        drop(file);
        let db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        let store = Self::configure(db, identity, policy, fresh, Some(lock))?;
        File::open(&directory)?.sync_all()?;
        Ok(store)
    }

    fn configure(
        mut db: Connection,
        identity: &str,
        policy: &str,
        fresh: bool,
        lock: Option<File>,
    ) -> Result<Self> {
        db.busy_timeout(Duration::from_secs(1))?;
        db.pragma_update(None, "journal_mode", "DELETE")?;
        db.pragma_update(None, "synchronous", "EXTRA")?;
        db.pragma_update(None, "secure_delete", "ON")?;
        if fresh {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.pragma_update(None, "application_id", APPLICATION_ID)?;
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            tx.execute_batch(
                "CREATE TABLE identity (singleton INTEGER PRIMARY KEY CHECK(singleton=1), destination TEXT NOT NULL, policy TEXT NOT NULL, gap INTEGER NOT NULL CHECK(gap IN (0,1)));
                 CREATE TABLE pulses (sequence INTEGER PRIMARY KEY, body BLOB NOT NULL CHECK(length(body)<=262144), rejected INTEGER NOT NULL DEFAULT 0 CHECK(rejected IN (0,1)));"
            )?;
            tx.execute(
                "INSERT INTO identity VALUES (1,?1,?2,1)",
                params![identity, policy],
            )?;
            tx.commit()?;
        }
        let app_id: i32 = db.pragma_query_value(None, "application_id", |row| row.get(0))?;
        let version: i32 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
        ensure!(
            app_id == APPLICATION_ID && version == SCHEMA_VERSION,
            "Invalid outbox schema"
        );
        let (stored, stored_policy): (String, String) = db.query_row(
            "SELECT destination,policy FROM identity WHERE singleton=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        ensure!(
            stored == identity,
            "Outbox belongs to a different destination"
        );
        let integrity: String = db.pragma_query_value(None, "quick_check", |row| row.get(0))?;
        ensure!(integrity == "ok", "Outbox integrity check failed");
        if stored_policy != policy {
            // Смена фильтров не должна автоматически отправлять ранее разрешённые данные.
            // Сохраняем старые записи для явного решения владельца, без изменения payload.
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let retained = tx.execute("UPDATE pulses SET rejected=1 WHERE rejected=0", [])?;
            tx.execute(
                "UPDATE identity SET policy=?1,gap=1 WHERE singleton=1",
                [policy],
            )?;
            tx.commit()?;
            if retained != 0 {
                warn!("Outbox filter policy changed; {retained} previous observations retained without automatic delivery");
            }
        }
        // Ограничиваем физический размер базы и её rollback journal, включая freelist.
        let page_size: i64 = db.pragma_query_value(None, "page_size", |row| row.get(0))?;
        db.pragma_update(None, "max_page_count", (64 * 1024 * 1024_i64) / page_size)?;
        let mut store = Self { db, _lock: lock };
        // Новые наблюдения после перезапуска не сливаются через период без collector.
        store.mark_gap()?;
        Ok(store)
    }

    fn mark_gap(&mut self) -> Result<()> {
        self.db
            .execute("UPDATE identity SET gap=1 WHERE singleton=1 AND gap=0", [])?;
        Ok(())
    }

    fn enqueue(&mut self, events: Vec<Event>, pulsetime: f64) -> Result<Admission> {
        ensure!(
            !events.is_empty() && events.len() <= 2,
            "Invalid observation batch"
        );
        ensure!(
            pulsetime.is_finite() && pulsetime >= 0.0,
            "Invalid pulsetime"
        );
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let gap: bool = tx.query_row("SELECT gap FROM identity WHERE singleton=1", [], |row| {
            row.get(0)
        })?;
        let mut bodies = Vec::with_capacity(events.len());
        for (index, event) in events.into_iter().enumerate() {
            let pulse = Pulse {
                request_id: Uuid::new_v4().simple().to_string(),
                event,
                pulsetime: if gap && index == 0 { 0.0 } else { pulsetime },
            };
            let body = serde_json::to_vec(&pulse)?;
            if body.len() > MAX_BODY_BYTES {
                tx.execute("UPDATE identity SET gap=1 WHERE singleton=1", [])?;
                tx.commit()?;
                return Ok(Admission::Full);
            }
            bodies.push(body);
        }
        let (count, bytes): (i64, i64) = tx.query_row(
            "SELECT count(*), coalesce(sum(length(body)),0) FROM pulses",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let new_bytes = i64::try_from(bodies.iter().map(Vec::len).sum::<usize>())?;
        if count + i64::try_from(bodies.len())? > MAX_RECORDS || bytes + new_bytes > MAX_BYTES {
            tx.execute("UPDATE identity SET gap=1 WHERE singleton=1", [])?;
            tx.commit()?;
            return Ok(Admission::Full);
        }
        for body in bodies {
            tx.execute("INSERT INTO pulses(body) VALUES (?1)", [body])?;
        }
        tx.execute("UPDATE identity SET gap=0 WHERE singleton=1", [])?;
        tx.commit()?;
        Ok(Admission::Accepted)
    }

    fn front(&self) -> Result<Option<Pending>> {
        Ok(self
            .db
            .query_row(
                "SELECT sequence,body FROM pulses WHERE rejected=0 ORDER BY sequence LIMIT 1",
                [],
                |row| {
                    Ok(Pending {
                        sequence: row.get(0)?,
                        body: row.get(1)?,
                    })
                },
            )
            .optional()?)
    }

    fn acknowledge(&mut self, pending: Pending) -> Result<()> {
        ensure!(
            self.db.execute(
                "DELETE FROM pulses WHERE sequence=?1 AND body=?2 AND rejected=0",
                params![pending.sequence, pending.body]
            )? == 1,
            "Outbox acknowledgement does not match pending operation"
        );
        Ok(())
    }

    fn reject(&mut self, pending: Pending) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure!(
            tx.execute(
                "UPDATE pulses SET rejected=1 WHERE sequence=?1 AND body=?2 AND rejected=0",
                params![pending.sequence, pending.body]
            )? == 1,
            "Outbox rejection does not match pending operation"
        );
        // Следующая запись ещё не отправлялась (один FIFO delivery worker).
        // Не позволяем серверу заполнить интервал отклонённого наблюдения.
        let next: Option<(i64, Vec<u8>)> = tx
            .query_row(
                "SELECT sequence,body FROM pulses WHERE rejected=0 ORDER BY sequence LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((sequence, body)) = next {
            let mut pulse: Pulse = serde_json::from_slice(&body)?;
            pulse.pulsetime = 0.0;
            tx.execute(
                "UPDATE pulses SET body=?1 WHERE sequence=?2",
                params![serde_json::to_vec(&pulse)?, sequence],
            )?;
        } else {
            tx.execute("UPDATE identity SET gap=1 WHERE singleton=1", [])?;
        }
        tx.commit()?;
        Ok(())
    }
}

/// Один выполняющийся запрос к SQLite на bucket, включая отменённые await.
/// Дисковые вызовы не блокируют асинхронный цикл collectors.
#[derive(Clone)]
pub(crate) struct Outbox {
    store: Arc<Mutex<Store>>,
    permit: Arc<Semaphore>,
    gap: Arc<AtomicBool>,
}

struct AdmissionGuard<'a> {
    gap: &'a AtomicBool,
    accepted: bool,
}

impl Drop for AdmissionGuard<'_> {
    fn drop(&mut self) {
        if !self.accepted {
            self.gap.store(true, Ordering::Release);
        }
    }
}

impl Outbox {
    fn new(store: Store) -> Self {
        Self {
            store: Arc::new(Mutex::new(store)),
            permit: Arc::new(Semaphore::new(1)),
            gap: Arc::new(AtomicBool::new(true)),
        }
    }

    pub async fn open(root: PathBuf, identity: String, policy: String) -> Result<Self> {
        tokio::task::spawn_blocking(move || Store::open(&root, &identity, &policy).map(Self::new))
            .await?
    }

    #[cfg(test)]
    pub fn memory() -> Result<Self> {
        Ok(Self::new(Store::configure(
            Connection::open_in_memory()?,
            "test",
            "",
            true,
            None,
        )?))
    }

    async fn call<T: Send + 'static>(
        &self,
        action: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let permit = self.permit.clone().acquire_owned().await?;
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut store = store
                .lock()
                .map_err(|_| anyhow!("Outbox worker panicked"))?;
            action(&mut store)
        })
        .await?
    }

    pub async fn enqueue(&self, events: Vec<Event>, pulsetime: f64) -> Result<Admission> {
        let mut guard = AdmissionGuard {
            gap: &self.gap,
            accepted: false,
        };
        let gap = self.gap.clone();
        let result = self
            .call(move |store| {
                if gap.swap(false, Ordering::AcqRel) {
                    store.mark_gap()?;
                }
                store.enqueue(events, pulsetime)
            })
            .await?;
        guard.accepted = result == Admission::Accepted;
        Ok(result)
    }
    pub fn mark_gap(&self) {
        self.gap.store(true, Ordering::Release);
    }
    pub async fn front(&self) -> Result<Option<Pending>> {
        self.call(|store| store.front()).await
    }
    pub async fn acknowledge(&self, pending: Pending) -> Result<()> {
        self.call(move |store| store.acknowledge(pending)).await
    }
    pub async fn reject(&self, pending: Pending) -> Result<()> {
        self.call(move |store| store.reject(pending)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeDelta, TimeZone, Utc};

    fn event(seconds: i64) -> Event {
        Event {
            id: None,
            timestamp: Utc.with_ymd_and_hms(2021, 3, 1, 0, 0, 0).unwrap()
                + TimeDelta::seconds(seconds),
            duration: TimeDelta::zero(),
            data: serde_json::Map::new(),
        }
    }

    #[test]
    fn restart_preserves_pending_pair_bytes_and_new_gap() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().join("outbox");
        let first = {
            let mut store = Store::open(&root, "destination-afk", "").unwrap();
            assert_eq!(
                store.enqueue(vec![event(0), event(1)], 63.0).unwrap(),
                Admission::Accepted
            );
            let first = store.front().unwrap().unwrap();
            let bytes = first.body.clone();
            assert!(Store::open(&root, "destination-afk", "").is_err());
            bytes
        };
        let mut store = Store::open(&root, "destination-afk", "").unwrap();
        let pending = store.front().unwrap().unwrap();
        assert_eq!(pending.body, first);
        store.acknowledge(pending).unwrap();
        let second = store.front().unwrap().unwrap();
        let pulse: Pulse = serde_json::from_slice(&second.body).unwrap();
        assert_eq!(pulse.pulsetime, 63.0);
        store.enqueue(vec![event(9)], 63.0).unwrap();
        store.acknowledge(second).unwrap();
        let resumed: Pulse = serde_json::from_slice(&store.front().unwrap().unwrap().body).unwrap();
        assert_eq!(resumed.pulsetime, 0.0);
    }

    #[test]
    fn abrupt_process_exit_preserves_committed_transition() {
        const CHILD_ROOT: &str = "AWATCHER_TEST_OUTBOX_CHILD_ROOT";
        if let Some(root) = std::env::var_os(CHILD_ROOT) {
            let mut store = Store::open(std::path::Path::new(&root), "crash-afk", "").unwrap();
            assert_eq!(
                store.enqueue(vec![event(0), event(1)], 63.0).unwrap(),
                Admission::Accepted
            );
            // Проверяем именно восстановление без деструкторов SQLite и блокировки.
            std::process::exit(42);
        }
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().join("outbox");
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "outbox::tests::abrupt_process_exit_preserves_committed_transition",
            ])
            .env(CHILD_ROOT, &root)
            .spawn()
            .unwrap();
        let start = std::time::Instant::now();
        let exit = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if start.elapsed() >= std::time::Duration::from_secs(5) {
                let _ = child.kill();
                let _ = child.wait();
                panic!("outbox child did not exit");
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        assert_eq!(exit.code(), Some(42));
        let mut store = Store::open(&root, "crash-afk", "").unwrap();
        for seconds in [0, 1] {
            let pending = store.front().unwrap().unwrap();
            let pulse: Pulse = serde_json::from_slice(&pending.body).unwrap();
            assert_eq!(pulse.event.timestamp, event(seconds).timestamp);
            store.acknowledge(pending).unwrap();
        }
        assert!(store.front().unwrap().is_none());
    }

    #[test]
    fn pair_admission_is_atomic_at_record_quota() {
        let mut store = Store::configure(
            Connection::open_in_memory().unwrap(),
            "test",
            "",
            true,
            None,
        )
        .unwrap();
        let tx = store.db.transaction().unwrap();
        for _ in 0..MAX_RECORDS - 1 {
            tx.execute("INSERT INTO pulses(body) VALUES (x'00')", [])
                .unwrap();
        }
        tx.commit().unwrap();
        assert_eq!(
            store.enqueue(vec![event(0), event(1)], 63.0).unwrap(),
            Admission::Full
        );
        let count: i64 = store
            .db
            .query_row("SELECT count(*) FROM pulses", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, MAX_RECORDS - 1);
        store
            .db
            .execute("DELETE FROM pulses WHERE sequence=1", [])
            .unwrap();
        assert_eq!(
            store.enqueue(vec![event(2), event(3)], 63.0).unwrap(),
            Admission::Accepted
        );
    }

    #[test]
    fn rejection_is_retained_and_breaks_next_unsent_pulse() {
        let mut store = Store::configure(
            Connection::open_in_memory().unwrap(),
            "test",
            "",
            true,
            None,
        )
        .unwrap();
        store.enqueue(vec![event(0), event(1)], 63.0).unwrap();
        let first = store.front().unwrap().unwrap();
        let first_body = first.body.clone();
        store.reject(first).unwrap();
        let rejected: Vec<u8> = store
            .db
            .query_row("SELECT body FROM pulses WHERE rejected=1", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(rejected, first_body);
        let next = store.front().unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Pulse>(&next.body)
                .unwrap()
                .pulsetime,
            0.0
        );
        store.acknowledge(next).unwrap();
        assert!(store.front().unwrap().is_none());
    }

    #[test]
    fn changed_filter_policy_retains_old_records_without_replaying() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().join("outbox");
        let bytes = {
            let mut store = Store::open(&root, "window", "old-policy").unwrap();
            store.enqueue(vec![event(0)], 8.0).unwrap();
            store.front().unwrap().unwrap().body
        };
        let mut store = Store::open(&root, "window", "new-policy").unwrap();
        assert!(store.front().unwrap().is_none());
        let retained: Vec<u8> = store
            .db
            .query_row("SELECT body FROM pulses WHERE rejected=1", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(retained, bytes);
        store.enqueue(vec![event(2)], 8.0).unwrap();
        assert_eq!(
            serde_json::from_slice::<Pulse>(&store.front().unwrap().unwrap().body)
                .unwrap()
                .pulsetime,
            0.0
        );
    }
}
