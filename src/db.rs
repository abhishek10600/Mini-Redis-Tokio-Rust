use tokio::sync::{ Notify, broadcast };
use tokio::time::{ self, Duration, Instant };

use bytes::Bytes;
use std::collections::{ BTreeMap, HashMap };
use std::sync::{ Arc, Mutex };

#[derive(Debug, Clone)]
pub(crate) struct Db {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    state: Mutex<State>,
    background_task: Notify,
}

#[derive(Debug)]
struct State {
    entries: HashMap<String, Entry>,
    pub_sub: HashMap<String, broadcast::Sender<Bytes>>,
    expirations: BTreeMap<(Instant, u64), String>,
    next_id: u64,
    shutdown: bool,
}

#[derive(Debug)]
struct Entry {
    id: u64,
    data: Bytes,
    expires_at: Option<Instant>,
}

impl Db {
    pub(crate) fn new() -> Db {
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                entries: HashMap::new(),
                pub_sub: HashMap::new(),
                expirations: BTreeMap::new(),
                next_id: 0,
                shutdown: false,
            }),
            background_task: Notify::new(),
        });

        tokio::spawn(purge_expired_tasks(shared.clone()));

        Db { shared }
    }

    pub(crate) fn get(&self, key: &str) -> Option<Bytes> {
        let mut state = self.shared.state.lock().unwrap();

        let now = Instant::now();

        let expired = state.entries
            .get(key)
            .and_then(|entry| {
                entry.expires_at.filter(|&when| when <= now).map(|when| (entry.id, when))
            });

        if let Some((id, when)) = expired {
            state.entries.remove(key);
            state.expirations.remove(&(when, id));

            return None;
        }

        state.entries.get(key).map(|entry| entry.data.clone())
    }

    pub(crate) fn set(&self, key: String, value: Bytes, expire: Option<Duration>) {
        let mut state = self.shared.state.lock().unwrap();

        let id = state.next_id;
        state.next_id += 1;

        let mut notify = false;

        let expires_at = expire.map(|duration| {
            let when = Instant::now() + duration;

            notify = state
                .next_expiration()
                .map(|expiration| expiration > when)
                .unwrap_or(true);

            state.expirations.insert((when, id), key.clone());

            when
        });

        let prev = state.entries.insert(key, Entry {
            id,
            data: value,
            expires_at,
        });

        if let Some(prev) = prev {
            if let Some(when) = prev.expires_at {
                state.expirations.remove(&(when, prev.id));
            }
        }

        drop(state);

        if notify {
            self.shared.background_task.notify_one();
        }
    }

    pub(crate) fn del(&self, keys: &[String]) -> usize {
        let mut state = self.shared.state.lock().unwrap();

        let now = Instant::now();
        let mut num_deleted = 0;

        for key in keys {
            let Some(entry) = state.entries.remove(key) else {
                continue;
            };

            if let Some(when) = entry.expires_at {
                state.expirations.remove(&(when, entry.id));

                // Already expired, just not purged yet, so it does not count
                if when <= now {
                    continue;
                }
            }

            num_deleted += 1;
        }

        num_deleted
    }

    pub(crate) fn ttl(&self, key: &str) -> Option<Option<Duration>> {
        let state = self.shared.state.lock().unwrap();

        let now = Instant::now();

        match state.entries.get(key)?.expires_at {
            Some(when) if when <= now => None,
            Some(when) => Some(Some(when - now)),
            None => Some(None),
        }
    }

    pub(crate) fn subscribe(&self, key: String) -> broadcast::Receiver<Bytes> {
        use std::collections::hash_map::Entry;

        let mut state = self.shared.state.lock().unwrap();

        match state.pub_sub.entry(key) {
            Entry::Occupied(e) => e.get().subscribe(),
            Entry::Vacant(e) => {
                let (tx, rx) = broadcast::channel(1024);
                e.insert(tx);

                rx
            }
        }
    }

    pub(crate) fn publish(&self, key: &str, value: Bytes) -> usize {
        let state = self.shared.state.lock().unwrap();

        state.pub_sub
            .get(key)
            .map(|tx| tx.send(value).unwrap_or(0))
            .unwrap_or(0)
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        if Arc::strong_count(&self.shared) == 2 {
            let mut state = self.shared.state.lock().unwrap();
            state.shutdown = true;

            drop(state);

            self.shared.background_task.notify_one();
        }
    }
}

impl Shared {
    fn purge_expired_keys(&self) -> Option<Instant> {
        let mut state = self.state.lock().unwrap();

        if state.shutdown {
            return None;
        }

        let now = Instant::now();

        let state = &mut *state;

        while let Some((&(when, id), key)) = state.expirations.iter().next() {
            if when > now {
                return Some(when);
            }

            let should_remove = state.entries
                .get(key)
                .map(|entry| entry.id == id)
                .unwrap_or(false);

            if should_remove {
                state.entries.remove(key);
            }

            state.expirations.remove(&(when, id));
        }

        None
    }

    fn is_shutdown(&self) -> bool {
        self.state.lock().unwrap().shutdown
    }
}

impl State {
    fn next_expiration(&self) -> Option<Instant> {
        self.expirations
            .keys()
            .next()
            .map(|expiration| expiration.0)
    }
}

async fn purge_expired_tasks(shared: Arc<Shared>) {
    while !shared.is_shutdown() {
        if let Some(when) = shared.purge_expired_keys() {
            tokio::select! {
                _ = time::sleep_until(when) => {}
                _ = shared.background_task.notified() => {}
            }
        } else {
            shared.background_task.notified().await;
        }
    }
}
