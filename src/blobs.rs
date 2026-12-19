use crate::api::ApiClient;
use fuser::ReplyData;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::mpsc::{channel, Sender};
use std::sync::Arc;

const WINDOW: u64 = 2 * 1024 * 1024;

type Completion = Box<dyn FnOnce(Result<&[u8], i32>) + Send>;

/// Kernel reads can straddle aligned windows. Only the unfinished suffix
/// waits for the next window, and the kernel receives a single reply.
struct PendingRead {
    offset: u64,
    size: usize,
    reply: Completion,
    bytes: Vec<u8>,
}

/// In-memory LRU blob cache + fetch pool. FUSE read callbacks must not block
/// the (single-threaded) session loop on the network, so cache misses hand
/// their ReplyData to a fetch worker and return immediately. Concurrent reads
/// of the same window (kernel readahead issues many) are deduplicated: one
/// download, all waiters answered from it.
pub struct BlobStore {
    api: Arc<ApiClient>,
    cache: Mutex<Lru>,
    /// blobs currently being downloaded -> reads waiting on them
    in_flight: Mutex<HashMap<String, Vec<PendingRead>>>,
    fetch_tx: Sender<FetchJob>,
}

struct FetchJob {
    identity: String,
    start: u64,
    key: String,
    workspace_id: String,
    doc_id: u64,
}

struct Lru {
    map: HashMap<String, Arc<Vec<u8>>>,
    order: VecDeque<String>,
    used: usize,
    budget: usize,
}

impl Lru {
    fn get(&mut self, key: &str) -> Option<Arc<Vec<u8>>> {
        let hit = self.map.get(key).cloned();
        if hit.is_some() {
            // bump recency
            if let Some(pos) = self.order.iter().position(|k| k == key) {
                let k = self.order.remove(pos).unwrap();
                self.order.push_back(k);
            }
        }
        hit
    }

    fn put(&mut self, key: String, blob: Arc<Vec<u8>>) {
        if blob.is_empty() || self.map.contains_key(&key) {
            return;
        }
        self.used += blob.len();
        self.map.insert(key.clone(), blob);
        self.order.push_back(key);
        while self.used > self.budget && self.order.len() > 1 {
            if let Some(old) = self.order.pop_front() {
                if let Some(b) = self.map.remove(&old) {
                    self.used -= b.len();
                }
            }
        }
    }
}

pub fn reply_slice(reply: ReplyData, blob: &[u8], offset: i64, size: u32) {
    let start = (offset.max(0) as usize).min(blob.len());
    let end = (start + size as usize).min(blob.len());
    reply.data(&blob[start..end]);
}

impl BlobStore {
    pub fn new(api: Arc<ApiClient>, budget_bytes: usize, workers: usize) -> Arc<Self> {
        let (fetch_tx, fetch_rx) = channel::<FetchJob>();
        let store = Arc::new(Self {
            api,
            cache: Mutex::new(Lru {
                map: HashMap::new(),
                order: VecDeque::new(),
                used: 0,
                budget: budget_bytes.max(8 * 1024 * 1024),
            }),
            in_flight: Mutex::new(HashMap::new()),
            fetch_tx,
        });

        // Single dispatcher feeding a small pool keeps the channel simple;
        // jobs are already deduped per window so workers do real downloads only
        let pool: Vec<Sender<FetchJob>> = (0..workers.max(1))
            .map(|i| {
                let (tx, rx) = channel::<FetchJob>();
                let store = Arc::downgrade(&store);
                std::thread::Builder::new()
                    .name(format!("canvas-fuse-fetch-{i}"))
                    .spawn(move || {
                        while let Ok(job) = rx.recv() {
                            let Some(store) = store.upgrade() else { break };
                            store.run_fetch(job);
                        }
                    })
                    .expect("spawning fetch worker");
                tx
            })
            .collect();
        {
            let rx = fetch_rx;
            std::thread::Builder::new()
                .name("canvas-fuse-fetch-dispatch".into())
                .spawn(move || {
                    let mut next = 0usize;
                    while let Ok(job) = rx.recv() {
                        if pool[next % pool.len()].send(job).is_err() {
                            break;
                        }
                        next += 1;
                    }
                })
                .expect("spawning fetch dispatcher");
        }
        store
    }

    /// Missing metadata.size is rare. Probe the length without retaining a
    /// second copy of the object in memory.
    pub fn resolve_size(&self, key: &str, workspace_id: &str, doc_id: u64) -> u64 {
        let cache_key = format!("size:{key}");
        if let Some(size) = self.cache.lock().get(&cache_key) {
            return u64::from_le_bytes(size.as_slice().try_into().unwrap());
        }
        match self.api.content_size(workspace_id, doc_id, key) {
            Ok(len) => {
                self.cache
                    .lock()
                    .put(cache_key, Arc::new(len.to_le_bytes().to_vec()));
                len
            }
            Err(e) => {
                log::warn!("blob size resolve {key} failed: {e:#}");
                0
            }
        }
    }

    pub fn read(
        &self,
        key: &str,
        workspace_id: &str,
        doc_id: u64,
        offset: i64,
        size: u32,
        reply: ReplyData,
    ) {
        if offset < 0 {
            return reply.error(libc::EINVAL);
        }
        if size == 0 {
            return reply.data(&[]);
        }
        self.resume(
            key,
            workspace_id,
            doc_id,
            PendingRead {
                offset: offset as u64,
                size: size as usize,
                reply: Box::new(move |result| match result {
                    Ok(bytes) => reply.data(bytes),
                    Err(errno) => reply.error(errno),
                }),
                bytes: Vec::new(),
            },
        );
    }

    fn resume(&self, identity: &str, ws: &str, doc_id: u64, mut pending: PendingRead) {
        loop {
            let start = pending.offset / WINDOW * WINDOW;
            let key = format!("window:{start}:{identity}");
            let mut flights = self.in_flight.lock();
            let cached = self.cache.lock().get(&key);
            if let Some(blob) = cached {
                drop(flights);
                match pending.consume(&blob) {
                    Some(rest) => pending = rest,
                    None => return,
                }
            } else {
                let waiters = flights.entry(key.clone()).or_default();
                waiters.push(pending);
                if waiters.len() == 1 {
                    let _ = self.fetch_tx.send(FetchJob {
                        key,
                        start,
                        identity: identity.to_owned(),
                        workspace_id: ws.to_owned(),
                        doc_id,
                    });
                }
                return;
            }
        }
    }

    fn run_fetch(&self, job: FetchJob) {
        let result = self
            .api
            .fetch_window(
                &job.workspace_id,
                job.doc_id,
                &job.identity,
                job.start,
                WINDOW,
            )
            .map(Arc::new);
        let mut flights = self.in_flight.lock();
        if let Ok(bytes) = &result {
            self.cache.lock().put(job.key.clone(), bytes.clone());
        }
        let waiters = flights.remove(&job.key).unwrap_or_default();
        drop(flights);
        match result {
            Ok(bytes) => {
                for read in waiters {
                    if let Some(rest) = read.consume(&bytes) {
                        self.resume(&job.identity, &job.workspace_id, job.doc_id, rest);
                    }
                }
            }
            Err(e) => {
                log::warn!("window fetch {} failed: {e:#}", job.key);
                for read in waiters {
                    (read.reply)(Err(libc::EIO));
                }
            }
        }
    }
}

impl PendingRead {
    fn consume(mut self, window: &[u8]) -> Option<Self> {
        let from = ((self.offset % WINDOW) as usize).min(window.len());
        let count = self.size.min(window.len() - from);
        let part = &window[from..from + count];
        let done = count == self.size || window.len() < WINDOW as usize;
        if done && self.bytes.is_empty() {
            (self.reply)(Ok(part));
            return None;
        }
        self.bytes.extend_from_slice(part);
        if done {
            (self.reply)(Ok(&self.bytes));
            return None;
        }
        self.offset += count as u64;
        self.size -= count;
        Some(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tiny_http::{Header, Response, Server};

    const WAIT: Duration = Duration::from_secs(5);

    fn client() -> (Server, Arc<ApiClient>) {
        let server = Server::http("127.0.0.1:0").unwrap();
        let api = ApiClient::new(&format!("http://{}", server.server_addr()), "token").unwrap();
        (server, Arc::new(api))
    }

    #[test]
    fn large_offset_coalesces_readahead_and_joins_windows_at_eof() {
        let (server, api) = client();
        let store = BlobStore::new(api, 8 << 20, 2);
        let boundary = 1u64 << 35;
        let key = "sha256/abc";
        let read = |offset, size| {
            let (tx, rx) = channel();
            store.resume(
                key,
                "test",
                42,
                PendingRead {
                    offset,
                    size,
                    bytes: Vec::new(),
                    reply: Box::new(move |result| tx.send(result.unwrap().to_vec()).unwrap()),
                },
            );
            rx
        };
        let crossing = read(boundary - 2, 8);
        let adjacent = read(boundary - 5, 3);
        for (start, data) in [
            (boundary - WINDOW, vec![1; WINDOW as usize]),
            (boundary, vec![2; 3]),
        ] {
            let req = server.recv_timeout(WAIT).unwrap().unwrap();
            assert_eq!(req.url(), "/rest/v2/workspaces/test/documents/42/content");
            let requested = req
                .headers()
                .iter()
                .find(|h| h.field.equiv("Range"))
                .unwrap();
            assert_eq!(
                requested.value.as_str(),
                format!("bytes={start}-{}", start + WINDOW - 1)
            );
            let bounds = format!(
                "bytes {start}-{}/{}",
                start + data.len() as u64 - 1,
                boundary + 3
            );
            req.respond(
                Response::from_data(data)
                    .with_status_code(206)
                    .with_header(Header::from_bytes("Content-Range", bounds).unwrap()),
            )
            .unwrap();
        }
        assert_eq!(adjacent.recv_timeout(WAIT).unwrap(), [1, 1, 1]);
        assert_eq!(crossing.recv_timeout(WAIT).unwrap(), [1, 1, 2, 2, 2]);
        assert_eq!(read(boundary, 2).recv_timeout(WAIT).unwrap(), [2, 2]);
        assert!(server.try_recv().unwrap().is_none());
    }

    #[test]
    fn range_validation_and_nonseekable_sources() {
        let (server, api) = client();
        let responses = [
            (206, "bytes 0-0/12345678901", "x", "abc"),
            (206, "bytes 1-3/8", "abc", "abc"),
            (206, "bytes 2-4/8", "ab", "abc"),
            (206, "bytes 2-4/8", "abc", "changed"),
            (200, "", "abcdefgh", "abc"),
            (416, "bytes */2", "", "abc"),
        ];
        let worker = std::thread::spawn(move || {
            for (status, range, body, tag) in responses {
                let req = server.recv_timeout(WAIT).unwrap().unwrap();
                let mut response = Response::from_string(body)
                    .with_status_code(status)
                    .with_header(Header::from_bytes("ETag", format!("\"sha256/{tag}\"")).unwrap());
                if !range.is_empty() {
                    response =
                        response.with_header(Header::from_bytes("Content-Range", range).unwrap());
                }
                req.respond(response).unwrap();
            }
        });
        assert_eq!(
            api.content_size("ws", 1, "sha256/abc").unwrap(),
            12345678901
        );
        let fetch = || api.fetch_window("ws", 1, "sha256/abc", 2, 3);
        for _ in 0..3 {
            assert!(fetch().is_err());
        }
        assert_eq!(fetch().unwrap(), b"cde");
        assert!(fetch().unwrap().is_empty());
        worker.join().unwrap();
    }
}
