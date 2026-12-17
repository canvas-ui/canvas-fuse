use canvas_fuse::{
    api::ApiClient, names::NameStore, state::Tree, worker::Worker, WorkspaceSelection,
};
use canvas_fuse::{state::ROOT_INO, writes::WriteStore};
use parking_lot::{Mutex, RwLock};
use serde_json::json;
use std::sync::{mpsc, Arc};
use std::time::Duration;
use tiny_http::{Response, Server};

struct TreeHub {
    server: Arc<Server>,
    requests: Arc<Mutex<Vec<String>>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl TreeHub {
    fn new(mut stall: Option<mpsc::Sender<tiny_http::Request>>) -> Self {
        let server = Arc::new(Server::http("127.0.0.1:0").unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let http = server.clone();
        let seen = requests.clone();
        let thread = std::thread::spawn(move || {
            while let Ok(req) = http.recv() {
                seen.lock().push(req.url().to_string());
                if req.url().contains("/documents?") {
                    if let Some(tx) = stall.take() {
                        tx.send(req).unwrap();
                        continue;
                    }
                }
                let payload = if req.url().ends_with("/blobs") {
                    json!({"url":"stored://workspace:data/test", "size":614400})
                } else if req.url().ends_with("/documents") {
                    json!([42])
                } else if req.url().ends_with("/trees") {
                    json!([
                        { "id": "t-context", "name": "context", "type": "context" },
                        { "id": "t-directory", "name": "directory", "type": "directory" },
                        { "id": "t-backends", "name": "backends", "type": "directory" }
                    ])
                } else if req.url().ends_with("/paths") {
                    json!(["/", "/inbox"])
                } else {
                    json!([])
                };
                req.respond(Response::from_string(
                    json!({ "payload": payload }).to_string(),
                ))
                .unwrap();
            }
        });
        Self {
            server,
            requests,
            thread: Some(thread),
        }
    }
}

impl Drop for TreeHub {
    fn drop(&mut self) {
        self.server.unblock();
        self.thread.take().unwrap().join().unwrap();
    }
}

#[test]
fn bootstrap_and_refresh_only_fetch_selected_tree_paths_and_documents() {
    let hub = TreeHub::new(None);
    let api =
        Arc::new(ApiClient::new(&format!("http://{}", hub.server.server_addr()), "test").unwrap());
    let dir = tempfile::tempdir().unwrap();
    let names = Arc::new(NameStore::open(&dir.path().join("names.redb")).unwrap());
    for (selection, expected, trash) in [
        (
            WorkspaceSelection::default(),
            vec!["context", "directory"],
            true,
        ),
        (
            WorkspaceSelection {
                include_backends: true,
                ..Default::default()
            },
            vec!["context", "directory", "backends"],
            true,
        ),
        (
            WorkspaceSelection {
                trees: vec!["backends".into()],
                ..Default::default()
            },
            vec!["backends"],
            false,
        ),
        (
            WorkspaceSelection {
                trees: vec!["context".into()],
                ..Default::default()
            },
            vec!["context"],
            false,
        ),
        (
            WorkspaceSelection {
                home: true,
                ..Default::default()
            },
            vec![],
            false,
        ),
    ] {
        let worker = Worker {
            api: api.clone(),
            tree: Arc::new(RwLock::new(Tree::workspace_selected(
                "ws1".into(),
                "ws1".into(),
                selection,
            ))),
            names: names.clone(),
            notifier: None,
            ensure_subscribed: None,
            context_filter: None,
            context_workspace_id: None,
            refresh_lock: None,
            nudger: None,
            mirror_invalidations: None,
            mirror: None,
        };
        // Mount bootstrap and subsequent poll/socket refreshes share this path.
        for _ in 0..2 {
            hub.requests.lock().clear();
            worker.refresh_all();
            let requests = hub.requests.lock();
            for name in ["context", "directory", "backends"] {
                let included = expected.contains(&name);
                assert_eq!(worker.tree.read().ws_tree_meta(name).is_some(), included);
                assert_eq!(
                    requests
                        .iter()
                        .filter(|url| url.ends_with(&format!("/trees/t-{name}/paths")))
                        .count(),
                    usize::from(included)
                );
                let listings = |current: bool| {
                    requests
                        .iter()
                        .filter(|url| {
                            url.contains(&format!("/documents?treeNameOrTreeId=t-{name}&"))
                        })
                        .filter(|url| url.contains("currentPathOnly=true") == current)
                        .count()
                };
                assert_eq!(listings(false), if included { 2 } else { 0 });
                // Context paths also ask which listed ids are filed at the path
                // itself; directory trees are node-exact and do not.
                assert_eq!(
                    listings(true),
                    if included && name == "context" { 2 } else { 0 }
                );
            }
            assert_eq!(
                requests
                    .iter()
                    .any(|url| url.contains("/documents?treeNameOrTreeId=directory&")),
                trash
            );
            if expected.is_empty() {
                assert!(
                    requests.is_empty(),
                    "Home-only mounts should make no document API calls"
                );
            }
        }
    }
}

#[test]
fn upload_finishes_before_stalled_listing_and_survives_its_empty_response() {
    for kind in ["directory", "context"] {
        let (tx, stalled) = mpsc::channel();
        let hub = TreeHub::new(Some(tx));
        let api = Arc::new(
            ApiClient::new(&format!("http://{}", hub.server.server_addr()), "test").unwrap(),
        );
        let dir = tempfile::tempdir().unwrap();
        let names = Arc::new(NameStore::open(&dir.path().join("names.redb")).unwrap());
        let tree = Arc::new(RwLock::new(Tree::workspace_selected(
            "ws1".into(),
            "ws1".into(),
            WorkspaceSelection {
                trees: vec![kind.into()],
                ..Default::default()
            },
        )));
        let writes = WriteStore::new(api.clone(), tree.clone(), names.clone(), None);
        let worker = Worker {
            api,
            tree: tree.clone(),
            names,
            notifier: None,
            ensure_subscribed: None,
            context_filter: None,
            context_workspace_id: None,
            refresh_lock: Some(writes.sync_handle()),
            nudger: None,
            mirror_invalidations: None,
            mirror: None,
        };
        let refresh = std::thread::spawn(move || worker.refresh_all());
        let listing = stalled.recv_timeout(Duration::from_secs(3)).unwrap();
        let parent = if listing.url().contains("inbox") {
            tree.read().lookup(ROOT_INO, "inbox").unwrap().ino
        } else {
            ROOT_INO
        };
        let (tx, done) = mpsc::channel();
        let upload = std::thread::spawn(move || {
            let ino = writes.create(parent, "image.jpg").unwrap().ino;
            writes.write(ino, 0, &vec![42; 600 * 1024]).unwrap();
            writes.flush(ino).unwrap();
            writes.flush_final(ino).unwrap();
            writes.release(ino);
            tx.send(ino).unwrap();
        });
        let result = done.recv_timeout(Duration::from_secs(3));
        listing
            .respond(Response::from_string(r#"{"payload":[]}"#))
            .unwrap();
        upload.join().unwrap();
        refresh.join().unwrap();
        let ino = result.expect("upload blocked behind workspace listing");
        assert_eq!(tree.read().lookup(parent, "image.jpg").unwrap().ino, ino);
    }
}
