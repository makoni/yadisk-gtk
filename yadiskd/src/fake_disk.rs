//! A small stateful copy of the Yandex Disk API for tests.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use wiremock::{Request, Respond, ResponseTemplate};

#[derive(Clone)]
pub struct RemoteEntry {
    pub id: u32,
    /// `None` for folders.
    pub content: Option<Vec<u8>>,
}

#[derive(Default)]
pub struct RemoteState {
    pub origin: String,
    pub entries: BTreeMap<String, RemoteEntry>,
    pub trash: Vec<String>,
    next_id: u32,
    /// Status returned for any request whose "METHOD route" contains the key.
    pub failures: HashMap<&'static str, u16>,
    pub log: Vec<String>,
    pub delay: Duration,
    pub uid: Option<&'static str>,
}

impl RemoteState {
    pub fn put(&mut self, path: &str, content: Option<&[u8]>) {
        self.next_id += 1;
        let id = self.entries.get(path).map_or(self.next_id, |e| e.id);
        let content = content.map(<[u8]>::to_vec);
        self.entries
            .insert(path.into(), RemoteEntry { id, content });
    }

    fn subtree(&self, path: &str) -> Vec<String> {
        self.entries
            .keys()
            .filter(|p| *p == path || p.starts_with(&format!("{path}/")))
            .cloned()
            .collect()
    }

    fn has_parent(&self, path: &str) -> bool {
        let parent = path.rsplit_once('/').unwrap().0;
        parent == "disk:" || self.entries.contains_key(parent)
    }

    fn describe(&self, path: &str) -> serde_json::Value {
        let entry = &self.entries[path];
        json!({
            "path": path,
            "name": path.rsplit('/').next().unwrap(),
            "type": if entry.content.is_some() { "file" } else { "dir" },
            "size": entry.content.as_ref().map(Vec::len),
            "modified": "2024-01-01T00:00:00Z",
            "resource_id": format!("rid-{}", entry.id),
            "md5": entry.content.as_ref().map(|c| format!("{:x}", md5::compute(c))),
        })
    }
}

#[derive(Clone, Default)]
pub struct FakeDisk(pub Arc<Mutex<RemoteState>>);

impl Respond for FakeDisk {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let delay = self.0.lock().unwrap().delay;
        self.answer(request).set_delay(delay)
    }
}

impl FakeDisk {
    fn answer(&self, request: &Request) -> ResponseTemplate {
        let mut disk = self.0.lock().unwrap();
        let query: HashMap<String, String> = request.url.query_pairs().into_owned().collect();
        let path = query.get("path").cloned().unwrap_or_default();
        let route = request.url.path().to_string();
        disk.log.push(format!("{} {route} {path}", request.method));
        if let Some(status) = disk
            .failures
            .iter()
            .find(|(key, _)| format!("{} {route} ", request.method).contains(*key))
            .map(|(_, status)| *status)
        {
            return ResponseTemplate::new(status);
        }
        let not_found = ResponseTemplate::new(404);
        let origin = disk.origin.clone();
        let link = |href: String| json!({"href": href, "method": "GET", "templated": false});

        match (request.method.as_str(), route.as_str()) {
            ("PUT", "/v1/disk/resources/move") => {
                let from = &query["from"];
                let moved = disk.subtree(from);
                if moved.is_empty() {
                    return not_found;
                }
                let is_taken = disk.entries.contains_key(&path) && query["overwrite"] != "true";
                if !disk.has_parent(&path) || is_taken {
                    return ResponseTemplate::new(409);
                }
                for old in disk.subtree(&path) {
                    disk.entries.remove(&old);
                }
                for old in moved {
                    let entry = disk.entries.remove(&old).unwrap();
                    disk.entries.insert(old.replacen(from, &path, 1), entry);
                }
                ResponseTemplate::new(201).set_body_json(link(origin))
            }
            ("DELETE", "/v1/disk/resources") => {
                assert!(!query.contains_key("permanently"));
                let removed = disk.subtree(&path);
                if removed.is_empty() {
                    return not_found;
                }
                for old in removed {
                    disk.entries.remove(&old);
                    disk.trash.push(old);
                }
                ResponseTemplate::new(204)
            }
            ("PUT", "/v1/disk/resources")
                if disk.entries.contains_key(&path) || !disk.has_parent(&path) =>
            {
                ResponseTemplate::new(409)
            }
            ("PUT", "/v1/disk/resources") => {
                disk.put(&path, None);
                ResponseTemplate::new(201).set_body_json(link(origin))
            }
            ("GET", "/v1/disk/resources/upload") if !disk.has_parent(&path) => {
                ResponseTemplate::new(409)
            }
            ("GET", "/v1/disk/resources/upload" | "/v1/disk/resources/download") => {
                let mut href = url::Url::parse(&format!("{origin}/content")).unwrap();
                href.query_pairs_mut().append_pair("path", &path);
                ResponseTemplate::new(200).set_body_json(link(href.into()))
            }
            ("PUT", "/content") => {
                disk.put(&path, Some(&request.body));
                ResponseTemplate::new(201)
            }
            ("GET", "/content") => match disk.entries.get(&path) {
                Some(entry) => {
                    ResponseTemplate::new(200).set_body_bytes(entry.content.clone().unwrap())
                }
                None => not_found,
            },
            ("GET", "/v1/disk/resources") if query.contains_key("limit") => {
                let parent = path.trim_end_matches('/');
                let items: Vec<_> = disk
                    .entries
                    .keys()
                    .filter(|p| p.rsplit_once('/').unwrap().0 == parent)
                    .map(|p| disk.describe(p))
                    .collect();
                ResponseTemplate::new(200).set_body_json(json!({"_embedded": {
                    "limit": 100, "offset": 0, "total": items.len(), "items": items,
                }}))
            }
            ("GET", "/v1/disk/resources") if disk.entries.contains_key(&path) => {
                ResponseTemplate::new(200).set_body_json(disk.describe(&path))
            }
            ("GET", "/v1/disk") => ResponseTemplate::new(200).set_body_json(json!({
                "total_space": 1u64 << 40, "used_space": 0,
                "user": disk.uid.map(|uid| json!({"uid": uid})),
            })),
            _ => not_found,
        }
    }
}
