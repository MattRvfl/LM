// lang: Rust, file: src/output.rs, target: Ubuntu 24 LTS
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Mutex;
use std::fs;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Record {
    pub phone:  String,
    pub proxy:  String,
    pub ts:     u64,
    pub detail: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct SiteBucket {
    pub valid:   Vec<Record>,
    pub invalid: Vec<Record>,
    pub error:   Vec<Record>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct OutputRoot {
    pub sites: HashMap<String, SiteBucket>,
    pub meta:  Meta,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Meta {
    pub total_valid:   usize,
    pub total_invalid: usize,
    pub total_error:   usize,
    pub last_update:   u64,
}

pub struct OutputBuffer {
    buf:     Mutex<Vec<(String, String, Record)>>,
    path:    String,
    flush_n: usize,
}

fn ts_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

impl OutputBuffer {
    pub fn new(path: &str, flush_every: usize) -> Self {
        if !std::path::Path::new(path).exists() {
            let root = OutputRoot::default();
            fs::write(path, serde_json::to_string_pretty(&root).unwrap()).unwrap();
        }
        Self {
            buf:     Mutex::new(Vec::with_capacity(flush_every * 2)),
            path:    path.to_string(),
            flush_n: flush_every,
        }
    }

    pub fn push(&self, site: &str, status: &str, rec: Record) {
        let mut buf = self.buf.lock().unwrap();
        buf.push((site.to_string(), status.to_string(), rec));
        if buf.len() >= self.flush_n {
            let drained = buf.drain(..).collect::<Vec<_>>();
            drop(buf);
            self.append_to_file(drained);
        }
    }

    pub fn flush_all(&self) {
        let mut buf = self.buf.lock().unwrap();
        if !buf.is_empty() {
            let drained = buf.drain(..).collect::<Vec<_>>();
            drop(buf);
            self.append_to_file(drained);
        }
    }

    pub fn summary(&self) -> (usize, usize, usize) {
        let raw = fs::read_to_string(&self.path).unwrap_or_default();
        let root: OutputRoot = serde_json::from_str(&raw).unwrap_or_default();
        (root.meta.total_valid, root.meta.total_invalid, root.meta.total_error)
    }

    fn append_to_file(&self, records: Vec<(String, String, Record)>) {
        let raw = fs::read_to_string(&self.path)
            .unwrap_or_else(|_| serde_json::to_string(&OutputRoot::default()).unwrap());
        let mut root: OutputRoot = serde_json::from_str(&raw).unwrap_or_default();

        for (site, status, rec) in records {
            let bucket = root.sites.entry(site).or_default();
            match status.as_str() {
                "found"     => { root.meta.total_valid   += 1; bucket.valid.push(rec); }
                "not_found" => { root.meta.total_invalid += 1; bucket.invalid.push(rec); }
                _           => { root.meta.total_error   += 1; bucket.error.push(rec); }
            }
        }

        root.meta.last_update = ts_now();
        fs::write(&self.path, serde_json::to_string_pretty(&root).unwrap()).unwrap();
    }
}