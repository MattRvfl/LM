// lang: Rust, file: src/proxy.rs, target: Ubuntu 24 LTS
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Clone)]
pub struct ProxyPool {
    proxies: Arc<Vec<String>>,
    cursor:  Arc<AtomicUsize>,
}

impl ProxyPool {
    pub fn load(path: &str) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(path)?;
        let proxies: Vec<String> = raw
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(String::from)
            .collect();

        if proxies.is_empty() {
            anyhow::bail!("proxies.txt vide");
        }

        Ok(Self {
            proxies: Arc::new(proxies),
            cursor:  Arc::new(AtomicUsize::new(0)),
        })
    }

    pub fn next(&self) -> &str {
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed) % self.proxies.len();
        &self.proxies[idx]
    }

    pub fn len(&self) -> usize {
        self.proxies.len()
    }
}