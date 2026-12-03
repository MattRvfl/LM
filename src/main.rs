// lang: Rust, file: src/main.rs, target: Ubuntu 24 LTS
use clap::Parser;
use futures::StreamExt;
use std::{fs, sync::Arc};
use tokio::sync::Semaphore;
use tracing::info;

mod checker;
mod output;
mod proxy;

use checker::{SiteConfig, check_number};
use output::OutputBuffer;
use proxy::ProxyPool;

#[derive(Parser)]
#[command(name = "checker", about = "Phone validator — multi-site, proxy-rotated")]
struct Cli {
    #[arg(short, long, default_value = "config.toml")]
    config: String,

    #[arg(short, long, default_value = "proxies.txt")]
    proxies: String,

    #[arg(long)]
    workers: Option<usize>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .compact()
        .init();

    let cli = Cli::parse();
    let raw_cfg = fs::read_to_string(&cli.config)?;
    let cfg: toml::Value = toml::from_str(&raw_cfg)?;

    let global      = &cfg["global"];
    let concurrency = cli.workers
        .unwrap_or_else(|| global["concurrency"].as_integer().unwrap_or(2000) as usize);
    let timeout     = global["timeout_secs"].as_integer().unwrap_or(10) as u64;
    let retry_max   = global["retry_max"].as_integer().unwrap_or(2) as u32;
    let output_file = global["output_file"].as_str().unwrap_or("results.json");

    let pool   = Arc::new(ProxyPool::load(&cli.proxies)?);
    let output = Arc::new(OutputBuffer::new(output_file, 500));

    info!("pool: {} proxies | workers: {}", pool.len(), concurrency);

    let sites: Vec<toml::Value> = cfg["sites"].as_array().cloned().unwrap_or_default();
    let sem = Arc::new(Semaphore::new(concurrency));
    let mut handles = Vec::new();

    for site_val in sites {
        let site_cfg = SiteConfig {
            name: site_val["name"].as_str().unwrap_or("").to_string(),
            preflight_url: site_val.get("preflight_url")
                .and_then(|v| v.as_str()).unwrap_or("").to_string(),
            submit_url: site_val["submit_url"].as_str().unwrap_or("").to_string(),
            method: site_val["method"].as_str().unwrap_or("POST_FORM").to_string(),
            form_field: site_val["form_field"].as_str().unwrap_or("").to_string(),
            hidden_fields: site_val.get("hidden_fields")
                .and_then(|v| v.as_array())
                .map(|arr| arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect())
                .unwrap_or_default(),
            success_selector: site_val.get("success_selector")
                .and_then(|v| v.as_str()).unwrap_or("").to_string(),
            failure_selector: site_val.get("failure_selector")
                .and_then(|v| v.as_str()).unwrap_or("").to_string(),
            json_success_key: site_val.get("json_success_key")
                .and_then(|v| v.as_str()).map(str::to_string),
            json_success_value: site_val.get("json_success_value")
                .and_then(|v| v.as_str()).map(str::to_string),
            json_success_absent_key: site_val.get("json_success_absent_key")
                .and_then(|v| v.as_str()).map(str::to_string),
            json_error_codes: site_val.get("json_error_codes")
                .and_then(|v| v.as_array())
                .map(|arr| arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect())
                .unwrap_or_default(),
            extract_build_id: site_val.get("extract_build_id")
                .and_then(|v| v.as_bool()).unwrap_or(false),
            headers: site_val.get("headers")
                .and_then(|h| h.as_array())
                .map(|arr| arr.iter().filter_map(|pair| {
                    let p = pair.as_array()?;
                    Some((p[0].as_str()?.to_string(), p[1].as_str()?.to_string()))
                }).collect())
                .unwrap_or_default(),
            timeout_secs: timeout,
            retry_max,
        };

        let input_path = site_val["input_file"].as_str().unwrap_or("").to_string();
        let raw_phones = fs::read_to_string(&input_path)
            .unwrap_or_else(|_| {
                info!("skip — introuvable: {}", input_path);
                String::new()
            });

        let phones: Vec<String> = raw_phones
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(String::from)
            .collect();

        info!("site={} phones={}", site_cfg.name, phones.len());

        let pool_c   = Arc::clone(&pool);
        let output_c = Arc::clone(&output);
        let sem_c    = Arc::clone(&sem);
        let cfg_c    = site_cfg.clone();

        let handle = tokio::spawn(async move {
            futures::stream::iter(phones)
                .for_each_concurrent(None, |phone| {
                    let pool_i   = Arc::clone(&pool_c);
                    let output_i = Arc::clone(&output_c);
                    let sem_i    = Arc::clone(&sem_c);
                    let cfg_i    = cfg_c.clone();

                    async move {
                        let _permit = sem_i.acquire().await.unwrap();
                        check_number(phone, cfg_i, pool_i, output_i).await;
                    }
                })
                .await;
        });

        handles.push(handle);
    }

    for h in handles {
        let _ = h.await;
    }

    output.flush_all();
    let (v, nf, e) = output.summary();
    info!("done. valid={} not_found={} error={}", v, nf, e);

    Ok(())
}