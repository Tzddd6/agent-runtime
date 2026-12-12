//! Warm index diagnostic. Independent disposable on-disk directory per invocation.
//! Existing records have identical stable shape and deterministic creation order.
use aios_storage::job_store::{JobLayout, JobStore};
use serde_json::json;
use std::fs;
use std::io;
use std::time::Instant;

fn main() -> io::Result<()> {
    let n: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .filter(|n| matches!(n, 0 | 1000 | 10000))
        .ok_or_else(|| io::Error::other("expected 0, 1000, or 10000 history records"))?;
    let dir = tempfile::Builder::new().prefix("nn-jobs-").tempdir()?;
    for i in 0..n {
        let id = format!("history{i:06}");
        let path = dir.path().join(format!("{id}.json"));
        fs::write(&path, json!({"id":id,"preset":"engineering","project":"order_service","tenant_id":format!("tenant{}",i%4),"status":"succeeded","created":i}).to_string())?;
    }
    let store = JobStore::open(dir.path(), JobLayout::Console)?;
    let opened = Instant::now();
    let old = store.load(16)?;
    let load_us = opened.elapsed().as_micros();
    assert_eq!(old.len(), n.min(16));
    let mut samples = Vec::new();
    for i in 0..16 {
        let id = format!("newjob{i:06}");
        for status in ["queued", "running", "succeeded"] {
            let record = json!({"id":id,"preset":"engineering","project":"order_service","tenant_id":format!("tenant{}",i%4),"status":status,"created":n+i});
            let start = Instant::now();
            store.save(&record)?;
            let save_us = start.elapsed().as_micros();
            let read = Instant::now();
            let latest = store.load(16)?;
            let read_us = read.elapsed().as_micros();
            assert_eq!(latest.len(), 16.min(n + i + 1));
            assert!(latest.iter().any(|row| row["id"] == id
                && row["status"]
                    == if status == "running" {
                        "interrupted"
                    } else {
                        status
                    }));
            samples.push(json!({"id":id,"status":status,"save_us":save_us,"load_us":read_us}));
        }
    }
    let reopened = JobStore::open(dir.path(), JobLayout::Console)?;
    assert_eq!(store.load(16)?, reopened.load(16)?);
    println!(
        "{}",
        json!({"history":n,"first_load_us":load_us,"window":16,"samples":samples,"verified_after_restart":true,"disabled":std::env::var("AIOS_NN_DISABLE").unwrap_or_default()})
    );
    dir.close()
}
