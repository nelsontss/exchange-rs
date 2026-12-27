//! One anonymous work counter per process. No labels or request data.
use std::{
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

static OPERATIONS: AtomicU64 = AtomicU64::new(0);

pub fn record() {
    OPERATIONS.fetch_add(1, Ordering::Relaxed);
}

/// Disabled unless a private output directory is explicitly configured.
pub fn start() {
    let Some(dir) = std::env::var_os("EXCHANGE_METRICS_DIR") else {
        return;
    };
    tokio::spawn(async move {
        let mut last = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let count = OPERATIONS.swap(0, Ordering::Relaxed);
            let elapsed = last.elapsed();
            last = Instant::now();
            let output = dir.clone();
            let result =
                tokio::task::spawn_blocking(move || write_rate(Path::new(&output), count, elapsed))
                    .await;
            if !matches!(result, Ok(Ok(()))) {
                tracing::warn!("could not publish aggregate operation rate");
            }
        }
    });
}

fn write_rate(dir: &Path, count: u64, elapsed: Duration) -> std::io::Result<()> {
    let temp = dir.join("rate.tmp");
    std::fs::write(
        &temp,
        format!("{:.2}", count as f64 / elapsed.as_secs_f64()),
    )?;
    std::fs::rename(temp, dir.join("rate"))
}

#[cfg(test)]
mod tests {
    #[test]
    fn sample_uses_elapsed_time() {
        let dir = tempfile::tempdir().unwrap();
        super::write_rate(dir.path(), 15, std::time::Duration::from_secs(12)).unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("rate")).unwrap(),
            "1.25"
        );
    }
}
