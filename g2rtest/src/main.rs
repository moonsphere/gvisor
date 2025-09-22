#[cfg(target_os = "linux")]
mod pipe;
#[cfg(target_os = "linux")]
mod queue;
#[cfg(target_os = "linux")]
mod server;
#[cfg(target_os = "linux")]
mod shm;

#[cfg(target_os = "linux")]
use std::env;
#[cfg(target_os = "linux")]
use std::sync::Arc;

#[cfg(target_os = "linux")]
use anyhow::{anyhow, Context, Result};

#[cfg(target_os = "linux")]
use server::{RawQueueConfig, SharedMemServer};

#[cfg(target_os = "linux")]
fn parse_queue_config(var: &str) -> Result<RawQueueConfig> {
    let value = env::var(var).with_context(|| format!("missing env var {var}"))?;
    let parts = value
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<i32>())
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| anyhow!("invalid fd in {var}: {e}"))?;
    if parts.len() != 5 {
        return Err(anyhow!("{var} must contain exactly 5 fds"));
    }
    Ok(RawQueueConfig {
        data_fd: parts[0],
        event_fd: parts[1],
        tx_pipe_fd: parts[2],
        rx_pipe_fd: parts[3],
        shared_data_fd: parts[4],
    })
}

#[cfg(target_os = "linux")]
#[tokio::main]
async fn main() -> Result<()> {
    let req_cfg = parse_queue_config("G2R_REQ_FDS")?;
    let resp_cfg = parse_queue_config("G2R_RESP_FDS")?;
    let server = Arc::new(SharedMemServer::new(req_cfg, resp_cfg)?);
    server.run().await
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("g2rtest requires Linux");
}
