use anyhow::{Context, Result};
use poe_core::config::Config;
use poe_core::ipc::{ClientRequest, ClientResponse};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

/// Whole-exchange deadline: generous enough for a price check that has to spawn the UI or a
/// config reload that restarts it, but a hung daemon never leaves hotkey processes waiting.
const IPC_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(15);

pub async fn send_request(req: &ClientRequest) -> Result<ClientResponse> {
    tokio::time::timeout(IPC_EXCHANGE_TIMEOUT, exchange(req))
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "daemon did not answer within {}s (is it hung? try restarting `poe-overlay daemon`)",
                IPC_EXCHANGE_TIMEOUT.as_secs()
            )
        })?
}

async fn exchange(req: &ClientRequest) -> Result<ClientResponse> {
    let _runtime = Config::ensure_secure_runtime_dir()?;
    let sock_path = Config::control_socket_path()?;
    let stream = UnixStream::connect(&sock_path).await.with_context(|| {
        format!(
            "cannot connect to daemon at {} (is `poe-overlay daemon` running?)",
            sock_path.display()
        )
    })?;

    let (reader, mut writer) = stream.into_split();
    let mut line = serde_json::to_string(req)?;
    line.push('\n');
    writer.write_all(line.as_bytes()).await?;
    writer.shutdown().await?;

    let mut buf_reader = BufReader::new(reader);
    let mut resp_line = String::new();
    buf_reader.read_line(&mut resp_line).await?;
    if resp_line.trim().is_empty() {
        anyhow::bail!("daemon closed connection without response");
    }
    let resp: ClientResponse = serde_json::from_str(&resp_line)
        .with_context(|| format!("invalid JSON response from daemon: {resp_line}"))?;
    Ok(resp)
}
