use anyhow::{Context, Result};
use interprocess::local_socket::{
    ListenerOptions,
    tokio::{Listener, Stream, prelude::*},
};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;
use tokio::time::{Duration, timeout};
use tracing::{debug, error, info, warn};

use std::sync::Arc;

use crate::shared::constants::{ALLOWED_METHODS, HELLO_TIMEOUT_SECS};
use crate::shared::paths;
use crate::shared::protocol::{HostMessage, RequestMessage, ResponseMessage};

use super::native_messaging;
use super::registry;
use super::router::Router;

/// Start the daemon: read hello from browser, publish socket, bridge traffic.
pub async fn run() -> Result<()> {
    let mut stdin = io::stdin();
    let stdout = Arc::new(Mutex::new(io::stdout()));

    // Step 1: Wait for hello from the extension
    info!("waiting for hello from extension...");
    let hello = timeout(Duration::from_secs(HELLO_TIMEOUT_SECS), async {
        native_messaging::read_message(&mut stdin).await
    })
    .await
    .context("hello timeout")??
    .context("stdin closed before hello")?;

    let hello = match hello {
        HostMessage::Hello(h) => h,
        other => anyhow::bail!("expected hello, got: {:?}", other),
    };

    let instance_id = hello.instance_id.clone();
    info!(instance_id = %instance_id, browser = %hello.browser, "received hello");

    // Step 2: Publish registry and bind IPC listener
    registry::publish(&hello)?;
    let ipc_name = paths::instance_ipc_name(&instance_id);
    let name = create_ipc_name(&ipc_name)?;
    let listener = ListenerOptions::new()
        .name(name)
        .create_tokio()
        .context("failed to bind IPC listener")?;
    info!(ipc_name = %ipc_name, "IPC listener published");

    // Step 3: Run the main select loop
    let router = Arc::new(Mutex::new(Router::new()));
    let result = main_loop(&mut stdin, stdout.clone(), listener, router.clone()).await;

    // Step 4: Cleanup
    info!("shutting down, cleaning up...");
    router.lock().await.fail_all("daemon shutting down");
    registry::cleanup(&instance_id);

    result
}

async fn main_loop(
    stdin: &mut (impl io::AsyncRead + Unpin),
    stdout: Arc<Mutex<impl io::AsyncWrite + Unpin + Send + 'static>>,
    listener: Listener,
    router: Arc<Mutex<Router>>,
) -> Result<()> {
    // read_exact is not cancellation-safe. Keep the stdin loop alive while accepting
    // IPC clients, including clients that connect halfway through a browser frame.
    let browser_frames = async {
        loop {
            match native_messaging::read_message(stdin).await {
                Ok(Some(HostMessage::Response(resp))) => {
                    debug!(id = %resp.id, "response from extension");
                    router.lock().await.deliver(resp);
                }
                Ok(Some(other)) => {
                    warn!("unexpected message from browser: {:?}", other);
                }
                Ok(None) => {
                    info!("browser closed stdin, exiting");
                    return Ok(());
                }
                Err(e) => {
                    error!("error reading from browser: {e:#}");
                    return Err(e);
                }
            }
        }
    };
    let clients = async {
        loop {
            let stream = listener
                .accept()
                .await
                .context("failed to accept CLI connection")?;
            debug!("new CLI client connected");
            let router = router.clone();
            let stdout = stdout.clone();

            // Handle each CLI client in a spawned task
            tokio::spawn(async move {
                if let Err(e) = handle_cli_client(stream, router, stdout).await {
                    warn!("CLI client error: {e:#}");
                }
            });
        }
    };
    tokio::select! {
        result = browser_frames => result,
        result = clients => result,
    }
}

async fn handle_cli_client(
    stream: Stream,
    router: Arc<Mutex<Router>>,
    stdout: Arc<Mutex<impl io::AsyncWrite + Unpin>>,
) -> Result<()> {
    let (reader, writer) = tokio::io::split(stream);
    let mut writer = writer;
    let mut reader = BufReader::new(reader);
    let mut line = String::new();

    // Read one NDJSON line from the CLI
    reader
        .read_line(&mut line)
        .await
        .context("failed to read from CLI")?;

    if line.is_empty() {
        return Ok(()); // Client disconnected
    }

    let msg: HostMessage =
        serde_json::from_str(line.trim()).context("failed to parse CLI message")?;

    let request = match msg {
        HostMessage::Request(r) => r,
        _ => {
            let err_resp = HostMessage::Response(ResponseMessage::error(
                "unknown".into(),
                "PARSE_ERROR",
                "expected a request message",
            ));
            let json = serde_json::to_string(&err_resp)?;
            writer.write_all(json.as_bytes()).await?;
            writer.write_all(b"\n").await?;
            return Ok(());
        }
    };

    // Validate method against allowlist
    if !ALLOWED_METHODS.contains(&request.method.as_str()) {
        let resp = HostMessage::Response(ResponseMessage::error(
            request.id,
            "METHOD_NOT_ALLOWED",
            format!("method '{}' is not in the allowlist", request.method),
        ));
        let json = serde_json::to_string(&resp)?;
        writer.write_all(json.as_bytes()).await?;
        writer.write_all(b"\n").await?;
        return Ok(());
    }

    // Register in router and forward to browser
    let rx = router.lock().await.register(request.id.clone());

    let forward_msg = HostMessage::Request(RequestMessage {
        id: request.id.clone(),
        method: request.method,
        params: request.params,
    });
    {
        let mut stdout = stdout.lock().await;
        native_messaging::write_message(&mut *stdout, &forward_msg).await?;
    }

    // Wait for response from browser (routed back via router)
    let response = rx.await.context("router channel closed")?;

    // Send response back to CLI client
    let resp_msg = HostMessage::Response(response);
    let json = serde_json::to_string(&resp_msg)?;
    writer.write_all(json.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};

    #[tokio::test]
    async fn ipc_requests_can_arrive_during_a_native_response_frame() {
        let id = uuid::Uuid::new_v4();
        #[cfg(windows)]
        let ipc_name = format!("ptd-test-{id}");
        #[cfg(unix)]
        let ipc_name = format!("/tmp/ptd-test-{id}.sock");
        let listener = ListenerOptions::new()
            .name(create_ipc_name(&ipc_name).unwrap())
            .create_tokio()
            .unwrap();
        // A small buffer means write_all(prefix) completes only after the reader has
        // consumed bytes. This deterministically overlaps a new IPC client with read_exact.
        let (mut browser_input, mut host_input) = io::duplex(1);
        let (mut browser_output, host_output) = io::duplex(4096);
        let task = tokio::spawn(async move {
            main_loop(
                &mut host_input,
                Arc::new(Mutex::new(host_output)),
                listener,
                Arc::new(Mutex::new(Router::new())),
            )
            .await
            .unwrap();
        });
        timeout(Duration::from_secs(5), async {
            let mut first = BufReader::new(Stream::connect(create_ipc_name(&ipc_name).unwrap()).await.unwrap());
            first.write_all(b"{\"type\":\"request\",\"id\":\"req1\",\"method\":\"webCatalog\",\"params\":null}\n").await.unwrap();
            let frame = native_messaging::read_message(&mut browser_output).await.unwrap().unwrap();
            assert!(matches!(frame, HostMessage::Request(r) if r.method == "webCatalog"));
            let mut reply = Vec::new();
            native_messaging::write_message(&mut reply, &HostMessage::Response(
                ResponseMessage::success("req1".into(), serde_json::json!([]))
            )).await.unwrap();
            browser_input.write_all(&reply[..6]).await.unwrap();
            let mut second = BufReader::new(Stream::connect(create_ipc_name(&ipc_name).unwrap()).await.unwrap());
            second.write_all(b"{\"type\":\"request\",\"id\":\"req2\",\"method\":\"getAllCookies\",\"params\":null}\n").await.unwrap();
            let mut denied = String::new();
            second.read_line(&mut denied).await.unwrap();
            assert!(denied.contains("METHOD_NOT_ALLOWED"));
            browser_input.write_all(&reply[6..]).await.unwrap();
            let mut result = String::new();
            first.read_line(&mut result).await.unwrap();
            let response = serde_json::from_str::<HostMessage>(&result).unwrap();
            assert!(matches!(response, HostMessage::Response(r) if r.id == "req1" && r.result == Some(serde_json::json!([]))));
            browser_input.shutdown().await.unwrap();
            task.await.unwrap();
            assert_eq!(browser_output.read_u8().await.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
        }).await.expect("complete frames must survive concurrent clients");
    }
}

/// Create a platform-appropriate IPC name.
///
/// On Unix, uses filesystem path via `GenericFilePath`.
/// On Windows, uses namespaced pipe name via `GenericNamespaced`.
fn create_ipc_name(ipc_name: &str) -> Result<interprocess::local_socket::Name<'_>> {
    #[cfg(unix)]
    {
        use interprocess::local_socket::{GenericFilePath, ToFsName};
        ipc_name
            .to_fs_name::<GenericFilePath>()
            .context("failed to create IPC name")
    }
    #[cfg(windows)]
    {
        use interprocess::local_socket::{GenericNamespaced, ToNsName};
        ipc_name
            .to_ns_name::<GenericNamespaced>()
            .context("failed to create IPC name")
    }
}
