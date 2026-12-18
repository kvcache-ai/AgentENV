use std::io::{Read, Write};
use std::pin::Pin;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

use super::DEFAULT_TIMEOUT_SECS;
use crate::client::{buildkit::bridge, Client};
use crate::grpc::{build_start_request, pty_envs, RpcError, StartOpts, Transport};
use crate::pty::{terminal_size, RawModeGuard};
use anyhow::{anyhow, bail, ensure, Context, Result};
use clap::Args as ClapArgs;
use des::{
    cipher::{generic_array::GenericArray, BlockEncrypt, KeyInit},
    Des,
};
use envd::filesystem::{StatRequest, StatResponse};
use envd::process::{
    process_event, process_input, process_selector, stream_input_request, ConnectRequest,
    ConnectResponse, ProcessInput, ProcessSelector, Pty, SendInputRequest, StartResponse,
    StreamInputRequest, UpdateRequest,
};
use futures::{channel::mpsc, SinkExt, Stream, StreamExt};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    task::JoinSet,
};
use tokio_tungstenite::{tungstenite::Message, WebSocketStream};

const VNC_RFB_VERSION: &[u8; 12] = b"RFB 003.008\n";
const SECURITY_NONE: u8 = 1;
const SECURITY_VNC: u8 = 2;

const EXIT_SANDBOX_PAUSED: i32 = 130;
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(1);
const PAUSE_STATE_PROBE_INTERVAL: Duration = Duration::from_secs(5);
const SESSION_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(60);
const SESSION_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(5);
const INPUT_OUTPUT_STALL_TIMEOUT: Duration = Duration::from_millis(500);
// agentenv proxy has PROXY_REQUEST_BODY_IDLE_TIMEOUT of 30s
const STREAM_INPUT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const STREAM_INPUT_RECONNECT_DELAY: Duration = Duration::from_millis(100);
const INPUT_STATE_POLL_INTERVAL: Duration = Duration::from_millis(50);
const OUTPUT_IDLE_TIMEOUT: Duration = Duration::from_millis(500);
const OUTPUT_RECONNECT_DELAY: Duration = Duration::from_millis(500);
const OUTPUT_RECONNECT_TIMEOUT: Duration = Duration::from_millis(800);
const OUTPUT_RECONNECT_GRACE: Duration = Duration::from_millis(750);
const RECONNECT_PROBE_TIMEOUT: Duration = Duration::from_millis(200);
const RECONNECT_PAUSE_JOIN_TIMEOUT: Duration = Duration::from_millis(450);
const SEND_INPUT_TIMEOUT: Duration = Duration::from_millis(500);
const RESIZE_POLL_INTERVAL: Duration = Duration::from_millis(250);
const SANDBOX_LOST_TIMEOUT: Duration = Duration::from_secs(10);
const INTERACTIVE_SHELL_DISPATCHER: &str = concat!(
    "if [ -x /bin/bash ] && /bin/bash -c 'exit 0' >/dev/null 2>&1; then ",
    "exec /bin/bash; fi; ",
    "if [ -x /bin/sh ] && /bin/sh -c 'exit 0' >/dev/null 2>&1; then ",
    "exec /bin/sh; fi; ",
    "exec /agentenv/bin/busybox sh"
);

#[derive(ClapArgs)]
pub struct Args {
    #[arg(add = crate::commands::completion::add_active_sandbox_candidates())]
    sandbox_id: String,
    /// Open the graphical console in a VNC viewer (QEMU Windows sandboxes only)
    #[arg(long)]
    vnc: bool,
}

pub fn run(args: Args) -> Result<()> {
    let client = Client::from_env()?;
    let rt = super::tokio_rt()?;
    if args.vnc {
        return rt.block_on(open_vnc(&client, &args.sandbox_id));
    }
    let code = rt.block_on(attach(&client, &args.sandbox_id))?;
    std::process::exit(code);
}

/// Bridge a local port to the sandbox console, open the system VNC viewer on
/// it, and keep the sandbox alive until interrupted.
async fn open_vnc(client: &Client, sandbox_id: &str) -> Result<()> {
    client.connect_sandbox(sandbox_id, DEFAULT_TIMEOUT_SECS)?;
    let mut probe = client.open_vnc(sandbox_id).await?;
    let _ = probe.close(None).await;
    let password = random_vnc_password()?;
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    let port = listener.local_addr()?.port();
    let url = format!("vnc://:{password}@127.0.0.1:{port}");
    eprintln!("VNC console of {sandbox_id} at 127.0.0.1:{port} (password {password}); press Ctrl-C to close");
    let opener = if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    };
    let viewer = async {
        match tokio::process::Command::new(opener).arg(&url).spawn() {
            Ok(mut child) => match child.wait().await {
                Ok(status) if status.success() => {}
                Ok(status) => eprintln!("{opener} exited with {status}; connect a viewer manually"),
                Err(error) => {
                    eprintln!("could not wait for {opener}: {error}; connect a viewer manually")
                }
            },
            Err(error) => eprintln!("could not run {opener}: {error}; connect a viewer manually"),
        }
        std::future::pending::<()>().await;
    };

    let keepalive = async {
        let mut interval = tokio::time::interval(SESSION_KEEPALIVE_INTERVAL);
        interval.tick().await;
        loop {
            interval.tick().await;
            refresh_session_keepalive(client.clone(), sandbox_id.to_owned()).await;
        }
    };
    tokio::select! {
        result = vnc_tunnel(client, sandbox_id, listener, &password) => result,
        () = keepalive => Ok(()),
        () = viewer => Ok(()),
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}

/// Serve VNC viewers on `listener`, one console connection per viewer.
async fn vnc_tunnel(
    client: &Client,
    sandbox_id: &str,
    listener: TcpListener,
    password: &str,
) -> Result<()> {
    let sandbox_id = sandbox_id.to_owned();
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            connection = listener.accept() => {
                let (mut stream, _) = connection?;
                stream.set_nodelay(true)?;
                let client = client.clone();
                let sandbox_id = sandbox_id.clone();
                let password = password.to_owned();
                connections.spawn(async move {
                    let mut socket = client.open_vnc(&sandbox_id).await?;
                    let pending = tokio::time::timeout(Duration::from_secs(30), async {
                        let pending = server_handshake(&mut socket).await?;
                        viewer_handshake(&mut stream, &password).await?;
                        Ok::<_, anyhow::Error>(pending)
                    })
                    .await
                    .context("VNC handshake timed out")??;
                    stream.write_all(&pending).await?;
                    bridge(stream, socket).await
                });
            }
            Some(result) = connections.join_next() => {
                if let Err(error) = result? {
                    eprintln!("VNC connection closed: {error:#}");
                }
            }
        }
    }
}

/// A random password for VNC authentication, which uses at most 8 characters.
fn random_vnc_password() -> Result<String> {
    let mut bytes = [0u8; 4];
    getrandom::fill(&mut bytes).map_err(|error| anyhow!("generate VNC password: {error}"))?;
    Ok(hex(&bytes))
}

/// Negotiate RFB 3.8 without authentication with the server, up to the
/// point where it waits for ClientInit. Returns bytes read past that point.
async fn server_handshake<S>(socket: &mut WebSocketStream<S>) -> Result<Vec<u8>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut buffer = Vec::new();
    let version = read_message_bytes(socket, &mut buffer, 12).await?;
    ensure!(
        version.starts_with(b"RFB 003."),
        "VNC server sent an invalid version"
    );
    socket
        .send(Message::Binary(VNC_RFB_VERSION.to_vec().into()))
        .await?;
    let count = read_message_bytes(socket, &mut buffer, 1).await?[0];
    if count == 0 {
        let length = u32::from_be_bytes(
            read_message_bytes(socket, &mut buffer, 4)
                .await?
                .try_into()
                .unwrap(),
        );
        let reason = read_message_bytes(socket, &mut buffer, length as usize).await?;
        bail!("VNC server refused: {}", String::from_utf8_lossy(&reason));
    }
    let types = read_message_bytes(socket, &mut buffer, count.into()).await?;
    ensure!(
        types.contains(&SECURITY_NONE),
        "VNC server requires authentication"
    );
    socket
        .send(Message::Binary(vec![SECURITY_NONE].into()))
        .await?;
    let result = read_message_bytes(socket, &mut buffer, 4).await?;
    ensure!(result == [0; 4], "VNC server rejected the connection");
    Ok(buffer)
}

async fn read_message_bytes<S>(
    socket: &mut WebSocketStream<S>,
    buffer: &mut Vec<u8>,
    length: usize,
) -> Result<Vec<u8>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    while buffer.len() < length {
        match socket.next().await.context("VNC server closed")?? {
            Message::Binary(bytes) => buffer.extend_from_slice(&bytes),
            Message::Close(_) => bail!("VNC server closed"),
            Message::Text(_) => bail!("expected binary VNC stream"),
            _ => {}
        }
    }
    Ok(buffer.drain(..length).collect())
}

/// Act as an RFB server towards the viewer: offer only VNC authentication
/// and check its response to a random challenge.
async fn viewer_handshake<T>(stream: &mut T, password: &str) -> Result<()>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    stream.write_all(VNC_RFB_VERSION).await?;
    let mut version = [0u8; 12];
    stream.read_exact(&mut version).await?;
    let minor: u32 = std::str::from_utf8(&version)
        .ok()
        .and_then(|v| v.strip_prefix("RFB 003."))
        .and_then(|v| v.trim_end().parse().ok())
        .context("VNC viewer sent an invalid version")?;
    if minor < 7 {
        // RFB 3.3: the server picks the security type.
        stream
            .write_all(&u32::from(SECURITY_VNC).to_be_bytes())
            .await?;
    } else {
        stream.write_all(&[1, SECURITY_VNC]).await?;
        ensure!(
            stream.read_u8().await? == SECURITY_VNC,
            "VNC viewer chose an unsupported security type"
        );
    }
    let mut challenge = [0u8; 16];
    getrandom::fill(&mut challenge).map_err(|error| anyhow!("generate VNC challenge: {error}"))?;
    stream.write_all(&challenge).await?;
    let mut response = [0u8; 16];
    stream.read_exact(&mut response).await?;
    if response == vnc_auth_response(password.as_bytes(), challenge) {
        stream.write_all(&0u32.to_be_bytes()).await?;
        return Ok(());
    }
    stream.write_all(&1u32.to_be_bytes()).await?;
    if minor >= 8 {
        let reason = b"wrong VNC password";
        stream
            .write_all(&(reason.len() as u32).to_be_bytes())
            .await?;
        stream.write_all(reason).await?;
    }
    bail!("VNC viewer sent a wrong password")
}

/// VNC authentication: DES-encrypt the challenge with the password,
/// NUL-padded to 8 bytes with each byte's bits reversed, as the key.
fn vnc_auth_response(password: &[u8], mut challenge: [u8; 16]) -> [u8; 16] {
    let mut key = [0u8; 8];
    for (slot, byte) in key.iter_mut().zip(password) {
        *slot = byte.reverse_bits();
    }
    let cipher = Des::new(GenericArray::from_slice(&key));
    for block in challenge.as_chunks_mut::<8>().0 {
        cipher.encrypt_block(GenericArray::from_mut_slice(block));
    }
    challenge
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

async fn has_windows_shell(transport: &Transport) -> Result<bool> {
    // Probe the guest filesystem so shell selection also works for restored sandboxes.
    let probe = transport.unary_service::<_, StatResponse>(
        "filesystem.Filesystem",
        "Stat",
        StatRequest {
            path: r"C:\Windows\System32\cmd.exe".to_owned(),
        },
        None,
    );
    resolve_guest_shell(probe, Duration::from_secs(2)).await
}

async fn resolve_guest_shell(
    probe: impl std::future::Future<Output = Result<StatResponse>>,
    timeout: Duration,
) -> Result<bool> {
    let result = tokio::time::timeout(timeout, probe)
        .await
        .context("timed out detecting the guest shell")?;
    match result {
        Ok(response) => Ok(response.entry.is_some()),
        Err(error)
            if error
                .downcast_ref::<RpcError>()
                .is_some_and(|error| error.is_code("not_found")) =>
        {
            Ok(false)
        }
        Err(error) => Err(error).context("detect the guest shell"),
    }
}

pub(crate) async fn attach(client: &Client, sandbox_id: &str) -> Result<i32> {
    let sandbox = client.connect_sandbox(sandbox_id, DEFAULT_TIMEOUT_SECS)?;

    let (cols, rows) = terminal_size();
    let transport = Arc::new(client.transport(sandbox_id, sandbox.envd_access_token.as_deref())?);
    let windows = has_windows_shell(&transport).await?;
    let (cmd, args, envs) = if windows {
        ("cmd.exe", vec!["/d".to_owned()], Default::default())
    } else {
        (
            "/agentenv/bin/busybox",
            vec![
                "sh".to_owned(),
                "-c".to_owned(),
                INTERACTIVE_SHELL_DISPATCHER.to_owned(),
            ],
            pty_envs(),
        )
    };
    let req = build_start_request(StartOpts {
        cmd,
        args,
        envs,
        pty: Some((cols, rows)),
        stdin: true,
    });
    let mut stream = transport
        .server_stream::<_, StartResponse>("Start", req)
        .await?;
    let pid = wait_for_pid(&mut stream).await?;

    let raw = RawModeGuard::enter()?;
    let selector = ProcessSelector {
        selector: Some(process_selector::Selector::Pid(pid)),
    };

    let state = SessionState::new();
    let (stdin_tx, stdin_rx) = mpsc::unbounded();
    let (reconnect_tx, reconnect_rx) = mpsc::unbounded();
    let (reconnect_ack_tx, reconnect_ack_rx) = mpsc::unbounded();
    let (input_activity_tx, input_activity_rx) = mpsc::unbounded();

    spawn_stdin_pump(stdin_tx, state.clone());
    let input_task = maintain_stream_input(
        transport.clone(),
        selector.clone(),
        stdin_rx,
        state.clone(),
        input_activity_tx,
    );
    let output_task = maintain_output_stream(
        transport.clone(),
        selector.clone(),
        stream,
        state.clone(),
        reconnect_rx,
        reconnect_ack_tx,
    );
    let resize_task = resize_loop(transport.clone(), selector, state.clone());
    let watchdog_task = watchdog_loop(
        client.clone(),
        sandbox_id.to_string(),
        transport,
        state.clone(),
        reconnect_tx,
        reconnect_ack_rx,
        input_activity_rx,
    );

    tokio::pin!(input_task);
    tokio::pin!(output_task);
    tokio::pin!(resize_task);
    tokio::pin!(watchdog_task);

    let end = tokio::select! {
        end = &mut output_task => end,
        end = &mut input_task => end,
        end = &mut resize_task => end,
        end = &mut watchdog_task => end,
    };

    state.stop();
    drop(raw);
    Ok(exit_code(end, sandbox_id))
}

fn exit_code(end: SessionEnd, sandbox_id: &str) -> i32 {
    match end {
        SessionEnd::Clean => 0,
        SessionEnd::Exited(code) => {
            print_notice(&format!(
                "Terminal session ended. Re-run `aenv cn {sandbox_id}` to reconnect."
            ));
            code
        }
        SessionEnd::Paused => {
            print_notice(&format!(
                "Sandbox {sandbox_id} has been paused. Run `aenv resume {sandbox_id}` to resume it."
            ));
            EXIT_SANDBOX_PAUSED
        }
        SessionEnd::Deleted => {
            print_notice(&format!("Sandbox {sandbox_id} no longer exists."));
            EXIT_SANDBOX_PAUSED
        }
        SessionEnd::Lost => {
            print_notice(&format!(
                "Terminal session lost contact with sandbox {sandbox_id}. Re-run `aenv cn {sandbox_id}` to reconnect."
            ));
            EXIT_SANDBOX_PAUSED
        }
    }
}

fn print_notice(message: &str) {
    let mut stderr = std::io::stderr().lock();
    let _ = write!(stderr, "\r\x1b[2K{message}\r\n");
    let _ = stderr.flush();
}

enum SessionEnd {
    Clean,
    Exited(i32),
    Paused,
    Deleted,
    Lost,
}

#[derive(Clone)]
struct SessionState {
    done: Arc<AtomicBool>,
    reconnect_generation: Arc<AtomicU64>,
    activity_generation: Arc<AtomicU64>,
    output_activity: Arc<AtomicU64>,
    recovery_mode: Arc<AtomicBool>,
}

impl SessionState {
    fn new() -> Self {
        Self {
            done: Arc::new(AtomicBool::new(false)),
            reconnect_generation: Arc::new(AtomicU64::new(0)),
            activity_generation: Arc::new(AtomicU64::new(0)),
            output_activity: Arc::new(AtomicU64::new(0)),
            recovery_mode: Arc::new(AtomicBool::new(false)),
        }
    }

    fn stop(&self) {
        self.done.store(true, Ordering::Relaxed);
    }

    fn is_done(&self) -> bool {
        self.done.load(Ordering::Relaxed)
    }

    fn generation(&self) -> u64 {
        self.reconnect_generation.load(Ordering::Relaxed)
    }

    fn bump_generation(&self) {
        self.reconnect_generation.fetch_add(1, Ordering::Relaxed);
    }

    fn output_generation(&self) -> u64 {
        self.output_activity.load(Ordering::Relaxed)
    }

    fn record_output(&self) {
        self.output_activity.fetch_add(1, Ordering::Relaxed);
        self.recovery_mode.store(false, Ordering::Relaxed);
    }

    fn activity_generation(&self) -> u64 {
        self.activity_generation.load(Ordering::Relaxed)
    }

    fn record_activity(&self) {
        self.activity_generation.fetch_add(1, Ordering::Relaxed);
    }

    fn finish_recovery(&self) {
        self.recovery_mode.store(false, Ordering::Relaxed);
    }

    fn in_recovery(&self) -> bool {
        self.recovery_mode.load(Ordering::Relaxed)
    }

    fn request_recovery_reconnect(&self, reconnect_tx: &mpsc::UnboundedSender<()>) {
        self.recovery_mode.store(true, Ordering::Relaxed);
        self.bump_generation();
        let _ = reconnect_tx.unbounded_send(());
    }
}

async fn wait_for_pid<S>(stream: &mut S) -> Result<u32>
where
    S: StreamExt<Item = Result<StartResponse>> + Unpin,
{
    while let Some(msg) = stream.next().await {
        let msg = msg?;
        if let Some(process_event::Event::Start(start)) = msg.event.and_then(|w| w.event) {
            return Ok(start.pid);
        }
    }
    anyhow::bail!("stream closed before start event")
}

fn pty_input(payload: Vec<u8>) -> StreamInputRequest {
    StreamInputRequest {
        event: Some(stream_input_request::Event::Data(
            stream_input_request::DataEvent {
                input: Some(ProcessInput {
                    input: Some(process_input::Input::Pty(payload)),
                }),
            },
        )),
    }
}

fn keepalive_input() -> StreamInputRequest {
    StreamInputRequest {
        event: Some(stream_input_request::Event::Keepalive(
            stream_input_request::KeepAlive {},
        )),
    }
}

fn send_input_request(selector: ProcessSelector, payload: Vec<u8>) -> SendInputRequest {
    SendInputRequest {
        process: Some(selector),
        input: Some(ProcessInput {
            input: Some(process_input::Input::Pty(payload)),
        }),
    }
}

fn spawn_stdin_pump(stdin_tx: mpsc::UnboundedSender<Vec<u8>>, state: SessionState) {
    std::thread::spawn(move || {
        let mut stdin = std::io::stdin();
        let mut buf = [0u8; 4096];
        while !state.is_done() {
            match stdin.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    if stdin_tx.unbounded_send(buf[..n].to_vec()).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
}

async fn maintain_stream_input(
    transport: Arc<Transport>,
    selector: ProcessSelector,
    mut stdin_rx: mpsc::UnboundedReceiver<Vec<u8>>,
    state: SessionState,
    input_activity_tx: mpsc::UnboundedSender<u64>,
) -> SessionEnd {
    while !state.is_done() {
        if state.in_recovery() {
            while state.in_recovery() && !state.is_done() {
                tokio::select! {
                    Some(payload) = stdin_rx.next() => {
                        send_recovery_input(
                            &transport,
                            selector.clone(),
                            payload,
                        ).await;
                    }
                    _ = tokio::time::sleep(INPUT_STATE_POLL_INTERVAL) => {}
                }
            }
            continue;
        }

        let generation = state.generation();
        let (stream_tx, stream_rx) = mpsc::unbounded();
        let _ = stream_tx.unbounded_send(StreamInputRequest {
            event: Some(stream_input_request::Event::Start(
                stream_input_request::StartEvent {
                    process: Some(selector.clone()),
                },
            )),
        });

        let stream = transport
            .client_stream::<_, envd::process::StreamInputResponse, _>("StreamInput", stream_rx);
        tokio::pin!(stream);

        let mut keepalive = tokio::time::interval(STREAM_INPUT_KEEPALIVE_INTERVAL);

        loop {
            tokio::select! {
                result = &mut stream => {
                    if state.is_done() {
                        return SessionEnd::Clean;
                    }
                    if result.is_err() {
                        tokio::time::sleep(STREAM_INPUT_RECONNECT_DELAY).await;
                    }
                    break;
                }
                Some(payload) = stdin_rx.next() => {
                    state.record_activity();
                    if state.in_recovery() {
                        send_recovery_input(
                            &transport,
                            selector.clone(),
                            payload,
                        ).await;
                        break;
                    }

                    if should_expect_output(&payload) {
                        let _ = input_activity_tx.unbounded_send(state.output_generation());
                    }
                    route_input(&transport, selector.clone(), payload, &stream_tx).await;
                }
                _ = tokio::time::sleep(INPUT_STATE_POLL_INTERVAL) => {
                    if state.generation() != generation || state.in_recovery() {
                        break;
                    }
                }
                _ = keepalive.tick() => {
                    if stream_tx.unbounded_send(keepalive_input()).is_err() {
                        break;
                    }
                }
            }
        }
    }
    SessionEnd::Clean
}

fn should_expect_output(payload: &[u8]) -> bool {
    payload
        .iter()
        .any(|byte| matches!(*byte, 0x20..=0x7e) || *byte >= 0x80)
}

async fn send_recovery_input(transport: &Transport, selector: ProcessSelector, payload: Vec<u8>) {
    let req = send_input_request(selector, payload);
    let _ = tokio::time::timeout(
        SEND_INPUT_TIMEOUT,
        transport.unary::<_, envd::process::SendInputResponse>("SendInput", req),
    )
    .await;
}

async fn route_input(
    transport: &Transport,
    selector: ProcessSelector,
    payload: Vec<u8>,
    stream_tx: &mpsc::UnboundedSender<StreamInputRequest>,
) {
    if stream_tx.unbounded_send(pty_input(payload.clone())).is_ok() {
        return;
    }

    let req = send_input_request(selector, payload);
    let _ = tokio::time::timeout(
        SEND_INPUT_TIMEOUT,
        transport.unary::<_, envd::process::SendInputResponse>("SendInput", req),
    )
    .await;
}

enum OutputStream {
    Start(Pin<Box<dyn Stream<Item = Result<StartResponse>> + Send>>),
    Connect(Pin<Box<dyn Stream<Item = Result<ConnectResponse>> + Send>>),
}

async fn maintain_output_stream(
    transport: Arc<Transport>,
    selector: ProcessSelector,
    initial: impl Stream<Item = Result<StartResponse>> + Send + 'static,
    state: SessionState,
    mut reconnect_rx: mpsc::UnboundedReceiver<()>,
    reconnect_ack_tx: mpsc::UnboundedSender<()>,
) -> SessionEnd {
    let mut stream = Some(OutputStream::Start(Box::pin(initial)));
    let mut generation = state.generation();
    let mut reconnect_grace_until: Option<Instant> = None;

    while !state.is_done() {
        let Some(current_stream) = stream.as_mut() else {
            if let Some(next) = reconnect_output(&transport, selector.clone()).await {
                stream = Some(next);
                generation = state.generation();
                state.finish_recovery();
                reconnect_grace_until = Some(arm_output_reconnect_grace(&mut reconnect_rx));
                let _ = reconnect_ack_tx.unbounded_send(());
            }
            continue;
        };

        match drain_output_once(
            current_stream,
            &mut reconnect_rx,
            &state,
            &mut reconnect_grace_until,
        )
        .await
        {
            OutputDrain::Exited(code) => return SessionEnd::Exited(code),
            OutputDrain::Disconnected => {
                state.bump_generation();
                stream = reconnect_output(&transport, selector.clone()).await;
                if stream.is_some() {
                    generation = state.generation();
                    state.finish_recovery();
                    reconnect_grace_until = Some(arm_output_reconnect_grace(&mut reconnect_rx));
                    let _ = reconnect_ack_tx.unbounded_send(());
                }
            }
            OutputDrain::ReconnectRequested => {
                stream = reconnect_output(&transport, selector.clone()).await;
                if stream.is_some() {
                    generation = state.generation();
                    state.finish_recovery();
                    reconnect_grace_until = Some(arm_output_reconnect_grace(&mut reconnect_rx));
                    let _ = reconnect_ack_tx.unbounded_send(());
                }
            }
            OutputDrain::Idle => {
                let current = state.generation();
                if current == generation {
                    continue;
                }
                if reconnect_grace_until.is_some_and(|until| Instant::now() < until) {
                    generation = current;
                    continue;
                }
                stream = reconnect_output(&transport, selector.clone()).await;
                if stream.is_some() {
                    generation = current;
                    state.finish_recovery();
                    reconnect_grace_until = Some(arm_output_reconnect_grace(&mut reconnect_rx));
                    let _ = reconnect_ack_tx.unbounded_send(());
                }
            }
        }
    }

    SessionEnd::Clean
}

fn arm_output_reconnect_grace(reconnect_rx: &mut mpsc::UnboundedReceiver<()>) -> Instant {
    while reconnect_rx.try_recv().is_ok() {}
    Instant::now() + OUTPUT_RECONNECT_GRACE
}

enum OutputDrain {
    Exited(i32),
    Disconnected,
    ReconnectRequested,
    Idle,
}

async fn open_output_connection(
    transport: &Transport,
    selector: ProcessSelector,
) -> Result<Pin<Box<dyn Stream<Item = Result<ConnectResponse>> + Send>>> {
    transport
        .server_stream::<_, ConnectResponse>(
            "Connect",
            ConnectRequest {
                process: Some(selector),
            },
        )
        .await
}

async fn reconnect_output(
    transport: &Transport,
    selector: ProcessSelector,
) -> Option<OutputStream> {
    tokio::time::sleep(OUTPUT_RECONNECT_DELAY).await;
    let connect = open_output_connection(transport, selector);
    match tokio::time::timeout(OUTPUT_RECONNECT_TIMEOUT, connect).await {
        Ok(Ok(next)) => Some(OutputStream::Connect(next)),
        Ok(Err(_)) | Err(_) => None,
    }
}

async fn drain_output_once(
    stream: &mut OutputStream,
    reconnect_rx: &mut mpsc::UnboundedReceiver<()>,
    state: &SessionState,
    reconnect_grace_until: &mut Option<Instant>,
) -> OutputDrain {
    let mut reconnect_closed = false;

    loop {
        let next_event = async {
            match stream {
                OutputStream::Start(stream) => stream
                    .next()
                    .await
                    .map(|result| result.map(|resp| resp.event)),
                OutputStream::Connect(stream) => stream
                    .next()
                    .await
                    .map(|result| result.map(|resp| resp.event)),
            }
        };
        tokio::pin!(next_event);

        let next = tokio::select! {
            signal = reconnect_rx.next(), if !reconnect_closed => {
                if signal.is_none() {
                    reconnect_closed = true;
                    continue;
                }
                if reconnect_grace_until.is_some_and(|until| Instant::now() < until) {
                    while reconnect_rx.try_recv().is_ok() {}
                    continue;
                }
                return OutputDrain::ReconnectRequested;
            }
            event = tokio::time::timeout(OUTPUT_IDLE_TIMEOUT, &mut next_event) => event,
        };

        let event = match next {
            Ok(Some(Ok(event))) => event,
            Ok(Some(Err(_))) | Ok(None) => return OutputDrain::Disconnected,
            Err(_) => return OutputDrain::Idle,
        };
        state.finish_recovery();

        match write_output_event(event) {
            OutputWrite::End(end) => return end,
            OutputWrite::Continue { visible_output } => {
                if visible_output {
                    state.record_activity();
                    state.record_output();
                    *reconnect_grace_until = None;
                }
            }
        }
    }
}

enum OutputWrite {
    Continue { visible_output: bool },
    End(OutputDrain),
}

fn write_output_event(event: Option<envd::process::ProcessEvent>) -> OutputWrite {
    let Some(evt) = event.and_then(|w| w.event) else {
        return OutputWrite::Continue {
            visible_output: false,
        };
    };
    match evt {
        process_event::Event::Data(data) => match data.output {
            Some(process_event::data_event::Output::Pty(bytes))
            | Some(process_event::data_event::Output::Stdout(bytes)) => {
                let visible_output = !bytes.is_empty();
                let mut stdout = std::io::stdout().lock();
                if stdout
                    .write_all(&bytes)
                    .and_then(|_| stdout.flush())
                    .is_err()
                {
                    return OutputWrite::End(OutputDrain::Disconnected);
                }
                OutputWrite::Continue { visible_output }
            }
            _ => OutputWrite::Continue {
                visible_output: false,
            },
        },
        process_event::Event::End(end) => OutputWrite::End(OutputDrain::Exited(end.exit_code)),
        _ => OutputWrite::Continue {
            visible_output: false,
        },
    }
}

async fn resize_loop(
    transport: Arc<Transport>,
    selector: ProcessSelector,
    state: SessionState,
) -> SessionEnd {
    let mut last = terminal_size();
    while !state.is_done() {
        tokio::time::sleep(RESIZE_POLL_INTERVAL).await;
        let current = terminal_size();
        if current == last {
            continue;
        }
        last = current;
        let (cols, rows) = current;
        let req = UpdateRequest {
            process: Some(selector.clone()),
            pty: Some(Pty {
                size: Some(envd::process::pty::Size { cols, rows }),
            }),
        };
        let _ = transport
            .unary::<_, envd::process::UpdateResponse>("Update", req)
            .await;
    }
    SessionEnd::Clean
}

async fn watchdog_loop(
    client: Client,
    sandbox_id: String,
    transport: Arc<Transport>,
    state: SessionState,
    reconnect_tx: mpsc::UnboundedSender<()>,
    mut reconnect_ack_rx: mpsc::UnboundedReceiver<()>,
    mut input_activity_rx: mpsc::UnboundedReceiver<u64>,
) -> SessionEnd {
    let mut previous_health = ProbeStatus::Healthy;
    let mut recovered_health = false;
    let mut reconnect_in_flight = false;
    let mut quiet_until: Option<Instant> = None;
    let mut unhealthy_since: Option<Instant> = None;
    let mut pending_input: Option<InputStallProbe> = None;
    let mut next_pause_probe = Instant::now() + PAUSE_STATE_PROBE_INTERVAL;
    let mut next_keepalive = Instant::now() + SESSION_KEEPALIVE_INTERVAL;
    let mut last_keepalive_activity = state.activity_generation();

    while !state.is_done() {
        tokio::time::sleep(WATCHDOG_INTERVAL).await;

        while reconnect_ack_rx.try_recv().is_ok() {
            reconnect_in_flight = false;
            quiet_until = Some(Instant::now() + OUTPUT_RECONNECT_GRACE);
            if let (Some(probe), Some(until)) = (&mut pending_input, quiet_until) {
                probe.deadline = probe.deadline.max(until);
            }
        }

        if quiet_until.is_some_and(|until| Instant::now() >= until) {
            quiet_until = None;
        }

        while let Ok(output_generation) = input_activity_rx.try_recv() {
            if state.output_generation() != output_generation {
                pending_input = None;
                continue;
            }
            pending_input = Some(InputStallProbe {
                output_generation,
                deadline: Instant::now() + INPUT_OUTPUT_STALL_TIMEOUT,
            });
        }

        match envd_ready_probe(Arc::clone(&transport)).await {
            Ok(true) => {
                unhealthy_since = None;
                if matches!(previous_health, ProbeStatus::Unhealthy) {
                    recovered_health = true;
                }
                previous_health = ProbeStatus::Healthy;
            }
            Ok(false) | Err(_) => {
                let now = Instant::now();
                let since = unhealthy_since.get_or_insert(now);
                if now.duration_since(*since) >= SANDBOX_LOST_TIMEOUT {
                    return SessionEnd::Lost;
                }
                previous_health = ProbeStatus::Unhealthy;
                recovered_health = false;
            }
        }

        if recovered_health && quiet_until.is_none() {
            request_reconnect_once(
                &state,
                &reconnect_tx,
                &mut reconnect_in_flight,
                &mut recovered_health,
            );
        }

        if let Some(probe) = &mut pending_input {
            if state.output_generation() != probe.output_generation {
                pending_input = None;
                reconnect_in_flight = false;
                state.recovery_mode.store(false, Ordering::Relaxed);
            } else if Instant::now() >= probe.deadline {
                if let Some(until) = quiet_until {
                    probe.deadline = until;
                } else {
                    request_reconnect_once(
                        &state,
                        &reconnect_tx,
                        &mut reconnect_in_flight,
                        &mut recovered_health,
                    );
                    probe.deadline = Instant::now() + INPUT_OUTPUT_STALL_TIMEOUT;
                }
            }
        }

        if Instant::now() >= next_keepalive {
            next_keepalive = Instant::now() + SESSION_KEEPALIVE_INTERVAL;
            if should_refresh_session_keepalive(&state, &mut last_keepalive_activity) {
                refresh_session_keepalive(client.clone(), sandbox_id.clone()).await;
            }
        }

        if Instant::now() >= next_pause_probe {
            next_pause_probe = Instant::now() + PAUSE_STATE_PROBE_INTERVAL;
            let pause_client = client.clone();
            let pause_sandbox_id = sandbox_id.clone();
            let pause_probe = tokio::task::spawn_blocking(move || {
                pause_client.sandbox_state_with_timeout(&pause_sandbox_id, RECONNECT_PROBE_TIMEOUT)
            });
            match tokio::time::timeout(RECONNECT_PAUSE_JOIN_TIMEOUT, pause_probe).await {
                Ok(Ok(Ok(Some(state)))) if state == "paused" => return SessionEnd::Paused,
                Ok(Ok(Ok(None))) => return SessionEnd::Deleted,
                _ => {}
            }
        }
    }

    SessionEnd::Clean
}

fn request_reconnect_once(
    state: &SessionState,
    reconnect_tx: &mpsc::UnboundedSender<()>,
    reconnect_in_flight: &mut bool,
    recovered_health: &mut bool,
) {
    if *reconnect_in_flight {
        return;
    }
    state.request_recovery_reconnect(reconnect_tx);
    *reconnect_in_flight = true;
    *recovered_health = false;
}

async fn envd_ready_probe(transport: Arc<Transport>) -> Result<bool> {
    match tokio::time::timeout(RECONNECT_PROBE_TIMEOUT, transport.ready()).await {
        Ok(Ok(())) => Ok(true),
        Ok(Err(_)) | Err(_) => Ok(false),
    }
}

fn should_refresh_session_keepalive(state: &SessionState, last_activity: &mut u64) -> bool {
    let current_activity = state.activity_generation();
    if current_activity == *last_activity {
        return false;
    }
    *last_activity = current_activity;
    true
}

async fn refresh_session_keepalive(client: Client, sandbox_id: String) {
    let keepalive = tokio::task::spawn_blocking(move || {
        let _ = client.refresh_sandbox(&sandbox_id, Some(DEFAULT_TIMEOUT_SECS));
    });
    let _ = tokio::time::timeout(SESSION_KEEPALIVE_TIMEOUT, keepalive).await;
}

#[derive(Copy, Clone)]
struct InputStallProbe {
    output_generation: u64,
    deadline: Instant,
}

#[derive(Copy, Clone)]
enum ProbeStatus {
    Healthy,
    Unhealthy,
}

#[cfg(test)]
mod input_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use envd::process::ProcessEvent;
    use futures::stream;
    use tokio_tungstenite::tungstenite::protocol::Role;

    fn start_response(event: process_event::Event) -> StartResponse {
        StartResponse {
            event: Some(ProcessEvent { event: Some(event) }),
        }
    }

    #[tokio::test]
    async fn guest_shell_probe_only_falls_back_on_missing_path() {
        let missing = async {
            Err(RpcError {
                code: "not_found".into(),
                message: "missing".into(),
            }
            .into())
        };
        assert!(!resolve_guest_shell(missing, Duration::from_secs(1))
            .await
            .unwrap());
        let delayed = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(StatResponse::default())
        };
        let error = resolve_guest_shell(delayed, Duration::from_millis(5))
            .await
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("timed out detecting the guest shell"));
    }

    #[tokio::test]
    async fn output_keepalive_events_keep_recovery_from_sticking() {
        let responses = stream::iter([
            Ok(start_response(process_event::Event::Keepalive(
                process_event::KeepAlive {},
            ))),
            Ok(start_response(process_event::Event::End(
                process_event::EndEvent {
                    exit_code: 7,
                    exited: true,
                    status: String::new(),
                    error: None,
                },
            ))),
        ]);
        let mut stream = OutputStream::Start(Box::pin(responses));
        let (_reconnect_tx, mut reconnect_rx) = mpsc::unbounded();
        let state = SessionState::new();
        state.recovery_mode.store(true, Ordering::Relaxed);
        let mut reconnect_grace_until = None;

        let drained = drain_output_once(
            &mut stream,
            &mut reconnect_rx,
            &state,
            &mut reconnect_grace_until,
        )
        .await;

        assert!(matches!(drained, OutputDrain::Exited(7)));
        assert!(!state.in_recovery());
    }

    #[tokio::test]
    async fn output_stream_disconnect_requests_reconnect_even_without_health_failure() {
        let responses = stream::empty();
        let mut stream = OutputStream::Start(Box::pin(responses));
        let (_reconnect_tx, mut reconnect_rx) = mpsc::unbounded();
        let state = SessionState::new();
        let mut reconnect_grace_until = None;

        let drained = drain_output_once(
            &mut stream,
            &mut reconnect_rx,
            &state,
            &mut reconnect_grace_until,
        )
        .await;

        assert!(matches!(drained, OutputDrain::Disconnected));
    }

    #[test]
    fn session_keepalive_refresh_requires_new_activity() {
        let state = SessionState::new();
        let mut last_activity = state.activity_generation();

        assert!(!should_refresh_session_keepalive(
            &state,
            &mut last_activity
        ));

        state.record_activity();
        assert!(should_refresh_session_keepalive(&state, &mut last_activity));
        assert!(!should_refresh_session_keepalive(
            &state,
            &mut last_activity
        ));

        state.finish_recovery();
        assert!(!should_refresh_session_keepalive(
            &state,
            &mut last_activity
        ));
    }

    #[test]
    fn printable_input_stall_probe_requests_reconnect_after_timeout() {
        assert!(should_expect_output(b"ls\n"));
        assert!(!should_expect_output(b"\r"));

        let state = SessionState::new();
        let (reconnect_tx, mut reconnect_rx) = mpsc::unbounded();
        let mut reconnect_in_flight = false;
        let mut recovered_health = false;
        let mut probe = InputStallProbe {
            output_generation: state.output_generation(),
            deadline: Instant::now() - Duration::from_millis(1),
        };

        if state.output_generation() == probe.output_generation && Instant::now() >= probe.deadline
        {
            request_reconnect_once(
                &state,
                &reconnect_tx,
                &mut reconnect_in_flight,
                &mut recovered_health,
            );
            probe.deadline = Instant::now() + INPUT_OUTPUT_STALL_TIMEOUT;
        }

        assert!(state.in_recovery());
        assert!(reconnect_in_flight);
        assert!(reconnect_rx.try_recv().is_ok());
        assert!(probe.deadline > Instant::now());
    }
    #[test]
    fn auth_response_matches_reference_des() {
        // openssl enc -des-ecb -nopad -K 0001020304050607 of "12345678";
        // the key bytes are the bit-reversed password bytes.
        let password = [0x00, 0x80, 0x40, 0xc0, 0x20, 0xa0, 0x60, 0xe0];
        let response = vnc_auth_response(&password, *b"1234567812345678");
        assert_eq!(hex(&response[..8]), "a811d08843995e4a");
        assert_eq!(response[..8], response[8..]);
    }

    async fn run_viewer(minor: u32, password: &str) -> Result<(Vec<u8>, Result<()>)> {
        let (mut bridge_end, mut viewer) = tokio::io::duplex(1024);
        let server = tokio::spawn(async move {
            let result = viewer_handshake(&mut bridge_end, "s3cret").await;
            drop(bridge_end);
            result
        });
        let mut version = [0u8; 12];
        viewer.read_exact(&mut version).await?;
        assert_eq!(&version, VNC_RFB_VERSION);
        viewer
            .write_all(format!("RFB 003.{minor:03}\n").as_bytes())
            .await?;
        if minor < 7 {
            assert_eq!(viewer.read_u32().await?, 2);
        } else {
            let mut types = [0u8; 2];
            viewer.read_exact(&mut types).await?;
            assert_eq!(types, [1, SECURITY_VNC]);
            viewer.write_u8(SECURITY_VNC).await?;
        }
        let mut challenge = [0u8; 16];
        viewer.read_exact(&mut challenge).await?;
        viewer
            .write_all(&vnc_auth_response(password.as_bytes(), challenge))
            .await?;
        let mut rest = Vec::new();
        viewer.read_to_end(&mut rest).await?;
        Ok((rest, server.await?))
    }

    #[tokio::test]
    async fn viewer_handshake_accepts_right_password() -> Result<()> {
        for minor in [3, 7, 8, 889] {
            let (rest, result) = run_viewer(minor, "s3cret").await?;
            result?;
            assert_eq!(rest, [0, 0, 0, 0], "RFB 3.{minor}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn viewer_handshake_rejects_wrong_password() -> Result<()> {
        let (rest, result) = run_viewer(8, "wrong").await?;
        assert!(result.is_err());
        assert_eq!(&rest[..4], &[0, 0, 0, 1]);
        assert_eq!(&rest[8..], b"wrong VNC password");
        Ok(())
    }

    #[tokio::test]
    async fn server_handshake_selects_no_authentication() -> Result<()> {
        let (client, server) = tokio::io::duplex(1024);
        let mut socket = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let qemu = tokio::spawn(async move {
            server
                .send(Message::Binary(VNC_RFB_VERSION.to_vec().into()))
                .await?;
            let mut buffer = Vec::new();
            assert_eq!(
                read_message_bytes(&mut server, &mut buffer, 12).await?,
                VNC_RFB_VERSION
            );
            // Split frames must reassemble.
            server.send(Message::Binary(vec![1].into())).await?;
            server
                .send(Message::Binary(vec![SECURITY_NONE].into()))
                .await?;
            assert_eq!(
                read_message_bytes(&mut server, &mut buffer, 1).await?,
                [SECURITY_NONE]
            );
            server
                .send(Message::Binary(vec![0, 0, 0, 0, 0xaa].into()))
                .await?;
            Ok::<_, anyhow::Error>(server)
        });
        assert_eq!(server_handshake(&mut socket).await?, [0xaa]);
        qemu.await??;
        Ok(())
    }
}
