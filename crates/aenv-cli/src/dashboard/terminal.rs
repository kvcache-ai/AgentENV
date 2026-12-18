use super::api::valid_id;
use crate::{
    client::Client,
    commands::connect,
    grpc::{build_start_request, StartOpts},
};
use anyhow::Result;
use axum::extract::ws::{Message, WebSocket};
use envd::process::{
    self, process_event, process_selector, stream_input_request, ProcessSelector, StartResponse,
    StreamInputRequest,
};
use futures::{channel::mpsc, StreamExt};
use std::time::Duration;

#[derive(serde::Deserialize)]
struct Size {
    cols: u32,
    rows: u32,
}

// The guest owns the PTY. Keep credentials in the client and forward only guest I/O.
pub(super) async fn shell(socket: &mut WebSocket, client: Client, id: String) -> Result<()> {
    valid_id(&id)?;
    let transport = tokio::task::spawn_blocking(move || {
        let guest = client.connect_sandbox(&id, crate::commands::DEFAULT_TIMEOUT_SECS)?;
        client.transport(&id, guest.envd_access_token.as_deref())
    })
    .await??;
    let request = build_start_request(StartOpts {
        cmd: "/agentenv/bin/busybox",
        args: vec![
            "sh".into(),
            "-c".into(),
            connect::INTERACTIVE_SHELL_DISPATCHER.into(),
        ],
        envs: [
            ("TERM".into(), "xterm-256color".into()),
            ("COLORTERM".into(), "truecolor".into()),
        ]
        .into(),
        pty: Some((90, 18)),
        stdin: true,
    });
    let mut output = transport
        .server_stream::<_, StartResponse>("Start", request)
        .await?;
    let pid =
        tokio::time::timeout(Duration::from_secs(30), connect::wait_for_pid(&mut output)).await??;
    let selector = ProcessSelector {
        selector: Some(process_selector::Selector::Pid(pid)),
    };
    let (mut tx, rx) = mpsc::channel(64);
    tx.try_send(StreamInputRequest {
        event: Some(stream_input_request::Event::Start(
            stream_input_request::StartEvent {
                process: Some(selector.clone()),
            },
        )),
    })?;
    let input = transport.client_stream::<_, process::StreamInputResponse, _>("StreamInput", rx);
    tokio::pin!(input);
    let mut tick = tokio::time::interval(Duration::from_secs(10));
    loop {
        tokio::select! {
            response=&mut input=>{response?;break;}
            _=tick.tick()=>tx.try_send(connect::keepalive_input())?,
            msg=socket.recv()=>match msg{
                Some(Ok(Message::Binary(bytes)))=>tx.try_send(connect::pty_input(bytes.to_vec()))?,
                Some(Ok(Message::Text(s)))=>{
                    if let Ok(Size{cols:cols @ 10..=400,rows:rows @ 2..=160})=serde_json::from_str(&s){
                        let req=process::UpdateRequest{process:Some(selector.clone()),pty:Some(process::Pty{size:Some(process::pty::Size{cols,rows})})};
                        transport.unary::<_,process::UpdateResponse>("Update",req).await?;
                    }
                }
                Some(Ok(Message::Ping(_)|Message::Pong(_)))=>{},
                _=>break,
            },
            msg=output.next()=>{
                let Some(msg)=msg else{break};
                match msg?.event.and_then(|e|e.event){
                    Some(process_event::Event::Data(data))=>{
                        if let Some(process_event::data_event::Output::Pty(bytes)|process_event::data_event::Output::Stdout(bytes))=data.output{
                            socket.send(Message::Binary(bytes.into())).await?;
                        }
                    }
                    Some(process_event::Event::End(_))=>break,
                    _=>{}
                }
            },
        }
    }
    Ok(())
}
