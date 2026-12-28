use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{routing::get, Router};
use futures::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::debug;

use super::impls::auth::AuthError;
use super::ApiImpl;
use crate::orchestrator::OrchestratorError;
use crate::types::SandboxId;

pub(crate) fn router<I: AsRef<ApiImpl> + Clone + Send + Sync + 'static>(state: I) -> Router {
    Router::new()
        .route("/sandboxes/{sandbox_id}/vnc", get(connect::<I>))
        .with_state(state)
}

async fn connect<I: AsRef<ApiImpl>>(
    State(state): State<I>,
    Path(id): Path<String>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    let api = state.as_ref();
    let claims = match api.authenticate(&headers).await {
        Ok(claims) => claims,
        Err(AuthError::Banned) => return StatusCode::FORBIDDEN.into_response(),
        Err(AuthError::Unavailable) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        Err(AuthError::Unauthorized) => return StatusCode::UNAUTHORIZED.into_response(),
    };
    let Ok(id) = SandboxId::parse_str(&id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match api.orchestrator().get_sandbox(&id).await {
        Ok(Some(metadata)) if metadata.team_id == claims.team.id && !metadata.template_builder => {}
        _ => return StatusCode::NOT_FOUND.into_response(),
    }
    let stream = match api.orchestrator().connect_console(id).await {
        Ok(Some(stream)) => stream,
        Ok(None) | Err(OrchestratorError::SandboxNotFound(_)) => {
            return StatusCode::NOT_FOUND.into_response()
        }
        Err(OrchestratorError::InvalidSandboxState { .. }) => {
            return StatusCode::CONFLICT.into_response()
        }
        Err(error) => {
            debug!(sandbox_id = %id, %error, "VNC connection failed");
            return StatusCode::BAD_GATEWAY.into_response();
        }
    };
    upgrade
        .protocols(["binary"])
        .max_message_size(1024 * 1024)
        .max_frame_size(1024 * 1024)
        .on_upgrade(move |socket| async move {
            if let Err(error) = relay(socket, stream).await {
                debug!(sandbox_id = %id, %error, "VNC connection closed");
            }
        })
}

async fn relay(socket: WebSocket, vnc: TcpStream) -> anyhow::Result<()> {
    let (mut client_out, mut client_in) = socket.split();
    let (mut vnc_in, mut vnc_out) = vnc.into_split();
    let to_client = async {
        let mut buffer = vec![0; 32 * 1024];
        loop {
            let size = vnc_in.read(&mut buffer).await?;
            if size == 0 {
                return Ok(());
            }
            client_out
                .send(Message::Binary(buffer[..size].to_vec().into()))
                .await?;
        }
    };
    let to_vnc = async {
        while let Some(message) = client_in.next().await {
            match message? {
                Message::Binary(bytes) => vnc_out.write_all(&bytes).await?,
                Message::Ping(_) | Message::Pong(_) => {}
                _ => break,
            }
        }
        Ok(())
    };
    tokio::select! {
        result = to_client => result,
        result = to_vnc => result,
    }
}
