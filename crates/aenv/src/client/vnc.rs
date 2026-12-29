use super::Client;
use anyhow::{anyhow, bail, Context, Result};
use std::time::Duration;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, handshake::client::Request, Error},
    MaybeTlsStream, WebSocketStream,
};

type VncSocket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

impl Client {
    fn vnc_request(&self, sandbox_id: &str) -> Result<Request> {
        let mut url = reqwest::Url::parse(&self.url(&format!("/sandboxes/{sandbox_id}/vnc")))?;
        let scheme = match url.scheme() {
            "http" => "ws",
            "https" => "wss",
            _ => bail!("API URL must use HTTP or HTTPS"),
        };
        url.set_scheme(scheme)
            .map_err(|_| anyhow!("invalid VNC URL"))?;
        let mut request = url.as_str().into_client_request()?;
        request
            .headers_mut()
            .insert("X-API-Key", self.api_key.parse()?);
        Ok(request)
    }

    /// Open the authenticated console stream of an already-running sandbox.
    pub(crate) async fn open_vnc(&self, sandbox_id: &str) -> Result<VncSocket> {
        match tokio::time::timeout(
            Duration::from_secs(15),
            connect_async(self.vnc_request(sandbox_id)?),
        )
        .await
        .context("VNC connection timed out")?
        {
            Ok((socket, _)) => Ok(socket),
            Err(Error::Http(response)) => {
                let body = response
                    .body()
                    .as_deref()
                    .map(String::from_utf8_lossy)
                    .unwrap_or_default();
                Err(super::format_status_error(
                    response.status().as_u16(),
                    &body,
                ))
            }
            Err(error) => Err(error.into()),
        }
    }
}
