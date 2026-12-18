use crate::api::Request;
use ewebsock::{WsEvent, WsMessage, WsReceiver, WsSender};

// Keep ordinary browser requests independent of WebSocket upgrades and
// the time the renderer takes to process a socket's open event.
pub struct Pending(web_sys::XmlHttpRequest);

#[wasm_bindgen::prelude::wasm_bindgen]
extern "C" {
    #[wasm_bindgen::prelude::wasm_bindgen(js_name=aenvSignOut)]
    pub fn sign_out();
}

impl Pending {
    pub fn connect(_: &str, token: &str, req: &Request) -> Result<Self, String> {
        let xhr = web_sys::XmlHttpRequest::new().map_err(|_| "Cannot create dashboard request")?;
        let body = serde_json::to_string(req).map_err(|e| e.to_string())?;
        xhr.open("POST", "./rpc")
            .and_then(|_| xhr.set_request_header("Content-Type", "application/json"))
            .and_then(|_| xhr.set_request_header("X-API-Key", token))
            .and_then(|_| xhr.send_with_opt_str(Some(&body)))
            .map_err(|_| "Cannot send dashboard request")?;
        Ok(Self(xhr))
    }

    pub fn next(&mut self) -> Option<Result<WsMessage, String>> {
        if self.0.ready_state() != web_sys::XmlHttpRequest::DONE {
            return None;
        }
        Some(match self.0.status().unwrap_or_default() {
            200 => self
                .0
                .response_text()
                .ok()
                .flatten()
                .map(WsMessage::Text)
                .ok_or_else(|| "Empty dashboard response".into()),
            401 => {
                sign_out();
                Err("API key rejected".into())
            }
            403 => Err("Dashboard origin rejected. Check the host and port.".into()),
            0 => Err("Cannot reach the dashboard server. Check the connection.".into()),
            status => Err(format!("Dashboard returned HTTP {status}")),
        })
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        if self.0.ready_state() != web_sys::XmlHttpRequest::DONE {
            let _ = self.0.abort();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct GridSize {
    pub rows: u16,
    pub cols: u16,
}

impl Default for GridSize {
    fn default() -> Self {
        Self { rows: 18, cols: 90 }
    }
}

impl GridSize {
    pub fn valid(self) -> bool {
        (2..=160).contains(&self.rows) && (10..=400).contains(&self.cols)
    }
}

pub struct Session {
    size: Option<GridSize>,
    tx: WsSender,
    rx: WsReceiver,
    hello: Option<String>,
}
impl Session {
    pub fn connect(host: &str, token: &str, req: &Request) -> Result<Self, String> {
        let scheme = if web_sys::window().unwrap().location().protocol().as_deref() == Ok("https:")
        {
            "wss"
        } else {
            "ws"
        };
        let (tx, rx) = ewebsock::connect(
            format!("{scheme}://{host}/dashboard/rpc"),
            Default::default(),
        )?;
        Ok(Self {
            size: None,
            tx,
            rx,
            hello: Some(serde_json::to_string(&(token, req)).unwrap()),
        })
    }
    pub fn next(&mut self) -> Option<Result<WsMessage, String>> {
        while let Some(event) = self.rx.try_recv() {
            match event {
                WsEvent::Opened => {
                    if let Some(hello) = self.hello.take() {
                        self.tx.send(WsMessage::Text(hello));
                        if let Some(size) = self.size.take() {
                            self.resize(size)
                        }
                    }
                }
                WsEvent::Closed => return Some(Err("Connection closed".into())),
                WsEvent::Error(e) => return Some(Err(e)),
                WsEvent::Message(m) => return Some(Ok(m)),
            }
        }
        None
    }
    pub fn resize(&mut self, size: GridSize) {
        if !size.valid() || self.size == Some(size) {
            return;
        }
        self.size = Some(size);
        if self.hello.is_none() {
            self.tx
                .send(WsMessage::Text(serde_json::to_string(&size).unwrap()));
        }
    }
    pub fn input(&mut self, bytes: Vec<u8>) {
        if self.hello.is_none() && !bytes.is_empty() {
            self.tx.send(WsMessage::Binary(bytes))
        }
    }
}

pub fn tab_bytes(reverse: bool) -> Vec<u8> {
    if reverse {
        b"\x1b[Z".to_vec()
    } else {
        vec![b'\t']
    }
}

pub fn key(key: &gpui::Keystroke) -> Vec<u8> {
    if key.modifiers.control && key.key.len() == 1 {
        let byte = key.key.as_bytes()[0].to_ascii_uppercase();
        if (64..=95).contains(&byte) {
            return vec![byte - 64];
        }
    }
    let s = match key.key.as_str() {
        "enter" => "\r",
        "backspace" => "\x7f",
        "tab" => return tab_bytes(key.modifiers.shift),
        "escape" => "\x1b",
        "space" => " ",
        "up" => "\x1b[A",
        "down" => "\x1b[B",
        "right" => "\x1b[C",
        "left" => "\x1b[D",
        "home" => "\x1b[H",
        "end" => "\x1b[F",
        "delete" => "\x1b[3~",
        _ => key.key_char.as_deref().unwrap_or_default(),
    };
    s.as_bytes().into()
}
