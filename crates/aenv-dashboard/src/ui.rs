use crate::api::{Page, Reply, Request};
use crate::session::{Session, key};
use ewebsock::WsMessage;
use gpui::component::{
    input::{Input, InputState},
    *,
};
use gpui::{prelude::*, *};
use serde_json::Value;
use std::time::Duration;

impl Page {
    pub fn key(self) -> &'static str {
        match self {
            Self::Sandboxes => "sandboxID",
            Self::Templates => "templateID",
            Self::Snapshots => "snapshotID",
            Self::Volumes => "volumeID",
            Self::Nodes => "id",
        }
    }
}

#[cfg(target_arch = "wasm32")]
pub fn open(host: String, token: String) {
    gpui::platform::web_init();
    let app = gpui::application();
    app.run(move |cx| {
        use std::borrow::Cow;
        cx.text_system()
            .add_fonts(vec![
                // GPUI's web platform resolves its default system face before the first render.
                Cow::Borrowed(include_bytes!(concat!(
                    env!("AENV_FONT_DIR"),
                    "/DejaVuSans.ttf"
                ))),
                Cow::Borrowed(include_bytes!("../fonts/Inter-Regular.ttf")),
                Cow::Borrowed(include_bytes!("../fonts/Inter-Medium.ttf")),
                Cow::Borrowed(include_bytes!("../fonts/Inter-SemiBold.ttf")),
                Cow::Borrowed(include_bytes!(concat!(
                    env!("AENV_FONT_DIR"),
                    "/DejaVuSansMono.ttf"
                ))),
                Cow::Borrowed(include_bytes!(concat!(
                    env!("AENV_FONT_DIR"),
                    "/DejaVuSansMono-Bold.ttf"
                ))),
            ])
            .expect("load dashboard fonts");
        gpui::init(cx);
        workspace::bind_keys(cx);
        init_theme(cx);
        gpui::open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(Bounds::centered(
                    None,
                    size(px(1180.), px(780.)),
                    cx,
                ))),
                ..Default::default()
            },
            cx,
            move |window, cx| cx.new(|cx| Dashboard::new(host, token, window, cx)),
        )
        .detach_and_log_err(cx);
    })
}

mod dialogs;
mod insights;
mod logs;
use logs::LogView;
mod inventory;
mod monitor;
mod names;
use insights::Inspect;
use monitor::{Monitor, now};
mod style;
mod views;
mod workspace;
use crate::session::Pending;
use inventory::{Inventory, expiry, id, name};
use std::collections::{HashSet, VecDeque};
use style::*;
use workspace::Workspace;

#[derive(Default)]
struct Batch {
    remaining: VecDeque<Request>,
    failed: Vec<(Request, String)>,
    total: usize,
    completed: usize,
}
impl Batch {
    fn record(&mut self, req: Request, error: Option<String>) {
        self.completed += 1;
        if let Some(message) = error {
            self.failed.push((req, message))
        }
    }
}

struct Dashboard {
    host: String,
    token: String,
    page: Page,
    overview: bool,
    service_logs: Option<LogView>,
    inspect: Option<Inspect>,
    monitor: Monitor,
    secondary: Option<(Page, Pending)>,
    secondary_error: Option<String>,
    refresh_error: Option<String>,
    data: Reply,
    status: String,
    pending: Option<(Pending, Request)>,
    search: Entity<InputState>,
    inventory: Inventory,
    names: names::Names,
    rename: Option<names::Rename>,
    form: Option<Form>,
    workspace: Workspace,
    focus: FocusHandle,
    nav: FocusHandle,
    loaded: bool,
    collapsed: bool,
    help: bool,
    detail: Option<String>,
    menu: Option<(String, Point<Pixels>)>,
    batch: Option<Batch>,
    retry: Vec<(Request, String)>,
    confirm: Vec<Request>,
    catalog: Option<Pending>,
    catalog_error: Option<String>,
    choices: Vec<Value>,
    quick_template: Option<(String, String)>,
    after_start: bool,
    attach: Option<String>,
    catalog_page: Page,
}
struct Form {
    request: Request,
    title: String,
    fields: Vec<(&'static str, Entity<InputState>)>,
}
impl Form {
    fn submit(&self, cx: &App) -> Result<Request, String> {
        let value = |i: usize| self.fields[i].1.read(cx).value().trim().to_string();
        Ok(match &self.request {
            Request::Start { .. } => Request::Start {
                template: value(0),
                timeout: value(1).parse().map_err(|_| "Invalid timeout")?,
                volume: value(2),
                path: value(3),
            },
            Request::Timeout(id, _) => Request::Timeout(
                id.clone(),
                value(0)
                    .parse::<u32>()
                    .ok()
                    .filter(|v| *v > 0)
                    .ok_or("Enter a positive timeout")?,
            ),
            Request::Volume(..) => Request::Volume(
                value(0),
                value(1).parse().map_err(|_| "Invalid volume size")?,
            ),
            Request::Build(..) => Request::Build(value(0), value(1)),
            Request::Capture(id, _) => Request::Capture(id.clone(), value(0)),
            other => other.clone(),
        })
    }
}

fn launchable(page: Page, row: &Value) -> bool {
    if id(page, row).trim().is_empty() {
        return false;
    }
    match page {
        Page::Templates => row["buildStatus"].as_str().is_none_or(|s| s == "ready"),
        Page::Snapshots => row["snapshotType"]
            .as_str()
            .is_none_or(|s| s == "distributed"),
        _ => false,
    }
}

fn quick_template(rows: &[Value], preferred: Option<&str>) -> Option<(String, String)> {
    rows.iter()
        .filter(|row| launchable(Page::Templates, row))
        .map(|row| (id(Page::Templates, row), name(Page::Templates, row)))
        .min_by_key(|(key, title)| {
            (
                Some(*key) != preferred,
                title != "base",
                title.to_lowercase(),
                *key,
            )
        })
        .map(|(key, title)| (key.to_owned(), title))
}

fn start(template: String) -> Request {
    Request::Start {
        template,
        timeout: 300,
        volume: String::new(),
        path: String::new(),
    }
}

impl Dashboard {
    fn new(host: String, token: String, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let search = cx.new(|cx| InputState::new(window, cx).placeholder("Search by name or ID"));
        cx.observe(&search, |s, _, cx| {
            s.rebuild(cx);
            cx.notify()
        })
        .detach();
        let nav = cx.focus_handle();
        nav.focus(window, cx);
        cx.spawn(async move |this, cx| {
            let mut previous = chrono::Utc::now().timestamp_millis();
            loop {
                let Ok(delay) = this.update(cx, |view, cx| {
                    let current = chrono::Utc::now().timestamp_millis();
                    if (current - previous >= 15000 || current < previous)
                        && view.pending.is_none()
                        && view.batch.is_none()
                    {
                        previous = current;
                        view.request(Request::List(view.page));
                    }
                    if view.poll(cx) {
                        cx.notify()
                    }
                    if !view.workspace.tabs.is_empty() {
                        25
                    } else if view.pending.is_some()
                        || view.catalog.is_some()
                        || view.secondary.is_some()
                        || view
                            .service_logs
                            .as_ref()
                            .is_some_and(|l| l.pending.is_some())
                        || view.inspect.as_ref().is_some_and(|g| {
                            g.pending.is_some()
                                || g.logs.as_ref().is_some_and(|l| l.pending.is_some())
                        })
                    {
                        50
                    } else {
                        300
                    }
                }) else {
                    break;
                };
                cx.background_executor()
                    .timer(Duration::from_millis(delay))
                    .await;
            }
        })
        .detach();

        let mut view = Self {
            host,
            token,
            page: Page::Sandboxes,
            overview: false,
            service_logs: None,
            inspect: None,
            monitor: Monitor::default(),
            secondary: None,
            secondary_error: None,
            refresh_error: None,
            data: Reply::default(),
            status: String::new(),
            pending: None,
            search,
            inventory: Inventory::default(),
            names: names::Names::default(),
            rename: None,
            form: None,
            workspace: Workspace::default(),
            focus: cx.focus_handle(),
            nav,
            loaded: false,
            collapsed: false,
            help: false,
            detail: None,
            menu: None,
            batch: None,
            retry: vec![],
            confirm: vec![],
            catalog: None,
            catalog_error: None,
            choices: vec![],
            quick_template: None,
            after_start: false,
            attach: None,
            catalog_page: Page::Templates,
        };
        view.request(Request::List(view.page));
        view.catalog(Page::Templates);
        view
    }
    fn rebuild(&mut self, cx: &App) {
        self.inventory
            .rebuild(self.page, &self.data.rows, &self.search.read(cx).value());
    }
    fn busy(&self) -> bool {
        self.batch.is_some()
            || self
                .pending
                .as_ref()
                .is_some_and(|(_, r)| !matches!(r, Request::List(_)))
    }
    fn request(&mut self, req: Request) {
        if self.busy() {
            return;
        }
        if let Request::List(page) = req {
            self.sample_background(page);
        } else {
            self.monitor.started_ms = chrono::Utc::now().timestamp_millis();
        }
        self.pending = None;
        match Pending::connect(&self.host, &self.token, &req) {
            Ok(session) => self.pending = Some((session, req)),
            Err(e) if matches!(req, Request::List(_)) => self.refresh_error = Some(e),
            Err(e) => self.status = e,
        }
    }
    fn read_reply(msg: Result<WsMessage, String>) -> Result<Reply, String> {
        match msg? {
            WsMessage::Text(json) => serde_json::from_str(&json).map_err(|e| e.to_string())?,
            _ => Err("Unexpected response".into()),
        }
    }
    fn begin_batch(&mut self, requests: Vec<Request>) {
        if requests.is_empty() || self.busy() {
            return;
        }
        self.retry.clear();
        self.pending = None;
        self.batch = Some(Batch {
            total: requests.len(),
            remaining: requests.into(),
            ..Default::default()
        });
        self.next_job();
    }
    fn next_job(&mut self) {
        let Some(mut batch) = self.batch.take() else {
            return;
        };
        while let Some(req) = batch.remaining.pop_front() {
            self.monitor.started_ms = chrono::Utc::now().timestamp_millis();
            match Pending::connect(&self.host, &self.token, &req) {
                Ok(session) => {
                    self.pending = Some((session, req));
                    self.batch = Some(batch);
                    return;
                }
                Err(e) => batch.record(req, Some(e)),
            }
        }
        self.inventory.checked.clear();
        self.retry = batch.failed;
        self.status = format!(
            "{} of {} completed",
            batch.completed - self.retry.len(),
            batch.total
        );
        self.request(Request::List(self.page));
    }
    fn poll(&mut self, cx: &mut Context<Self>) -> bool {
        let mut changed = self.workspace.poll();
        changed |= self.poll_monitor();
        if let Some(msg) = self.catalog.as_mut().and_then(Pending::next) {
            self.catalog = None;
            match Self::read_reply(msg) {
                Ok(data) => {
                    if self.catalog_page == Page::Templates {
                        self.update_quick_template(&data.rows);
                    }
                    self.choices = data.rows;
                }
                Err(error) => self.catalog_error = Some(error),
            }
            changed = true;
        }
        let Some(result) = self.pending.as_mut().and_then(|(s, _)| s.next()) else {
            return changed;
        };
        let (_, req) = self.pending.take().unwrap();
        let reply = Self::read_reply(result);
        if !matches!(req, Request::List(_)) {
            self.monitor.record(&req, &reply);
        }
        if let Some(batch) = &mut self.batch {
            batch.record(req, reply.err());
            self.next_job();
            return true;
        }
        match reply {
            Ok(mut data) if matches!(req, Request::List(_)) => {
                self.names.apply(self.page, &mut data);
                self.refresh_error = None;
                if self.page == Page::Templates {
                    self.update_quick_template(&data.rows);
                }
                self.observe(self.page, &data);
                self.data = data;
                self.loaded = true;
                if self
                    .rename
                    .as_ref()
                    .is_some_and(|edit| self.row(&edit.key).is_none())
                {
                    self.rename = None;
                }
                self.rebuild(cx);
                if let Some(guest) = &self.inspect
                    && self.row(&guest.key).is_none()
                    && self.data.unreachable == 0
                {
                    self.inspect = None;
                    self.status = "Sandbox is no longer listed".into();
                }
                if self
                    .detail
                    .as_ref()
                    .is_some_and(|key| self.row(key).is_none())
                {
                    self.detail = None
                }
            }
            Ok(data) => {
                if let Request::Start { template, .. } = &req {
                    let templates = if self.form.is_some() && self.catalog_page == Page::Templates {
                        &self.choices
                    } else if self.page == Page::Templates {
                        &self.data.rows
                    } else {
                        &[][..]
                    };
                    if let Some(row) = templates
                        .iter()
                        .find(|r| id(Page::Templates, r) == template)
                    {
                        self.quick_template = Some((template.clone(), name(Page::Templates, row)));
                    }
                    if self.after_start {
                        self.attach = data.created_id
                    }
                }
                self.form = None;
                self.catalog = None;
                self.status = if data.notice.is_empty() {
                    "Done".into()
                } else {
                    data.notice
                };
                self.request(Request::List(self.page));
            }
            Err(e) => {
                if matches!(req, Request::List(_)) {
                    self.refresh_error = Some(e);
                } else {
                    self.status = e;
                }
            }
        }
        true
    }
    fn row(&self, key: &str) -> Option<&Value> {
        self.data.rows.iter().find(|r| id(self.page, r) == key)
    }
    fn update_quick_template(&mut self, rows: &[Value]) {
        let preferred = self.quick_template.as_ref().map(|(key, _)| key.as_str());
        self.quick_template = quick_template(rows, preferred);
    }
    fn catalog(&mut self, page: Page) {
        self.catalog_page = page;
        self.choices.clear();
        self.catalog_error = None;
        self.catalog = match Pending::connect(&self.host, &self.token, &Request::List(page)) {
            Ok(session) => Some(session),
            Err(error) => {
                self.catalog_error = Some(error);
                None
            }
        };
    }
    fn act(&mut self, req: Request, window: &mut Window, cx: &mut Context<Self>) {
        self.menu = None;
        self.rename = None;
        self.detail = None;
        if self.busy() {
            return;
        }
        self.status.clear();
        self.nav.focus(window, cx);
        let (title, values) = match &req {
            Request::List(page) => {
                if self.page != *page {
                    self.data = Reply::default();
                    self.refresh_error = None;
                    self.inspect = None;
                    self.overview = false;
                    self.service_logs = None;
                    self.form = None;
                    self.page = *page;
                    self.inventory = Inventory::default();
                    self.detail = None;
                    self.loaded = false;
                    self.retry.clear();
                    self.search.update(cx, |s, cx| s.set_value("", window, cx));
                }
                self.request(req);
                return;
            }
            Request::Terminal(id) => {
                self.open_tab(id, window, cx);
                return;
            }
            Request::Timeout(id, _) => (
                format!("Set timeout for {id}"),
                vec![("Seconds from now", "1800")],
            ),
            Request::Delete(_, id) => (format!("Permanently delete {id}?"), vec![]),
            Request::Start {
                template, volume, ..
            } => (
                "New sandbox".into(),
                vec![
                    ("Template or snapshot", template.as_str()),
                    ("Timeout (seconds)", "300"),
                    ("Volume (optional)", volume.as_str()),
                    ("Mount path", ""),
                ],
            ),
            Request::Build(..) => (
                "Build template".into(),
                vec![("Template name", ""), ("OCI image", "")],
            ),
            Request::Volume(..) => (
                "New volume".into(),
                vec![("Name", ""), ("Size (MiB)", "65536")],
            ),
            Request::Capture(id, ..) => {
                (format!("Snapshot of {id}"), vec![("Name (optional)", "")])
            }
            _ => {
                self.request(req);
                return;
            }
        };
        let fields: Vec<_> = values
            .into_iter()
            .map(|(label, v)| {
                (
                    label,
                    cx.new(|cx| InputState::new(window, cx).default_value(v.to_string())),
                )
            })
            .collect();

        if matches!(req, Request::Start { .. }) {
            self.catalog(if self.page == Page::Snapshots {
                Page::Snapshots
            } else {
                Page::Templates
            });
            self.after_start = false;
            for (_, input) in fields.iter().take(2) {
                cx.observe(input, |_, _, cx| cx.notify()).detach();
            }
        }
        self.form = Some(Form {
            title,
            fields,
            request: req,
        });
    }
}
fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Array(a) if !a.is_empty() => a.iter().map(text).collect::<Vec<_>>().join(", "),
        Value::Number(n) => n.to_string(),
        _ => "—".into(),
    }
}
fn format_memory(n: f64) -> String {
    if n >= 1099511627776. {
        format!("{:.1} TiB", n / 1099511627776.)
    } else if n >= 1073741824. {
        format!("{:.1} GiB", n / 1073741824.)
    } else {
        format!("{:.0} MiB", n / 1048576.)
    }
}
fn bytes(v: &Value) -> String {
    v.as_f64().map(format_memory).unwrap_or("—".into())
}
fn percent(v: &Value) -> String {
    v.as_f64().map(|n| format!("{n:.1}%")).unwrap_or("—".into())
}
fn columns(page: Page, r: &Value) -> [String; 4] {
    let m = &r["metrics"];
    match page {
        Page::Sandboxes => [
            text(
                r.get("alias")
                    .filter(|v| v.is_string())
                    .unwrap_or(&r["templateID"]),
            ),
            text(&r["state"]),
            percent(&m["cpuUsedPct"]),
            bytes(&m["memUsed"]),
        ],
        Page::Templates => [
            text(&r["names"]),
            text(&r["buildStatus"]),
            text(&r["cpuCount"]),
            text(&r["memoryMB"]),
        ],
        Page::Snapshots => [
            text(&r["names"]),
            text(&r["snapshotType"]),
            String::new(),
            String::new(),
        ],
        Page::Volumes => [
            text(&r["name"]),
            text(&r["status"]),
            text(&r["mode"]),
            text(&r["sizeMB"]),
        ],
        Page::Nodes => [
            text(&r["version"]),
            text(&r["status"]),
            percent(&m["cpuPercent"]),
            bytes(&m["memoryUsedBytes"]),
        ],
    }
}

#[cfg(test)]
mod tests {
    use super::{Batch, Page, Request, launchable, quick_template};
    use serde_json::json;

    #[test]
    fn quick_launch_uses_runnable_sources_and_keeps_the_preferred_template() {
        let rows = [
            json!({"templateID":"broken", "names":["base"],"buildStatus":"error"}),
            json!({"templateID":"t1", "names":["alpine"], "buildStatus":"ready"}),
            json!({"templateID":"t2", "names":["base"], "buildStatus":"ready"}),
        ];
        assert_eq!(quick_template(&rows[..1], None), None);
        assert_eq!(quick_template(&rows, None).unwrap().0, "t2");
        assert_eq!(quick_template(&rows, Some("t1")).unwrap().0, "t1");
        assert_eq!(quick_template(&rows[..2], Some("t2")).unwrap().0, "t1");
        assert!(!launchable(
            Page::Snapshots,
            &json!({"snapshotID":"s", "snapshotType":"local"})
        ));
        assert!(launchable(
            Page::Snapshots,
            &json!({"snapshotID":"s", "snapshotType":"distributed"})
        ));
        assert!(!launchable(
            Page::Templates,
            &json!({"buildStatus":"ready"})
        ));
    }

    #[test]
    fn partial_batch_keeps_only_failed_targets_for_retry() {
        let mut batch = Batch::default();
        batch.record(Request::Pause("first".into()), None);
        batch.record(Request::Pause("second".into()), Some("busy".into()));
        batch.record(Request::Pause("third".into()), None);
        assert_eq!(batch.completed, 3);
        assert!(
            matches!(batch.failed.as_slice(), [(Request::Pause(id), error)]
            if id == "second" && error == "busy")
        );
    }
}
