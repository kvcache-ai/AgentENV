use super::monitor::{GAP, History, WINDOW, sample};
use super::views::{resource_button, summary};
use super::*;

#[derive(Default, Clone, Copy, PartialEq)]
pub(super) enum Tab {
    #[default]
    Overview,
    Processes,
    Network,
    Events,
    Logs,
}

pub(super) struct Inspect {
    pub key: String,
    tab: Tab,
    pub logs: Option<LogView>,
    pub pending: Option<Pending>,
    result: Result<Reply, String>,
}
impl Inspect {
    fn fetch(&mut self, host: &str, token: &str) {
        let req = match self.tab {
            Tab::Overview => Request::History(self.key.clone()),
            Tab::Processes => Request::Processes(self.key.clone()),
            Tab::Network => Request::Network(self.key.clone()),
            Tab::Logs => {
                if let Some(logs) = &mut self.logs {
                    logs.fetch(host, token);
                }
                return;
            }
            Tab::Events => return,
        };
        match Pending::connect(host, token, &req) {
            Ok(p) => self.pending = Some(p),
            Err(e) => self.result = Err(e),
        }
    }
}

impl Dashboard {
    pub(super) fn open_guest(&mut self, key: String) {
        self.detail = None;
        let mut g = Inspect {
            key,
            tab: Tab::Overview,
            logs: None,
            pending: None,
            result: Ok(Reply::default()),
        };
        g.fetch(&self.host, &self.token);
        self.inspect = Some(g);
    }
    fn switch_tab(&mut self, tab: Tab, w: &mut Window, cx: &mut Context<Self>) {
        self.nav.focus(w, cx);
        if let Some(g) = &mut self.inspect {
            g.logs = (tab == Tab::Logs).then(|| LogView::new(Request::Logs(g.key.clone()), w, cx));
            g.tab = tab;
            g.pending = None;
            g.result = Ok(Reply::default());
            g.fetch(&self.host, &self.token);
            cx.notify()
        }
    }
    pub(super) fn observe(&mut self, page: Page, data: &Reply) {
        match page {
            Page::Nodes => self.monitor.nodes(&data.rows, now()),
            Page::Sandboxes => self.monitor.sandboxes(data, now()),
            _ => {}
        }
    }
    pub(super) fn sample_background(&mut self, page: Page) {
        if let Some(logs) = &mut self.service_logs {
            logs.fetch(&self.host, &self.token);
        }
        if let Some(g) = &mut self.inspect
            && g.pending.is_none()
            && (!matches!(g.tab, Tab::Processes | Tab::Logs)
                || self
                    .data
                    .rows
                    .iter()
                    .any(|r| r["sandboxID"] == g.key && r["state"] == "running"))
        {
            g.fetch(&self.host, &self.token);
        }
        let target = if page != Page::Nodes {
            Page::Nodes
        } else if self.overview {
            Page::Sandboxes
        } else {
            self.secondary = None;
            self.secondary_error = None;
            return;
        };
        if self.secondary.as_ref().is_some_and(|(p, _)| *p == target) {
            return;
        }
        self.secondary = match Pending::connect(&self.host, &self.token, &Request::List(target)) {
            Ok(p) => Some((target, p)),
            Err(e) => {
                self.secondary_error = Some(e);
                None
            }
        };
    }
    pub(super) fn poll_monitor(&mut self) -> bool {
        let mut changed = self.service_logs.as_mut().is_some_and(LogView::poll);
        if let Some(logs) = self.inspect.as_mut().and_then(|g| g.logs.as_mut()) {
            changed |= logs.poll();
        }
        if let Some(msg) = self.secondary.as_mut().and_then(|(_, p)| p.next()) {
            let (page, _) = self.secondary.take().unwrap();
            match Self::read_reply(msg) {
                Ok(data) => {
                    self.secondary_error = None;
                    self.observe(page, &data);
                }
                Err(e) => self.secondary_error = Some(e),
            }
            changed = true;
        }
        if let Some(g) = &mut self.inspect
            && let Some(msg) = g.pending.as_mut().and_then(Pending::next)
        {
            g.pending = None;
            g.result = Self::read_reply(msg);
            if g.tab == Tab::Overview
                && let Ok(data) = &g.result
            {
                let history = self.monitor.guests.entry(g.key.clone()).or_default();
                let at = now();
                history.retain(|t, _| *t >= at - WINDOW);
                for m in &data.rows {
                    if m["timestampUnix"].is_i64() {
                        sample(history, m, at);
                    }
                }
            }
            changed = true;
        }
        changed
    }
}

pub(super) fn card() -> Div {
    v_flex()
        .flex_shrink_0()
        .min_w_0()
        .gap_3()
        .p_4()
        .rounded_lg()
        .border_1()
        .border_color(ui_rgb(LINE))
        .bg(ui_rgb(PANEL))
}
fn heading(title: &'static str) -> Div {
    label(title, TEXT, 14.).font_weight(FontWeight::SEMIBOLD)
}
fn pair(title: &'static str, value: String) -> Div {
    h_flex()
        .gap_3()
        .justify_between()
        .child(label(title, DIM, 12.).flex_shrink_0())
        .child(label(value, TEXT, 12.).truncate())
}
fn pct(v: Option<f64>) -> String {
    v.map(|v| format!("{v:.1}%")).unwrap_or("—".into())
}
fn usage(used: &Value, total: &Value) -> String {
    format!("{} / {}", bytes(used), bytes(total))
}
fn clock(t: i64) -> String {
    chrono::DateTime::from_timestamp(t, 0)
        .map(|v| v.format("%H:%M:%S").to_string())
        .unwrap_or_default()
}

// Fixed time axis. Start a new segment after a miss or a break in sampling.
fn graph(history: &History, index: usize, at: i64, color: u32) -> Div {
    use std::fmt::Write;
    let mut path = String::new();
    let mut last = None;
    let mut dots = String::new();
    let window = WINDOW;
    for (&t, v) in history.range(at - window..=at) {
        let Some(value) = v[index] else {
            last = None;
            continue;
        };
        let x = 4. + (t - at + window) as f64 * 292. / window as f64;
        let y = 62. - value.clamp(0., 100.) * 0.58;
        let join = last.is_some_and(|prev| t - prev <= GAP);
        let op = if join { 'L' } else { 'M' };
        write!(path, "{op}{x:.1} {y:.1} ").unwrap();
        if !join {
            write!(dots, r#"<circle cx="{x:.1}" cy="{y:.1}" r="2.5"/>"#).unwrap();
        }
        last = Some(t);
    }
    let plot = div().relative().w_full().h(px(66.)).flex_shrink_0().child(
        v_flex()
            .absolute()
            .inset_0()
            .py_1()
            .justify_between()
            .children((0..3).map(|_| div().h(px(1.)).bg(ui_rgb(LINE)))),
    );
    if path.is_empty() {
        return plot
            .flex()
            .items_center()
            .justify_center()
            .child(label("No samples", DIM, 12.));
    }
    let data = format!(
        r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 66" width="300" height="66" preserveAspectRatio="none"><path d="{path}" fill="none" stroke="black" stroke-width="2.3" stroke-linejoin="round" stroke-linecap="round"/>{dots}</svg>"#
    );
    plot.child(
        svg()
            .data(data.as_bytes())
            .size_full()
            .text_color(ui_rgb(color)),
    )
}
fn charts(history: &History, details: [String; 3], at: i64) -> Div {
    let mut row = h_flex().gap_3().flex_shrink_0();
    let latest = history.range(at - WINDOW..=at).next_back();
    for (i, (name, glyph, tint)) in [
        ("CPU", "cpu", BLUE),
        ("Memory", "memory", LILAC),
        ("Disk", "disk", MINT),
    ]
    .into_iter()
    .enumerate()
    {
        let value = latest.and_then(|(&t, v)| if at - t <= GAP { v[i] } else { None });
        row = row.child(
            card()
                .flex_1()
                .gap_2()
                .child(
                    h_flex()
                        .gap_2()
                        .child(icon(glyph, tint, 16.))
                        .child(label(name, DIM, 13.))
                        .child(div().flex_1())
                        .child(
                            label(
                                pct(value),
                                if value.is_some_and(|n| n >= 90.) {
                                    GOLD
                                } else {
                                    TEXT
                                },
                                20.,
                            )
                            .font_weight(FontWeight::SEMIBOLD),
                        ),
                )
                .child(label(details[i].clone(), DIM, 12.).truncate())
                .child(graph(history, i, at, tint))
                .child(
                    h_flex()
                        .justify_between()
                        .child(label("15m ago", DIM, 11.))
                        .child(label("Now", DIM, 11.)),
                ),
        );
    }
    row
}
impl Dashboard {
    pub(super) fn guest_title(&self, g: &Inspect, cx: &Context<Self>) -> Div {
        let mut head = h_flex().gap_2().flex_shrink_0().child(
            button("back")
                .child(icon("back", DIM, 16.))
                .child("Back")
                .on_click(cx.listener(|s, _, w, cx| {
                    s.inspect = None;
                    s.rename = None;
                    s.nav.focus(w, cx);
                    cx.notify();
                })),
        );
        let Some(r) = self.row(&g.key) else {
            return head.child(label(g.key.clone(), TEXT, 18.));
        };
        if let Some(editor) = self.rename.as_ref().filter(|e| e.key == g.key) {
            return head.child(self.rename_field(editor, cx));
        }
        let key = &g.key;
        let (time, color) = expiry(r);
        head = head
            .child(
                label(name(Page::Sandboxes, r), TEXT, 22.)
                    .font_weight(FontWeight::SEMIBOLD)
                    .min_w_0()
                    .truncate(),
            )
            .child(Self::pencil(key, cx))
            .child(badge(&text(&r["state"])))
            .child(
                label(
                    match time.as_str() {
                        "—" => "No deadline".into(),
                        "Due" => "Due".into(),
                        _ => format!("{time} left"),
                    },
                    color,
                    12.,
                )
                .flex_shrink_0(),
            )
            .child(div().flex_1())
            .child(
                tool("reload", "refresh").on_click(cx.listener(|s, _, _, cx| {
                    s.request(Request::List(s.page));
                    cx.notify()
                })),
            );
        if r["state"] == "paused" {
            head = head.child(resource_button(
                "Resume",
                "play",
                Request::Resume(key.clone()),
                true,
                cx,
            ));
        } else {
            head = head
                .child(resource_button(
                    "Snapshot",
                    "snap",
                    Request::Capture(key.clone(), String::new()),
                    false,
                    cx,
                ))
                .child(resource_button(
                    "Pause",
                    "pause",
                    Request::Pause(key.clone()),
                    false,
                    cx,
                ))
                .child(resource_button(
                    "Terminal",
                    "terminal",
                    Request::Terminal(key.clone()),
                    true,
                    cx,
                ));
        }
        let key = key.clone();
        head.child(tool("guest-menu", "more").on_click(cx.listener(
            move |s, e: &ClickEvent, _, cx| {
                s.menu = Some((key.clone(), e.position()));
                cx.notify()
            },
        )))
    }
    fn events(&self, key: &str, limit: usize) -> Div {
        let mut panel = card().flex_1().child(heading("Recent activity · UTC"));
        let mut count = 0;
        for (t, _, title) in self
            .monitor
            .events
            .iter()
            .filter(|(_, id, _)| id == key)
            .take(limit)
        {
            count += 1;
            panel = panel.child(
                h_flex()
                    .gap_3()
                    .child(label(clock(*t), DIM, 12.))
                    .child(dot(if title.contains("failed") { RED } else { MINT }))
                    .child(label(title.clone(), TEXT, 12.).truncate()),
            );
        }
        if count == 0 {
            panel = panel.child(label("No activity observed in this session", DIM, 12.));
        }
        panel
    }
    pub(super) fn guest_body(&self, g: &Inspect, cx: &Context<Self>) -> Stateful<Div> {
        let mut body = v_flex()
            .id(SharedString::from(format!("guest-{}", g.key)))
            .flex_1()
            .min_h_0()
            .overflow_y_scroll()
            .gap_4();
        let Some(r) = self.row(&g.key) else {
            return body.child(label("Waiting for sandbox data…", DIM, 13.));
        };
        let running = r["state"] == "running";
        let mut tabs = h_flex().gap_2().flex_shrink_0();
        for (tab, title) in [
            (Tab::Overview, "Overview"),
            (Tab::Processes, "Processes"),
            (Tab::Network, "Network"),
            (Tab::Events, "Events"),
            (Tab::Logs, "Logs"),
        ] {
            if matches!(tab, Tab::Processes | Tab::Logs) && !running {
                continue;
            }
            tabs = tabs.child(
                chip(title, title, g.tab == tab)
                    .on_click(cx.listener(move |s, _, w, cx| s.switch_tab(tab, w, cx))),
            );
        }
        let key = g.key.clone();
        if running {
            tabs = tabs
                .child(
                    button("guest-files")
                        .child(icon("folder", DIM, 16.))
                        .child("Files")
                        .on_click(cx.listener(move |s, _, w, cx| s.open_files(&key, w, cx))),
                )
                .child(div().flex_1())
                .child(resource_button(
                    "Set timeout",
                    "clock",
                    Request::Timeout(g.key.clone(), 1800),
                    false,
                    cx,
                ));
        }
        body = body.child(tabs);
        if let Err(err) = &g.result {
            body = body.child(
                label(
                    format!(
                        "{} · {err}",
                        if g.tab == Tab::Overview {
                            "History unavailable · using local samples"
                        } else {
                            "Could not load data"
                        }
                    ),
                    GOLD,
                    12.,
                )
                .truncate(),
            );
        }
        match g.tab {
            Tab::Overview => {
                let at = now();
                let empty = History::new();
                let history = self.monitor.guests.get(&g.key).unwrap_or(&empty);
                let m = &r["metrics"];
                let last = history
                    .iter()
                    .rev()
                    .find(|(_, v)| v.iter().any(Option::is_some))
                    .map(|(&t, _)| t);
                let status = match last {
                    _ if !running => "Paused · showing retained samples".into(),
                    Some(t) if at - t > GAP => format!("Stale · last sample {} UTC", clock(t)),
                    Some(t) => format!("Last sample {} UTC", clock(t)),
                    None if g.pending.is_some() => "Loading history…".into(),
                    None => "No samples available".into(),
                };
                let mut details = card()
                    .flex_1()
                    .child(heading("Configuration"))
                    .child(pair("Template", text(&r["templateID"])))
                    .child(pair("Memory", format!("{} MiB", text(&r["memoryMB"]))))
                    .child(pair("Disk", format!("{} MiB", text(&r["diskSizeMB"]))))
                    .child(pair("vCPUs", text(&r["cpuCount"])))
                    .child(pair(
                        "Reclaimable · root disk",
                        bytes(&m["reclaimableBytes"]),
                    ))
                    .when_some(
                        m["reclaimableTimestampUnix"]
                            .as_i64()
                            .and_then(|v| chrono::DateTime::from_timestamp(v, 0)),
                        |panel, at| {
                            panel.child(pair(
                                "Estimated",
                                at.format("%b %d, %Y   %H:%M:%S UTC").to_string(),
                            ))
                        },
                    );
                for (field, title) in [
                    ("startedAt", "Started"),
                    ("endAt", "Timeout"),
                    ("expiresAt", "Retention expires"),
                ] {
                    if let Some(raw) = r[field].as_str() {
                        let time = chrono::DateTime::parse_from_rfc3339(raw)
                            .map(|d| {
                                d.with_timezone(&chrono::Utc)
                                    .format("%b %d, %Y   %H:%M:%S UTC")
                                    .to_string()
                            })
                            .unwrap_or_else(|_| raw.into());
                        details = details.child(pair(title, time));
                    }
                }
                let key = g.key.clone();
                details = details.child(
                    button("guest-copy")
                        .child(icon("copy", DIM, 15.))
                        .child(g.key.clone())
                        .on_click(cx.listener(move |s, _, _, cx| s.copy(&key, cx))),
                );
                body = body
                    .child(
                        h_flex()
                            .justify_between()
                            .child(heading("Utilization · 15 minutes"))
                            .child(label(status, DIM, 12.)),
                    )
                    .child(charts(
                        history,
                        [
                            format!("{} vCPUs", text(&r["cpuCount"])),
                            usage(&m["memUsed"], &m["memTotal"]),
                            usage(&m["diskUsed"], &m["diskTotal"]),
                        ],
                        at,
                    ));
                if running
                    && let Some((&t, values)) = history.last_key_value()
                    && at - t <= GAP
                    && values[1].is_some_and(|v| v >= 90.)
                {
                    body = body.child(
                        button("pressure")
                            .child(label("High memory usage · Inspect processes", GOLD, 13.))
                            .on_click(
                                cx.listener(|s, _, w, cx| s.switch_tab(Tab::Processes, w, cx)),
                            ),
                    );
                }
                body.child(
                    h_flex()
                        .items_start()
                        .gap_3()
                        .flex_shrink_0()
                        .child(details)
                        .child(self.events(&g.key, 6)),
                )
            }
            Tab::Events => body.child(self.events(&g.key, 512)),
            Tab::Logs if !running => {
                body.child(label("Resume this sandbox to inspect logs", DIM, 13.))
            }
            Tab::Logs => body.when_some(g.logs.as_ref(), |body, logs| {
                body.child(Self::log_panel(logs, cx))
            }),
            Tab::Processes if !running => body.child(label("Resume to see processes", DIM, 13.)),
            Tab::Processes | Tab::Network => {
                if g.pending.is_some() {
                    return body.child(label("Loading…", DIM, 13.));
                }
                let Ok(reply) = &g.result else { return body };
                if g.tab == Tab::Processes {
                    let mut panel = card().child(heading("Processes managed by envd"));
                    if reply.rows.is_empty() {
                        panel = panel.child(label("No managed processes", DIM, 13.));
                    }
                    for p in &reply.rows {
                        panel = panel.child(
                            h_flex()
                                .gap_4()
                                .child(
                                    label(format!("PID {}", text(&p["pid"])), MINT, 12.)
                                        .w(px(100.)),
                                )
                                .child(label(text(&p["command"]), TEXT, 13.).truncate()),
                        );
                    }
                    body.child(panel)
                } else if let Some(net) = reply.rows.first() {
                    let access = match net["allowInternetAccess"].as_bool() {
                        Some(true) => "Enabled",
                        Some(false) => "Disabled",
                        None => "Unspecified",
                    };
                    body.child(
                        card()
                            .child(heading("Network policy"))
                            .child(pair("Domain", text(&net["domain"])))
                            .child(pair("Internet", access.into()))
                            .child(pair("Allowed destinations", text(&net["allowOut"])))
                            .child(pair("Denied destinations", text(&net["denyOut"]))),
                    )
                } else {
                    body.child(label("Network policy unavailable", DIM, 13.))
                }
            }
        }
    }
    pub(super) fn node_details(row: &Value) -> Div {
        let m = &row["metrics"];
        let mut panel = v_flex()
            .gap_3()
            .child(heading("Capacity"))
            .child(pair(
                "CPU allocated",
                format!(
                    "{} / {} cores",
                    text(&m["allocatedCPU"]),
                    text(&m["cpuCount"])
                ),
            ))
            .child(pair("CPU usage", percent(&m["cpuPercent"])))
            .child(pair(
                "RAM allocated",
                usage(&m["allocatedMemoryBytes"], &m["memoryTotalBytes"]),
            ))
            .child(pair(
                "RAM used",
                usage(&m["memoryUsedBytes"], &m["memoryTotalBytes"]),
            ))
            .child(pair(
                "Paused reservations",
                format!(
                    "{} cores · {}",
                    text(&m["pausedAllocatedCPU"]),
                    bytes(&m["pausedAllocatedMemoryBytes"])
                ),
            ));
        for disk in m["disks"].as_array().into_iter().flatten() {
            panel = panel
                .child(label(text(&disk["mountPoint"]), DIM, 12.))
                .child(pair(
                    "Disk used",
                    usage(&disk["usedBytes"], &disk["totalBytes"]),
                ));
        }
        panel
    }
    pub(super) fn cluster_body(&self, cx: &Context<Self>) -> Stateful<Div> {
        let mut body = v_flex()
            .id("cluster-body")
            .flex_1()
            .min_h_0()
            .overflow_y_scroll()
            .gap_3();
        if !self.loaded {
            return body.child(label(
                if self.pending.is_some() {
                    "Loading nodes…"
                } else {
                    "Node data unavailable"
                },
                DIM,
                13.,
            ));
        }
        let at = now();
        let mon = &self.monitor;
        let c = &mon.cluster;
        let rows = &self.data.rows;
        let total = |field: &str| {
            rows.iter()
                .map(|r| r[field].as_u64())
                .sum::<Option<u64>>()
                .map(|v| v.to_string())
                .unwrap_or("—".into())
        };
        let (ok, err) = mon.creation_totals(at);
        let fail = if ok + err > 0 {
            pct(Some(100. * err as f64 / (ok + err) as f64))
        } else {
            "—".into()
        };
        let mut cards = h_flex()
            .gap_3()
            .flex_shrink_0()
            .child(summary(
                "Ready nodes",
                "node",
                MINT,
                format!("{} / {}", c.ready, rows.len()),
                None,
            ))
            .child(summary(
                "Running",
                "play",
                BLUE,
                total("sandboxCount"),
                None,
            ))
            .child(summary(
                "Paused",
                "pause",
                GOLD,
                total("sandboxPausedCount"),
                None,
            ))
            .child(summary("Create failures · 15m", "pulse", RED, fail, None));
        if rows.is_empty() {
            cards = h_flex().child(label("No nodes reported", GOLD, 13.));
        }
        body = body.child(cards);
        let mut ops = vec![];
        let mut failed = 0;
        for (_, ms, error) in mon.actions.iter().filter(|(t, ..)| *t >= at - WINDOW) {
            ops.push(*ms);
            failed += usize::from(*error);
        }
        ops.sort_unstable();
        let latency = ops
            .get(ops.len() / 2)
            .map(|v| format!("{} ms", v.midpoint(ops[(ops.len() - 1) / 2])))
            .unwrap_or("—".into());
        body = body.child(
            h_flex()
                .justify_between()
                .flex_shrink_0()
                .child(label(
                    format!("Observed creates · {ok} succeeded · {err} failed"),
                    DIM,
                    12.,
                ))
                .child(label(
                    format!(
                        "Actions · 15m · {} total · {failed} failed · median {latency}",
                        ops.len()
                    ),
                    DIM,
                    12.,
                )),
        );
        let cap = |v: &monitor::Capacity, unit: &str| {
            if v.reporters == 0 {
                return "No reporting nodes".into();
            }
            let value = if unit == "cores" {
                format!("{:.1} / {:.0} cores", v.used, v.total)
            } else {
                format!("{} / {}", format_memory(v.used), format_memory(v.total))
            };
            format!(
                "{value} · {} {}",
                v.reporters,
                if unit == "disks" { "disks" } else { "nodes" }
            )
        };
        body = body.child(charts(
            &mon.history,
            [
                cap(&c.cpu, "cores"),
                cap(&c.ram, "bytes"),
                cap(&c.disk, "disks"),
            ],
            at,
        ));
        let mut alerts = card().gap_2().child(heading("Needs attention"));
        let mut any = false;
        let mut node_rows = card()
            .gap_2()
            .child(heading("Node capacity · allocated / total"));
        let inspect = |key: String| {
            cx.listener(move |s, _, w, cx| {
                s.nav.focus(w, cx);
                s.detail = Some(key.clone());
                cx.notify()
            })
        };
        for (i, (key, issue)) in c.alerts.iter().enumerate() {
            any = true;
            alerts = alerts.child(
                h_flex()
                    .gap_2()
                    .child(dot(GOLD))
                    .child(
                        label(format!("{key}  ·  {issue}"), TEXT, 12.)
                            .flex_1()
                            .truncate(),
                    )
                    .child(
                        button(("node-alert", i))
                            .child("Inspect")
                            .on_click(inspect(key.clone())),
                    ),
            );
        }
        if let Some(e) = &self.secondary_error {
            any = true;
            alerts = alerts
                .child(label(format!("Sandbox checks unavailable · {e}"), GOLD, 12.).truncate());
        } else if mon.sandboxes_at.is_some_and(|t| at - t <= GAP) {
            if mon.unreachable > 0 {
                any = true;
                alerts = alerts.child(
                    h_flex()
                        .gap_2()
                        .child(
                            label(
                                format!(
                                    "{} unreachable node(s) · partial inventory",
                                    mon.unreachable
                                ),
                                GOLD,
                                12.,
                            )
                            .flex_1(),
                        )
                        .child(resource_button(
                            "Retry",
                            "refresh",
                            Request::List(Page::Nodes),
                            false,
                            cx,
                        )),
                );
            }
            for (i, (key, end)) in mon
                .deadlines
                .iter()
                .filter(|(_, end)| (*end - at) <= 300)
                .enumerate()
            {
                any = true;
                let left = (*end - at).max(0);
                alerts =
                    alerts.child(
                        h_flex()
                            .gap_2()
                            .child(dot(GOLD))
                            .child(
                                label(
                                    format!("{key}  ·  timeout in {}m {}s", left / 60, left % 60),
                                    TEXT,
                                    12.,
                                )
                                .flex_1()
                                .truncate(),
                            )
                            .child(button(("extend", i)).child("Set timeout").on_click(
                                cx.listener({
                                    let key = key.clone();
                                    move |s, _, w, cx| {
                                        s.act(Request::Timeout(key.clone(), 1800), w, cx);
                                        cx.notify()
                                    }
                                }),
                            )),
                    );
            }
        } else {
            any = true;
            alerts = alerts.child(label("Waiting for sandbox checks…", DIM, 12.));
        }
        if !any {
            alerts = alerts.child(label(
                if rows.is_empty() || self.refresh_error.is_some() {
                    "Monitoring incomplete"
                } else {
                    "No active alerts"
                },
                DIM,
                12.,
            ));
        }
        for (i, r) in rows.iter().enumerate() {
            let m = &r["metrics"];
            let key = id(Page::Nodes, r);
            node_rows = node_rows.child(
                h_flex()
                    .id(("capacity", i))
                    .cursor_pointer()
                    .hover(|d| d.bg(ui_rgb(HOVER)))
                    .h(px(37.))
                    .gap_3()
                    .child(label(key.to_owned(), TEXT, 13.).flex_1().truncate())
                    .child(badge(&text(&r["status"])))
                    .child(
                        label(
                            format!(
                                "{} / {} cores",
                                text(&m["allocatedCPU"]),
                                text(&m["cpuCount"])
                            ),
                            BLUE,
                            12.,
                        )
                        .w(px(106.)),
                    )
                    .child(
                        label(
                            usage(&m["allocatedMemoryBytes"], &m["memoryTotalBytes"]),
                            LILAC,
                            12.,
                        )
                        .w(px(173.)),
                    )
                    .child(
                        label(format!("{} running", text(&r["sandboxCount"])), DIM, 12.).w(px(97.)),
                    )
                    .child(icon("right", DIM, 16.))
                    .on_click(inspect(key.into())),
            );
        }
        body.child(alerts)
            .when(!rows.is_empty(), |d| d.child(node_rows))
    }
}
