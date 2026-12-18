use super::insights::card;
use super::*;

pub(super) struct LogView {
    request: Request,
    log_search: Entity<InputState>,
    log_level: &'static str,
    log_paused: bool,
    pub pending: Option<Pending>,
    result: Result<Reply, String>,
}
impl LogView {
    pub fn new(request: Request, w: &mut Window, cx: &mut Context<Dashboard>) -> Self {
        let log_search = cx.new(|cx| InputState::new(w, cx).placeholder("Search logs and fields"));
        cx.observe(&log_search, |_, _, cx| cx.notify()).detach();
        Self {
            request,
            log_search,
            log_level: "All",
            log_paused: false,
            pending: None,
            result: Ok(Reply::default()),
        }
    }
    pub fn fetch(&mut self, host: &str, token: &str) {
        if self.log_paused || self.pending.is_some() {
            return;
        }
        match Pending::connect(host, token, &self.request) {
            Ok(p) => self.pending = Some(p),
            Err(e) => self.result = Err(e),
        }
    }
    pub fn poll(&mut self) -> bool {
        let Some(msg) = self.pending.as_mut().and_then(Pending::next) else {
            return false;
        };
        self.pending = None;
        self.result = Dashboard::read_reply(msg);
        true
    }
}
impl Dashboard {
    fn active_logs_mut(&mut self) -> Option<&mut LogView> {
        self.service_logs
            .as_mut()
            .or_else(|| self.inspect.as_mut()?.logs.as_mut())
    }
    pub(super) fn open_service_logs(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        if self.busy() {
            return;
        }
        self.act(Request::List(Page::Nodes), w, cx);
        self.overview = false;
        let mut logs = LogView::new(Request::ServiceLogs, w, cx);
        logs.fetch(&self.host, &self.token);
        self.service_logs = Some(logs);
        cx.notify();
    }
    pub(super) fn log_panel(g: &LogView, cx: &Context<Self>) -> Div {
        let mut controls = h_flex().gap_2().flex_shrink_0();
        let query = g.log_search.read(cx).value().trim().to_lowercase();
        controls = controls.child(div().flex_1().min_w_0().child(Input::new(&g.log_search)));
        for level in ["All", "Debug", "Info", "Warn", "Error"] {
            controls = controls.child(chip(level, level, g.log_level == level).on_click(
                cx.listener(move |s, _, w, cx| {
                    s.nav.focus(w, cx);
                    if let Some(g) = s.active_logs_mut() {
                        g.log_level = level;
                        cx.notify();
                    }
                }),
            ));
        }
        controls = controls.child(
            button("freeze-logs")
                .child(if g.log_paused {
                    "Resume updates"
                } else {
                    "Pause updates"
                })
                .on_click(cx.listener(|s, _, _, cx| {
                    let (host, token) = (s.host.clone(), s.token.clone());
                    if let Some(g) = s.active_logs_mut() {
                        g.log_paused = !g.log_paused;
                        if g.log_paused {
                            g.pending = None;
                        } else {
                            g.fetch(&host, &token)
                        }
                        cx.notify()
                    }
                })),
        );
        let mut panel = card().child(controls);
        let result = match &g.result {
            Ok(result) => result,
            Err(e) => return panel.child(label(e.clone(), GOLD, 13.)),
        };
        if !result.notice.is_empty() {
            panel = panel.child(label(result.notice.clone(), DIM, 12.));
        }
        let mut entries = v_flex().gap_1();
        let mut count = 0;
        for row in &result.rows {
            let level = text(&row["level"]);
            if g.log_level != "All" && !level.eq_ignore_ascii_case(g.log_level) {
                continue;
            }
            let fields = row["fields"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(k, v)| format!("{k}={}", text(v)))
                .collect::<Vec<_>>()
                .join("   ");
            let message = text(&row["message"]);
            if !query.is_empty()
                && !message.to_lowercase().contains(&query)
                && !fields.to_lowercase().contains(&query)
            {
                continue;
            }
            count += 1;
            let stamp =
                chrono::DateTime::parse_from_rfc3339(row["timestamp"].as_str().unwrap_or_default())
                    .map(|d| {
                        d.with_timezone(&chrono::Utc)
                            .format("%m-%d %H:%M:%S%.3f")
                            .to_string()
                    })
                    .unwrap_or_else(|_| text(&row["timestamp"]));
            let color = match level.as_str() {
                "error" => RED,
                "warn" => GOLD,
                "info" => BLUE,
                _ => DIM,
            };
            let selectable = |part: usize, value: String| {
                gpui::base::SelectableText::new(("log-text", count * 4 + part), value)
                    .selection_color(ui_rgb(0x255579).into())
            };
            let entry = v_flex()
                .flex_1()
                .min_w_0()
                .gap_1()
                .child(div().child(selectable(2, message)))
                .when(!fields.is_empty(), |d| {
                    d.child(div().text_color(ui_rgb(DIM)).child(selectable(3, fields)))
                });
            entries = entries.child(
                h_flex()
                    .items_start()
                    .gap_3()
                    .py_2()
                    .border_t_1()
                    .border_color(ui_rgb(LINE))
                    .child(
                        div()
                            .w(px(122.))
                            .text_color(ui_rgb(DIM))
                            .child(selectable(0, stamp))
                            .flex_shrink_0(),
                    )
                    .child(
                        div()
                            .text_color(ui_rgb(color))
                            .child(selectable(1, level.to_ascii_uppercase()))
                            .w(px(48.))
                            .flex_shrink_0(),
                    )
                    .child(entry),
            );
        }
        let caption = if result.rows.is_empty() {
            if g.pending.is_some() {
                "Loading logs…".to_string()
            } else {
                "No logs available".to_string()
            }
        } else if count == 0 {
            "No matching entries".to_string()
        } else {
            format!(
                "{count} of {} recent entries · newest first · UTC",
                result.rows.len()
            )
        };
        panel = panel.child(label(caption, DIM, 12.));
        panel.child(
            entries
                .cursor(CursorStyle::IBeam)
                .on_mouse_down(
                    MouseButton::Left,
                    cx.listener(|s, _, w, cx| s.nav.focus(w, cx)),
                )
                .text_size(px(14.))
                .line_height(px(21.)),
        )
    }
}
