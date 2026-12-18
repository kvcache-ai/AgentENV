use super::*;

pub(super) fn resource_button(
    label: &'static str,
    glyph: &str,
    req: Request,
    accent: bool,
    cx: &Context<Dashboard>,
) -> Stateful<Div> {
    (if accent {
        primary(label)
    } else {
        button(label)
    })
    .child(icon(glyph, if accent { ON_FILL } else { DIM }, 16.))
    .child(label)
    .on_click(cx.listener(move |s, _, w, cx| {
        cx.stop_propagation();
        s.act(req.clone(), w, cx);
        cx.notify()
    }))
}

pub(super) fn summary(
    title: &str,
    glyph: &str,
    tint: u32,
    value: String,
    frac: Option<f64>,
) -> Div {
    v_flex()
        .flex_1()
        .min_w_0()
        .gap_2()
        .px_4()
        .py_3()
        .rounded_lg()
        .bg(ui_rgb(PANEL))
        .border_1()
        .border_color(ui_rgb(LINE))
        .child(h_flex().gap_2().child(icon(glyph, tint, 16.)).child(label(
            title.to_owned(),
            DIM,
            12.,
        )))
        .child(
            h_flex()
                .gap_3()
                .justify_between()
                .child(label(value, TEXT, 24.).font_weight(FontWeight::SEMIBOLD))
                .when_some(frac, |mut el, value| {
                    el = el.child(
                        div()
                            .min_w_0()
                            .flex_1()
                            .max_w(px(72.))
                            .h(px(5.))
                            .rounded_full()
                            .bg(ui_rgb(0x34353e))
                            .child(
                                div()
                                    .h_full()
                                    .rounded_full()
                                    .w(relative(value.clamp(0., 1.) as f32))
                                    .bg(ui_rgb(tint)),
                            ),
                    );
                    el
                }),
        )
}
fn metric(value: String, frac: Option<f64>, width: f32, color: u32, meter: bool) -> Div {
    h_flex()
        .gap_2()
        .w(px(width))
        .flex_shrink_0()
        .when_some(frac.filter(|_| meter), |el, f| {
            el.child(bar(f, if f > 0.9 { GOLD } else { color }, 34.))
        })
        .child(label(value, if frac.is_some() { TEXT } else { DIM }, 12.))
}

impl Dashboard {
    fn launch_button(
        &self,
        key: String,
        source: Option<&str>,
        cx: &Context<Self>,
    ) -> Stateful<Div> {
        let starting =
            matches!(&self.pending, Some((_, Request::Start { template, .. })) if template == &key);
        let (button, color) = if source.is_some() {
            (primary("launch"), ON_FILL)
        } else {
            (button("launch"), DIM)
        };
        button
            .child(icon("play", color, 16.))
            .child(if starting { "Starting…" } else { "Launch" })
            .when_some(source, |b, name| {
                b.child(div().max_w(px(135.)).truncate().child(name.to_owned()))
            })
            .when(self.busy(), |b| b.opacity(0.6).cursor_default())
            .on_click(cx.listener(move |s, e: &ClickEvent, w, cx| {
                cx.stop_propagation();
                if s.busy() || e.click_count() > 1 {
                    return;
                }
                s.nav.focus(w, cx);
                s.after_start = false;
                s.status.clear();
                s.request(start(key.clone()));
                cx.notify()
            }))
    }

    fn sidebar(&self, small: bool, cx: &Context<Self>) -> Div {
        let mut side = v_flex()
            .flex_shrink_0()
            .w(px(if small { 64. } else { 204. }))
            .h_full()
            .bg(ui_rgb(0x16171b))
            .border_r_1()
            .border_color(ui_rgb(LINE))
            .px_3()
            .gap_1()
            .child(
                h_flex()
                    .h(px(72.))
                    .gap_2()
                    .px(px(5.))
                    .child(icon("brand", ACCENT, 26.))
                    .when(!small, |d| {
                        d.child(label("AENV", TEXT, 18.).font_weight(FontWeight::SEMIBOLD))
                    }),
            );
        for page in [
            Page::Sandboxes,
            Page::Templates,
            Page::Snapshots,
            Page::Volumes,
            Page::Nodes,
        ] {
            if matches!(page, Page::Sandboxes | Page::Nodes) && !small {
                side = side.child(
                    label(
                        if page == Page::Nodes {
                            "Cluster"
                        } else {
                            "Workspace"
                        },
                        DIM,
                        10.,
                    )
                    .font_weight(FontWeight::MEDIUM)
                    .ml_3()
                    .mt_5()
                    .mb_2(),
                );
            }
            let glyph = match page {
                Page::Sandboxes => "box",
                Page::Templates => "templates",
                Page::Snapshots => "snap",
                Page::Volumes => "disk",
                Page::Nodes => "node",
            };
            if page == Page::Nodes {
                let selected = self.overview;
                let color = if selected { ACCENT } else { 0xc5c6cf };
                side = side.child(
                    h_flex()
                        .id("overview")
                        .h(px(39.))
                        .px(px(10.))
                        .rounded_md()
                        .gap_3()
                        .cursor_pointer()
                        .when(selected, |d| d.bg(ui_rgb(ACTIVE)))
                        .hover(|d| d.bg(ui_rgb(HOVER)))
                        .child(icon("pulse", color, 18.))
                        .when(!small, |d| d.child(label("Overview", color, 13.)))
                        .on_click(cx.listener(|s, _, w, cx| {
                            if s.busy() {
                                return;
                            }
                            s.service_logs = None;
                            s.act(Request::List(Page::Nodes), w, cx);
                            s.overview = true;
                            s.sample_background(Page::Nodes);
                            cx.notify()
                        })),
                );
            }
            let active = page == self.page && !self.overview && self.service_logs.is_none();
            let color = if active { ACCENT } else { 0xc5c6cf };
            side = side.child(
                h_flex()
                    .id(glyph)
                    .h(px(39.))
                    .px(px(10.))
                    .rounded_md()
                    .gap_3()
                    .cursor_pointer()
                    .when(active, |d| d.bg(ui_rgb(ACTIVE)))
                    .when(!active, |d| d.hover(|e| e.bg(ui_rgb(HOVER))))
                    .child(icon(glyph, color, 18.))
                    .when(!small, |d| d.child(label(format!("{page:?}"), color, 13.)))
                    .on_click(cx.listener(move |s, _, w, cx| {
                        if s.busy() {
                            return;
                        }
                        s.service_logs = None;
                        s.inspect = None;
                        s.overview = false;
                        s.act(Request::List(page), w, cx);
                        cx.notify()
                    })),
            );
        }
        let selected = self.service_logs.is_some();
        let color = if selected { ACCENT } else { 0xc5c6cf };
        side = side.child(
            h_flex()
                .id("service-logs")
                .h(px(39.))
                .px(px(10.))
                .rounded_md()
                .gap_3()
                .cursor_pointer()
                .when(selected, |d| d.bg(ui_rgb(ACTIVE)))
                .hover(|d| d.bg(ui_rgb(HOVER)))
                .child(icon("logs", color, 18.))
                .when(!small, |d| d.child(label("AENV logs", color, 13.)))
                .on_click(cx.listener(|s, _, w, cx| s.open_service_logs(w, cx))),
        );
        side.child(div().flex_1())
            .child(
                h_flex()
                    .id("toggle-theme")
                    .cursor_pointer()
                    .hover(|d| d.bg(ui_rgb(HOVER)))
                    .rounded_md()
                    .px(px(10.))
                    .h(px(36.))
                    .gap_2()
                    .child(icon(if light_mode() { "moon" } else { "sun" }, DIM, 18.))
                    .when(!small, |d| {
                        d.child(label(
                            if light_mode() {
                                "Dark theme"
                            } else {
                                "White theme"
                            },
                            DIM,
                            12.,
                        ))
                    })
                    .on_click(cx.listener(|_, _, _, cx| {
                        toggle_theme(cx);
                        cx.notify()
                    })),
            )
            .child(
                h_flex()
                    .id("shortcuts")
                    .cursor_pointer()
                    .hover(|d| d.bg(ui_rgb(HOVER)))
                    .rounded_md()
                    .px(px(10.))
                    .h(px(36.))
                    .mb_4()
                    .gap_2()
                    .child(icon("keyboard", DIM, 18.))
                    .when(!small, |d| d.child(label("Keyboard shortcuts", DIM, 12.)))
                    .on_click(cx.listener(|s, _, w, cx| {
                        s.help = true;
                        s.nav.focus(w, cx);
                        cx.notify()
                    })),
            )
    }
    fn summary(&self) -> Div {
        let mut count = 0;
        let mut paused = 0;
        let mut cpu = 0.;
        let mut samples = 0;
        let mut used = 0.;
        let mut capacity = 0.;

        for row in &self.data.rows {
            if row["state"] == "paused" {
                paused += 1;
            }
            if row["state"] != "running" {
                continue;
            }
            count += 1;
            let m = &row["metrics"];

            if let Some(v) = m["cpuUsedPct"].as_f64() {
                cpu += v;
                samples += 1
            }
            if let (Some(a), Some(b)) = (m["memUsed"].as_f64(), m["memTotal"].as_f64())
                && b > 0.
            {
                used += a;
                capacity += b;
            }
        }
        let n = self.data.rows.len();
        let fraction = |v: usize| (n > 0).then(|| v as f64 / n as f64);
        let avg = (samples > 0).then(|| cpu / samples as f64);
        let mem = (capacity > 0.).then(|| used / capacity);
        h_flex()
            .gap_3()
            .flex_shrink_0()
            .child(summary(
                "Running",
                "play",
                MINT,
                count.to_string(),
                fraction(count),
            ))
            .child(summary(
                "Paused",
                "pause",
                GOLD,
                paused.to_string(),
                fraction(paused),
            ))
            .child(summary(
                "Avg. CPU",
                "cpu",
                BLUE,
                avg.map_or("—".into(), |v| format!("{v:.0}%")),
                avg.map(|v| v / 100.),
            ))
            .child(summary(
                "Memory used",
                "memory",
                LILAC,
                mem.map_or("—".into(), |_| format_memory(used)),
                mem,
            ))
    }
    fn toolbar(&self, cx: &Context<Self>) -> Div {
        let mut line = h_flex()
            .gap_2()
            .flex_shrink_0()
            .child(div().w(px(250.)).child(Input::new(&self.search)));
        if self.page == Page::Sandboxes {
            let mut tabs = h_flex()
                .gap_1()
                .p(px(3.))
                .rounded_md()
                .bg(ui_rgb(PANEL))
                .border_1()
                .border_color(ui_rgb(LINE));
            for (value, title) in [("", "All"), ("Running", "Running"), ("Paused", "Paused")] {
                let active = self.inventory.filter == value;
                tabs = tabs.child(
                    h_flex()
                        .id(title)
                        .cursor_pointer()
                        .h(px(26.))
                        .px_3()
                        .rounded(px(5.))
                        .when(active, |d| d.bg(ui_rgb(0x34353d)))
                        .hover(|d| d.bg(ui_rgb(0x292b33)))
                        .child(label(title, if active { TEXT } else { DIM }, 12.))
                        .on_click(cx.listener(move |s, _, w, cx| {
                            s.inventory.filter = value;
                            s.detail = None;
                            s.rebuild(cx);
                            s.nav.focus(w, cx);
                            cx.notify()
                        })),
                );
            }
            line = line.child(tabs);
        }
        line.child(div().flex_1()).child(label(
            format!("{} shown", self.inventory.visible.len()),
            DIM,
            12.,
        ))
    }
    fn bulk(&self, cx: &Context<Self>) -> Div {
        let mut line = h_flex()
            .gap_2()
            .flex_shrink_0()
            .child(label(
                format!("{} selected", self.inventory.checked.len()),
                MINT,
                13.,
            ))
            .child(tool("clear", "close").on_click(cx.listener(|s, _, _, cx| {
                s.inventory.checked.clear();
                cx.notify()
            })))
            .child(div().flex_1());
        for title in ["Pause", "Resume", "Snapshot", "Delete"] {
            let requests = self
                .inventory
                .visible
                .iter()
                .filter_map(|&i| {
                    let row = &self.data.rows[i];
                    let key = id(self.page, row);
                    if !self.inventory.checked.contains(key) {
                        return None;
                    }
                    let key = key.to_owned();
                    match title {
                        "Pause" if row["state"] == "running" => Some(Request::Pause(key)),
                        "Resume" if row["state"] == "paused" => Some(Request::Resume(key)),
                        "Snapshot" if row["state"] == "running" => {
                            Some(Request::Capture(key, String::new()))
                        }
                        "Delete" => Some(Request::Delete(self.page, key)),
                        _ => None,
                    }
                })
                .collect::<Vec<_>>();
            if !requests.is_empty() {
                line = line.child(
                    button(title)
                        .child(label(
                            format!("{title} ({})", requests.len()),
                            if title == "Delete" { RED } else { TEXT },
                            12.,
                        ))
                        .on_click(cx.listener(move |s, _, w, cx| {
                            if !s.busy() {
                                s.detail = None;
                                s.confirm = requests.clone();
                                s.nav.focus(w, cx);
                                cx.notify()
                            }
                        })),
                );
            }
        }
        line
    }
    fn header(&self, layout: TableLayout, cx: &Context<Self>) -> Div {
        use Page::*;
        let TableLayout {
            wide,
            disk,
            reclaim,
        } = layout;
        let labels = match self.page {
            Sandboxes => ["Sandbox", "Status", "CPU", "Memory", "Expires"],
            Templates => ["Template", "Build", "vCPUs", "MiB", ""],
            Snapshots => ["Snapshot", "Storage", "", "", ""],
            Volumes => ["Volume", "Status", "Mode", "MiB", ""],
            Nodes => ["Node", "Health", "CPU", "Memory", ""],
        };
        let mut header = h_flex()
            .px_3()
            .h(px(39.))
            .flex_shrink_0()
            .bg(ui_rgb(0x1f2026))
            .border_b_1()
            .border_color(ui_rgb(LINE));
        if self.page == Sandboxes {
            let all = !self.inventory.visible.is_empty()
                && self.inventory.checked.len() == self.inventory.visible.len();
            header = header.child(check("all", all).on_click(cx.listener(move |s, _, w, cx| {
                s.nav.focus(w, cx);
                s.inventory.checked.clear();
                s.inventory.anchor = None;
                if !all {
                    for &i in &s.inventory.visible {
                        s.inventory
                            .checked
                            .insert(id(s.page, &s.data.rows[i]).to_owned());
                    }
                }
                cx.notify()
            })));
        }
        for (col, title) in labels
            .into_iter()
            .enumerate()
            .chain(disk.then_some((5, "Disk used")))
            .chain(reclaim.then_some((6, "Reclaimable")))
        {
            if title.is_empty() {
                continue;
            }
            let direction = self.inventory.sort.filter(|t| t.0 == col);
            let glyph = match direction {
                Some((_, true)) => "down",
                Some(_) => "up",
                None => "sort",
            };
            let color = if direction.is_some() { ACCENT } else { DIM };
            header = header.child(
                h_flex()
                    .id(("sort", col))
                    .gap_1()
                    .cursor_pointer()
                    .h_full()
                    .when(col == 0, |d| d.flex_1().min_w_0())
                    .when(col != 0, |d| d.w(px(width(col, wide))).flex_shrink_0())
                    .child(label(title, color, 12.).font_weight(FontWeight::MEDIUM))
                    .child(icon(glyph, color, 13.))
                    .on_click(cx.listener(move |s, _, w, cx| {
                        s.inventory.sort = Some((
                            col,
                            direction.map_or(matches!(col, 2 | 3 | 5 | 6), |(_, v)| !v),
                        ));
                        s.rebuild(cx);
                        s.nav.focus(w, cx);
                        cx.notify()
                    })),
            );
        }
        header.child(
            div()
                .w(px(if self.page == Sandboxes { 140. } else { 222. }))
                .flex_shrink_0(),
        )
    }
    fn entry(&self, r: &Value, layout: TableLayout, cx: &Context<Self>) -> Stateful<Div> {
        use Page::*;
        let key = id(self.page, r).to_owned();
        let TableLayout {
            wide,
            disk,
            reclaim,
        } = layout;
        let sandbox = self.page == Sandboxes;
        let selected = self.inventory.checked.contains(&key);
        let cursor = self.inventory.cursor.as_ref() == Some(&key);
        let [_, state, cpu, mem] = columns(self.page, r);
        let mut line = h_flex()
            .id(SharedString::from(key.clone()))
            .w_full()
            .h(px(60.))
            .px_3()
            .border_b_1()
            .border_color(ui_rgb(LINE))
            .bg(ui_rgb(if selected {
                0x27283b
            } else if cursor {
                0x232432
            } else {
                PANEL
            }))
            .hover(|d| d.bg(ui_rgb(HOVER)));
        if let Some(editor) = self.rename.as_ref().filter(|e| e.key == key) {
            return line.child(self.rename_field(editor, cx));
        }
        if sandbox {
            let k = key.clone();
            line = line.child(check("select", selected).on_click(cx.listener(
                move |s, e: &ClickEvent, w, cx| {
                    cx.stop_propagation();
                    s.nav.focus(w, cx);
                    s.inventory.toggle(&k, e.modifiers().shift, &s.data.rows);
                    cx.notify()
                },
            )));
        }
        // Keep the color stable across sorting and refreshes, shared by each template.
        let seed = r["templateID"].as_str().unwrap_or(&key);
        let tint = [BLUE, LILAC, MINT, GOLD][seed.bytes().map(usize::from).sum::<usize>() % 4];
        let copy = key.clone();
        let glyph = match self.page {
            Sandboxes => "box",
            Templates => "templates",
            Snapshots => "snap",
            Volumes => "disk",
            Nodes => "node",
        };
        line = line
            .child(
                h_flex()
                    .flex_1()
                    .min_w_0()
                    .gap_3()
                    .child(
                        h_flex()
                            .size(px(32.))
                            .flex_shrink_0()
                            .justify_center()
                            .rounded_md()
                            .bg(Rgba {
                                a: 0.10,
                                ..ui_rgb(tint)
                            })
                            .child(icon(glyph, tint, 17.)),
                    )
                    .child(
                        v_flex()
                            .min_w_0()
                            .flex_1()
                            .pr_2()
                            .child(
                                h_flex()
                                    .gap_1()
                                    .child(
                                        label(name(self.page, r), TEXT, 14.)
                                            .font_weight(FontWeight::MEDIUM)
                                            .min_w_0()
                                            .truncate(),
                                    )
                                    .when(sandbox, |d| d.child(Self::pencil(&key, cx))),
                            )
                            .child(
                                div()
                                    .id("copy-key")
                                    .truncate()
                                    .text_size(px(13.))
                                    .text_color(ui_rgb(DIM))
                                    .cursor_pointer()
                                    .hover(|d| d.text_color(ui_rgb(ACCENT)))
                                    .child(key.clone())
                                    .on_click(cx.listener(move |s, _, _, cx| {
                                        cx.stop_propagation();
                                        s.copy(&copy, cx)
                                    })),
                            ),
                    ),
            )
            .child(
                h_flex()
                    .w(px(width(1, wide)))
                    .flex_shrink_0()
                    .child(badge(&state)),
            );
        if self.page != Snapshots {
            let m = &r["metrics"];
            let pct = m[if sandbox { "cpuUsedPct" } else { "cpuPercent" }]
                .as_f64()
                .map(|v| v / 100.);
            let ratio = m[if sandbox {
                "memUsed"
            } else {
                "memoryUsedBytes"
            }]
            .as_f64()
            .zip(
                m[if sandbox {
                    "memTotal"
                } else {
                    "memoryTotalBytes"
                }]
                .as_f64(),
            )
            .and_then(|(a, b)| (b > 0.).then_some(a / b));
            line = line
                .child(metric(cpu, pct, width(2, wide), BLUE, wide))
                .child(metric(mem, ratio, width(3, wide), LILAC, wide));
        }
        let mut actions = h_flex()
            .w(px(if sandbox { 140. } else { 222. }))
            .flex_shrink_0()
            .gap_2()
            .justify_end();
        match self.page {
            Sandboxes => {
                let (due, color) = expiry(r);
                line = line.child(label(due, color, 12.).w(px(width(4, wide))).flex_shrink_0());
                let m = &r["metrics"];
                if disk {
                    let ratio = m["diskUsed"]
                        .as_f64()
                        .zip(m["diskTotal"].as_f64())
                        .and_then(|(a, b)| (b > 0.).then_some(a / b));
                    line = line.child(metric(
                        bytes(&m["diskUsed"]),
                        ratio,
                        width(5, wide),
                        MINT,
                        wide,
                    ));
                }
                if reclaim {
                    let measured = m["reclaimableTimestampUnix"].as_i64().map(|at| {
                        let age = (now() - at).max(0);
                        if age < 60 {
                            "Just now".into()
                        } else if age < 3600 {
                            format!("{}m ago", age / 60)
                        } else if age < 86400 {
                            format!("{}h ago", age / 3600)
                        } else {
                            format!("{}d ago", age / 86400)
                        }
                    });
                    line = line.child(
                        v_flex()
                            .w(px(width(6, wide)))
                            .flex_shrink_0()
                            .child(label(
                                bytes(&m["reclaimableBytes"]),
                                if m["reclaimableBytes"].as_u64().unwrap_or(0) > 0 {
                                    GOLD
                                } else {
                                    DIM
                                },
                                12.,
                            ))
                            .when_some(measured, |d, time| d.child(label(time, DIM, 11.))),
                    );
                }
                actions = actions.child(if state == "paused" {
                    resource_button("Resume", "play", Request::Resume(key.clone()), false, cx)
                } else {
                    resource_button(
                        "Shell",
                        "terminal",
                        Request::Terminal(key.clone()),
                        false,
                        cx,
                    )
                });
            }
            Snapshots if state == "local" => {
                actions = actions.child(resource_button(
                    "Promote",
                    "up",
                    Request::Promote(key.clone()),
                    false,
                    cx,
                ))
            }
            Templates | Snapshots => {
                if launchable(self.page, r) {
                    actions = actions.child(self.launch_button(key.clone(), None, cx))
                }
            }
            Volumes => {
                actions = actions.child(resource_button(
                    "Mount",
                    "disk",
                    Request::Start {
                        template: String::new(),
                        timeout: 300,
                        volume: text(&r["name"]),
                        path: String::new(),
                    },
                    false,
                    cx,
                ))
            }
            Nodes => {
                actions = actions.child(label(
                    format!(
                        "{} running · {} paused",
                        text(&r["sandboxCount"]),
                        text(&r["sandboxPausedCount"])
                    ),
                    DIM,
                    12.,
                ))
            }
        }
        let k = key.clone();
        actions = actions.child(tool("more", "more").on_click(cx.listener(
            move |s, e: &ClickEvent, w, cx| {
                cx.stop_propagation();
                s.nav.focus(w, cx);
                s.menu = Some((k.clone(), e.position()));
                cx.notify()
            },
        )));
        let k = key.clone();
        line.child(actions)
            .cursor_pointer()
            .on_mouse_down(
                MouseButton::Right,
                cx.listener(move |s, e: &MouseDownEvent, w, cx| {
                    s.nav.focus(w, cx);
                    s.menu = Some((k.clone(), e.position));
                    cx.notify()
                }),
            )
            .on_click(cx.listener(move |s, _, w, cx| {
                s.open_resource(key.clone(), w, cx);
            }))
    }
}

#[derive(Clone, Copy)]
struct TableLayout {
    wide: bool,
    disk: bool,
    reclaim: bool,
}

fn width(col: usize, wide: bool) -> f32 {
    if wide {
        [0., 112., 114., 136., 90., 136., 132.][col]
    } else {
        [0., 100., 72., 96., 84., 100., 124.][col]
    }
}

impl Render for Dashboard {
    fn render(&mut self, w: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if let Some(key) = self.attach.take() {
            self.act(Request::Terminal(key), w, cx)
        }
        self.workspace.update_paste_target(self.focus.is_focused(w));
        let page = self.page;
        let small = self.collapsed || w.viewport_size().width < px(1060.);
        let available = f32::from(w.viewport_size().width) - if small { 64. } else { 204. };
        let disk = page == Page::Sandboxes && available >= 830.;
        let reclaim = disk
            && available >= 960.
            && self
                .data
                .rows
                .iter()
                .any(|row| row["metrics"]["reclaimableBytes"].is_number());
        let layout = TableLayout {
            wide: available
                >= if reclaim {
                    1100.
                } else if disk {
                    960.
                } else {
                    900.
                },
            disk,
            reclaim,
        };
        let mut root = h_flex()
            .relative()
            .size_full()
            .track_focus(&self.nav)
            .font_family(UI_FONT)
            .bg(ui_rgb(BG))
            .text_color(ui_rgb(TEXT))
            .text_size(px(14.))
            .capture_key_down(cx.listener(Self::rename_key))
            .on_key_down(cx.listener(Self::shortcut));
        if self.workspace.maximized() {
            return root.child(self.terminal_panel(small, w, cx));
        }
        root = root.child(self.sidebar(small, cx));
        let offline = self.refresh_error.is_some();
        let title_text = if self.service_logs.is_some() {
            "AENV logs".into()
        } else if self.overview {
            "Overview".into()
        } else {
            format!("{page:?}")
        };
        let bar = h_flex()
            .flex_shrink_0()
            .h(px(53.))
            .gap_3()
            .px_5()
            .border_b_1()
            .border_color(ui_rgb(LINE))
            .child(
                tool("collapse", "side").on_click(cx.listener(|s, _, _, cx| {
                    s.collapsed = !s.collapsed;
                    cx.notify()
                })),
            )
            .child(label(
                if page == Page::Nodes {
                    "Cluster"
                } else {
                    "Workspace"
                },
                DIM,
                13.,
            ))
            .child(icon("right", DIM, 14.))
            .child(title_text.clone())
            .when_some(self.inspect.as_ref(), |d, i| {
                d.child(icon("right", DIM, 14.))
                    .child(label(i.key.clone(), ACCENT, 12.).truncate())
            })
            .child(div().flex_1())
            .child(dot(if offline {
                RED
            } else if !self.loaded {
                GOLD
            } else {
                MINT
            }))
            .child(
                label(
                    if offline {
                        "Disconnected".into()
                    } else if self.loaded {
                        self.data.endpoint.clone()
                    } else {
                        "Connecting…".into()
                    },
                    DIM,
                    12.,
                )
                .max_w(px(350.))
                .truncate(),
            );
        let bar = bar.child(
            button("logout")
                .child("Sign out")
                .on_click(|_, _, _| crate::session::sign_out()),
        );
        let mut body = v_flex().flex_1().min_w_0().h_full().child(bar);
        let mut title = h_flex()
            .gap_3()
            .flex_shrink_0()
            .child(label(title_text, TEXT, 24.).font_weight(FontWeight::SEMIBOLD))
            .child(div().flex_1())
            .child(
                button("refresh")
                    .child(icon("refresh", DIM, 16.))
                    .child(if self.pending.is_some() {
                        "Working…"
                    } else {
                        "Refresh"
                    })
                    .on_click(cx.listener(move |s, _, w, cx| {
                        s.act(Request::List(page), w, cx);
                        cx.notify()
                    })),
            );
        title = if let Some(g) = &self.inspect {
            self.guest_title(g, cx)
        } else {
            match page {
                Page::Sandboxes => {
                    if let Some((key, name)) = &self.quick_template {
                        title
                            .child(resource_button(
                                "Customize…",
                                "add",
                                start(key.clone()),
                                false,
                                cx,
                            ))
                            .child(self.launch_button(key.clone(), Some(name), cx))
                    } else {
                        title.child(resource_button(
                            "New sandbox",
                            "add",
                            start(String::new()),
                            true,
                            cx,
                        ))
                    }
                }
                Page::Templates => title.child(resource_button(
                    "Build template",
                    "add",
                    Request::Build(String::new(), String::new()),
                    true,
                    cx,
                )),
                Page::Volumes => title.child(resource_button(
                    "New volume",
                    "add",
                    Request::Volume(String::new(), 65536),
                    true,
                    cx,
                )),
                _ => title,
            }
        };
        let mut main = v_flex()
            .flex_1()
            .min_h_0()
            .px_6()
            .pt_5()
            .pb_3()
            .gap_4()
            .child(title);
        if self.page == Page::Sandboxes
            && self.inspect.is_none()
            && self.loaded
            && (self.workspace.tabs.is_empty() || self.workspace.folded())
            && w.viewport_size().height > px(560.)
            && w.viewport_size().width > px(910.)
        {
            main = main.child(self.summary());
        }
        if let Some(error) = &self.refresh_error {
            main = main.child(
                label(
                    format!("Refresh failed · {error} · Showing last available data"),
                    GOLD,
                    12.,
                )
                .truncate(),
            )
        }
        if !self.data.notice.is_empty() {
            main = main.child(label(self.data.notice.clone(), GOLD, 12.).truncate())
        }
        if let Some(batch) = &self.batch {
            main = main.child(label(
                format!("Processing {} of {}…", batch.completed + 1, batch.total),
                MINT,
                13.,
            ))
        } else if !self.status.is_empty() || !self.retry.is_empty() {
            let mut status = h_flex().gap_2().child(
                label(self.status.clone(), if offline { GOLD } else { DIM }, 12.).truncate(),
            );
            if let Some((_, err)) = self.retry.first() {
                status = status
                    .child(label(err.clone(), GOLD, 12.).truncate())
                    .child(chip("retry", "Retry failed", false).on_click(cx.listener(
                        |s, _, w, cx| {
                            if s.busy() {
                                return;
                            }
                            s.nav.focus(w, cx);
                            s.confirm = s.retry.iter().map(|v| v.0.clone()).collect();
                            cx.notify()
                        },
                    )))
            }
            main = main.child(status.child(div().flex_1()).child(
                tool("dismiss", "close").on_click(cx.listener(|s, _, _, cx| {
                    s.retry.clear();
                    s.status.clear();
                    cx.notify()
                })),
            ));
        }
        if let Some(g) = &self.inspect {
            main = main.child(self.guest_body(g, cx));
        } else if let Some(logs) = &self.service_logs {
            main = main.child(
                v_flex()
                    .id("service-log-list")
                    .flex_1()
                    .min_h_0()
                    .overflow_y_scroll()
                    .child(Self::log_panel(logs, cx)),
            );
        } else if self.overview {
            main = main.child(self.cluster_body(cx));
        } else {
            main = main.child(if self.inventory.checked.is_empty() {
                self.toolbar(cx)
            } else {
                self.bulk(cx)
            });
            let mut table = v_flex()
                .flex_1()
                .min_h_0()
                .rounded_lg()
                .overflow_hidden()
                .border_1()
                .border_color(ui_rgb(LINE))
                .bg(ui_rgb(PANEL))
                .child(self.header(layout, cx));
            if !self.inventory.visible.is_empty() {
                table = table.child(
                    uniform_list(
                        "rows",
                        self.inventory.visible.len(),
                        cx.processor(move |s, range: std::ops::Range<usize>, _, cx| {
                            range
                                .filter_map(|index| {
                                    s.inventory
                                        .visible
                                        .get(index)
                                        .map(|&i| s.entry(&s.data.rows[i], layout, cx))
                                })
                                .collect::<Vec<_>>()
                        }),
                    )
                    .track_scroll(&self.inventory.scroll)
                    .flex_1()
                    .min_h_0()
                    .w_full(),
                );
            } else if !self.loaded && self.pending.is_some() {
                for _ in 0..4 {
                    table = table.child(
                        h_flex()
                            .h(px(60.))
                            .px_5()
                            .gap_4()
                            .child(div().size(px(28.)).rounded_md().bg(ui_rgb(LINE)))
                            .child(div().h(px(10.)).w_1_3().rounded_md().bg(ui_rgb(LINE))),
                    )
                }
            } else {
                table = table.child(
                    v_flex()
                        .size_full()
                        .items_center()
                        .justify_center()
                        .gap_2()
                        .child(icon("search", DIM, 24.))
                        .child(label(
                            if offline {
                                "Could not load resources"
                            } else if self.data.rows.is_empty() {
                                "No resources yet"
                            } else {
                                "No matches · try a different search or filter"
                            },
                            DIM,
                            13.,
                        )),
                );
            }
            main = main.child(table);
        }
        if !self.workspace.tabs.is_empty() {
            main = main.child(self.terminal_panel(small, w, cx))
        }
        main = main.child(
            h_flex()
                .justify_between()
                .child(label(
                    if self.inspect.is_some() {
                        "Esc   Back      T   Terminal      R   Refresh"
                    } else if self.service_logs.is_some() {
                        "Drag to select text    Ctrl+C   Copy"
                    } else if self.overview {
                        "Select a node or alert to inspect it"
                    } else {
                        "↑ ↓   Navigate      Enter   Open      /   Search"
                    },
                    DIM,
                    11.,
                ))
                .child(label("Auto refresh every 15s", DIM, 11.)),
        );
        body = body.child(main);
        root = root.child(body);
        if self.workspace.drag.is_some() {
            root = root.child(self.drag_layer(cx));
        }
        if let Some(layer) = self.overlay(w, cx) {
            root = root.child(layer)
        }
        root
    }
}
