use super::*;

impl Dashboard {
    pub(super) fn open_resource(&mut self, key: String, w: &mut Window, cx: &mut Context<Self>) {
        self.rename = None;
        self.menu = None;
        self.nav.focus(w, cx);
        self.inventory.cursor = Some(key.clone());
        if self.page == Page::Sandboxes {
            self.open_guest(key);
        } else {
            self.detail = Some(key);
        }
        cx.notify()
    }
    pub(super) fn copy(&mut self, key: &str, cx: &mut Context<Self>) {
        cx.write_to_clipboard(ClipboardItem::new_string(key.into()));
        self.menu = None;
        self.status = "ID copied".into();
        cx.notify()
    }
    pub(super) fn dismiss(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        self.rename = None;
        self.menu = None;
        self.help = false;
        self.detail = None;
        self.form = None;
        self.confirm.clear();
        self.catalog = None;
        self.nav.focus(w, cx);
        cx.notify()
    }
    pub(super) fn shortcut(
        &mut self,
        event: &KeyDownEvent,
        w: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let k = &event.keystroke;
        if self.focus.is_focused(w) {
            return;
        }
        if k.key == "escape" {
            if self.rename.is_none()
                && self.form.is_none()
                && !self.help
                && self.menu.is_none()
                && self.detail.is_none()
                && self.confirm.is_empty()
            {
                if self.inspect.take().is_some() {
                    self.nav.focus(w, cx);
                    cx.notify();
                    return;
                }
                self.inventory.checked.clear();
                self.search.update(cx, |s, cx| s.set_value("", w, cx));
            }
            self.dismiss(w, cx);
            return;
        }
        if !self.nav.is_focused(w) || self.form.is_some() || self.help || !self.confirm.is_empty() {
            return;
        }
        if k.modifiers.platform || k.modifiers.control {
            if k.key == "b" {
                self.collapsed = !self.collapsed;
                cx.notify()
            }
            return;
        }
        if self.page == Page::Sandboxes
            && k.key == "f2"
            && let Some(key) = self
                .inspect
                .as_ref()
                .map(|g| g.key.clone())
                .or_else(|| self.detail.clone())
                .or_else(|| self.inventory.cursor.clone())
        {
            self.begin_rename(key, w, cx);
            cx.stop_propagation();
            return;
        }
        if self.inspect.is_some() || self.overview || self.service_logs.is_some() {
            match k.key.as_str() {
                "r" => self.request(Request::List(self.page)),
                "t" => {
                    if let Some(g) = &self.inspect {
                        self.act(Request::Terminal(g.key.clone()), w, cx)
                    }
                }
                _ => return,
            }
            cx.stop_propagation();
            cx.notify();
            return;
        }
        let key = self
            .detail
            .clone()
            .or_else(|| self.inventory.cursor.clone());
        match k.key.as_str() {
            "n" => self.act(start(String::new()), w, cx),
            "r" => self.request(Request::List(self.page)),
            "/" | "slash" => self.search.read(cx).focus_handle(cx).focus(w, cx),
            "up" | "down" if !self.inventory.visible.is_empty() => {
                let idx = self
                    .inventory
                    .visible
                    .iter()
                    .position(|&i| Some(id(self.page, &self.data.rows[i])) == key.as_deref());
                let next = idx.map_or(0, |i| {
                    if k.key == "up" {
                        i.saturating_sub(1)
                    } else {
                        (i + 1).min(self.inventory.visible.len() - 1)
                    }
                });
                self.inventory
                    .scroll
                    .scroll_to_item(next, ScrollStrategy::Center);
                self.inventory.cursor =
                    Some(id(self.page, &self.data.rows[self.inventory.visible[next]]).into());
                if self.detail.is_some() {
                    self.detail = self.inventory.cursor.clone()
                }
            }
            "enter" => {
                if let Some(id) = key {
                    self.open_resource(id, w, cx)
                }
            }
            "t" if self.page == Page::Sandboxes => {
                if let Some(key) = key {
                    self.act(Request::Terminal(key), w, cx)
                }
            }
            "space" if self.page == Page::Sandboxes => {
                if let Some(key) = key {
                    self.inventory
                        .toggle(&key, k.modifiers.shift, &self.data.rows)
                }
            }
            _ => return,
        }
        cx.stop_propagation();
        cx.notify()
    }

    fn close_button(cx: &Context<Self>) -> Stateful<Div> {
        tool("cancel-layer", "close").on_click(cx.listener(|s, _, w, cx| s.dismiss(w, cx)))
    }
    fn heading(title: String, cx: &Context<Self>) -> Div {
        h_flex()
            .gap_3()
            .flex_shrink_0()
            .child(
                label(title, TEXT, 18.)
                    .font_weight(FontWeight::SEMIBOLD)
                    .flex_1()
                    .truncate(),
            )
            .child(Self::close_button(cx))
    }
    fn menu_item(
        title: &'static str,
        glyph: &str,
        req: Request,
        cx: &Context<Self>,
    ) -> Stateful<Div> {
        let color = if matches!(req, Request::Delete(..)) {
            RED
        } else {
            TEXT
        };
        h_flex()
            .id(title)
            .h(px(34.))
            .rounded_md()
            .px_3()
            .gap_3()
            .cursor_pointer()
            .hover(|d| d.bg(ui_rgb(HOVER)))
            .child(icon(glyph, color, 15.))
            .child(label(title, color, 13.))
            .on_click(cx.listener(move |s, _, w, cx| {
                s.detail = None;
                s.act(req.clone(), w, cx);
                cx.notify()
            }))
    }
    fn actions(&self, key: &str, r: &Value, cx: &Context<Self>) -> Div {
        let mut list = v_flex().gap_1().flex_shrink_0();
        if self.page == Page::Sandboxes {
            if r["state"] == "paused" {
                list = list.child(Self::menu_item(
                    "Resume",
                    "play",
                    Request::Resume(key.into()),
                    cx,
                ));
            } else {
                list = list
                    .child(Self::menu_item(
                        "Open terminal",
                        "terminal",
                        Request::Terminal(key.into()),
                        cx,
                    ))
                    .child(Self::menu_item(
                        "Pause",
                        "pause",
                        Request::Pause(key.into()),
                        cx,
                    ))
                    .child(Self::menu_item(
                        "Create snapshot",
                        "snap",
                        Request::Capture(key.into(), String::new()),
                        cx,
                    ))
                    .child(Self::menu_item(
                        "Set timeout",
                        "clock",
                        Request::Timeout(key.into(), 1800),
                        cx,
                    ));
            }
        }
        if self.page == Page::Sandboxes {
            let target = key.to_owned();
            list = list.child(
                button("rename-item")
                    .child(icon("pencil", DIM, 15.))
                    .child("Rename locally")
                    .on_click(
                        cx.listener(move |s, _, w, cx| s.begin_rename(target.clone(), w, cx)),
                    ),
            );
        }
        if launchable(self.page, r) {
            list = list.child(Self::menu_item(
                "Launch with options…",
                "play",
                start(key.into()),
                cx,
            ));
        }
        let copy = key.to_owned();
        list = list.child(
            h_flex()
                .id("copy-row")
                .h(px(34.))
                .gap_3()
                .px_3()
                .rounded_md()
                .cursor_pointer()
                .hover(|d| d.bg(ui_rgb(HOVER)))
                .child(icon("copy", TEXT, 15.))
                .child("Copy ID")
                .on_click(cx.listener(move |s, _, _, cx| s.copy(&copy, cx))),
        );
        if self.page != Page::Nodes {
            list = list.child(Self::menu_item(
                "Delete…",
                "delete",
                Request::Delete(self.page, key.into()),
                cx,
            ))
        }
        list
    }
    fn modal(&self, form: &Form, cx: &Context<Self>) -> Div {
        let deleting = matches!(form.request, Request::Delete(..));
        let launch = matches!(form.request, Request::Start { .. });
        let mut panel = v_flex()
            .gap_3()
            .child(Self::heading(form.title.clone(), cx));
        if deleting {
            panel = panel.child(label("This action cannot be undone.", RED, 13.))
        }
        if launch {
            let mut sources = h_flex().gap_2();
            for (page, title) in [
                (Page::Templates, "Templates"),
                (Page::Snapshots, "Snapshots"),
            ] {
                sources = sources.child(chip(title, title, self.catalog_page == page).on_click(
                    cx.listener(move |s, _, w, cx| {
                        s.catalog(page);
                        if let Some(f) = &s.form {
                            f.fields[0]
                                .1
                                .update(cx, |input, cx| input.set_value("", w, cx))
                        }
                        cx.notify()
                    }),
                ));
            }
            panel = panel.child(sources);
        }
        for (index, (title, input)) in form.fields.iter().enumerate() {
            let mut field = v_flex()
                .gap_1()
                .child(label(*title, DIM, 12.))
                .child(Input::new(input));
            if index == 0 && launch {
                let needle = input.read(cx).value().to_lowercase();
                let mut matched = false;
                let mut choices = v_flex()
                    .id("sources")
                    .overflow_y_scroll()
                    .max_h(px(101.))
                    .gap_1();
                for item in self
                    .choices
                    .iter()
                    .filter(|item| launchable(self.catalog_page, item))
                {
                    let title = name(self.catalog_page, item);
                    let key = id(self.catalog_page, item).to_owned();
                    if !title.to_lowercase().contains(&needle)
                        && !key.to_lowercase().contains(&needle)
                    {
                        continue;
                    }
                    let input = input.clone();
                    matched = true;
                    choices = choices.child(
                        h_flex()
                            .id(SharedString::from(key.clone()))
                            .gap_2()
                            .px_2()
                            .h(px(31.))
                            .flex_shrink_0()
                            .rounded_md()
                            .cursor_pointer()
                            .bg(ui_rgb(HOVER))
                            .hover(|d| d.bg(ui_rgb(LINE)))
                            .child(icon("box", MINT, 14.))
                            .child(label(title, TEXT, 12.).flex_1().truncate())
                            .child(label(key.clone(), DIM, 11.).max_w(px(210.)).truncate())
                            .on_click(cx.listener(move |_, _, w, cx| {
                                input.update(cx, |state, cx| state.set_value(key.clone(), w, cx));
                                cx.notify()
                            })),
                    );
                }
                field = field.child(choices);
                if !matched {
                    let hint = if self.catalog.is_some() {
                        "Loading sources…"
                    } else if let Some(err) = &self.catalog_error {
                        err.as_str()
                    } else {
                        "No matches. You can enter a source ID directly."
                    };
                    field = field.child(label(hint.to_owned(), DIM, 12.).truncate());
                }
            }
            if index == 1 && launch {
                let mut presets = h_flex().gap_2();
                for (title, seconds) in [("5 min", "300"), ("30 min", "1800"), ("1 hour", "3600")] {
                    let input = input.clone();
                    presets = presets.child(
                        chip(title, title, input.read(cx).value().as_str() == seconds).on_click(
                            cx.listener(move |_, _, w, cx| {
                                input.update(cx, |i, cx| i.set_value(seconds, w, cx));
                                cx.notify()
                            }),
                        ),
                    );
                }
                field = field.child(presets);
            }
            panel = panel.child(field);
        }
        if launch {
            panel = panel.child(
                h_flex()
                    .id("attach")
                    .cursor_pointer()
                    .child(check("auto", self.after_start))
                    .child("Open terminal after creation")
                    .on_click(cx.listener(|s, _, _, cx| {
                        s.after_start = !s.after_start;
                        cx.notify()
                    })),
            )
        }
        if !self.status.is_empty() {
            panel = panel.child(div().text_color(ui_rgb(GOLD)).child(self.status.clone()))
        }
        let title = match &form.request {
            Request::Start { .. } => "Create sandbox",
            Request::Delete(..) => "Delete permanently",
            Request::Capture(..) => "Create snapshot",
            Request::Timeout(..) => "Set timeout",
            Request::Volume(..) => "Create volume",
            _ => "Start build",
        };
        let submit = if deleting {
            danger("submit")
        } else {
            primary("submit")
        };
        panel.child(
            h_flex()
                .gap_2()
                .justify_end()
                .child(
                    chip("cancel", "Cancel", false)
                        .on_click(cx.listener(|s, _, w, cx| s.dismiss(w, cx))),
                )
                .child(
                    submit
                        .child(if self.busy() { "Working…" } else { title })
                        .on_click(cx.listener(|s, _, _, cx| {
                            if let Some(form) = &s.form
                                && !s.busy()
                            {
                                s.status.clear();
                                match form.submit(cx) {
                                    Ok(Request::Start {
                                        template, timeout, ..
                                    }) if template.is_empty() || timeout == 0 => {
                                        s.status =
                                            "Choose a source and enter a positive timeout.".into()
                                    }
                                    Ok(req) => s.request(req),
                                    Err(e) => s.status = e,
                                }
                                cx.notify()
                            }
                        })),
                ),
        )
    }
    pub(super) fn overlay(&self, w: &Window, cx: &Context<Self>) -> Option<Div> {
        let shade = div()
            .absolute()
            .inset_0()
            .flex()
            .items_center()
            .justify_center()
            .bg(rgba(0x020508ad))
            .occlude()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|s, _, w, cx| s.dismiss(w, cx)),
            );
        let box_style = v_flex()
            .w(px(500.))
            .p_5()
            .gap_3()
            .border_1()
            .border_color(ui_rgb(LINE))
            .bg(ui_rgb(PANEL))
            .rounded_xl()
            .shadow_lg()
            .occlude()
            .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation());
        if let Some(form) = &self.form {
            return Some(
                shade.child(
                    box_style.child(
                        div()
                            .id("form-scroll")
                            .max_h(w.viewport_size().height - px(80.))
                            .overflow_y_scroll()
                            .child(self.modal(form, cx)),
                    ),
                ),
            );
        }
        if self.help {
            let mut panel = box_style.child(Self::heading("Keyboard shortcuts".into(), cx));
            for (key, title) in [
                ("N", "New sandbox"),
                ("F2", "Rename sandbox locally"),
                ("/", "Search"),
                ("↑   ↓", "Move between rows"),
                ("Enter", "Inspect resource"),
                ("Space", "Toggle selection"),
                ("Shift + click", "Select a range of checkboxes"),
                ("T", "Open terminal"),
                ("Drag or Shift + arrows", "Select terminal text"),
                ("Ctrl + / − / 0", "Zoom terminal or reset"),
                ("Ctrl + Shift + C / V", "Copy / paste in terminal"),
                ("Ctrl + Shift + Enter", "Maximize or dock terminal"),
                ("R", "Refresh"),
                ("Ctrl / Cmd + B", "Toggle sidebar"),
                ("Esc", "Close panel or clear selection"),
            ] {
                panel = panel.child(
                    h_flex()
                        .justify_between()
                        .child(title)
                        .child(label(key, MINT, 13.)),
                );
            }
            return Some(shade.child(panel));
        }
        if let Some(first) = self.confirm.first() {
            let verb = match first {
                Request::Pause(_) => "Pause",
                Request::Resume(_) => "Resume",
                Request::Capture(..) => "Snapshot",
                _ => "Permanently delete",
            };
            let mut ids = v_flex()
                .id("targets")
                .max_h(px(230.))
                .overflow_y_scroll()
                .gap_1();
            for req in &self.confirm {
                if let Request::Pause(k)
                | Request::Resume(k)
                | Request::Capture(k, _)
                | Request::Delete(_, k) = req
                {
                    ids = ids.child(label(k.clone(), DIM, 12.))
                }
            }
            let button = if matches!(first, Request::Delete(..)) {
                danger("bulk-submit")
            } else {
                primary("bulk-submit")
            };
            return Some(
                shade.child(
                    box_style
                        .child(Self::heading(
                            if self.confirm.len() == 1 {
                                format!("{verb} this sandbox?")
                            } else {
                                format!("{verb} {} sandboxes?", self.confirm.len())
                            },
                            cx,
                        ))
                        .child(ids)
                        .child(button.child(verb).on_click(cx.listener(|s, _, _, cx| {
                            let queue = std::mem::take(&mut s.confirm);
                            s.begin_batch(queue);
                            cx.notify()
                        }))),
                ),
            );
        }
        if let Some((key, pos)) = &self.menu {
            let r = self.row(key)?;
            let target = key.clone();
            return Some(
                shade.bg(rgba(0x00000010)).child(
                    box_style
                        .absolute()
                        .w(px(220.))
                        .p_2()
                        .gap_1()
                        .left(pos.x.min(w.viewport_size().width - px(233.)).max(px(5.)))
                        .top(pos.y.min(w.viewport_size().height - px(295.)).max(px(5.)))
                        .when(self.inspect.is_none(), |panel| {
                            panel.child(
                                button("inspect")
                                    .child(if self.page == Page::Sandboxes {
                                        "Open workspace"
                                    } else {
                                        "View details"
                                    })
                                    .on_click(cx.listener(move |s, _, w, cx| {
                                        s.open_resource(target.clone(), w, cx)
                                    })),
                            )
                        })
                        .child(self.actions(key, r, cx)),
                ),
            );
        }
        let key = self.detail.as_ref()?;
        let row = self.row(key)?;
        let mut panel = box_style
            .absolute()
            .right_0()
            .top_0()
            .bottom_0()
            .rounded_none()
            .w(px(398.))
            .child(Self::heading(
                if self.page == Page::Nodes {
                    key.clone()
                } else {
                    name(self.page, row)
                },
                cx,
            ))
            .when(self.page != Page::Nodes, |d| {
                d.child(div().text_color(ui_rgb(DIM)).child(key.clone()))
            });
        let mut fields = v_flex()
            .id("details")
            .overflow_y_scroll()
            .flex_1()
            .min_h_0()
            .gap_3();
        for (field, title) in [
            ("templateID", "Template"),
            ("startedAt", "Started"),
            ("endAt", "Timeout"),
            ("expiresAt", "Expires"),
            ("cpuCount", "vCPUs"),
            ("memoryMB", "Memory (MiB)"),
            ("diskSizeMB", "Disk (MiB)"),
            ("status", "Status"),
            ("buildStatus", "Build"),
            ("snapshotType", "Storage"),
            ("mode", "Mode"),
            ("sizeMB", "Size (MiB)"),
            ("sandboxCount", "Running"),
            ("sandboxPausedCount", "Paused"),
            ("version", "Version"),
        ] {
            if !row[field].is_null() {
                fields = fields.child(v_flex().gap_1().child(label(title, DIM, 12.)).child(
                    if matches!(field, "endAt" | "startedAt" | "expiresAt") {
                        chrono::DateTime::parse_from_rfc3339(
                            row[field].as_str().unwrap_or_default(),
                        )
                        .map_or_else(
                            |_| text(&row[field]),
                            |d| {
                                d.with_timezone(&chrono::Utc)
                                    .format("%b %d, %Y   %H:%M UTC")
                                    .to_string()
                            },
                        )
                    } else {
                        text(&row[field])
                    },
                ))
            }
        }
        if self.page == Page::Nodes {
            fields = fields.child(Self::node_details(row));
        }
        panel = panel.child(fields).child(self.actions(key, row, cx));
        Some(panel)
    }
}
