mod terminal;

gpui::actions!(terminal, [Complete, BackTab]);

pub(super) fn bind_keys(cx: &mut App) {
    cx.bind_keys([
        KeyBinding::new("tab", Complete, Some("SandboxTerminal")),
        KeyBinding::new("shift-tab", BackTab, Some("SandboxTerminal")),
    ]);
}

use super::*;
use crate::session::GridSize;
use terminal::{CellPos, Selection};
#[wasm_bindgen::prelude::wasm_bindgen]
extern "C" {
    #[wasm_bindgen::prelude::wasm_bindgen(js_name=aenvFocusTerminal)]
    fn focus_terminal(id: usize);
    #[wasm_bindgen::prelude::wasm_bindgen(js_name=aenvTakePaste)]
    fn take_paste(id: usize) -> Option<String>;
}

#[derive(Clone, Copy, Default, PartialEq)]
enum Layout {
    #[default]
    Docked,
    Folded,
    Maximized,
}

#[derive(Default)]
pub(super) struct Workspace {
    pub tabs: Vec<Terminal>,
    active: usize,
    tab_scroll: ScrollHandle,
    height: Option<f32>,
    zoom: i8,
    layout: Layout,
    pub drag: Option<(f32, f32)>,
}

pub(super) struct Terminal {
    id: String,
    connection: Option<Session>,
    parser: vt100::Parser,
    status: String,
    files: Option<Browser>,
    selection: Option<Selection>,
    surface: ScrollHandle,
    session_marker: std::rc::Rc<()>,
}

struct Browser {
    path: String,
    preview: bool,
    result: Result<Reply, String>,
    pending: Option<Pending>,
}

impl Workspace {
    pub fn update_paste_target(&self, focused: bool) {
        let target = self
            .tabs
            .get(self.active)
            .filter(|t| focused && !self.folded() && t.connection.is_some());
        focus_terminal(target.map_or(0, Terminal::marker));
    }
    fn zoom_by(&mut self, delta: i8) {
        self.zoom = if delta == 0 {
            0
        } else {
            (self.zoom + delta).clamp(-5, 15)
        };
    }
    pub fn maximized(&self) -> bool {
        self.layout == Layout::Maximized
    }
    pub fn folded(&self) -> bool {
        self.layout == Layout::Folded
    }
    fn reveal(&mut self) {
        if self.folded() {
            self.layout = Layout::Docked;
        }
    }
    fn toggle_size(&mut self) {
        self.drag = None;
        self.layout = if self.maximized() {
            Layout::Docked
        } else {
            Layout::Maximized
        };
        self.tab_scroll.scroll_to_item(self.active);
    }
    fn close(&mut self, index: usize) {
        self.tabs.remove(index);
        if index < self.active || self.active == self.tabs.len() {
            self.active = self.active.saturating_sub(1);
        }
        if self.tabs.is_empty() {
            self.layout = Layout::Docked;
        } else {
            self.tab_scroll.scroll_to_item(self.active);
        }
    }
    pub fn poll(&mut self) -> bool {
        let mut changed = false;
        if let Some(term) = self.tabs.get_mut(self.active) {
            changed |= term.flush_pastes();
        }
        for term in &mut self.tabs {
            for _ in 0..24 {
                let Some(event) = term.connection.as_mut().and_then(Session::next) else {
                    break;
                };
                changed = true;
                match event {
                    Ok(WsMessage::Binary(bytes)) => {
                        term.status.clear();
                        term.parser.process(&bytes);
                    }
                    Ok(WsMessage::Text(e)) | Err(e) => {
                        term.status = e;
                        term.connection = None;
                    }
                    _ => {}
                }
            }
            if let Some(files) = &mut term.files
                && let Some(result) = files.pending.as_mut().and_then(Pending::next)
            {
                files.pending = None;
                files.result = Dashboard::read_reply(result);
                changed = true;
            }
        }
        changed
    }
}

fn parent(path: &str) -> String {
    path.rsplit_once('/')
        .map(|(dir, _)| dir)
        .filter(|dir| !dir.is_empty())
        .unwrap_or("/")
        .into()
}
#[derive(Clone, Copy)]
struct Metrics {
    font: f32,
    width: f32,
    height: f32,
}
impl Metrics {
    fn new(zoom: i8) -> Self {
        let font = 15. + f32::from(zoom);
        Self {
            font,
            width: font * 0.603,
            height: (font * 1.33).round(),
        }
    }
    fn dimensions(self, width: f32, height: f32) -> GridSize {
        GridSize {
            rows: (height / self.height).floor().clamp(2., 160.) as u16,
            cols: (width / self.width).floor().clamp(10., 400.) as u16,
        }
    }
}
impl Terminal {
    fn marker(&self) -> usize {
        std::rc::Rc::as_ptr(&self.session_marker) as usize
    }
    fn flush_pastes(&mut self) -> bool {
        let mut changed = false;
        while let Some(text) = take_paste(self.marker()) {
            self.paste(text);
            changed = true;
        }
        changed
    }
    fn cell_at(&self, point: Point<Pixels>, metrics: Metrics) -> CellPos {
        let origin = self.surface.bounds().origin;
        let (rows, cols) = self.parser.screen().size();
        let y = ((f32::from(point.y - origin.y) - 8.) / metrics.height)
            .floor()
            .clamp(0., f32::from(rows - 1)) as u16;
        let mut x = ((f32::from(point.x - origin.x) - 12.) / metrics.width)
            .round()
            .clamp(0., f32::from(cols)) as u16;
        if x < cols
            && self
                .parser
                .screen()
                .cell(y, x)
                .is_some_and(|c| c.is_wide_continuation())
        {
            x -= 1;
        }
        (y, x)
    }

    fn paste(&mut self, text: String) {
        if let Some(conn) = &mut self.connection
            && !text.is_empty()
        {
            self.selection = None;
            let screen = self.parser.screen_mut();
            screen.set_scrollback(0);
            let clean = text.replace(['\0', '\x1b'], "").replace("\r\n", "\n");
            let payload = if screen.bracketed_paste() {
                format!("\x1b[200~{clean}\x1b[201~")
            } else {
                clean.replace('\n', "\r")
            };
            for chunk in payload.as_bytes().chunks(16384) {
                conn.input(chunk.to_vec());
            }
        }
    }
}
impl Dashboard {
    fn terminal_tab(&mut self, reverse: bool, cx: &mut Context<Self>) {
        let term = &mut self.workspace.tabs[self.workspace.active];
        term.flush_pastes();
        term.selection = None;
        term.parser.screen_mut().set_scrollback(0);
        if let Some(session) = &mut term.connection {
            session.input(crate::session::tab_bytes(reverse));
        }
        cx.stop_propagation();
        cx.notify();
    }

    fn term_copy(&mut self, cx: &mut Context<Self>) -> bool {
        let tab = &mut self.workspace.tabs[self.workspace.active];
        if let Some(selection) = tab.selection.take() {
            let text = selection.text(tab.parser.screen());
            if !text.is_empty() {
                cx.write_to_clipboard(ClipboardItem::new_string(text));
                cx.notify();
                return true;
            }
        }
        false
    }

    pub(super) fn open_tab(&mut self, id: &str, w: &mut Window, cx: &mut Context<Self>) {
        let ws = &mut self.workspace;
        let existing = ws.tabs.iter().position(|t| t.id == id);
        if let Some(i) = existing
            && ws.tabs[i].connection.is_some()
        {
            ws.active = i;
        } else {
            let connection =
                match Session::connect(&self.host, &self.token, &Request::Terminal(id.into())) {
                    Ok(s) => s,
                    Err(e) => {
                        self.status = e;
                        return;
                    }
                };
            self.monitor.event(now(), id, "Terminal requested".into());
            let tab = Terminal {
                id: id.into(),
                connection: Some(connection),
                parser: vt100::Parser::new(18, 90, 1000),
                status: "Connecting…".into(),
                files: None,
                selection: None,
                surface: ScrollHandle::new(),
                session_marker: std::rc::Rc::new(()),
            };
            if let Some(i) = existing {
                ws.tabs[i] = tab;
                ws.active = i
            } else {
                ws.active = ws.tabs.len();
                ws.tabs.push(tab);
            }
        }
        ws.layout = Layout::Maximized;
        ws.tab_scroll.scroll_to_item(ws.active);
        self.focus.focus(w, cx);
    }

    pub(super) fn open_files(&mut self, key: &str, w: &mut Window, cx: &mut Context<Self>) {
        self.open_tab(key, w, cx);
        if let Some(tab) = self.workspace.tabs.get(self.workspace.active)
            && tab.id == key
            && tab.files.is_none()
        {
            self.browse("/".into(), false, cx);
        }
    }
    fn browse(&mut self, path: String, preview: bool, cx: &mut Context<Self>) {
        let ws = &mut self.workspace;
        let tab = &mut ws.tabs[ws.active];
        let req = Request::Files {
            id: tab.id.clone(),
            path: path.clone(),
            preview,
        };
        let mut files = Browser {
            path,
            preview,
            pending: None,
            result: Ok(Reply::default()),
        };
        match Pending::connect(&self.host, &self.token, &req) {
            Ok(p) => files.pending = Some(p),
            Err(e) => files.result = Err(e),
        }
        tab.files = Some(files);
        cx.notify()
    }

    fn file_panel(files: &Browser, cx: &Context<Self>) -> Div {
        let dir = parent(&files.path);
        let path = files.path.clone();
        let preview = files.preview;
        let head = h_flex()
            .gap_1()
            .h(px(36.))
            .flex_shrink_0()
            .border_b_1()
            .border_color(ui_rgb(LINE))
            .child(
                tool("parent", "up")
                    .on_click(cx.listener(move |s, _, _, cx| s.browse(dir.clone(), false, cx))),
            )
            .child(label(path.clone(), TEXT, 12.).flex_1().truncate())
            .child(tool("path-copy", "copy").on_click({
                let path = path.clone();
                move |_, _, cx| cx.write_to_clipboard(ClipboardItem::new_string(path.clone()))
            }))
            .child(
                tool("reload-files", "refresh")
                    .on_click(cx.listener(move |s, _, _, cx| s.browse(path.clone(), preview, cx))),
            );
        let panel = v_flex()
            .w(px(310.))
            .h_full()
            .flex_shrink_0()
            .bg(ui_rgb(PANEL))
            .border_l_1()
            .border_color(ui_rgb(LINE))
            .px_2()
            .child(head);
        if files.pending.is_some() {
            return panel.child(label("Loading…", DIM, 12.).mt_3());
        }
        let mut content = v_flex()
            .id(SharedString::from(format!("path-{}", files.path)))
            .flex_1()
            .min_h_0()
            .overflow_y_scroll()
            .py_1()
            .text_size(px(14.));
        match &files.result {
            Err(e) => content = content.child(div().text_color(ui_rgb(GOLD)).child(e.clone())),
            Ok(data) if preview => {
                content = content.child(div().font_family(MONO).child(if data.notice.is_empty() {
                    "Empty file".to_string()
                } else {
                    data.notice.clone()
                }))
            }
            Ok(data) if data.rows.is_empty() => {
                content = content.child(label("Empty directory", DIM, 12.))
            }
            Ok(data) => {
                for (i, entry) in data.rows.iter().enumerate() {
                    let folder = entry["kind"] == "dir";
                    let file = entry["kind"] == "file";
                    let name = text(&entry["name"]);
                    let path = format!("{}/{}", files.path.trim_end_matches('/'), name);
                    let size = entry["size"].as_u64().unwrap_or_default();
                    let detail = if folder {
                        "".into()
                    } else if !file {
                        "Link / special".into()
                    } else if size < 1024 {
                        format!("{size} B")
                    } else {
                        format!("{} KiB", size.div_ceil(1024))
                    };
                    content = content.child(
                        h_flex()
                            .id(("file", i))
                            .gap_2()
                            .px_2()
                            .h(px(29.))
                            .flex_shrink_0()
                            .rounded_md()
                            .child(icon(
                                if folder { "folder" } else { "file" },
                                if folder { BLUE } else { DIM },
                                15.,
                            ))
                            .child(label(name, TEXT, 12.).flex_1().truncate())
                            .child(label(detail, DIM, 11.))
                            .when(folder || file, |d| {
                                d.cursor_pointer().hover(|d| d.bg(ui_rgb(HOVER))).on_click(
                                    cx.listener(move |s, _, _, cx| {
                                        s.browse(path.clone(), file, cx)
                                    }),
                                )
                            }),
                    );
                }
            }
        }
        panel.child(content)
    }

    pub(super) fn drag_layer(&self, cx: &Context<Self>) -> Div {
        div()
            .absolute()
            .inset_0()
            .occlude()
            .cursor(CursorStyle::ResizeUpDown)
            .on_mouse_move(cx.listener(|s, e: &MouseMoveEvent, w, cx| {
                if let Some((start, height)) = s.workspace.drag {
                    if e.dragging() {
                        let max = (f32::from(w.viewport_size().height) - 320.).max(140.);
                        s.workspace.height =
                            Some((height + start - f32::from(e.position.y)).clamp(140., max));
                    } else {
                        s.workspace.drag = None
                    }
                    cx.notify()
                }
            }))
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(|s, _, _, cx| {
                    s.workspace.drag = None;
                    cx.notify()
                }),
            )
            .on_mouse_up_out(
                MouseButton::Left,
                cx.listener(|s, _, _, cx| {
                    s.workspace.drag = None;
                    cx.notify()
                }),
            )
    }

    pub(super) fn terminal_panel(&mut self, small: bool, w: &Window, cx: &Context<Self>) -> Div {
        let ws = &mut self.workspace;
        let active = ws.active;
        let metrics = Metrics::new(ws.zoom);
        let mut tabs = h_flex()
            .id("tabs")
            .flex_1()
            .min_w_0()
            .overflow_x_scroll()
            .track_scroll(&ws.tab_scroll)
            .gap_1();
        for (i, t) in ws.tabs.iter().enumerate() {
            let color = if active == i { ACCENT } else { DIM };
            tabs = tabs.child(
                h_flex()
                    .id(("shell-tab", i))
                    .h(px(32.))
                    .flex_shrink_0()
                    .cursor_pointer()
                    .rounded_md()
                    .pl_2()
                    .gap_2()
                    .when(i == active, |d| d.bg(ui_rgb(ACTIVE)))
                    .hover(|d| d.bg(ui_rgb(HOVER)))
                    .child(dot(if t.connection.is_some() { color } else { RED }))
                    .child(
                        label(
                            self.names
                                .get(Page::Sandboxes, &t.id)
                                .unwrap_or(&t.id)
                                .to_owned(),
                            color,
                            12.,
                        )
                        .max_w(px(150.))
                        .truncate(),
                    )
                    .child(tool(("close-tab", i), "close").on_click(cx.listener(
                        move |s, _, w, cx| {
                            cx.stop_propagation();
                            s.workspace.close(i);
                            if s.workspace.tabs.is_empty() || s.workspace.folded() {
                                s.nav.focus(w, cx)
                            } else {
                                s.focus.focus(w, cx)
                            }
                            cx.notify()
                        },
                    )))
                    .on_click(cx.listener(move |s, _, w, cx| {
                        s.workspace.active = i;
                        s.workspace.reveal();
                        s.focus.focus(w, cx);
                        cx.notify()
                    })),
            );
        }
        let folded = ws.folded();
        let full = ws.maximized();
        let term = &mut ws.tabs[active];
        let id = term.id.clone();
        let mut toolbar = h_flex()
            .gap_2()
            .px_2()
            .h(px(44.))
            .flex_shrink_0()
            .bg(ui_rgb(PANEL))
            .child(icon("terminal", DIM, 18.))
            .child(tabs);
        if term.connection.is_none() {
            let target = id.clone();
            toolbar = toolbar.child(button("reconnect").child("Reconnect").on_click(cx.listener(
                move |s, _, w, cx| {
                    s.open_tab(&target, w, cx);
                    cx.notify()
                },
            )));
        }
        if !folded {
            for (id, title, delta) in [
                ("zoom-out", "−".to_string(), -1),
                ("zoom-reset", format!("{} px", metrics.font), 0),
                ("zoom-in", "+".to_string(), 1),
            ] {
                toolbar = toolbar.child(button(id).px_2().child(title).on_click(cx.listener(
                    move |s, _, w, cx| {
                        s.workspace.zoom_by(delta);
                        s.focus.focus(w, cx);
                        cx.notify()
                    },
                )));
            }
        }
        let toolbar =
            toolbar
                .child(
                    chip("files", "Files", term.files.is_some()).on_click(cx.listener(
                        |s, _, _, cx| {
                            let ws = &mut s.workspace;
                            if ws.tabs[ws.active].files.is_some() && !ws.folded() {
                                ws.tabs[ws.active].files = None;
                                cx.notify()
                            } else {
                                ws.reveal();
                                s.browse("/".into(), false, cx)
                            }
                        },
                    )),
                )
                .child(button("copy-command").child("Copy CLI command").on_click(
                    move |_, _, cx| {
                        cx.write_to_clipboard(ClipboardItem::new_string(format!(
                            "aenv connect {id}"
                        )))
                    },
                ))
                .child(
                    button("terminal-size")
                        .child(icon(if full { "dock" } else { "maximize" }, DIM, 16.))
                        .child(if full { "Dock" } else { "Maximize" })
                        .on_click(cx.listener(|s, _, w, cx| {
                            s.workspace.toggle_size();
                            s.focus.focus(w, cx);
                            cx.notify()
                        })),
                )
                .when(!full, |toolbar| {
                    toolbar.child(
                        tool("fold-terminal", if folded { "unfold" } else { "fold" }).on_click(
                            cx.listener(|s, _, w, cx| {
                                if s.workspace.folded() {
                                    s.workspace.reveal();
                                    s.focus.focus(w, cx)
                                } else {
                                    s.workspace.layout = Layout::Folded;
                                    s.nav.focus(w, cx)
                                }
                                cx.notify()
                            }),
                        ),
                    )
                });
        let shell = v_flex()
            .flex_shrink_0()
            .when(full, |d| d.size_full())
            .when(!full, |d| {
                d.rounded_lg().border_1().border_color(ui_rgb(LINE))
            })
            .bg(ui_rgb(terminal::BACKGROUND))
            .overflow_hidden();
        if folded {
            return shell.child(toolbar);
        }
        let viewport = w.viewport_size();
        let (width, height) = if full {
            (f32::from(viewport.width), f32::from(viewport.height) - 44.)
        } else {
            let max = (f32::from(viewport.height) - 320.).max(140.);
            let sidebar = if small { 64. } else { 204. };
            (
                f32::from(viewport.width) - sidebar - 48. - 2.,
                ws.height.unwrap_or(350.).min(max) - 54.,
            )
        };
        let width = width - 24. - if term.files.is_some() { 310. } else { 0. };
        let size = metrics.dimensions(width, height - 16.);
        if let Some(conn) = &mut term.connection {
            if term.parser.screen().size() != (size.rows, size.cols) {
                term.selection = None;
                term.parser.screen_mut().set_size(size.rows, size.cols);
            }
            conn.resize(size);
        }
        let grip = h_flex()
            .id("resize")
            .justify_center()
            .h(px(10.))
            .bg(ui_rgb(PANEL))
            .cursor(CursorStyle::ResizeUpDown)
            .child(
                div()
                    .w(px(48.))
                    .h(px(3.))
                    .rounded_full()
                    .bg(ui_rgb(0x535561)),
            )
            .hover(|d| d.bg(ui_rgb(LINE)))
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(move |s, e: &MouseDownEvent, _, cx| {
                    s.workspace.drag = Some((e.position.y.into(), height + 54.));
                    cx.notify()
                }),
            );
        let screen = term.parser.screen();
        let mut console = v_flex()
            .id("terminal")
            .track_focus(&self.focus)
            .track_scroll(&term.surface)
            .cursor(CursorStyle::IBeam)
            .flex_1()
            .min_w_0()
            .h_full()
            .overflow_hidden()
            .px_3()
            .py_2()
            .relative()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(move |s, e: &MouseDownEvent, w, cx| {
                    s.focus.focus(w, cx);
                    let term = &mut s.workspace.tabs[s.workspace.active];
                    let start = term.cell_at(e.position, metrics);
                    term.selection =
                        Some(Selection::at(term.parser.screen(), start, e.click_count));
                    cx.notify();
                }),
            )
            .on_mouse_move(cx.listener(move |s, e: &MouseMoveEvent, _, cx| {
                if e.dragging() {
                    let term = &mut s.workspace.tabs[s.workspace.active];
                    let end = term.cell_at(e.position, metrics);
                    if let Some(sel) = &mut term.selection {
                        sel.end = end;
                        cx.notify();
                    }
                }
            }))
            .on_scroll(cx.listener(move |s, e: &ScrollEvent, _, cx| {
                let ws = &mut s.workspace;
                ws.tabs[ws.active].selection = None;
                let screen = ws.tabs[ws.active].parser.screen_mut();
                let delta = f32::from(e.delta.pixel_delta(px(metrics.height)).y) / metrics.height;
                screen.set_scrollback(
                    screen
                        .scrollback()
                        .saturating_add_signed(delta.round() as isize),
                );
                cx.stop_propagation();
                cx.notify()
            }))
            // The root uses Tab for focus traversal. Only the shell owns these bindings.
            .key_context("SandboxTerminal")
            .on_action(cx.listener(|s, _: &Complete, _, cx| s.terminal_tab(false, cx)))
            .on_action(cx.listener(|s, _: &BackTab, _, cx| s.terminal_tab(true, cx)))
            .on_key_down(cx.listener(|s, e: &KeyDownEvent, _, cx| {
                // Keep a quick Paste, Enter sequence in input order between polls.
                s.workspace.tabs[s.workspace.active].flush_pastes();
                let k = &e.keystroke;
                let mods = &k.modifiers;
                if mods.control || mods.platform {
                    let zoom = match k.key.as_str() {
                        "+" | "=" | "plus" | "equal" => Some(1),
                        "-" | "minus" => Some(-1),
                        "0" => Some(0),
                        _ => None,
                    };
                    if let Some(delta) = zoom {
                        s.workspace.zoom_by(delta);
                        cx.notify();
                        cx.stop_propagation();
                        return;
                    }
                    if k.key.eq_ignore_ascii_case("v") {
                        cx.stop_propagation();
                        return;
                    }
                    if k.key.eq_ignore_ascii_case("c")
                        && (s.term_copy(cx) || mods.shift || mods.platform)
                    {
                        cx.stop_propagation();
                        return;
                    }
                }
                let ws = &mut s.workspace;
                if k.modifiers.control && k.modifiers.shift && k.key == "enter" {
                    ws.toggle_size();
                    cx.notify();
                    cx.stop_propagation();
                    return;
                }
                let term = &mut ws.tabs[ws.active];
                if mods.shift
                    && !mods.control
                    && !mods.platform
                    && !mods.alt
                    && Selection::extend(&mut term.selection, term.parser.screen(), k.key.as_str())
                {
                    cx.notify();
                    cx.stop_propagation();
                    return;
                }
                term.selection = None;
                if let Some(session) = &mut term.connection {
                    term.parser.screen_mut().set_scrollback(0);
                    session.input(key(&e.keystroke));
                    cx.notify()
                }
                cx.stop_propagation()
            }))
            .child(
                div()
                    .font_family(MONO)
                    .text_size(px(metrics.font))
                    .line_height(px(metrics.height))
                    .whitespace_nowrap()
                    .child(terminal::render(
                        screen,
                        term.connection.is_some(),
                        term.selection,
                    )),
            );
        if !term.status.is_empty() || screen.scrollback() > 0 {
            let state = if screen.scrollback() > 0 {
                format!("{} lines back", screen.scrollback())
            } else {
                term.status.clone()
            };
            console = console.child(
                label(state, GOLD, 12.)
                    .absolute()
                    .right_2()
                    .bottom_2()
                    .bg(ui_rgb(PANEL))
                    .px_2()
                    .max_w_full()
                    .truncate(),
            )
        }
        let content = h_flex()
            .h(px(height.max(0.)))
            .child(console)
            .when_some(term.files.as_ref(), |el, files| {
                el.child(Self::file_panel(files, cx))
            });
        shell
            .when(!full, |d| d.child(grip))
            .child(toolbar)
            .child(content)
    }
}
const MONO: &str = if cfg!(target_arch = "wasm32") {
    "DejaVu Sans Mono"
} else {
    "monospace"
};

#[cfg(test)]
mod tests {
    use super::{Metrics, ScrollHandle, Terminal, Workspace, parent};

    #[test]
    fn closing_a_background_tab_keeps_input_on_the_active_guest() {
        let mut ws = Workspace {
            tabs: ["a", "b", "c"]
                .into_iter()
                .map(|id| Terminal {
                    id: id.into(),
                    connection: None,
                    parser: vt100::Parser::new(18, 90, 1000),
                    status: String::new(),
                    files: None,
                    selection: None,
                    surface: ScrollHandle::new(),
                    session_marker: std::rc::Rc::new(()),
                })
                .collect(),
            active: 1,
            ..Default::default()
        };
        ws.tabs[1].parser.process(b"unfinished");
        ws.toggle_size();
        ws.close(0);
        assert_eq!(ws.tabs[ws.active].id, "b");
        assert_eq!(ws.tabs[ws.active].parser.screen().contents(), "unfinished");
        ws.close(0);
        assert_eq!(ws.tabs[ws.active].id, "c");
        assert!(ws.maximized());
        ws.close(0);
        assert!(ws.tabs.is_empty());
        assert!(!ws.maximized());
    }
    #[test]
    fn resizing_fits_the_visible_grid_and_stays_within_pty_bounds() {
        let dimensions = |width, height| Metrics::new(0).dimensions(width, height);
        assert!(dimensions(-30., 0.).valid());
        assert!(dimensions(8000., 4000.).valid());
        let initial = dimensions(1000., 288.);
        let resized = dimensions(690., 352.);
        let enlarged = Metrics::new(6).dimensions(1000., 288.);
        assert!(enlarged.cols < initial.cols && enlarged.rows < initial.rows);
        assert!(resized.cols < initial.cols);
        assert_eq!(resized.rows, 17);
        assert_eq!(parent("/work/readme"), "/work");
        assert_eq!(parent("/work"), "/");
        assert_eq!(parent("/"), "/");
    }
}
