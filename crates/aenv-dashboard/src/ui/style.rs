use super::*;

pub(super) const UI_FONT: &str = "Inter Variable";
pub(super) const ACCENT: u32 = 0xaeafff;
pub(super) const ACTIVE: u32 = 0x2a2a45;
pub(super) const FILL: u32 = 0x5754ce;
pub(super) const ON_FILL: u32 = 0xffffff;
pub(super) const BG: u32 = 0x121316;
pub(super) const PANEL: u32 = 0x1a1b20;
pub(super) const HOVER: u32 = 0x24262d;
pub(super) const LINE: u32 = 0x303138;
pub(super) const DIM: u32 = 0xa7a9b5;
pub(super) const TEXT: u32 = 0xe9eaf0;
pub(super) const MINT: u32 = 0x70d6a6;
pub(super) const GOLD: u32 = 0xebbc78;
pub(super) const RED: u32 = 0xff948f;
pub(super) const BLUE: u32 = 0x82b6eb;
pub(super) const LILAC: u32 = 0xb2a3eb;

// GPUI renders the dashboard on one foreground thread. Keep the terminal's
// ANSI and true-color output independent of the surrounding interface.
thread_local! {
    static LIGHT: std::cell::Cell<bool> = const {std::cell::Cell::new(false)};
}
pub(super) fn light_mode() -> bool {
    LIGHT.get()
}

#[wasm_bindgen::prelude::wasm_bindgen]
extern "C" {
    #[wasm_bindgen::prelude::wasm_bindgen(js_name=aenvLightMode)]
    fn saved_light_mode() -> bool;
    #[wasm_bindgen::prelude::wasm_bindgen(js_name=aenvSetLightMode)]
    fn save_light_mode(light: bool);
}
pub(super) fn init_theme(cx: &mut App) {
    let light = saved_light_mode();
    set_theme(light, cx);
}
fn set_theme(light: bool, cx: &mut App) {
    LIGHT.set(light);
    Theme::change(
        if light {
            ThemeMode::Light
        } else {
            ThemeMode::Dark
        },
        None,
        cx,
    );
    Theme::global_mut(cx).font_family = UI_FONT.into();
}
pub(super) fn toggle_theme(cx: &mut App) {
    let light = !light_mode();
    set_theme(light, cx);
    save_light_mode(light);
}

pub(super) fn ui_rgb(color: u32) -> Rgba {
    if !light_mode() {
        return rgb(color);
    }
    rgb(match color {
        ACCENT => 0x5145bd,
        ACTIVE => 0xebeafe,
        BG => 0xf8f9fb,
        PANEL => 0xffffff,
        HOVER => 0xf4f5f8,
        LINE => 0xe2e4ea,
        DIM => 0x606474,
        TEXT => 0x20222c,
        MINT => 0x10724f,
        GOLD => 0x8b550c,
        RED => 0xb62f40,
        BLUE => 0x155db0,
        LILAC => 0x6944b5,
        0x16171b | 0x222329 => 0xffffff,
        0x2c2e36 | 0x292b33 => 0xf5f6fa,
        0xffb4ae => 0x96283a,
        0x34353e | 0x34353d => 0xe9eaf0,
        0x60626e | 0x535561 => 0x96a6b9,
        0x9b9da8 => 0x475c76,
        0xc5c6cf => 0x494d5c,
        0x1c352d => 0xe4f6ee,
        0x362d20 => 0xfff2de,
        0x38222b => 0xffe5e9,
        0x1f2026 => 0xf7f8fa,
        0x27283b => 0xeeeffe,
        0x232432 => 0xf0f2fa,
        0x255579 => 0xb4dbff,
        other => other,
    })
}

pub(super) fn icon(kind: &str, color: u32, sz: f32) -> impl IntoElement + use<> {
    let path = match kind {
        "sun" => {
            "M16 12A4 4 0 1 1 8 12A4 4 0 1 1 16 12 M12 2V4 M12 20V22 M2 12H4 M20 12H22 M5 5L6.5 6.5 M17.5 17.5L19 19 M19 5L17.5 6.5 M6.5 17.5L5 19"
        }
        "moon" => "M20 14A9 9 0 1 1 10 3A8 8 0 0 0 20 14Z",
        "logs" => "M3 3H21V21H3Z M7 8H17 M7 12H17 M7 16H14",
        "pulse" => "M2 12H7L10 4 14 20 17 12H22",
        "back" => "M20 12H4 M11 5L4 12 11 19",
        "brand" => "M12 2L22 7 12 12 2 7Z M2 12L12 17 22 12 M2 17L12 22 22 17",
        "box" => "M12 2L21 7V17L12 22 3 17V7Z M3 7L12 12 21 7 M12 12V22 M7.5 4.5L16.5 9.5",
        "templates" => "M3 3H10V10H3Z M14 3H21V10H14Z M3 14H10V21H3Z M14 14H21V21H14Z",
        "snap" => "M3 11a9 9 0 1 1 2 7 M3 4V11H10 M12 7V12L16 14",
        "disk" => {
            "M3 6a9 3 0 1 0 18 0a9 3 0 1 0-18 0 M3 6V18a9 3 0 0 0 18 0V6 M3 12a9 3 0 0 0 18 0"
        }
        "node" => "M3 3H21V10H3Z M3 14H21V21H3Z M6 6.5H7 M6 17.5H7",
        "side" => "M2 4H22V20H2Z M9 4V20",
        "refresh" => "M21 4V10H15 M3 20V14H9 M21 10A9 9 0 0 0 5 6 M3 14A9 9 0 0 0 19 18",
        "folder" => "M2 6V19H22V7H11L9 4H2Z",
        "file" => "M5 2H14L19 7V22H5Z M14 2V8H19 M9 13H15 M9 17H14",
        "maximize" => "M4 9V4H9 M15 4H20V9 M20 15V20H15 M9 20H4V15",
        "dock" => "M3 4H21V20H3Z M3 13H21",
        "fold" => "M5 9L12 16 19 9",
        "unfold" => "M5 16L12 9 19 16",
        "terminal" => "M4 6L10 12 4 18 M12 18H21",
        "more" => "M5 12h.1 M12 12h.1 M19 12h.1",
        "add" => "M12 5V19 M5 12H19",
        "close" => "M5 5L19 19 M19 5L5 19",
        "check" => "M4 12L10 18 20 6",
        "search" => "M17 10a7 7 0 1 1-14 0a7 7 0 0 1 14 0 M15 15L21 21",
        "play" => "M6 4L20 12 6 20Z",
        "pause" => "M8 5V19 M16 5V19",
        "cpu" => {
            "M5 5H19V19H5Z M9 9H15V15H9Z M9 2V5 M15 2V5 M9 19V22 M15 19V22 M2 9H5 M19 9H22 M2 15H5 M19 15H22"
        }
        "memory" => {
            "M2 6H22V17H2Z M6 10V13 M10 10V13 M14 10V13 M18 10V13 M6 17V20 M12 17V20 M18 17V20"
        }
        "clock" => "M21 12a9 9 0 1 1-18 0a9 9 0 0 1 18 0 M12 7V12L15 14",
        "pencil" => "M4 16L16 4Q18 2 20 4T20 8L8 20L3 21Z M14 6L18 10",
        "copy" => "M9 9H21V21H9Z M5 15H3V3H15V5",
        "delete" => "M3 6H21 M9 6V3H15V6 M6 6L7 21H17L18 6 M10 10V17 M14 10V17",
        "info" => "M21 12a9 9 0 1 1-18 0a9 9 0 0 1 18 0 M12 11V16 M12 7V7.3",
        "keyboard" => "M2 5H22V19H2Z M6 9H6.5 M10 9H10.5 M14 9H14.5 M18 9H18.5 M8 14H16",
        "up" => "M6 12L12 6 18 12 M12 6V19",
        "down" => "M6 12L12 18 18 12 M12 5V18",
        "sort" => "M8 9L12 5 16 9 M8 15L12 19 16 15",
        _ => "M9 6L15 12 9 18",
    };
    let stroke = if kind == "more" {
        4.
    } else if kind == "brand" {
        2.4
    } else {
        1.75
    };
    let data = format!(
        r#"<svg xmlns="http://www.w3.org/2000/svg" width="24" height="24" viewBox="0 0 24 24"><path fill="none" stroke="black" stroke-width="{stroke}" stroke-linecap="round" stroke-linejoin="round" d="{path}"/></svg>"#
    );
    svg()
        .data(data.as_bytes())
        .size(px(sz))
        .flex_shrink_0()
        .text_color(ui_rgb(color))
}
pub(super) fn label(t: impl Into<SharedString>, color: u32, size: f32) -> Div {
    div()
        .text_size(px((size + 1.).clamp(12., 14.).max(size)))
        .text_color(ui_rgb(color))
        .whitespace_nowrap()
        .child(t.into())
}
pub(super) fn dot(color: u32) -> Div {
    div()
        .size(px(7.))
        .rounded_full()
        .bg(ui_rgb(color))
        .flex_shrink_0()
}
fn button_base(id: impl Into<ElementId>) -> Stateful<Div> {
    h_flex()
        .id(id)
        .cursor_pointer()
        .justify_center()
        .gap_2()
        .rounded_md()
        .flex_shrink_0()
        .h(px(33.))
        .px_3()
        .border_1()
        .border_color(ui_rgb(LINE))
        .bg(ui_rgb(0x222329))
        .text_size(px(14.))
        .font_weight(FontWeight::MEDIUM)
}
pub(super) fn button(id: impl Into<ElementId>) -> Stateful<Div> {
    button_base(id).hover(|d| d.bg(ui_rgb(0x2c2e36)))
}
pub(super) fn danger(id: impl Into<ElementId>) -> Stateful<Div> {
    button_base(id)
        .bg(ui_rgb(RED))
        .text_color(ui_rgb(BG))
        .hover(|d| d.bg(ui_rgb(0xffb4ae)))
}
pub(super) fn tool(id: impl Into<ElementId>, glyph: &str) -> Stateful<Div> {
    h_flex()
        .id(id)
        .cursor_pointer()
        .justify_center()
        .rounded_md()
        .size(px(30.))
        .flex_shrink_0()
        .hover(|d| d.bg(ui_rgb(0x34353e)))
        .child(icon(glyph, DIM, 17.))
}
pub(super) fn primary(id: impl Into<ElementId>) -> Stateful<Div> {
    button_base(id)
        .border_color(ui_rgb(FILL))
        .bg(ui_rgb(FILL))
        .text_color(ui_rgb(ON_FILL))
        .hover(|d| d.bg(ui_rgb(0x4946b9)))
}
pub(super) fn chip(
    id: impl Into<ElementId>,
    s: impl Into<SharedString>,
    active: bool,
) -> Stateful<Div> {
    (if active { primary(id) } else { button(id) }).child(s.into())
}
pub(super) fn check(id: impl Into<ElementId>, selected: bool) -> Stateful<Div> {
    h_flex().id(id).size(px(28.)).cursor_pointer().child(
        h_flex()
            .size(px(15.))
            .justify_center()
            .rounded(px(4.))
            .border_1()
            .border_color(ui_rgb(if selected { FILL } else { 0x60626e }))
            .when(selected, |d| {
                d.bg(ui_rgb(FILL)).child(icon("check", ON_FILL, 12.))
            }),
    )
}
pub(super) fn badge(state: &str) -> Div {
    let (fg, bg) = match state {
        "running" | "ready" | "distributed" => (MINT, 0x1c352d),
        "paused" | "building" | "draining" => (GOLD, 0x362d20),
        "error" | "unhealthy" => (RED, 0x38222b),
        _ => (DIM, LINE),
    };
    let mut title = state.to_string();
    if let Some(first) = title.get_mut(..1) {
        first.make_ascii_uppercase();
    }
    h_flex()
        .gap(px(6.))
        .rounded_full()
        .bg(ui_rgb(bg))
        .px_2()
        .h(px(23.))
        .child(dot(fg))
        .child(label(title, fg, 12.).font_weight(FontWeight::MEDIUM))
}
pub(super) fn bar(frac: f64, color: u32, width: f32) -> Div {
    div()
        .w(px(width))
        .h(px(5.))
        .bg(ui_rgb(0x34353e))
        .rounded_full()
        .child(
            div()
                .bg(ui_rgb(color))
                .h_full()
                .rounded_full()
                .w(relative(frac.clamp(0., 1.) as f32)),
        )
}
