use super::*;
use std::collections::BTreeMap;

// Only the dashboard's local display labels are persisted. The ID and original
// name on the wire remain the ones used for every operation.
#[derive(Default)]
pub(super) struct Names {
    endpoint: String,
    labels: BTreeMap<String, String>,
}
fn storage() -> Result<web_sys::Storage, ()> {
    web_sys::window()
        .ok_or(())?
        .local_storage()
        .map_err(|_| ())?
        .ok_or(())
}

fn load_labels(endpoint: &str) -> Result<BTreeMap<String, String>, ()> {
    let raw = storage()?
        .get_item(&format!("aenv.dashboard.names.{endpoint}"))
        .map_err(|_| ())?;
    raw.map(|data| serde_json::from_str(&data))
        .transpose()
        .map_err(|_| ())
        .map(Option::unwrap_or_default)
}

fn save_labels(endpoint: &str, labels: &BTreeMap<String, String>) -> Result<(), ()> {
    let data = serde_json::to_string(labels).map_err(|_| ())?;
    storage()?
        .set_item(&format!("aenv.dashboard.names.{endpoint}"), &data)
        .map_err(|_| ())
}

impl Names {
    pub(super) fn apply(&mut self, page: Page, reply: &mut Reply) {
        if page != Page::Sandboxes {
            return;
        }
        if self.endpoint != reply.endpoint {
            self.endpoint.clone_from(&reply.endpoint);
            self.labels.clear();
        }
        if let Ok(labels) = load_labels(&self.endpoint) {
            self.labels = labels;
        }
        for row in &mut reply.rows {
            self.decorate(page, row);
        }
    }

    fn decorate(&self, page: Page, row: &mut Value) {
        let value = self.get(page, id(page, row));
        if let Some(row) = row.as_object_mut() {
            if let Some(value) = value {
                row.insert("_displayName".into(), Value::String(value.into()));
            } else {
                row.remove("_displayName");
            }
        }
    }

    pub(super) fn get(&self, page: Page, key: &str) -> Option<&str> {
        self.labels
            .get(&format!("{}:{key}", page.key()))
            .map(String::as_str)
    }

    fn set(&mut self, page: Page, key: &str, name: Option<String>) -> Result<(), ()> {
        let mut labels = load_labels(&self.endpoint)?;
        let k = format!("{}:{key}", page.key());
        if let Some(name) = name {
            labels.insert(k, name);
        } else {
            labels.remove(&k);
        }
        save_labels(&self.endpoint, &labels)?;
        self.labels = labels;
        Ok(())
    }
}

pub(super) struct Rename {
    pub key: String,
    input: Entity<InputState>,
    error: Option<&'static str>,
}

fn validate(value: &str) -> Result<String, &'static str> {
    let value = value.trim();
    if value.is_empty() {
        return Err("Enter a name");
    }
    if value.chars().any(char::is_control) {
        return Err("Use a single line");
    }
    if value.chars().count() > 128 {
        return Err("Use at most 128 characters");
    }
    Ok(value.to_owned())
}

impl Dashboard {
    pub(super) fn begin_rename(&mut self, key: String, w: &mut Window, cx: &mut Context<Self>) {
        if self.page != Page::Sandboxes || key.is_empty() {
            return;
        }
        let Some(row) = self.row(&key) else { return };
        let current = name(self.page, row);
        self.menu = None;
        self.detail = None;
        self.inventory.cursor = Some(key.clone());
        let input = cx.new(|cx| InputState::new(w, cx).default_value(current));
        input.update(cx, |state, cx| {
            state.focus(w, cx);
            state.select_all(w, cx);
        });
        self.rename = Some(Rename {
            key,
            input,
            error: None,
        });
        cx.notify();
    }

    fn save_rename(&mut self, reset: bool, w: &mut Window, cx: &mut Context<Self>) {
        let Some(editor) = &mut self.rename else {
            return;
        };
        let key = editor.key.clone();
        let value = if reset {
            None
        } else {
            match validate(&editor.input.read(cx).value()) {
                Ok(name) => Some(name),
                Err(message) => {
                    editor.error = Some(message);
                    cx.notify();
                    return;
                }
            }
        };
        if self.names.set(self.page, &key, value).is_err() {
            editor.error = Some("Could not save locally");
            cx.notify();
            return;
        }
        if let Some(row) = self.data.rows.iter_mut().find(|r| id(self.page, r) == key) {
            self.names.decorate(self.page, row);
        }
        self.rename = None;
        self.nav.focus(w, cx);
        self.rebuild(cx);
        cx.notify();
    }

    pub(super) fn pencil(key: &str, cx: &Context<Self>) -> Stateful<Div> {
        let key = key.to_owned();
        tool("rename", "pencil")
            .size(px(24.))
            .on_click(cx.listener(move |s, _, w, cx| {
                cx.stop_propagation();
                s.begin_rename(key.clone(), w, cx)
            }))
    }

    pub(super) fn rename_field(&self, editor: &Rename, cx: &Context<Self>) -> Div {
        let clear = self.names.get(self.page, &editor.key).is_some();
        h_flex()
            .gap_2()
            .flex_1()
            .min_w_0()
            .child(icon("pencil", ACCENT, 16.))
            .child(label("Local name", DIM, 12.))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .max_w(px(380.))
                    .child(Input::new(&editor.input)),
            )
            .child(
                primary("save-name")
                    .child("Save")
                    .on_click(cx.listener(|s, _, w, cx| s.save_rename(false, w, cx))),
            )
            .child(
                button("cancel-name")
                    .child("Cancel")
                    .on_click(cx.listener(|s, _, w, cx| s.dismiss(w, cx))),
            )
            .when(clear, |d| {
                d.child(
                    button("reset-name")
                        .child("Reset")
                        .on_click(cx.listener(|s, _, w, cx| s.save_rename(true, w, cx))),
                )
            })
            .when_some(editor.error, |d, e| d.child(label(e, RED, 12.).truncate()))
    }

    pub(super) fn rename_key(&mut self, e: &KeyDownEvent, w: &mut Window, cx: &mut Context<Self>) {
        let Some(edit) = &self.rename else { return };
        if !edit.input.read(cx).focus_handle(cx).is_focused(w) {
            return;
        }
        match e.keystroke.key.as_str() {
            "enter" => self.save_rename(false, w, cx),
            "escape" => self.dismiss(w, cx),
            _ => return,
        }
        cx.stop_propagation();
        w.prevent_default();
    }
}
