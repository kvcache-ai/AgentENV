// Unit tests exercise the browser logic without starting the renderer.
#![cfg(any(test, target_arch = "wasm32"))]
#![cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]

extern crate gpui_kit as gpui;
#[cfg(target_arch = "wasm32")]
#[path = "../../aenv-cli/src/dashboard/api.rs"]
mod api;
#[cfg(not(target_arch = "wasm32"))]
use aenv_cli::dashboard::api;
mod session;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
mod ui;

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen::prelude::wasm_bindgen(start)]
pub fn start() {
    #[wasm_bindgen::prelude::wasm_bindgen]
    extern "C" {
        #[wasm_bindgen::prelude::wasm_bindgen(js_name=aenvCredential)]
        fn credential() -> String;
    }
    let loc = web_sys::window().unwrap().location();
    ui::open(loc.host().unwrap(), credential());
}
