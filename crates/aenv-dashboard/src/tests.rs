#[test]
fn terminal_keys_encode_control_bytes_and_escape_sequences() {
    for (key, expected) in [
        ("ctrl-c", "\x03"),
        ("enter", "\r"),
        ("tab", "\t"),
        ("shift-tab", "\x1b[Z"),
        ("up", "\x1b[A"),
        ("backspace", "\x7f"),
    ] {
        let key = gpui::Keystroke::parse(key).unwrap();
        assert_eq!(crate::session::key(&key), expected.as_bytes());
    }
}
