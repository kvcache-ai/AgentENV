use super::{
    FontStyle, FontWeight, HighlightStyle, MINT, StyledText, TEXT, UnderlineStyle, px, rgb,
};
use std::ops::Range;
use vt100::{Color, Screen};

pub(super) const BACKGROUND: u32 = 0x111216;

// The first 16 colors are theme dependent. The rest follow the xterm palette.
const ANSI: [u32; 16] = [
    0x24262e, 0xf78b89, 0x82d8a3, 0xeac384, 0x91b8f5, 0xc6a1ec, 0x7cd0d9, 0xd0d2dc, 0x9294a3,
    0xff9c96, 0x93f4b4, 0xffdf94, 0x9bcaff, 0xe1baff, 0x94f4ff, 0xffffff,
];

fn color(value: Color, default: u32) -> u32 {
    match value {
        Color::Default => default,
        Color::Idx(i @ 0..=15) => ANSI[i as usize],
        Color::Idx(i @ 16..=231) => {
            let i = usize::from(i - 16);
            let levels = [0, 95, 135, 175, 215, 255];
            levels[i / 36] << 16 | levels[i / 6 % 6] << 8 | levels[i % 6]
        }
        Color::Idx(i) => (8 + u32::from(i - 232) * 10) * 0x010101,
        Color::Rgb(r, g, b) => u32::from_be_bytes([0, r, g, b]),
    }
}

fn style(cell: &vt100::Cell, cursor: bool) -> HighlightStyle {
    let mut fg = color(cell.fgcolor(), TEXT);
    let mut bg = color(cell.bgcolor(), BACKGROUND);
    if cell.inverse() {
        std::mem::swap(&mut fg, &mut bg);
    }
    if cursor {
        fg = BACKGROUND;
        bg = MINT;
    }
    HighlightStyle {
        color: Some(rgb(fg).into()),
        background_color: (bg != BACKGROUND).then(|| rgb(bg).into()),
        font_weight: cell.bold().then_some(FontWeight::BOLD),
        font_style: cell.italic().then_some(FontStyle::Italic),
        underline: cell.underline().then(|| UnderlineStyle {
            thickness: px(1.),
            ..Default::default()
        }),
        fade_out: (cell.dim() && !cursor).then_some(0.22),
        ..Default::default()
    }
}

pub(super) type CellPos = (u16, u16);
#[derive(Clone, Copy)]
pub(super) struct Selection {
    pub start: CellPos,
    pub end: CellPos,
}
impl Selection {
    pub fn at(screen: &Screen, start: CellPos, clicks: usize) -> Self {
        let (y, x) = start;
        let (_, cols) = screen.size();
        if clicks >= 3 {
            return Self {
                start: (y, 0),
                end: (y, cols),
            };
        }
        if clicks == 2 && x < cols {
            let word = |col| {
                screen.cell(y, col).is_some_and(|cell| {
                    cell.is_wide_continuation()
                        || cell.contents().chars().any(|c| !c.is_whitespace())
                })
            };
            let mut left = x;
            let mut right = x;
            if word(x) {
                while left > 0 && word(left - 1) {
                    left -= 1;
                }
                while right < cols && word(right) {
                    right += 1;
                }
            }
            return Self {
                start: (y, left),
                end: (y, right),
            };
        }
        Self { start, end: start }
    }
    pub fn extend(selection: &mut Option<Self>, screen: &Screen, key: &str) -> bool {
        let (rows, cols) = screen.size();
        let (r, c) = screen.cursor_position();
        let anchor = (r, c.min(cols));
        let mut range = selection.unwrap_or(Self {
            start: anchor,
            end: anchor,
        });
        let (y, x) = range.end;
        let (row, mut col) = match key {
            "home" => (y, 0),
            "end" => (y, cols),
            "up" => (y.saturating_sub(1), x),
            "down" => ((y + 1).min(rows - 1), x),
            "left" if x == 0 && y > 0 => (y - 1, cols),
            "right" if x == cols && y + 1 < rows => (y + 1, 0),
            "left" => (y, x.saturating_sub(1)),
            "right" => (y, (x + 1).min(cols)),
            _ => return false,
        };
        if screen
            .cell(row, col)
            .is_some_and(|cell| cell.is_wide_continuation())
        {
            if key == "right" {
                col += 1
            } else {
                col = col.saturating_sub(1)
            }
        }
        range.end = (row, col);
        *selection = Some(range);
        true
    }
    fn bounds(self) -> (CellPos, CellPos) {
        (self.start.min(self.end), self.start.max(self.end))
    }
    pub fn text(self, screen: &Screen) -> String {
        let ((r, c), (y, x)) = self.bounds();
        screen.contents_between(r, c, y, x)
    }
}

#[derive(Default)]
struct Frame {
    text: String,
    spans: Vec<(Range<usize>, HighlightStyle)>,
}

impl Frame {
    fn from_screen(screen: &Screen, connected: bool, selection: Option<Selection>) -> Self {
        let bounds = selection.map(Selection::bounds);
        let (height, width) = screen.size();
        let (row, col) = screen.cursor_position();
        let cursor = (connected && !screen.hide_cursor() && screen.scrollback() == 0)
            .then_some((row, col.min(width.saturating_sub(1))));
        let mut frame = Self::default();
        for y in 0..height {
            if y > 0 {
                frame.text.push('\n');
            }
            let mut spaces = 0;
            for x in 0..width {
                let Some(cell) = screen.cell(y, x) else {
                    continue;
                };
                if cell.is_wide_continuation() {
                    continue;
                }
                let caret =
                    cursor == Some((y, x)) || (cell.is_wide() && cursor == Some((y, x + 1)));
                // Omit trailing unpainted cells but keep gaps and colored blanks.
                let selected = bounds.is_some_and(|(a, b)| a <= (y, x) && (y, x) < b);
                if !selected
                    && !caret
                    && !cell.has_contents()
                    && cell.bgcolor() == Color::Default
                    && !cell.inverse()
                    && !cell.underline()
                {
                    spaces += 1;
                    continue;
                }
                frame.text.extend(std::iter::repeat_n(' ', spaces));
                spaces = 0;
                let start = frame.text.len();
                if cell.has_contents() {
                    frame.text.push_str(cell.contents())
                } else {
                    frame.text.push(' ')
                }
                let end = frame.text.len();
                let mut highlight = style(cell, caret);
                if selected {
                    highlight.background_color = Some(rgb(0x255579).into());
                    highlight.color = Some(rgb(0xffffff).into());
                }
                // GPUI indexes UTF-8 bytes. One span can cover many terminal cells.
                if let Some((range, last)) = frame.spans.last_mut()
                    && range.end == start
                    && *last == highlight
                {
                    range.end = end;
                } else {
                    frame.spans.push((start..end, highlight));
                }
            }
        }
        frame
    }
}

pub(super) fn render(screen: &Screen, connected: bool, selection: Option<Selection>) -> StyledText {
    let frame = Frame::from_screen(screen, connected, selection);
    StyledText::new(frame.text).with_highlights(frame.spans)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keyboard_selection_moves_across_wide_characters_and_lines() {
        let mut parser = vt100::Parser::new(3, 20, 0);
        parser.process("alpha\r\nA界".as_bytes());
        let mut sel = None;
        let screen = parser.screen();
        Selection::extend(&mut sel, screen, "left");
        assert_eq!(sel.unwrap().text(screen), "界");
        Selection::extend(&mut sel, screen, "up");
        Selection::extend(&mut sel, screen, "home");
        assert_eq!(sel.unwrap().text(screen), "alpha\nA界");
    }
    #[test]
    fn mouse_selects_whole_words_and_rows() {
        let mut parser = vt100::Parser::new(2, 20, 0);
        parser.process("run sb-界 now".as_bytes());
        let screen = parser.screen();
        assert_eq!(Selection::at(screen, (0, 5), 2).text(screen), "sb-界");
        assert_eq!(
            Selection::at(screen, (0, 5), 3).text(screen),
            "run sb-界 now"
        );
    }

    #[test]
    fn reversed_selection_copies_unicode_and_hard_newlines() {
        let mut parser = vt100::Parser::new(3, 15, 0);
        parser.process("€abcd\r\nsecond".as_bytes());
        let sel = Selection {
            start: (1, 3),
            end: (0, 0),
        };
        assert_eq!(sel.text(parser.screen()), "€abcd\nsec");
    }

    #[test]
    fn sgr_colors_survive_utf8_and_reset() {
        let mut parser = vt100::Parser::new(1, 30, 0);
        parser.process("\x1b[31mé界\x1b[38;5;46;48;2;10;20;30mOK\x1b[0m!".as_bytes());
        let frame = Frame::from_screen(parser.screen(), false, None);
        assert_eq!(frame.text, "é界OK!");
        assert_eq!(frame.spans.len(), 3);
        let (range, highlight) = &frame.spans[1];
        assert_eq!(&frame.text[range.clone()], "OK");
        assert_eq!(highlight.color, Some(rgb(0x00ff00).into()));
        assert_eq!(highlight.background_color, Some(rgb(0x0a141e).into()));
        assert_eq!(frame.spans[0].1.color, Some(rgb(ANSI[1]).into()));
        assert_eq!(frame.spans[2].1.color, Some(rgb(TEXT).into()));
        assert_eq!(frame.spans[2].1.background_color, None);
    }

    #[test]
    fn cursor_preserves_text_and_scrollback_preserves_attributes() {
        let mut parser = vt100::Parser::new(1, 12, 5);
        parser.process(b"\x1b[7;4;94mA \x1b[0m\r\nabc\r");
        let frame = Frame::from_screen(parser.screen(), true, None);
        assert_eq!(frame.text, "abc");
        assert_eq!(frame.spans[0].1.background_color, Some(rgb(MINT).into()));
        parser.screen_mut().set_scrollback(1);
        let frame = Frame::from_screen(parser.screen(), true, None);
        assert_eq!(frame.text, "A ");
        assert_eq!(frame.spans.len(), 1);
        assert_eq!(
            frame.spans[0].1.background_color,
            Some(rgb(ANSI[12]).into())
        );
        assert!(frame.spans[0].1.underline.is_some());
    }
}
