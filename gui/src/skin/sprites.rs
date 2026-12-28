//! Where everything is on the sheets of a skin.

use super::canvas::Rect;

/// The pictures of a skin, each with one or two names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sheet {
    Main,
    Title,
    Buttons,
    Digits,
    Text,
    State,
    Channels,
    Position,
    Volume,
    Balance,
    Switches,
    Equalizer,
    EqualizerShade,
    List,
    Panel,
}

/// The names of the files. The first one that a skin has is used.
pub const SHEETS: [(Sheet, &[&str]); 15] = [
    (Sheet::Main, &["main"]),
    (Sheet::Title, &["titlebar"]),
    (Sheet::Buttons, &["cbuttons"]),
    (Sheet::Digits, &["nums_ex", "numbers"]),
    (Sheet::Text, &["text"]),
    (Sheet::State, &["playpaus"]),
    (Sheet::Channels, &["monoster"]),
    (Sheet::Position, &["posbar"]),
    (Sheet::Volume, &["volume"]),
    (Sheet::Balance, &["balance", "volume"]),
    (Sheet::Switches, &["shufrep"]),
    (Sheet::Equalizer, &["eqmain"]),
    (Sheet::EqualizerShade, &["eq_ex"]),
    (Sheet::List, &["pledit"]),
    (Sheet::Panel, &["gen"]),
];

/// A part of a sheet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sprite {
    pub sheet: Sheet,
    pub place: Rect,
}

const fn sprite(sheet: Sheet, x: i32, y: i32, width: i32, height: i32) -> Sprite {
    Sprite {
        sheet,
        place: Rect::new(x, y, width, height),
    }
}

/// How something looks usually, and while the pointer holds it.
pub type Pair = [Sprite; 2];

/// Two sprites of the same size.
const fn pair(sheet: Sheet, size: (i32, i32), usual: (i32, i32), held: (i32, i32)) -> Pair {
    [
        sprite(sheet, usual.0, usual.1, size.0, size.1),
        sprite(sheet, held.0, held.1, size.0, size.1),
    ]
}

pub const MAIN: Sprite = sprite(Sheet::Main, 0, 0, 275, 116);
/// Without and with the keyboard.
pub const TITLE: Pair = pair(Sheet::Title, (275, 14), (27, 15), (27, 0));
pub const SHADE: Pair = pair(Sheet::Title, (275, 14), (27, 42), (27, 29));

const SMALL: (i32, i32) = (9, 9);
pub const OPTIONS: Pair = pair(Sheet::Title, SMALL, (0, 0), (0, 9));
pub const MINIMIZE: Pair = pair(Sheet::Title, SMALL, (9, 0), (9, 9));
pub const CLOSE: Pair = pair(Sheet::Title, SMALL, (18, 0), (18, 9));
pub const TO_SHADE: Pair = pair(Sheet::Title, SMALL, (0, 18), (9, 18));
pub const FROM_SHADE: Pair = pair(Sheet::Title, SMALL, (0, 27), (9, 27));

/// The letters O A I D V, and each one while the pointer holds it.
pub const LETTERS: Sprite = sprite(Sheet::Title, 304, 0, 8, 43);
pub const LETTER: [Sprite; 5] = [
    sprite(Sheet::Title, 304, 47, 8, 8),
    sprite(Sheet::Title, 312, 55, 8, 7),
    sprite(Sheet::Title, 320, 62, 8, 7),
    sprite(Sheet::Title, 328, 69, 8, 8),
    sprite(Sheet::Title, 336, 77, 8, 7),
];

/// The place in the song in a shaded window: its slider, and the knob on the left, in the middle
/// and on the right.
pub const SHADE_POSITION: Sprite = sprite(Sheet::Title, 0, 36, 17, 7);
pub const SHADE_KNOB: [Sprite; 3] = [
    sprite(Sheet::Title, 17, 36, 3, 7),
    sprite(Sheet::Title, 20, 36, 3, 7),
    sprite(Sheet::Title, 23, 36, 3, 7),
];

const BUTTON: (i32, i32) = (23, 18);
pub const PREVIOUS: Pair = pair(Sheet::Buttons, BUTTON, (0, 0), (0, 18));
pub const PLAY: Pair = pair(Sheet::Buttons, BUTTON, (23, 0), (23, 18));
pub const PAUSE: Pair = pair(Sheet::Buttons, BUTTON, (46, 0), (46, 18));
pub const STOP: Pair = pair(Sheet::Buttons, BUTTON, (69, 0), (69, 18));
pub const NEXT: Pair = pair(Sheet::Buttons, (22, 18), (92, 0), (92, 18));
pub const EJECT: Pair = pair(Sheet::Buttons, (22, 16), (114, 0), (114, 16));

pub const IS_PLAYING: Sprite = sprite(Sheet::State, 0, 0, 9, 9);
pub const IS_PAUSED: Sprite = sprite(Sheet::State, 9, 0, 9, 9);
pub const IS_STOPPED: Sprite = sprite(Sheet::State, 18, 0, 9, 9);
/// Beside [`IS_PLAYING`]: the sound arrives in time, or it does not.
pub const IS_FAST: Sprite = sprite(Sheet::State, 36, 0, 3, 9);
pub const IS_SLOW: Sprite = sprite(Sheet::State, 39, 0, 3, 9);

/// While they are off and on.
pub const MONO: Pair = pair(Sheet::Channels, (27, 12), (29, 12), (29, 0));
pub const STEREO: Pair = pair(Sheet::Channels, (29, 12), (0, 12), (0, 0));

pub const POSITION: Sprite = sprite(Sheet::Position, 0, 0, 248, 10);
pub const POSITION_KNOB: Pair = pair(Sheet::Position, (29, 10), (248, 0), (278, 0));

/// There are 28 pictures of these sliders below each other, from empty to full.
pub const LEVELS: i32 = 28;
pub const LEVEL_HEIGHT: i32 = 15;
pub const VOLUME: Sprite = sprite(Sheet::Volume, 0, 0, 68, 13);
pub const VOLUME_KNOB: Pair = pair(Sheet::Volume, (14, 11), (15, 422), (0, 422));
pub const BALANCE: Sprite = sprite(Sheet::Balance, 9, 0, 38, 13);
pub const BALANCE_KNOB: Pair = pair(Sheet::Balance, (14, 11), (15, 422), (0, 422));

/// While they are off and on.
pub const REPEAT: [Pair; 2] = [
    pair(Sheet::Switches, (28, 15), (0, 0), (0, 15)),
    pair(Sheet::Switches, (28, 15), (0, 30), (0, 45)),
];
pub const SHUFFLE: [Pair; 2] = [
    pair(Sheet::Switches, (47, 15), (28, 0), (28, 15)),
    pair(Sheet::Switches, (47, 15), (28, 30), (28, 45)),
];
const SWITCH: (i32, i32) = (23, 12);
pub const SHOW_EQUALIZER: [Pair; 2] = [
    pair(Sheet::Switches, SWITCH, (0, 61), (46, 61)),
    pair(Sheet::Switches, SWITCH, (0, 73), (46, 73)),
];
pub const SHOW_LIST: [Pair; 2] = [
    pair(Sheet::Switches, SWITCH, (23, 61), (69, 61)),
    pair(Sheet::Switches, SWITCH, (23, 73), (69, 73)),
];

pub const DIGIT: Sprite = sprite(Sheet::Digits, 0, 0, 9, 13);
/// The minus sign of `nums_ex`, and the one that is a part of the 2 in `numbers`.
pub const MINUS: Sprite = sprite(Sheet::Digits, 99, 0, 9, 13);
pub const OLD_MINUS: Sprite = sprite(Sheet::Digits, 20, 6, 5, 1);

pub const LETTER_WIDTH: i32 = 5;
pub const LETTER_HEIGHT: i32 = 6;

pub const EQUALIZER: Sprite = sprite(Sheet::Equalizer, 0, 0, 275, 116);
pub const EQUALIZER_TITLE: Pair = pair(Sheet::Equalizer, (275, 14), (0, 149), (0, 134));
pub const EQUALIZER_CLOSE: Pair = pair(Sheet::Equalizer, SMALL, (0, 116), (0, 125));
/// While it is off and on.
pub const ON: [Pair; 2] = [
    pair(Sheet::Equalizer, (26, 12), (10, 119), (128, 119)),
    pair(Sheet::Equalizer, (26, 12), (69, 119), (187, 119)),
];
pub const AUTO: [Pair; 2] = [
    pair(Sheet::Equalizer, (32, 12), (36, 119), (154, 119)),
    pair(Sheet::Equalizer, (32, 12), (95, 119), (213, 119)),
];
pub const PRESETS: Pair = pair(Sheet::Equalizer, (44, 12), (224, 164), (224, 176));
/// There are two rows of 14 pictures, from all the way down to all the way up.
pub const BAND: Sprite = sprite(Sheet::Equalizer, 13, 164, 14, 63);
pub const BAND_STEP: (i32, i32) = (15, 65);
pub const BAND_KNOB: Pair = pair(Sheet::Equalizer, (11, 11), (0, 164), (0, 176));
pub const GRAPH: Sprite = sprite(Sheet::Equalizer, 0, 294, 113, 19);
/// One color for each row of the graph.
pub const GRAPH_COLORS: Sprite = sprite(Sheet::Equalizer, 115, 294, 1, 19);
pub const GRAPH_PREAMP: Sprite = sprite(Sheet::Equalizer, 0, 314, 113, 1);

pub const EQUALIZER_SHADE: Pair = pair(Sheet::EqualizerShade, (275, 14), (0, 15), (0, 0));
/// On the left, in the middle and on the right.
pub const SHADE_VOLUME: [Sprite; 3] = [
    sprite(Sheet::EqualizerShade, 1, 30, 3, 7),
    sprite(Sheet::EqualizerShade, 4, 30, 3, 7),
    sprite(Sheet::EqualizerShade, 7, 30, 3, 7),
];
pub const SHADE_BALANCE: [Sprite; 3] = [
    sprite(Sheet::EqualizerShade, 11, 30, 3, 7),
    sprite(Sheet::EqualizerShade, 14, 30, 3, 7),
    sprite(Sheet::EqualizerShade, 17, 30, 3, 7),
];
pub const EQUALIZER_TO_SHADE: Sprite = sprite(Sheet::EqualizerShade, 1, 38, 9, 9);
pub const EQUALIZER_FROM_SHADE: Sprite = sprite(Sheet::EqualizerShade, 1, 47, 9, 9);
pub const EQUALIZER_SHADE_CLOSE: Pair = pair(Sheet::EqualizerShade, SMALL, (11, 38), (11, 47));

/// The parts of the playlist, which can have any size. Those of the title come without and with
/// the keyboard.
pub const LIST_TILE: (i32, i32) = (25, 29);
pub const LIST_TOP_LEFT: Pair = pair(Sheet::List, (25, 20), (0, 21), (0, 0));
pub const LIST_TITLE: Pair = pair(Sheet::List, (100, 20), (26, 21), (26, 0));
pub const LIST_TOP: Pair = pair(Sheet::List, (25, 20), (127, 21), (127, 0));
pub const LIST_TOP_RIGHT: Pair = pair(Sheet::List, (25, 20), (153, 21), (153, 0));
pub const LIST_LEFT: Sprite = sprite(Sheet::List, 0, 42, 12, 29);
pub const LIST_RIGHT: Sprite = sprite(Sheet::List, 31, 42, 20, 29);
pub const LIST_BOTTOM_LEFT: Sprite = sprite(Sheet::List, 0, 72, 125, 38);
pub const LIST_BOTTOM: Sprite = sprite(Sheet::List, 179, 0, 25, 38);
pub const LIST_PICTURE: Sprite = sprite(Sheet::List, 205, 0, 75, 38);
pub const LIST_BOTTOM_RIGHT: Sprite = sprite(Sheet::List, 126, 72, 150, 38);
pub const LIST_KNOB: Pair = pair(Sheet::List, (8, 18), (52, 53), (61, 53));
pub const LIST_SHADE_LEFT: Sprite = sprite(Sheet::List, 72, 42, 25, 14);
pub const LIST_SHADE: Sprite = sprite(Sheet::List, 72, 57, 25, 14);
pub const LIST_SHADE_RIGHT: Pair = pair(Sheet::List, (50, 14), (99, 57), (99, 42));
pub const LIST_CLOSE: Sprite = sprite(Sheet::List, 52, 42, 9, 9);
pub const LIST_TO_SHADE: Sprite = sprite(Sheet::List, 62, 42, 9, 9);
pub const LIST_FROM_SHADE: Sprite = sprite(Sheet::List, 150, 42, 9, 9);

/// The parts of a panel with any size, which later versions of Winamp have. The title is between
/// two ends, and the lines beside it can have any length.
pub const PANEL_TOP_LEFT: Pair = pair(Sheet::Panel, (25, 20), (0, 21), (0, 0));
pub const PANEL_LINE: Pair = pair(Sheet::Panel, (25, 20), (104, 21), (104, 0));
pub const PANEL_LEFT_END: Pair = pair(Sheet::Panel, (25, 20), (26, 21), (26, 0));
pub const PANEL_TITLE: Pair = pair(Sheet::Panel, (25, 20), (52, 21), (52, 0));
pub const PANEL_RIGHT_END: Pair = pair(Sheet::Panel, (25, 20), (78, 21), (78, 0));
pub const PANEL_TOP_RIGHT: Pair = pair(Sheet::Panel, (25, 20), (130, 21), (130, 0));
pub const PANEL_LEFT: Sprite = sprite(Sheet::Panel, 127, 42, 11, 29);
pub const PANEL_RIGHT: Sprite = sprite(Sheet::Panel, 139, 42, 8, 29);
/// The last parts of the sides above the bottom.
pub const PANEL_LAST_LEFT: Sprite = sprite(Sheet::Panel, 158, 42, 11, 24);
pub const PANEL_LAST_RIGHT: Sprite = sprite(Sheet::Panel, 170, 42, 8, 24);
pub const PANEL_BOTTOM_LEFT: Sprite = sprite(Sheet::Panel, 0, 42, 125, 14);
pub const PANEL_BOTTOM: Sprite = sprite(Sheet::Panel, 127, 72, 25, 14);
pub const PANEL_BOTTOM_RIGHT: Sprite = sprite(Sheet::Panel, 0, 57, 125, 14);
pub const PANEL_CLOSE: Sprite = sprite(Sheet::Panel, 148, 42, 9, 9);
/// The letters of the title without and with the keyboard, from A to Z. They have any width, and
/// one pixel between them.
pub const PANEL_LETTERS: [i32; 2] = [96, 88];
pub const PANEL_LETTER_HEIGHT: i32 = 7;

/// The buttons that open from the bottom of the playlist, from top to bottom, and the bar on
/// their left.
pub struct Drawer {
    pub buttons: &'static [Pair],
    pub bar: Sprite,
}

const ENTRY: (i32, i32) = (22, 18);
const fn entry(x: i32, y: i32) -> Pair {
    pair(Sheet::List, ENTRY, (x, y), (x + 23, y))
}

pub const ADD: Drawer = Drawer {
    buttons: &[entry(0, 111), entry(0, 130), entry(0, 149)],
    bar: sprite(Sheet::List, 48, 111, 3, 54),
};
pub const REMOVE: Drawer = Drawer {
    buttons: &[
        entry(54, 168),
        entry(54, 111),
        entry(54, 130),
        entry(54, 149),
    ],
    bar: sprite(Sheet::List, 100, 111, 3, 72),
};
pub const SELECT: Drawer = Drawer {
    buttons: &[entry(104, 111), entry(104, 130), entry(104, 149)],
    bar: sprite(Sheet::List, 150, 111, 3, 54),
};
pub const MISC: Drawer = Drawer {
    buttons: &[entry(154, 111), entry(154, 130), entry(154, 149)],
    bar: sprite(Sheet::List, 200, 111, 3, 54),
};
pub const FILES: Drawer = Drawer {
    buttons: &[entry(204, 111), entry(204, 130), entry(204, 149)],
    bar: sprite(Sheet::List, 250, 111, 3, 54),
};

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    #[test]
    fn places_are_written_in_the_order_of_the_sheets() {
        let first = sprite(Sheet::List, 1, 2, 3, 4);
        assert_eq!(first.sheet, Sheet::List);
        assert_eq!(first.place, Rect::new(1, 2, 3, 4));
        let [usual, held] = pair(Sheet::List, (3, 4), (1, 2), (5, 6));
        assert_eq!(usual, first);
        assert_eq!(held.place, Rect::new(5, 6, 3, 4));
        let places = entry(7, 8).map(|entry| entry.place);
        assert_eq!(places, [Rect::new(7, 8, 22, 18), Rect::new(30, 8, 22, 18)]);
    }
}
