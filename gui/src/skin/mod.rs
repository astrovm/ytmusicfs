//! Classic Winamp skins.
//!
//! A skin is a folder or ZIP file (`.wsz`) with pictures and a few text files. Whatever is
//! missing or broken in it comes from the skin of this app.

pub mod canvas;
pub mod sprites;

use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{Read, Seek};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use canvas::{Canvas, Color, Rect, rgb};
use sprites::{
    LETTER_HEIGHT, LETTER_WIDTH, LIST_BOTTOM, LIST_BOTTOM_LEFT, LIST_BOTTOM_RIGHT, LIST_CLOSE,
    LIST_LEFT, LIST_RIGHT, LIST_TOP, LIST_TOP_LEFT, LIST_TOP_RIGHT, PANEL_BOTTOM,
    PANEL_BOTTOM_LEFT, PANEL_BOTTOM_RIGHT, PANEL_CLOSE, PANEL_LAST_LEFT, PANEL_LAST_RIGHT,
    PANEL_LEFT, PANEL_LEFT_END, PANEL_LETTER_HEIGHT, PANEL_LETTERS, PANEL_LINE, PANEL_RIGHT,
    PANEL_RIGHT_END, PANEL_TITLE, PANEL_TOP_LEFT, PANEL_TOP_RIGHT, SHEETS, Sheet, Sprite,
};

/// Made by `scripts/default-skin.py`.
const USUAL: &[u8] = include_bytes!("../../assets/default.wsz");

/// No picture or text of a skin needs more than this.
const LARGEST_FILE: u64 = 4 * 1024 * 1024;
/// A skin has about 40 files.
const MOST_FILES: usize = 2000;

pub const COLORS: usize = 24;

/// The look of a version of Winamp.
///
/// These skins belong to the people who made them, so this program does not come with them. The
/// [Winamp Skin Museum](https://skins.webamp.org) has them.
#[derive(Debug, PartialEq, Eq)]
pub struct Original {
    /// The name of the skin, and also of its file.
    pub name: &'static str,
    /// What the museum calls it.
    pub id: &'static str,
    /// The SHA-256 of the file.
    pub checksum: &'static str,
}

/// The first one came with Winamp 2. Later ones did not come as classic skins, and others made these
/// classic versions of them.
pub const ORIGINALS: [Original; 4] = [
    Original {
        name: "Winamp 2",
        id: "5e4f10275dcb1fb211d4a8b4f1bda236",
        checksum: "0166fb878cd41de07e1cc51067525ccd3f055b94dc3c227d61124fe528788f6f",
    },
    Original {
        name: "Winamp3 Classified",
        id: "cd251187a5e6ff54ce938d26f1f2de02",
        checksum: "da7ac7a7acd3bf76842c86644e23c88cff74cd7fc8826563285ca7c082a01067",
    },
    Original {
        name: "Winamp5 Classified",
        id: "b0fb83cc20af3abe264291bb17fb2a13",
        checksum: "ad749cb68339f443537ce1167e69f9b4b6a28ba3d9690d02b6426175f8772976",
    },
    Original {
        name: "Bento Classified",
        id: "d6010aa35bed659bc1311820daa4b341",
        checksum: "5a526d01240d8a4c642bda901a86726c4ede19327582b8b0be6189747542ab67",
    },
];

impl Original {
    /// Its place in the folder with the skins.
    #[must_use]
    pub fn file(&self, folder: &Path) -> PathBuf {
        folder.join(format!("{}.wsz", self.name))
    }
}

/// The parts of `pledit.txt`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListStyle {
    pub usual: Color,
    pub playing: Color,
    pub background: Color,
    pub selected: Color,
    pub font: String,
}

/// The windows that can have another shape than a rectangle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Main,
    MainShade,
    Equalizer,
    EqualizerShade,
}

const SHAPES: [(Shape, &str); 4] = [
    (Shape::Main, "normal"),
    (Shape::MainShade, "windowshade"),
    (Shape::Equalizer, "equalizer"),
    (Shape::EqualizerShade, "equalizerws"),
];

/// How large the windows with a shape are.
const WIDTH: i32 = 275;
const HEIGHT: i32 = 116;
const SHADE_HEIGHT: i32 = 14;

pub struct Skin {
    sheets: Vec<Canvas>,
    /// The digits come from `nums_ex`, which has a minus sign of its own.
    pub has_minus: bool,
    /// The background, the points on it, the spectrum from top to bottom, the wave from the
    /// middle to the edge, and the peaks.
    pub colors: [Color; COLORS],
    pub list: ListStyle,
    /// What can be seen of the windows that have a shape.
    shapes: [Option<Canvas>; SHAPES.len()],
    /// Where the letters for the title of a panel are, without and with the keyboard.
    letters: [Vec<Rect>; 2],
}

static DEFAULT: LazyLock<Arc<Skin>> = LazyLock::new(|| {
    let files = zipped(std::io::Cursor::new(USUAL)).unwrap_or_default();
    Arc::new(Skin::new(&files, None))
});

impl Skin {
    /// The skin of this app.
    #[must_use]
    pub fn usual() -> Arc<Self> {
        Arc::clone(&DEFAULT)
    }

    /// Reads a skin from a folder or a ZIP file.
    pub fn load(path: &Path) -> Result<Arc<Self>, String> {
        let files = if path.is_dir() {
            folder(path)
        } else {
            let file = File::open(path);
            let file = file.map_err(|error| format!("Cannot open this skin: {error}"))?;
            zipped(file)
        };
        let files = files.ok_or("This is not a Winamp skin")?;
        if picture(&files, Sheet::Main).is_none() {
            return Err(if files.contains_key("skin.xml") {
                "This skin is for Winamp 3 or later. Only classic skins work here"
            } else {
                "This is not a Winamp skin"
            }
            .into());
        }
        Ok(Arc::new(Self::new(&files, Some(&DEFAULT))))
    }

    fn new(files: &Files, usual: Option<&Self>) -> Self {
        let missing =
            |sheet| usual.map_or_else(|| Canvas::new(0, 0), |usual| usual.sheet(sheet).clone());
        let sheets = SHEETS.map(|(sheet, _)| {
            picture(files, sheet).map_or_else(|| missing(sheet), |(_, picture)| picture)
        });
        let mut sheets = Vec::from(sheets);
        let has = |sheet| picture(files, sheet).is_some();
        if has(Sheet::List) && !has(Sheet::Panel) {
            // It is older than the panels. One of another skin would look strange.
            let [list, text] = [Sheet::List, Sheet::Text].map(|sheet| &sheets[sheet as usize]);
            sheets[Sheet::Panel as usize] = panel(list, text);
        }
        let text = |name| {
            files
                .get(name)
                .map(|file| String::from_utf8_lossy(file).into_owned())
        };
        Self {
            letters: PANEL_LETTERS.map(|row| letters(&sheets[Sheet::Panel as usize], row)),
            sheets,
            has_minus: picture(files, Sheet::Digits)
                .map_or_else(|| usual.is_none(), |(name, _)| name == "nums_ex"),
            colors: colors(&text("viscolor.txt").unwrap_or_default()),
            list: list_style(&text("pledit.txt").unwrap_or_default()),
            shapes: shapes(&text("region.txt").unwrap_or_default()),
        }
    }

    fn sheet(&self, sheet: Sheet) -> &Canvas {
        &self.sheets[sheet as usize]
    }

    /// The color where a row of a sprite begins.
    #[must_use]
    pub fn color(&self, sprite: Sprite, row: i32) -> Option<Color> {
        self.sheet(sprite.sheet)
            .get(sprite.place.x, sprite.place.y + row)
    }

    /// The color of the letters: the one that looks least like their background.
    #[must_use]
    pub fn text_color(&self) -> Color {
        let sheet = self.sheet(Sheet::Text);
        let behind = sheet.get(SPACE.0 * LETTER_WIDTH, 0).unwrap_or_default();
        let letters = (0..SPACE.0 * LETTER_WIDTH)
            .flat_map(|x| (0..LETTER_HEIGHT).filter_map(move |y| sheet.get(x, y)));
        let distance = |color: &Color| -> u32 {
            let parts = color.iter().zip(behind);
            parts
                .map(|(one, other)| u32::from(one.abs_diff(other)))
                .sum()
        };
        letters.max_by_key(distance).unwrap_or(self.list.usual)
    }

    pub fn draw(&self, canvas: &mut Canvas, sprite: Sprite, x: i32, y: i32) {
        canvas.draw(self.sheet(sprite.sheet), sprite.place, x, y);
    }

    /// Writes with the letters of the skin, as far as they fit in this width.
    pub fn write(&self, canvas: &mut Canvas, text: &str, x: i32, y: i32, width: i32) {
        for (index, letter) in text.chars().enumerate() {
            let start = index as i32 * LETTER_WIDTH;
            let (column, row) = place(letter).unwrap_or(SPACE);
            let part = Rect::new(
                column * LETTER_WIDTH,
                row * LETTER_HEIGHT,
                LETTER_WIDTH.min(width - start),
                LETTER_HEIGHT,
            );
            canvas.draw(self.sheet(Sheet::Text), part, x + start, y);
        }
    }

    /// The title of a panel, which can have the letters from A to Z.
    #[must_use]
    pub fn title(&self, text: &str, has_focus: bool) -> Canvas {
        let letters = &self.letters[usize::from(has_focus)];
        let find = |letter: u8| letters.get(usize::from(letter.wrapping_sub(b'A')));
        let parts: Vec<_> = text.bytes().filter_map(find).collect();
        let width = parts.iter().map(|part| part.width).sum();
        let mut title = Canvas::new(width, PANEL_LETTER_HEIGHT);
        let mut x = 0;
        for part in parts {
            title.draw(self.sheet(Sheet::Panel), *part, x, 0);
            x += part.width;
        }
        title
    }

    /// Cuts a window into its shape.
    pub fn cut(&self, canvas: &mut Canvas, shape: Shape) {
        if let Some(shape) = &self.shapes[shape as usize] {
            canvas.cut(shape);
        }
    }
}

/// Files by their name in small letters.
type Files = HashMap<String, Vec<u8>>;

/// Whether a skin can have a file with this name.
fn is_needed(name: &str) -> bool {
    match name.rsplit_once('.') {
        Some((name, "bmp" | "png")) => SHEETS.iter().any(|(_, names)| names.contains(&name)),
        _ => ["viscolor.txt", "pledit.txt", "region.txt", "skin.xml"].contains(&name),
    }
}

fn file_name(path: &OsStr) -> String {
    path.to_string_lossy().to_lowercase()
}

fn read(file: impl Read) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    let size = file.take(LARGEST_FILE).read_to_end(&mut bytes);
    size.is_ok().then_some(bytes)
}

fn folder(path: &Path) -> Option<Files> {
    let entries = path.read_dir().ok()?.flatten().take(MOST_FILES);
    let files = entries.filter_map(|entry| {
        let name = file_name(&entry.file_name());
        let is_file = entry.path().is_file() && is_needed(&name);
        Some((
            name,
            read(File::open(entry.path()).ok().filter(|_| is_file)?)?,
        ))
    });
    Some(files.collect())
}

/// Reads a ZIP file. Many skins have all their files in a folder.
fn zipped(file: impl Read + Seek) -> Option<Files> {
    let mut archive = zip::ZipArchive::new(file).ok()?;
    let mut files = Files::new();
    for index in 0..archive.len().min(MOST_FILES) {
        let Ok(entry) = archive.by_index(index) else {
            continue;
        };
        // Old programs wrote the paths of Windows.
        let path = String::from_utf8_lossy(entry.name_raw()).to_lowercase();
        let name = path
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or_default()
            .to_owned();
        if is_needed(&name) && !files.contains_key(&name) {
            files.extend(read(entry).map(|bytes| (name, bytes)));
        }
    }
    Some(files)
}

/// The first readable picture for a sheet, and its name.
fn picture(files: &Files, sheet: Sheet) -> Option<(&'static str, Canvas)> {
    let names = SHEETS[sheet as usize].1.iter();
    let mut pictures = names.flat_map(|name| {
        ["bmp", "png"].into_iter().filter_map(move |kind| {
            let file = files.get(&format!("{name}.{kind}"))?;
            Some((*name, Canvas::decode(file)?))
        })
    });
    pictures.next()
}

/// No letter in the title of a panel is wider.
const WIDEST: i32 = 20;

/// The letters for the title of a panel in this row. Each one ends where the color of the first
/// pixel is again.
fn letters(sheet: &Canvas, row: i32) -> Vec<Rect> {
    let between = sheet.get(0, row);
    let mut start = 1;
    let letters = ('A'..='Z').map(|_| {
        let end = (start..sheet.width()).find(|x| sheet.get(*x, row) == between);
        let end = end.unwrap_or(sheet.width()).max(start);
        // Without letters, there is only one color, or all of them.
        let width = if end - start > WIDEST { 0 } else { end - start };
        let letter = Rect::new(start, row, width, PANEL_LETTER_HEIGHT);
        start = end + 1;
        letter
    });
    letters.collect()
}

/// Makes the frame of a panel from the parts of the playlist, which has the same measures.
fn panel(list: &Canvas, text: &Canvas) -> Canvas {
    /// No skin has this color between its letters.
    const BETWEEN: Color = [3, 2, 1, 255];
    let mut panel = Canvas::new(194, 109);
    for (focus, letters) in PANEL_LETTERS.into_iter().enumerate() {
        let line = LIST_TOP[focus].place;
        for part in [PANEL_LINE, PANEL_LEFT_END, PANEL_TITLE, PANEL_RIGHT_END] {
            let place = part[focus].place;
            panel.draw(list, line, place.x, place.y);
        }
        let corner = PANEL_TOP_LEFT[focus].place;
        panel.draw(list, LIST_TOP_LEFT[focus].place, corner.x, corner.y);
        let corner = PANEL_TOP_RIGHT[focus].place;
        panel.draw(list, LIST_TOP_RIGHT[focus].place, corner.x, corner.y);
        // A panel cannot be only its title, so nothing is where the button for that was.
        let button = Rect::new(line.x + 4, line.y, 9, 14);
        panel.draw(list, button, corner.x + 4, corner.y);
        // And nothing scrolls below it.
        let edge = Rect::new(line.x, line.y + 14, 25 - PANEL_RIGHT.place.width, 6);
        panel.draw(list, edge, corner.x, corner.y + 14);

        panel.fill(Rect::new(0, letters, panel.width(), 1), BETWEEN);
        for index in 0..26 {
            let x = 1 + index * (LETTER_WIDTH + 1);
            let letter = Rect::new(index * LETTER_WIDTH, 0, LETTER_WIDTH, LETTER_HEIGHT);
            panel.draw(text, letter, x, letters);
            let last = Rect::new(letter.x, LETTER_HEIGHT - 1, LETTER_WIDTH, 1);
            panel.draw(text, last, x, letters + LETTER_HEIGHT);
        }
    }
    let (left, right) = (LIST_LEFT.place, LIST_RIGHT.place);
    for part in [PANEL_LEFT, PANEL_LAST_LEFT] {
        let Rect {
            x,
            y,
            width,
            height,
        } = part.place;
        panel.draw(list, Rect::new(left.x, left.y, width, height), x, y);
    }
    for part in [PANEL_RIGHT, PANEL_LAST_RIGHT] {
        let Rect {
            x,
            y,
            width,
            height,
        } = part.place;
        // The rest of it is where the playlist scrolls.
        panel.draw(
            list,
            Rect::new(right.right() - width, right.y, width, height),
            x,
            y,
        );
    }
    for (part, from, column) in [
        (PANEL_BOTTOM_LEFT, LIST_BOTTOM_LEFT, 0),
        (PANEL_BOTTOM, LIST_BOTTOM, 0),
        (PANEL_BOTTOM_RIGHT, LIST_BOTTOM_RIGHT, 25),
    ] {
        let (from, part) = (from.place, part.place);
        for row in 0..part.height {
            // Above these rows are the buttons of the playlist.
            let y = from.bottom() - (part.height - row).min(6);
            let from = Rect::new(from.x + column, y, part.width, 1);
            panel.draw(list, from, part.x, part.y + row);
        }
    }
    // The corner that shows where to pull.
    let (from, part) = (LIST_BOTTOM_RIGHT.place, PANEL_BOTTOM_RIGHT.place);
    let corner = Rect::new(from.right() - 12, from.bottom() - 12, 12, 12);
    panel.draw(list, corner, part.right() - 12, part.bottom() - 12);
    panel.draw(
        list,
        LIST_CLOSE.place,
        PANEL_CLOSE.place.x,
        PANEL_CLOSE.place.y,
    );
    panel
}

/// The colors of the spectrum analyzer that come with Winamp skins without their own.
const USUAL_COLORS: [Color; COLORS] = [
    rgb(0, 0, 0),
    rgb(24, 33, 41),
    rgb(239, 49, 16),
    rgb(206, 41, 16),
    rgb(214, 90, 0),
    rgb(214, 102, 0),
    rgb(214, 115, 0),
    rgb(198, 123, 8),
    rgb(222, 165, 24),
    rgb(214, 181, 33),
    rgb(189, 222, 41),
    rgb(148, 222, 33),
    rgb(41, 206, 16),
    rgb(50, 190, 16),
    rgb(57, 181, 16),
    rgb(49, 156, 8),
    rgb(41, 148, 0),
    rgb(24, 132, 8),
    rgb(255, 255, 255),
    rgb(214, 214, 222),
    rgb(181, 189, 189),
    rgb(160, 170, 175),
    rgb(148, 156, 165),
    rgb(150, 150, 150),
];

/// Reads `viscolor.txt`: "24,33,41, // comment" in each line.
fn colors(text: &str) -> [Color; COLORS] {
    let mut colors = USUAL_COLORS;
    let lines = text.lines().filter_map(|line| {
        let line = line.split("//").next().unwrap_or_default();
        let numbers = line.split(|letter: char| !letter.is_ascii_digit());
        let mut numbers = numbers.filter_map(|number| number.parse::<u8>().ok());
        Some(rgb(numbers.next()?, numbers.next()?, numbers.next()?))
    });
    for (color, line) in colors.iter_mut().zip(lines) {
        *color = line;
    }
    colors
}

/// The lines "name=value" below "[section]", in small letters. The first one of each name counts.
fn section(text: &str, section: &str) -> HashMap<String, String> {
    let mut values = HashMap::new();
    let mut is_inside = false;
    for line in text.lines() {
        let line = line.split(';').next().unwrap_or_default().trim();
        if let Some(name) = line.strip_prefix('[') {
            is_inside = name
                .trim_end_matches(']')
                .trim()
                .eq_ignore_ascii_case(section);
        } else if let Some((name, value)) = line.split_once('=').filter(|_| is_inside) {
            let name = name.trim().to_lowercase();
            values
                .entry(name)
                .or_insert_with(|| value.trim().to_owned());
        }
    }
    values
}

/// Reads "#RRGGBB", also without the "#".
fn hex(text: &str) -> Option<Color> {
    let digits = text.trim_start_matches('#').get(..6)?;
    let [_, red, green, blue] = u32::from_str_radix(digits, 16).ok()?.to_be_bytes();
    Some(rgb(red, green, blue))
}

fn list_style(text: &str) -> ListStyle {
    let values = section(text, "text");
    let color = |name, usual| {
        values
            .get(name)
            .and_then(|value| hex(value))
            .unwrap_or(usual)
    };
    ListStyle {
        usual: color("normal", rgb(0, 255, 0)),
        playing: color("current", rgb(255, 255, 255)),
        background: color("normalbg", rgb(0, 0, 0)),
        selected: color("selectedbg", rgb(0, 0, 198)),
        font: values
            .get("font")
            .cloned()
            .unwrap_or_else(|| "Arial".into()),
    }
}

/// Reads `region.txt`: how many corners each polygon has, and all corners. A shape that would
/// hide everything is ignored.
fn shapes(text: &str) -> [Option<Canvas>; SHAPES.len()] {
    SHAPES.map(|(shape, name)| {
        let values = section(text, name);
        let numbers = |name| -> Vec<i32> {
            let parts = values.get(name).map(String::as_str).unwrap_or_default();
            let parts = parts.split(|letter: char| letter == ',' || letter.is_whitespace());
            parts.filter_map(|part| part.parse().ok()).collect()
        };
        let places = numbers("pointlist");
        let (places, _) = places.as_chunks();
        let mut corners = places.iter().map(|[x, y]| (*x as f32, *y as f32));
        let polygons: Vec<_> = numbers("numpoints")
            .into_iter()
            .map(|count| {
                corners
                    .by_ref()
                    .take(usize::try_from(count).unwrap_or(0))
                    .collect()
            })
            .collect();
        let height = match shape {
            Shape::Main | Shape::Equalizer => HEIGHT,
            Shape::MainShade | Shape::EqualizerShade => SHADE_HEIGHT,
        };
        let shape = Canvas::shape(WIDTH, height, &polygons);
        (!shape.is_clear()).then_some(shape)
    })
}

const SPACE: (i32, i32) = (30, 0);

/// The column and row of a letter in the sheet with the text. Those with an accent look like the
/// ones without.
fn place(letter: char) -> Option<(i32, i32)> {
    const ROWS: [&str; 3] = [
        "abcdefghijklmnopqrstuvwxyz\"@   ",
        "0123456789….:()-'!_+\\/[]^&%,=$#",
        "åöä?*",
    ];
    let plain = match letter.to_lowercase().next().unwrap_or(letter) {
        'à' | 'á' | 'â' | 'ã' | 'ā' | 'ă' | 'ą' => 'a',
        'ç' | 'ć' | 'č' => 'c',
        'ď' | 'đ' | 'ð' => 'd',
        'è' | 'é' | 'ê' | 'ë' | 'ē' | 'ė' | 'ę' | 'ě' => 'e',
        'ğ' => 'g',
        'ì' | 'í' | 'î' | 'ï' | 'ī' | 'ı' => 'i',
        'ł' | 'ľ' => 'l',
        'ñ' | 'ń' | 'ň' => 'n',
        'ò' | 'ó' | 'ô' | 'õ' | 'ø' | 'ō' | 'ő' => 'o',
        'ř' => 'r',
        'ś' | 'š' | 'ş' | 'ș' => 's',
        'ť' | 'ţ' | 'ț' => 't',
        'ù' | 'ú' | 'û' | 'ü' | 'ū' | 'ů' | 'ű' => 'u',
        'ý' | 'ÿ' => 'y',
        'ź' | 'ż' | 'ž' => 'z',
        '<' | '{' => '[',
        '>' | '}' => ']',
        '‘' | '’' | '`' | '´' => '\'',
        '“' | '”' | '«' | '»' => '"',
        '–' | '—' | '·' | '•' | '~' => '-',
        '¡' | '|' => '!',
        '¿' => '?',
        ';' => ':',
        letter => letter,
    };
    let mut rows = (0..).zip(ROWS);
    rows.find_map(|(row, letters)| {
        let column = letters.chars().position(|letter| letter == plain)?;
        Some((if plain == ' ' { 30 } else { column as i32 }, row))
    })
}

/// Whether the letters of a skin are enough for this text.
#[must_use]
pub fn can_write(text: &str) -> bool {
    text.chars().all(|letter| place(letter).is_some())
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
impl Skin {
    /// The skin of this app without some of its files, or with others.
    fn changed(change: impl FnOnce(&mut Files)) -> Arc<Self> {
        let mut files = zipped(std::io::Cursor::new(USUAL)).unwrap();
        change(&mut files);
        Arc::new(Self::new(&files, Some(&DEFAULT)))
    }

    /// One from before there were panels.
    pub fn old() -> Arc<Self> {
        Self::changed(|files| {
            files.remove("gen.png").unwrap();
        })
    }

    /// One whose panels have these colors where their sides end.
    pub fn with_ends(left: Color, right: Color) -> Arc<Self> {
        let mut skin = Self::changed(|_| {});
        let new = Arc::get_mut(&mut skin).unwrap();
        for (part, color) in [(PANEL_LAST_LEFT, left), (PANEL_LAST_RIGHT, right)] {
            new.sheets[Sheet::Panel as usize].fill(part.place, color);
        }
        skin
    }

    /// One whose panels have no titles.
    pub fn without_letters() -> Arc<Self> {
        let mut skin = Self::changed(|_| {});
        let sheet = Sheet::Panel as usize;
        let new = Arc::get_mut(&mut skin).unwrap();
        new.sheets[sheet].fill(Rect::new(0, 88, 210, 21), rgb(1, 2, 3));
        new.letters = PANEL_LETTERS.map(|row| letters(&new.sheets[sheet], row));
        skin
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::canvas::tests::{BLUE, RED, encoded};
    use super::*;
    use image::ImageFormat::{Bmp, Png};
    use std::io::{Cursor, Write as _};
    use std::time::{Duration, Instant};
    use tempfile::TempDir;
    use zip::write::SimpleFileOptions;

    /// A picture with one color.
    fn plain(color: Color, width: i32, height: i32) -> Canvas {
        let mut canvas = Canvas::new(width, height);
        canvas.fill(Rect::new(0, 0, width, height), color);
        canvas
    }

    fn write_folder(files: &[(&str, &[u8])]) -> TempDir {
        let folder = tempfile::tempdir().unwrap();
        for (name, bytes) in files {
            std::fs::write(folder.path().join(name), bytes).unwrap();
        }
        folder
    }

    fn zip(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut archive = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for (name, bytes) in files {
            archive
                .start_file(*name, SimpleFileOptions::default())
                .unwrap();
            archive.write_all(bytes).unwrap();
        }
        archive.finish().unwrap().into_inner()
    }

    fn error(path: &Path) -> String {
        Skin::load(path).err().unwrap()
    }

    #[test]
    fn other_files_beside_a_skin_are_not_read() {
        let files = write_folder(&[("Main.bmp", b"1"), ("holiday.png", b"2")]);
        std::fs::create_dir(files.path().join("text.bmp")).unwrap();
        let found = folder(files.path()).unwrap();
        assert_eq!(found.keys().collect::<Vec<_>>(), ["main.bmp"]);
    }

    #[test]
    fn a_skin_is_a_folder_or_a_zip_file() {
        let main = encoded(&plain(RED, 275, 116), Bmp);
        let title = encoded(&plain(BLUE, 344, 87), Png);
        let folder = write_folder(&[
            ("MAIN.BMP", &main),
            ("TitleBar.png", &title),
            ("Viscolor.TXT", b"1,2,3"),
            ("Readme.txt", b"hello"),
        ]);
        std::fs::create_dir(folder.path().join("text.bmp")).unwrap();
        let archive = folder.path().join("skin.wsz");
        let files = [
            ("Some Skin\\main.bmp", main.as_slice()),
            ("Some Skin/TITLEBAR.PNG", &title),
            // Only the first one counts.
            ("other/main.bmp", &title),
            ("viscolor.txt", b"1,2,3"),
            ("readme.txt", b"hello"),
            // The last one is damaged.
            ("text.bmp", &title),
        ];
        let mut bytes = zip(&files);
        let start = b"PK\x03\x04";
        let last = bytes.windows(4).rposition(|part| part == start).unwrap();
        bytes[last] = 0;
        std::fs::write(&archive, bytes).unwrap();
        for path in [folder.path(), &archive] {
            let skin = Skin::load(path).unwrap();
            assert!(*skin.sheet(Sheet::Main) == plain(RED, 275, 116));
            assert!(*skin.sheet(Sheet::Title) == plain(BLUE, 344, 87));
            assert_eq!(skin.colors[0], rgb(1, 2, 3));
            // Whatever is missing comes from the skin of this app.
            let usual = Skin::usual();
            assert!(skin.sheet(Sheet::Text) == usual.sheet(Sheet::Text));
            assert!(!skin.has_minus);
        }
    }

    #[test]
    fn a_file_is_read_up_to_four_megabytes() {
        assert_eq!(read(std::io::repeat(1)).unwrap().len(), 4_194_304);
    }

    #[test]
    fn other_files_are_not_skins() {
        let not_a_skin = "This is not a Winamp skin";
        let folder = write_folder(&[("main.bmp", b"BM nonsense"), ("notes.zip", b"nonsense")]);
        assert_eq!(error(folder.path()), not_a_skin);
        assert_eq!(error(&folder.path().join("notes.zip")), not_a_skin);
        let missing = error(&folder.path().join("missing.wsz"));
        assert!(missing.starts_with("Cannot open this skin: "), "{missing}");
        let modern = write_folder(&[("skin.xml", b"<WinampAbstractionLayer/>")]);
        assert_eq!(
            error(modern.path()),
            "This skin is for Winamp 3 or later. Only classic skins work here"
        );
    }

    #[test]
    fn digits_can_come_with_a_minus() {
        let main = encoded(&plain(RED, 275, 116), Bmp);
        let digits = encoded(&plain(BLUE, 108, 13), Bmp);
        let has_minus = |names: &[&str]| {
            let mut files = vec![("main.bmp", main.as_slice())];
            files.extend(names.iter().map(|name| (*name, digits.as_slice())));
            Skin::load(write_folder(&files).path()).unwrap().has_minus
        };
        assert!(has_minus(&["nums_ex.bmp"]));
        assert!(has_minus(&["nums_ex.bmp", "numbers.bmp"]));
        assert!(!has_minus(&["numbers.bmp"]));
        assert!(Skin::usual().has_minus);
    }

    #[test]
    fn the_title_of_a_panel_has_letters_of_any_width() {
        let mut sheet = Canvas::new(80, 109);
        let [still, active] = PANEL_LETTERS;
        // Between the letters is red, and the row says how wide they are.
        for (row, widths) in [(active, [3, 0, 20, 21]), (still, [1, 1, 1, 1])] {
            sheet.fill(Rect::new(0, row, 80, 7), BLUE);
            let mut x = 0;
            for width in widths {
                sheet.fill(Rect::new(x, row, 1, 1), RED);
                x += 1 + width;
            }
            sheet.fill(Rect::new(x, row, 1, 1), RED);
        }
        let main = encoded(&plain(RED, 275, 116), Bmp);
        let files = [
            ("main.bmp", main.as_slice()),
            ("gen.bmp", &encoded(&sheet, Bmp)),
        ];
        let skin = Skin::load(write_folder(&files).path()).unwrap();
        let width = |text, has_focus| skin.title(text, has_focus).width();
        assert_eq!(["A", "B", "C"].map(|text| width(text, true)), [3, 0, 20]);
        assert_eq!(width("ACA", true), 26);
        assert_eq!(width("ACA", false), 3);
        // Nothing is that wide, and the others are not there. Only capital letters are.
        assert_eq!(
            ["D", "E", "Z", "a", "@", "["].map(|text| width(text, true)),
            [0; 6]
        );
        assert!(skin.title("AC", true) == plain(BLUE, 23, 7));
        assert_eq!(skin.title("", true).width(), 0);
    }

    #[test]
    fn older_skins_get_a_panel_from_their_playlist() {
        let main = encoded(&plain(RED, 275, 116), Bmp);
        let list = encoded(&plain(BLUE, 280, 186), Bmp);
        let panel = encoded(&plain(RED, 194, 109), Bmp);
        let color = |files: &[(&str, &[u8])]| {
            let mut all = vec![("main.bmp", main.as_slice())];
            all.extend(files);
            let skin = Skin::load(write_folder(&all).path()).unwrap();
            skin.color(PANEL_LINE[1], 3)
        };
        assert_eq!(color(&[("pledit.bmp", &list)]), Some(BLUE));
        assert_eq!(
            color(&[("pledit.bmp", &list), ("gen.bmp", &panel)]),
            Some(RED)
        );
        // The playlist is that of this app too.
        assert_eq!(color(&[]), Skin::usual().color(PANEL_LINE[1], 3));
    }

    #[test]
    fn only_the_files_of_a_skin_are_read() {
        for name in [
            "main.bmp",
            "nums_ex.png",
            "pledit.txt",
            "region.txt",
            "skin.xml",
        ] {
            assert!(is_needed(name), "{name}");
        }
        for name in [
            "main.txt",
            "main",
            "readme.txt",
            "winamp.ini",
            "close.cur",
            "",
        ] {
            assert!(!is_needed(name), "{name}");
        }
    }

    #[test]
    fn colors_can_have_comments_and_gaps() {
        let text = "0,0,0, // background\n\n 24 , 33,41 // 9,9,9\nnonsense\n300,1,2,3\n1,2\n5 6 7";
        let colors = colors(text);
        assert_eq!(colors[0], rgb(0, 0, 0));
        assert_eq!(colors[1], rgb(24, 33, 41));
        assert_eq!(colors[2], rgb(1, 2, 3));
        assert_eq!(colors[3], rgb(5, 6, 7));
        assert_eq!(colors[4..], USUAL_COLORS[4..]);
        let many = "7,7,7\n".repeat(30);
        assert_eq!(super::colors(&many), [rgb(7, 7, 7); COLORS]);
    }

    #[test]
    fn the_playlist_has_its_own_colors() {
        let style = list_style(
            "Normal=#111111\n[ Text ]\nNormal = #00FF01 ; green\nCURRENT=0A0B0C\nnormal=#222222\n\
             NormalBG=#12\nSelectedBG=#zzzzzz\nFont=Tahoma\n[Other]\nNormalBG=#333333",
        );
        assert_eq!(
            style,
            ListStyle {
                usual: rgb(0, 255, 1),
                playing: rgb(10, 11, 12),
                background: rgb(0, 0, 0),
                selected: rgb(0, 0, 198),
                font: "Tahoma".into(),
            }
        );
        let usual = list_style("");
        assert_eq!(usual.usual, rgb(0, 255, 0));
        assert_eq!(usual.playing, rgb(255, 255, 255));
        assert_eq!(usual.font, "Arial");
    }

    #[test]
    fn windows_can_have_another_shape() {
        let text = "[Normal]\nNumPoints=4, 3\nPointList=0,0 2,0 2,2 0,2  4,0 6,0 6,2\n\
                    [Equalizer]\nNumPoints=3\nPointList=500,500, 501,500, 501,501\n\
                    [WindowShade]\nNumPoints=\n[EqualizerWS]\nPointList=1,1";
        let folder = write_folder(&[
            ("main.bmp", &encoded(&plain(RED, 275, 116), Bmp)),
            ("region.txt", text.as_bytes()),
        ]);
        let skin = Skin::load(folder.path()).unwrap();
        let count = |shape| {
            let mut canvas = plain(RED, 8, 3);
            skin.cut(&mut canvas, shape);
            let pixels = (0..3).flat_map(|y| (0..8).map(move |x| (x, y)));
            pixels
                .filter(|(x, y)| canvas.get(*x, *y) == Some(RED))
                .count()
        };
        assert_eq!(count(Shape::Main), 5);
        // This one would hide everything, and the others have no shape.
        for shape in [Shape::Equalizer, Shape::MainShade, Shape::EqualizerShade] {
            assert_eq!(count(shape), 24, "{shape:?}");
        }
    }

    #[test]
    fn a_shape_with_very_many_corners_does_not_stop_the_player() {
        let count = 100_000;
        let corners = "0,0 9,99 ".repeat(count / 2);
        let text = format!("[Normal]\nNumPoints={count}\nPointList={corners}");
        let started = Instant::now();
        let shape = &shapes(&text)[Shape::Main as usize];
        assert!(shape.is_none());
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn letters_with_accents_look_like_those_without() {
        for (letter, plain) in [
            ('Á', 'a'),
            ('ç', 'c'),
            ('đ', 'd'),
            ('É', 'e'),
            ('ğ', 'g'),
            ('í', 'i'),
            ('Ł', 'l'),
            ('Ñ', 'n'),
            ('ø', 'o'),
            ('ř', 'r'),
            ('š', 's'),
            ('ț', 't'),
            ('Ú', 'u'),
            ('ý', 'y'),
            ('ž', 'z'),
            ('{', '['),
            ('>', ']'),
            ('’', '\''),
            ('“', '"'),
            ('–', '-'),
            ('¡', '!'),
            ('¿', '?'),
            (';', ':'),
        ] {
            assert_eq!(place(letter), place(plain), "{letter}");
            assert!(place(letter).is_some(), "{letter}");
        }
        assert_eq!(place('a'), Some((0, 0)));
        assert_eq!(place(' '), Some(SPACE));
        assert_eq!(place('1'), Some((1, 1)));
        assert_eq!(place('Å'), Some((0, 2)));
        assert_eq!(place('夜'), None);
        assert!(can_write("Beyoncé: ¿Halo? (2008)"));
        assert!(!can_write("夜に駆ける"));
    }

    #[test]
    fn text_ends_where_its_place_ends() {
        let skin = Skin::usual();
        let write = |text, width| {
            let mut canvas = plain(RED, 40, LETTER_HEIGHT);
            skin.write(&mut canvas, text, 5, 0, width);
            let is_free = |x| (0..LETTER_HEIGHT).all(|y| canvas.get(x, y) == Some(RED));
            (0..40).filter(|x| !is_free(*x)).collect::<Vec<_>>()
        };
        assert_eq!(write("ab", 30), (5..15).collect::<Vec<_>>());
        assert_eq!(write("abcdef", 12), (5..17).collect::<Vec<_>>());
        assert!(write("", 30).is_empty());
        // What it cannot write is a gap.
        assert_eq!(write("a夜", 30), (5..15).collect::<Vec<_>>());
    }

    #[test]
    fn text_has_the_color_that_can_be_read_best() {
        let mut text = plain(rgb(10, 10, 10), 155, 18);
        text.set(3, 2, rgb(40, 40, 40));
        text.set(35, 0, rgb(0, 150, 0));
        text.set(60, 4, rgb(0, 200, 0));
        text.set(6, 0, rgb(0, 190, 0));
        text.set(20, 7, rgb(255, 255, 255));
        let files = [
            ("main.bmp", encoded(&plain(RED, 275, 116), Bmp)),
            ("text.bmp", encoded(&text, Bmp)),
        ];
        let files = files
            .each_ref()
            .map(|(name, bytes)| (*name, bytes.as_slice()));
        let skin = Skin::load(write_folder(&files).path()).unwrap();
        assert_eq!(skin.text_color(), rgb(0, 200, 0));
        let nothing = Skin::new(&Files::new(), None);
        assert_eq!(nothing.text_color(), nothing.list.usual);
        assert_eq!(nothing.color(sprites::GRAPH_COLORS, 0), None);
    }

    /// Skins come from the internet, and nothing in them may stop the player.
    #[test]
    fn broken_skins_do_no_harm() {
        let mut random = 7_u64;
        let mut next = |end: usize| {
            random = random.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(11);
            (random >> 33) as usize % end
        };
        let text = "[normal]\nNumPoints=4,3\nPointList=0,0 2,0 2,2 0,2 -9e9,NaN inf,1\n\
                    [text]\nNormal=#00FF00\nFont=é;=[]\n24,33,41 // x\n";
        let main = encoded(&plain(BLUE, 30, 20), Bmp);
        let small = zip(&[("main.bmp", &main), ("region.txt", text.as_bytes())]);
        for source in [&small, &main, &text.as_bytes().to_vec(), &USUAL.to_vec()] {
            for _ in 0..300 {
                let mut broken = source.clone();
                for _ in 0..=next(8) {
                    let place = next(broken.len());
                    broken[place] = next(256) as u8;
                }
                broken.truncate(next(broken.len()) + 1);
                let mut files = zipped(Cursor::new(&broken)).unwrap_or_default();
                files.insert("main.bmp".into(), broken.clone());
                for name in ["region.txt", "pledit.txt", "viscolor.txt"] {
                    files.insert(name.into(), broken.clone());
                }
                let skin = Skin::new(&files, Some(&DEFAULT));
                for (shape, _) in SHAPES {
                    let mut canvas = plain(RED, WIDTH, HEIGHT);
                    skin.cut(&mut canvas, shape);
                    assert!(!canvas.is_clear());
                }
            }
        }
    }
}
