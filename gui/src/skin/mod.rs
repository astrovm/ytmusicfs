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
use std::path::Path;
use std::sync::{Arc, LazyLock};

use canvas::{Canvas, Color, Rect, rgb};
use sprites::{LETTER_HEIGHT, LETTER_WIDTH, SHEETS, Sheet, Sprite};

/// Made by `scripts/default-skin.py`.
const USUAL: &[u8] = include_bytes!("../../assets/default.wsz");

/// No picture or text of a skin needs more than this.
const LARGEST_FILE: u64 = 16 * 1024 * 1024;
/// A skin has about 40 files.
const MOST_FILES: usize = 2000;

pub const COLORS: usize = 24;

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

type Polygon = Vec<(f32, f32)>;

pub struct Skin {
    sheets: Vec<Canvas>,
    /// The digits come from `nums_ex`, which has a minus sign of its own.
    pub has_minus: bool,
    /// The background, the points on it, the spectrum from top to bottom, the wave from the
    /// middle to the edge, and the peaks.
    pub colors: [Color; COLORS],
    pub list: ListStyle,
    shapes: HashMap<&'static str, Vec<Polygon>>,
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
        let text = |name| {
            files
                .get(name)
                .map(|file| String::from_utf8_lossy(file).into_owned())
        };
        Self {
            sheets: sheets.into(),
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

    /// The color of one pixel of a sprite.
    #[must_use]
    pub fn color(&self, sprite: Sprite, x: i32, y: i32) -> Option<Color> {
        self.sheet(sprite.sheet)
            .get(sprite.place.x + x, sprite.place.y + y)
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

    /// Cuts a window into its shape. One that would hide everything is ignored.
    pub fn cut(&self, canvas: &mut Canvas, shape: Shape) {
        let name = SHAPES[shape as usize].1;
        if let Some(polygons) = self.shapes.get(name) {
            let mut cut = canvas.clone();
            cut.cut(polygons);
            if !cut.is_clear() {
                *canvas = cut;
            }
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

/// Reads `region.txt`: how many corners each polygon has, and all corners.
fn shapes(text: &str) -> HashMap<&'static str, Vec<Polygon>> {
    let shape = |(_, name)| {
        let values = section(text, name);
        let numbers = |name| -> Vec<f32> {
            let parts = values.get(name).map(String::as_str).unwrap_or_default();
            let parts = parts.split(|letter: char| letter == ',' || letter.is_whitespace());
            parts.filter_map(|part| part.parse().ok()).collect()
        };
        let places = numbers("pointlist");
        let (places, _) = places.as_chunks();
        let mut corners = places.iter().map(|[x, y]| (*x, *y));
        let counts = numbers("numpoints").into_iter();
        let polygons: Vec<Polygon> = counts
            .map(|count| corners.by_ref().take(count as usize).collect())
            .collect();
        (name, polygons)
    };
    let shapes = SHAPES.into_iter().map(shape);
    shapes
        .filter(|(_, polygons)| !polygons.is_empty())
        .collect()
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
