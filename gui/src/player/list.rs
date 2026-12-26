//! The songs in the playlist window.

use std::hash::{BuildHasher as _, RandomState};

use crate::sound::music::Song;

/// A song in the list. The same song can be there more than once.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Entry {
    /// Stays the same when the list changes.
    pub id: u64,
    pub song: Song,
    pub is_selected: bool,
    /// The last try to play it failed.
    pub has_failed: bool,
    /// Its place in the shuffled order.
    chance: u64,
}

#[derive(Default)]
pub struct List {
    entries: Vec<Entry>,
    last: u64,
    /// The song that plays, or would play.
    current: Option<u64>,
    /// Where the current song was before someone removed it, also in the shuffled order.
    gap: usize,
    chance: u64,
    /// The last row that was chosen, where a range begins.
    pub row: usize,
    random: RandomState,
}

/// How a click changes the selection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Choice {
    Only,
    Toggle,
    Range,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    Title,
    Artist,
    Length,
    Reverse,
    Random,
}

impl List {
    #[must_use]
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn songs(&self) -> impl Iterator<Item = &Song> {
        self.entries.iter().map(|entry| &entry.song)
    }

    #[must_use]
    pub fn find(&self, id: u64) -> Option<&Entry> {
        self.entries.iter().find(|entry| entry.id == id)
    }

    /// The row of the current song.
    #[must_use]
    pub fn current(&self) -> Option<usize> {
        let current = self.current?;
        self.entries.iter().position(|entry| entry.id == current)
    }

    #[must_use]
    pub fn playing(&self) -> Option<&Entry> {
        self.entries.get(self.current()?)
    }

    pub fn set_current(&mut self, id: Option<u64>) {
        self.current = id;
    }

    /// Adds songs at the end. Returns the first one.
    pub fn add(&mut self, songs: impl IntoIterator<Item = Song>) -> Option<u64> {
        // A shuffled list does not go back to places before the current song.
        let start = self.playing().map_or(self.chance, |entry| entry.chance);
        let room = (u64::MAX - start).max(1);
        let first = self.last + 1;
        for song in songs {
            self.last += 1;
            self.entries.push(Entry {
                id: self.last,
                song,
                chance: start + self.random.hash_one(self.last) % room,
                ..Entry::default()
            });
        }
        (self.last >= first).then_some(first)
    }

    /// Shuffles again. This song comes first.
    pub fn shuffle(&mut self, first: Option<u64>) {
        self.random = RandomState::new();
        self.chance = 0;
        for entry in &mut self.entries {
            let is_first = Some(entry.id) == first;
            entry.chance = if is_first {
                0
            } else {
                self.random.hash_one(entry.id).max(1)
            };
        }
    }

    /// The song after the current one, or before it.
    #[must_use]
    pub fn neighbor(&self, forward: bool, shuffled: bool, repeats: bool) -> Option<u64> {
        let mut order: Vec<_> = self.entries.iter().collect();
        if shuffled {
            order.sort_by_key(|entry| entry.chance);
        }
        let current = order
            .iter()
            .position(|entry| Some(entry.id) == self.current);
        let gap = if shuffled {
            order.partition_point(|entry| entry.chance < self.chance)
        } else {
            self.gap
        };
        let next = match (current, forward) {
            (Some(place), true) => Some(place + 1),
            (Some(place), false) => place.checked_sub(1),
            (None, true) => Some(gap),
            (None, false) => gap.checked_sub(1),
        };
        let next = next.and_then(|next| order.get(next));
        let around = if forward { order.first() } else { order.last() };
        let next = next.or_else(|| around.filter(|_| repeats));
        next.map(|entry| entry.id)
    }

    /// Changes the selection with a click on a row.
    pub fn choose(&mut self, row: usize, choice: Choice) {
        let range = self.row.min(row)..=self.row.max(row);
        for (index, entry) in self.entries.iter_mut().enumerate() {
            entry.is_selected = match choice {
                Choice::Only => index == row,
                Choice::Toggle => entry.is_selected != (index == row),
                Choice::Range => range.contains(&index),
            };
        }
        if choice != Choice::Range {
            self.row = row;
        }
    }

    pub fn select(&mut self, is_selected: impl Fn(&Entry) -> bool) {
        for entry in &mut self.entries {
            entry.is_selected = is_selected(entry);
        }
    }

    pub fn selected(&self) -> impl Iterator<Item = &Entry> {
        self.entries.iter().filter(|entry| entry.is_selected)
    }

    pub fn set_failed(&mut self, id: u64, has_failed: bool) {
        for entry in self.entries.iter_mut().filter(|entry| entry.id == id) {
            entry.has_failed = has_failed;
        }
    }

    pub fn remove(&mut self, is_unwanted: impl Fn(&Entry) -> bool) {
        if let Some(current) = self.playing() {
            self.chance = current.chance;
        }
        let place = self.current().unwrap_or(self.gap);
        let before = self.entries.iter().take(place);
        self.gap = before.filter(|entry| !is_unwanted(entry)).count();
        self.entries.retain(|entry| !is_unwanted(entry));
        self.row = self.row.min(self.entries.len().saturating_sub(1));
    }

    /// Keeps the first of each song.
    pub fn remove_repeated(&mut self) {
        let mut seen = std::collections::HashSet::new();
        let songs = self.entries.iter();
        let repeated = songs.filter(|entry| !seen.insert(entry.song.id.clone()));
        let repeated: std::collections::HashSet<_> = repeated.map(|entry| entry.id).collect();
        self.remove(|entry| repeated.contains(&entry.id));
    }

    pub fn sort(&mut self, order: Order) {
        let small = |text: &str| text.to_lowercase();
        match order {
            Order::Title => self.entries.sort_by_key(|entry| small(&entry.song.title)),
            Order::Artist => self
                .entries
                .sort_by_key(|entry| small(entry.song.artist.as_deref().unwrap_or_default())),
            Order::Length => self.entries.sort_by_key(|entry| entry.song.seconds),
            Order::Reverse => self.entries.reverse(),
            Order::Random => {
                self.shuffle(None);
                self.entries.sort_by_key(|entry| entry.chance);
                // The current song can be anywhere now, and all others still come after it.
                self.shuffle(self.current);
            }
        }
    }

    /// Moves the selected songs one row. Returns whether there was room.
    pub fn shift(&mut self, down: bool) -> bool {
        let edge = if down {
            self.entries.last()
        } else {
            self.entries.first()
        };
        if edge.is_none_or(|entry| entry.is_selected) {
            return false;
        }
        let count = self.entries.len();
        for step in 1..count {
            // Starts at the edge, so that songs beside each other stay in order.
            let (row, to) = if down {
                (count - 1 - step, count - step)
            } else {
                (step, step - 1)
            };
            if self.entries[row].is_selected {
                self.entries.swap(row, to);
            }
        }
        self.row = if down {
            self.row + 1
        } else {
            self.row.saturating_sub(1)
        };
        true
    }

    /// Writes the list as a file that other players read as well.
    #[must_use]
    pub fn to_m3u(&self) -> String {
        let lines = self.songs().map(|song| {
            let seconds = song.seconds.map_or(-1, u64::cast_signed);
            let name = song.name().replace(['\r', '\n'], " ");
            format!("#EXTINF:{seconds},{name}\n{}\n", song.link())
        });
        std::iter::once("#EXTM3U\n".to_owned())
            .chain(lines)
            .collect()
    }
}

/// Reads the songs from YouTube in an M3U file.
#[must_use]
pub fn from_m3u(text: &str) -> Vec<Song> {
    let mut songs = Vec::new();
    let mut about = Song::default();
    for line in text.trim_start_matches('\u{feff}').lines().map(str::trim) {
        if let Some(line) = line.strip_prefix("#EXTINF:") {
            let (seconds, name) = line.split_once(',').unwrap_or((line, ""));
            // Other programs write more after the number.
            let seconds = seconds
                .split_whitespace()
                .next()
                .and_then(|text| text.parse().ok());
            let (artist, title) = match name.split_once(" - ") {
                Some((artist, title)) => (Some(artist.trim().to_owned()), title),
                None => (None, name),
            };
            about = Song {
                title: title.trim().to_owned(),
                artist,
                seconds,
                ..Song::default()
            };
        } else if !line.is_empty() && !line.starts_with('#') {
            let mut song = std::mem::take(&mut about);
            if let Some(id) = video(line) {
                if song.title.is_empty() {
                    song.title = id.to_owned();
                }
                song.id = id.to_owned();
                songs.push(song);
            }
        }
    }
    songs
}

/// The ID in a link to a video.
fn video(link: &str) -> Option<&str> {
    let (_, link) = link.split_once("youtu")?;
    let start = link.split_once("v=").or_else(|| link.split_once("be/"));
    let id = start?.1.split(['&', '?', '#', '/']).next()?;
    let is_valid = |letter: u8| letter.is_ascii_alphanumeric() || b"-_".contains(&letter);
    (id.len() == 11 && id.bytes().all(is_valid)).then_some(id)
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    fn song(title: &str) -> Song {
        Song {
            id: format!("id-{title}"),
            title: title.into(),
            ..Song::default()
        }
    }

    fn list(titles: &str) -> List {
        let mut list = List::default();
        list.add(titles.split(' ').map(song));
        list
    }

    /// The titles, with a star at the selected ones.
    fn shown(list: &List) -> String {
        let titles = list.entries().iter().map(|entry| {
            let star = if entry.is_selected { "*" } else { "" };
            format!("{}{star}", entry.song.title)
        });
        titles.collect::<Vec<_>>().join(" ")
    }

    fn title(list: &List, id: Option<u64>) -> Option<&str> {
        id.map(|id| list.find(id).unwrap().song.title.as_str())
    }

    #[test]
    fn songs_are_added_at_the_end() {
        let mut list = List::default();
        assert!(list.is_empty());
        assert_eq!(list.add([]), None);
        assert_eq!(list.add([song("a"), song("b")]), Some(1));
        assert_eq!(list.add([song("a")]), Some(3));
        assert!(!list.is_empty());
        assert_eq!(shown(&list), "a b a");
        assert_eq!(title(&list, Some(2)), Some("b"));
        assert_eq!(list.find(4), None);
        assert_eq!(list.songs().count(), 3);
    }

    #[test]
    fn songs_follow_each_other() {
        let mut list = list("a b c");
        let neighbor = |list: &List, forward, repeats| {
            title(list, list.neighbor(forward, false, repeats)).map(str::to_owned)
        };
        assert_eq!((list.current(), list.playing()), (None, None));
        assert_eq!(neighbor(&list, true, false).as_deref(), Some("a"));
        assert_eq!(neighbor(&list, false, false), None);
        assert_eq!(neighbor(&list, false, true).as_deref(), Some("c"));
        list.set_current(Some(2));
        assert_eq!(list.current(), Some(1));
        assert_eq!(list.playing().unwrap().song.title, "b");
        assert_eq!(neighbor(&list, true, false).as_deref(), Some("c"));
        assert_eq!(neighbor(&list, false, false).as_deref(), Some("a"));
        list.set_current(Some(3));
        assert_eq!(neighbor(&list, true, false), None);
        assert_eq!(neighbor(&list, true, true).as_deref(), Some("a"));
        list.set_current(Some(1));
        assert_eq!(neighbor(&list, false, false), None);
        assert_eq!(neighbor(&list, false, true).as_deref(), Some("c"));
        assert_eq!(List::default().neighbor(true, false, true), None);
    }

    #[test]
    fn the_order_goes_on_after_the_current_song_was_removed() {
        let mut list = list("a b c d e");
        list.set_current(Some(3));
        list.remove(|entry| ["a", "c"].contains(&entry.song.title.as_str()));
        assert_eq!(shown(&list), "b d e");
        assert_eq!(list.current(), None);
        assert_eq!(title(&list, list.neighbor(true, false, false)), Some("d"));
        assert_eq!(title(&list, list.neighbor(false, false, false)), Some("b"));
        // Other songs do not matter anymore.
        list.remove(|entry| entry.song.title == "e");
        assert_eq!(title(&list, list.neighbor(true, false, false)), Some("d"));
        list.remove(|entry| entry.song.title == "d");
        assert_eq!(list.neighbor(true, false, false), None);
    }

    #[test]
    fn the_order_goes_on_after_several_songs_were_removed() {
        for shuffled in [false, true] {
            let mut list = list("a b c d e f g h");
            let mut order: Vec<_> = list.entries().to_vec();
            if shuffled {
                order.sort_by_key(|entry| entry.chance);
            }
            let ids: Vec<_> = order.iter().map(|entry| entry.id).collect();
            list.set_current(Some(ids[4]));
            list.remove(|entry| entry.id == ids[4]);
            list.remove(|entry| [ids[0], ids[2], ids[5]].contains(&entry.id));
            assert_eq!(
                list.neighbor(true, shuffled, false),
                Some(ids[6]),
                "{shuffled}"
            );
            assert_eq!(
                list.neighbor(false, shuffled, false),
                Some(ids[3]),
                "{shuffled}"
            );
        }
    }

    #[test]
    fn a_shuffled_list_plays_all_songs_that_are_added() {
        let songs = |count: u64| (0..count).map(|number| song(&number.to_string()));
        for empties in [false, true] {
            let mut list = List::default();
            list.add(songs(30));
            list.shuffle(None);
            // The last one plays.
            while let Some(next) = list.neighbor(true, true, false) {
                list.set_current(Some(next));
            }
            list.remove(|_| empties);
            list.add(songs(40));
            let mut order = Vec::new();
            while let Some(next) = list.neighbor(true, true, false) {
                list.set_current(Some(next));
                order.push(next);
            }
            assert!(!order.is_sorted());
            order.sort_unstable();
            assert_eq!(order, (31..=70).collect::<Vec<_>>());
        }
    }

    #[test]
    fn a_shuffled_list_plays_every_song_once() {
        let mut list = List::default();
        list.add((0..40).map(|number| song(&number.to_string())));
        let orders = [(), ()].map(|()| {
            list.shuffle(Some(7));
            list.set_current(Some(7));
            let mut order = vec![7];
            while let Some(next) = list.neighbor(true, true, false) {
                list.set_current(Some(next));
                order.push(next);
            }
            order
        });
        for order in &orders {
            let mut sorted = order.clone();
            assert!(!sorted.is_sorted());
            sorted.sort_unstable();
            assert_eq!(sorted, (1..=40).collect::<Vec<_>>());
        }
        assert_ne!(orders[0], orders[1]);
        // And back again.
        assert_eq!(list.neighbor(true, true, true), Some(7));
        assert_eq!(list.neighbor(false, true, false), Some(orders[1][38]));
        list.set_current(None);
        assert_eq!(list.neighbor(true, true, false), Some(7));
        // New songs are shuffled as well.
        let mut list = List::default();
        list.add((0..40).map(|number| song(&number.to_string())));
        let mut order = Vec::new();
        while let Some(next) = list.neighbor(true, true, false) {
            list.set_current(Some(next));
            order.push(next);
        }
        assert!(order.len() == 40 && !order.is_sorted());
    }

    #[test]
    fn clicks_change_the_selection() {
        let mut list = list("a b c d");
        list.choose(1, Choice::Only);
        assert_eq!(shown(&list), "a b* c d");
        list.choose(3, Choice::Range);
        assert_eq!(shown(&list), "a b* c* d*");
        list.choose(0, Choice::Range);
        assert_eq!(shown(&list), "a* b* c d");
        list.choose(3, Choice::Toggle);
        assert_eq!(shown(&list), "a* b* c d*");
        list.choose(3, Choice::Toggle);
        assert_eq!(shown(&list), "a* b* c d");
        assert_eq!(list.row, 3);
        assert_eq!(list.selected().count(), 2);
        list.select(|entry| !entry.is_selected);
        assert_eq!(shown(&list), "a b c* d*");
    }

    #[test]
    fn songs_can_be_removed() {
        let mut list = list("a b a c b");
        list.row = 4;
        list.remove_repeated();
        assert_eq!(shown(&list), "a b c");
        assert_eq!(list.row, 2);
        list.remove(|_| true);
        assert!(list.is_empty());
        assert_eq!(list.row, 0);
        list.set_failed(1, true);
    }

    #[test]
    fn a_failed_song_is_marked() {
        let mut list = list("a b");
        list.set_failed(2, true);
        let failed = |list: &List| {
            list.entries()
                .iter()
                .map(|entry| entry.has_failed)
                .collect::<Vec<_>>()
        };
        assert_eq!(failed(&list), [false, true]);
        list.set_failed(2, false);
        assert_eq!(failed(&list), [false, false]);
    }

    #[test]
    fn the_list_can_be_sorted() {
        let mut list = List::default();
        for (title, artist, seconds) in [("b", Some("Z"), 3), ("C", None, 1), ("a", Some("y"), 2)] {
            list.add([Song {
                artist: artist.map(str::to_owned),
                seconds: Some(seconds),
                ..song(title)
            }]);
        }
        for (order, expected) in [
            (Order::Title, "a b C"),
            (Order::Artist, "C a b"),
            (Order::Reverse, "b a C"),
            (Order::Length, "C a b"),
        ] {
            list.sort(order);
            assert_eq!(shown(&list), expected);
        }
        list.add((0..40).map(|number| song(&number.to_string())));
        let before = shown(&list);
        list.set_current(Some(20));
        list.sort(Order::Random);
        assert_ne!(shown(&list), before);
        assert_eq!(list.entries().len(), 43);
        // Whatever plays now, a shuffled list plays all others after it.
        let mut count = 1;
        while let Some(next) = list.neighbor(true, true, false) {
            list.set_current(Some(next));
            count += 1;
        }
        assert_eq!(count, 43);
    }

    #[test]
    fn selected_songs_move_together() {
        let mut list = list("a b c d");
        list.choose(1, Choice::Only);
        list.choose(2, Choice::Range);
        assert!(list.shift(true));
        assert_eq!((shown(&list).as_str(), list.row), ("a d b* c*", 2));
        assert!(!list.shift(true));
        assert!(list.shift(false));
        assert!(list.shift(false));
        assert_eq!((shown(&list).as_str(), list.row), ("b* c* a d", 0));
        assert!(!list.shift(false));
        assert_eq!(shown(&list), "b* c* a d");
        assert!(!List::default().shift(true));
    }

    #[test]
    fn a_saved_list_can_be_read_again() {
        let mut list = List::default();
        list.add([
            Song {
                id: "abcdefghij1".into(),
                title: "One - More".into(),
                artist: Some("Ana".into()),
                seconds: Some(61),
                path: String::new(),
            },
            Song {
                id: "abcdefghij2".into(),
                title: "Two\nlines".into(),
                ..Song::default()
            },
        ]);
        let text = list.to_m3u();
        assert_eq!(
            text,
            "#EXTM3U\n#EXTINF:61,Ana - One - More\n\
             https://music.youtube.com/watch?v=abcdefghij1\n#EXTINF:-1,Two lines\n\
             https://music.youtube.com/watch?v=abcdefghij2\n"
        );
        let songs = from_m3u(&text);
        assert_eq!(songs[0], *list.songs().next().unwrap());
        assert_eq!(
            (songs[1].title.as_str(), songs[1].seconds),
            ("Two lines", None)
        );
    }

    #[test]
    fn lists_of_other_programs_are_read() {
        let text = "\u{feff}#EXTM3U\r\n\r\n#EXTINF:12 logo=\"x\", Ana - One\r\n/music/one.mp3\r\n\
            https://youtu.be/abcdefghij1?t=3\r\n#EXTINF:7\r\n\
            https://www.youtube.com/watch?list=x&v=abc-_fghij2&index=1\r\n\
            https://example.com/watch?v=abcdefghij3\r\n\
            https://www.youtube.com/watch?v=short\r\nhttps://youtu.be/abcdefghi.4\r\n\
            https://www.youtube.com/playlist?list=x\r\n";
        let songs = from_m3u(text);
        let found: Vec<_> = songs
            .iter()
            .map(|song| (song.id.as_str(), song.title.as_str()))
            .collect();
        let expected = [
            ("abcdefghij1", "abcdefghij1"),
            ("abc-_fghij2", "abc-_fghij2"),
        ];
        assert_eq!(found, expected);
        assert_eq!((songs[0].seconds, songs[1].seconds), (None, Some(7)));
        let text = "#EXTINF:5,Ana - One\n\n# More about it\nhttps://youtu.be/abcdefghij1";
        assert_eq!(from_m3u(text)[0].title, "One");
        assert_eq!(from_m3u(""), []);
    }
}
