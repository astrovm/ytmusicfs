//! Shows the videos of songs where MilkDrop usually is.

use super::similar::turn;
use super::*;
use crate::player::controls::Menu;
use crate::video::tests::{STEPS, number, place};
use crate::visual::film::{Film, Search, Seen, Shot};
use crate::visual::view::Visual;
use fake_youtube::eventually;
use serde_json::json;
use std::collections::BTreeSet;

const PANEL: Pane = Pane::Milkdrop;
/// So many pictures that someone notices everything that has changed.
const MANY: u32 = 30;

/// Plays a song. All songs have a video that begins a second before them, and that of `mono` three
/// seconds.
fn playing(songs: &str, cx: &TestAppContext) -> Stage {
    let mut stage = Stage::new(&settings(songs), cx);
    let parts = json!({"parts": [[0, 1000]]});
    std::fs::write(stage.fake.path("video.json"), parts.to_string()).unwrap();
    let parts = json!({"parts": [[0, 3000]]});
    std::fs::write(stage.fake.path("mono.json"), parts.to_string()).unwrap();
    std::fs::write(stage.fake.path("video"), STEPS).unwrap();
    stage.press(Pane::Main, Act::Play);
    stage.listen(0.5);
    stage
}

/// Lets the network hang for these requests, or not anymore.
fn hang(stage: &Stage, request: &str, hangs: bool) {
    let path = stage.fake.path(&format!("{request}.wait"));
    if hangs {
        std::fs::write(path, "").unwrap();
    } else {
        std::fs::remove_file(path).unwrap();
    }
}

/// The number of a picture, if it is one of the video.
fn step(shot: Option<Shot>) -> Option<u32> {
    let image = shot?.image;
    let is_video = image.size(0) == size(64.into(), 48.into());
    is_video.then(|| number(image.as_bytes(0).unwrap()))
}

impl Stage {
    fn shot(&mut self) -> Option<Shot> {
        self.update(|player, window, cx| {
            let film = player.film.clone();
            let film = film.as_ref().map(|film| film.read(cx));
            player.seen.update(film, window)
        })
    }

    /// The number of the picture in the panel, if it is one of the video.
    fn step(&mut self) -> Option<u32> {
        step(self.shot())
    }

    /// The number of the picture for what is heard now.
    fn expected(&self) -> u32 {
        let (_, seconds) = self.deck.position(self.cx.executor().now());
        let is_mono = self.read(|player| player.now().unwrap().id == "mono");
        ((seconds + if is_mono { 3. } else { 1. }) * 12.) as u32
    }

    /// Waits until the picture is the one for what is heard now.
    fn see_video(&mut self) {
        eventually("the video", || {
            self.tick(1);
            self.pictures(2);
            // The clock of a test does not wait for a busy computer.
            eventually("the parts", || {
                !self.update(|player, _, cx| {
                    let film = player.film.as_ref();
                    film.is_some_and(|film| film.read(cx).is_reading())
                })
            });
            self.step().is_some_and(|step| step == self.expected())
        });
    }

    /// Waits until someone has heard what the output has.
    fn hear_all(&self) {
        let executor = self.cx.executor();
        let all = self.deck.status().seconds;
        while self.deck.position(executor.now()).1 < all {
            executor.advance_clock(crate::visual::film::PAUSE);
        }
    }

    /// Whether MilkDrop draws pictures.
    fn has_milkdrop(&mut self) -> bool {
        !self.wishes().is_empty()
    }

    /// The songs whose videos were looked for since the last time, sorted.
    fn songs_with_videos(&self) -> String {
        let requests = self.fake.all_requests().into_iter();
        let requests = requests.filter(|request| request["do"] == "video");
        let mut songs: Vec<_> = requests
            .map(|request| request["song"].as_str().unwrap().to_owned())
            .collect();
        songs.sort();
        songs.join(" ")
    }

    /// Which places of the files were asked for since the last time.
    fn places(&self) -> Vec<u64> {
        let requests = self.fake.all_requests().into_iter();
        let reads = requests.filter(|request| request["do"] == "read");
        let places = reads.map(|read| read["offset"].as_u64().unwrap());
        places.collect()
    }

    /// Waits until everything is known about the videos that are wanted now.
    fn find_videos(&mut self) {
        self.until("the videos", |player| player.searches.is_empty());
    }

    /// Takes MilkDrop away from the player, which starts it again for itself.
    fn take_film(&mut self) -> Reels {
        Reels {
            film: self.update(|player, _, _| player.film.take()).unwrap(),
            turn: turn(self),
            searches: Vec::new(),
        }
    }
}

/// Shows videos without the player.
struct Reels {
    film: Entity<Film>,
    turn: u64,
    searches: Vec<Search>,
}

impl Reels {
    fn watch(&mut self, stage: &mut Stage, songs: &str) {
        let songs: Vec<_> = songs.split(' ').map(String::from).collect();
        let (film, searches) = (&self.film, &mut self.searches);
        stage.cx.update(|_, cx| {
            film.update(cx, |film, _| film.watch(self.turn, &songs, searches));
        });
    }

    /// Waits until everything is known about the videos of these songs.
    fn find(&mut self, stage: &mut Stage, songs: &str) {
        eventually("the videos", || {
            self.watch(stage, songs);
            self.searches.is_empty()
        });
    }

    /// Asks for the next picture.
    fn ask(&self, stage: &mut Stage) {
        let place = size(200., 90.);
        stage.update(|_, _, cx| {
            self.film
                .update(cx, |film, cx| film.draw(place, None, BTreeSet::new(), cx));
        });
    }

    /// Asks for the next picture, and returns what is there after all that were asked for.
    fn draw(&self, stage: &mut Stage) -> Option<Shot> {
        self.ask(stage);
        stage.pictures(MANY);
        self.shot(stage)
    }

    fn shot(&self, stage: &mut Stage) -> Option<Shot> {
        stage.update(|_, window, cx| Seen::default().update(Some(self.film.read(cx)), window))
    }

    fn is_video(&self, stage: &mut Stage) -> bool {
        stage.cx.update(|_, cx| self.film.read(cx).is_video())
    }
}

#[gpui::test]
fn the_video_is_where_milkdrop_is(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    stage.cx.simulate_accessibility_activation();
    let label = |stage: &mut Stage, name| {
        let nodes = stage.nodes(name).into_iter();
        nodes.filter(|node| node["role"] == "Image").count()
    };
    stage.keys("alt-v");
    assert_eq!(stage.words(), "Looking for the video…");
    assert!(stage.read(|player| is_shown(PANEL, &player.settings)));
    assert_eq!(label(&mut stage, "MilkDrop"), 1);
    stage.see_video();
    assert_eq!(
        (label(&mut stage, "Video"), label(&mut stage, "MilkDrop")),
        (1, 0)
    );
    // MilkDrop rests meanwhile.
    stage.pictures(3);
    stage.easel.wishes.lock().unwrap().clear();
    let first = stage.step();
    stage.listen(1.);
    stage.see_video();
    assert!(stage.step() > first);
    assert!(stage.easel.wishes.lock().unwrap().is_empty());
    // It has its own shape, in the middle.
    let hole = Bounds::new(point(px(0.), px(0.)), size(px(200.), px(90.)));
    let place = stage.shot().unwrap().place(hole);
    assert_eq!(
        place,
        Bounds::new(point(px(40.), px(0.)), size(px(120.), px(90.)))
    );
    let hole = Bounds::new(point(px(0.), px(10.)), size(px(120.), px(120.)));
    let place = stage.shot().unwrap().place(hole);
    assert_eq!(
        place,
        Bounds::new(point(px(0.), px(25.)), size(px(120.), px(90.)))
    );
    // Someone goes to another time while the song waits.
    stage.press(Pane::Main, Act::Pause);
    stage.update(|player, _, _| player.seek(0.25));
    stage.see_video();
    assert_eq!(stage.step(), Some(15));
    // The same picture does not come again and again.
    let image = |stage: &mut Stage| stage.shot().unwrap().image.id;
    let before = image(&mut stage);
    stage.pictures(MANY);
    assert_eq!(image(&mut stage), before);
    // MilkDrop comes back.
    stage.keys("alt-v");
    stage.tick(1);
    stage.pictures(MANY);
    assert_eq!(stage.step(), None);
    let shot = stage.shot().unwrap();
    assert_eq!(shot.place(hole), hole);
    assert_eq!(label(&mut stage, "MilkDrop"), 1);
    assert_eq!(stage.songs_with_videos(), "tone");
}

#[gpui::test]
fn each_song_has_its_video(cx: &TestAppContext) {
    let mut stage = playing("tone mono", cx);
    stage.perform(Act::Video);
    stage.see_video();
    // That of the next one is ready before it plays.
    assert_eq!(stage.songs_with_videos(), "mono tone");
    stage.press(Pane::Main, Act::Next);
    stage.listen(0.2);
    stage.see_video();
    assert_eq!(stage.songs_with_videos(), "");
    // Without music, there is no video, but it is still there.
    stage.press(Pane::Main, Act::Stop);
    stage.pictures(MANY);
    assert_eq!(stage.step(), None);
    stage.press(Pane::Main, Act::Play);
    stage.listen(0.2);
    stage.see_video();
    assert_eq!(stage.songs_with_videos(), "");
}

/// The deck is at the next song some time before the player knows it.
#[gpui::test]
fn a_video_does_not_begin_again_for_the_next_song(cx: &TestAppContext) {
    // The first pictures of the next one have other numbers than the last ones of this one, and
    // than its start. The whole video of `mono` is here at once.
    for (songs, seconds, next) in [("tone mono", 1.9, 36..48), ("mono tone", 0.2, 12..24)] {
        let mut stage = playing(songs, cx);
        stage.perform(Act::Video);
        stage.see_video();
        stage.hear(seconds);
        stage.see_video();
        let first = turn(&stage);
        let last = stage.step().unwrap();
        assert!((37..46).contains(&last), "{last}");
        let check = |stage: &mut Stage| {
            stage.pictures(1);
            let step = stage.step().unwrap();
            assert!(step >= last || next.contains(&step), "{step} in {songs}");
            let (_, seconds) = stage.deck.position(stage.cx.executor().now());
            // The end of the first song is still heard then.
            assert!(step >= last || seconds >= 0., "{step} at {seconds}");
            turn(stage)
        };
        while check(&mut stage) == first {
            stage.hear(0.1);
        }
        // The first song would be gone by the end of this.
        for _ in 0..2 * MANY {
            check(&mut stage);
        }
        stage.see_video();
    }
}

/// While the end of the song before is still heard, there is time for the first picture. On a Mac,
/// that is too short to see anything of it.
#[cfg(target_os = "linux")]
#[gpui::test]
fn the_first_picture_is_there_when_the_song_begins(cx: &TestAppContext) {
    // Another song, and one that repeats itself.
    for (next, expected) in [("mono", 36..38), ("tone", 12..14)] {
        let mut stage = playing(&format!("tone {next}"), cx);
        stage.perform(Act::Video);
        stage.see_video();
        stage.find_videos();
        stage.hear(1.9);
        stage.see_video();
        let last = stage.step();
        let mut reels = stage.take_film();
        while turn(&stage) == reels.turn {
            stage.hear(0.1);
        }
        reels.turn = turn(&stage);
        reels.find(&mut stage, next);
        eventually("the first picture", || {
            // The time of the sound stands still.
            stage.hear(0.);
            reels.ask(&mut stage);
            stage.pictures(10);
            // The clock of a test does not wait for a busy computer.
            eventually("the part", || {
                !stage.cx.update(|_, cx| reels.film.read(cx).is_reading())
            });
            stage.cx.update(|_, cx| reels.film.read(cx).is_ready())
        });
        let shot = reels.shot(&mut stage);
        assert_eq!(step(shot), last);
        stage.pictures(MANY);
        reels.ask(&mut stage);
        stage.pictures(1);
        let first = step(reels.shot(&mut stage)).unwrap();
        assert!(expected.contains(&first), "{first} in {next}");
    }
}

/// Only the start of its file does not take long.
#[gpui::test]
fn milkdrop_goes_on_until_the_first_picture(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    hang(&stage, "pictures", true);
    stage.perform(Act::Video);
    stage.find_videos();
    stage.pictures(MANY);
    assert!(stage.has_milkdrop());
    assert_eq!(stage.step(), None);
    let is_video = |stage: &mut Stage| {
        let film = stage.read(|player| player.film.clone().unwrap());
        stage.cx.update(|_, cx| film.read(cx).is_video())
    };
    assert!(!is_video(&mut stage));
    hang(&stage, "pictures", false);
    // MilkDrop can still draw then, and nobody sees that.
    eventually("the video", || {
        stage.pictures(1);
        assert_eq!(is_video(&mut stage), stage.step().is_some());
        is_video(&mut stage)
    });
    for _ in 0..MANY {
        stage.pictures(1);
        assert!(stage.step().is_some());
    }
}

/// Someone repeats the playlist.
#[gpui::test]
fn a_video_that_someone_has_seen_is_ready_again(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    stage.perform(Act::Show(PANEL));
    let mut reels = stage.take_film();
    reels.find(&mut stage, "mono a");
    // Its start comes when it plays, and nobody draws it here.
    reels.watch(&mut stage, "mono");
    assert!(!stage.places().contains(&place(3)));
    reels.watch(&mut stage, "a mono");
    eventually("its start", || stage.places().contains(&place(3)));
    // One that repeats itself is still busy with its other parts.
    reels.find(&mut stage, "tone");
    hang(&stage, "read", true);
    let is_reading = |reels: &Reels, stage: &mut Stage| {
        stage.cx.update(|_, cx| reels.film.read(cx).is_reading())
    };
    reels.watch(&mut stage, "tone tone");
    assert!(!is_reading(&reels, &mut stage));
    hang(&stage, "read", false);
}

/// The part of the file with the start of the next song is there before that begins.
#[gpui::test]
fn the_next_video_can_begin_at_once(cx: &TestAppContext) {
    let mut stage = playing("tone mono", cx);
    stage.hear(0.8);
    stage.perform(Act::Video);
    let mut places = Vec::new();
    eventually("the start of the next video", || {
        stage.tick(1);
        places.extend(stage.places());
        // Nobody needs this one for the first song yet.
        places.contains(&place(3))
    });
    // The first song has passed its own start.
    stage.see_video();
    assert!(!places.contains(&place(1)));
}

/// The last picture of the song before stays for a moment only.
#[gpui::test]
fn milkdrop_goes_on_until_a_late_video(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    stage.listen(0.8);
    stage.perform(Act::Video);
    stage.see_video();
    let mut reels = stage.take_film();
    reels.find(&mut stage, "tone a");
    hang(&stage, "pictures", true);
    reels.watch(&mut stage, "a");
    assert!(reels.is_video(&mut stage));
    assert!(step(reels.draw(&mut stage)).is_some());
    // The last picture stays for a moment.
    assert!(reels.is_video(&mut stage));
    // The search for the next one can take longer than that.
    reels.ask(&mut stage);
    stage.pictures(8);
    assert!(!reels.is_video(&mut stage));
    let shot = reels.draw(&mut stage);
    assert!(shot.is_some() && step(shot).is_none());
    hang(&stage, "pictures", false);
    eventually("the video", || step(reels.draw(&mut stage)).is_some());
    assert!(reels.is_video(&mut stage));
}

/// The song goes on when it is not in the playlist anymore.
#[gpui::test]
fn a_removed_song_keeps_its_video(cx: &TestAppContext) {
    let mut stage = playing("tone mono", cx);
    stage.perform(Act::Video);
    stage.see_video();
    stage.update(|player, _, _| player.list.remove(|entry| entry.song.id == "tone"));
    stage.listen(0.5);
    stage.see_video();
    assert!(stage.step() < Some(36));
    stage.press(Pane::Main, Act::Next);
    stage.listen(0.2);
    stage.see_video();
    assert!(stage.step() >= Some(36));
}

/// Finding a video takes some seconds, and it does not have to come at all.
#[gpui::test]
fn milkdrop_goes_on_while_a_video_does_not_come(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    hang(&stage, "video", true);
    stage.perform(Act::Video);
    stage.tick(2);
    assert!(stage.has_milkdrop());
    hang(&stage, "video", false);
    stage.see_video();
    // The last picture stays until the next part is there.
    hang(&stage, "read", true);
    stage.update(|player, _, _| player.seek(2.5));
    let last = stage.step();
    stage.pictures(MANY);
    assert!(last.is_some() && stage.step() == last);
    stage.keys("alt-v");
    stage.tick(1);
    assert!(stage.has_milkdrop());
    assert_eq!(stage.step(), None);
    stage.keys("alt-v");
    hang(&stage, "read", false);
    stage.see_video();
}

/// It can be the same picture as the last one of the video, which nobody sees anymore.
#[gpui::test]
fn a_video_comes_back_with_the_same_picture(cx: &TestAppContext) {
    for trouble in [None, Some("No graphics")] {
        let mut stage = playing("tone", cx);
        *stage.easel.trouble.lock().unwrap() = trouble;
        stage.press(Pane::Main, Act::Pause);
        stage.update(|player, _, _| player.seek(0.));
        stage.perform(Act::Video);
        stage.see_video();
        assert_eq!(stage.step(), Some(12));
        stage.press(Pane::Main, Act::Stop);
        stage.pictures(MANY);
        assert_eq!(stage.step(), None);
        stage.press(Pane::Main, Act::Play);
        stage.see_video();
        assert_eq!(stage.step(), Some(12));
    }
}

/// The network is there, but it does not send enough.
#[gpui::test]
fn milkdrop_goes_on_when_a_video_is_too_slow(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    stage.perform(Act::Video);
    stage.see_video();
    hang(&stage, "pictures", true);
    stage.update(|player, _, _| player.seek(2.5));
    let mut count = 0;
    while stage.words() != "The network is too slow for this video" {
        assert!(count < 20 * 100 && stage.step().is_some());
        stage.pictures(1);
        if count % 20 == 0 {
            stage.tick(1);
        }
        count += 1;
    }
    stage.pictures(3);
    assert_eq!(stage.step(), None);
    assert!(stage.has_milkdrop());
    hang(&stage, "pictures", false);
}

#[gpui::test]
fn a_song_without_a_video_says_so_once(cx: &TestAppContext) {
    let mut stage = playing("tone mono", cx);
    let missing = "This song has no video";
    for file in ["video.json", "mono.json"] {
        std::fs::write(stage.fake.path(file), "null").unwrap();
    }
    let says_it = |player: &Player| {
        let message = player.message.as_ref();
        message.is_some_and(|message| message.words == missing)
    };
    stage.perform(Act::Video);
    stage.until("the reason", says_it);
    stage.update(|player, _, _| player.message = None);
    stage.find_videos();
    assert_ne!(stage.words(), missing);
    // MilkDrop is there instead.
    stage.pictures(2);
    assert_eq!(
        stage.shot().unwrap().image.size(0),
        size(2.into(), 1.into())
    );
    assert_eq!(stage.songs_with_videos(), "mono tone");
    // The next one is known before, and says it when it plays.
    stage.press(Pane::Main, Act::Stop);
    stage.press(Pane::Main, Act::Next);
    stage.tick(3);
    assert!(!stage.read(says_it));
    stage.press(Pane::Main, Act::Play);
    stage.tick(1);
    assert!(stage.read(says_it));
    stage.tick(3);
    assert_eq!(stage.songs_with_videos(), "");
    // It says so in each turn, and when someone asks again.
    stage.press(Pane::Main, Act::Stop);
    stage.press(Pane::Main, Act::Play);
    stage.update(|player, _, _| player.message = None);
    stage.tick(1);
    assert!(stage.read(says_it));
    for act in [Act::Video, Act::Video] {
        stage.perform(act);
    }
    assert_eq!(stage.words(), LOOKING);
    stage.tick(1);
    assert!(stage.read(says_it));
    stage.update(|player, _, _| player.message = None);
    stage.tick(3);
    assert!(!stage.read(says_it));
    assert_eq!(stage.songs_with_videos(), "");
}

/// The network can work again then.
#[gpui::test]
fn a_video_that_failed_is_looked_for_again(cx: &TestAppContext) {
    let mut stage = playing("tone mono", cx);
    let error = stage.fake.path("video.error");
    std::fs::write(&error, "No network").unwrap();
    stage.perform(Act::Video);
    stage.until("the reason", |player| player.words() == "No network");
    stage.find_videos();
    std::fs::remove_file(error).unwrap();
    assert_eq!(stage.songs_with_videos(), "mono tone");
    stage.tick(3);
    assert_eq!(stage.songs_with_videos(), "");
    stage.press(Pane::Main, Act::Next);
    stage.listen(0.2);
    stage.see_video();
    assert_eq!(stage.songs_with_videos(), "mono");
    // The same song can have it when someone asks again.
    let error = stage.fake.path("video.error");
    std::fs::write(&error, "No network").unwrap();
    stage.press(Pane::Main, Act::Previous);
    stage.listen(0.2);
    stage.until("the reason", |player| player.words() == "No network");
    std::fs::remove_file(error).unwrap();
    for act in [Act::Video, Act::Video] {
        stage.perform(act);
    }
    stage.see_video();
}

/// The first video takes some seconds.
#[gpui::test]
fn the_player_says_that_it_looks_for_a_video(cx: &TestAppContext) {
    for end in [None, Some(Act::Video), Some(Act::Stop)] {
        let mut stage = playing("tone", cx);
        hang(&stage, "video", true);
        stage.perform(Act::Video);
        // No other message stays for so long.
        stage.tick(MESSAGE / LETTER + 3);
        assert_eq!(stage.words(), LOOKING, "{end:?}");
        let is_wanted = end.is_none();
        if let Some(end) = end {
            stage.perform(end);
        }
        hang(&stage, "video", false);
        if is_wanted {
            stage.see_video();
        }
        stage.tick(1);
        assert!(stage.read(|player| player.message.is_none()));
        // Other messages have nothing to do with it.
        stage.update(|player, _, _| player.say("The end"));
        stage.tick(1);
        assert_eq!(stage.words(), "The end");
    }
}

/// Nobody sees the window with the video.
#[gpui::test]
fn the_search_is_over_before_the_first_picture(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    hang(&stage, "pictures", true);
    stage.perform(Act::Video);
    stage.find_videos();
    stage.tick(1);
    assert!(stage.read(|player| player.message.is_none()));
    assert_eq!(stage.step(), None);
    hang(&stage, "pictures", false);
}

/// Nobody has to wait until the message about the search is over.
#[gpui::test]
fn the_reason_comes_at_once(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    std::fs::write(stage.fake.path("video.error"), "No network").unwrap();
    stage.perform(Act::Video);
    eventually("the video", || {
        stage.update(|player, _, _| player.say(LOOKING));
        stage.tick(1);
        stage.read(|player| player.searches.is_empty())
    });
    assert_eq!(stage.words(), "No network");
}

/// It says why a song was left out, for example.
#[gpui::test]
fn another_message_comes_before_the_reason(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    std::fs::write(stage.fake.path("video.error"), "No network").unwrap();
    stage.perform(Act::Video);
    let other = "Ana - Blue: This song is gone";
    eventually("the video", || {
        stage.update(|player, _, _| player.say(other));
        stage.tick(1);
        stage.read(|player| player.searches.is_empty())
    });
    let mut count = 0;
    while stage.words() == other {
        stage.tick(1);
        count += 1;
    }
    // It was there for its whole time.
    assert!(count >= MESSAGE / LETTER, "{count}");
    stage.until("the reason", |player| player.words() == "No network");
}

#[gpui::test]
fn milkdrop_goes_on_when_a_video_fails(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    stage.perform(Act::Video);
    stage.see_video();
    // The bytes do not come anymore.
    std::fs::write(stage.fake.path("video"), "").unwrap();
    stage.update(|player, _, _| player.seek(2.5));
    let trouble = "This video has a format that the player does not know";
    eventually("the reason", || {
        stage.pictures(3);
        stage.tick(1);
        stage.words() == trouble
    });
    stage.pictures(3);
    assert_eq!(stage.step(), None);
    assert!(stage.shot().is_some());
}

/// A picture of the song before can still be on its way.
#[gpui::test]
fn a_video_that_nobody_wants_anymore_shows_nothing(cx: &TestAppContext) {
    let mut stage = playing("tone mono", cx);
    stage.perform(Act::Video);
    stage.see_video();
    let mut reels = stage.take_film();
    // The song before can be the next one, or not come again.
    for (songs, changes) in [
        ("tone mono", true),
        ("mono tone", false),
        ("tone mono", true),
        ("mono", false),
    ] {
        reels.find(&mut stage, "tone mono");
        // The last picture that someone asked for comes first.
        let before = step(reels.draw(&mut stage));
        stage.hear(0.1);
        stage.hear_all();
        let place = size(200., 90.);
        stage.update(|_, _, cx| {
            let film = &reels.film;
            film.update(cx, |film, cx| film.draw(place, None, BTreeSet::new(), cx));
        });
        reels.watch(&mut stage, songs);
        stage.pictures(MANY);
        let after =
            stage.update(|_, window, cx| Seen::default().update(Some(reels.film.read(cx)), window));
        assert_eq!(step(after) > before, changes, "{songs}");
    }
}

#[gpui::test]
fn a_video_does_not_need_milkdrop(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    *stage.easel.trouble.lock().unwrap() = Some("No graphics");
    stage.keys("ctrl-shift-k");
    let trouble = |stage: &mut Stage| stage.cx.debug_bounds("Trouble").is_some();
    assert!(trouble(&mut stage));
    stage.perform(Act::Video);
    stage.see_video();
    assert!(!trouble(&mut stage));
    stage.press(Pane::Main, Act::Stop);
    stage.tick(1);
    stage.pictures(MANY);
    assert!(trouble(&mut stage));
    assert!(stage.shot().is_none());
    // Its own window does not look at the player.
    stage.perform(Act::OwnWindow);
    stage.pictures(MANY);
    stage.perform(Act::Play);
    stage.see_video();
}

#[gpui::test]
fn the_video_belongs_to_the_panel(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    let has_video = |stage: &Stage| {
        let is_on = stage.read(|player| Act::Video.is_on(&player.settings));
        is_on.unwrap()
    };
    assert!(!has_video(&stage));
    stage.perform(Act::Video);
    assert_eq!(stage.words(), "Play a song to see its video");
    stage.tick(1);
    assert!(stage.songs_with_videos().is_empty());
    assert!(has_video(&stage));
    // Also not for a song that only would play.
    stage.press(Pane::Main, Act::Next);
    stage.tick(3);
    assert!(stage.songs_with_videos().is_empty());
    // Someone who closes it and wants MilkDrop gets that.
    stage.keys("ctrl-shift-k ctrl-shift-k");
    assert!(!has_video(&stage));
    // It goes to another window and back.
    stage.perform(Act::Video);
    stage.perform(Act::OwnWindow);
    assert!(has_video(&stage));
    stage.perform(Act::OwnWindow);
    assert!(has_video(&stage));
    stage.tick(30);
    assert!(stage.saved().shows_video);
    // In that window, it can come and go.
    stage.perform(Act::OwnWindow);
    for expected in [false, true] {
        stage.perform(Act::Video);
        assert_eq!(has_video(&stage), expected);
        assert!(stage.others()[0].downcast::<Visual>().is_some());
    }
    stage.other().update(|window, _| window.remove_window());
    stage.settle();
    assert!(!has_video(&stage));
}

#[gpui::test]
fn the_menus_have_the_video(cx: &TestAppContext) {
    let stage = Stage::new(&settings("tone"), cx);
    for menu in [Menu::Main, Menu::Pictures, Menu::Milkdrop] {
        let items = stage
            .cx
            .read(|cx| stage.player.read(cx).menu_items(menu, cx));
        let item = items.iter().find(|item| item.act == Act::Video).unwrap();
        assert_eq!(
            (item.name.as_ref(), item.is_on),
            ("Video of the song", Some(false))
        );
    }
}

/// Someone goes through many songs.
#[gpui::test]
fn only_some_videos_are_looked_for_at_once(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    stage.perform(Act::Show(PANEL));
    let mut reels = stage.take_film();
    hang(&stage, "video", true);
    // Coming back to the first ones does not ask again.
    for songs in ["a b", "b c", "c d", "a b"] {
        reels.watch(&mut stage, songs);
        assert_eq!(reels.searches.len(), 2);
    }
    hang(&stage, "video", false);
    reels.find(&mut stage, "a b");
    assert_eq!(stage.songs_with_videos(), "a b");
    // Nobody wants one of these anymore when it comes, and the first ones are gone.
    hang(&stage, "video", true);
    reels.watch(&mut stage, "c d");
    hang(&stage, "video", false);
    reels.find(&mut stage, "a d");
    assert_eq!(stage.songs_with_videos(), "a c d");
    // Nobody remembers either that a song has no video, long after it.
    std::fs::write(stage.fake.path("video.json"), "null").unwrap();
    reels.find(&mut stage, "tone");
    for songs in ["a", "tone"] {
        reels.turn += 1;
        reels.watch(&mut stage, songs);
    }
    reels.find(&mut stage, "tone");
    assert_eq!(stage.songs_with_videos(), "a tone tone");
}

/// They go on without the panel.
#[gpui::test]
fn closing_the_panel_does_not_look_for_more_videos(cx: &TestAppContext) {
    let mut stage = playing("tone mono", cx);
    hang(&stage, "video", true);
    let count = |stage: &Stage| stage.read(|player| player.searches.len());
    for _ in 0..3 {
        stage.perform(Act::Video);
        stage.tick(1);
        assert_eq!(count(&stage), 2);
        stage.perform(Act::CloseMilkdrop);
        stage.tick(1);
        assert_eq!(count(&stage), 2);
    }
    hang(&stage, "video", false);
    // Nobody wants them anymore.
    stage.find_videos();
    assert_eq!(stage.songs_with_videos(), "mono tone");
}

#[gpui::test]
fn a_video_can_have_its_own_window(cx: &TestAppContext) {
    let mut stage = playing("tone", cx);
    stage.perform(Act::OwnWindow);
    let has = |stage: &Stage, name| stage.other().debug_bounds(name).is_some();
    let press = |stage: &mut Stage, name| {
        let other = stage.other();
        other.run_until_parked();
        let button = other.debug_bounds(name).unwrap();
        other.simulate_click(button.center(), Modifiers::none());
        stage.tick(1);
    };
    let title = |stage: &Stage| stage.other().window_title();
    assert!(has(&stage, "Next"));
    press(&mut stage, "Show the video");
    stage.see_video();
    assert_eq!(title(&stage), Some("Video".into()));
    // The desktop hears a name once, and not with each picture.
    let rename = |window: &mut Window, _: &mut App| window.set_window_title("Heard");
    stage.other().update(rename);
    stage.pictures(MANY);
    assert_eq!(title(&stage), Some("Heard".into()));
    for (name, expected) in [
        ("Previous", false),
        ("Next", false),
        ("Do not show again", false),
        ("Show MilkDrop", true),
        ("Full screen", true),
        ("Show in the player", true),
    ] {
        assert_eq!(has(&stage, name), expected, "{name}");
    }
    // The keys of the presets do nothing now, and nothing later.
    stage.easel.wishes.lock().unwrap().clear();
    stage.other().simulate_keystrokes("space");
    stage.pictures(3);
    press(&mut stage, "Show MilkDrop");
    stage.pictures(MANY);
    assert!(has(&stage, "Next"));
    assert_eq!(title(&stage), Some("MilkDrop".into()));
    let wishes = stage.easel.wishes.lock().unwrap().clone();
    assert!(!wishes.is_empty() && wishes.iter().all(|wish| wish.step.is_none()));
}
