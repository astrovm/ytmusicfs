//! Plays mixes, goes on with similar songs, and likes songs.

use super::super::similar::{Similar, Which};
use super::*;
use crate::sound::music::{Folder, Kind};
use std::collections::HashSet;

const NOW: Which = Which::Playing;
const SELECTED: Which = Which::Selected;

/// Sets what the command answers.
fn answer(stage: &Stage, request: &str, answer: &Value) {
    let path = stage.fake.path(&format!("{request}.json"));
    std::fs::write(path, answer.to_string()).unwrap();
}

fn fail(stage: &Stage, request: &str, error: &str) {
    std::fs::write(stage.fake.path(&format!("{request}.error")), error).unwrap();
}

fn set_mix(stage: &Stage, ids: &str) {
    answer(stage, "mix", &json!(tunes(ids)));
}

fn turn(stage: &Stage) -> u64 {
    stage.deck.status().turn
}

/// Similar songs come for the current song, which the player has asked for in this turn.
fn similar_come(player: &mut Player, turn: u64, songs: Vec<Song>) {
    let last = player.list.playing().map(|entry| entry.id);
    player.add_similar(turn, last.unwrap_or_default(), songs);
}

/// The names in the menu of the song that plays.
fn names(stage: &mut Stage, menu: Menu) -> Vec<String> {
    let player = stage.player.clone();
    let items = stage
        .cx
        .update(|_, cx| player.read(cx).menu_items(menu, cx));
    items.iter().map(|item| item.name.to_string()).collect()
}

#[gpui::test]
fn a_mix_goes_on_with_the_song_that_plays(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a tone b"), cx);
    stage.perform(Act::Mix(NOW));
    assert_eq!(stage.words(), "No song plays now");
    stage.update(|player, _, _| player.play(2));
    stage.listen(0.5);
    let before = turn(&stage);
    set_mix(&stage, "tone x mono");
    stage.keys("ctrl-shift-m");
    assert_eq!(stage.fake.requests().last().unwrap()["song"], "tone");
    assert_eq!(
        (stage.list(), turn(&stage)),
        (">tone x mono".into(), before)
    );
    assert_eq!(stage.words(), "Mix of tone");
    assert_eq!(stage.state(), State::Playing);

    // A mix of another song in the mix is only another mix.
    set_mix(&stage, "mono y");
    stage.update(|player, _, _| player.list.choose(2, list::Choice::Only));
    stage.perform(Act::Mix(SELECTED));
    assert_eq!(stage.list(), ">mono y");
    assert!(turn(&stage) > before);
    // The songs from before are still there, and the music goes on.
    let before = turn(&stage);
    let back = "Go back to your playlist";
    assert!(names(&mut stage, Menu::Now).contains(&back.into()));
    stage.perform(Act::OtherList);
    assert_eq!(
        (stage.list(), turn(&stage)),
        ("a tone >mono b".into(), before)
    );
    assert_eq!(stage.words(), "Your playlist is there again");
    assert!(names(&mut stage, Menu::Now).contains(&"Go back to the mix".into()));
    stage.perform(Act::OtherList);
    assert_eq!((stage.list(), turn(&stage)), (">mono y".into(), before));
    assert_eq!(stage.words(), "The mix is there again");
}

#[gpui::test]
fn the_playlist_from_before_a_mix_is_saved(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b tone"), cx);
    // Without another list there is nothing to go to.
    stage.perform(Act::OtherList);
    assert_eq!(stage.list(), "a b tone");
    assert!(!stage.read(|player| player.settings.is_mix));
    // The song itself does not have to be in the answer, or where it belongs.
    set_mix(&stage, "x tone y");
    let song = Song {
        path: "Liked songs/tone.m4a".into(),
        ..song("tone")
    };
    let mixed = song.clone();
    stage.update(|player, _, cx| drop(player.mix_of(mixed, cx)));
    assert_eq!(stage.list(), ">tone x y");
    assert_eq!(stage.state(), State::Playing);
    let first = stage.read(|player| player.list.entries()[0].song.clone());
    assert_eq!(first, song);
    stage.perform(Act::Stop);
    stage.update(|player, _, _| player.save());
    let saved = stage.saved();
    assert!(saved.is_mix);
    assert_eq!(saved.other_songs, tunes("a b tone"));

    let mut stage = Stage::new(&saved, cx);
    assert_eq!(stage.list(), ">tone x y");
    let ids = |stage: &Stage| {
        stage.read(|player| {
            let entries = player.list.entries().iter();
            entries.map(|entry| entry.id).collect::<Vec<_>>()
        })
    };
    let mix = ids(&stage);
    stage.perform(Act::OtherList);
    // Without music, no song has to go on.
    assert_eq!(stage.list(), "a b tone");
    assert!(ids(&stage).iter().all(|id| !mix.contains(id)));
    stage.update(|player, _, _| player.save());
    assert_eq!(stage.saved().other_songs.len(), 3);
    assert!(!stage.saved().is_mix);
}

/// There is only place for one, and a mix is easy to get again. A playlist is not.
#[gpui::test]
fn a_playlist_is_not_lost_after_a_mix(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    let mix = |stage: &mut Stage, songs| {
        set_mix(stage, songs);
        let first = tunes(songs).remove(0);
        stage.update(|player, _, cx| drop(player.mix_of(first, cx)));
    };
    let now = |stage: &Stage| {
        let kinds = |player: &Player| (player.settings.is_mix, player.settings.is_other_mix);
        (stage.list(), stage.read(kinds))
    };
    // There was nothing before the first mix. Each one after it keeps the last one.
    mix(&mut stage, "tone x");
    stage.perform(Act::OtherList);
    assert_eq!(now(&stage), (">tone x".into(), (true, false)));
    for (songs, before) in [("mono y", "tone >mono x"), ("tone z", "mono >tone y")] {
        mix(&mut stage, songs);
        stage.perform(Act::OtherList);
        assert_eq!(now(&stage), (before.into(), (true, true)));
        assert_eq!(stage.words(), "The other mix is there now");
        assert!(names(&mut stage, Menu::Now).contains(&"Go to the other mix".into()));
        stage.perform(Act::OtherList);
    }
    stage.perform(Act::Stop);
    for way in [Act::Clear, Act::OpenList] {
        // Someone makes a playlist, which is worth more.
        if way == Act::Clear {
            stage.perform(way);
            stage.update(|player, _, cx| player.add(tunes("a b"), false, cx));
        } else {
            let path = stage.fake.path("list.m3u");
            std::fs::write(&path, "https://music.youtube.com/watch?v=0123456789a\n").unwrap();
            stage.update(|player, _, cx| player.open_path(&path, cx));
        }
        let before = stage.list();
        assert!(!now(&stage).1.0);
        for songs in ["tone x", "mono y"] {
            mix(&mut stage, songs);
            stage.perform(Act::Stop);
        }
        stage.perform(Act::OtherList);
        assert_eq!(now(&stage), (before, (false, true)));
    }
    // Someone can also make another playlist in the place of the mix.
    stage.perform(Act::OtherList);
    stage.perform(Act::Clear);
    stage.update(|player, _, cx| player.add(tunes("b"), false, cx));
    let other = "Go to your other playlist";
    assert!(names(&mut stage, Menu::Now).contains(&other.into()));
    stage.perform(Act::OtherList);
    assert_eq!(now(&stage).1, (false, false));
    assert_eq!(stage.words(), "Your other playlist is there now");
    // An empty one does not count.
    stage.perform(Act::Clear);
    assert!(names(&mut stage, Menu::Now).contains(&"Go back to your playlist".into()));
    stage.perform(Act::OtherList);
    assert_eq!(stage.words(), "Your playlist is there again");
}

/// The song goes on, wherever it was in the playlist from before.
#[gpui::test]
fn the_song_that_plays_comes_back_too(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a tone b"), cx);
    stage.perform(Act::Songs(1));
    set_mix(&stage, "mono x");
    let song = song("mono");
    stage.update(|player, _, cx| drop(player.mix_of(song, cx)));
    let before = turn(&stage);
    stage.perform(Act::RemoveSelected);
    stage.update(|player, _, _| player.list.choose(0, list::Choice::Only));
    stage.perform(Act::RemoveSelected);
    assert_eq!(stage.list(), "x");
    stage.perform(Act::OtherList);
    assert_eq!(stage.list(), "a tone >mono b");
    // A mix of a song that is only heard does not start it again.
    stage.perform(Act::Clear);
    let song = tunes("mono").remove(0);
    stage.update(|player, _, cx| drop(player.mix_of(song, cx)));
    assert_eq!((stage.list(), turn(&stage)), (">mono x".into(), before));
}

/// It would stop the music that someone chose meanwhile.
#[gpui::test]
fn a_mix_can_come_too_late(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a tone"), cx);
    let late = "This came too late";
    let play = |stage: &mut Stage, wish| {
        let song = tunes("mono").remove(0);
        stage
            .update(|player, _, _| player.play_mix(wish, song, Ok(tunes("x"))))
            .unwrap()
    };
    let wish = stage.update(|player, _, _| player.wish());
    stage.update(|player, _, _| player.play(2));
    assert_eq!(play(&mut stage, wish), late);
    for act in [
        Act::Songs(1),
        Act::Previous,
        Act::Next,
        Act::OtherList,
        Act::FadeOut,
        Act::Stop,
        Act::First,
        Act::Play,
    ] {
        let wish = stage.update(|player, _, _| player.wish());
        stage.perform(act.clone());
        assert_eq!(play(&mut stage, wish), late, "{act:?}");
    }
    assert_eq!(stage.list(), ">a tone");
    // Only the last one counts, whichever comes first.
    stage.update(|player, _, _| player.play(2));
    let wishes = [(); 2].map(|()| stage.update(|player, _, _| player.wish()));
    // What is about the same music does not matter.
    for act in [Act::Louder(1), Act::Pause, Act::Play] {
        stage.perform(act);
    }
    assert_eq!(play(&mut stage, wishes[1]), "Mix of mono");
    assert_eq!(play(&mut stage, wishes[0]), late);
    // Nobody hears of the trouble with an earlier one.
    fail(&stage, "mix", "No network");
    stage.update(|player, _, cx| {
        let _title = player.mix_of(tunes("a").remove(0), cx);
        player.wish();
    });
    assert_eq!(stage.words(), "Looking for songs like a…");
}

#[gpui::test]
fn without_a_mix_there_is_nothing_to_go_back_to(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b"), cx);
    stage.perform(Act::OtherList);
    assert_eq!(stage.list(), "a b");
    assert!(!stage.read(|player| player.settings.is_mix));
}

#[gpui::test]
fn a_song_that_left_the_playlist_has_no_similar_ones(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    set_mix(&stage, "tone x");
    stage.perform(Act::GoOn);
    stage.perform(Act::Play);
    stage.perform(Act::Clear);
    settle_in(&mut stage);
    // It left while they were on their way.
    let turn = turn(&stage);
    stage.update(|player, _, _| similar_come(player, turn, tunes("x")));
    assert_eq!((stage.list(), stage.state()), ("".into(), State::Playing));
}

#[gpui::test]
fn a_mix_that_does_not_come_changes_nothing(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b"), cx);
    stage.perform(Act::Mix(SELECTED));
    assert_eq!(stage.words(), "Select a song in the playlist first");
    stage.keys("ctrl-a");
    set_mix(&stage, "a");
    stage.perform(Act::Mix(SELECTED));
    assert_eq!(stage.words(), "YouTube Music knows no similar songs");
    fail(&stage, "mix", "No network");
    stage.perform(Act::Mix(SELECTED));
    assert_eq!(stage.words(), "No network");
    assert_eq!(
        (stage.list(), stage.state()),
        ("a* b*".into(), State::Stopped)
    );
    assert!(!stage.read(|player| player.settings.is_mix));
}

/// Lets a song play until the player looks for similar ones.
fn settle_in(stage: &mut Stage) {
    stage.listen(2.2);
    stage.tick(2);
}

#[gpui::test]
fn similar_songs_come_after_two_seconds(cx: &TestAppContext) {
    let before = Settings {
        goes_on: true,
        ..settings("tone")
    };
    let mut stage = Stage::new(&before, cx);
    for (seconds, wanted) in [(SETTLED - 0.01, 0), (SETTLED, 1)] {
        stage.update(|player, _, cx| {
            player.list.set_current(Some(1));
            player.status.state = State::Playing;
            player.status.seconds = seconds;
            player.go_on(cx);
        });
        assert_eq!(mixes(&stage).len(), wanted, "{seconds}");
    }
}

#[gpui::test]
fn the_music_goes_on_with_similar_songs(cx: &TestAppContext) {
    let before = Settings {
        goes_on: true,
        ..settings("a tone")
    };
    let mut stage = Stage::new(&before, cx);
    let many: Vec<_> = (0..40).map(|number| format!("n{number}")).collect();
    set_mix(&stage, &format!("tone a {}", many.join(" ")));
    stage.update(|player, _, _| player.play(2));
    stage.listen(0.5);
    assert!(mixes(&stage).is_empty());
    settle_in(&mut stage);
    assert_eq!(mixes(&stage), ["tone"]);
    // Those that are there do not come again.
    let list = stage.list();
    assert!(
        list.starts_with("a >tone n0 n1 ") && list.ends_with(" n24"),
        "{list}"
    );
    assert_eq!(stage.words(), "Goes on with similar songs");
    // The next one plays without a gap.
    assert!(stage.read(|player| player.next.is_some()));
    stage.tick(5);
    assert!(mixes(&stage).is_empty());
}

#[gpui::test]
fn the_music_goes_on_only_when_someone_wants_it(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    set_mix(&stage, "tone x");
    stage.perform(Act::Play);
    stage.perform(Act::GoOn);
    assert_eq!(
        stage.words(),
        "Goes on with similar songs after the playlist"
    );
    for act in [Act::GoOn, Act::Repeat, Act::StopAfter] {
        stage.perform(act.clone());
        settle_in(&mut stage);
        stage.perform(Act::Skip(-5));
        stage.perform(act);
        assert_eq!(stage.list(), ">tone");
    }
    assert!(
        stage
            .fake
            .requests()
            .iter()
            .all(|request| request["do"] != "mix")
    );
    // Nothing to go on with is no reason to ask again and again.
    fail(&stage, "mix", "No network");
    settle_in(&mut stage);
    assert_eq!(stage.words(), "No network");
    stage.tick(3);
    let mixes = stage.fake.requests().into_iter();
    assert_eq!(mixes.filter(|request| request["do"] == "mix").count(), 1);
    stage.perform(Act::GoOn);
    assert_eq!(stage.words(), "Stops after the playlist");
}

#[gpui::test]
fn similar_songs_can_come_late(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a tone"), cx);
    stage.update(|player, _, _| player.play(2));
    let now = turn(&stage);
    let add = |stage: &mut Stage, turn, songs| {
        stage.update(|player, _, _| similar_come(player, turn, tunes(songs)));
        stage.list()
    };
    // Nobody wants them anymore.
    assert_eq!(add(&mut stage, now, "x"), "a >tone");
    stage.perform(Act::GoOn);
    // Another song plays now.
    assert_eq!(add(&mut stage, now - 1, "x"), "a >tone");
    assert_eq!(add(&mut stage, now, "a"), "a >tone");
    assert_eq!(stage.words(), "YouTube Music knows no similar songs");
    // Someone has added other songs.
    stage.update(|player, _, cx| player.add(tunes("b"), false, cx));
    assert_eq!(add(&mut stage, now, "x"), "a >tone b");
    stage.update(|player, _, _| player.list.choose(2, list::Choice::Only));
    stage.perform(Act::RemoveSelected);

    // The last song is over, and so is the wait.
    stage.perform(Act::GoOn);
    listen(&stage.deck, 3.5);
    stage.until("the end", |player| player.status.end == Some(End::Finished));
    stage.perform(Act::GoOn);
    assert_eq!(add(&mut stage, now, "mono"), "a tone >mono");
    assert_eq!(stage.state(), State::Playing);
}

/// The answer comes after the song that someone wanted to be the last one.
#[gpui::test]
fn silence_after_a_song_stays(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.perform(Act::Play);
    let turn = turn(&stage);
    stage.perform(Act::StopAfter);
    listen(&stage.deck, 3.5);
    stage.until("the end", |player| player.status.end == Some(End::Finished));
    set_mix(&stage, "tone x");
    stage.perform(Act::GoOn);
    stage.update(|player, _, _| similar_come(player, turn, tunes("x")));
    stage.tick(3);
    assert_eq!(
        (stage.list(), stage.state()),
        (">tone".into(), State::Stopped)
    );
    let asked = stage.fake.requests().into_iter();
    assert_eq!(asked.filter(|request| request["do"] == "mix").count(), 0);
}

/// Similar songs go on with the music. They do not start it.
#[gpui::test]
fn nothing_goes_on_without_music(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    set_mix(&stage, "mono x");
    stage.perform(Act::GoOn);
    // Someone chooses the last song, and does not play it.
    stage.press(Pane::Main, Act::Next);
    stage.press(Pane::Main, Act::Next);
    stage.tick(3);
    assert_eq!(stage.list(), "tone >mono");
    // This is an earlier end.
    stage.perform(Act::GoOn);
    stage.perform(Act::Play);
    listen(&stage.deck, 3.5);
    stage.until("the end", |player| player.status.end == Some(End::Finished));
    stage.perform(Act::GoOn);
    stage.tick(3);
    assert!(mixes(&stage).is_empty());
    assert_eq!(stage.state(), State::Stopped);
}

/// Much later, someone changes what comes after the last song. It has failed long ago.
#[gpui::test]
fn a_song_that_has_failed_starts_nothing_later(cx: &TestAppContext) {
    let repeats = |repeats, songs| Settings {
        repeats,
        ..settings(songs)
    };
    for (before, act) in [
        (repeats(false, "a b"), Some(Act::GoOn)),
        (repeats(true, "a b"), Some(Act::Repeat)),
        // These are too many, and then someone wants a mix.
        (repeats(false, "a b c d e"), None),
    ] {
        let failures = before.songs.len();
        let goes_on = act != Some(Act::GoOn);
        let mut stage = Stage::new(&Settings { goes_on, ..before }, cx);
        set_mix(&stage, "a tone");
        stage.perform(Act::Play);
        stage.until("failures", |player| player.failures == failures);
        stage.tick(3);
        if let Some(act) = act {
            stage.perform(act);
        } else {
            stage.update(|player, _, _| player.wish());
        }
        stage.tick(3);
        assert!(mixes(&stage).is_empty(), "{failures}");
        assert_eq!(stage.state(), State::Stopped);
    }
}

/// A song can fail so fast that the player knows it before it has counted that.
#[gpui::test]
fn a_failure_is_counted_before_the_music_goes_on(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a b c d e"), cx);
    stage.perform(Act::Play);
    stage.until("failures", |player| player.failures == MOST_FAILURES);
    stage.update(|player, _, cx| {
        // This is how it was before the last one of them was counted.
        player.settings.goes_on = true;
        player.failures -= 1;
        (player.ended, player.similar) = (None, Similar::default());
        player.go_on(cx);
    });
    stage.tick(3);
    assert_eq!(stage.read(|player| player.failures), MOST_FAILURES);
    assert!(mixes(&stage).is_empty());
}

/// A playlist with a song that does not play, and a mix with two of them. The player goes on.
fn mix_without_music(cx: &TestAppContext) -> Stage {
    let mut stage = Stage::new(&settings("a"), cx);
    stage.perform(Act::Play);
    stage.until("the failure", |player| player.failures == 1);
    stage.perform(Act::GoOn);
    set_mix(&stage, "x y");
    stage.update(|player, _, cx| drop(player.mix_of(song("x"), cx)));
    let mut asked = Vec::new();
    eventually("the end of the mix", || {
        stage.tick(1);
        asked.extend(mixes(&stage));
        asked == ["x", "y"]
    });
    assert_eq!(stage.list(), "x! >y!");
    stage
}

/// Someone goes to the playlist from before the mix, and the answer comes for the mix.
#[gpui::test]
fn similar_songs_stay_in_their_playlist(cx: &TestAppContext) {
    let mut stage = mix_without_music(cx);
    let turn = turn(&stage);
    let last = stage.read(|player| player.list.playing().unwrap().id);
    let come = |stage: &mut Stage| {
        stage.perform(Act::OtherList);
        stage.update(|player, _, _| player.add_similar(turn, last, tunes("tone")));
        (stage.list(), stage.state())
    };
    assert_eq!(come(&mut stage), (">a!".into(), State::Stopped));
    // Someone can be back before it comes.
    let playing = ("x! y! >tone".into(), State::Playing);
    assert_eq!(come(&mut stage), playing);
}

/// This happens when a song fails right after another one.
#[gpui::test]
fn another_playlist_does_not_get_a_failure(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("a tone"), cx);
    set_mix(&stage, "x y");
    stage.update(|player, _, cx| drop(player.mix_of(song("x"), cx)));
    assert_eq!(stage.list(), ">x y");
    eventually("the failure", || stage.deck.status().end.is_some());
    stage.update(|player, _, _| {
        player.ask_deck();
        player.change_list();
    });
    stage.tick(3);
    assert_eq!(
        (stage.list(), stage.state()),
        ("a tone".into(), State::Stopped)
    );
}

/// The song that plays is the last one of the mix, and of the playlist from before it.
#[gpui::test]
fn each_playlist_gets_similar_songs(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    stage.perform(Act::Play);
    set_mix(&stage, "x");
    stage.update(|player, _, cx| drop(player.mix_of(song("tone"), cx)));
    stage.update(|player, _, _| player.list.remove(|entry| entry.song.id == "x"));
    // This has nothing new for any of them.
    set_mix(&stage, "tone");
    stage.perform(Act::GoOn);
    settle_in(&mut stage);
    assert_eq!(mixes(&stage), ["tone", "tone"]);
    stage.tick(3);
    assert!(mixes(&stage).is_empty());
    stage.perform(Act::OtherList);
    assert_eq!(stage.list(), ">tone");
    stage.tick(3);
    assert_eq!(mixes(&stage), ["tone"]);
}

/// The last song has just failed, and the player knows it only now.
#[gpui::test]
fn another_playlist_starts_no_music(cx: &TestAppContext) {
    let mut stage = mix_without_music(cx);
    stage.update(|player, _, _| player.play(player.list.playing().unwrap().id));
    eventually("the failure", || stage.deck.status().end.is_some());
    stage.perform(Act::OtherList);
    stage.tick(3);
    assert!(mixes(&stage).is_empty());
    assert_eq!(
        (stage.list(), stage.state()),
        (">a!".into(), State::Stopped)
    );
}

/// Someone stops the music while the player looks for similar songs.
#[gpui::test]
fn stopped_music_does_not_go_on(cx: &TestAppContext) {
    for act in [Act::Stop, Act::FadeOut] {
        let mut stage = Stage::new(&settings("tone"), cx);
        stage.perform(Act::GoOn);
        stage.perform(Act::Play);
        let turn = turn(&stage);
        listen(&stage.deck, 3.5);
        stage.until("the end", |player| player.status.end == Some(End::Finished));
        stage.perform(act);
        stage.update(|player, _, _| similar_come(player, turn, tunes("x")));
        let now = (stage.list(), stage.state());
        assert_eq!(now, (">tone".into(), State::Stopped));
    }
}

/// The songs that the player wanted a mix of since the last time.
fn mixes(stage: &Stage) -> Vec<String> {
    let requests = stage.fake.requests().into_iter();
    let songs = requests.filter(|request| request["do"] == "mix");
    songs
        .map(|request| request["song"].as_str().unwrap().to_owned())
        .collect()
}

/// The last song can be the only one that does not play.
#[gpui::test]
fn the_music_goes_on_after_a_song_that_fails(cx: &TestAppContext) {
    let before = Settings {
        goes_on: true,
        ..settings("tone missing")
    };
    let mut stage = Stage::new(&before, cx);
    set_mix(&stage, "tone missing mono");
    stage.perform(Act::Play);
    stage.listen(2.2);
    listen(&stage.deck, 1.3);
    stage.until("a similar song", |player| player.list.current() == Some(2));
    // YouTube can have forgotten the other one.
    assert_eq!(mixes(&stage), ["tone"]);
    assert_eq!(stage.list(), "tone missing! >mono");
    assert_eq!(stage.state(), State::Playing);

    // Nobody has heard one that is in the playlist now.
    stage.update(|player, _, cx| {
        player.list.remove(|_| true);
        player.add(tunes("missing"), true, cx);
    });
    stage.until("a similar song", |player| player.list.current() == Some(1));
    assert_eq!(mixes(&stage), ["missing"]);
    assert_eq!(stage.list(), "missing! >tone mono");
}

/// Something else is wrong then.
#[gpui::test]
fn songs_that_all_fail_have_an_end(cx: &TestAppContext) {
    let before = Settings {
        goes_on: true,
        ..settings("a")
    };
    let nothing = "YouTube Music knows no similar songs";
    for (songs, count, asked, words) in [
        ("a b c d", 4, "a d", nothing),
        ("a b c d e", 5, "a", "e: There is no e"),
        ("a b c d e f", 5, "a", "e: There is no e"),
    ] {
        let mut stage = Stage::new(&before, cx);
        set_mix(&stage, songs);
        stage.perform(Act::Play);
        stage.until("the last song", |player| player.failures == count);
        stage.tick(3);
        assert_eq!(
            (stage.words(), mixes(&stage).join(" ")),
            (words.into(), asked.into())
        );
        assert_eq!(stage.state(), State::Stopped);
    }
}

/// Someone wants silence, even if the song does not play.
#[gpui::test]
fn silence_after_a_song_that_fails_stays(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("missing"), cx);
    set_mix(&stage, "missing tone");
    let has_failed = |player: &Player| player.failures == 1;
    // Nobody wants more songs.
    stage.perform(Act::Play);
    stage.until("the failure", has_failed);
    stage.tick(3);
    // Or not after this one.
    stage.perform(Act::StopAfter);
    stage.perform(Act::Play);
    stage.until("the failure", has_failed);
    stage.perform(Act::GoOn);
    stage.tick(3);
    // Or not anymore.
    stage.update(|player, _, _| player.play(1));
    eventually("the failure", || stage.deck.status().end.is_some());
    stage.perform(Act::Stop);
    stage.tick(3);
    assert!(mixes(&stage).is_empty());
    assert_eq!(stage.list(), ">missing!");
}

/// Someone wants to hear more after all.
#[gpui::test]
fn music_that_does_not_fade_out_goes_on(cx: &TestAppContext) {
    let pause: fn(&mut Stage) = |stage| {
        stage.perform(Act::Pause);
        stage.perform(Act::Play);
    };
    let seek: fn(&mut Stage) = |stage| {
        stage.update(|player, _, _| player.seek(2.5));
        stage.listen(0.1);
    };
    for change in [pause, seek] {
        let mut stage = Stage::new(&settings("tone"), cx);
        let asked = |stage: &Stage| {
            let requests = stage.fake.requests().into_iter();
            requests.filter(|request| request["do"] == "mix").count()
        };
        set_mix(&stage, "tone x");
        stage.perform(Act::Play);
        settle_in(&mut stage);
        stage.perform(Act::FadeOut);
        stage.perform(Act::GoOn);
        stage.tick(3);
        assert_eq!((asked(&stage), stage.state()), (0, State::Playing));
        change(&mut stage);
        stage.tick(5);
        assert_eq!((asked(&stage), stage.list()), (1, ">tone x".into()));
    }
}

/// Someone wanted silence after the song, then at once, and then not at all.
#[gpui::test]
fn the_playlist_goes_on_before_similar_songs(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    stage.perform(Act::GoOn);
    stage.perform(Act::Play);
    stage.perform(Act::StopAfter);
    settle_in(&mut stage);
    stage.perform(Act::FadeOut);
    stage.tick(3);
    assert!(stage.read(|player| player.next.is_none()));
    stage.perform(Act::Pause);
    stage.perform(Act::Play);
    stage.tick(3);
    assert!(stage.read(|player| player.next.is_some()));
    // Also when the deck does not know what comes next.
    stage.update(|player, _, _| player.next = None);
    stage.tick(3);
    let requests = stage.fake.requests().into_iter();
    assert_eq!(requests.filter(|request| request["do"] == "mix").count(), 0);
}

/// Nothing happens at once, so people click again.
#[gpui::test]
fn a_folder_is_added_once(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    answer(&stage, "songs", &json!(tunes("tone b")));
    let folder = |path: &str| Folder {
        path: path.into(),
        name: "F".into(),
        kind: Kind::Playlist,
    };
    stage.update(|player, _, cx| {
        drop(player.add_folder(folder("/one"), false, cx));
        drop(player.add_folder(folder("/one"), true, cx));
    });
    assert_eq!(
        (stage.list(), stage.state()),
        (">tone b".into(), State::Playing)
    );
    // Another one is something else, and so is the same one later.
    stage.update(|player, _, cx| {
        drop(player.add_folder(folder("/one"), false, cx));
        drop(player.add_folder(folder("/two"), false, cx));
    });
    assert_eq!(stage.list(), ">tone b tone b tone b");
    // Nobody hears the trouble of the earlier one twice.
    fail(&stage, "songs", "No network");
    let answers = stage
        .update(|player, _, cx| [(); 2].map(|()| player.add_folder(folder("/one"), false, cx)));
    let answers = answers.map(|answer| answer.now_or_never().unwrap().unwrap());
    let late = Ok("This came too late".into());
    assert_eq!(answers, [late, Err("No network".into())]);
}

/// Winamp still knows it too.
#[gpui::test]
fn a_song_plays_on_after_it_left_the_playlist(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone a"), cx);
    answer(&stage, "likes", &json!(["tone"]));
    stage.perform(Act::Play);
    stage.tick(3);
    let words = stage.words();
    let song = words.strip_prefix("1. ").unwrap().to_owned();
    stage.update(|player, _, _| player.list.choose(0, list::Choice::Only));
    stage.perform(Act::RemoveSelected);
    assert_eq!((stage.list(), stage.words()), ("a".into(), song));
    assert_eq!(names(&mut stage, Menu::Now)[0], "Remove the like");
    stage.perform(Act::KeepForSong);
    assert!(stage.read(|player| player.settings.songs_presets.contains_key("tone")));
    assert!(names(&mut stage, Menu::Presets).contains(&"Forget for this song".into()));
    stage.perform(Act::Like);
    assert_eq!(stage.words(), "Not liked anymore: tone");
    stage.perform(Act::LikeSong("tone".into(), true));
    assert_eq!(stage.words(), "Liked: tone");
    set_mix(&stage, "tone x");
    let before = turn(&stage);
    stage.perform(Act::Mix(NOW));
    let now = (stage.list(), turn(&stage));
    assert_eq!(now, (">tone x".into(), before));
    // Without music, the song is over.
    stage.perform(Act::Clear);
    stage.perform(Act::Stop);
    stage.perform(Act::Like);
    assert_eq!(stage.words(), "No song plays now");
}

/// Nothing is left of a mix without songs.
#[gpui::test]
fn a_new_playlist_is_not_a_mix(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings(""), cx);
    let is_mix = |stage: &Stage| stage.read(|player| player.settings.is_mix);
    let song = || tunes("mono").remove(0);
    let ways: [fn(&mut Player, &mut Context<Player>); 2] = [
        |player, cx| player.add(tunes("a b"), false, cx),
        |player, cx| player.add_next(tunes("a b"), cx),
    ];
    for add in ways {
        set_mix(&stage, "mono x");
        stage.update(|player, _, cx| drop(player.mix_of(song(), cx)));
        // It belongs to the mix.
        stage.update(|player, _, cx| player.add(tunes("y"), false, cx));
        assert!(is_mix(&stage));
        stage.perform(Act::SelectAll);
        stage.perform(Act::RemoveSelected);
        stage.update(|player, _, cx| add(player, cx));
        assert_eq!((stage.list(), is_mix(&stage)), ("a b".into(), false));
        // So a mix keeps it.
        stage.update(|player, _, cx| drop(player.mix_of(song(), cx)));
        stage.perform(Act::Stop);
        stage.perform(Act::OtherList);
        assert_eq!(stage.list(), "a b");
    }
}

/// Someone turns on shuffle while a mix plays.
#[gpui::test]
fn the_playlist_from_before_is_shuffled_too(cx: &TestAppContext) {
    let many: Vec<_> = (0..60).map(|number| format!("n{number}")).collect();
    let mut stage = Stage::new(&settings(&format!("{} tone", many.join(" "))), cx);
    stage.update(|player, _, _| {
        // Far away from the first one in the order from before.
        player.play(61);
        let order = |player: &Player| player.list.neighbor(false, true, true);
        let last = order(player);
        player.list.set_current(last);
        player
            .play_mix(player.similar.wish, song("mono"), Ok(tunes("x")))
            .unwrap();
    });
    stage.perform(Act::Stop);
    stage.perform(Act::Shuffle);
    stage.perform(Act::OtherList);
    assert_eq!(stage.update(|player, _, _| left(player)), 60);
}

/// How many songs come after the current one in the shuffled order.
fn left(player: &mut Player) -> usize {
    let mut count = 0;
    while let Some(next) = player.list.neighbor(true, true, false) {
        player.list.set_current(Some(next));
        count += 1;
    }
    count
}

/// In a shuffled playlist, the first new song is not always the next one.
#[gpui::test]
fn no_similar_song_is_left_out(cx: &TestAppContext) {
    let before = Settings {
        shuffles: true,
        ..settings("tone")
    };
    let mut stage = Stage::new(&before, cx);
    stage.perform(Act::Play);
    let turn = turn(&stage);
    listen(&stage.deck, 3.5);
    stage.until("the end", |player| player.status.end == Some(End::Finished));
    stage.perform(Act::GoOn);
    let more: Vec<_> = (0..20).map(|_| "mono").collect();
    let more = tunes(&more.join(" "));
    stage.update(|player, _, _| similar_come(player, turn, more));
    assert_eq!(stage.state(), State::Playing);
    assert_eq!(stage.update(|player, _, _| left(player)), 19);
}

/// The network can come back, and what someone chose for a moment can end.
#[gpui::test]
fn similar_songs_get_another_chance(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    let asked = |stage: &Stage| {
        let requests = stage.fake.requests().into_iter();
        requests.filter(|request| request["do"] == "mix").count()
    };
    fail(&stage, "mix", "No network");
    stage.perform(Act::GoOn);
    for _ in 0..2 {
        stage.perform(Act::Play);
        settle_in(&mut stage);
        assert_eq!(asked(&stage), 1);
        stage.perform(Act::Stop);
    }
    std::fs::remove_file(stage.fake.path("mix.error")).unwrap();
    set_mix(&stage, "tone x");
    stage.perform(Act::Play);
    let turn = turn(&stage);
    settle_in(&mut stage);
    assert_eq!((asked(&stage), stage.list()), (1, ">tone x".into()));
    stage.update(|player, _, _| {
        player.list.remove(|entry| entry.song.id == "x");
        player.plan();
        player.settings.repeats = true;
        // An answer for an earlier song changes nothing.
        similar_come(player, turn - 1, tunes("y"));
        player.settings.repeats = false;
    });
    stage.tick(3);
    assert_eq!(asked(&stage), 0);
    stage.update(|player, _, _| {
        player.settings.repeats = true;
        similar_come(player, turn, tunes("y"));
        player.settings.repeats = false;
    });
    stage.tick(3);
    assert_eq!((asked(&stage), stage.list()), (1, ">tone x".into()));
}

#[gpui::test]
fn songs_can_play_next(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone a b c"), cx);
    stage.perform(Act::Play);
    stage.keys("tab");
    stage.update(|player, _, _| {
        player.active = Pane::List;
        player.list.choose(3, list::Choice::Only);
    });
    stage.keys("shift-enter");
    assert_eq!(stage.list(), ">tone c* a b");
    stage.update(|player, _, cx| player.add_next(tunes("mono"), cx));
    assert_eq!(stage.list(), ">tone mono c* a b");
    listen(&stage.deck, 3.5);
    stage.until("the next song", |player| player.list.current() == Some(1));
}

/// What the command was asked about likes since the last time.
fn likes(stage: &Stage) -> String {
    let requests = stage.fake.all_requests().into_iter();
    let requests = requests.filter_map(|request| match request["do"].as_str()? {
        "likes" => Some("?".to_owned()),
        "like" => {
            let sign = if request["liked"] == true { "+" } else { "-" };
            Some(format!("{sign}{}", request["song"].as_str()?))
        }
        _ => None,
    });
    requests.collect::<Vec<_>>().join(" ")
}

/// The first time, the account can have thousands of them.
#[gpui::test]
fn a_like_that_takes_a_while_says_why(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    answer(&stage, "likes", &json!([]));
    stage.perform(Act::Play);
    let messages = |stage: &mut Stage| {
        let player = stage.player.clone();
        stage
            .cx
            .update(|_, cx| player.update(cx, |player, cx| player.change_like(cx)));
        let mut messages = Vec::new();
        while stage.cx.executor().tick() {
            messages.push(stage.words());
            if stage.words().starts_with("Looking") {
                // It stays there, so that nobody tries it again.
                stage.cx.update(|_, cx| {
                    player.update(cx, |player, cx| {
                        for _ in 0..=MESSAGE {
                            player.tick(cx);
                        }
                    });
                });
                messages.push(stage.words());
            }
        }
        messages.dedup();
        messages
    };
    let first = messages(&mut stage);
    assert_eq!(first, ["Looking for your liked songs…", "Liked: tone"]);
    let second = messages(&mut stage);
    assert_eq!(second, ["Liked: tone", "Not liked anymore: tone"]);
}

/// Someone is faster than the network.
#[gpui::test]
fn likes_go_one_after_the_other(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    answer(&stage, "likes", &json!([]));
    stage.perform(Act::Play);
    stage.keys("ctrl-a");
    stage.update(|player, _, cx| {
        player.change_like(cx);
        player.change_like(cx);
        player.like_selected(true, cx);
        player.like_song("mono", false, cx);
        player.change_like(cx);
    });
    assert_eq!(likes(&stage), "? +tone -tone +tone +mono -mono -tone");
    assert_eq!(stage.words(), "Not liked anymore: tone");
    // One that fails does not stop those after it.
    fail(&stage, "like", "No network");
    stage.update(|player, _, cx| {
        player.like_song("tone", true, cx);
        player.like_song("mono", true, cx);
    });
    assert_eq!(likes(&stage), "+tone +mono");
}

/// A keyboard repeats a key that someone holds. `desktop.rs` has a test for X11, which does not tell
/// that.
#[gpui::test]
fn a_held_key_asks_once(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    answer(&stage, "likes", &json!([]));
    stage.perform(Act::Play);
    let like = "ctrl-shift-l";
    for (is_held, expected) in [(false, "? +tone"), (true, ""), (true, "")] {
        stage.hold(like, is_held);
        assert_eq!(likes(&stage), expected);
    }
    stage.let_go(like);
    stage.hold(like, false);
    assert_eq!(likes(&stage), "-tone");
    // A mix is another wish, and the volume goes on.
    let before = stage.read(|player| player.settings.volume);
    set_mix(&stage, "tone x");
    let mix = "ctrl-shift-m";
    for (key, is_held) in [(mix, false), (mix, true), ("down", false), ("down", true)] {
        stage.hold(key, is_held);
    }
    let asked = stage.fake.requests().into_iter();
    assert_eq!(asked.filter(|request| request["do"] == "mix").count(), 1);
    assert_eq!(stage.read(|player| player.settings.volume), before - 4);
}

#[gpui::test]
fn songs_can_be_liked(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono x"), cx);
    stage.keys("ctrl-shift-l");
    assert_eq!(stage.words(), "No song plays now");
    answer(&stage, "likes", &json!(["mono"]));
    stage.perform(Act::Play);
    stage.tick(3);
    assert_eq!(likes(&stage), "?");
    assert_eq!(names(&mut stage, Menu::Now)[0], "Like");
    stage.keys("ctrl-shift-l");
    assert_eq!(
        (stage.words(), likes(&stage)),
        ("Liked: tone".into(), "+tone".into())
    );
    assert_eq!(names(&mut stage, Menu::Now)[0], "Remove the like");

    // Several songs have a menu for this, so that nobody changes them by accident.
    stage.keys("ctrl-a");
    let song = names(&mut stage, Menu::Song);
    assert!(song.contains(&"Likes of 3 songs".into()), "{song:?}");
    let both = ["Like 3 songs", "Remove the likes of 3 songs"];
    assert_eq!(names(&mut stage, Menu::Likes), both);
    // Someone can have changed them elsewhere, so all of them are sent.
    stage.perform(Act::LikeSelected(true));
    assert_eq!(
        (stage.words(), likes(&stage)),
        ("Liked: 3 songs".into(), "+tone +mono +x".into())
    );
    stage.perform(Act::LikeSelected(false));
    assert_eq!(stage.words(), "Not liked anymore: 3 songs");
    assert_eq!(likes(&stage), "-tone -mono -x");
    assert_eq!(names(&mut stage, Menu::Now)[0], "Like");

    // The first one that does not work is the last one.
    fail(&stage, "like", "No network");
    stage.perform(Act::LikeSelected(true));
    assert_eq!(
        (stage.words(), likes(&stage)),
        ("Likes: No network".into(), "+tone".into())
    );
    assert_eq!(names(&mut stage, Menu::Now)[0], "Like");
}

/// The menu was about another song, or did not know the likes yet.
#[gpui::test]
fn a_menu_does_what_it_says(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    answer(&stage, "likes", &json!(["tone"]));
    stage.perform(Act::First);
    let open = |stage: &mut Stage| {
        let spot = stage.place(Pane::Main, &Control::Words);
        stage.down(Pane::Main, spot, |event| event.button = MouseButton::Right);
    };
    open(&mut stage);
    assert_eq!(names(&mut stage, Menu::Now)[0], "Like");
    stage.pick("Like");
    assert_eq!(stage.words(), "Liked: tone");
    assert_eq!(names(&mut stage, Menu::Now)[0], "Remove the like");
    open(&mut stage);
    stage.update(|player, _, _| player.play(2));
    stage.pick("Remove the like");
    assert_eq!(stage.words(), "Not liked anymore: tone");
    stage.update(|player, _, _| player.list.choose(1, list::Choice::Only));
    let song = names(&mut stage, Menu::Song);
    assert!(song.contains(&"Like".into()), "{song:?}");
    stage.perform(Act::LikeSelected(true));
    assert_eq!(stage.words(), "Liked: mono");
    let song = names(&mut stage, Menu::Song);
    assert!(song.contains(&"Remove the like".into()), "{song:?}");
    stage.perform(Act::LikeSong("gone".into(), true));
    assert_eq!(stage.words(), "This song is not in the playlist anymore");
}

/// Many of them take a while.
#[gpui::test]
fn the_player_says_how_far_it_is(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone mono"), cx);
    let said = stage.update(|player, _, _| {
        let song = song("tone");
        [(1, 1), (1, 2)].map(|step| {
            player.say("before");
            player.liked(&song, true, step);
            player.message.as_ref().unwrap().words.clone()
        })
    });
    assert_eq!(said, ["before", "Likes: 1 of 2"]);
}

/// Songs can be shorter than the answer takes.
#[gpui::test]
fn the_player_asks_for_the_likes_once(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone a"), cx);
    answer(&stage, "likes", &json!(["a"]));
    stage.update(|player, _, cx| {
        for id in [1, 2] {
            player.play(id);
            player.go_on(cx);
        }
    });
    assert_eq!(likes(&stage), "?");
    assert_eq!(names(&mut stage, Menu::Now)[0], "Remove the like");
}

#[gpui::test]
fn likes_can_be_unknown(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone a"), cx);
    let asked = |stage: &Stage| {
        let requests = stage.fake.all_requests().into_iter();
        requests.filter(|request| request["do"] == "likes").count()
    };
    fail(&stage, "likes", "No network");
    stage.tick(3);
    assert_eq!(asked(&stage), 0);
    stage.perform(Act::Play);
    stage.tick(3);
    // Nobody has asked for that.
    assert!(!stage.words().contains("No network"));
    assert_eq!(asked(&stage), 1);
    stage.perform(Act::Like);
    assert_eq!(
        (stage.words(), asked(&stage)),
        ("Likes: No network".into(), 1)
    );
    // Someone who says what it should be does not need them.
    stage.perform(Act::LikeSong("tone".into(), true));
    assert_eq!(
        (stage.words(), likes(&stage)),
        ("Liked: tone".into(), "? +tone".into())
    );
    std::fs::remove_file(stage.fake.path("likes.error")).unwrap();
    answer(&stage, "likes", &json!(["tone"]));
    // The next song is another chance.
    stage.perform(Act::Play);
    stage.tick(3);
    assert_eq!(asked(&stage), 1);
    stage.perform(Act::Like);
    assert_eq!(stage.words(), "Not liked anymore: tone");
    stage.perform(Act::Like);
    assert_eq!(asked(&stage), 0);
    assert_eq!(names(&mut stage, Menu::Now)[0], "Remove the like");
}

/// What an earlier account likes says nothing about this one.
#[gpui::test]
fn another_account_has_other_likes(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone a"), cx);
    answer(&stage, "likes", &json!(["tone", "a"]));
    stage.perform(Act::Play);
    stage.tick(3);
    assert_eq!(names(&mut stage, Menu::Now)[0], "Remove the like");
    answer(&stage, "likes", &json!([]));
    let change_browser = stage.browser_change();
    change_browser();
    stage.tick(1);
    assert_eq!(names(&mut stage, Menu::Now)[0], "Like");
    // An answer that was on its way.
    let late = stage.update(|player, _, _| {
        player
            .learned(Ok(["tone".to_owned()].into()), 0)
            .unwrap_err()
    });
    assert_eq!(late.to_string(), "The browser has changed");
    assert_eq!(names(&mut stage, Menu::Now)[0], "Like");
    // Someone else can have asked too, and liked something since.
    stage.perform(Act::Like);
    stage.update(|player, _, _| player.learned(Ok(HashSet::new()), 1).unwrap());
    assert_eq!(names(&mut stage, Menu::Now)[0], "Remove the like");
    // The songs that are left would go to the wrong account.
    stage.fake.all_requests();
    stage.keys("ctrl-a");
    stage.update(|player, _, cx| {
        player.like_selected(false, cx);
        player.like_song("a", true, cx);
        change_browser();
        // This is for the new one.
        player.change_like(cx);
    });
    assert_eq!(
        (stage.words(), likes(&stage)),
        ("Liked: tone".into(), "? +tone".into())
    );
    let changed = "Likes: The browser has changed";
    // One is on its way already.
    stage.perform(Act::Louder(1));
    let player = stage.player.clone();
    stage.cx.update(|_, cx| {
        player.update(cx, |player, cx| player.like_selected(true, cx));
    });
    let executor = stage.cx.executor();
    let mut sent = String::new();
    while !sent.contains('+') {
        assert!(executor.tick());
        sent += &likes(&stage);
    }
    change_browser();
    stage.settle();
    assert_eq!(
        (stage.words(), likes(&stage)),
        (changed.into(), String::new())
    );
    // Those of this account go on, also when only the command starts again.
    stage.update(|player, _, cx| {
        player.like_song("tone", true, cx);
        player.like_song("a", true, cx);
        player.services.music.restart();
        player.look_again(cx);
    });
    assert_eq!(
        (stage.words(), likes(&stage)),
        ("Liked: a".into(), "? +tone +a".into())
    );
    // The command can be the first that knows about another browser.
    std::fs::write(stage.fake.path("browser"), "new").unwrap();
    stage.perform(Act::LikeSong("tone".into(), true));
    assert_eq!(
        (stage.words(), likes(&stage)),
        (changed.into(), "+tone".into())
    );
    stage.perform(Act::LikeSong("tone".into(), true));
    assert_eq!(stage.words(), "Liked: tone");
}

/// The likes can have changed on another device.
#[gpui::test]
fn new_likes_can_be_asked_for(cx: &TestAppContext) {
    let mut stage = Stage::new(&settings("tone"), cx);
    answer(&stage, "likes", &json!([]));
    stage.perform(Act::Play);
    stage.tick(1);
    answer(&stage, "likes", &json!(["tone"]));
    stage.tick(3);
    assert_eq!(likes(&stage), "?");
    assert_eq!(names(&mut stage, Menu::Now)[0], "Like");
    stage.update(|player, _, _| player.forget_likes());
    stage.tick(1);
    assert_eq!(names(&mut stage, Menu::Now)[0], "Remove the like");
}
