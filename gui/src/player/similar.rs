//! Mixes of similar songs, and the songs that the account likes.

use std::collections::{HashMap, HashSet, VecDeque};

use futures::channel::oneshot;
use gpui::{AppContext as _, AsyncApp, Context, WeakEntity};

use super::list::List;
use super::{MOST_FAILURES, Player, SETTLED, count};
use crate::sound::deck::{End, State};
use crate::sound::music::{CHANGED, Folder, Music, Song};

/// How many similar songs are added at once.
const MORE: usize = 25;

/// Which songs an action is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Which {
    /// The one that plays, or would play.
    Playing,
    /// Those that are selected in the playlist.
    Selected,
}

/// What to say once the music is there, or why it is not.
pub type Answer = oneshot::Receiver<Result<String, String>>;

/// What this knows about YouTube Music.
#[derive(Default)]
pub struct Similar {
    /// The playlist from before a mix, or the mix after someone went back.
    pub other: List,
    /// The song that plays, even when it is not in the playlist anymore.
    pub plays: Option<Song>,
    /// The ID of the last song that someone has heard for some time.
    heard: Option<String>,
    /// The IDs of the liked songs. Nothing until the command has said it.
    likes: Option<HashSet<String>>,
    /// The turn of the deck in which this last asked for them.
    asked_likes: Option<u64>,
    /// Whether the answer is on its way.
    is_learning: bool,
    /// What someone wants to like or not anymore, in this order.
    waiting: VecDeque<Wanted>,
    /// Whether something changes the likes now.
    is_liking: bool,
    /// The account that all of this is about.
    account: u64,
    /// How often someone wanted the songs of each folder.
    folders: HashMap<String, u64>,
    /// The number of the last wish for music. A mix for an earlier one comes too late.
    pub wish: u64,
    /// The turn of the deck, and the last song of the playlist, for which similar songs were looked
    /// for. Once is enough.
    continued: Option<(u64, u64)>,
    /// The turn after which the music was over. What someone changes later does not start it.
    over: Option<u64>,
    /// The turn in which someone wanted silence after it.
    pub stopped: Option<u64>,
}

/// Songs to like or not anymore, and for which account. Without `liked`, it is the opposite of what
/// it is when their turn comes.
struct Wanted {
    songs: Vec<Song>,
    liked: Option<bool>,
    account: u64,
}

/// The way to a playlist or mix, and what someone hears there. It can be one of two.
const fn words(is_mix: bool, has_two: bool) -> [&'static str; 2] {
    match (is_mix, has_two) {
        (true, false) => ["Go back to the mix", "The mix is there again"],
        (true, true) => ["Go to the other mix", "The other mix is there now"],
        (false, false) => ["Go back to your playlist", "Your playlist is there again"],
        (false, true) => [
            "Go to your other playlist",
            "Your other playlist is there now",
        ],
    }
}

impl Player {
    /// Copies of these songs.
    fn chosen_songs(&self, which: Which) -> Vec<Song> {
        match which {
            Which::Playing => self.now().cloned().into_iter().collect(),
            Which::Selected => {
                let selected = self.list.selected();
                selected.map(|entry| entry.song.clone()).collect()
            }
        }
    }

    /// Like [`Self::chosen_songs`], and says it when there are none.
    fn songs_or_say(&mut self, which: Which) -> Vec<Song> {
        let songs = self.chosen_songs(which);
        if songs.is_empty() {
            self.say(match which {
                Which::Playing => "No song plays now",
                Which::Selected => "Select a song in the playlist first",
            });
        }
        songs
    }

    /// Whether the account likes a song, as far as anyone knows.
    pub(super) fn is_liked(&self, id: &str) -> bool {
        let likes = self.similar.likes.as_ref();
        likes.is_some_and(|likes| likes.contains(id))
    }

    /// Finds out which songs the account likes. When that fails, the next song is another chance.
    fn learn_likes(&mut self, cx: &mut Context<Self>) {
        let turn = Some(self.status.turn);
        if self.status.state == State::Stopped
            || self.similar.likes.is_some()
            || self.similar.is_learning
            || std::mem::replace(&mut self.similar.asked_likes, turn) == turn
        {
            return;
        }
        self.similar.is_learning = true;
        let (music, account) = (self.services.music.clone(), self.similar.account);
        let likes = cx.background_spawn(async move { music.likes() });
        cx.spawn(async move |this, cx| {
            let likes = likes.await;
            this.update(cx, |this, _| {
                this.similar.is_learning = false;
                // Nobody has asked for it, so nobody has to know why it did not work.
                this.learned(likes, account).is_ok()
            })
        })
        .detach();
    }

    /// Keeps the likes, unless they are those of an earlier account.
    pub(super) fn learned(
        &mut self,
        likes: Result<HashSet<String>, String>,
        account: u64,
    ) -> anyhow::Result<()> {
        self.check_account(account)?;
        let likes = likes.map_err(anyhow::Error::msg)?;
        // Others can have asked too, and changed some since.
        self.similar.likes.get_or_insert(likes);
        Ok(())
    }

    /// Fails when this is not the account anymore.
    fn check_account(&self, account: u64) -> anyhow::Result<()> {
        anyhow::ensure!(account == self.services.music.account(), CHANGED);
        Ok(())
    }

    /// Notices when the account can be another one.
    pub(super) fn follow_account(&mut self, cx: &mut Context<Self>) {
        if self.similar.account != self.services.music.account() {
            self.look_again(cx);
        }
    }

    /// Forgets which songs the account likes, because that can have changed elsewhere.
    pub fn forget_likes(&mut self) {
        (self.similar.likes, self.similar.asked_likes) = (None, None);
    }

    /// What the account has can be different now.
    pub fn look_again(&mut self, cx: &mut Context<Self>) {
        self.similar.account = self.services.music.account();
        self.forget_likes();
        if let Some(finder) = self.finder.window {
            // It can be closed already.
            let _gone = finder.update(cx, |finder, window, cx| finder.forget(window, cx));
        }
    }

    /// Likes the song that plays, or not anymore.
    pub(super) fn change_like(&mut self, cx: &mut Context<Self>) {
        let songs = self.songs_or_say(Which::Playing);
        self.like(songs, None, cx);
    }

    /// Likes the song with this ID, or not anymore.
    pub(super) fn like_song(&mut self, id: &str, liked: bool, cx: &mut Context<Self>) {
        let is_meant = |song: &&Song| song.id == id;
        let in_list = || self.list.songs().find(is_meant);
        if let Some(song) = self.now().filter(is_meant).or_else(in_list).cloned() {
            self.like(vec![song], Some(liked), cx);
        } else {
            self.say("This song is not in the playlist anymore");
        }
    }

    pub(super) fn like_selected(&mut self, liked: bool, cx: &mut Context<Self>) {
        let songs = self.songs_or_say(Which::Selected);
        self.like(songs, Some(liked), cx);
    }

    /// Likes these songs one after the other, or not anymore. See [`Wanted`].
    fn like(&mut self, songs: Vec<Song>, liked: Option<bool>, cx: &mut Context<Self>) {
        if songs.is_empty() {
            return;
        }
        self.follow_account(cx);
        self.similar.waiting.push_back(Wanted {
            songs,
            liked,
            account: self.similar.account,
        });
        if std::mem::replace(&mut self.similar.is_liking, true) {
            return;
        }
        let music = self.services.music.clone();
        cx.spawn(async move |this, cx| {
            while let Some(wanted) = this.update(cx, |this, _| this.next_likes())? {
                let result = change_likes(&this, &music, wanted, cx).await;
                this.update(cx, |this, cx| {
                    this.say(result.unwrap_or_else(|error| format!("Likes: {error}")));
                    cx.notify();
                })?;
            }
            anyhow::Ok(())
        })
        .detach();
    }

    /// The likes that come now. Without any, the next ones have to start again.
    fn next_likes(&mut self) -> Option<Wanted> {
        let next = self.similar.waiting.pop_front();
        self.similar.is_liking = next.is_some();
        next
    }

    /// Remembers that a like has changed. With several, this says how far it is.
    pub(super) fn liked(&mut self, song: &Song, liked: bool, (number, count): (usize, usize)) {
        if let Some(likes) = &mut self.similar.likes {
            if liked {
                likes.insert(song.id.clone());
            } else {
                likes.remove(&song.id);
            }
        }
        if count > 1 {
            self.say(format!("Likes: {number} of {count}"));
        }
    }

    /// Plays a mix of the first of these songs.
    pub(super) fn mix(&mut self, which: Which, cx: &mut Context<Self>) {
        if let Some(song) = self.songs_or_say(which).into_iter().next() {
            // What it says is in the title.
            let _title = self.mix_of(song, cx);
        }
    }

    /// Plays this song and similar ones, instead of what is in the playlist.
    pub fn mix_of(&mut self, song: Song, cx: &mut Context<Self>) -> Answer {
        self.say(format!("Looking for songs like {}…", song.title));
        let (wish, id) = (self.wish(), song.id.clone());
        self.get(
            move |music| music.mix(&id),
            move |this, songs, _| this.play_mix(wish, song, songs),
            cx,
        )
    }

    /// Adds all songs of a playlist, album or mix, and can play the first one. Nothing happens at
    /// once, so people click again: only the last time counts.
    pub fn add_folder(&mut self, folder: Folder, plays: bool, cx: &mut Context<Self>) -> Answer {
        let wish = plays.then(|| self.wish());
        let path = folder.path.clone();
        let count = self.similar.folders.entry(path.clone()).or_default();
        *count += 1;
        let number = *count;
        self.get(
            move |music| music.songs(&folder.path),
            move |this, songs, cx| {
                if this.similar.folders.get(&path) != Some(&number) {
                    return Ok(LATE.into());
                }
                let songs = songs.inspect_err(|error| this.say(error.as_str()))?;
                let words = added(songs.len());
                this.add(songs, wish == Some(this.similar.wish), cx);
                Ok(words)
            },
            cx,
        )
    }

    /// Asks the command for songs. Nobody has to wait for the answer: what is done with them does
    /// not depend on the window that wanted them.
    fn get(
        &mut self,
        request: impl FnOnce(&Music) -> Result<Vec<Song>, String> + Send + 'static,
        done: impl FnOnce(
            &mut Self,
            Result<Vec<Song>, String>,
            &mut Context<Self>,
        ) -> Result<String, String>
        + 'static,
        cx: &mut Context<Self>,
    ) -> Answer {
        let music = self.services.music.clone();
        let songs = cx.background_spawn(async move { request(&music) });
        let (tell, answer) = oneshot::channel();
        cx.spawn(async move |this, cx| {
            let songs = songs.await;
            this.update(cx, |this, cx| {
                // Nobody has to hear it.
                let _heard = tell.send(done(this, songs, cx));
                cx.notify();
            })
        })
        .detach();
        cx.notify();
        answer
    }

    /// Someone wants other music now. This is its number for [`Self::play_mix`].
    pub(super) const fn wish(&mut self) -> u64 {
        // Songs that did not work before that do not matter.
        self.failures = 0;
        self.similar.wish += 1;
        self.similar.wish
    }

    /// Plays a song and these similar ones, unless someone wanted something else meanwhile.
    /// Returns what to say.
    pub(super) fn play_mix(
        &mut self,
        wish: u64,
        song: Song,
        songs: Result<Vec<Song>, String>,
    ) -> Result<String, String> {
        if wish != self.similar.wish {
            return Ok(LATE.into());
        }
        let mut songs = songs.inspect_err(|error| self.say(error.as_str()))?;
        songs.retain(|other| other.id != song.id);
        if songs.is_empty() {
            self.say(NOTHING);
            return Ok(NOTHING.into());
        }
        self.follow();
        let playing = self.similar.plays.as_ref().map(|song| &song.id);
        let plays = self.status.state != State::Stopped && playing == Some(&song.id);
        let name = song.title.clone();
        songs.insert(0, song);
        let mut before = List::default();
        self.list.swap(&mut before);
        let was_mix = std::mem::replace(&mut self.settings.is_mix, true);
        // There is only place for one, and a mix is easy to get again.
        let has_playlist = !self.similar.other.is_empty() && !self.settings.is_other_mix;
        let is_worth_less = before.is_empty() || was_mix && has_playlist;
        if !is_worth_less {
            self.similar.other = before;
            self.settings.is_other_mix = was_mix;
        }
        let first = self.list.add(songs);
        self.first_row = 0;
        if plays {
            // The music goes on.
            self.list.set_current(first);
            self.list.shuffle(first);
            self.plan();
        } else {
            // There is always one, because the song itself is in its mix.
            self.play(first.unwrap_or_default());
        }
        let words = format!("Mix of {name}");
        self.say(words.clone());
        Ok(words)
    }

    /// Goes from a mix to the playlist from before it, or to the mix again. The song goes on.
    pub(super) fn change_list(&mut self) {
        if self.similar.other.is_empty() {
            return;
        }
        self.list.swap(&mut self.similar.other);
        let settings = &mut self.settings;
        std::mem::swap(&mut settings.is_mix, &mut settings.is_other_mix);
        let is_stopped = self.status.state == State::Stopped;
        if is_stopped {
            // This one does not start the music when the last song of the other one has failed, also
            // when nobody has counted that.
            self.similar.over = Some(self.status.turn);
            self.ended = self.last_end();
        }
        // The list does not have to have it.
        let song = self.similar.plays.clone();
        if let Some(song) = song.filter(|_| !is_stopped) {
            self.list.hold(song);
        }
        self.plan();
        self.scroll_to(0);
        self.show_current();
        let [_, words] = words(self.settings.is_mix, self.has_two());
        self.say(words);
    }

    /// What the menu calls the way to the other playlist or mix, if there is one.
    pub(super) fn other_name(&self) -> Option<&'static str> {
        let [name, _] = words(self.settings.is_other_mix, self.has_two());
        (!self.similar.other.is_empty()).then_some(name)
    }

    /// Whether there are two playlists or two mixes. An empty one does not count.
    fn has_two(&self) -> bool {
        let is_same = self.settings.is_mix == self.settings.is_other_mix;
        is_same && !self.list.is_empty() && !self.similar.other.is_empty()
    }

    /// Looks for similar songs once the last one of the playlist plays, or does not work, if
    /// someone wants that.
    pub(super) fn go_on(&mut self, cx: &mut Context<Self>) {
        self.learn_likes(cx);
        let is_over = self.status.state == State::Stopped;
        let turn = self.status.turn;
        if is_over {
            if self.last_end() != self.ended {
                // It failed a moment ago, and can be one too many.
                return;
            }
            let was_over = self.similar.over.replace(turn) == Some(turn);
            if was_over || !self.has_failed() || self.failures == MOST_FAILURES {
                return;
            }
        } else if self.status.seconds < SETTLED {
            return;
        } else {
            let song = self.similar.plays.as_ref();
            self.similar.heard = song.map(|song| song.id.clone());
        }
        if self.similar.stopped == Some(turn) {
            if is_over || self.services.deck.is_fading() {
                return;
            }
            // Someone wants to hear more after all.
            self.similar.stopped = None;
            self.plan();
        }
        if self.neighbor(true).is_some() || !self.wants_more() {
            return;
        }
        let Some(last) = self.list.playing() else {
            return;
        };
        let last_id = last.id;
        if self.similar.continued.replace((turn, last_id)) == Some((turn, last_id)) {
            return;
        }
        // YouTube can have forgotten a song that does not work.
        let is_heard = |song: &&Song| Some(&song.id) == self.similar.heard.as_ref();
        let song = self.list.songs().find(is_heard).unwrap_or(&last.song);
        let (music, song) = (self.services.music.clone(), song.id.clone());
        let mix = cx.background_spawn(async move { music.mix(&song) });
        cx.spawn(async move |this, cx| {
            let mix = mix.await;
            this.update(cx, |this, cx| {
                match mix {
                    Ok(songs) => this.add_similar(turn, last_id, songs),
                    Err(error) => this.say(error),
                }
                cx.notify();
            })
        })
        .detach();
    }

    /// Whether the music is over because a song did not work.
    const fn has_failed(&self) -> bool {
        matches!(self.status.end, Some(End::Failed(_)))
    }

    /// Whether the player would go on after the last song. With repeat, there is no last one.
    const fn wants_more(&self) -> bool {
        self.settings.goes_on && !self.settings.stops_after
    }

    /// Adds similar songs after the last one, which plays or played in this turn. This is its ID.
    pub(super) fn add_similar(&mut self, turn: u64, last: u64, mut songs: Vec<Song>) {
        self.follow();
        // Someone can have changed everything meanwhile.
        let is_last = self.status.turn == turn
            && self.similar.stopped != Some(turn)
            && self.list.playing().is_some_and(|entry| entry.id == last)
            && self.neighbor(true).is_none();
        if !is_last || !self.wants_more() {
            // It can be the last one again.
            self.similar
                .continued
                .take_if(|other| *other == (turn, last));
            return;
        }
        let known: HashSet<_> = self.list.songs().map(|song| song.id.clone()).collect();
        songs.retain(|song| !known.contains(&song.id));
        songs.truncate(MORE);
        if self.list.add(songs).is_none() {
            return self.say(NOTHING);
        }
        self.say("Goes on with similar songs");
        if self.has_failed() || self.status.end == Some(End::Finished) {
            // The last song was over before the answer came.
            self.go(true);
        } else {
            self.plan();
        }
    }
}

/// What to say about songs that are in the playlist now.
#[must_use]
pub fn added(songs: usize) -> String {
    match songs {
        0 => "There are no songs here".into(),
        songs => format!("Added to the playlist: {}", count(songs, "song")),
    }
}

/// Likes these songs, or not anymore, and returns what to say then. The first one that does not
/// work is the last one.
async fn change_likes(
    player: &WeakEntity<Player>,
    music: &Music,
    Wanted {
        songs,
        liked,
        account,
    }: Wanted,
    cx: &mut AsyncApp,
) -> anyhow::Result<String> {
    let is_unknown = player.read_with(cx, |player, _| {
        player.check_account(account)?;
        anyhow::Ok(player.similar.likes.is_none())
    })??;
    if is_unknown {
        let music = music.clone();
        let likes = cx.background_spawn(async move { music.likes() });
        player.update(cx, |player, cx| {
            // With thousands of them, it takes a while.
            player.say_for_long("Looking for your liked songs…");
            cx.notify();
        })?;
        let likes = likes.await;
        let learned = player.update(cx, |player, _| player.learned(likes, account))?;
        // Only the opposite has to know what it is now.
        if liked.is_none() {
            learned?;
        }
    }
    let liked = player.read_with(cx, |player, _| {
        let is_liked = |song: &Song| player.is_liked(&song.id);
        liked.unwrap_or_else(|| !songs.iter().all(is_liked))
    })?;
    let words = if liked { "Liked" } else { "Not liked anymore" };
    let (names, count) = (names(&songs), songs.len());
    for (number, song) in (1..).zip(songs) {
        let (music, changed) = (music.clone(), song.clone());
        let change = cx.background_spawn(async move { music.like(&changed, liked, account) });
        change.await.map_err(anyhow::Error::msg)?;
        player.update(cx, |player, cx| {
            player.check_account(account)?;
            player.liked(&song, liked, (number, count));
            cx.notify();
            anyhow::Ok(())
        })??;
    }
    Ok(format!("{words}: {names}"))
}

/// The name of a song, or how many there are.
fn names(songs: &[Song]) -> String {
    match songs {
        [song] => song.name(),
        songs => count(songs.len(), "song"),
    }
}

/// Someone wanted something else meanwhile.
const LATE: &str = "This came too late";
const NOTHING: &str = "YouTube Music knows no similar songs";
