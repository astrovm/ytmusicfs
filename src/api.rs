//! The parts of YouTube Music's web API we use: library lists, albums, search, mixes and likes.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use log::{debug, warn};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};

use crate::util::unix_now;
use crate::ytdlp::{Entry, Playlist, YtDlp, video_id};

pub const ORIGIN: &str = "https://music.youtube.com";

const ATTEMPTS: usize = 3;
/// More pages than any library has, so a server that repeats itself cannot trap us.
const MAX_PAGES: usize = 200;
const MAX_RESPONSE_BYTES: u64 = 64 * 1024 * 1024;
/// Asks the search for songs only, exactly as typed.
const SONGS_AS_TYPED: &str = "EgWKAQIIAUICCAFqDBAOEAoQAxAEEAkQBQ%3D%3D";

/// Between the artists of a song and what else is known about it.
const SEPARATOR: &str = " • ";

/// A playlist or album in the library.
#[derive(Clone, Debug, PartialEq)]
pub struct LibraryItem {
    pub id: String,
    pub title: String,
}

/// A song found by a search.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Song {
    pub id: String,
    pub title: String,
    pub artists: Vec<String>,
    pub duration: Option<u64>,
}

/// The video of a song.
#[derive(Clone, Debug, PartialEq)]
pub struct Video {
    pub id: String,
    /// Which moment of the song has which moment of the video, both in milliseconds. From each
    /// one, both go on together until the next. Without any, they begin together.
    pub parts: Vec<(u64, u64)>,
}

pub struct Api {
    http: ureq::Agent,
    origin: String,
    ytdlp: Arc<YtDlp>,
    retry_delay: Duration,
}

impl Api {
    /// `origin` is [`ORIGIN`], or a stand-in for tests.
    pub fn new(origin: &str, ytdlp: Arc<YtDlp>, retry_delay: Duration) -> Self {
        let config = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(60)))
            .timeout_connect(Some(Duration::from_secs(20)));
        Self {
            http: config.build().into(),
            origin: origin.to_owned(),
            ytdlp,
            retry_delay,
        }
    }

    pub fn playlists(&self) -> Result<Vec<LibraryItem>> {
        let items = self
            .library("FEmusic_liked_playlists")
            .context("Failed to fetch library playlists")?;
        // The first tile creates a playlist and has no ID.
        Ok(items.into_iter().filter_map(playlist_item).collect())
    }

    pub fn albums(&self) -> Result<Vec<LibraryItem>> {
        self.library("FEmusic_liked_albums")
            .context("Failed to fetch library albums")
    }

    fn library(&self, page: &str) -> Result<Vec<LibraryItem>> {
        let body = json!({"browseId": page});
        let response = self.call("browse", &body)?;
        if !is_logged_in(&response) {
            bail!("The browser's YouTube Music login is no longer valid. Log in to {ORIGIN} again");
        }
        let contents = response.get("contents").context("Unexpected response")?;
        // An empty library shows a message instead of a grid.
        let Some(mut grid) = find(contents, "gridRenderer") else {
            return Ok(Vec::new());
        };
        let mut items = library_items(&grid["items"]);
        let mut response;
        for _ in 1..MAX_PAGES {
            let next = &grid["continuations"][0]["nextContinuationData"]["continuation"];
            let Some(next) = next.as_str() else {
                break;
            };
            let query = format!("browse?ctoken={next}&continuation={next}");
            response = self.call(&query, &body)?;
            grid = &response["continuationContents"]["gridContinuation"];
            items.extend(library_items(&grid["items"]));
        }
        Ok(items)
    }

    pub fn album(&self, id: &str) -> Result<Playlist> {
        let response = self
            .call("browse", &json!({"browseId": id}))
            .with_context(|| format!("Failed to fetch album {id}"))?;
        parse_album(&response).with_context(|| format!("Unexpected response for album {id}"))
    }

    /// Finds songs, best match first.
    pub fn search(&self, text: &str) -> Result<Vec<Song>> {
        let response = self
            .call("search", &json!({"query": text, "params": SONGS_AS_TYPED}))
            .with_context(|| format!("Failed to search {text:?}"))?;
        let songs = find_all(&response, "musicResponsiveListItemRenderer")
            .into_iter()
            .filter_map(parse_song);
        Ok(songs.collect())
    }

    /// Finds out what a video is called. `None` when YouTube Music does not have it.
    pub fn song(&self, id: &str) -> Result<Option<Song>> {
        let response = self
            .call("music/get_queue", &json!({"videoIds": [id]}))
            .with_context(|| format!("Failed to look up {id}"))?;
        Ok(find(&response, "playlistPanelVideoRenderer").and_then(parse_queued_song))
    }

    /// The mix of a song: first the song, and then similar ones.
    pub fn mix(&self, id: &str) -> Result<Vec<Song>> {
        let body = json!({"videoId": id, "playlistId": format!("RDAMVM{id}")});
        self.queue(body).context("Failed to get the mix")
    }

    /// The mixes that YouTube Music makes for this account.
    pub fn mixes(&self) -> Result<Vec<LibraryItem>> {
        let items = self
            .library("FEmusic_mixed_for_you")
            .context("Failed to fetch your mixes")?;
        let mixes = items.into_iter().filter_map(playlist_item);
        // The liked songs are there too.
        Ok(mixes.filter(|mix| mix.id.starts_with("RD")).collect())
    }

    /// The songs of one of [`Self::mixes`], as they are now.
    pub fn songs_of_mix(&self, id: &str) -> Result<Vec<Song>> {
        self.queue(json!({"playlistId": id}))
            .context("Failed to get the mix")
    }

    /// Finds the video of a song, if it has one.
    pub fn video(&self, id: &str) -> Result<Option<Video>> {
        let body = json!({"videoId": id, "playlistId": format!("RDAMVM{id}")});
        let items = self.queued(body).context("Failed to look for the video")?;
        Ok(items.iter().find_map(|item| parse_video(item, id)))
    }

    /// The songs that the player of the website would play.
    fn queue(&self, body: Value) -> Result<Vec<Song>> {
        let items = self.queued(body)?;
        let songs = items.iter().filter_map(|item| {
            // A song that also has a video comes with it.
            let both = &item["playlistPanelVideoWrapperRenderer"]["primaryRenderer"];
            let item = if both.is_null() { item } else { both };
            let song = &item["playlistPanelVideoRenderer"];
            // Some do not play in this country.
            let plays = song["unplayableText"].is_null();
            plays.then(|| parse_queued_song(song)).flatten()
        });
        Ok(songs.collect())
    }

    /// What is in the list of the player of the website.
    fn queued(&self, mut body: Value) -> Result<Vec<Value>> {
        body["enablePersistentPlaylistPanel"] = json!(true);
        body["isAudioOnly"] = json!(true);
        let response = self.call("next", &body)?;
        let panel = find(&response, "playlistPanelRenderer");
        let panel = panel.context("YouTube Music has none for this")?;
        Ok(panel["contents"].as_array().cloned().unwrap_or_default())
    }

    pub fn like(&self, id: &str) -> Result<()> {
        self.rate("like/like", id)
    }

    pub fn remove_like(&self, id: &str) -> Result<()> {
        self.rate("like/removelike", id)
    }

    fn rate(&self, endpoint: &str, id: &str) -> Result<()> {
        self.call(endpoint, &json!({"target": {"videoId": id}}))?;
        Ok(())
    }

    /// Calls an endpoint, again if YouTube answers with an error page or not at all.
    fn call(&self, endpoint: &str, body: &Value) -> Result<Value> {
        let mut attempt = 1;
        loop {
            match self.call_once(endpoint, body) {
                Ok(value) => return value,
                Err(error) if attempt == ATTEMPTS => return Err(error),
                Err(error) => {
                    warn!("YouTube Music request failed, retrying ({attempt}/{ATTEMPTS}): {error}");
                    std::thread::sleep(self.retry_delay);
                    attempt += 1;
                }
            }
        }
    }

    /// The outer error is worth a retry; the inner one is YouTube's final word.
    fn call_once(&self, endpoint: &str, body: &Value) -> Result<Result<Value>> {
        let session = match self.ytdlp.session() {
            Ok(session) => session,
            Err(error) => return Ok(Err(error)),
        };
        let now = jiff::Timestamp::now();
        let mut body = body.clone();
        body["context"] = json!({
            "client": {
                "clientName": "WEB_REMIX",
                "clientVersion": now.strftime("1.%Y%m%d.01.00").to_string(),
                "hl": "en",
            },
            "user": {},
        });
        let mut response = self
            .http
            .post(format!("{}/youtubei/v1/{endpoint}", self.origin))
            .header("Accept", "*/*")
            .header("Accept-Language", "en-US,en;q=0.5")
            .header("Authorization", authorization(&session.sapisid, unix_now()))
            .header("Content-Type", "application/json")
            .header("Cookie", session.cookies)
            .header("Origin", ORIGIN)
            .header("Referer", format!("{ORIGIN}/"))
            .header("User-Agent", "Mozilla/5.0")
            .header("X-Goog-AuthUser", "0")
            .header("X-Origin", ORIGIN)
            .send(serde_json::to_string(&body)?)?;
        let status = response.status();
        let bytes = response
            .body_mut()
            .with_config()
            .limit(MAX_RESPONSE_BYTES)
            .read_to_vec()?;
        debug!("{endpoint}: HTTP {status}, {} bytes", bytes.len());
        if status.is_client_error() {
            return Ok(Err(anyhow!("HTTP {status}: {}", error_message(&bytes))));
        }
        if !status.is_success() {
            bail!("HTTP {status}");
        }
        let value = serde_json::from_slice(&bytes).context("The response is not JSON")?;
        Ok(Ok(value))
    }
}

/// The video in something from the list of the player, if it is about this song. A song and its
/// video come together, and either can be the first one.
fn parse_video(item: &Value, id: &str) -> Option<Video> {
    let both = &item["playlistPanelVideoWrapperRenderer"];
    let first = if both.is_null() {
        item
    } else {
        &both["primaryRenderer"]
    };
    let second = &both["counterpart"][0];
    let sides = [
        (first, "primaryVideoStartTimeMilliseconds"),
        (
            &second["counterpartRenderer"],
            "counterpartVideoStartTimeMilliseconds",
        ),
    ];
    let id_of = |item: &Value| video_id(&item["playlistPanelVideoRenderer"]["videoId"]);
    let own = sides
        .iter()
        .position(|side| id_of(side.0).as_deref() == Some(id))?;
    let (own, other) = (sides[own], sides[1 - own]);
    if has_pictures(own.0) {
        // Someone wanted to hear a video.
        return Some(Video {
            id: id.to_owned(),
            parts: Vec::new(),
        });
    }
    let video = id_of(other.0).filter(|_| has_pictures(other.0))?;
    let parts = second["segmentMap"]["segment"].as_array();
    let parts = parts.into_iter().flatten();
    let mut parts: Vec<_> = parts
        .map(|part| (milliseconds(&part[own.1]), milliseconds(&part[other.1])))
        .collect();
    parts.sort_unstable();
    Some(Video { id: video, parts })
}

/// Whether this is a real video. Most songs only have the picture of their album.
fn has_pictures(item: &Value) -> bool {
    let kind = find(item, "musicVideoType").and_then(Value::as_str);
    let kind = kind.and_then(|kind| kind.strip_prefix("MUSIC_VIDEO_TYPE_"));
    kind.is_some_and(|kind| ["OMV", "UGC", "OFFICIAL_SOURCE_MUSIC"].contains(&kind))
}

/// YouTube writes large numbers as text, and leaves out a zero.
fn milliseconds(value: &Value) -> u64 {
    let text = || value.as_str()?.parse().ok();
    value.as_u64().or_else(text).unwrap_or(0)
}

/// Signs a request the way the web player does.
fn authorization(sapisid: &str, now: f64) -> String {
    let now = now.floor();
    let digest = Sha1::digest(format!("{now} {sapisid} {ORIGIN}").as_bytes());
    let digest: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("SAPISIDHASH {now}_{digest}")
}

fn error_message(bytes: &[u8]) -> String {
    let value: Value = serde_json::from_slice(bytes).unwrap_or_default();
    let message = value["error"]["message"].as_str();
    message.unwrap_or("no reason given").to_owned()
}

/// Only an explicit "logged out" counts, in case YouTube stops sending the flag.
fn is_logged_in(response: &Value) -> bool {
    !find_all(&response["responseContext"], "params")
        .into_iter()
        .filter_map(Value::as_array)
        .flatten()
        .any(|param| param["key"] == "logged_in" && param["value"] == "0")
}

/// Every value stored under `key`, at any depth. Values in a list keep their order.
fn find_all<'a>(value: &'a Value, key: &str) -> Vec<&'a Value> {
    let mut found = Vec::new();
    // Nesting is bounded: serde_json refuses to parse deeper than 128 levels.
    match value {
        Value::Object(fields) => {
            for (name, value) in fields {
                if name == key {
                    found.push(value);
                } else {
                    found.extend(find_all(value, key));
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                found.extend(find_all(value, key));
            }
        }
        _ => {}
    }
    found
}

fn find<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    find_all(value, key).into_iter().next()
}

/// A playlist, whose page has another ID than its songs.
fn playlist_item(item: LibraryItem) -> Option<LibraryItem> {
    Some(LibraryItem {
        id: item.id.strip_prefix("VL")?.to_owned(),
        title: item.title,
    })
}

fn library_items(items: &Value) -> Vec<LibraryItem> {
    items
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| {
            let title = &item["musicTwoRowItemRenderer"]["title"]["runs"][0];
            let id = &title["navigationEndpoint"]["browseEndpoint"]["browseId"];
            Some(LibraryItem {
                id: id.as_str()?.to_owned(),
                title: title["text"].as_str()?.to_owned(),
            })
        })
        .collect()
}

fn parse_album(response: &Value) -> Option<Playlist> {
    let page = &response["contents"]["twoColumnBrowseResultsRenderer"];
    let header = find(&page["tabs"], "musicResponsiveHeaderRenderer")?;
    let album_artists = every_other(&header["straplineTextOne"]["runs"]);
    let shelf = find(&page["secondaryContents"], "musicShelfRenderer")?;
    let tracks = shelf["contents"].as_array()?;
    let entries = tracks.iter().filter_map(|track| {
        let track = &track["musicResponsiveListItemRenderer"];
        let mut artists = every_other(column(track, 1));
        if artists.is_empty() {
            artists.clone_from(&album_artists);
        }
        let column = &track["fixedColumns"][0]["musicResponsiveListItemFixedColumnRenderer"];
        Some(Entry {
            id: play_button_id(track)?,
            title: first_text(track),
            artist: join_artists(&artists),
            duration: column["text"]["runs"][0]["text"]
                .as_str()
                .and_then(parse_duration),
        })
    });
    let total = header["secondSubtitle"]["runs"][0]["text"].as_str();
    Some(Playlist {
        entries: entries.collect(),
        total: total.and_then(|text| text.split(' ').next()?.parse().ok()),
    })
}

fn parse_song(item: &Value) -> Option<Song> {
    let texts = texts(column(item, 1));
    let details = texts.iter().skip_while(|text| **text != SEPARATOR);
    Some(Song {
        id: play_button_id(item)?,
        title: first_text(item)?,
        artists: artists(&texts),
        // The last one, because an album can be called "4:44".
        duration: details.filter_map(|text| parse_duration(text)).last(),
    })
}

/// Reads a song as the player of the website lists it.
fn parse_queued_song(item: &Value) -> Option<Song> {
    Some(Song {
        id: video_id(&item["videoId"])?,
        title: texts(&item["title"]["runs"]).concat(),
        artists: artists(&texts(&item["longBylineText"]["runs"])),
        duration: parse_duration(&texts(&item["lengthText"]["runs"]).concat()),
    })
}

fn texts(runs: &Value) -> Vec<&str> {
    let runs = runs.as_array().map(Vec::as_slice).unwrap_or_default();
    runs.iter().filter_map(|run| run["text"].as_str()).collect()
}

/// Artists come first, with separators such as " & " between them.
fn artists(texts: &[&str]) -> Vec<String> {
    let mut groups = texts.split(|text| *text == SEPARATOR);
    let artists = groups.next().unwrap_or_default().iter().step_by(2);
    artists.map(|name| (*name).to_owned()).collect()
}

fn play_button_id(item: &Value) -> Option<String> {
    let overlay = &item["overlay"]["musicItemThumbnailOverlayRenderer"]["content"];
    let play = &overlay["musicPlayButtonRenderer"]["playNavigationEndpoint"];
    video_id(&play["watchEndpoint"]["videoId"])
}

fn column(item: &Value, index: usize) -> &Value {
    let column = &item["flexColumns"][index]["musicResponsiveListItemFlexColumnRenderer"];
    &column["text"]["runs"]
}

fn first_text(item: &Value) -> Option<String> {
    column(item, 0)[0]["text"].as_str().map(str::to_owned)
}

/// Names are at even positions, with separators between them.
fn every_other(runs: &Value) -> Vec<String> {
    let runs = runs.as_array().map(Vec::as_slice).unwrap_or_default();
    runs.iter()
        .step_by(2)
        .filter_map(|run| run["text"].as_str().map(str::to_owned))
        .collect()
}

/// One line for all artists. `None` when there are none.
pub fn join_artists(artists: &[String]) -> Option<String> {
    let names: Vec<_> = artists.iter().map(|name| without_topic(name)).collect();
    (!names.is_empty()).then(|| names.join(", "))
}

/// YouTube names the channels it makes for artists "Name - Topic".
pub fn without_topic(name: &str) -> &str {
    name.strip_suffix(" - Topic").unwrap_or(name)
}

/// Reads "m:ss" or "h:mm:ss".
fn parse_duration(text: &str) -> Option<u64> {
    let parts: Vec<u64> = text
        .split(':')
        .map(|part| part.parse().ok())
        .collect::<Option<_>>()?;
    match parts.as_slice() {
        [minutes, seconds] => Some(minutes * 60 + seconds),
        [hours, minutes, seconds] => Some(hours * 3600 + minutes * 60 + seconds),
        _ => None,
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use fake_youtube::{Answer, YouTube, library, library_continuation, logged_out};

    fn start(youtube: &YouTube) -> Api {
        let ytdlp = YtDlp::new(youtube.ytdlp(), "brave").unwrap();
        Api::new(&youtube.origin, Arc::new(ytdlp), Duration::ZERO)
    }

    fn item(id: &str, title: &str) -> LibraryItem {
        LibraryItem {
            id: id.into(),
            title: title.into(),
        }
    }

    #[test]
    fn a_request_looks_like_one_from_the_web_player() {
        let youtube = YouTube::new();
        start(&youtube).playlists().unwrap();
        let requests = youtube.requests("FEmusic_liked_playlists");
        let [request] = requests.as_slice() else {
            panic!("one request");
        };
        let header = |name: &str| request.headers[name].as_str();
        assert_eq!(header("cookie"), "SAPISID=secret/sapisid; SID=secret-sid");
        assert_eq!(header("origin"), ORIGIN);
        assert_eq!(header("x-origin"), ORIGIN);
        assert_eq!(header("content-type"), "application/json");
        assert!(header("authorization").starts_with("SAPISIDHASH "));
        let client = &request.body["context"]["client"];
        assert_eq!(client["clientName"], "WEB_REMIX");
        assert_eq!(client["hl"], "en");
        let version = client["clientVersion"].as_str().unwrap();
        assert_eq!(version.len(), "1.20261224.01.00".len());
        assert!(version.starts_with("1.2") && version.ends_with(".01.00"));
    }

    #[test]
    fn authorization_signs_the_time_the_cookie_and_the_site() {
        // Computed with `sha1sum`.
        assert_eq!(
            authorization("abc", 1_700_000_000.9),
            "SAPISIDHASH 1700000000_2f3ec011e870f3fbd0238c090c2062c208cead32"
        );
    }

    #[test]
    fn playlists_come_from_every_page() {
        let youtube = YouTube::new();
        let first = library(&[("VLPL1", "One")], Some(json!({})), Some("t1"));
        let second = library_continuation(&[("VLPL2", "Two"), ("other", "Not one")], Some("t2"));
        let third = library_continuation(&[("VLPL3", "Three")], None);
        youtube.set_answers("FEmusic_liked_playlists", vec![Answer::Json(first)]);
        youtube.set_answers("ctoken=t1", vec![Answer::Json(second)]);
        youtube.set_answers("ctoken=t2", vec![Answer::Json(third)]);
        assert_eq!(
            start(&youtube).playlists().unwrap(),
            [item("PL1", "One"), item("PL2", "Two"), item("PL3", "Three")]
        );
        let request = &youtube.requests("ctoken=t1")[0];
        assert!(
            request
                .target
                .ends_with("/browse?ctoken=t1&continuation=t1")
        );
        assert_eq!(request.body["browseId"], "FEmusic_liked_playlists");
    }

    #[test]
    fn pages_that_never_end_are_cut_off() {
        let youtube = YouTube::new();
        let first = library(&[("MPREb_1", "One")], None, Some("t1"));
        let again = library_continuation(&[("MPREb_1", "One")], Some("t1"));
        youtube.set_answers("FEmusic_liked_albums", vec![Answer::Json(first)]);
        youtube.set_answers("ctoken=t1", vec![Answer::Json(again)]);
        assert_eq!(start(&youtube).albums().unwrap().len(), MAX_PAGES);
    }

    #[test]
    fn an_empty_library_has_a_message_instead_of_a_grid() {
        let youtube = YouTube::new();
        let empty = json!({"contents": {"messageRenderer": {}}});
        youtube.set_answers("FEmusic_liked_albums", vec![Answer::Json(empty)]);
        assert_eq!(start(&youtube).albums().unwrap(), []);
        youtube.set_answers("FEmusic_liked_albums", vec![Answer::Json(json!({}))]);
        let error = start(&youtube).albums().unwrap_err();
        assert_eq!(
            format!("{error:#}"),
            "Failed to fetch library albums: Unexpected response"
        );
    }

    #[test]
    fn a_login_that_ended_is_an_error_and_not_an_empty_library() {
        let youtube = YouTube::new();
        youtube.set_answers("FEmusic_liked_playlists", vec![Answer::Json(logged_out())]);
        let error = start(&youtube).playlists().unwrap_err();
        assert!(format!("{error:#}").contains("login is no longer valid"));
    }

    #[test]
    fn requests_are_repeated_unless_the_answer_is_final() {
        let good = || Answer::Json(json!({}));
        let html = || Answer::Error(200, "<html>".into());
        let unavailable = || Answer::Error(503, String::new());
        let refused = |body: &str| Answer::Error(400, body.into());
        let ask = |answers: Vec<Answer>| {
            let youtube = YouTube::new();
            youtube.set_answers("like/like", answers);
            let result = start(&youtube).like("a");
            let error = result.err().map(|error| format!("{error:#}"));
            (error, youtube.requests("like/like").len())
        };
        assert_eq!(ask(vec![unavailable(), html(), good()]), (None, 3));
        assert_eq!(ask(vec![Answer::Nothing, good()]), (None, 2));
        let (error, count) = ask(vec![unavailable()]);
        assert_eq!(error.unwrap(), "HTTP 503 Service Unavailable");
        assert_eq!(count, ATTEMPTS);
        let (error, _) = ask(vec![html()]);
        assert!(error.unwrap().starts_with("The response is not JSON"));
        let (error, count) = ask(vec![refused(r#"{"error": {"message": "No such video"}}"#)]);
        assert_eq!(error.unwrap(), "HTTP 400 Bad Request: No such video");
        assert_eq!(count, 1);
        let (error, _) = ask(vec![refused("")]);
        assert_eq!(error.unwrap(), "HTTP 400 Bad Request: no reason given");
    }

    #[test]
    fn a_browser_without_cookies_is_not_asked_again() {
        let youtube = YouTube::new();
        youtube.set_cookies(None);
        let error = start(&youtube).playlists().unwrap_err();
        assert!(format!("{error:#}").contains("Failed to read cookies from brave"));
        assert_eq!(youtube.calls().len(), 1);
    }

    #[test]
    fn likes_name_the_video() {
        let youtube = YouTube::new();
        for key in ["like/like", "like/removelike"] {
            youtube.set_answers(key, vec![Answer::Json(json!({}))]);
        }
        let api = start(&youtube);
        api.like("new").unwrap();
        api.remove_like("old").unwrap();
        let target = |key: &str| youtube.requests(key)[0].body["target"].clone();
        assert_eq!(target("like/like"), json!({"videoId": "new"}));
        assert_eq!(target("like/removelike"), json!({"videoId": "old"}));
    }

    #[test]
    fn album_tracks_fall_back_to_the_album_artists() {
        let youtube = YouTube::new();
        let album = fake_youtube::album(
            &["First", " & ", "Second - Topic"],
            &[
                ("aaaaaaaaaa1", "One", "", 61),
                ("aaaaaaaaaa2", "Two", "Guest", 3599),
            ],
        );
        youtube.set_answers("MPREb_1", vec![Answer::Json(album)]);
        let album = start(&youtube).album("MPREb_1").unwrap();
        let entry = |id: &str, title: &str, artist: &str, duration| Entry {
            id: id.into(),
            title: Some(title.into()),
            artist: Some(artist.into()),
            duration: Some(duration),
        };
        assert_eq!(
            album.entries,
            [
                entry("aaaaaaaaaa1", "One", "First, Second", 61),
                entry("aaaaaaaaaa2", "Two", "Guest", 3599)
            ]
        );
        assert_eq!(album.total, Some(2));
    }

    #[test]
    fn album_errors_name_the_album() {
        let youtube = YouTube::new();
        let api = start(&youtube);
        let error = api.album("MPREb_1").unwrap_err();
        assert!(format!("{error:#}").starts_with("Failed to fetch album MPREb_1: HTTP 404"));
        youtube.set_answers("MPREb_1", vec![Answer::Json(json!({}))]);
        let error = api.album("MPREb_1").unwrap_err();
        assert_eq!(error.to_string(), "Unexpected response for album MPREb_1");
    }

    #[test]
    fn errors_name_the_song() {
        let youtube = YouTube::new();
        let error = start(&youtube).song("aaaaaaaaaa1").unwrap_err();
        let error = format!("{error:#}");
        assert!(
            error.starts_with("Failed to look up aaaaaaaaaa1: HTTP 404"),
            "{error}"
        );
    }

    #[test]
    fn a_song_can_have_a_video() {
        let youtube = YouTube::new();
        let api = start(&youtube);
        let find = |id: &str, kinds: [&str; 2], parts: &[(u64, u64)]| {
            let pair = fake_youtube::pair(["song", "video"], kinds, parts);
            youtube.set_answers("next", vec![Answer::Json(pair)]);
            api.video(id).unwrap()
        };
        let video = |id: &str, parts: &[(u64, u64)]| {
            Some(Video {
                id: id.into(),
                parts: parts.into(),
            })
        };
        // The video can have other parts between those of the song.
        let parts = [(9000, 12_000), (0, 2000), (5000, 0)];
        let sorted = [(0, 2000), (5000, 0), (9000, 12_000)];
        let found = find("song", ["ATV", "OMV"], &parts);
        assert_eq!(found, video("video", &sorted));
        assert_eq!(find("song", ["ATV", "UGC"], &[]), video("video", &[]));
        let kinds = ["ATV", "OFFICIAL_SOURCE_MUSIC"];
        assert_eq!(find("song", kinds, &[]), video("video", &[]));
        // The video can come first.
        let found = {
            let pair = fake_youtube::pair(["video", "song"], ["OMV", "ATV"], &parts);
            youtube.set_answers("next", vec![Answer::Json(pair)]);
            api.video("song").unwrap()
        };
        let turned = [(0, 5000), (2000, 0), (12_000, 9000)];
        assert_eq!(found, video("video", &turned));
        // Whoever plays the video sees that one.
        assert_eq!(find("video", ["ATV", "OMV"], &parts), video("video", &[]));
        // Pictures of an album are no video.
        for kinds in [["ATV", "ATV"], ["ATV", "PODCAST_EPISODE"]] {
            assert_eq!(find("song", kinds, &parts), None);
        }
        assert_eq!(find("else", ["ATV", "OMV"], &parts), None);
        assert_eq!(find("other", ["ATV", "OMV"], &parts), None);
        let asked = youtube.requests("next");
        let body = &asked[0].body;
        assert_eq!(body["videoId"], "song");
        assert_eq!(body["playlistId"], "RDAMVMsong");

        youtube.set_answers("next", vec![Answer::Json(json!({}))]);
        let error = format!("{:#}", api.video("song").unwrap_err());
        let none = "Failed to look for the video: YouTube Music has none for this";
        assert_eq!(error, none);
    }

    #[test]
    fn a_large_answer_is_read_completely() {
        let youtube = YouTube::new();
        let title = "x".repeat(2 * 1024 * 1024);
        let results = fake_youtube::search(&[("aaaaaaaaaa1", &title, "Artist", 61)]);
        youtube.set_answers("search", vec![Answer::Json(results)]);
        assert_eq!(start(&youtube).search("x").unwrap()[0].title, title);
    }

    #[test]
    fn an_album_can_look_like_a_duration() {
        let youtube = YouTube::new();
        let results = fake_youtube::search(&[("aaaaaaaaaa1", "Smile", "First", 290)]);
        let results = results.to_string().replace("An album", "4:44");
        let results = serde_json::from_str(&results).unwrap();
        youtube.set_answers("search", vec![Answer::Json(results)]);
        let songs = start(&youtube).search("smile").unwrap();
        assert_eq!(songs[0].duration, Some(290));
        // So can an artist, and YouTube does not tell every duration.
        let results = fake_youtube::search(&[("aaaaaaaaaa1", "Smile", "First", 290)]);
        let results = results.to_string().replace("First", "4:44");
        let results = serde_json::from_str(&results.replace("4:50", "2006")).unwrap();
        youtube.set_answers("search", vec![Answer::Json(results)]);
        let songs = start(&youtube).search("smile").unwrap();
        assert_eq!(
            (songs[0].artists[0].as_str(), songs[0].duration),
            ("4:44", None)
        );
    }

    #[test]
    fn search_reads_artists_and_duration() {
        let youtube = YouTube::new();
        let results = fake_youtube::search(&[
            ("aaaaaaaaaa1", "One", "First & Second", 61),
            ("not an id", "Bad", "First", 61),
            ("aaaaaaaaaa2", "Two", "First", 3599),
        ]);
        youtube.set_answers("search", vec![Answer::Json(results)]);
        let songs = start(&youtube).search("first one").unwrap();
        let song = |id: &str, title: &str, artists: &[&str], duration| Song {
            id: id.into(),
            title: title.into(),
            artists: artists.iter().map(|&name| name.to_owned()).collect(),
            duration: Some(duration),
        };
        assert_eq!(
            songs,
            [
                song("aaaaaaaaaa1", "One", &["First", "Second"], 61),
                song("aaaaaaaaaa2", "Two", &["First"], 3599)
            ]
        );
        let body = &youtube.requests("search")[0].body;
        assert_eq!(body["query"], "first one");
        assert_eq!(body["params"], SONGS_AS_TYPED);
        youtube.set_answers("search", vec![Answer::Error(400, String::new())]);
        let error = start(&youtube).search("x").unwrap_err();
        assert!(error.to_string().starts_with("Failed to search \"x\""));
    }

    #[test]
    fn durations_have_two_or_three_parts() {
        assert_eq!(parse_duration("3:05"), Some(185));
        assert_eq!(parse_duration("1:02:03"), Some(3723));
        for bad in ["5", "3M plays", "1:2:3:4", "a:05", ""] {
            assert_eq!(parse_duration(bad), None, "{bad}");
        }
    }

    #[test]
    fn artist_names_lose_the_channel_suffix() {
        let names = ["First - Topic".to_owned(), "Second".to_owned()];
        assert_eq!(join_artists(&names).as_deref(), Some("First, Second"));
        assert_eq!(join_artists(&[]), None);
        assert_eq!(without_topic("Topic"), "Topic");
    }
}
