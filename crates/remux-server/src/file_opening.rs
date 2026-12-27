//! The parts of a release's file that opening it reads, kept for a few minutes.
//!
//! A player and ffprobe both read a file's header and its index, which can be
//! tens of megabytes at either end of the file, before the first frame. ffprobe
//! reads them through this server, so the player that follows gets them from
//! memory while the rest is requested from the file's host.

use crate::{
    db, resolved_link,
    stream::{
        HttpSource, RangeRequest, STREAM_PROXY_CLIENT, StreamDescriptor,
        is_aiostreams_error_clip, resolve_range, stream_link_token,
    },
};
use axum::{body::Body, response::Response};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use http::{HeaderMap, HeaderValue, header};
use std::{
    collections::{BTreeMap, HashMap},
    io,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Room for the index of a long film with many tracks.
const FILE_LIMIT: usize = 32 << 20;
const TOTAL_LIMIT: usize = 96 << 20;
/// How long a file's opening is kept after it was last used.
const TTL: Duration = Duration::from_secs(10 * 60);
/// How much of a file's end players read to find an index or tags there.
const TAIL: u64 = 64 * 1024;
/// Enough of the start to find where a Matroska file keeps its seek index.
const HEAD: u64 = 64 * 1024;
/// A two-hour film's Matroska seek index is 1-2 MB.
const CUES_LIMIT: u64 = 8 << 20;
/// Bounds reading a release's opening ahead of Play.
const FILL_LIMIT: Duration = Duration::from_secs(30);

static OPENINGS: LazyLock<Mutex<Openings>> = LazyLock::new(Default::default);
/// Files a player asked for or [`fill`] read lately. Cancelled by the player.
static PLAYED: LazyLock<Mutex<HashMap<String, (Instant, CancellationToken)>>> =
    LazyLock::new(Default::default);

struct Opening {
    total: u64,
    content_type: Option<HeaderValue>,
    /// Never overlapping, by position in the file.
    parts: BTreeMap<u64, Bytes>,
    size: usize,
    used: Instant,
}

/// A stored stretch of a requested range, from the range's start.
struct Held {
    start: u64,
    end: u64,
    total: u64,
    content_type: Option<HeaderValue>,
    parts: Vec<Bytes>,
}

impl Held {
    /// The first position that isn't stored.
    fn next(&self) -> u64 {
        self.start
            + self
                .parts
                .iter()
                .map(|part| part.len() as u64)
                .sum::<u64>()
    }
}

#[derive(Default)]
struct Openings(HashMap<String, Opening>);

impl Openings {
    /// Stores `chunk`, found at `at` in the file. Returns whether the file is
    /// new here.
    fn insert(
        &mut self,
        key: &str,
        total: u64,
        content_type: Option<&HeaderValue>,
        mut at: u64,
        mut chunk: &[u8],
        now: Instant,
    ) -> bool {
        self.purge(now);
        if self
            .0
            .get(key)
            .is_some_and(|opening| opening.total != total)
        {
            self.0
                .remove(key);
        }
        let new = !self
            .0
            .contains_key(key);
        let opening = self
            .0
            .entry(key.to_string())
            .or_insert_with(|| Opening {
                total,
                content_type: content_type.cloned(),
                parts: BTreeMap::new(),
                size: 0,
                used: now,
            });
        opening.used = now;
        while !chunk.is_empty() {
            let stored_until = opening
                .parts
                .range(..=at)
                .next_back()
                .map(|(start, part)| start + part.len() as u64)
                .filter(|end| *end > at);
            if let Some(end) = stored_until {
                let skip = usize::try_from(end - at)
                    .unwrap_or(usize::MAX)
                    .min(chunk.len());
                at += skip as u64;
                chunk = &chunk[skip..];
                continue;
            }
            let room = opening
                .parts
                .range(at..)
                .next()
                .map_or(usize::MAX, |(start, _)| {
                    usize::try_from(start - at).unwrap_or(usize::MAX)
                });
            let (part, rest) = chunk.split_at(room.min(chunk.len()));
            if opening.size + part.len() > FILE_LIMIT {
                break;
            }
            opening
                .parts
                .insert(at, Bytes::copy_from_slice(part));
            opening.size += part.len();
            at += part.len() as u64;
            chunk = rest;
        }
        while self
            .0
            .values()
            .map(|opening| opening.size)
            .sum::<usize>()
            > TOTAL_LIMIT
        {
            let oldest = self
                .0
                .iter()
                .filter(|(other, _)| *other != key)
                .min_by_key(|(_, opening)| opening.used)
                .map(|(other, _)| other.clone());
            let Some(oldest) = oldest else { break };
            self.0
                .remove(&oldest);
        }
        new
    }

    /// What is stored of `range` from its first byte on.
    fn get(&mut self, key: &str, range: &str, now: Instant) -> Option<Held> {
        self.purge(now);
        let opening = self
            .0
            .get_mut(key)?;
        let RangeRequest::Partial(start, end) =
            resolve_range(Some(range), opening.total)
        else {
            return None;
        };
        let mut parts = Vec::new();
        let mut at = start;
        while at <= end {
            let Some((from, part)) = opening
                .parts
                .range(..=at)
                .next_back()
                .filter(|(from, part)| *from + part.len() as u64 > at)
            else {
                break;
            };
            let until = (from + part.len() as u64).min(end + 1);
            parts.push(part.slice((at - from) as usize..(until - from) as usize));
            at = until;
        }
        if parts.is_empty() {
            return None;
        }
        opening.used = now;
        Some(Held {
            start,
            end,
            total: opening.total,
            content_type: opening
                .content_type
                .clone(),
            parts,
        })
    }

    fn purge(&mut self, now: Instant) {
        self.0
            .retain(|_, opening| now.duration_since(opening.used) < TTL);
    }
}

fn lock() -> std::sync::MutexGuard<'static, Openings> {
    OPENINGS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The first and last position and the whole file's size, from a partial
/// response's headers.
fn content_range(headers: &HeaderMap) -> Option<(u64, u64, u64)> {
    let value = headers
        .get(header::CONTENT_RANGE)?
        .to_str()
        .ok()?
        .strip_prefix("bytes ")?;
    let (range, total) = value.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    Some((
        start
            .parse()
            .ok()?,
        end.parse()
            .ok()?,
        total
            .parse()
            .ok()?,
    ))
}

/// Frees an idle file's memory even if no other file is opened.
fn expire_later(key: String) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(TTL + Duration::from_secs(1)).await;
            let mut openings = lock();
            openings.purge(Instant::now());
            if !openings
                .0
                .contains_key(&key)
            {
                break;
            }
        }
    });
}

/// Stores the body of a partial `response` for `url` as it is read. Only for a
/// link that is requested without custom headers.
pub(crate) fn keep(url: &str, response: Response) -> Response {
    let Some((mut at, _, total)) = (response.status()
        == http::StatusCode::PARTIAL_CONTENT)
        .then(|| content_range(response.headers()))
        .flatten()
    else {
        return response;
    };
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .cloned();
    if resolved_link::is_playlist(response.headers()) {
        return response;
    }
    let key = resolved_link::key(url);
    let (head, body) = response.into_parts();
    let body = body
        .into_data_stream()
        .inspect_ok(move |chunk| {
            let new = lock().insert(
                &key,
                total,
                content_type.as_ref(),
                at,
                chunk,
                Instant::now(),
            );
            at += chunk.len() as u64;
            if new {
                expire_later(key.clone());
            }
        });
    Response::from_parts(head, Body::from_stream(body))
}

/// The part of `held`'s range that isn't stored, from the file's host.
async fn rest(url: &str, held: (u64, u64, u64)) -> io::Result<reqwest::Response> {
    let (start, end, total) = held;
    let range = format!("bytes={start}-{end}");
    let response = match resolved_link::get(url, &range, Duration::from_secs(5)).await {
        Some(response) => response,
        None => {
            let response = STREAM_PROXY_CLIENT
                .get(url)
                .header(header::RANGE, range)
                .send()
                .await
                .map_err(|error| io::Error::other(error.without_url()))?;
            resolved_link::remember(url, &response);
            response
        }
    };
    let same_file = response.status() == http::StatusCode::PARTIAL_CONTENT
        && content_range(response.headers())
            .is_some_and(|(from, _, size)| from == start && size == total)
        && !is_aiostreams_error_clip(response.url());
    if !same_file {
        // The player asks again and then gets whatever the link serves now.
        lock()
            .0
            .remove(&resolved_link::key(url));
        return Err(io::Error::other("the link no longer serves this file"));
    }
    Ok(response)
}

/// `range` of the file behind `url` if its first bytes are stored. The rest is
/// requested right away, so it follows without a pause.
pub(crate) fn serve(url: &str, range: &str) -> Option<Response> {
    let held = lock().get(&resolved_link::key(url), range, Instant::now())?;
    let (next, end) = (held.next(), held.end);
    let mut response = Response::builder()
        .status(http::StatusCode::PARTIAL_CONTENT)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, end - held.start + 1)
        .header(
            header::CONTENT_RANGE,
            format!("bytes {}-{end}/{}", held.start, held.total),
        )
        .header(
            header::CONTENT_TYPE,
            held.content_type
                .unwrap_or(HeaderValue::from_static("application/octet-stream")),
        )
        .body(Body::empty())
        .ok()?;
    // Stops the request when the player hangs up.
    let mut remaining = tokio::task::JoinSet::new();
    if next <= end {
        let url = url.to_string();
        remaining.spawn(async move { rest(&url, (next, end, held.total)).await });
    }
    let parts = held.parts;
    *response.body_mut() = Body::from_stream(async_stream::stream! {
        for part in parts {
            yield io::Result::Ok(part);
        }
        let Some(rest) = remaining.join_next().await else { return };
        match rest.map_err(io::Error::other).flatten() {
            Ok(rest) => {
                let mut rest = rest.bytes_stream();
                while let Some(chunk) = rest.next().await {
                    yield chunk.map_err(|error| io::Error::other(error.without_url()));
                }
            }
            Err(error) => yield Err(error),
        }
    });
    Some(response)
}

/// `range` of the file if all of it is stored.
fn stored(url: &str, range: &str) -> Option<Held> {
    lock()
        .get(&resolved_link::key(url), range, Instant::now())
        .filter(|held| held.next() > held.end)
}

/// This server's address for the release behind an HTTP link, for ffprobe.
/// What it reads there is kept.
pub(crate) fn probe_input(id: Uuid, port: u16) -> String {
    format!(
        "http://127.0.0.1:{port}/stream/{id}?token={}&keep=true",
        stream_link_token(id)
    )
}

/// Runs `probe` on `input`, this server's address for `url`, then on `url`
/// itself if that fails. ffprobe reads a large index several times slower over
/// HTTPS and follows every redirect again for each seek. Must run on a blocking
/// thread of the runtime.
pub(crate) fn probe<T>(
    url: &str,
    input: &str,
    timeout: Duration,
    probe: impl Fn(&str, Duration) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let started = Instant::now();
    // A dead or placeholder link goes to `url` alone, to be told apart there.
    if url.starts_with("http")
        && (stored(url, "bytes=0-7").is_some()
            || tokio::runtime::Handle::current()
                .block_on(resolved_link::leads_to_file(url, timeout / 2)))
    {
        // Leaves time for the link itself.
        let left = timeout.saturating_sub(started.elapsed());
        if let Ok(probed) = probe(input, left * 2 / 3) {
            return Ok(probed);
        }
    }
    probe(url, timeout.saturating_sub(started.elapsed()))
}

/// Reads `range` of the file into the store.
async fn read(source: &HttpSource, range: String) -> anyhow::Result<()> {
    if stored(&source.url, &range).is_some() {
        return Ok(());
    }
    let mut headers = HeaderMap::new();
    headers.insert(header::RANGE, range.parse()?);
    let response = source
        .serve_with_downloading_clip(&headers, false)
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    anyhow::ensure!(
        response.status() == http::StatusCode::PARTIAL_CONTENT,
        "answered {}",
        response.status()
    );
    let mut body = keep(&source.url, response)
        .into_body()
        .into_data_stream();
    while body
        .try_next()
        .await?
        .is_some()
    {}
    Ok(())
}

fn played(url: &str) -> CancellationToken {
    let now = Instant::now();
    let mut played = PLAYED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    played.retain(|_, (used, _)| now.duration_since(*used) < TTL);
    let (used, token) = played
        .entry(resolved_link::key(url))
        .or_insert_with(|| (now, CancellationToken::new()));
    *used = now;
    token.clone()
}

/// Called when a player asks for the file. [`fill`] would only compete with it
/// for the host from here on; what is already stored is still served.
pub(crate) fn player_opens(url: &str) {
    played(url).cancel();
}

/// Raises the flag when dropped, so an abandoned fill takes its ffprobe along.
struct StopProbe(Arc<AtomicBool>);

impl Drop for StopProbe {
    fn drop(&mut self) {
        self.0
            .store(true, Ordering::Relaxed);
    }
}

/// Stores what a player reads when it opens `release` or resumes it, unless a
/// probe just did. Does nothing for a link that needs custom headers, and stops
/// once a player asks for the file itself.
pub(crate) async fn fill(release: &db::Media, port: u16) {
    let Some(StreamDescriptor::Http {
        url,
        request_headers,
        ..
    }) = release
        .stream_info
        .as_ref()
        .map(|si| &si.descriptor)
    else {
        return;
    };
    if !request_headers.is_empty() {
        return;
    }
    let source = HttpSource {
        url: url.clone(),
        request_headers: Default::default(),
        response_headers: Default::default(),
    };
    let fill = async {
        if stored(url, "bytes=0-7").is_none() {
            // A host that ignores ranges would send whole files.
            if !resolved_link::leads_to_file(url, FILL_LIMIT / 2).await {
                return Ok(());
            }
            // Only ffprobe knows which parts this container needs; its answer
            // is already known.
            let input = probe_input(release.id, port);
            let stop = StopProbe(Default::default());
            let cancel = stop
                .0
                .clone();
            tokio::task::spawn_blocking(move || {
                crate::playback::probe::cancelled_by(cancel, || {
                    crate::playback::probe::probe_media_with(
                        &input,
                        None,
                        Some(FILL_LIMIT),
                    )
                    .map(drop)
                })
            })
            .await??;
        }
        read(&source, format!("bytes=-{TAIL}")).await?;
        let Some(head) = stored(url, &format!("bytes=0-{}", HEAD - 1)) else {
            return Ok(());
        };
        let Some(cues) = crate::mkv_lean::cues_offset(
            &head
                .parts
                .concat(),
        ) else {
            return Ok(());
        };
        read(&source, format!("bytes={cues}-{}", cues + 15)).await?;
        let size = stored(url, &format!("bytes={cues}-{}", cues + 15))
            .and_then(|start| {
                crate::mkv_lean::cues_span(
                    &start
                        .parts
                        .concat(),
                )
            })
            .filter(|size| *size <= CUES_LIMIT);
        if let Some(size) = size {
            read(&source, format!("bytes={cues}-{}", cues + size - 1)).await?;
        }
        anyhow::Ok(())
    };
    let played = played(url);
    let fill = async {
        tokio::select! {
            biased;
            () = played.cancelled() => Ok(()),
            result = fill => result,
        }
    };
    match tokio::time::timeout(FILL_LIMIT, fill).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::debug!(id = %release.id, %error, "opening not kept"),
        Err(_) => tracing::debug!(id = %release.id, "keeping the opening timed out"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use httpmock::{Method::GET, MockServer};

    const LIMIT: Duration = Duration::from_secs(2);

    fn file() -> Vec<u8> {
        (0..=255u8)
            .cycle()
            .take(1000)
            .collect()
    }

    /// Answers exactly `range` of a file of `total` bytes.
    fn part<'a>(
        server: &'a MockServer,
        (start, end): (usize, usize),
        total: usize,
    ) -> httpmock::Mock<'a> {
        server.mock(|when, then| {
            when.method(GET)
                .path("/file")
                .header("range", format!("bytes={start}-{end}"));
            then.status(206)
                .header("Content-Type", "video/x-matroska")
                .header("Content-Range", format!("bytes {start}-{end}/{total}"))
                .body(&file()[start..=end]);
        })
    }

    fn source(url: String) -> HttpSource {
        HttpSource {
            url,
            request_headers: Default::default(),
            response_headers: Default::default(),
        }
    }

    async fn play(source: &HttpSource, range: &str) -> Response {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::RANGE,
            range
                .parse()
                .unwrap(),
        );
        source
            .serve_with_downloading_clip(&headers, false)
            .await
            .unwrap()
    }

    async fn body(response: Response) -> Result<Bytes, axum::Error> {
        axum::body::to_bytes(response.into_body(), usize::MAX).await
    }

    #[tokio::test]
    async fn stored_bytes_are_joined_to_the_rest_of_the_range() {
        let server = MockServer::start();
        let source = source(server.url("/file"));
        let head = part(&server, (0, 99), 1000);
        let tail = part(&server, (900, 999), 1000);
        for range in ["bytes=0-99", "bytes=900-999"] {
            read(&source, range.into())
                .await
                .unwrap();
        }
        let rest = part(&server, (100, 299), 1000);
        for (range, from, to) in [
            ("bytes=0-49", 0, 49),
            ("bytes=20-299", 20, 299),
            ("bytes=-50", 950, 999),
            ("bytes=940-", 940, 999),
        ] {
            let response = play(&source, range).await;
            assert_eq!(response.status(), 206);
            let headers = response.headers();
            assert_eq!(
                headers[header::CONTENT_RANGE],
                format!("bytes {from}-{to}/1000")
            );
            assert_eq!(headers[header::CONTENT_LENGTH], (to - from + 1).to_string());
            assert_eq!(headers[header::CONTENT_TYPE], "video/x-matroska");
            assert_eq!(
                body(response)
                    .await
                    .unwrap(),
                file()[from..=to],
                "{range}"
            );
        }
        head.assert_hits(1);
        tail.assert_hits(1);
        rest.assert_hits(1);
    }

    #[tokio::test]
    async fn a_changed_file_ends_the_response_and_is_forgotten() {
        let server = MockServer::start();
        let source = source(server.url("/file"));
        part(&server, (0, 99), 1000);
        read(&source, "bytes=0-99".into())
            .await
            .unwrap();
        part(&server, (100, 199), 999);
        let response = play(&source, "bytes=0-199").await;
        assert!(
            body(response)
                .await
                .is_err()
        );
        assert!(stored(&source.url, "bytes=0-7").is_none());
    }

    #[tokio::test]
    async fn ordinary_playback_and_links_with_headers_leave_the_store_alone() {
        let server = MockServer::start();
        let mut source = source(server.url("/file"));
        let part = part(&server, (0, 99), 1000);
        body(play(&source, "bytes=0-99").await)
            .await
            .unwrap();
        assert!(stored(&source.url, "bytes=0-7").is_none());
        read(&source, "bytes=0-99".into())
            .await
            .unwrap();
        source
            .request_headers
            .insert("Referer".into(), "https://example.org".into());
        body(play(&source, "bytes=0-99").await)
            .await
            .unwrap();
        part.assert_hits(3);
    }

    #[test]
    fn overlapping_parts_are_stored_once_and_limits_hold() {
        let now = Instant::now();
        let mut openings = Openings::default();
        let file = file();
        for (at, to) in [(100, 200), (300, 400), (50, 350), (0, 1000)] {
            openings.insert("a", 1000, None, at as u64, &file[at..to], now);
        }
        assert_eq!(openings.0["a"].size, 1000);
        let held = openings
            .get("a", "bytes=10-989", now)
            .unwrap();
        assert_eq!(
            held.parts
                .concat(),
            file[10..990]
        );

        let large = vec![0; FILE_LIMIT];
        openings.insert("a", 1 << 40, None, 0, &large, now);
        openings.insert("a", 1 << 40, None, FILE_LIMIT as u64, b"x", now);
        assert_eq!(openings.0["a"].size, FILE_LIMIT);
        for (second, key) in ["b", "c", "a", "d"]
            .into_iter()
            .enumerate()
        {
            let now = now + Duration::from_secs(second as u64 + 1);
            openings.insert(key, 1 << 40, None, 0, &large, now);
        }
        let mut kept: Vec<_> = openings
            .0
            .keys()
            .cloned()
            .collect();
        kept.sort();
        assert_eq!(kept, ["a", "c", "d"]);
        assert!(
            openings
                .get("d", "bytes=0-", now + Duration::from_secs(4) + TTL)
                .is_none()
        );
        assert!(
            openings
                .0
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_probe_reads_through_this_server_and_falls_back_to_the_link() {
        let server = MockServer::start();
        server.mock(|when, then| {
            when.path("/file");
            then.status(206)
                .header("Content-Range", "bytes 0-7/5000")
                .body("abcdefgh");
        });
        server.mock(|when, then| {
            when.path("/gone");
            then.status(404);
        });
        let run = |url: String, works: String| {
            tokio::task::spawn_blocking(move || {
                let tried = std::cell::RefCell::new(Vec::new());
                let result = probe(&url, "local", LIMIT, |input, _| {
                    tried
                        .borrow_mut()
                        .push(input.to_string());
                    anyhow::ensure!(input == works, "refused");
                    Ok(())
                });
                assert!(result.is_ok());
                tried.into_inner()
            })
        };
        let (url, gone) = (server.url("/file"), server.url("/gone"));
        for (link, works, tried) in [
            (&url, "local", vec!["local"]),
            (&url, url.as_str(), vec!["local", url.as_str()]),
            (&gone, gone.as_str(), vec![gone.as_str()]),
        ] {
            assert_eq!(
                run(link.clone(), works.into())
                    .await
                    .unwrap(),
                tried
            );
        }
    }
}
