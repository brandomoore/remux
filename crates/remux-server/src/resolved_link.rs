//! Where a release link's redirects end, remembered for a few minutes.
//!
//! A release link often goes through one or more services before it reaches the
//! host holding the file. A player and ffprobe each ask for several ranges, so
//! following the redirects every time costs seconds before the first frame.
//! A remembered address is only a shortcut: whenever it stops serving the same
//! file, the original link is followed again.

use crate::stream::{STREAM_PROXY_CLIENT, is_aiostreams_error_clip};
use std::{sync::LazyLock, time::Duration};

/// Bounds how long a revoked or moved link can be used without asking its
/// service again.
const TTL: Duration = Duration::from_secs(5 * 60);

static LINKS: LazyLock<remux_utils::Store> =
    LazyLock::new(|| remux_utils::Store::new(512));

enum Link {
    Direct {
        url: reqwest::Url,
        total: u64,
    },
    /// The final address did not work on its own, as with one-time links.
    FollowRedirects,
}

pub(crate) fn key(url: &str) -> String {
    use sha2::Digest;
    format!("{:x}", sha2::Sha256::digest(url.as_bytes()))
}

fn is_single_range(range: &str) -> bool {
    range.starts_with("bytes=") && !range.contains(',')
}

/// The whole file's size, from a partial response.
fn total_size(response: &reqwest::Response) -> Option<u64> {
    if response.status() != http::StatusCode::PARTIAL_CONTENT {
        return None;
    }
    response
        .headers()
        .get(http::header::CONTENT_RANGE)?
        .to_str()
        .ok()?
        .rsplit_once('/')?
        .1
        .parse()
        .ok()
}

/// A playlist is fetched for its current contents, and what it lists can be
/// relative to it.
pub(crate) fn is_playlist(headers: &http::HeaderMap) -> bool {
    headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| {
            value
                .to_str()
                .ok()
        })
        .is_some_and(|value| {
            value
                .to_ascii_lowercase()
                .contains("mpegurl")
        })
}

/// Remembers where `url` led, given the response to a ranged request for it
/// that carried no other custom headers.
pub(crate) fn remember(url: &str, response: &reqwest::Response) {
    let Some(total) = total_size(response) else {
        return;
    };
    if response
        .url()
        .as_str()
        == url
        || reqwest::Url::parse(url).is_ok_and(|url| url == *response.url())
        || is_aiostreams_error_clip(response.url())
        || is_playlist(response.headers())
    {
        return;
    }
    LINKS.insert(
        key(url),
        Link::Direct {
            url: response
                .url()
                .clone(),
            total,
        },
        TTL,
    );
}

/// Follow the redirects of `url` for a while instead of its final address.
fn distrust(url: &str) {
    LINKS.save(key(url), Link::FollowRedirects, TTL);
}

/// `range` of the file behind `url`, straight from the host that serves it.
/// `None` when the caller has to follow the original link. `limit` covers the
/// response headers only.
pub(crate) async fn get(
    url: &str,
    range: &str,
    limit: Duration,
) -> Option<reqwest::Response> {
    if !is_single_range(range) {
        return None;
    }
    let link = LINKS.get::<Link>(key(url))?;
    let Link::Direct { url: direct, total } = &*link else {
        return None;
    };
    let request = STREAM_PROXY_CLIENT
        .get(direct.clone())
        .header(http::header::RANGE, range)
        .send();
    if let Ok(Ok(response)) = tokio::time::timeout(limit, request).await {
        if total_size(&response) == Some(*total)
            && !is_aiostreams_error_clip(response.url())
        {
            return Some(response);
        }
        // The caller asked past the end; the address is still good.
        if response.status() == http::StatusCode::RANGE_NOT_SATISFIABLE {
            return None;
        }
    }
    tracing::debug!("final address stopped serving the file, following the link again");
    distrust(url);
    None
}

/// Whether `url` serves a file whose ranges can be read, following its
/// redirects if where they end isn't remembered.
pub(crate) async fn leads_to_file(url: &str, limit: Duration) -> bool {
    if LINKS
        .get::<Link>(key(url))
        .is_some()
    {
        return true;
    }
    let Ok(mut response) = STREAM_PROXY_CLIENT
        .get(url)
        .header(http::header::RANGE, "bytes=0-7")
        .timeout(limit)
        .send()
        .await
    else {
        return false;
    };
    remember(url, &response);
    let is_file = total_size(&response).is_some()
        && !is_aiostreams_error_clip(response.url())
        && !is_playlist(response.headers());
    if is_file {
        // Reading the few bytes leaves the connection open for the player.
        while let Ok(Some(_)) = response
            .chunk()
            .await
        {}
    }
    is_file
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream::{HttpSource, StreamDescriptor};
    use httpmock::{Method::GET, MockServer};

    const LIMIT: Duration = Duration::from_secs(2);

    fn redirect<'a>(server: &'a MockServer, to: &str) -> httpmock::Mock<'a> {
        server.mock(|when, then| {
            when.method(GET)
                .path("/link");
            then.status(302)
                .header("Location", to);
        })
    }

    fn file<'a>(server: &'a MockServer, path: &str, total: u64) -> httpmock::Mock<'a> {
        server.mock(|when, then| {
            when.method(GET)
                .path(path);
            then.status(206)
                .header("Content-Range", format!("bytes 0-7/{total}"))
                .body("abcdefgh");
        })
    }

    async fn play(url: &str, headers: &[(&str, &str)]) -> http::StatusCode {
        let source = HttpSource {
            url: url.into(),
            request_headers: headers
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            response_headers: Default::default(),
        };
        let range = [(
            http::header::RANGE,
            "bytes=0-7"
                .parse()
                .unwrap(),
        )]
        .into_iter();
        source
            .serve_with_downloading_clip(&range.collect(), false)
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn the_check_and_the_player_follow_the_redirects_once() {
        let server = MockServer::start();
        let link = redirect(&server, "/file");
        let file = file(&server, "/file", 5000);
        let url = server.url("/link");
        let store = remux_utils::Store::new(10);
        assert!(
            StreamDescriptor::http(url.clone())
                .available_for_playback(
                    Some(uuid::Uuid::new_v4()),
                    uuid::Uuid::new_v4(),
                    &store
                )
                .await
        );
        for _ in 0..2 {
            assert_eq!(play(&url, &[]).await, 206);
        }
        link.assert_hits(1);
        file.assert_hits(3);
    }

    #[tokio::test]
    async fn links_with_custom_headers_are_always_followed() {
        let server = MockServer::start();
        let link = redirect(&server, "/file");
        file(&server, "/file", 5000);
        for _ in 0..2 {
            play(&server.url("/link"), &[("Referer", "https://example.org")]).await;
        }
        link.assert_hits(2);
    }

    #[tokio::test]
    async fn an_address_that_serves_another_file_is_followed_again() {
        let server = MockServer::start();
        let link = redirect(&server, "/file");
        let mut first = file(&server, "/file", 5000);
        let url = server.url("/link");
        play(&url, &[]).await;
        first.delete();
        let other = file(&server, "/file", 6000);
        for _ in 0..2 {
            assert_eq!(play(&url, &[]).await, 206);
        }
        // Once to find out, then only through the link.
        link.assert_hits(3);
        other.assert_hits(3);
    }

    #[tokio::test]
    async fn error_clips_and_playlists_are_not_remembered() {
        let server = MockServer::start();
        for (path, content_type) in [
            ("/static/download_failed.mp4", "video/mp4"),
            ("/list.m3u8", "application/vnd.apple.mpegurl"),
        ] {
            let mut link = redirect(&server, path);
            server.mock(|when, then| {
                when.path(path);
                then.status(206)
                    .header("Content-Range", "bytes 0-7/5000")
                    .header("Content-Type", content_type)
                    .body("abcdefgh");
            });
            let url = server.url("/link");
            assert!(!leads_to_file(&url, LIMIT).await);
            assert!(
                LINKS
                    .get::<Link>(key(&url))
                    .is_none()
            );
            link.delete();
        }
    }
}
