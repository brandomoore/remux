<div align="center">
   <img width="200" height="200" src="logo.png" alt="Logo">
</div>

<div align="center">
  <h1><b>Remux</b></h1>
  <p><i>self-hosted media server with a Jellyfin-compatible API</i></p>
<a href="https://discord.gg/rEbhk4RBhs">
    <img src="https://img.shields.io/badge/Talk%20on-Discord-brightgreen">
</a>
</div>

---

Remux is a Jellyfin-compatible media server that brings Stremio add-ons, local files, and WebDAV sources together under one roof. Music streams from its own dedicated pipeline with support for remote sources. Use any Jellyfin client to browse, search, and play without any client changes. Written in Rust.

---

## Features

- **Works with your Jellyfin clients**  
  Infuse, Swiftfin, Jellyfin for Android, and any other Jellyfin-compatible client works without changes.

- **Official client and bundled web UI**  
  Remux has its own client: [remux-client](https://github.com/lostb1t/remux-client). The server also bundles the web version, so you can open it in a browser right away without installing anything.

- **Multiple content sources**  
  Stream from Stremio add-ons, local files, WebDAV servers, or torrents. Mix and match across a single library.

- **Built-in torrent streaming**  
  Stream directly from torrents without a separate client. No downloads required.

- **Independent music pipeline**  
  Music is not tied to Stremio and streams from its own sources, including remote ones.

- **Probe data for streams**  
  Audio and subtitle track selection works out of the box for streamed content. Track metadata is sourced from [RemuxDB](https://remuxdb.1632022.xyz) so clients see the same experience as local files.

- **Powerful library filtering**  
  Build libraries dynamically: filter by tags, catalogs, popularity, release year, and more. Exclude content per-user or scope libraries to specific audiences without duplicating sources.

- **Playback tracking**  
  Progress syncs across clients with continue watching support.

- **User management**  
  Import users and data from an existing Jellyfin server to get started quickly.

- **Desktop app**  
  Single install, no Docker or terminal required. The server runs in the background as a tray app.

- **Custom dashboard**  
  A built-in admin interface designed for this workflow.

- **IPTV Support**


## Quick Start

### Desktop

Download the latest release for your platform:

- [macOS (Apple Silicon)](https://github.com/lostb1t/remux/releases/latest/download/remux-desktop-macos-aarch64.dmg)
- [Linux (x86_64)](https://github.com/lostb1t/remux/releases/latest/download/remux-desktop-linux-x86_64.deb)
- [Windows (x86_64)](https://github.com/lostb1t/remux/releases/latest/download/remux-desktop-windows-x86_64.zip)

### Docker

```yml
version: "3"
services:
  remux:
    image: ghcr.io/lostb1t/remux:latest # or nightly
    ports:
      - "3000:3000"
    volumes:
      - /remux/data:/data
```

### Episode availability

Omit `IsMissing` on `/Shows/{id}/Episodes?SeasonId=…` for one season roster including future previews, even with digital release filtering enabled. Previews without a verified source are virtual and have no playable versions. Other browsing routes keep their release filters.

`IsMissing=false` and Next Up exclude unaired episodes unless Remux has evidence of a source for that viewer. `IsMissing=true` lists those missing episodes as virtual, without playable versions. Episode lists use the provider’s premiere date, falling back to the digital date when absent.

`Remux.HasVerifiedSource` is positive evidence, not a playback guarantee: a matching nonempty indexed local or WebDAV file, or a successful video probe for the same viewer, release and HTTP URL within the 10-second playback cache. Resume checks in-progress episodes even when only `MediaTypes=Video` is specified. Next Up checks indexed copies from today (UTC) onward to account for schedule differences. Episode lists don’t query providers to fill this field. `false` doesn’t rule out on-demand playback once an episode airs.

### Playback source preloading

Unaired episodes with no playable source return a playback error instead of a placeholder video. If automatic playback can't open a movie or episode at the preferred resolution, it can try a lower-resolution HTTP copy marked ready within the existing retry limit. Explicit version choices keep their resolution.

Opening the first page of Continue Watching or Next Up can contact the signed-in user's configured providers for the first movie or episode before Play. The same applies to a single-title detail request (`Ids` with one ID, `Limit=1`) asking for `Path` and `MediaSourceCount` without `MediaSources` or `MediaStreams`. The detail response does not wait for the lookup.

Preloading uses normal source freshness rules and does not start playback. The server runs at most two of these lookups at once, skips repeats for 30 seconds per user and title, and gives up after 45 seconds. Pressing Play during a lookup waits for that one instead of starting another.

When the lookup finishes and the title is still the one that viewer last opened, the server also opens the release Play would choose, but only if it is a local file or the provider reports it as already available. It checks the link, probes the file and reads its header and index, for at most 30 seconds, and doesn't repeat this for 5 minutes. Reading the header and index ahead stops as soon as a player asks for the file, so the two don't compete for the provider's bandwidth. This can count toward a provider's request limit or add the release to the account behind it, and usually downloads up to about 20 MB. Set `DISABLE_SOURCE_PRELOAD=true` to turn off both the lookup and this step.

For movies and episodes, the server remembers three things about a link that needs no custom request headers:

- A successful range check or video probe from the version list, for 10 seconds, for the same user, release and URL.
- The address a link redirects to, for 5 minutes. If that address stops serving the same file, the original link is used.
- The header and index read while probing a file, in memory, for 10 minutes after they were last used. This is at most 32 MB per file and 96 MB in total.

Everything else in the video is fetched as it is played, and playback decisions are not cached. Live TV and downloads still check their links independently.

### Low-memory servers

If your server has less RAM than the size of the Remux database (`db.sqlite` in the data folder), library refreshes can cause a lot of disk reads. Setting `SQLITE_MMAP_SIZE=33554432` (32 MB) can reduce that. On other servers, leave it at the default, which is faster.

### Server logs

File logging is enabled by default and writes daily rolling logs under `<data_dir>/logs`. It retains at most five log files and removes files older than five days. **There is no per-file byte-size cap:** a single high-volume daily log can grow until the configured retention policy removes it or the underlying volume runs out of space; `log_file_max_files` limits file count, not size. Configure `log_file_enabled` (`LOG_FILE_ENABLED=false` to use stdout only), `log_dir` (`LOG_DIR` to move the files), `log_file_max_files` (`LOG_FILE_MAX_FILES`; `0` disables the count cap), and `log_file_retention_days` (`LOG_FILE_RETENTION_DAYS`; `0` disables age cleanup) through the normal Remux config system. If the directory is unavailable, Remux warns and continues with stdout logging.

The dashboard log endpoint requires an administrator session and redacts common credential-shaped values, but arbitrary log content can still contain sensitive information. Treat logs as sensitive and do not rely on redaction as a complete secret scanner.

### Anonymous analytics

At startup and then once a day, Remux sends anonymous analytics: a hash of the server's random id, the Remux version, the OS and CPU architecture, how many movies, series, audio tracks and live TV channels the library has, and whether RemuxDB is enabled. Nothing about users, titles or playback is sent. Set `ANALYTICS_ENABLED=false` to turn it off.

### Development

Install cargo make

```
cargo install --force cargo-make
```

Install the dioxus cli

```
cargo install dioxus-cli
```

Copy env example

```
cp .env.example .env
```

Build jellyfin web

```
cargo make jellyfin-web
```

run

```
cargo make dev
```

### ❤️ Support the Project

- ⭐ **[Star the repository](https://github.com/lostb1t/remux)** on GitHub.
- 🤝 **Contribute**: Report issues, suggest features, or submit pull requests.
- ☕ **Donate**:
  - **[Ko-fi](https://ko-fi.com/lostb1t)**

### AI policy

> [!IMPORTANT]
> Use AI as much as you want, but understand every line, verify it works, communicate as a human, and disclose significant AI-generated contributions.

We welcome contributions created with the help of AI tools such as GitHub Copilot, Claude, ChatGPT, Cursor, and similar assistants. AI is a tool; contributors remain responsible for everything they submit.  

#### AI-assisted code is allowed

You may use AI to:

* Generate code
* Draft tests
* Research the codebase
* Suggest fixes and improvements
* Help write documentation

All contributions must still meet the project’s quality standards and pass review.  

#### You are responsible for your contributions

Before submitting a pull request, you must:

* Understand the code you are submitting
* Be able to explain why it works
* Test your changes
* Review and edit any AI-generated content

Do not submit code you do not understand.  

#### Communication must be human

When interacting with maintainers and reviewers:

* Write your own PR descriptions
* Write your own review responses
* Be prepared to discuss your changes

AI may help you draft a response, but maintainers expect to communicate with the contributor, not an AI assistant.  

#### Disclose when AI was used

If AI was used to generate a significant portion of an issue, PR, or the code it contains, please say so in the submission. A short note in the PR description is enough — for example, "The initial implementation was drafted with Claude and then reviewed and edited by me."

Issues and pull requests that appear to be AI-generated but do not disclose it may be closed without review. Contributors who repeatedly submit undisclosed AI content, or who ignore this policy, may be blocked from contributing.

### Keep It Human

We're grateful for all genuine contributions, whether AI-assisted or not. The key is human oversight and understanding. Thank you for helping keep Actual focused on what matter
