# Changelog

All notable changes to Vanguarr are tracked here.

## [Unreleased]

### Changes

* V-041 fast list refresh: while `Scoring Version` is `v041_recipe`, a new no-model-calls path rebuilds each person's Suggested For You snapshot and on-demand Stremio catalog from the merged viewing record, library access, hard blocks and cached TMDb facts through the pure recipe, filling by rank. It runs daily (`V-041 List Refresh Schedule`, default `0 6 * * *`) and right after the viewing-record sync sees someone finish a title (90% of its runtime). Suggested For You and Stremio snapshots now record the scoring version that produced them (`list_impressions.scoring_version`, with a migration for existing databases), and `GET /api/settings/v041-lists/status` reports how many started titles had been on a shown list before; `POST /api/settings/v041-lists/run` starts a refresh. While the recipe version is not active the path does nothing and today's suggestion refresh is unchanged.
* Phantom plays are dropped from the V-041 merged viewing record and judge export: Jellyfin returns Gelato titles without loaded episodes as `Played=true` with `PlayCount=0` and `LastPlayedDate=null`; with no session behind them they are not plays, never become events and never mark a title watched, so such titles remain suggestable.
* V-041 merged viewing record, library access and judge export: the viewing record now merges its playback sessions with Jellyfin's full played history (a history row is kept only when no session for the same person and item falls within 24 hours of its LastPlayedDate; Series rows ignored), in the consumed-data contract shape with every event flagged (tiny, autoplay, invalid) and first/last real starts per title. Per-user library access comes from Jellyfin's per-user item listing (parental rating, blocked tags and library access applied), with profile blocked titles and the global exclusion list supplied as hard blocks beside it. `python -m app.core.v041_export` writes the local judge export (`<DATA_DIR>/v041-judge-export.json`); nothing is committed or bundled.
* V-041 library facts: a background job now fetches and caches TMDb facts for every library title (keywords, top 8 cast, directors, writers, creators, collection/franchise, TMDb recommendation lists, vote count/average, overview) in the consumed-data contract shape, resolving IMDb-only titles through TMDb `/find` and writing the resolved TMDb id back to the library row. Facts live in the local `library_facts` table only (never committed or bundled), refresh every 180 days (TMDb's caching limit), are paced and bounded per run (300 titles, resumable, pauses on an outage), and nothing is fetched without TMDb credentials. New settings `Library Facts Enabled` (default on) and `Library Facts Schedule` (default 02:45 daily), `POST /api/settings/library-facts/run` and `GET /api/settings/library-facts/status`.
* Rewrote the README around the three things people use Vanguarr for: a profile and personal `Suggested Movies` / `Suggested Shows` for each person, Stremio catalogs that AIOStreams and Gelato turn into streamable Jellyfin titles, and Heart to Seer requests filed with Seer as that person. The full runtime settings list now lives in the Configuration Reference; the README's broken top image link and the household example names are gone, and the release line points at the newest release instead of a version number.
* Quiet handover for movies in the Jellyfin plugin: when a title exists as a Gelato streamed copy and as a real local file, a new `Vanguarr handover` scheduled task moves every user's watch state onto the local copy (played if either side is played, the higher play count, the later last-played date with its resume position, a heart or rating if either side has one, and an audio or subtitle choice only when the local item had none and the streamed choice still matches a stream on the local file), reads it back from the database before removal, points playlists and collections at the local copy (Jellyfin 12.3 build), zeros the streamed item's own user-data rows, removes the streamed item (never a file), and reads the local state back again, restoring from the saved snapshot if anything changed. Off by default (`HandoverEnabled`) and report-only by default (`HandoverReportOnly`); a settling time (default 30 minutes) and session check keep it away from files still being written and titles being played. Each run writes `handover-report.json` and every handover writes a before-the-first-write snapshot and its outcome to `handover-journal.json` in the plugin data folder. Shows are report-only by Ben's decision: Gelato's "Add missing seasons and episodes to your own series" stays off, so no streamed show or episode is removed or written. New plugin settings handover enabled, report only, settling time and handover interval; the plugin version, `dist/` and `manifest.json` are unchanged (Ben's).
* Viewing record (V-040 part 1): Vanguarr now keeps its own local record of playback sessions. When the Jellyfin Playback Reporting plugin is installed it imports the plugin's history incrementally over the plugin's admin HTTP API (a read-only `SELECT` on `PlaybackActivity`, never Jellyfin's database files); without the plugin it records sessions from Jellyfin's active sessions itself. Rows are cleaned (negative durations marked invalid, live TV kept separate, episodes that start right after the previous one flagged autoplay, sessions under a minute flagged tiny) and kept for a retention window (`Viewing Record Retention Days`, default 730, `0` = forever). Per title and person Vanguarr derives first and last watched, minutes, share finished, episodes per sitting, rewatches, finished / paused / dropped status, usual hours, weekday vs weekend use, and devices. New settings: `Viewing Record Enabled` (default on), `Viewing Record Schedule` (default every 5 minutes) and `Viewing Record Retention Days`, plus `POST /api/settings/viewing-record/run` and `GET /api/settings/viewing-record/status`. The same module starts the V-040 part 6 feedback record: every Suggested For You and Stremio catalog snapshot records what it showed each person (ranks, first/last shown, times shown) and links a later play back to the showing.
* Heart to Seer, per profile: a profile can now auto-request hearts on on-demand (Gelato) titles. A new Heart to Seer panel on the profile page sets Off / First season / All seasons (movies are requested for any mode except Off), an optional Seer user for that profile, and a weekly limit (default 5). Turning it on records the profile's current hearts as the baseline; a new heart waits 10 minutes and is cancelled if the heart is removed in that time. Titles already in the local library or already requested or available in Seer are skipped, each submission, skip and failure gets a `Heart to Seer` decision-log row with source `heart`, and failures retry up to three times. New settings `On-Demand Libraries` and `Heart Request Poll Schedule` (default every 5 minutes, only for profiles that are on) control detection and cost; default Off means an upgrade changes nothing. Hearts still count as a taste signal as before.
* The Jellyfin plugin now ships one build per supported Jellyfin line from the same source: a Jellyfin 10.11 build and a Jellyfin 12.3 build, each packaged as its own zip. Plugin `1.2.10.0` is the Jellyfin 12.3 build and `1.2.9.0` the Jellyfin 10.11 build; both include the per-type suggestion fetch and the quiet handover task (off and report-only by default).

### Fixes

* Fixed heart-to-Seer treating every Gelato title as local on a real Jellyfin 12.3 server. On-demand detection now uses the item's own `LocationType`: Remote (Gelato `gelato://stub/...` items) is on demand with no setting, while channel, virtual, offline and pathless items are excluded. `On-Demand Libraries` is now optional, for on-demand libraries stored as ordinary files, and an empty list no longer stops the feature. Library Sync stores the same marker on `library_media.on_demand`, and the local-copy check reads pre-upgrade rows' stored payload so a Gelato row cannot block its own request before the next sync.
* Fixed Library Sync indexing only a handful of movies when Jellyfin's default box set collapsing answered `/Items` queries with `BoxSet` rows instead of the real titles. The Jellyfin library, playback history, resumable and favourite queries now ask for uncollapsed items, so playable movies and series hidden inside box sets are indexed and available to profiles, suggestions and the candidate filters.
* Batched the request-history payload lookup and the per-run library/request context loads used by the Decision Engine, so request history and multi-user runs issue a bounded number of queries instead of scaling with rows and users.
* Library Sync no longer rewrites every library row on every run; unchanged rows get a single bulk `last_seen_at` refresh, making no-change syncs much lighter.
* Bounded Plex history metadata fetches to 6 concurrent requests, matching TMDb enrichment, so long Plex histories no longer send hundreds of simultaneous requests to the Plex server.
* Fixed Suggested For You snapshots returning only one media type for users whose format preference leaned toward series or movies; the suggestion snapshot now keeps at least one eligible movie and one eligible series when both exist in the candidate pool, while single-type pools and Decision Engine scoring are unchanged.
* Fixed the provider connection test and LLM health card reporting working reasoning models as down; the health probe now uses a 256-token budget and 30-second cap and accepts an empty reply with `finish_reason=length` as a successful connection.
* Fixed the Jellyfin plugin's Suggested Movies and Suggested Shows views resolving no items when suggestions matched Gelato on-demand titles; the plugin now accepts `LocationType.Remote` items as well as local library files, while still rejecting channel, virtual and pathless items.
* Fixed Suggested For You lists staying almost all shows for series-leaning users: movies and series are now shortlisted, AI-scored and ranked separately, so each media type fills its own shelf up to `suggestions_limit`; the Jellyfin suggestions API and plugin now carry up to that limit per media type so Suggested Movies and Suggested Shows each populate in their own right. Each suggestion refresh can now use up to 24 AI votes per media type (up to 48 instead of 24) while reusing cached votes.
* Fixed large Jellyfin watch histories timing out during profile builds and judge exports: playback history paging now uses a 60-second timeout, retries a timed-out page once with a smaller page size, fetches only episode fields and looks up title metadata once per series or movie, and never treats a partial history as complete. A user whose fetch fails keeps their last good profile and suggestion list, and is named in the run summary.
* Fixed Docker image publishing so pushes to `main` tag the image with `latest`, `main` and `sha-<commit>`, and `v*` tag pushes publish the version tag and `sha-<commit>` instead of only publishing `latest`.

## [0.2.2] - 2026-04-14

### Highlights

* Reworked profile building into a layered pipeline that starts with personal playback history, then adds Seer recommendation-neighborhood hints, local similar-user lift, TMDb metadata enrichment, and finally LLM synthesis for tightly-bounded adjacent lanes.
* Changed profile weighting to rely on grouped titles with bounded repeat influence so one long binge is less likely to distort the durable taste model.
* Carried the richer profile signals through discovery seeds, candidate scoring, and profile summaries so request decisions and manifests reflect the same evidence stack.

## [0.2.1] - 2026-04-13

### Highlights

* Fixed profile task status matching so scheduler-driven `all users` runs now show up on the relevant profile pages instead of looking like they never ran.
* Added explicit per-profile last-run timestamps on the manifest action cards for Profile Architect, Decision Engine, and Suggested For You.
* Added the local app version to the UI so operators can see exactly which Vanguarr build is running without making any outbound version checks.

## [0.2.0] - 2026-04-10

### Highlights

* Introduced a native Jellyfin companion plugin that surfaces personalized `Suggested Movies` and `Suggested Shows` views backed by real Jellyfin library items.
* Added Jellyfin library indexing and sync inside Vanguarr so suggestions are built from what is actually available to watch.
* Reworked `Suggested For You` to use deterministic scoring first, then blended AI evaluation on a bounded shortlist for better quality and lower token burn.
* Added suggestion-specific tuning controls for AI thresholds, recent-watch cooldowns, repeat-watch filtering, and candidate caps.
* Brought suggestion activity into the War Room with live updates, paging, sorting, and request-vs-suggestion filters.
* Added no-op library sync detection and suggestion AI vote reuse so unchanged libraries do not keep reprocessing the same titles.
* Refreshed the main docs and Jellyfin plugin docs to better explain the product story, quick start, and setup path.

### Notes

* The Jellyfin plugin package line continues on its own version track for compatibility with Jellyfin updates.

## [0.1.1] - 2026-04-08

* Maintenance and documentation improvements.

## [0.1.0] - 2026-04-08

* Initial public release.
