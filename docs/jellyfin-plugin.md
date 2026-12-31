# Jellyfin Plugin Setup

The Jellyfin plugin name is `Vanguarr`.

This is the piece that brings Vanguarr into the Jellyfin experience.

Instead of making you manage duplicate libraries, symlink trees, or weird per-user folders, the plugin exposes two native Jellyfin views:

* `Suggested Movies`
* `Suggested Shows`

Those views are personalized per signed-in Jellyfin user, but they resolve to real library items. That means the experience still feels like Jellyfin, not a bolt-on sidecar UI.

## What You Get

Once the plugin is installed and Vanguarr is configured:

* Jellyfin users see native recommendation views inside Jellyfin
* Suggested items open into normal Jellyfin detail pages
* Playback stays fully native
* Vanguarr keeps scoring in the background while Jellyfin stays the playback source of truth

## Fast Path

If you want the shortest route from "nothing installed" to "I can browse suggestions in Jellyfin," do this:

1. Get Vanguarr running and reachable from Jellyfin.
2. Configure a `Suggestions API Key` in Vanguarr.
3. From `Vanguarr -> Settings -> Integrations`, use `Install Jellyfin Vanguarr Plugin` if your stored Jellyfin API key has admin access.
4. Restart Jellyfin.
5. Open `Dashboard -> Plugins -> My Plugins -> Vanguarr`.
6. Set the Vanguarr base URL and the same `Suggestions API Key`.
7. In Vanguarr, run `Library Sync Now`.
8. Run `Profile Architect` once if you want an immediate profile refresh.

After that, look for `Suggested Movies` and `Suggested Shows` in Jellyfin.

## Which Build Is For Which Jellyfin Server

The plugin is built once per Jellyfin line from the same source, and each build ships as its own zip:

* Jellyfin 10.11: the `net9.0` build against the Jellyfin 10.11 packages, `targetAbi` `10.11.0`, packaged as `vanguarr-<plugin version>-jf10.11.zip`
* Jellyfin 12.3: the `net10.0` build against the Jellyfin 12.3 packages, `targetAbi` `12.3.0`, packaged as `vanguarr-<plugin version>-jf12.3.zip`

Install the zip that matches your Jellyfin server version. Each zip contains only that build's `Vanguarr.dll`.

A Jellyfin 12.3 server also accepts the 10.11 entry, because a catalog entry fits every server at or above its `targetAbi`. When more than one entry fits, Jellyfin installs the highest plugin version, so the 12.3 build carries the higher version number and is the one a 12.3 server picks.

## Manual Install

If you prefer to add the plugin repo directly in Jellyfin:

1. Open the Jellyfin admin dashboard.
2. Go to `Plugins -> Catalog -> Settings`.
3. Add this repository URL:

```text
https://raw.githubusercontent.com/sparksbenjamin/Vanguarr/main/jellyfin-plugin/manifest.json
```

4. Save.
5. Refresh the plugin catalog.
6. Search for `Vanguarr`.
7. Install the plugin.
8. Restart Jellyfin.

## Configure The Plugin

After Jellyfin restarts:

1. Open `Dashboard -> Plugins -> My Plugins -> Vanguarr`.
2. Set `Vanguarr Base URL`.
3. Set `Suggestions API Key`.
4. Choose a `Refresh Interval`.
5. Choose a `Suggestion Limit`.
6. Leave the default view names as `Suggested Movies` and `Suggested Shows`, or rename them if you want.
7. Save.

What those settings do:

* `Vanguarr Base URL` tells Jellyfin where to fetch suggestions
* `Suggestions API Key` authorizes the plugin against Vanguarr
* `Refresh Interval` controls how long Jellyfin caches resolved suggestions
* `Suggestion Limit` caps how many items Jellyfin resolves per user

## Quiet Handover: Streamed Copy To Local Copy

When a title exists twice in the library - a Gelato streamed copy (`gelato://stub/...`, Jellyfin `LocationType` Remote) and a real local file - the plugin can hand the title over: move every user's watch state onto the local copy, check it reads back, and remove the streamed copy. The task is `Vanguarr handover` in Jellyfin's scheduled tasks (category `Vanguarr`).

It is off by default and safe by default:

* `Enable the handover task` (`HandoverEnabled`, default off) - while off the task reads nothing and changes nothing.
* `Report only (change nothing)` (`HandoverReportOnly`, default on) - while on the task only writes a report of what it would do.
* `Settling time (minutes)` (`HandoverSettlingMinutes`, default 30) - how long the local item and its file must have been quiet before a handover touches it.
* `Handover interval (minutes)` (`HandoverIntervalMinutes`, default 15) - the default schedule when Jellyfin first registers the task.

What a handover does for one movie, in order:

1. Match the streamed item to its local twin by provider id (TMDb, IMDb, TVDb). A local copy that does not carry the provider id yet cannot be matched, so streamed movies with no local twin are left alone: the report counts them and lists the first 25 in `UnmatchedStreamedMoviesSample`.
2. Wait until the local item is settled: the file exists and is not empty, the file and the item were both changed more than the settling time ago, the item has a runtime and probed media streams, and no session is playing or holding either item.
3. Merge each user's state without ever overwriting with less: played if either side is played, the higher play count, the later last-played date with its resume position (equal dates keep the further position), a heart if either side has one, a rating if either side has one (the local value wins a tie), and an audio or subtitle choice only when the local item had none and the streamed choice still matches a stream on the local file by language and codec.
4. Write a snapshot to the journal before anything is written.
5. Copy the merged state onto the local item and read it back from the database. A mismatch is retried once from the snapshot and then aborts the title (nothing is removed).
6. Re-check that no session started, point playlists and collections at the local item (Jellyfin 12.3 build; the 10.11 build logs that it left links alone), zero the streamed item's own user-data rows so nothing valuable can park on a detached placeholder, and remove the streamed item (never a file - a streamed item has none).
7. Read the local item's state back again after the removal. Anything that changed is restored from the saved snapshot and checked again.

Two files land in the plugin data folder (`<jellyfin data dir>/vanguarr/`):

* `handover-report.json` - the latest run: each streamed movie with a local copy, its gates (`Blockers`), every user's local, streamed and merged state, the playlists and collections that point at it, and the summary counts.
* `handover-journal.json` - one entry per handed-over title: the snapshot taken before the first write (`LocalBefore`, `RemoteBefore`, `Merged`) and the outcome (`verified_and_removed`, `restored_after_removal`, `aborted_read_back_mismatch`, `aborted_active_session`, `delete_failed`), plus what the local item read back after copying and after removal. It is the record to restore from if a handover ever needs undoing.

Shows are **report only**, by Ben's decision: Gelato's "Add missing seasons and episodes to your own series" option stays off, so there is no show write path at all. A streamed series sitting next to a local series is listed in the report with its episode counts and how many episode pairs carry streamed watch state; a streamed show or episode is never removed and nothing on a show is written.

Before turning the write path on for a live server, run the task in report-only mode, read `handover-report.json`, then switch `Report only` off.

## First Run

The plugin needs Vanguarr to have actual indexed library data and user profiles to work with.

In Vanguarr:

1. Open `Settings -> Scheduling`.
2. Run `Library Sync Now`.
3. From the dashboard, run `Profile Architect`.
4. If you want to inspect what Vanguarr is about to send, use the profile preview on the Profiles page.

Then go back to Jellyfin and open the suggested views.

## What The Plugin Does Not Do

The plugin is meant to feel native, but there are still a few boundaries worth knowing:

* It does not create duplicate libraries.
* It does not build symlink trees.
* It does not replace Jellyfin's playback pipeline.
* It does not invent a custom Netflix-style homepage row in stock Jellyfin.

What it does do is give you two native Jellyfin views that behave like focused recommendation shelves backed by real Jellyfin items.

<details>
<summary><strong>Need the Vanguarr-side settings list?</strong></summary>

Set these in Vanguarr if you are using the plugin:

* `SUGGESTIONS_API_KEY`
* `SUGGESTIONS_ENABLED`
* `SUGGESTIONS_LIMIT`
* `SUGGESTION_AI_THRESHOLD`
* `SUGGESTION_AI_CANDIDATE_LIMIT`
* `SUGGESTION_RECENT_COOLDOWN_DAYS`
* `SUGGESTION_REPEAT_WATCH_CUTOFF`
* `LIBRARY_SYNC_ENABLED`
* `LIBRARY_SYNC_CRON`

Optional but useful:

* `SEER_WEBHOOK_TOKEN`

</details>

<details>
<summary><strong>Using Seerr, Jellyseerr, or Overseerr webhooks too?</strong></summary>

You can optionally add a Seer-compatible webhook to Vanguarr:

1. Create a webhook notification agent in Seerr, Jellyseerr, or Overseerr.
2. Point it to:

```text
http://your-vanguarr-host:8000/api/webhooks/seer
```

3. Add this header:

```text
Authorization: Bearer YOUR_SEER_WEBHOOK_TOKEN
```

Those webhooks act as nudges for refresh behavior, but Jellyfin's indexed library remains the source of truth for what is actually available to suggest.

</details>

<details>
<summary><strong>Need the local package or rebuild path?</strong></summary>

If you are testing from a local checkout, Jellyfin can also read a hosted copy of:

* [`jellyfin-plugin/manifest.json`](../jellyfin-plugin/manifest.json)
* [`jellyfin-plugin/dist/vanguarr-1.2.9.0-jf10.11.zip`](../jellyfin-plugin/dist/vanguarr-1.2.9.0-jf10.11.zip) (Jellyfin 10.11)
* [`jellyfin-plugin/dist/vanguarr-1.2.10.0-jf12.3.zip`](../jellyfin-plugin/dist/vanguarr-1.2.10.0-jf12.3.zip) (Jellyfin 12.3)

To rebuild the plugin zips locally:

```powershell
powershell -ExecutionPolicy Bypass -File .\jellyfin-plugin\package.ps1
```

That builds both targets and writes one zip per Jellyfin version (`vanguarr-<plugin version>-jf10.11.zip` and `vanguarr-<plugin version>-jf12.3.zip`), printing the `targetAbi`, plugin version and MD5 checksum for each.

</details>

<details>
<summary><strong>Troubleshooting</strong></summary>

If the suggested views show up but look empty:

* Run `Library Sync Now` in Vanguarr
* Run `Profile Architect`
* Hard refresh Jellyfin with `Ctrl+F5`
* Sign out and back in if the web UI is caching the old tiles

If the plugin does not install from Vanguarr:

* make sure the stored `JELLYFIN_API_KEY` belongs to a Jellyfin admin user
* confirm Jellyfin can reach the plugin manifest URL

If the views exist but suggestions look wrong:

* use the Vanguarr profile preview to confirm what Vanguarr thinks that user should see
* rerun `Library Sync Now` so the indexed Jellyfin catalog catches up with adds/removals

</details>

## Related Docs

* [Plugin Overview](../jellyfin-plugin/README.md)
* [Main README](../README.md)
* [Configuration Reference](configuration.md)
* [How Vanguarr Works](how-it-works.md)
