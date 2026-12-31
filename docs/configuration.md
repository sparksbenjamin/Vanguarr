# Configuration Reference

This is the technical companion to the main [README](../README.md). If you want the pitch, start there. If you want the knobs, schedules, and deployment details, this is the page.

## Bootstrap vs Runtime Settings

Vanguarr uses a hybrid configuration model:

* Bootstrap settings stay in the environment because the app needs them before it can reach the database.
* Runtime settings are stored in the database and edited live from `/settings`.
* On startup, Vanguarr seeds missing runtime rows from environment values so older deployments keep booting cleanly.

## Bootstrap Settings

These should remain environment-managed:

* `DATABASE_URL`
* `DATA_DIR`
* `PROFILES_DIR`
* `LOGS_DIR`
* `LOG_FILE`
* `APP_HOST`
* `APP_PORT`

Everything else can live in the runtime settings store after first boot.

## Core Integrations

| Variable | Required | Notes |
| --- | --- | --- |
| `MEDIA_SERVER_PROVIDER` | Yes | `jellyfin` or `plex` |
| `ON_DEMAND_LIBRARIES` | No | Optional. Comma-separated Jellyfin library names that hold on-demand (Gelato) copies stored as ordinary files. Jellyfin items with `LocationType` Remote (Gelato stubs such as `gelato://stub/...`) count as on demand automatically and need no entry here; an empty value means only Remote items count and no Jellyfin library listing is made by the heart poll. The names are matched against the folders Jellyfin reports at library sync time; item paths are compared with those folders' locations |
| `JELLYFIN_BASE_URL` | If using Jellyfin | Base Jellyfin URL |
| `JELLYFIN_API_KEY` | If using Jellyfin | Used to list users, read history, and handle plugin install flows |
| `PLEX_BASE_URL` | If using Plex | Base Plex Media Server URL |
| `PLEX_API_TOKEN` | If using Plex | Used to read playback history and metadata |
| `PLEX_CLIENT_IDENTIFIER` | No | Defaults to `vanguarr` |
| `SEER_BASE_URL` | Yes | Base URL for Jellyseerr, Overseerr, or another Seer-compatible service |
| `SEER_API_KEY` | Yes | Used for discovery and request creation |
| `SEER_REQUEST_USER_ID` | No | Optional request owner override |
| `SEER_WEBHOOK_TOKEN` | No | Bearer token for `/api/webhooks/seer` |
| `SUGGESTIONS_API_KEY` | No | Bearer token used by the Jellyfin `Vanguarr` plugin |

## Optional Enrichment

| Variable | Required | Notes |
| --- | --- | --- |
| `TMDB_API_READ_ACCESS_TOKEN` | No | Preferred TMDb auth method |
| `TMDB_API_KEY` | No | Alternative TMDb auth method |
| `TMDB_LANGUAGE` | No | Defaults to `en-US` |
| `TMDB_WATCH_REGION` | No | Defaults to `US` |

If no TMDb credential is configured, Vanguarr still runs. It just skips TMDb enrichment.

## LLM Providers

The preferred model is now the runtime Settings page:

* Add one or more providers.
* Assign a priority to each provider.
* Enable or disable them independently.
* Let Vanguarr fail over in order when the active provider is unavailable.

Important behavior:

* LLM support is optional.
* If the LLM is unavailable, Decision Engine falls back to deterministic scoring.
* Profile Architect can skip profile-side enrichment gracefully.
* Bare Ollama model names like `glm-4.7-flash:latest` are accepted.
* Blank provider timeouts default to `180` seconds for Ollama and `45` seconds for hosted providers.

## Runtime Settings Reference

All of these are runtime settings managed from `/settings` (a missing row is seeded from the matching environment value, or the default below).

### Scheduling

| Variable | Default | What it controls |
| --- | --- | --- |
| `SCHEDULER_ENABLED` | `true` | Enables the built-in schedule |
| `PROFILE_CRON` | `0 3 * * 0` | Weekly Profile Architect run (Sunday 03:00) |
| `DECISION_CRON` | `0 4 * * *` | Daily Decision Engine run |
| `LIBRARY_SYNC_ENABLED` | `true` | Enables the Jellyfin library index that Suggested For You and the plugin read |
| `LIBRARY_SYNC_CRON` | `0 */4 * * *` | Jellyfin library sync schedule |
| `REQUEST_STATUS_SYNC_ENABLED` | `true` | Polls Seer for approvals, denials and availability on tracked requests |
| `REQUEST_STATUS_SYNC_CRON` | `15 * * * *` | Request-status sync schedule |
| `STREMIO_CATALOG_CRON` | `30 5 * * *` | Rebuilds the Stremio/Gelato catalog snapshots |
| `HEART_REQUEST_POLL_CRON` | `*/5 * * * *` | Heart-to-Seer poll. Only profiles with a heart request mode other than Off are checked, one favourites query per such profile per poll. Set `*/15 * * * *` for a quieter poll; the 10-minute wait before a request still applies |
| `VIEWING_RECORD_CRON` | `*/5 * * * *` | Viewing-record sync: Playback Reporting import or active-session recording, then the retention purge |
| `LIBRARY_FACTS_CRON` | `45 2 * * *` | Background TMDb library-facts refresh (runs to completion for all due titles) |
| `V041_LIST_REFRESH_CRON` | `0 6 * * *` | Daily V-041 fast list refresh (registered only while `SCORING_VERSION` is `v041_recipe`; no model calls) |

`VIEWING_RECORD_ENABLED` (default `true`) and `VIEWING_RECORD_RETENTION_DAYS` (default `730`, `0` keeps every row) are described in [Viewing Record](#viewing-record) below.

### Decision And Suggestion Tuning

| Variable | Default | What it controls |
| --- | --- | --- |
| `GLOBAL_EXCLUSIONS` | `No Horror,No Reality TV` | Global guardrails applied to every decision |
| `SCORING_VERSION` | `v041_recipe` on new installs | Production ranking variant: `baseline` keeps today's scoring for every media type; `v040_movies_part3` ranks movies from the six V-040 candidate sources with equal weights and keeps today's scoring for shows; `v041_recipe` selects the V-041 equal-weight six-signal recipe for movies and shows ranked apart. A fresh install starts on `v041_recipe`; an existing install keeps its stored value (`baseline` unless the operator switches it) so upgrading never changes scoring silently. An explicit `SCORING_VERSION` environment value wins over the fresh-install default, and `baseline` stays selectable for rollback. |
| `REQUEST_THRESHOLD` | `0.72` | Minimum hybrid confidence required to request |
| `DECISION_AI_WEIGHT_PERCENT` | `25` | How much the final decision leans on the LLM: 0 is all code, 100 is all AI |
| `PROFILE_USE_FULL_HISTORY` | `true` | Fetch all available playback history for profile rebuilds, decision runs and suggestions |
| `PROFILE_HISTORY_LIMIT` | `40` | Recently watched titles considered per user when full-history mode is off |
| `PROFILE_HISTORY_HALF_LIFE_DAYS` | `90` | Half-life in days for the history time-decay profile variant |
| `PROFILE_RECENT_SIGNAL_WEIGHT_PERCENT` | `75` | Weight of recent momentum against long-term history (0-200) |
| `PROFILE_ARCHITECT_MAX_OUTPUT_TOKENS` | `384` | Output cap for profile prompts |
| `PROFILE_ARCHITECT_TOP_TITLES_LIMIT` | `8` | Top titles kept in a profile |
| `PROFILE_ARCHITECT_RECENT_MOMENTUM_LIMIT` | `5` | Recent momentum items kept in a profile |
| `PROFILE_LLM_ENRICHMENT_ENABLED` | `true` | Profile-side adjacent-lane enrichment |
| `CANDIDATE_LIMIT` | `160` | Pre-rank candidate pool limit |
| `GENRE_CANDIDATE_LIMIT` | `30` | Candidates pulled from Seer genre discovery per lane |
| `TRENDING_CANDIDATE_LIMIT` | `100` | Trending titles mixed into the pool |
| `DECISION_SHORTLIST_LIMIT` | `15` | Diversified shortlist size before the final vote |
| `RECOMMENDATION_SEED_LIMIT` | `6` | Watch-history seeds per user |
| `TMDB_SEED_ENRICHMENT_LIMIT` | `6` | Watched seeds enriched with TMDb data |
| `TMDB_CANDIDATE_ENRICHMENT_LIMIT` | `30` | Ranked candidates enriched with TMDb data |
| `DECISION_PAGE_SIZE` | `100` | Decision rows shown per page in the War Room |
| `SUGGESTIONS_ENABLED` | `true` | Enables per-user suggestion snapshots for the Jellyfin plugin |
| `SUGGESTIONS_LIMIT` | `20` | Ranked available titles stored per user (per media type) for the plugin |
| `SUGGESTION_AI_THRESHOLD` | `0.58` | Minimum score for a title to appear in Suggested For You, and the gate for AI re-ranking |
| `SUGGESTION_AI_CANDIDATE_LIMIT` | `24` | Max available titles per user that can be LLM-scored for Suggested For You (per media type) |
| `SUGGESTION_RECENT_COOLDOWN_DAYS` | `14` | Days to hide a title from Suggested For You after the user watches it |
| `SUGGESTION_REPEAT_WATCH_CUTOFF` | `3` | Watch count at which a title counts as rewatch territory instead of discovery |

## Suggested For You

`Suggested For You` stores a per-user snapshot that the Jellyfin plugin reads through `GET /api/jellyfin/suggestions` (Bearer `SUGGESTIONS_API_KEY`). It needs the Jellyfin library index from `Library Sync` and a profile for that user.

* A title must clear `SUGGESTION_AI_THRESHOLD` to appear, and it is dropped when the user already has it, watched it within `SUGGESTION_RECENT_COOLDOWN_DAYS`, or watched it at least `SUGGESTION_REPEAT_WATCH_CUTOFF` times.
* Movies and shows are shortlisted, AI-scored and threshold-filtered independently, each up to `SUGGESTIONS_LIMIT`, and the suggestions API and plugin carry up to that limit per type per shelf, so `Suggested Movies` and `Suggested Shows` each fill in their own right.

## Stremio Catalogs (Gelato / AIOStreams)

Vanguarr publishes its ranked picks as a Stremio catalog addon so AIOStreams can read them and Gelato can turn them into on-demand Jellyfin libraries. Vanguarr does not stream anything itself.

| Variable | Default | What it controls |
| --- | --- | --- |
| `STREMIO_CATALOG_ENABLED` | `true` | Publish the Stremio addon catalogs |
| `STREMIO_CATALOG_HOUSEHOLD_ENABLED` | `true` | Include the blended household catalog (`vanguarr-all-movies`, `vanguarr-all-shows`) |
| `STREMIO_CATALOG_PROFILES` | blank | Comma-separated profile names to publish as their own catalogs (`vanguarr-<slug>-movies`, `vanguarr-<slug>-shows`). Blank publishes **only** the household catalog |
| `STREMIO_CATALOG_LIMIT` | `40` | Ranked titles stored per profile per catalog |
| `STREMIO_CATALOG_MIN_SCORE` | `0.0` | Minimum deterministic score for a title to enter a catalog |
| `STREMIO_CATALOG_CRON` | `30 5 * * *` | Catalog snapshot rebuild schedule |

* The refresh uses the Decision Engine shortlist (seeds from watch history, Seer recommendations, trending), never creates Seer requests, and drops titles that are not out yet, titles without an IMDb id, and titles below `STREMIO_CATALOG_MIN_SCORE`.
* Every published catalog becomes a Gelato catalog entry. Disabled Gelato entries can still claim items, so add profile names to `STREMIO_CATALOG_PROFILES` deliberately.
* Titles are keyed by IMDb id (candidate external ids first, then TMDb `external_ids` when TMDb credentials exist, then Seer detail endpoints) because Gelato keys items on IMDb ids.
* Endpoints: `GET /stremio/manifest.json`, `GET /stremio/catalog/{type}/{catalogId}.json` (`type` is `movie` or `series`), `GET /stremio/catalog/{type}/{catalogId}/skip=N.json`, `GET /api/stremio/catalogs`, and `POST /api/stremio/refresh` (optional `username` form field).

## Heart To Seer (Per Profile)

Heart to Seer turns a profile's hearts on on-demand (streamed) titles into Seer requests. It is set per profile, not in `/settings`: the `Heart to Seer` panel on the profile page sets the mode, an optional Seer user and a weekly limit.

| Profile field | Default | Meaning |
| --- | --- | --- |
| mode | `off` | `off`, `first_season` or `all_seasons`. Movies are requested for any mode except `off` |
| `seer_user_id` | blank | Optional Seer user the request is filed as. When blank, the request uses `SEER_REQUEST_USER_ID` if set, otherwise Seer's default requester |
| weekly_limit | `5` | Maximum heart requests per profile per week (1-100) |

* Turning the mode on records the profile's current hearts as the baseline; only hearts added afterwards count. Turning it off and on again takes a new baseline.
* A new heart on an on-demand title waits 10 minutes (`WAIT_MINUTES`) before it is filed. Removing the heart during that wait cancels it; removing it later never cancels a request or deletes anything.
* Nothing is requested when a local copy is already in the library, or the title is already requested or already known to Seer.
* Only on-demand titles count: Jellyfin `LocationType` Remote (a Gelato stub such as `gelato://stub/...`) is on demand with no setting; `ON_DEMAND_LIBRARIES` adds ordinary-file libraries whose files should count too.
* At most one submission per profile and title. Failed submissions retry up to 3 attempts with a 15-minute backoff.
* Every submission, skip, cancellation and failure writes a War Room row with engine `Heart to Seer` and source `heart`.
* The request carries that person's Seer user only when the profile names one (sent as Seer's `X-Api-User` header). Vanguarr does not set Radarr or Sonarr tags.

## Viewing Record

The viewing record keeps a local copy of what each person watched, so the profile can use more
than the last-history list Jellyfin returns.

| Variable | Default | What it controls |
| --- | --- | --- |
| `VIEWING_RECORD_ENABLED` | `true` | Enables the viewing-record sync job |
| `VIEWING_RECORD_CRON` | `*/5 * * * *` | Viewing-record sync schedule |
| `VIEWING_RECORD_RETENTION_DAYS` | `730` | Days of raw playback rows to keep; `0` keeps every row, anything else is at least `30` |

Session sources, in order:

* **Playback Reporting plugin (preferred).** When the Jellyfin Playback Reporting plugin is
  installed, Vanguarr reads its history over the plugin's admin HTTP API
  (`POST /user_usage_stats/submit_custom_query`, a read-only `SELECT` over the plugin's
  `PlaybackActivity` table) and keeps a row cursor so each sync only imports new sessions.
  Jellyfin's database files are never opened. The request shape and response fields (`colums`,
  `results`, `message`) come from the plugin source
  (`Jellyfin.Plugin.PlaybackReporting/Api/PlaybackReportingActivityController.cs`).
  When the plugin answers HTTP 500 `database is locked`, the query is retried once after a
  short wait; if it is still busy the run is skipped quietly (the task is not marked failed)
  and the next scheduled run tries again. Real errors (404/401/403/400, other 5xx, malformed
  data) keep their normal handling, including the active-sessions fallback for an unreachable
  plugin.
* **Jellyfin active sessions (fallback).** Without the plugin, each sync polls Jellyfin's
  `/Sessions` feed and accumulates play position into sessions of its own (`source = vanguarr`),
  closing a session when the device stops playing the item.

Rows are cleaned on the way in: negative or zero durations are marked invalid, live TV
(`TvChannel` and related item types) is kept as a separate `live_tv` kind, sessions under 60
seconds are marked tiny, and an episode that starts within two minutes of the previous episode
of the same series is marked autoplay. Timestamps from the plugin are server-local and are read
in Vanguarr's `TIMEZONE`, then stored in UTC.

Per title and person the viewing record reports first and last watched, minutes, share finished
(runtime from Jellyfin item details), episodes per sitting (a sitting ends after a three-hour
gap), rewatches, finished / paused / dropped status (a partial watch is paused for 30 days, then
dropped), usual hours, weekday vs weekend use, and devices. Raw rows live in Vanguarr's own
SQLite database (`playback_sessions`) and expire after the retention window.

Suggestion and Stremio list snapshots also record what they showed (`list_impressions`): first
and last shown, times shown, best rank, and the first play after the showing, matched by TMDb id
or title. That feedback is recorded from the first sync because it cannot be rebuilt later.

Manual control: `POST /api/settings/viewing-record/run` starts a sync and
`GET /api/settings/viewing-record/status` returns the snapshot counts and last run.

## Library Facts

V-041 scoring needs per-title TMDb facts for the whole library. A background job fetches and
caches them in Vanguarr's local SQLite database (`library_facts`), in the consumed-data contract
shape (`.fleet/briefs/V-041-interface.md` section 4): keywords (up to 12), genres, top 8 cast,
directors, writers, creators, collection/franchise, TMDb recommendation lists (ordered same-type
TMDb ids, first page, up to 20), vote count, vote average, overview, and the title's TMDb age
certifications (movies from `release_dates`, shows from `content_ratings`; a country-code ->
rating map such as `{"US": "R", "DE": "FSK 16"}`).

| Variable | Default | What it controls |
| --- | --- | --- |
| `LIBRARY_FACTS_ENABLED` | `true` | Enables the background library-facts job |
| `LIBRARY_FACTS_CRON` | `45 2 * * *` | Library-facts refresh schedule |

* Only due titles are fetched: titles with no facts, facts older than 180 days (TMDb's caching
  limit), facts stored before certifications were requested (once), and failed titles while
  attempts remain. A run fetches every due title to completion in one paced background pass
  (0.1 s between titles) and saves after each title, so it is resumable if interrupted; after
  the first fill, daily runs only see newly due titles. Three consecutive TMDb transport
  failures pause the run instead of hammering TMDb.
* Titles with only an IMDb id are resolved through TMDb `/find/{imdb_id}?external_source=imdb_id`
  (first same-type result); the resolved TMDb id is written back to the library row so the title
  key becomes `{media_type}:{tmdb_id}` everywhere. Library Sync keeps that resolved TMDb id when
  the Jellyfin row still has the same IMDb id (the Jellyfin payload alone would wipe it), and
  drops it when the IMDb id changes so it is resolved again. Unresolved titles are recorded as
  missing and retried after 30 days.
* Facts are cached locally only, never committed to the repository or bundled in the image, and
  TMDb attribution applies (`This product uses the TMDb API but is not endorsed or certified by
  TMDb.`). Without TMDb credentials nothing is fetched and scoring falls back to library genres
  and overviews.
* Manual control: `POST /api/settings/library-facts/run` starts a pass and
  `GET /api/settings/library-facts/status` returns the counts (library titles, with facts,
  missing, failed, due, without ids) and the last run.

## Merged Viewing Record And Judge Export

`app/core/viewing_merge.py` builds the V-041 merged viewing record (Playback Reporting sessions
plus Jellyfin played history, deduplicated within 24 hours per user and item), the per-user
library access set from Jellyfin's per-user item listing, the profile/global-exclusion blocks,
and the recipe input for one person. `app/core/v041_export.py` writes the judge export for the
offline replay:

```bash
python -m app.core.v041_export [--output PATH] [--no-history]
```

The default output is `<DATA_DIR>/v041-judge-export.json`; it stays local and is never committed
or bundled. The shapes are fixed by `.fleet/briefs/V-041-interface.md`.

## V-041 Fast List Refresh

When `SCORING_VERSION` is `v041_recipe`, `app/core/v041_lists.py` rebuilds each person's
Suggested For You snapshot and on-demand Stremio catalog from the merged viewing record, the
library titles and the cached TMDb facts through the pure recipe - no model calls. It runs daily
(`V041_LIST_REFRESH_CRON`) and right after a viewing-record sync sees someone finish a title
(90% of the runtime). Every shown list is stored with its scoring version
(`list_impressions.scoring_version`), and `GET /api/settings/v041-lists/status` returns the list
feedback: how many started titles had been on a shown list before, plus the last run
(`POST /api/settings/v041-lists/run` starts one). While the recipe version is not active the
path does nothing.

One owner of both list tables: while the recipe is the active scoring version and the first
fill is complete, every trigger that would refresh suggestions or the Stremio catalog
(Suggested For You from the dashboard, manifest action, webhook or after Library Sync /
Profile Architect, the 05:30 Stremio cron, the Stremio action) calls this recipe refresh
instead - for that person or everyone, with no model calls. Overlapping triggers collapse:
a trigger for people already covered by the run in progress is answered without a second
run, other people queue one follow-up pass, and an all-users trigger queues one all-users
pass. While the first fill is incomplete the older suggestion path keeps working. Switching
`SCORING_VERSION` to `v041_recipe` refreshes the lists right away; switching back to
`baseline` rebuilds suggestions and Stremio catalogs with today's path. A refresh for one
person reads only that person from Jellyfin (their library access and played history);
everyone else's local sessions still provide household signals. Profile Architect and
Library Sync each run one recipe refresh at the end for the people they processed, with the
per-user access reads batched (at most 3 at a time), instead of one refresh per person.

## Out-Of-Season Holiday Damping

Holiday titles can rank high in January from the normal signals (household rewatches, similar
titles). The change is judged before it ships:

* **Judge variant `v041_recipe_seasonal`** - the replay evaluates the V-041 recipe with
  out-of-season damping: a Christmas title loses the full recipe score span (48.0 points;
  the six clipped group z-scores span -24..+24), so it practically leaves the top 20 outside
  the season. The season is 1 November to 1 January inclusive in the server's time zone
  (`TZ`, the same locale/time zone the scheduler uses; the replay reads it from settings).
  A person whose own real viewing history already includes a Christmas title watched outside
  the season is exempt (no penalty for their list). Inside the season it equals `RECIPE`.
  Run it with
  `python -m app.judge replay-v041 --export <v041-judge-export.json> --variants v041_recipe_seasonal`
  and compare against `RECIPE`.
* **Product switch `seasonal_damping_enabled`** - on by default, under Settings > Tuning
  ("Damp Out-Of-Season Holiday Titles"); it only does anything when `SCORING_VERSION` is
  `v041_recipe`. On, the recipe lists subtract the same penalty from Christmas titles outside
  the season (at the moment the list is built), with the same personal exemption. Turn it
  off to stop damping while keeping the recipe.

The season signal is data-driven from the stored facts, never a title list:
`app/core/seasonality.py` counts a title as a Christmas title when its title, collection name
or a genre says so (Christmas/Xmas/Santa), or when the stored overview says Christmas and the
stored keywords include a Christmas term or `holiday`/`holidays`. An overview alone is not
enough, an incidental keyword without an overview is not enough, and the generic words
holiday(s) and new year are not evidence by themselves (titles such as Coco or Forrest Gump
stay untouched). Titles whose name does not say Christmas (Home Alone 1 and 2, Elf,
The Grinch, It's a Wonderful Life) are caught by their overview-backed keywords. The penalty
is one documented constant (`OUT_OF_SEASON_PENALTY = 48.0`).

The first fill gates the switch and is a one-time milestone, and it is never complete while
the library is empty: a fresh install starts Library Sync at startup (or as soon as Jellyfin is
saved on the settings page) and lists say whether Library Sync is still running, turned off, or
the media server is not configured yet. A failed first sync retries after a short delay with
backoff; a library that really is empty and existing filled libraries do no extra syncs.
The fill milestone details: until every library title has its
TMDb facts and every session has its Jellyfin item details (runtime and show) and the Playback
Reporting import has caught up, the refresh returns `waiting`, keeps today's lists in place and
the settings page shows a "V-041 First Fill In Progress" note with the remaining counts. The
first time the fill is observed complete its date is stored in `v041_state`
(`first_fill_complete_at`) and the fill stays complete from then on - it never falls back. An
existing install whose fill is done already gets the milestone derived on its first check.
Later gaps (a new title without facts, a fact past its 180-day refresh, a new session without
item details) only appear as pending counts: those titles score with what is known, the recipe
stays active, and the settings page shows "V-041 first fill done on <date>; N titles waiting
for facts". Limited accounts still fail closed on titles without a usable rating. A library
sync that added titles kicks a TMDb facts pass for them right away. Item details backfill to
completion in one paced background pass (batches of 50, saved per batch), so upcoming episodes
join their show instead of appearing as their own title; an episode whose show cannot be
identified is never emitted as a title. Items Jellyfin no longer returns (deleted titles) are
marked not-found (`runtime_seconds = 0`) in the same batch, so one vanished item cannot hold
the first fill open. A Playback Reporting import that hit its per-run row cap (4,000 rows)
counts as pending too: the background runner starts the next viewing-record pass by itself
until the import has caught up with the plugin's history.

## Parental Limits For Limited Accounts

An account with a Jellyfin parental limit must never be suggested a title above its limit, and
never one whose rating is unknown. This applies to both scoring versions (today's lists and
the V-041 recipe), the Stremio catalogs and the V-041 starter lists.

* The limit comes from the account's Jellyfin user policy (`GET /Users` policy fields, falling
  back to `GET /Users/{userId}`): `MaxParentalRating` (age score), `MaxParentalSubRating`
  (sub score) and `BlockUnratedItems` (unrated item types; `Movie` / `Series` count as a
  limit). Nothing is configured per household.
* A title's rating is the library item's Jellyfin `OfficialRating` first, else the TMDb
  certification stored with its facts - `US` first, then the server's country from Jellyfin's
  `UICulture` region (`GET /System/Configuration`, e.g. `en-US` -> `US`).
* Ratings map to ages through one table (Jellyfin's own US age numbers plus common foreign
  systems; bare numbers are ages):

  | System | Ratings -> age |
  | --- | --- |
  | US movie | G 0, PG 10, PG-13 13, R 17, NC-17 18 (Approved 0, X 18) |
  | US TV | TV-Y 0, TV-Y7 7, TV-G 0, TV-PG 10, TV-14 14, TV-MA 18 |
  | GB | U 0, 12/12A 12, 15 15, 18/R18 18 |
  | DE | FSK 0 0, FSK 6 6, FSK 12 12, FSK 16 16, FSK 18 18 |
  | FR | TP 0, -10 10, -12 12, -16 16, -18 18 |
  | AU | G 0, PG 10, M/MA15+ 15, R18+/X18+ 18 |
  | CA | G/E/C 0, C8 8, PG 10, 14A 14, 18A/R/A 18 |
  | JP | G 0, PG12 12, R15+ 15, R18+ 18 |
  | IT / ES / NL / SE / BR | T/APTA/AL/BTL/L 0, VM14 14, VM18 18, ages 6-19 as themselves |

  `NR`, `Not Rated`, `Unrated`, `N/A`, `Unknown` and empty strings are not in the table: they
  are "no usable rating".
* Comparison mirrors Jellyfin's `BuildMaxParentalRatingFilter`: a rated title is within the
  limit when its age is below the limit, or equal to it with a sub score (0 when unknown)
  within the limit's sub score.
* Fail closed: for an account with a limit, a title with no usable rating from either source
  is never suggested (Jellyfin itself shows unrated items to limited accounts unless
  `BlockUnratedItems` lists their type, so the per-user listing cannot be trusted for this).
  A policy that cannot be read (user missing, request failed, malformed) gives that account
  no titles at all. A limit carrying only a sub score cannot be compared and also allows
  nothing.
* Unlimited accounts (no score limit and no Movie/Series unrated block) are unaffected.

## Runtime Data Layout

Mount `./data` to `/data` if you want direct access to runtime artifacts.

| Path | Purpose |
| --- | --- |
| `./data/vanguarr.db` | SQLite database for runs, decisions, and runtime settings |
| `./data/profiles/*.json` | Canonical user manifests |
| `./data/profiles/*.txt` | Derived profile summaries |
| `./data/logs/vanguarr.log` | Application log file |

## Web Interface

Important operator routes:

| Route | Purpose |
| --- | --- |
| `/` | Dashboard with health, manual triggers, and profile cards |
| `/logs` | War Room decision log (searchable, with All / Requests / Suggestions views) |
| `/settings` | Runtime settings editor |
| `/manifest` | Profile manifest editor, profile actions and Decision Dry Run |
| `/backtesting` | Backtesting a profile from history before a cutoff date |
| `/healthz` | Health probe |

## Deployment Notes

### Docker / Unraid / OpenShift-Style Platforms

* Mutable runtime data lives under `/data`, not `/app`.
* The container supports arbitrary non-root UIDs in group `0`.
* For host-based Ollama on Docker, you can use:

```yaml
extra_hosts:
  - "host.docker.internal:host-gateway"
```

Then point `OLLAMA_API_BASE` to `http://host.docker.internal:11434`.

### Scaling

* With SQLite and the in-process scheduler, run a single replica.
* If you need multiple web replicas, disable the built-in scheduler in web pods and move scheduling/persistence outward.
* Use `/healthz` for container health probes.

## Related Docs

* [Jellyfin Plugin Setup](jellyfin-plugin.md)
* [How Vanguarr Works](how-it-works.md)
