# Vanguarr 1.0.0

**Personal suggestions that learn from what your household really watches**

Vanguarr 1.0.0 is the biggest change since 0.2.2. Each person still gets their own
`Suggested Movies` and `Suggested Shows` inside Jellyfin (and a Stremio catalog), but the
recommendations now come from a new local, explainable scoring recipe built on the full viewing
record.

## What is new

* **Per-person scoring from the whole viewing record.** The new V-041 recipe blends what a
  person watches and finishes, who made a title, related titles, what others in the household
  watch, popularity and mood, with equal weights and no AI calls when lists are built. Movies
  and shows are ranked separately, both your Jellyfin history and your Playback Reporting
  history feed both shelves, and films watched across two sittings count as finished. On the
  live replay the new recipe put 46 of 185 titles in the top 20 against 18 for the previous
  scoring (chance 14.5).
* **Reasons you can read.** With the new scoring, each suggestion says in a few words why it
  is there and names the title you watched that it comes from — for example "Same franchise as
  ...", "With <person> from ...", or "Because you watched ..." — built in by Vanguarr itself
  with no AI model needed. Starter lists use simple labels ("household favorite", "popular on
  TMDb", "available in your library") without scores or vote counts.
* **Optional model-written list reasons (off by default).** If you want friendlier writing on
  your lists, turn on List Reasons Enabled in Settings > List Reasons: after the daily refresh
  finishes, a separate background pass asks your configured model for one short "Because you
  watched ...: ..." line per shown title, built only from that person's own watching history
  and the facts passed to it. Every named title is checked against that person's own viewing,
  wording stays neutral on shared and limited accounts, any missing or unverified answer keeps
  the built-in reason, lists never change order or membership, and the refresh itself is never
  delayed. Lists stay fully usable with it off.
* **Starter lists for new or thin profiles.** Someone with little or no watch history no
  longer gets an empty shelf: they get a labelled starter list of up to 20 movies and 20 shows
  (household favourites first, then popular and well-rated titles), and their Stremio catalog
  fills with streaming titles using the same ranking.
* **Parental limits hold in every list.** Accounts with a Jellyfin parental limit are never
  shown titles above their limit or titles without a usable rating — in Suggested For You,
  starter lists or Stremio catalogs, under either scoring version. The limit comes from each
  account's Jellyfin policy and a title's rating from Jellyfin, else TMDb's certification; when
  the policy cannot be read, nothing slips through. Unlimited accounts are unaffected.
* **Streaming titles in Stremio.** Your Stremio catalogs now include on-demand (streamed)
  library titles as well as owned ones, so AIOStreams and Gelato can turn more picks into
  streamable Jellyfin items. Every shown list is recorded, and a new List Feedback tile on the
  dashboard shows how many started titles had been on a list before playing.
* **Heart to Seer, per profile.** A profile can automatically request hearts on streamed
  (on-demand) titles in Seer as that person, with per-profile modes, a weekly limit, a short
  cancel window and retries. Off by default.
* **Fast daily refresh without model calls.** While the new scoring is active, lists refresh
  daily and shortly after someone finishes a title, with no AI calls; refreshing one person
  reads only that person from Jellyfin. Lists wait with their existing content while the first
  fill finishes, so they never go empty.
* **Seasonal sense:** with the new scoring, Christmas titles are pushed out of the top of the
  list outside 1 November to 1 January (your server's time zone) so they do not crowd January
  lists - unless that person's own history shows they watch Christmas titles out of season.
  The check comes from your cached TMDb facts (no title list), is on by default with the new
  scoring, and can be turned off with Damp Out-Of-Season Holiday Titles in Settings > Tuning.
* **A local viewing record and TMDb facts.** Playback history is imported through the
  Playback Reporting plugin's HTTP API (or active Jellyfin sessions when the plugin is
  absent), cleaned and kept locally; phantom streamed titles that looked "watched" with no real
  play are ignored, and a busy playback database is retried quietly instead of failing the
  task. TMDb keywords, cast, collections, recommendations and certifications are cached
  locally in the background — nothing extra leaves your server beyond normal TMDb requests.
* **Jellyfin plugin:** builds for Jellyfin 10.11 and 12.3, per-type suggestion shelves, and an
  optional quiet movie handover task (off and report-only by default; shows are never removed).

## How to upgrade

1. Back up your Vanguarr data — at least `vanguarr.db` and `profiles/`, usually the whole
   `/data` volume or appdata folder.
2. Keep a copy of the image you run today, so you can go back without a rebuild:
   `docker tag ghcr.io/sparksbenjamin/vanguarr:latest vanguarr:before-1.0.0`
   (use your own image name if it differs).
3. Pull the new image (tag `v1.0.0` or `latest`) and restart the container with the same
   `/data` volume and environment variables.
4. Vanguarr migrates the database automatically on startup. Existing profiles, suggestions,
   Stremio catalogs, request history and settings are kept.
5. Watch the dashboard and Settings pages while the first fill runs. Both fills start by
   themselves on upgrade:
   * Viewing Record syncs playback history every 5 minutes (the first import catches up over a
     few runs on large histories).
   * Library Facts fetches TMDb facts in the background.
6. Check Health and the new List Feedback tile. If you use the Jellyfin plugin, install the
   matching 10.11 (`1.2.9.0`) or 12.3 (`1.2.10.0`) plugin build.

New installs start on the new scoring (`v041_recipe`). Existing installs keep the scoring
they run today — if it was `baseline`, it stays `baseline` — until you choose `v041_recipe`
in Settings → Tuning; switching rebuilds the lists right away once the first fill is complete.
An explicit `SCORING_VERSION` environment value wins. The Decision Engine keeps today's
scoring for requests.

## What changes by itself after upgrade

* The database gains local tables for playback sessions, viewing-record state, list
  impressions, library facts and the first-fill milestone, plus new columns for on-demand
  state and listed scoring version. Migrations happen once on startup.
* New settings appear with defaults: Viewing Record enabled (every 5 minutes, 730-day
  retention), Library Facts enabled (02:45 daily), V-041 List Refresh schedule (06:00 daily,
  when the recipe is active), Damp Out-Of-Season Holiday Titles on (only does anything while
  Scoring Version is `v041_recipe`), List Reasons Enabled off (optional model-written
  reasons). Existing custom settings are preserved.
* A fresh install starts on `v041_recipe` and its first fill finishes by itself; Library Sync
  starts automatically at startup (or as soon as Jellyfin is saved in Settings) so the empty
  library is indexed within minutes rather than waiting for the next scheduled sync, and lists
  wait until it has titles. Without a TMDb key or watch history the recipe still builds starter
  lists from the library data; a failed first sync retries quietly with backoff, and the play-history import starts right away when that first library sync starts or recovers. Lists written while the first fill is still finishing already hold to parental limits and unrated rules.
* A first viewing-record import and the first TMDb facts fill run in the background; until
  facts and item details finish, scoring falls back to library data and existing suggestion
  lists are not emptied.
* New list snapshots do not change current scoring unless you switch `Scoring Version` to
  `v041_recipe`. Once switched, lists fill by rank (the old 0.58 threshold no longer applies)
  and thin profiles get starter lists.
* Hearts to Seer and plugin handover stay off/report-only by default.

## How to go back

* Stop Vanguarr, restore your backed-up `/data` (database and profiles), and start the image
  you kept (`vanguarr:before-1.0.0`). This is the safest rollback and returns lists and
  settings exactly as they were.
* No `0.2.2` image is published on GHCR. If you did not keep yours, build it from the tag:
  `docker build -t vanguarr:0.2.2 "https://github.com/sparksbenjamin/Vanguarr.git#0.2.2"`
* If you only want to undo the new scoring without rolling back the image, set `Scoring
  Version` back to `baseline` in Settings → Tuning. You can also disable Viewing Record,
  Library Facts, Damp Out-Of-Season Holiday Titles or List Reasons in Settings while keeping
  the new version installed.
* The database changes are additive; an older image can usually read the upgraded database,
  but restoring the backup is the supported way back. The Jellyfin plugin follows its own
  version line: reinstall the previous plugin build if needed.
