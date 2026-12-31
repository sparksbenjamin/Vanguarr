# How Vanguarr Works

This page is the technical map of the system behind the pitch in the main [README](../README.md).

## The Short Version

Vanguarr has one core job: turn real household watch behavior into better media decisions.

It does that by combining:

* watch history from Jellyfin or Plex
* durable per-user taste manifests
* deterministic ranking in code
* optional TMDb enrichment
* optional LLM assistance
* Seer-compatible request creation
* native Jellyfin suggested views

## System Flow

```mermaid
flowchart LR
    A["Media server watch history"] --> B["Profile Architect"]
    B --> C["Profile JSON manifest"]
    B --> D["Summary block (.txt)"]
    A --> E["Seed lanes: top / repeat / recent / genre-anchor"]
    E --> F["Seer recommendations + trending"]
    F --> G["Deterministic ranking in code"]
    C --> G
    H["TMDb enrichment (optional)"] --> G
    G --> I["Diversified shortlist"]
    I --> J["LLM final vote (optional)"]
    J --> K{"Confidence >= threshold?"}
    K -->|Yes| L["Create Seer request"]
    K -->|No| M["Store IGNORE decision"]
    L --> N["SQLite logs + dashboard"]
    M --> N
```

## Profile Architect

`Profile Architect` is the part that learns the household.

For each user, it can derive:

* top titles
* repeat watches
* recent momentum
* ranked genres
* release-era preferences
* format preferences
* discovery lanes
* favored people, brands, and collections

It writes that result as:

* `username.json` as the canonical profile manifest
* `username.txt` as the readable summary block

## Decision Engine

`Decision Engine` is the part that scouts outward.

It:

* builds seeds from watched history
* pulls candidates from Seer recommendations and trending feeds
* enriches the best candidates with TMDb data when available
* scores candidates in code
* optionally asks an LLM for a final assist
* creates requests only when the final confidence clears your threshold

That means the LLM is helpful, but not in charge.

## Suggested Views In Jellyfin

Vanguarr can also work inward, not just outward.

When the Jellyfin companion plugin is installed:

* `Library Sync` indexes what is actually available in Jellyfin
* Vanguarr builds per-user suggestion snapshots from that indexed catalog
* The plugin resolves those snapshots back to real Jellyfin library items
* Jellyfin exposes them as native `Suggested Movies` and `Suggested Shows` views

This avoids:

* symlink libraries
* duplicate metadata trees
* per-user library explosions
* brittle filesystem tricks

For setup details, see [Jellyfin Plugin Setup](jellyfin-plugin.md).

## Stremio Catalogs And Streaming

Vanguarr does not stream anything. What it does is publish the same ranked picks as a Stremio catalog addon, so separate projects can make them streamable:

* `GET /stremio/manifest.json` lists the catalogs: one blended household catalog (`vanguarr-all-movies`, `vanguarr-all-shows`, on by default) and one pair of catalogs per profile name listed in `Stremio Catalog Profiles` (`vanguarr-<profile>-movies`, `vanguarr-<profile>-shows`). With the setting blank, only the household catalog is published.
* `Stremio Catalog Refresh Schedule` (daily by default) rebuilds snapshots from the Decision Engine shortlist per profile. The refresh never creates Seer requests. It drops titles that are not out yet, titles with no IMDb id (resolved from candidate external ids, then TMDb `external_ids`, then the Seer detail endpoints, because Gelato keys items on IMDb ids) and titles under `Stremio Catalog Minimum Score` (0 by default).
* [AIOStreams](https://github.com/Viren070/AIOStreams) reads the catalog and resolves streams from the sources configured there. [Gelato](https://github.com/lostb1t/Gelato), a Jellyfin plugin, turns Stremio catalogs into on-demand Jellyfin libraries. Every published catalog becomes a Gelato catalog entry, so add profiles to `Stremio Catalog Profiles` deliberately.

The settings are listed in [Configuration Reference](configuration.md#stremio-catalogs-gelato--aiostreams).

## Heart To Download, Per Profile

A profile can be set to turn its hearts into downloads, but only for titles it is streaming on demand.

* The `Heart to Seer` panel on the profile page sets `Off` (default), `First season`, or `All seasons`. Movies are requested for any mode except `Off`.
* Turning it on records that profile's current hearts as the baseline, so only hearts added afterwards count. Turning it off and on again takes a new baseline.
* A new heart on an on-demand (Gelato) title waits 10 minutes before it is filed with Seer. Removing the heart during that window cancels it; removing it later never cancels a request or deletes anything.
* Nothing is requested when a real local copy is already in the library, or the title is already requested or already known to Seer.
* Each profile can name an optional Seer user, so Seer's own approvals and quotas apply to that person, and has a weekly limit (default 5). Without one, the request goes as `Seer Request User ID` when that is set, otherwise as Seer's default requester. Vanguarr does not set Radarr or Sonarr tags.
* At most one submission happens per profile and title, across restarts and retries. Failed submissions retry up to three times and are shown on the profile page and in the War Room.
* Every submission, skip, cancellation and failure writes a decision-log row with engine `Heart to Seer` and source `heart`.
* There is no score threshold and no LLM vote: the heart is the decision. Hearts keep feeding profiles and suggestions exactly as before.

How Vanguarr knows a title is on demand: the item's own Jellyfin marker. `LocationType` Remote (a Gelato stub such as `gelato://stub/tt...`) is on demand with no setting at all, which is how the plugin treats those titles too. Channel, virtual, offline and pathless items are never on demand. For setups whose on-demand copies are ordinary files, `On-Demand Libraries` in Settings lists those Jellyfin libraries and their files count as on demand; a FileSystem item outside the listed libraries stays local. No filesystem path is hardcoded. Library Sync stores the same answer on each indexed row (`on_demand`), and the heart poll runs on `Heart Request Poll Schedule`, lists favourites only for profiles with the mode on, and makes no Seer or LLM calls until a heart is due.

Upgrades: rows indexed before the `on_demand` column existed start as local until the next Library Sync. The local-copy check reads the stored Jellyfin payload of those rows as well, so a Gelato row is still recognised as on demand and cannot block a heart request; and since only rows known to be local can block one, an old row can never cause a wrong request either.

When the download lands, Jellyfin can hold two items for one title: the on-demand copy that carries the heart and watch progress, and the new local copy. Vanguarr never requests the title again and treats the local copy as already here; the duplicate items themselves are a Jellyfin/Gelato library matter.

## Viewing Record

Before profiles can go beyond the recent-history list Jellyfin exposes, Vanguarr keeps its own
viewing record. The Playback Reporting plugin stores every playback session on a Jellyfin server
(user, item, start, seconds, device); when the plugin is installed Vanguarr imports it
incrementally through the plugin's admin HTTP API, never by reading Jellyfin's database files.
When the plugin is absent, Vanguarr polls Jellyfin's active sessions and records sessions itself.

The raw rows are cleaned (negative durations, live TV kept separate, autoplay chains and tiny
sessions flagged) and kept locally for the retention window. From them Vanguarr derives, per
person and title: first and last watched, minutes, share of the runtime finished, episodes per
sitting, rewatches, whether a title was finished, paused or dropped, usual viewing hours,
weekday versus weekend use, and which devices were used. Nothing about the record leaves the
Vanguarr database.

The same job also records the feedback loop list building needs: every Suggested For You
snapshot and every Stremio catalog snapshot writes down which titles it showed to which person
(rank, first and last shown, times shown). When a later session plays one of those titles, the
play is linked back to the showing. Recording this early matters because a list that was shown
before recording started can never be reconstructed.

## Library Facts

Scoring compares titles by what they are made of, not just their genres: keywords, cast,
directors, writers, creators, franchise and TMDb's own recommendation lists. Vanguarr fetches
those TMDb facts for every library title in the background and keeps them in its local database,
refreshed slowly (180 days, TMDb's caching limit) and paced so TMDb is not hammered. Titles that
only carry an IMDb id are resolved to a TMDb id through TMDb's `/find` endpoint so every row
shares the same title key. The cache is local only: nothing is committed or bundled, and when
TMDb is not configured scoring falls back to the library's own genres and overviews.

## Merged Viewing Record And Judge Export

V-041 scores people from one merged viewing record per person. It combines the playback sessions
from the viewing record (Playback Reporting history when the plugin is installed, active-session
recordings otherwise) with Jellyfin's own played history, fetched in full through the same
hardened paging the profiles use. A Jellyfin history row is dropped when a session for the same
person and item already covers it (started within 24 hours of the row's `LastPlayedDate`);
history plays without a session are kept so plays from before the plugin history still count.
When a history row merges into a session, its `Played=true` proof is kept: that session/item is
finished (`finish_share` 1.0 for the item) even if the sitting was shorter than the runtime.
Separate sittings of the same item add up (capped at 1.0) in the recipe, the viewing record and
the judge; a real 20% drop that Jellyfin does not mark `Played` stays dropped.
Jellyfin `Series` rows are ignored because episodes carry the plays. Phantom plays are dropped:
Jellyfin reports Gelato titles without loaded episodes as `Played=true` with `PlayCount=0` and
no `LastPlayedDate` (and no session), which is not a play - such rows never become events and
never mark a title as watched, so those titles stay suggestable. The record carries every event
with its tiny, autoplay and invalid flags, and first/last real starts per title.

Per-user library access comes from Jellyfin's per-user item listing, which applies that user's
library access, parental rating and blocked tags, so a child's list can never include titles the
household watched on another profile. Vanguarr's own hard blocks (profile blocked titles and the
global exclusion list) are supplied beside it.

The judge export writes the whole package - library titles, merged viewing, household viewing,
per-user access and TMDb facts - to `<DATA_DIR>/v041-judge-export.json` with
`python -m app.core.v041_export`, for the offline day-by-day replay. The file stays local; nothing
from the household is committed or bundled.

## V-041 Fast Lists

When the V-041 recipe is the active scoring version (`scoring_version = v041_recipe`), Vanguarr
rebuilds each person's `Suggested For You` snapshot and Stremio catalog with a fast path that
makes no model calls: the pure recipe scores the library titles from the merged viewing record,
per-user library access, hard blocks and cached TMDb facts, and the lists fill by rank. The
refresh runs daily and shortly after someone finishes something (the viewing-record sync notices
a session that reached 90% of the title's runtime), because mood is worth catching while it is
fresh.

Every shown list (suggestions and Stremio catalogs) is recorded with the scoring version that
produced it, and a counter shows how many started titles had been on a shown list before, so real
use decides which scoring wins. While the recipe version is not active, the fast path does
nothing and today's suggestion refresh keeps running unchanged.

While the V-041 recipe is active and its first fill is complete, the recipe is the only
writer of the Suggested For You rows and the Stremio catalog rows: suggestion and Stremio
triggers route to the recipe refresh (for that person or all users, overlapping triggers
collapse into as few runs as possible) and make no model calls; while the fill is incomplete
the older path keeps working. A refresh for one person only reads that person from Jellyfin
(access and played history); Profile Architect and Library Sync each finish with one refresh
for everyone they processed instead of one per person. Switching the scoring version rebuilds the lists immediately -
with the recipe when switched on, with today's path when switched back.

The code-made reasons shown on the V-041 lists need no model: they name the watched title
they came from with one line per title, strongest first - "Same franchise as X", then
"Because you watched Z" (TMDb related or matching themes), then "With `<person>` from Y"
(top-billed cast first 5, director) or "From the creator of X", then the next reason when
nothing qualifies. Reasons are built only after ranking, in list order, for the rows really
stored in each list; Suggested For You and the Stremio catalog count the 3-per-watched-title
spread cap separately, a title shown in both places gets the same reason text, and when the
cap leaves no under-cap choice the next watched title or reason type is used before ever
falling back to availability. Only really watched titles are named (movies at least half
their runtime, shows at least 2 episodes), and vote counts and ratings are never used
("Popular in the household" only when nothing better exists, otherwise "Available in your
library").

Out-of-season Christmas titles are a judged change: the replay variant
`v041_recipe_seasonal` detects Christmas titles from the stored facts (title, collection or
genre says Christmas, or the overview says Christmas with a Christmas or holiday/holidays
keyword; generic holiday/new-year words alone and overview- or keyword-only matches do not
count) and pushes them out of the top of the list outside 1 November..1 January
server-local, unless the person's own history shows a Christmas title watched out of season;
inside the season it matches `RECIPE`. The product switch (`seasonal_damping_enabled`) is on
by default and only takes effect through the V-041 recipe list path.

Parental limits are enforced before any list is built: for a limited Jellyfin account, titles
above its limit or without a usable rating (library `OfficialRating`, else the TMDb
certification stored with the facts) are dropped from the V-041 allowed keys and from today's
candidate shortlist - which also feeds the Stremio catalogs - and starter lists use the same
keys. An unreadable policy fails closed: the account gets no titles until the policy can be
read again.

After an upgrade the first fill runs to completion in one paced background pass (TMDb facts for
every library title, Jellyfin item details for every session) instead of dripping out over days,
and the lists are held on today's scoring until it is complete - the settings page shows the
remaining counts. Completion is a one-time milestone stored with its date and never falls back:
a new title, a stale fact or a new play without details later only means those few titles score
with what is known (new titles get a facts pass after the sync that added them, limited accounts
still fail closed on unknown ratings), and the status page shows "first fill done on <date>, N
titles waiting for facts". Until item details arrive an episode cannot be tied to its show, so
it is skipped rather than counted as a title of its own.

## List Reasons (V-037 part D)

`List Reasons Enabled` (default off) adds a separate background pass that decorates the list
rows after a refresh has already written and returned its Suggested For You and Stremio lists.
For each shown title it asks the configured model for one short "Because you watched X: ..."
line using only the score parts and facts passed in. Only eligible own-history titles are
offered: movies watched for at least half their runtime and shows with at least two real
episodes; for each shown title the few watched titles that drove its score (same franchise,
shared people, TMDb related, theme match) come first, then the most watched and recent titles
- never an alphabet cut. The model must take the watched title the built-in reason already
chose (`builtin_watched_title`, still the at-most-3 spread chosen for the stored list),
lead with it, stay at or under 110 characters and never cite vote counts, ratings or
numbered scores. With an empty history
no line may claim watching or liking and popularity boilerplate ("Popular in the household",
"TMDb favorite") is rejected; the model instead describes what the title is from its facts
(year, media type, genres, overview). Every quoted, based-on or unquoted library title in
the line is checked (shown-title words and franchise words of the shown title are fine);
one-word library titles match only when quoted or capitalized in the middle of a sentence
and not part of the shown title or a capitalized name in its overview, so ordinary words
like If, Up, Home and Family do not reject good lines, while longer titles stay strict.
Before checking, the spans of the shown title and offered watched titles are removed from
the line first (longest first), so a library title inside an allowed one no longer rejects
it; a title inside a word or lower-case common word never counts. One compiled library-title
matcher is built per run (not per line), and cached lines whose inputs did not change skip
validation for speed. The matched title is logged in `matched_titles`. Neutral wording is enforced for shared/limited
accounts (no kids/family claims, no other usernames, no other person's viewing), and a
missing, empty, failed, leaking or unverifiable answer leaves the existing code-made reason
in place — which itself names the watched title when it can ("Same franchise as X", "With
`<person>` from Y", "Because you watched Z", "From the creator of X") instead of vote counts
or ratings. Rejection counts by reason code are returned in the task detail and logged per
account so failures can be inspected without loosening the checks. Verified answers are
cached in `list_reason_cache` by title plus reason inputs (facts, score parts, offered watched
titles, model, prompt version), so a daily run asks the model only for new list entries or
titles whose inputs changed; rejected lines for the same inputs are remembered for 7 days
instead of being asked daily. The original code-made reason is kept in the stored payload for
stable inputs and fallback. Accounts are processed at most 3 at a time. The model limit is 4000 tokens with one logged retry at 8000
when the answer is empty. The pass updates only reasons (the SuggestedMedia `reasoning` column
and Stremio payload `reason`) and never changes list order, membership or the refresh's
timing.

## Why The Profiles Matter

Vanguarr is designed around durable user state instead of temporary recommendations.

That makes it easier to:

* inspect what the system thinks a user likes
* correct it manually
* add exclusions and operator notes
* understand why something was suggested or ignored

Example manifest shape:

```json
{
  "profile_version": "v5",
  "profile_state": "ready",
  "username": "alice",
  "primary_genres": ["Sci-Fi", "Thriller"],
  "adjacent_genres": ["Adventure"],
  "adjacent_themes": ["found family"],
  "explicit_feedback": {
    "liked_titles": [],
    "disliked_titles": [],
    "liked_genres": [],
    "disliked_genres": []
  },
  "profile_exclusions": ["No Horror"],
  "operator_notes": "Prefer high-conviction sci-fi with strong source affinity."
}
```

## Design Principles

Vanguarr is opinionated about where intelligence should live:

* watch history and profile state should be durable and inspectable
* ranking should be deterministic first
* TMDb should add evidence, not authority
* LLMs should assist, not dominate
* every decision should leave a paper trail

That is what makes Vanguarr feel more like a scout reporting back to the ARR stack than a black-box oracle making calls on your behalf.

## Related Docs

* [Configuration Reference](configuration.md)
* [Jellyfin Plugin Setup](jellyfin-plugin.md)
