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

## Heart To Download, Per Profile

A profile can be set to turn its hearts into downloads, but only for titles it is streaming on demand.

* The `Heart to Seer` panel on the profile page sets `Off` (default), `First season`, or `All seasons`. Movies are requested for any mode except `Off`.
* Turning it on records that profile's current hearts as the baseline, so only hearts added afterwards count. Turning it off and on again takes a new baseline.
* A new heart on an on-demand (Gelato) title waits 10 minutes before it is filed with Seer. Removing the heart during that window cancels it; removing it later never cancels a request or deletes anything.
* Nothing is requested when a real local copy is already in the library, or the title is already requested or already known to Seer.
* Each profile can name an optional Seer user, so Seer's own approvals and quotas apply to that person, and has a weekly limit (default 5).
* At most one submission happens per profile and title, across restarts and retries. Failed submissions retry up to three times and are shown on the profile page and in the War Room.
* Every submission, skip, cancellation and failure writes a decision-log row with engine `Heart to Seer` and source `heart`.
* There is no score threshold and no LLM vote: the heart is the decision. Hearts keep feeding profiles and suggestions exactly as before.

How Vanguarr knows a title is on demand: `On-Demand Libraries` in Settings names the Jellyfin libraries that hold on-demand copies. Library Sync and the heart poll compare each item's Jellyfin path with those libraries' locations (and fall back to the library item id), so no filesystem path is hardcoded. The heart poll runs on `Heart Request Poll Schedule`, lists favourites only for profiles with the mode on, and makes no Seer or LLM calls until a heart is due.

When the download lands, Jellyfin can hold two items for one title: the on-demand copy that carries the heart and watch progress, and the new local copy. Vanguarr never requests the title again and treats the local copy as already here; the duplicate items themselves are a Jellyfin/Gelato library matter.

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
