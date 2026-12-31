# Profile and scoring judge

`python -m app.judge` is the offline evaluation harness for viewer profiles and scoring. It
compares named scoring variants against the frozen current scoring (`baseline`) using only a
local export file. It makes no network requests and no model calls.

## Privacy rule

The export contains household viewing history, library items and hearts. It stays on the
machine that produced it. Do not commit it, upload it, attach it to a review or paste it into a
lane session; lanes work from synthetic households in tests only. The export file is written
with owner-only permissions (`0600`).

## Commands

Export from Jellyfin (read-only `GET` calls only):

```
python -m app.judge export --output household-export.json
```

`--base-url` and `--api-key` override `JELLYFIN_BASE_URL` / `JELLYFIN_API_KEY` (or `.env`).
The exporter reads users, full playback history, favorites and the movie/series library, and
prints only counts. It refuses to overwrite an existing file unless `--force` is passed.

Evaluate an export:

```
python -m app.judge evaluate --export household-export.json --variants baseline
```

Optional flags: `--cutoffs 14,30,90` (holdout windows in days) and `--output report.json`.
Without `--output` the JSON report goes to stdout. The same input always produces the same
numbers.

## Holdout method

For each user and each cutoff window:

1. The anchor is the user's newest play. A title is **hidden** when its first play is after
   `newest - cutoff_days`.
2. The profile is built from plays at or before that cutoff, plus the exported hearts.
3. Candidates are library movies and shows the user had not watched at or before the cutoff.
4. The judge ranks those candidates and scores the hidden titles that exist in the library.

`hidden_total` counts every hidden title, `hidden_in_library` counts those the library export
can rank, and `hidden_not_in_library` reports the difference. Metrics use the in-library hidden
titles. Hearts carry no favorite timestamp in the Jellyfin export and are used as-is.

## Metrics

Per user and cutoff, reported for `overall`, `movie` and `tv` separately:

* `recall@20`, `ndcg@20`, `mrr` and `first_hit_rank` over the hidden in-library titles.
* `distinct_genres`, `top_genre_share` (share of the most common genre among top-20 genre
  mentions) and `score_spread` (top-20 max score minus min score) for list variety and spread.

The summary averages each user/cutoff evaluation that had at least one hidden title.

## Noise warning

Holdout sizes are small. The report includes `sample_sizes` and `warnings`; when fewer than 10
hidden movies or fewer than 10 hidden shows exist across a run, the warning says so plainly.
Treat differences at these counts as noise, not progress.

## Variants

`baseline` wraps the current production scoring unchanged: newest 40 episode plays
(the pre-step-2 default frozen in the judge even though new installs now default to full
history), the 12-play recent window, the global genre cap and the existing `format_fit`. Later scoring steps add named variants to the
registry in `app/core/scoring.py`. A variant replaces baseline only where the judge shows a
gain, behind the `scoring_version` setting added with those steps; the default stays `baseline`
until the live baseline has been reviewed.
