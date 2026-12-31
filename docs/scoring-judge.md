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

Optional flags: `--cutoffs 14,30,90` (period boundaries in days), `--output report.json`,
`--metadata metadata.json` (optional local TMDb metadata), `--movielens similarity.json`
(optional local MovieLens similarity mapping) and `--viewing-record viewing-record.json`
(optional local output of V-040 part 1's `build_viewing_record`). Without `--output` the JSON
report goes to stdout. The same input always produces the same numbers. The exporter requests
`DateCreated` for library items and playback history. Optional source files are never bundled
in the repo or image and may be omitted: every variant works without them.

## Holdout method

For each user, the newest play is the anchor. `--cutoffs 14,30,90` creates **separate
non-overlapping periods** so each hidden title is counted once:

* `0-14d`: first play in `(newest - 14d, newest]`, cutoff `newest - 14d`.
* `14-30d`: first play in `(newest - 30d, newest - 14d]`, cutoff `newest - 30d`.
* `30-90d`: first play in `(newest - 90d, newest - 30d]`, cutoff `newest - 90d`.

For each period:

1. The profile is built from plays at or before the period cutoff, plus the exported hearts.
2. Candidates are library movies and shows with `DateCreated` (or `DateAdded`) at or before
   the cutoff that the user had not watched at or before the cutoff. Items without a parseable
   added date are excluded as not provably available and counted in
   `library_missing_added_date` / the report warnings.
3. The hidden titles must also have been added to the library at or before the cutoff; those
   without proof of availability are reported in `hidden_not_in_library`.
4. The judge ranks the eligible candidates and scores the hidden titles that exist in the
   library at the cutoff.

`hidden_total` counts every hidden title in the period, `hidden_in_library` counts those the
library export can rank at the cutoff, and `hidden_not_in_library` reports the difference.
Metrics use the in-library hidden titles. Hearts carry no favorite timestamp in the Jellyfin
export and are used as-is.

## Metrics

Per user and period, reported for `overall`, `movie` and `tv` separately:

* `recall@20`, `recall@50`, `recall@100`, `ndcg@20`, `mrr` and `first_hit_rank` over the
  hidden in-library titles.
* `median_rank_percentile`: median across hidden titles of `1 - (rank - 1) / (N - 1)` where
  rank is 1-based position in the ranked eligible list of N candidates (1.0 = top, 0.0 =
  bottom; missing hidden titles count as 0.0).
* `distinct_genres`, `top_genre_share` (share of the most common genre among top-20 genre
  mentions) and `score_spread` (top-20 max score minus min score) for list variety and spread.

Every period result and summary also includes two reference rows independent of the variant:

* `chance`: expected metrics for a uniformly random order of the eligible candidates
  (`recall@k = min(k, N) / N`, expected NDCG@20, exact expected MRR, median percentile 0.5).
* `popularity_quality_only`: ranking eligible candidates only by `2 * rating +
  log1p(vote_count) + log1p(popularity)` with deterministic title tie-breaks.

The summary averages each user/period evaluation that had at least one in-library hidden
title.

## Noise warning

Holdout sizes are small. The report includes `sample_sizes` and `warnings`; when fewer than 10
hidden movies or fewer than 10 hidden shows exist across a run, the warning says so plainly.
Treat differences at these counts as noise, not progress.

## Variants

`baseline` wraps the current production scoring unchanged: newest 40 episode plays
(the pre-step-2 default frozen in the judge even though new installs now default to full
history), the 12-play recent window, the global genre cap and the existing `format_fit`.
Named variants in `app/core/scoring.py`: `step1_genre_vocab`, `step2_history_decay`,
`step2_halflife_30`, `step2_halflife_180`, `step3_separate_tastes`,
`step4_distinctiveness`, `combo_1_2`, `combo_1_2_halflife_30`, `combo_1_2_halflife_180`,
`combo_1_3`, `combo_1_2_3`, `v040_part3_candidates`, `v040_part4_ranking`,
`v040_movies_part3`, `RECIPE` (`v041_recipe`) and the six `v040_ablate_<source>` variants
(`franchise_cast_theme`, `tmdb_recommendations`, `similar_taste_people`, `household`,
`popular`, `new`). Combination
variants are tested to contain the earlier behaviours they build on. A variant replaces
baseline only where the judge shows a gain, behind the `scoring_version` setting; the default
stays `baseline` until Ben flips it.

The ablation variants drop one candidate source at a time, redistribute equal weight across
the remaining five sources, keep movies and shows reported apart, and record
`v040_ablation_dropped` on every pick. Run them in one report with the other rows, for
example `--variants baseline,v040_part3_candidates,v040_ablate_household,...`.

`v040_movies_part3` is the first-release production variant: movies use part 3 equal-weight
source scores (z-scored per media type and calibrated to a 0-1 display score for existing
thresholds), while shows keep baseline scoring unchanged. Production wires it behind
`SCORING_VERSION` (`baseline` default, `v040_movies_part3` opt-in) in Suggested For You,
Decision Engine candidate preparation and backtesting; each ranked movie keeps its baseline
score in `baseline_deterministic_score`, its baseline breakdown in `baseline_score_breakdown`,
and the new source provenance/breakdown in `v040_*` fields. Shows are untouched. Optional TMDb
metadata and MovieLens similarity remain optional; household peers are read from other stored
profiles locally, never bundled or sent out.

`RECIPE` (registered also as `v041_recipe`) is the V-041 scoring variant implemented in
`app/core/v041_scoring.py` from the agreed consumed-data contract
(`.fleet/briefs/V-041-interface.md`): per-person title weights = engagement x
`(0.25 + 0.75 * 0.5^(age/60 days))`, mood weights = engagement x `0.5^(age/4 days)`, six
signal groups (content, people, related, household, crowd, mood), each signal standardized
over the candidate set and clipped at +/-12, each group standardized and clipped at +/-4,
equal-weight summed, movies and shows ranked apart, both history kinds feeding both lists.
The recipe consumes library titles, merged viewing events, household events and optional
TMDb facts; no MovieLens or text embeddings are used, watched/blocked/inaccessible titles
are excluded. A history item with no play count, no last-played date and no local session is
not a play (phantom Gelato series are dropped from the profile and from "already watched",
so they can be suggested); the same rule is applied after Jellyfin history reads on the
profile, suggestion and Decision Engine paths. Profiles with fewer than 3 really watched
titles get the labelled `starter_list` instead of empty scores: up to 20 movies and 20 shows
ranked by household favorites (within that person's allowed/blocked limits), popularity and
quality, never empty when eligible library titles exist. `SCORING_VERSION=v041_recipe`
is available as an opt-in value with `baseline` still the default; Decision Engine keeps
today's scoring.

## V-041 day-by-day replay

`python -m app.judge replay-v041 --export v041-judge-export.json --variants RECIPE
[--bootstrap-samples 4000] [--output report.json]` runs the day-by-day replay over a local
V-041 export (`.fleet/briefs/V-041-interface.md` section 6; offline, no network, no model
calls). It mirrors the V-041 prototype semantics:

* Targets are per-user titles that were really watched (`first_real_start`): a movie target
  liked when its best finish share >= 0.5, a show target liked when at least 2 distinct
  finished episodes have finish share >= 0.5; targets are visited in first-real-start order.
* Each target profile uses only merged viewing events before `first_real_start - 12 hours`;
  targets with fewer than 3 seen titles are skipped and counted under `skipped`.
* Same-kind library candidates require a parseable `library_added_at <= cutoff`, respect
  `allowed_title_keys`/`blocked_title_keys`, exclude seen titles, and the target itself is
  forced into its candidate list (counted in `re_added_later` when its added date is after
  cutoff). Titles without `library_added_at` are excluded and reported in
  `library_missing_added_date` / warnings.
* The replay refuses to emit a report when the run is meaningless: a median candidate count
  below 50 per target, more than half the library titles missing `library_added_at`, no
  scored targets, or a perfect `chance` top20 score (chance top20 equals all targets). It
  exits non-zero with an error naming each condition and its counts, and writes no report.
* Movies and shows are ranked apart; `top20` is per kind and `together.top20` is the sum of
  movie and show hits (the 45-of-200 headline). The report includes `chance`, `today` (the
  frozen baseline rebuilt from pre-cutoff events) and `RECIPE` rows, top10/top20/top50,
  median place/candidates, per-person counts, person-week bootstrapped 95% range for the
  top20 gain (`gain_vs_today_top20_ci95`), and an optional `include_targets` debug path for
  tests only. By default no watched titles are emitted in the report; small samples warn.

## V-040 candidate sources (part 3)

`v040_part3_candidates` gathers picks from six sources and records `v040_source_scores`,
`v040_pick_sources` and the weighted `score_breakdown` on every candidate:

* `franchise_cast_theme`: weighted TF-IDF neighbours of liked titles (keywords, cast, crew,
  collection, genres, overview tokens; degrades to genres/overview without TMDb).
* `tmdb_recommendations`: TMDb recommendation lists around liked titles and candidates
  (empty without metadata).
* `similar_taste_people`: optional MovieLens similarity provider (empty when absent).
* `household`: titles other people in the export watched before the cutoff.
* `popular`: vote count/rating popularity.
* `new`: how recently a title was added to the library.

The judge attaches per-user/per-period context (training history, hearts, all users for the
household source, cutoff, optional metadata and optional similarity provider) only for variants
that declare `rank_with_context`. Movies and shows are z-scored separately per media type.
The part-3 source records provenance on its copy of each candidate; no optional source data or
household data is stored in the repository or image.

## V-040 fitted ranking (part 4)

`v040_part4_ranking` combines the same six source scores with a few weights per media type.
For each media type, the user's training history is split into chronological blocks: earlier
blocks build a pseudo-profile, the next block is a pseudo-holdout, and the weights are fitted
there before the judge checks the later evaluation periods. The target is expected enjoyment,
not a click: per-user `enjoyment` / `viewing_record` values (`share_watched`, `finished_share`,
or a 0-1 score) are used when present; otherwise watched titles score 1 and unwatched candidates
score 0 as a documented fallback. A ridge penalty shrinks weights toward equal weights (1/6),
and negative weights are clipped before normalising. The fit is per media type so movies and
shows get separate weights; equal weights remain the default and fitted weights are used only
when there are at least two earlier periods and enough samples for that media type, otherwise
the fit records `fit_used: false` and falls back to equal weights (insufficient history also
falls back).

Every pick still records its raw sources, `v040_source_weights` (the fitted weights used),
`score_breakdown` (weight x z-score per source) and `v040_fit` (`samples`, `periods`,
`target_mode`, `fit_used`, `ridge_strength`, `shrinkage_target`) so the ranking is explainable.
Optional MovieLens/TMDb files and household peers are used when supplied and never bundled.

## Viewing-record liking and enjoyment (V-040 part 1 bridge)

`app/core/v040_liking.py` consumes the local output shape of part 1's
`build_viewing_record` without importing or bundling it. Per title it derives one graded
`liking_score` (finished high, paused moderate, clear drops mildly negative, rewatch bonus,
unknown stays unknown) and a share-watched expected-enjoyment target (`share_finished`, or
1.0/0.5 for finished/paused when no share exists). `viewing_record_lookup` maps
`media_type:title` keys for a user and respects a cutoff using the viewing record's own
`last_watched`/`first_watched` dates. The judge accepts an optional local viewing-record JSON
(`--viewing-record`) or an `export["viewing_record"]` object and passes its per-user lookup
into `v040_part4_ranking`'s target (`target_mode: enjoyment`) and context; explicit export
`enjoyment`/`viewing_record` fields still win. No viewing-record data is committed or
bundled, and lanes only use synthetic viewing records in tests.
