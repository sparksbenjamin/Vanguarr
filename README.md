# 🛡️ Vanguarr
### The Scout of the ARR Stack.

[![Docker workflow](https://github.com/sparksbenjamin/Vanguarr/actions/workflows/docker.yml/badge.svg)](https://github.com/sparksbenjamin/Vanguarr/actions/workflows/docker.yml)
[![Tests](https://github.com/sparksbenjamin/Vanguarr/actions/workflows/tests.yml/badge.svg)](https://github.com/sparksbenjamin/Vanguarr/actions/workflows/tests.yml)
[![Latest tag](https://img.shields.io/github/v/tag/sparksbenjamin/Vanguarr?sort=semver)](https://github.com/sparksbenjamin/Vanguarr/releases/latest)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](docs/configuration.md)
[![License: GPL v3](https://img.shields.io/badge/license-GPLv3-blue.svg)](LICENSE)

**Every person in your house gets their own recommendations inside Jellyfin — and can press play on a title you do not own yet.**

Vanguarr reads each person's own watch history from your media server, builds that person a profile of their own, and gives them their own `Suggested Movies` and `Suggested Shows` views inside Jellyfin. Those picks are also published as a Stremio catalog, so AIOStreams and Gelato can turn them into streamable titles in Jellyfin. When someone hearts a streamed title, Vanguarr can send it to Seer as a download request, as that person.

Vanguarr is self-hosted and works with **Jellyfin**, **Plex**, and **Jellyseerr**, **Overseerr**, **Seerr** or another Seer-compatible service. It does not stream anything itself: AIOStreams and Gelato are separate projects you install and configure.

---

## ✨ What Vanguarr Does, In Three Steps

### 1. Suggestions for each person

* Each person gets their **own profile**, built from their **own watch history** on your media server (Jellyfin or Plex), plus favourites, Seer neighbourhoods and optional TMDb and LLM enrichment. It is a durable, readable profile you can inspect and edit.
* The companion Jellyfin plugin gives every Jellyfin user their own **`Suggested Movies`** and **`Suggested Shows`** views inside Jellyfin. Every suggestion resolves to a real library item, so detail pages and playback are stock Jellyfin.
* No symlink trees, no duplicate libraries, no per-user copies of your library.
* **Needs:** Vanguarr, Jellyfin, and the Vanguarr Jellyfin plugin. See [Quick Start: suggestions only](#-quick-start).

### 2. Press play even if you do not own it

* Vanguarr publishes its ranked picks as a **Stremio catalog addon** (`/stremio/manifest.json`). By default that is one blended household catalog; list profile names in `Stremio Catalog Profiles` to publish a catalog for each of those people.
* **AIOStreams** reads that catalog and finds streams for it from the sources you configure there. **Gelato**, a Jellyfin plugin, turns Stremio catalogs into on-demand Jellyfin libraries, so the title appears in Jellyfin as a playable item next to everything else.
* Vanguarr only supplies the catalog. **Needs:** Vanguarr, [AIOStreams](https://github.com/Viren070/AIOStreams), [Gelato](https://github.com/lostb1t/Gelato) in Jellyfin, and Jellyfin.
* The catalog refresh uses the Decision Engine shortlist and never creates Seer requests itself. Titles that are not out yet, titles without an IMDb id, and titles under `Stremio Catalog Minimum Score` (0 by default) are left out.

### 3. Heart it to keep it

* When someone hearts a title they are streaming on demand, Vanguarr can turn that heart into a **Seer request filed as that person**, so their own Seer quotas, approvals and request history apply.
* Per profile, `Heart to Seer` is **Off by default**. Set it to `First season` or `All seasons` (movies are requested in either mode). Turning it on takes the profile's current hearts as the baseline, so only hearts added afterwards count.
* A new heart waits **10 minutes** before it is filed; removing the heart in that window cancels it. Titles already in your library, already requested or already known to Seer are skipped, and each profile has a weekly limit (default 5).
* A profile can name the Seer user it acts as. Without one, the request goes as `Seer Request User ID` if you set that, otherwise as Seer's default requester. In other words, "as that person" means the Seer requester — Vanguarr does not set Radarr or Sonarr tags.
* **Needs:** Jellyfin (on-demand titles are Jellyfin items), Gelato for the streamed copies, and Jellyseerr, Overseerr, Seerr or another Seer-compatible service connected in `/settings`.

## 🧭 How It Fits Together

```mermaid
flowchart LR
    H["Watch history<br/>Jellyfin or Plex"] --> PA["Profile Architect<br/>one profile per person"]
    PA --> S["Suggested For You"]
    S --> P["Jellyfin plugin<br/>Suggested Movies / Suggested Shows"]
    PA --> C["Stremio catalog addon"]
    C --> AIO["AIOStreams"]
    AIO --> G["Gelato<br/>on-demand Jellyfin libraries"]
    G --> P
    P -->|heart on a streamed title| HE["Heart to Seer<br/>per profile, off by default"]
    HE --> SEER["Seer"]
    PA --> DE["Decision Engine"]
    DE --> SEER
    SEER --> STACK["Your Radarr / Sonarr stack"]
```

## 🧠 How It Decides

Vanguarr is **explainable by design**: code ranks first, and an LLM only gets a vote.

* **New scoring by default for new installs:** Vanguarr 1.0 starts new installs on the V-041 recipe (per-person suggestions ranked from the full viewing record; see the Configuration Reference for `SCORING_VERSION`). Existing installs keep the scoring they run today and can switch in Settings → Tuning.
* **Deterministic scoring in code** ranks every candidate from watch-history seeds, Seer recommendations and trending, with optional TMDb enrichment. A title is requested only when its final score clears `Request Threshold` (default `0.72`); everything below is logged as an ignored decision.
* **Optional LLM vote:** `AI Decision Weight` (0% = all code, 100% = all AI, default 25%) sets how much the final score leans on a model. Run a local model with Ollama or connect hosted providers; without a working LLM, Vanguarr still decides on code alone.
* **Guardrails:** `Global Exclusions` (default `No Horror,No Reality TV`) apply to every decision, and titles already in the library, already requested, already watched or already favourited for that person are skipped.
* **Profile Architect** builds each profile from personal playback first, then favourites, Seer recommendation neighbourhoods, similar local users, TMDb metadata and controlled LLM synthesis. Every profile has a health review, freshness warnings, a rebuild diff, editable guidance and hard blocks.
* **You can see the reasoning, not just the result:** every run, score, skip and outcome is in the War Room; **Decision Dry Run** previews candidates and score breakdowns before any request; the **Backtesting** page replays a profile built from the history before a cutoff date, using deterministic ranking only.

## 🤖 Automatic Requests

`Decision Engine` runs on a schedule and files Seer requests on its own for anything that clears the threshold.

* Default schedule: `Profile Architect` weekly, `Decision Engine` daily, `Library Sync` every 4 hours, Stremio catalogs daily, request-status sync hourly, and the heart poll every 5 minutes for profiles that have heart requests on. Set `Scheduler Enabled` off to run everything by hand from the dashboard instead.
* Outcomes feed back into ranking: an optional Seer webhook (`/api/webhooks/seer`) nudges refreshes, request-status sync brings in approvals, denials and availability, watched requests are inferred from watch history, and you can record manual outcomes on a profile.
* One Seer request can belong to more than one profile when several local users share a title, and each profile has a live-requests toggle.

## 📊 Dashboards

| Page | What it shows |
| --- | --- |
| `/` | Dashboard: connection health, manual triggers for Profile Architect, Decision Engine and Suggested For You, and profile cards |
| `/manifest` | Profile manifest editor: profile preview, guidance, feedback, Decision Dry Run, Heart to Seer panel |
| `/logs` | War Room: the full decision log — rebuilds, syncs, requests, skips, dry runs and request outcomes |
| `/backtesting` | Backtesting: replay a profile from the history before a cutoff date |
| `/settings` | Integrations, scheduling, tuning and LLM providers |
| `/healthz` | Health probe for containers |

## 🚀 Quick Start

You need Docker (or Python 3.10+ for local development). Vanguarr runs from one container on port `8000` and keeps its state in `/data`.

```bash
docker run -d --name vanguarr -p 8000:8000 -v ./data:/data ghcr.io/sparksbenjamin/vanguarr:latest
```

Building from a checkout, or running on OpenShift/OKD or Unraid? See the [deployment examples](#-deploy) below. Then open:

```text
http://localhost:8000
```

### Suggestions only

1. In `/settings`, connect **Jellyfin**: `Media Server Provider` = `jellyfin`, plus the Jellyfin base URL and an API key that belongs to a Jellyfin admin user.
2. Set a `Suggestions API Key` (any long random string). The plugin uses it to fetch per-user suggestions.
3. Install the Jellyfin plugin: in `Settings -> Integrations`, use **Install Jellyfin Vanguarr Plugin** — or add the plugin repository in Jellyfin yourself (see [Jellyfin Plugin Setup](docs/jellyfin-plugin.md)). Restart Jellyfin.
4. In Jellyfin under `Dashboard -> Plugins -> My Plugins -> Vanguarr`, set the Vanguarr base URL (reachable from Jellyfin) and the same `Suggestions API Key`.
5. Run **Library Sync Now** (`Settings -> Scheduling`) and then **Profile Architect** (dashboard or `/manifest`).
6. Sign in to Jellyfin as any user and open `Suggested Movies` and `Suggested Shows`.

What you need: Vanguarr, Jellyfin, and the plugin. Seer is optional for this path.

### With streaming and hearts

Start with **Suggestions only**, then add the streaming and request pieces. Joining the dots between Jellyfin and AIOStreams/Gelato is a short three-step list in the [Stremio / Gelato section](#-stremio--gelato-catalogs).

1. Install and configure [AIOStreams](https://github.com/Viren070/AIOStreams) with your sources, and add a custom addon with manifest URL `http://<vanguarr-host>:8000/stremio/manifest.json`.
2. Install [Gelato](https://github.com/lostb1t/Gelato) in Jellyfin and enable the Vanguarr catalog(s) as on-demand Jellyfin libraries.
3. Optional per-person catalogs: put profile names in `Stremio Catalog Profiles` (for example `Alex, Sam`). Leave it blank to publish only the household catalog.
4. Connect your Seer-compatible service in `/settings`: base URL and API key. Optionally set `Seer Request User ID` and a webhook token.
5. Open a profile on `/manifest`, set the `Heart to Seer` mode (still **Off** until you change it), an optional Seer user and a weekly limit, then heart a streamed title in Jellyfin. The poll files it after 10 minutes.

## 🎥 What Plex Users Get

Plex is a first-class media server for the profile side of Vanguarr: `Profile Architect` reads Plex watch history, `Decision Engine` files Seer requests from Plex profiles, and the dashboards, War Room, Decision Dry Run and Backtesting all work the same.

Two things are Jellyfin-only today:

* The `Suggested Movies` and `Suggested Shows` views come from the Jellyfin companion plugin.
* Heart to Seer recognises on-demand titles by Jellyfin's own item markers, and Gelato is a Jellyfin plugin, so steps 2 and 3 need Jellyfin.

## 🧩 Also In The Box

* **Profile review and guidance:** health review, freshness warnings, rebuild diff, editable guidance and operator notes, hard blocks.
* **Outcome learning:** Seer webhook sync, scheduled request-status sync, watched-from-history inference, manual outcome controls.
* **Shared request awareness:** several local users can be attached to the same Seer request, with per-profile request history.
* **War Room logging:** the full operational trail in `/logs`, searchable by user, title, reasoning, source or engine, with All / Requests / Suggestions views.
* **Backtesting:** replay a profile from the history before a cutoff date before you trust a tuning change (deterministic ranking only, no LLM calls).

## 🍿 Jellyfin Plugin

The companion plugin is what puts suggestions directly inside Jellyfin.

* **Per user:** every signed-in Jellyfin user gets their own `Suggested Movies` and `Suggested Shows` views.
* **Native:** suggestions resolve to real library items; detail pages and playback stay Jellyfin's own.
* **Built for your Jellyfin version:** one plugin source, shipped as a build for Jellyfin 10.11 and a build for Jellyfin 12.3.
* **No hacks:** no duplicate libraries, no symlink trees, no per-user library clones.

👉 [Plugin Overview](jellyfin-plugin/README.md)
👉 [Plugin Setup Guide](docs/jellyfin-plugin.md)

## 🧊 Stremio / Gelato Catalogs

Vanguarr publishes its ranked picks as a Stremio catalog addon, so watch-history driven recommendations can be browsed and streamed without a Seer request. Gelato turns Stremio catalogs (via AIOStreams) into on-demand Jellyfin libraries; Vanguarr does not stream anything itself.

* **Household catalog (on by default):** a blended top-picks catalog across every profile (`vanguarr-all-movies`, `vanguarr-all-shows`).
* **Per-person catalogs (opt-in):** list profile names in `Stremio Catalog Profiles` (for example `Alex, Sam`) to also publish `vanguarr-<profile>-movies` and `vanguarr-<profile>-shows`. With the setting blank, only the household catalog is published.
* **Add profiles deliberately:** every published catalog becomes a Gelato catalog entry, and disabled Gelato entries can still claim items.
* **IMDb-keyed metas:** titles are resolved to IMDb ids (candidate external ids first, then TMDb `external_ids` when TMDb credentials are configured, then the Seer detail endpoints) because Gelato keys items on IMDb ids.
* **No requests created:** the refresh uses the Decision Engine shortlist but never creates Seer requests, so it is safe to run with live requests enabled.
* **What gets dropped:** titles that are not out yet, titles without an IMDb id, and titles below `Stremio Catalog Minimum Score` (0 by default, so nothing is dropped on score unless you raise it).

### Wiring it into Jellyfin

1. In AIOStreams, add a custom addon whose manifest URL is `http://<vanguarr-host>:8000/stremio/manifest.json`.
2. Let AIOStreams pick up the `Vanguarr: …` catalogs.
3. In Gelato, enable the Vanguarr catalog(s) you want as Jellyfin libraries.

### Endpoints

* `GET /stremio/manifest.json` — Stremio addon manifest with the catalog list.
* `GET /stremio/catalog/{type}/{catalogId}.json` — catalog metas (`type` is `movie` or `series`).
* `GET /stremio/catalog/{type}/{catalogId}/skip=N.json` — same catalog with an offset.
* `GET /api/stremio/catalogs` — catalog definitions currently advertised (debugging).
* `POST /api/stremio/refresh` — rebuild the catalog snapshots (optional `username` form field).

Snapshots rebuild on `Stremio Catalog Refresh Schedule` (default `30 5 * * *`) and can be triggered manually with `POST /api/stremio/refresh`.

## 📚 Documentation

Use this page for the pitch. The technical detail lives in the docs:

* [Jellyfin Plugin Setup](docs/jellyfin-plugin.md)
* [Jellyfin Plugin Overview](jellyfin-plugin/README.md)
* [Configuration Reference](docs/configuration.md) — every runtime setting, schedules, deployment notes
* [How Vanguarr Works](docs/how-it-works.md) — architecture, data flow and the profile model
* [Release Notes](CHANGELOG.md) — [what is new in 1.0.0](docs/release-notes-1.0.0.md), or browse [releases](https://github.com/sparksbenjamin/Vanguarr/releases/latest)

<details>
<summary><strong>Where did all the settings go?</strong></summary>

Every runtime setting, its default and what it controls now lives in the [Configuration Reference](docs/configuration.md), along with the per-profile `Heart to Seer` fields and the Stremio catalog settings.

The short version:

* **Runtime settings** are managed from `/settings` (stored in the database, editable live).
* **Bootstrap-only settings** (`DATABASE_URL`, `DATA_DIR`, `PROFILES_DIR`, `LOGS_DIR`, `LOG_FILE`, `APP_HOST`, `APP_PORT`) are best set through the environment, `.env`, or deployment manifests before startup.

</details>

## 🔌 Deploy

Pick the path that matches how you run the rest of your stack:

* `Docker Compose` is the fastest default for most self-hosted setups.
* `OKD` is the right fit if you already run your apps on OpenShift or Kubernetes.
* `Unraid` is the easiest path if your media stack already lives in Unraid and you want persistent appdata storage.

<details>
<summary><strong>Docker Compose Example</strong></summary>

```yaml
services:
  vanguarr:
    image: ghcr.io/sparksbenjamin/vanguarr:latest
    container_name: vanguarr
    restart: unless-stopped
    ports:
      - "8000:8000"
    volumes:
      - ./data:/data
```

Then open `http://localhost:8000` and finish the integrations in `/settings`.

</details>

<details>
<summary><strong>Manual Repo Deployment</strong></summary>

```bash
docker compose up -d --build
```

If you want to seed first-boot values from environment variables, copy [`.env.example`](.env.example) to `.env` before you start the stack. Otherwise, Vanguarr boots on its built-in defaults and you can finish setup from the UI.

</details>

<details>
<summary><strong>OKD Example</strong></summary>

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: vanguarr-data
spec:
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: 5Gi
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: vanguarr
spec:
  replicas: 1
  selector:
    matchLabels:
      app: vanguarr
  template:
    metadata:
      labels:
        app: vanguarr
    spec:
      containers:
        - name: vanguarr
          image: ghcr.io/sparksbenjamin/vanguarr:latest
          imagePullPolicy: Always
          ports:
            - name: http
              containerPort: 8000
              protocol: TCP
          readinessProbe:
            httpGet:
              path: /healthz
              port: http
            initialDelaySeconds: 10
            periodSeconds: 10
          livenessProbe:
            httpGet:
              path: /healthz
              port: http
            initialDelaySeconds: 30
            periodSeconds: 20
          volumeMounts:
            - name: data
              mountPath: /data
      volumes:
        - name: data
          persistentVolumeClaim:
            claimName: vanguarr-data
---
apiVersion: v1
kind: Service
metadata:
  name: vanguarr
spec:
  selector:
    app: vanguarr
  ports:
    - name: http
      port: 8000
      targetPort: http
      protocol: TCP
---
apiVersion: route.openshift.io/v1
kind: Route
metadata:
  name: vanguarr
spec:
  to:
    kind: Service
    name: vanguarr
  port:
    targetPort: http
```

Once the route is live, open Vanguarr and configure your integrations from `/settings`. If your cluster terminates TLS at the Route layer, you can add a `tls` block here without changing the app container.

</details>

<details>
<summary><strong>Unraid Example</strong></summary>

```yaml
services:
  vanguarr:
    image: ghcr.io/sparksbenjamin/vanguarr:latest
    container_name: vanguarr
    restart: unless-stopped
    network_mode: bridge
    ports:
      - "8000:8000"
    extra_hosts:
      - "host.docker.internal:host-gateway"
    volumes:
      - /mnt/user/appdata/vanguarr:/data
```

If Ollama is running on the Unraid host, you can still use `host.docker.internal` later from the Vanguarr settings UI.

</details>

<details>
<summary><strong>Running locally or developing on the repo</strong></summary>

```bash
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

On Windows PowerShell:

```powershell
.venv\Scripts\Activate.ps1
```

Run tests with:

```bash
python -m pytest
```

</details>

## License

This project is licensed under the GNU GPL v3. See [LICENSE](LICENSE).
