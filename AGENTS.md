# MoviePilot-Plugins (v3) Development Guide

## Scope & Architecture Principles
- Collection of MoviePilot v3 plugins (`SmartDiscover`, `AnnualReport`, `MatureTagGuard`, etc.) under `plugins.v3/<pkg>/`, registered in `package.v3.json`.
- Keep every plugin generic, standalone, and media-server-extensible: never hardcode private server IPs, household user names, or secret tokens; keep optional integrations (e.g. Douban) disabled-safe.
- Respect host boundaries: torrent selection and seeder/quality filtering belong to MoviePilot's own filter rule groups—plugins should subscribe via host capabilities rather than duplicating torrent selection logic.

## Host Capability Reuse & Network Hygiene
- **Media Server**: Discover servers via `MediaServerHelper().get_services()`; normalize schemeless `host`, strip trailing `/emby`, and set `requests.Session().trust_env = False` so container proxy env vars never hijack LAN requests. Treat `"all"` in `sync_libraries` as unrestricted.
- **Downloaders & Sites**: Reuse `DownloaderHelper().get_services()` and `SiteOper().list_order_by_pri()`—never collect downloader credentials or ask users to hand-type site names/rule DSLs when host registries can populate dynamic `VSelect` pickers. For Transmission, `Transmission.get_torrents()` omits `secondsSeeding`/`files` (and `Torrent.seconds_seeding` raises `KeyError`), so call `inst.trc.get_torrents(arguments=[...])` directly on the host RPC client and catch `(AttributeError, KeyError)`.
- **External Requests**: For outbound calls (TMDB, Douban, etc.), reuse a shared session configured with `settings.PROXY`.
- **Host LLM**: Call `LLMHelper.get_llm(streaming=False, thinking_level="auto")` on `main_loop_registry.current` via `asyncio.run_coroutine_threadsafe` (never pass `thinking_level="off"` or omit it—`None` resolves to `"off"` which injects `reasoning_effort="none"` and fails with HTTP `400` on LiteLLM/reasoning models); never hardcode `temperature`; pass `SystemMessage`/`HumanMessage`; always `await LLMHelper.close_llm(llm)`. For per-plugin model/thinking overrides, dynamically discover host provider models into a `VCombobox` (with positive/negative TTL cache, short timeout, and host-settings fallback), default `thinking_level` to `"auto"`, and include effective `(model, thinking_level)` in report/profile cache fingerprints so model switches invalidate stale caches. For multi-stage reasoning (e.g. `AnnualReport`), widen timeouts, compact tool outputs, lower wave concurrency, and short-circuit follow-up LLM calls in the same run on failure.
- **Storage & Eviction Safety (`SeedEvictor`)**: Never assume one downloader only writes to `monitor_path`'s disk—enforce fail-closed volume scoping (`st_dev` + normalized path prefix + TOCTOU pre-delete re-check), detect local external hardlinks (`st_nlink > 1` with internal link dedup, small sidecar tolerance, no symlink following), and report task nominal size, estimated reclaimable space, and measured free-space delta separately. In detail-page `get_page()`, always probe live `shutil.disk_usage(monitor_path)` when locally readable and recompute threshold/alert status so async downloader deletions do not leave stale warning snapshots on screen.
- **Metadata & Chains**: `self.chain.tmdb_info(tmdbid, MediaType.MOVIE)` already includes `credits`; `TmdbChain().person_credits()` is cast-only (filter `order > 8` cameos and `Self/Himself/Herself`); verify LLM-proposed titles with `MediaChain().recognize_by_meta(...)` (`±1` year check); rewrite TMDB image URLs with `settings.TMDB_IMAGE_DOMAIN`.
- **Notifications & Cron**: Pass `timezone=settings.TZ` to `CronTrigger`; for private/direct delivery (e.g. Telegram `private_delivery`), always pass the explicit notification channel instance `source` alongside the target user ID.
- **MoviePilot v3 Events, Subscription Mutation & Dual-Mode Wash Compatibility (`LibraryGuard`)**:
  - `ChainEventType.ResourceSubmit` exists in MP v3.3+ (`context`, `file_list`, `user_specified`, `cancel`, `source`, `reason`) but not v3.1.7–v3.2.x—register dynamically via `getattr(ChainEventType, "ResourceSubmit", None)`.
  - In `ChainEventType.ResourceSelection`, read `data.updated_contexts` when `data.updated` is True (preserve upstream plugin filters) and gate auto-subscription filtering on `origin.startswith("Subscribe")`; in `EventType.TransferFailed`, read failure reasons from `transferinfo.message` first.
  - Use `SubscriptionActor` from `app.application.subscription.mutation` with `SubscribeChain().sync_subscription_mutation_scope()` for transactional CAS subscription updates (`GET /api/v1/plugin/<Name>` returns a 3-key envelope—unwrap `data` before `PUT`).
  - Distinguish pure full-season/non-TV wash (`best_version=True` and (`best_version_full=True` or explicit non-TV `type` like `电影`/`音乐`)) from TV episode-level wash (`best_version=True, best_version_full=False`): chase-stage guards must remain active for episode-wash TV subscriptions, and missing-episode checks must combine `note` + `episode_priority` capped by `min(lack_episode, progress_missing)` (and `0` when `lack_episode == 0`) to avoid false positives.
  - For variety self-learning and `加更/Plus` handling: group contrastive evidence by unique torrent unit (never self-contrast `torrent_title` against its own `inner_files`), strip leading PT site region/category brackets (`[大陆][美剧][国产]`) before the show title, and defer posterior `加更/Plus` decisions to runtime `ResourceSubmit` against live TMDB `Season 0` (30-min cache) rather than locking `加更` into `Subscribe.exclude` at S01 creation.
  - **Overwrite Lookup & Read-Only Full-Pack Quality Floor (`LibraryGuard v2.6.4–v2.6.6`)**:
    - In `TransferOverwriteCheck`, resolve equivalent storage aliases (`storage-<id>` ↔ `u115` strictly bound to the same instance, never cross-matching distinct instances) and walk back past shadowed failed (`status=False`) overwrite rows to find the newest `status=True` baseline.
    - Never mutate `Subscribe.current_priority` from a guard plugin (avoids write conflicts with `SubscribeAssistantEnhanced`); enforce full-season wash downgrade protection read-only in `ResourceSelection` + `ResourceSubmit` using `min(episode_priority)` strictly for single-season full packs (skipping single/partial episodes, `S00`, multi-season packs, and `user_specified` manual downloads).
  - **`DownloadAdded` Contract & Effect Regex Safety (`SubscribeQualityLock v3.1.0`)**:
    - `DownloadAdded.source` carries `Subscribe|{"id": <sub_id>, ...}` on subscription downloads—use the exact `sub_id` first (and parse multi-season ranges like `S01-S02` on fallback; never omit `season` and mis-lock all seasons).
    - `MetaInfo` truncates `Dolby.Vision` to `resource_effect="Dolby"` and `\bHDR\b` misses `HDRVivid`; always inspect both `resource_effect` and `torrent_title` with non-alphanumeric boundaries (`(?<![A-Za-z0-9])...(?![A-Za-z0-9])`) for `DV`/`DOVI`/`HDR`/`HDRVivid`/`HDR10+` (avoiding `Ludovic`/`HDR100`/`HDRip`/`Dolby Atmos`), default to HDR-family locking (never narrowing to DV-only by default), and respect both manual clears and loosenings.

## FastAPI Endpoints, Security & Emby 4.8–4.11 Gotchas
- **PageRender.vue POST Payloads, Strict 3-Key Envelope & Auth**:
  - FastAPI routes invoked by Vuetify `PageRender.vue` POST buttons send JSON bodies—declare body parameters with `Body(default=None)` instead of query-only params.
  - **Strict 3-Key JSON Envelope**: MoviePilot v3's frontend axios `"data"` interceptor strictly validates every JSON response from `PageRender.vue` buttons: top-level keys MUST be **exact 3 keys** `{"success": bool, "message": str, "data": Any}` (`Object.keys(t).length === 3`, `typeof t.success === "boolean"`, `typeof t.message === "string"`, `"data" in t`). Missing `"data"`, adding extra top-level keys, passing `None` as `"message"`, or returning legacy `{"code": 0, "msg": "..."}` triggers `错误：服务器返回了无效响应` and suppresses page auto-refresh! Put all extra payload fields inside `"data"`.
  - Protect state-mutating/admin endpoints with `super_user` admin auth dependencies, and use `plugin_id = self.__class__.__name__` for clone safety.
  - **Web UI Bearer JWT Auth (`allow_anonymous: True`)**: Any `get_api()` route invoked by `PageRender.vue` buttons that enforces its own `Depends(_require_admin_api_access)` (`super_user=True`, accepting both Bearer JWT and `X-API-KEY`) MUST set `"allow_anonymous": True` in the route dict; omitting it causes MoviePilot v3 to append `verify_apikey` and reject Web UI clicks with HTTP `401`.
- **Emby REST Gotchas**:
  - Always use `Filters=IsPlayed`, `Filters=IsFavorite`, `Filters=IsResumable` (never bare `IsResumable=true`).
  - Request `Fields=...,UserData,UserDataLastPlayedDate,UserDataPlayCount` so `LastPlayedDate`/`PlayCount` are not omitted/zeroed; roll up `Episode` `PlaybackPositionTicks` via `SeriesId`.
  - Support both Emby 4.8 and 4.9/4.10/4.11+ `ActivityLog` formats when distinguishing real playback from manual watched marks.
  - When writing tags (`/Tags/Add`, `/Tags/Delete`, or item update), lock **only** `LockedFields=["Tags"]` with `LockData=False`; treat `404` on delete as already removed; add delayed read-back verification + retry to guard against concurrent metadata writers (e.g. `MediaInfoKeeper`), and guard manual whitelist/ledger updates against TOCTOU races.
- **Douban & Analytics Rules**:
  - Preserve both `status=mark` (wishlist) and `collect` (watched) as dual sources—never overwrite watched history with wishlist data.
  - Treat Douban ratings as personal/small-group ratings; never apply public TMDB vote-count gates to them.
  - Exclude `best_version` wash/upgrade subscriptions from new-title conversion metrics.

## Vuetify UI, Copy & Ledger Safety
- Follow `maoyanrank` detail-page layout: top 4 `VCard variant="tonal"` stat tiles, no nested outer `VCard` wrappers, monochrome `rounded="lg"` action buttons aligned right on the first section header, `VAlert` only for `warning`/`error`, visual components preferred over walls of text, and flatten any LLM dict/list fact items into clean Chinese strings before rendering.
- **Vuetify Theme Colors Only**: MoviePilot v3's frontend CSS only bundles Vuetify semantic theme colors (`primary`, `secondary`, `success`, `info`, `warning`, `error`)—Material palette names like `teal`, `deep-orange`, `indigo`, `amber`, `blue-grey`, or `green` silently fall back to neutral grey on `VCard`/`VBtn`/`VChip`. Always use semantic theme colors.
- Keep copy in concise everyday Chinese without emojis, developer/systems/algorithm jargon (e.g. 水位/熔断/文件组/可回收池/权重指数/预演/台账), or e-commerce/BI buzzwords.
- Clear/reset UI buttons may only clear transient preview caches, never persistent subscription history, audit ledgers, or daily quota counters.

## Verification Before Pushing
1. Run syntax checks and unit tests (including FastAPI `TestClient` tests for button/admin routes):
   ```bash
   python3 -m py_compile plugins.v3/<pkg>/*.py && pytest -v tests/test_<pkg>.py
   ```
2. Bump both `plugin_version` and `package.v3.json` in lockstep when releasing.
