from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from apscheduler.triggers.cron import CronTrigger
from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


BASE_DIR = Path(__file__).resolve().parents[2]
DATA_DIR = BASE_DIR / "data"
DEFAULT_PROFILES_DIR = DATA_DIR / "profiles"
DEFAULT_LOGS_DIR = DATA_DIR / "logs"
DEFAULT_LOG_FILE = DEFAULT_LOGS_DIR / "vanguarr.log"
PRODUCTION_SCORING_VERSIONS = ("baseline", "v040_movies_part3", "v041_recipe")
SCORING_VERSION_OPTIONS = (
    ("baseline", "Baseline (current production scoring)"),
    ("v040_movies_part3", "V-040 part 3 for movies, current scoring for shows"),
    ("v041_recipe", "V-041 RECIPE (movies and shows apart, equal-weight signals)"),
)


@dataclass(frozen=True, slots=True)
class SettingFieldDefinition:
    key: str
    label: str
    group: str
    description: str
    input_type: str = "text"
    placeholder: str = ""
    choices: tuple[tuple[str, str], ...] = ()
    min_value: str = ""
    max_value: str = ""
    step: str = "any"
    range_left_label: str = ""
    range_right_label: str = ""
    range_value_suffix: str = ""
    range_complement_suffix: str = ""
    range_show_complement: bool = False


class LLMProviderSettings(BaseModel):
    id: int | None = None
    name: str = "Provider"
    provider: str = "ollama"
    model: str = ""
    priority: int = 1
    enabled: bool = True
    api_base: str | None = None
    api_key: str | None = None
    timeout_seconds: int | None = None
    max_output_tokens: int | None = None
    use_for_decision: bool = True
    use_for_profile_enrichment: bool = True

    @field_validator("name", "provider", "model", mode="before")
    @classmethod
    def strip_required_strings(cls, value: object) -> object:
        if value is None:
            return value
        return str(value).strip()

    @field_validator("api_base", "api_key", mode="before")
    @classmethod
    def blank_optional_strings_to_none(cls, value: object) -> object:
        if value in ("", None):
            return None
        return str(value).strip()

    @field_validator("timeout_seconds", "max_output_tokens", mode="before")
    @classmethod
    def blank_timeout_to_none(cls, value: object) -> object:
        if value in ("", None):
            return None
        if isinstance(value, str):
            value = value.strip()
            if not value:
                return None
        try:
            numeric = int(value)
        except (TypeError, ValueError):
            return value
        return numeric if numeric > 0 else None

    @field_validator("priority", mode="before")
    @classmethod
    def default_priority(cls, value: object) -> object:
        if value in ("", None):
            return 1
        return value


class Settings(BaseSettings):
    app_name: str = "Vanguarr"
    app_env: str = "development"
    app_host: str = "0.0.0.0"
    app_port: int = 8000
    timezone: str = Field(default="America/New_York", alias="TZ")

    data_dir: Path = DATA_DIR
    database_url: str = f"sqlite:///{(DATA_DIR / 'vanguarr.db').as_posix()}"
    profiles_dir: Path = DEFAULT_PROFILES_DIR
    logs_dir: Path = DEFAULT_LOGS_DIR
    log_file: Path = DEFAULT_LOG_FILE
    log_level: str = "INFO"
    global_exclusions: str = "No Horror,No Reality TV"
    scoring_version: str = "baseline"
    seasonal_damping_enabled: bool = True
    request_threshold: float = 0.72
    decision_ai_weight_percent: int = 25
    scheduler_enabled: bool = True
    profile_cron: str = "0 3 * * 0"
    decision_cron: str = "0 4 * * *"
    library_sync_enabled: bool = True
    library_sync_cron: str = "0 */4 * * *"
    request_status_sync_enabled: bool = True
    request_status_sync_cron: str = "15 * * * *"
    heart_request_poll_cron: str = "*/5 * * * *"
    health_cache_seconds: int = 30
    profile_history_limit: int = 40
    profile_use_full_history: bool = True
    profile_history_half_life_days: int = 90
    profile_recent_signal_weight_percent: int = 75
    profile_architect_max_output_tokens: int = 384
    profile_architect_top_titles_limit: int = 8
    profile_architect_recent_momentum_limit: int = 5
    profile_llm_enrichment_enabled: bool = True
    profile_llm_enrichment_max_output_tokens: int = 120
    candidate_limit: int = 160
    genre_candidate_limit: int = 30
    trending_candidate_limit: int = 100
    decision_shortlist_limit: int = 15
    recommendation_seed_limit: int = 6
    tmdb_seed_enrichment_limit: int = 6
    tmdb_candidate_enrichment_limit: int = 30
    decision_page_size: int = 100
    suggestions_enabled: bool = True
    suggestions_limit: int = 20
    suggestion_ai_threshold: float = 0.58
    suggestion_ai_candidate_limit: int = 24
    suggestion_recent_cooldown_days: int = 14
    suggestion_repeat_watch_cutoff: int = 3
    stremio_catalog_enabled: bool = True
    stremio_catalog_household_enabled: bool = True
    stremio_catalog_profiles: str = ""
    stremio_catalog_limit: int = 40
    stremio_catalog_min_score: float = 0.0
    stremio_catalog_cron: str = "30 5 * * *"
    viewing_record_enabled: bool = True
    viewing_record_cron: str = "*/5 * * * *"
    viewing_record_retention_days: int = 730
    library_facts_enabled: bool = True
    library_facts_cron: str = "45 2 * * *"
    list_reasons_enabled: bool = False
    v041_list_refresh_cron: str = "0 6 * * *"

    media_server_provider: str = "jellyfin"
    on_demand_libraries: str = ""
    jellyfin_base_url: str | None = None
    jellyfin_api_key: str | None = None
    plex_base_url: str | None = None
    plex_api_token: str | None = None
    plex_client_identifier: str = "vanguarr"
    seer_base_url: str | None = None
    seer_api_key: str | None = None
    seer_request_user_id: int | None = None
    seer_webhook_token: str | None = None
    suggestions_api_key: str | None = None
    tmdb_base_url: str = "https://api.themoviedb.org/3"
    tmdb_api_read_access_token: str | None = None
    tmdb_api_key: str | None = None
    tmdb_language: str = "en-US"
    tmdb_watch_region: str = "US"

    llm_provider: str = "ollama"
    llm_model: str = "ollama/llama3.1:8b"
    llm_temperature: float = 0.2
    llm_max_output_tokens: int | None = None
    llm_timeout_seconds: int | None = None
    ollama_api_base: str = "http://ollama:11434"
    openai_api_key: str | None = None
    openai_api_base: str | None = None
    anthropic_api_key: str | None = None
    anthropic_api_base: str | None = None
    llm_providers: tuple[LLMProviderSettings, ...] = ()

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    @field_validator("seer_request_user_id", mode="before")
    @classmethod
    def blank_int_to_none(cls, value: object) -> object:
        if value in ("", None):
            return None
        return value

    @field_validator("llm_timeout_seconds", mode="before")
    @classmethod
    def blank_timeout_to_none(cls, value: object) -> object:
        if value in ("", None):
            return None
        return value

    @field_validator("decision_ai_weight_percent", mode="before")
    @classmethod
    def validate_decision_ai_weight_percent(cls, value: object) -> object:
        if value in ("", None):
            return 25
        numeric = int(value)
        if not 0 <= numeric <= 100:
            raise ValueError("AI decision weight must be between 0 and 100.")
        return numeric

    @field_validator("scoring_version", mode="before")
    @classmethod
    def validate_scoring_version(cls, value: object) -> object:
        cleaned = str(value or "baseline").strip().lower()
        if not cleaned:
            return "baseline"
        if cleaned not in PRODUCTION_SCORING_VERSIONS:
            choices = ", ".join(PRODUCTION_SCORING_VERSIONS)
            raise ValueError(f"Scoring version must be one of: {choices}.")
        return cleaned

    @field_validator("profile_recent_signal_weight_percent", mode="before")
    @classmethod
    def validate_profile_recent_signal_weight_percent(cls, value: object) -> object:
        if value in ("", None):
            return 75
        numeric = int(value)
        if not 0 <= numeric <= 200:
            raise ValueError("Recent momentum weight must be between 0 and 200.")
        return numeric

    @field_validator("profile_history_half_life_days", mode="before")
    @classmethod
    def validate_profile_history_half_life_days(cls, value: object) -> object:
        if value in ("", None):
            return 90
        numeric = int(value)
        if not 1 <= numeric <= 3650:
            raise ValueError("History half-life must be between 1 and 3650 days.")
        return numeric

    @field_validator("suggestion_ai_threshold", mode="before")
    @classmethod
    def validate_suggestion_ai_threshold(cls, value: object) -> object:
        if value in ("", None):
            return 0.58
        numeric = float(value)
        if not 0 <= numeric <= 1:
            raise ValueError("Suggestion AI threshold must be between 0 and 1.")
        return round(numeric, 3)

    @field_validator("suggestion_ai_candidate_limit", "suggestion_recent_cooldown_days", mode="before")
    @classmethod
    def validate_non_negative_tuning_ints(cls, value: object) -> object:
        if value in ("", None):
            return value
        numeric = int(value)
        if numeric < 0:
            raise ValueError("Suggestion tuning values must be zero or greater.")
        return numeric

    @field_validator("suggestion_repeat_watch_cutoff", mode="before")
    @classmethod
    def validate_repeat_watch_cutoff(cls, value: object) -> object:
        if value in ("", None):
            return 3
        numeric = int(value)
        if numeric < 1:
            raise ValueError("Suggestion repeat watch cutoff must be at least 1.")
        return numeric

    @field_validator("stremio_catalog_limit", mode="before")
    @classmethod
    def validate_stremio_catalog_limit(cls, value: object) -> object:
        if value in ("", None):
            return 40
        numeric = int(value)
        if numeric < 1:
            raise ValueError("Stremio catalog limit must be at least 1.")
        return numeric

    @field_validator("stremio_catalog_min_score", mode="before")
    @classmethod
    def validate_stremio_catalog_min_score(cls, value: object) -> object:
        if value in ("", None):
            return 0.0
        numeric = float(value)
        if not 0 <= numeric <= 1:
            raise ValueError("Stremio catalog minimum score must be between 0 and 1.")
        return round(numeric, 3)

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, value: str) -> str:
        ZoneInfo(value)
        return value

    @field_validator("media_server_provider", mode="before")
    @classmethod
    def validate_media_server_provider(cls, value: object) -> str:
        provider = str(value or "jellyfin").strip().lower()
        valid = {option for option, _label in MEDIA_SERVER_PROVIDER_OPTIONS}
        if provider not in valid:
            raise ValueError(f"Media server provider must be one of: {', '.join(sorted(valid))}.")
        return provider

    @field_validator("profile_cron", "decision_cron", "library_sync_cron", "request_status_sync_cron", "stremio_catalog_cron", "heart_request_poll_cron", "viewing_record_cron", "library_facts_cron", "v041_list_refresh_cron")
    @classmethod
    def validate_cron_expression(cls, value: str) -> str:
        CronTrigger.from_crontab(value)
        return value

    @field_validator("viewing_record_retention_days")
    @classmethod
    def validate_viewing_record_retention_days(cls, value: object) -> int:
        try:
            days = int(value)
        except (TypeError, ValueError):
            return 730
        if days <= 0:
            return 0
        return max(30, days)

    @field_validator(
        "jellyfin_base_url",
        "jellyfin_api_key",
        "plex_base_url",
        "plex_api_token",
        "seer_base_url",
        "seer_api_key",
        "seer_webhook_token",
        "suggestions_api_key",
        "tmdb_api_read_access_token",
        "tmdb_api_key",
        "openai_api_key",
        "openai_api_base",
        "anthropic_api_key",
        "anthropic_api_base",
        mode="before",
    )
    @classmethod
    def blank_string_to_none(cls, value: object) -> object:
        if value in ("", None):
            return None
        return value

    @property
    def normalized_media_server_provider(self) -> str:
        provider = str(self.media_server_provider or "jellyfin").strip().lower()
        valid = {option for option, _label in MEDIA_SERVER_PROVIDER_OPTIONS}
        if provider in valid:
            return provider
        return "jellyfin"

    @property
    def media_server_label(self) -> str:
        labels = dict(MEDIA_SERVER_PROVIDER_OPTIONS)
        return labels.get(self.normalized_media_server_provider, "Jellyfin")

    @property
    def effective_llm_timeout_seconds(self) -> int:
        primary_provider = self.primary_llm_provider
        if primary_provider is not None:
            return self.resolve_llm_timeout(primary_provider.provider, primary_provider.timeout_seconds)
        return self.resolve_llm_timeout(self.llm_provider, self.llm_timeout_seconds)

    @property
    def active_llm_providers(self) -> tuple[LLMProviderSettings, ...]:
        return self.providers_for_use()

    @property
    def decision_llm_providers(self) -> tuple[LLMProviderSettings, ...]:
        return self.providers_for_use("decision")

    @property
    def profile_enrichment_llm_providers(self) -> tuple[LLMProviderSettings, ...]:
        return self.providers_for_use("profile_enrichment")

    @property
    def primary_llm_provider(self) -> LLMProviderSettings | None:
        providers = self.active_llm_providers
        if not providers:
            return None
        return providers[0]

    @property
    def llm_provider_label(self) -> str:
        primary = self.primary_llm_provider
        if primary is None:
            return "disabled"
        if len(self.active_llm_providers) == 1:
            return primary.provider
        return f"{primary.provider} +{len(self.active_llm_providers) - 1}"

    @property
    def legacy_llm_provider(self) -> LLMProviderSettings | None:
        model = str(self.llm_model or "").strip()
        provider = str(self.llm_provider or "").strip().lower()
        if not provider or not model:
            return None

        api_base: str | None = None
        api_key: str | None = None
        if provider == "ollama":
            api_base = self.ollama_api_base
        elif provider == "openai":
            api_base = self.openai_api_base
            api_key = self.openai_api_key
        elif provider == "anthropic":
            api_base = self.anthropic_api_base
            api_key = self.anthropic_api_key

        return LLMProviderSettings(
            name=f"Legacy {provider.title()}",
            provider=provider,
            model=model,
            priority=1,
            enabled=True,
            api_base=api_base,
            api_key=api_key,
            timeout_seconds=self.llm_timeout_seconds,
            max_output_tokens=self.llm_max_output_tokens,
            use_for_decision=True,
            use_for_profile_enrichment=True,
        )

    def providers_for_use(self, use_case: str | None = None) -> tuple[LLMProviderSettings, ...]:
        configured = tuple(
            sorted(
                (
                    provider
                    for provider in self.llm_providers
                    if provider.enabled and self._provider_supports_use_case(provider, use_case)
                ),
                key=lambda provider: (provider.priority, provider.id or 0, provider.name.lower()),
            )
        )
        if configured:
            return configured
        if self.llm_providers:
            return ()

        legacy = self.legacy_llm_provider
        if legacy is not None and legacy.model:
            return (legacy,)
        return ()

    @staticmethod
    def _provider_supports_use_case(provider: LLMProviderSettings, use_case: str | None) -> bool:
        if use_case == "decision":
            return provider.use_for_decision
        if use_case == "profile_enrichment":
            return provider.use_for_profile_enrichment
        return provider.use_for_decision or provider.use_for_profile_enrichment

    def resolve_llm_timeout(self, provider: str, provider_timeout: int | None = None) -> int:
        if provider_timeout is not None:
            return provider_timeout
        if self.llm_timeout_seconds is not None:
            return self.llm_timeout_seconds
        if provider.lower() == "ollama":
            return 180
        return 45

    def ensure_runtime_dirs(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.profiles_dir.mkdir(parents=True, exist_ok=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        if self.database_url.startswith("sqlite:///") and ":memory:" not in self.database_url:
            db_path = Path(self.database_url.replace("sqlite:///", "", 1))
            db_path.parent.mkdir(parents=True, exist_ok=True)
        self.log_file.parent.mkdir(parents=True, exist_ok=True)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    settings = Settings()
    settings.ensure_runtime_dirs()
    return settings


LLM_PROVIDER_OPTIONS: tuple[tuple[str, str], ...] = (
    ("ollama", "Ollama"),
    ("openai", "OpenAI"),
    ("anthropic", "Anthropic"),
)

MEDIA_SERVER_PROVIDER_OPTIONS: tuple[tuple[str, str], ...] = (
    ("jellyfin", "Jellyfin"),
    ("plex", "Plex"),
)


DB_MANAGED_SETTING_FIELDS: tuple[SettingFieldDefinition, ...] = (
    SettingFieldDefinition(
        key="app_name",
        label="App Name",
        group="General",
        description="Display name shown throughout the UI.",
    ),
    SettingFieldDefinition(
        key="timezone",
        label="Timezone",
        group="General",
        description="Used for the scheduler and time-based displays.",
        placeholder="America/New_York",
    ),
    SettingFieldDefinition(
        key="log_level",
        label="Log Level",
        group="General",
        description="Application logging threshold.",
        input_type="select",
        choices=(("DEBUG", "DEBUG"), ("INFO", "INFO"), ("WARNING", "WARNING"), ("ERROR", "ERROR")),
    ),
    SettingFieldDefinition(
        key="health_cache_seconds",
        label="Health Cache Seconds",
        group="General",
        description="How long health checks are cached before refreshing.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="media_server_provider",
        label="Media Server Provider",
        group="Integrations",
        description="Choose which media server Vanguarr reads watch history from.",
        input_type="select",
        choices=MEDIA_SERVER_PROVIDER_OPTIONS,
    ),
    SettingFieldDefinition(
        key="on_demand_libraries",
        label="On-Demand Libraries",
        group="Integrations",
        description=(
            "Optional. Comma-separated Jellyfin library names whose items are on-demand (Gelato) copies stored "
            "as ordinary files, for example 'Gelato On Demand'. Jellyfin items with LocationType Remote (Gelato "
            "stubs) count as on demand automatically and need no entry here. Leave blank when every on-demand "
            "title is Remote."
        ),
        placeholder="Gelato On Demand",
    ),
    SettingFieldDefinition(
        key="jellyfin_base_url",
        label="Jellyfin Base URL",
        group="Integrations",
        description="Base Jellyfin URL when Jellyfin is the active media server.",
        placeholder="http://jellyfin:8096",
    ),
    SettingFieldDefinition(
        key="jellyfin_api_key",
        label="Jellyfin API Key",
        group="Integrations",
        description="API key used for Jellyfin access.",
        input_type="password",
    ),
    SettingFieldDefinition(
        key="plex_base_url",
        label="Plex Base URL",
        group="Integrations",
        description="Base Plex Media Server URL when Plex is the active media server.",
        placeholder="http://plex:32400",
    ),
    SettingFieldDefinition(
        key="plex_api_token",
        label="Plex API Token",
        group="Integrations",
        description="Plex token used for history and metadata requests.",
        input_type="password",
    ),
    SettingFieldDefinition(
        key="plex_client_identifier",
        label="Plex Client Identifier",
        group="Integrations",
        description="Stable identifier sent with Plex API requests.",
        placeholder="vanguarr",
    ),
    SettingFieldDefinition(
        key="seer_base_url",
        label="Seer Base URL",
        group="Integrations",
        description="Base URL for Jellyseerr or another Seer-compatible API.",
        placeholder="http://jellyseerr:5055",
    ),
    SettingFieldDefinition(
        key="seer_api_key",
        label="Seer API Key",
        group="Integrations",
        description="API key used for discovery and request creation.",
        input_type="password",
    ),
    SettingFieldDefinition(
        key="seer_request_user_id",
        label="Seer Request User ID",
        group="Integrations",
        description="Optional request owner override.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="seer_webhook_token",
        label="Seer Webhook Token",
        group="Integrations",
        description="Bearer token expected on Seer webhook deliveries.",
        input_type="password",
    ),
    SettingFieldDefinition(
        key="suggestions_api_key",
        label="Suggestions API Key",
        group="Integrations",
        description="Bearer token the Jellyfin Vanguarr plugin uses when fetching per-user suggestions.",
        input_type="password",
    ),
    SettingFieldDefinition(
        key="tmdb_base_url",
        label="TMDb Base URL",
        group="TMDb",
        description="TMDb API base URL.",
        placeholder="https://api.themoviedb.org/3",
    ),
    SettingFieldDefinition(
        key="tmdb_api_read_access_token",
        label="TMDb Read Token",
        group="TMDb",
        description="Preferred TMDb auth method.",
        input_type="password",
    ),
    SettingFieldDefinition(
        key="tmdb_api_key",
        label="TMDb API Key",
        group="TMDb",
        description="Alternative TMDb auth method.",
        input_type="password",
    ),
    SettingFieldDefinition(
        key="tmdb_language",
        label="TMDb Language",
        group="TMDb",
        description="Language used for TMDb metadata lookups.",
        placeholder="en-US",
    ),
    SettingFieldDefinition(
        key="tmdb_watch_region",
        label="TMDb Watch Region",
        group="TMDb",
        description="Region used for watch provider and certification lookups.",
        placeholder="US",
    ),
    SettingFieldDefinition(
        key="scheduler_enabled",
        label="Scheduler Enabled",
        group="Scheduling",
        description="Turns the built-in scheduler on or off immediately.",
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="profile_cron",
        label="Profile Cron",
        group="Scheduling",
        description="Cron expression for Profile Architect.",
        placeholder="0 3 * * 0",
    ),
    SettingFieldDefinition(
        key="decision_cron",
        label="Decision Cron",
        group="Scheduling",
        description="Cron expression for Decision Engine.",
        placeholder="0 4 * * *",
    ),
    SettingFieldDefinition(
        key="library_sync_enabled",
        label="Library Sync Enabled",
        group="Scheduling",
        description="Keep the indexed Jellyfin library catalog refreshed for Suggested For You.",
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="library_sync_cron",
        label="Library Sync Cron",
        group="Scheduling",
        description="Cron expression for the Jellyfin library index refresh.",
        placeholder="0 */4 * * *",
    ),
    SettingFieldDefinition(
        key="request_status_sync_enabled",
        label="Request Status Sync Enabled",
        group="Scheduling",
        description="Poll Seer for status changes on tracked requests so profiles reflect approvals, denials, and availability.",
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="request_status_sync_cron",
        label="Request Status Sync Cron",
        group="Scheduling",
        description="Cron expression for the Seer request-status sync.",
        placeholder="15 * * * *",
    ),
    SettingFieldDefinition(
        key="heart_request_poll_cron",
        label="Heart Request Poll Schedule",
        group="Scheduling",
        description=(
            "Cron expression for the heart-to-Seer poll. Only profiles with a heart request mode other "
            "than Off are checked, and each poll listing is one favourites query per such profile."
        ),
        placeholder="*/5 * * * *",
    ),
    SettingFieldDefinition(
        key="scoring_version",
        label="Scoring Version",
        group="Tuning",
        description=(
            "Choose the production ranking variant. Baseline keeps today's scoring for every media type. "
            "V-040 part 3 ranks movies from the candidate sources with equal weights and keeps today's "
            "scoring for shows."
        ),
        input_type="select",
        choices=SCORING_VERSION_OPTIONS,
    ),
    SettingFieldDefinition(
        key="seasonal_damping_enabled",
        label="Damp Out-Of-Season Holiday Titles",
        group="Tuning",
        description=(
            "On by default whenever SCORING_VERSION is v041_recipe (does nothing for other "
            "scoring versions). The V-041 recipe lists push Christmas titles out of the top of "
            "the list (full-span penalty) outside 1 November..1 January server-local when the "
            "list is built, unless the person's own history shows a Christmas title watched "
            "out of season. Judged on a replay with variant v041_recipe_seasonal."
        ),
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="global_exclusions",
        label="Global Exclusions",
        group="Tuning",
        description="Comma-separated guardrails applied to every decision.",
        input_type="textarea",
        placeholder="No Horror,No Reality TV",
    ),
    SettingFieldDefinition(
        key="request_threshold",
        label="Request Threshold",
        group="Tuning",
        description="Minimum final blended score required to request media.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="decision_ai_weight_percent",
        label="AI Decision Weight",
        group="Tuning",
        description="Choose how much the final decision score leans on the LLM versus the code-driven score. 0% is all code. 100% is all AI.",
        input_type="range",
        min_value="0",
        max_value="100",
        step="5",
        range_left_label="More code",
        range_right_label="More AI",
        range_value_suffix="% AI",
        range_complement_suffix="% code",
        range_show_complement=True,
    ),
    SettingFieldDefinition(
        key="profile_use_full_history",
        label="Use Full Playback History",
        group="Tuning",
        description=(
            "Ignore the history limit and fetch all available playback history for profile rebuilds, "
            "decision runs, and Suggested For You refreshes."
        ),
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="profile_history_limit",
        label="Profile History Limit",
        group="Tuning",
        description="How many recently watched titles are used per user when full-history mode is off.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="profile_history_half_life_days",
        label="History Decay Half-Life (Days)",
        group="Tuning",
        description=(
            "Half-life in days for weighting watched titles when the history-decay profile is active. "
            "Default 90 days."
        ),
        input_type="number",
    ),
    SettingFieldDefinition(
        key="profile_recent_signal_weight_percent",
        label="Recent Momentum Weight",
        group="Tuning",
        description=(
            "How strongly recent views boost profile genre ranking relative to long-term history. "
            "100% means recent genres count equally with durable genre signals."
        ),
        input_type="range",
        min_value="0",
        max_value="200",
        step="5",
        range_left_label="More long-term",
        range_right_label="More recent",
        range_value_suffix="% recent boost",
    ),
    SettingFieldDefinition(
        key="profile_architect_max_output_tokens",
        label="Profile Architect Max Output Tokens",
        group="Tuning",
        description="Maximum tokens for profile architect prompts.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="profile_architect_top_titles_limit",
        label="Profile Top Titles Limit",
        group="Tuning",
        description="Maximum top titles retained from history.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="profile_architect_recent_momentum_limit",
        label="Profile Recent Momentum Limit",
        group="Tuning",
        description="How many recent momentum items are retained.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="profile_llm_enrichment_enabled",
        label="Profile LLM Enrichment Enabled",
        group="Tuning",
        description="Toggle profile-side adjacent-lane enrichment.",
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="candidate_limit",
        label="Candidate Limit",
        group="Tuning",
        description="Maximum blended recommendation pool size.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="genre_candidate_limit",
        label="Genre Candidate Limit",
        group="Tuning",
        description="Maximum candidates pulled from Seer genre discovery across primary, recent, and adjacent genres.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="trending_candidate_limit",
        label="Trending Candidate Limit",
        group="Tuning",
        description="Maximum trending titles mixed into the pool.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="decision_shortlist_limit",
        label="Decision Shortlist Limit",
        group="Tuning",
        description="Diversified shortlist size before final voting.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="recommendation_seed_limit",
        label="Recommendation Seed Limit",
        group="Tuning",
        description="Maximum watch-history seeds per user.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="tmdb_seed_enrichment_limit",
        label="TMDb Seed Enrichment Limit",
        group="Tuning",
        description="How many watched seeds receive TMDb enrichment.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="tmdb_candidate_enrichment_limit",
        label="TMDb Candidate Enrichment Limit",
        group="Tuning",
        description="How many ranked candidates receive TMDb enrichment.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="decision_page_size",
        label="Decision Page Size",
        group="Tuning",
        description="Maximum decision rows shown in the War Room.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="suggestions_enabled",
        label="Suggested For You Enabled",
        group="Tuning",
        description="Toggle per-user suggested playlist generation for Jellyfin.",
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="suggestions_limit",
        label="Suggested For You Limit",
        group="Tuning",
        description="How many ranked available titles are stored per user for the Jellyfin plugin.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="suggestion_ai_threshold",
        label="Suggestion AI Threshold",
        group="Tuning",
        description="Minimum shelf score for Suggested For You. Titles must clear this threshold to appear, and candidates at or above it are eligible for the AI blend.",
        input_type="number",
        min_value="0",
        max_value="1",
        step="0.01",
    ),
    SettingFieldDefinition(
        key="suggestion_ai_candidate_limit",
        label="Suggestion AI Candidate Limit",
        group="Tuning",
        description="Maximum number of available titles per user that can receive the AI suggestion vote.",
        input_type="number",
        min_value="0",
        step="1",
    ),
    SettingFieldDefinition(
        key="suggestion_recent_cooldown_days",
        label="Suggestion Recent Cooldown Days",
        group="Tuning",
        description="Hide titles from Suggested For You for this many days after the user watches them.",
        input_type="number",
        min_value="0",
        step="1",
    ),
    SettingFieldDefinition(
        key="suggestion_repeat_watch_cutoff",
        label="Suggestion Repeat Watch Cutoff",
        group="Tuning",
        description="Treat titles watched at least this many times as rewatch territory and exclude them from suggestions.",
        input_type="number",
        min_value="1",
        step="1",
    ),
    SettingFieldDefinition(
        key="stremio_catalog_enabled",
        label="Stremio Catalog Enabled",
        group="Tuning",
        description="Publish per-profile recommendation catalogs as a Stremio addon so Gelato/AIOStreams can import them.",
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="stremio_catalog_household_enabled",
        label="Stremio Household Catalog Enabled",
        group="Tuning",
        description="Include the blended household catalog (top picks across every profile) in the Stremio manifest.",
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="stremio_catalog_profiles",
        label="Stremio Catalog Profiles",
        group="Tuning",
        description=(
            "Comma-separated profile names to publish as their own Stremio catalogs (e.g. 'Emily, John'). "
            "Leave blank to publish only the household catalog. Extra catalogs become extra Gelato catalog "
            "entries, so add profiles deliberately."
        ),
    ),
    SettingFieldDefinition(
        key="stremio_catalog_limit",
        label="Stremio Catalog Limit",
        group="Tuning",
        description="How many ranked titles are stored per profile for the Stremio/Gelato catalogs.",
        input_type="number",
        min_value="1",
        step="1",
    ),
    SettingFieldDefinition(
        key="stremio_catalog_min_score",
        label="Stremio Catalog Minimum Score",
        group="Tuning",
        description="Minimum deterministic recommendation score for a title to enter the Stremio/Gelato catalogs.",
        input_type="number",
        min_value="0",
        max_value="1",
        step="0.01",
    ),
    SettingFieldDefinition(
        key="stremio_catalog_cron",
        label="Stremio Catalog Refresh Schedule",
        group="Scheduling",
        description="Cron expression for rebuilding the Stremio/Gelato catalog snapshots.",
    ),
    SettingFieldDefinition(
        key="viewing_record_enabled",
        label="Viewing Record Enabled",
        group="Viewing Record",
        description=(
            "Keep a local viewing record: playback sessions per person and title with minutes, "
            "finished share, episodes per sitting, rewatches, dropped or paused titles, usual hours, "
            "weekday and weekend use, and devices. Imports the Playback Reporting plugin history when "
            "that plugin is installed (read over its HTTP API, never from Jellyfin's database files) "
            "and otherwise records sessions from Jellyfin's active sessions itself. Raw rows stay in "
            "Vanguarr's own database."
        ),
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="viewing_record_retention_days",
        label="Viewing Record Retention Days",
        group="Viewing Record",
        description=(
            "How many days of raw playback rows to keep locally. 0 keeps every row forever; "
            "anything else is at least 30 days. Stats only cover the rows still kept."
        ),
        input_type="number",
        min_value="0",
        step="30",
    ),
    SettingFieldDefinition(
        key="viewing_record_cron",
        label="Viewing Record Schedule",
        group="Scheduling",
        description=(
            "Cron expression for the viewing-record sync: plugin history import when the Playback "
            "Reporting plugin is installed, active-session recording otherwise, and the retention purge."
        ),
        placeholder="*/5 * * * *",
    ),
    SettingFieldDefinition(
        key="library_facts_enabled",
        label="Library Facts Enabled",
        group="Library Facts",
        description=(
            "Fetch TMDb facts for every library title in the background: keywords, credits "
            "(top 8 cast, directors, writers, creators), the collection/franchise and TMDb "
            "recommendation lists, plus IMDb-only titles resolved through TMDb. Facts are cached "
            "locally (never committed or bundled) and refreshed every 180 days, following TMDb's "
            "caching terms. Without TMDb credentials nothing is fetched and scoring falls back to "
            "library genres and overviews."
        ),
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="library_facts_cron",
        label="Library Facts Schedule",
        group="Scheduling",
        description=(
            "Cron expression for the background library-facts refresh. Each run fetches only "
            "titles whose facts are missing, stale (older than 180 days) or previously failed, "
            "a bounded number per run."
        ),
        placeholder="45 2 * * *",
    ),
    SettingFieldDefinition(
        key="list_reasons_enabled",
        label="List Reasons Enabled",
        group="List Reasons",
        description=(
            "After the daily list refresh has written its lists, a separate background pass "
            "replaces each shown title's short reason with a truthful 'because you liked...' "
            "line built only from score parts and facts passed to the model. Every named title "
            "is checked against that account's own history, wording is neutral for shared and "
            "limited accounts, and any bad or missing answer keeps the code-made reason. Lists "
            "never change order or membership and the refresh is never delayed; off by default."
        ),
        input_type="checkbox",
    ),
    SettingFieldDefinition(
        key="v041_list_refresh_cron",
        label="V-041 List Refresh Schedule",
        group="Scheduling",
        description=(
            "Daily schedule for the fast V-041 list refresh (only registered while Scoring Version "
            "is the V-041 recipe). It rebuilds each person's Suggested For You and Stremio "
            "snapshots from the merged viewing record, library titles and cached TMDb facts, with "
            "no model calls; lists also refresh shortly after someone finishes something."
        ),
        placeholder="0 6 * * *",
    ),
    SettingFieldDefinition(
        key="llm_temperature",
        label="LLM Temperature",
        group="LLM",
        description="Fallback temperature used across LLM providers.",
        input_type="number",
    ),
    SettingFieldDefinition(
        key="llm_timeout_seconds",
        label="LLM Timeout Seconds",
        group="LLM",
        description="Global timeout fallback when a provider timeout is blank.",
        input_type="number",
    ),
)

DB_MANAGED_SETTING_KEYS = frozenset(field.key for field in DB_MANAGED_SETTING_FIELDS)

BOOTSTRAP_ONLY_SETTING_KEYS = frozenset(
    {
        "app_env",
        "app_host",
        "app_port",
        "data_dir",
        "database_url",
        "profiles_dir",
        "logs_dir",
        "log_file",
        "llm_provider",
        "llm_model",
        "ollama_api_base",
        "openai_api_key",
        "openai_api_base",
        "anthropic_api_key",
        "anthropic_api_base",
        "llm_providers",
    }
)

LEGACY_LLM_ENV_KEYS = frozenset(
    {
        "llm_provider",
        "llm_model",
        "llm_timeout_seconds",
        "ollama_api_base",
        "openai_api_key",
        "openai_api_base",
        "anthropic_api_key",
        "anthropic_api_base",
    }
)


def serialize_setting_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)
