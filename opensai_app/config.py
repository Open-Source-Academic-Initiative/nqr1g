import logging
import os
import re
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger("OpenSAI.config")


def _is_truthy(value: str) -> bool:
    return value in {"1", "true", "yes", "on"}


def _is_falsy(value: str) -> bool:
    return value in {"0", "false", "no", "off"}


def _get_int_env(name: str, default: int, minimum: int, maximum: int | None = None) -> int:
    raw = os.getenv(name)
    if raw is None:
        value = default
    else:
        try:
            value = int(raw)
        except ValueError:
            logger.warning("Invalid int env %s=%r, using default=%s", name, raw, default)
            value = default
    value = max(minimum, value)
    if maximum is not None:
        value = min(maximum, value)
    return value


def _get_float_env(name: str, default: float, minimum: float) -> float:
    raw = os.getenv(name)
    if raw is None:
        return max(minimum, default)
    try:
        return max(minimum, float(raw))
    except ValueError:
        logger.warning("Invalid float env %s=%r, using default=%s", name, raw, default)
        return max(minimum, default)


def _get_capped_float_env(name: str, default: float, minimum: float, maximum: float) -> float:
    return min(maximum, _get_float_env(name, default, minimum))


RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({202, 429, 500, 502, 503, 504})
MAX_PER_PAGE = 500
MAX_QUERY_WINDOW_CAP = 50000


def parse_cors_origins(raw: str) -> list[str]:
    return [origin.strip() for origin in raw.split(",") if origin.strip()]


@dataclass(frozen=True)
class SourceConfig:
    dataset_id: str
    cols: dict[str, str]


@dataclass(frozen=True)
class SearchSettings:
    per_page: int
    max_query_window: int
    search_mode: str
    use_unaccent: bool
    request_budget_seconds: float
    count_phase_budget_seconds: float
    rows_phase_budget_seconds: float
    response_reserve_seconds: float


@dataclass(frozen=True)
class SocrataSettings:
    app_token: str | None
    max_concurrent_requests: int
    max_retries: int
    retry_base_seconds: float
    max_retry_delay_seconds: float
    request_max_wait_seconds: float
    connect_timeout_seconds: float
    read_timeout_seconds: float
    write_timeout_seconds: float
    pool_timeout_seconds: float
    health_timeout_seconds: float
    health_cache_seconds: float
    retryable_status_codes: frozenset[int]
    retry_after_hard_cap_seconds: float
    breaker_failure_threshold: int
    breaker_cooldown_seconds: float
    breaker_half_open_probe_timeout_seconds: float


@dataclass(frozen=True)
class ThrottleSettings:
    window_seconds: int
    global_requests: int
    per_ip_requests: int
    max_tracked_ip_buckets: int
    error_message: str


@dataclass(frozen=True)
class AppSettings:
    app_env: str
    strict_security_mode: bool
    cors_allow_origins: list[str]
    public_base_url_raw: str
    ga4_measurement_id: str
    templates_directory: str
    static_directory: str
    timeout_cap_seconds: float
    search: SearchSettings
    socrata: SocrataSettings
    throttle: ThrottleSettings


UPSTREAM_FAILURE_MESSAGE = (
    "El servicio de https://www.datos.gov.co/ ha fallado o no responde en este momento. "
    "Intente nuevamente más tarde."
)

THROTTLE_ERROR_MESSAGE = (
    "Se alcanzó temporalmente el límite de consultas. "
    "Por favor intente nuevamente en unos segundos."
)

SOURCES = {
    "SECOP_I": SourceConfig("rpmr-utcd", {
        "constancia": "numero_del_contrato",
        "proceso": "numero_de_proceso",
        "entidad": "nombre_de_la_entidad",
        "objeto": "objeto_a_contratar",
        "integrado": "valor_contrato",
        "contratista": "nom_raz_social_contratista",
        "documento": "documento_proveedor",
        "tipo_doc": "tipo_documento_proveedor",
        "fecha": "fecha_de_firma_del_contrato",
        "estado": "estado_del_proceso",
        "url": "url_contrato",
    }),
    "SECOP_II": SourceConfig("jbjy-vk9h", {
        "clave": "id_contrato",
        "referencia": "referencia_del_contrato",
        "portafolio": "proceso_de_compra",
        "entidad": "nombre_entidad",
        "objeto": "objeto_del_contrato",
        "valor": "valor_del_contrato",
        "contratista": "proveedor_adjudicado",
        "documento": "documento_proveedor",
        "tipo_doc": "tipodocproveedor",
        "grupo": "es_grupo",
        "fecha": "fecha_de_firma",
        "estado": "estado_contrato",
        "url": "urlproceso.url",
    }),
}

# La fuente directa tiene otra unidad de registro. Nunca se suma a Integrado.
DIRECT = SourceConfig("f789-7hwg", {
    "constancia": "numero_de_constancia",
    "relacion": "uid",
    "referencia": "numero_de_contrato",
    "proceso": "numero_de_proceso",
    "entidad": "nombre_entidad",
    "objeto": "detalle_del_objeto_a_contratar",
    "presupuesto": "cuantia_proceso",
    "firma": "cuantia_contrato",
    "adiciones": "valor_contrato_con_adiciones",
    "divisa": "moneda",
    "contratista": "nom_razon_social_contratista",
    "documento": "identificacion_del_contratista",
    "tipo_doc": "tipo_identifi_del_contratista",
    "fecha": "fecha_de_firma_del_contrato",
    "estado": "estado_del_proceso",
    "url": "ruta_proceso_en_secop_i.url",
})


def _resolve_strict_security_mode(app_env: str) -> bool:
    security_strict_mode_raw = os.getenv("SECURITY_STRICT_MODE", "auto").strip().lower()
    if _is_truthy(security_strict_mode_raw):
        return True
    if _is_falsy(security_strict_mode_raw):
        return False
    return app_env in {"production", "prod"}


def _resolve_cors_allow_origins(strict_security_mode: bool) -> list[str]:
    cors_allow_origins_raw = os.getenv("CORS_ALLOW_ORIGINS", "*")
    if not strict_security_mode:
        return parse_cors_origins(cors_allow_origins_raw)

    strict_cors_raw = os.getenv("CORS_ALLOW_ORIGINS_STRICT", cors_allow_origins_raw)
    cors_allow_origins = [origin for origin in parse_cors_origins(strict_cors_raw) if origin != "*"]
    if not cors_allow_origins:
        logger.warning("Strict security mode enabled but no explicit CORS origins configured.")
    return cors_allow_origins


def _resolve_search_mode() -> str:
    search_mode = os.getenv("SOCRATA_SEARCH_MODE", "exact_or_composed").strip().lower()
    if search_mode not in {"contains", "starts_with", "exact_or_composed"}:
        logger.warning("Invalid SOCRATA_SEARCH_MODE=%s, using exact_or_composed", search_mode)
        return "exact_or_composed"
    return search_mode


def _load_search_settings(timeout_cap_seconds: float) -> SearchSettings:
    per_page = _get_int_env("PER_PAGE", 50, 1, MAX_PER_PAGE)
    max_query_window = _get_int_env("MAX_QUERY_WINDOW", 5000, per_page, MAX_QUERY_WINDOW_CAP)
    return SearchSettings(
        per_page=per_page,
        max_query_window=max_query_window,
        search_mode=_resolve_search_mode(),
        use_unaccent=os.getenv("SOCRATA_USE_UNACCENT", "0").strip().lower() in {"1", "true", "yes"},
        request_budget_seconds=_get_capped_float_env(
            "REQUEST_BUDGET_SECONDS",
            30.0,
            5.0,
            timeout_cap_seconds,
        ),
        count_phase_budget_seconds=_get_capped_float_env(
            "COUNT_PHASE_BUDGET_SECONDS",
            8.0,
            1.0,
            timeout_cap_seconds,
        ),
        rows_phase_budget_seconds=_get_capped_float_env(
            "ROWS_PHASE_BUDGET_SECONDS",
            8.0,
            1.0,
            timeout_cap_seconds,
        ),
        response_reserve_seconds=_get_capped_float_env(
            "RESPONSE_RESERVE_SECONDS",
            1.5,
            0.5,
            timeout_cap_seconds,
        ),
    )


def _load_socrata_settings(timeout_cap_seconds: float) -> SocrataSettings:
    return SocrataSettings(
        app_token=os.getenv("SOCRATA_APP_TOKEN", None),
        # Dos solicitudes por proceso con cuatro procesos en la imagen.
        max_concurrent_requests=_get_int_env("MAX_CONCURRENT_REQUESTS", 2, 1, 50),
        max_retries=_get_int_env("SOCRATA_MAX_RETRIES", 2, 0, 5),
        retry_base_seconds=_get_float_env("SOCRATA_RETRY_BASE_SECONDS", 0.4, 0.1),
        max_retry_delay_seconds=_get_float_env("SOCRATA_MAX_RETRY_DELAY_SECONDS", 2.0, 0.2),
        request_max_wait_seconds=_get_capped_float_env(
            "SOCRATA_REQUEST_MAX_WAIT_SECONDS",
            120.0,
            1.0,
            timeout_cap_seconds,
        ),
        # Measured TCP connect < 0.3s always; read p99 ~12s worst case.
        connect_timeout_seconds=_get_capped_float_env(
            "SOCRATA_CONNECT_TIMEOUT_SECONDS",
            3.0,
            0.5,
            timeout_cap_seconds,
        ),
        read_timeout_seconds=_get_capped_float_env(
            "SOCRATA_READ_TIMEOUT_SECONDS",
            15.0,
            1.0,
            timeout_cap_seconds,
        ),
        write_timeout_seconds=_get_capped_float_env(
            "SOCRATA_WRITE_TIMEOUT_SECONDS",
            5.0,
            0.2,
            timeout_cap_seconds,
        ),
        pool_timeout_seconds=_get_capped_float_env(
            "SOCRATA_POOL_TIMEOUT_SECONDS",
            3.0,
            0.2,
            timeout_cap_seconds,
        ),
        health_timeout_seconds=_get_capped_float_env(
            "SOCRATA_HEALTH_TIMEOUT_SECONDS",
            3.0,
            0.5,
            timeout_cap_seconds,
        ),
        health_cache_seconds=_get_float_env("SOCRATA_HEALTH_CACHE_SECONDS", 30.0, 1.0),
        retryable_status_codes=RETRYABLE_STATUS_CODES,
        retry_after_hard_cap_seconds=_get_float_env("SOCRATA_RETRY_AFTER_HARD_CAP_SECONDS", 30.0, 1.0),
        # Circuit breaker tuned from measurements: SECOP I `starts_with` count had 2/5 hard timeouts.
        # After 3 consecutive failures per source (dataset+op), pause it for 30s to shed load and
        # respond to the user with the remaining source instead of stacking queued calls.
        breaker_failure_threshold=_get_int_env("SOCRATA_BREAKER_FAILURE_THRESHOLD", 3, 1, 20),
        breaker_cooldown_seconds=_get_float_env("SOCRATA_BREAKER_COOLDOWN_SECONDS", 30.0, 1.0),
        breaker_half_open_probe_timeout_seconds=_get_float_env(
            "SOCRATA_BREAKER_HALF_OPEN_PROBE_TIMEOUT_SECONDS", 2.0, 0.5
        ),
    )


def _load_throttle_settings() -> ThrottleSettings:
    return ThrottleSettings(
        window_seconds=_get_int_env("THROTTLE_WINDOW_SECONDS", 60, 1),
        global_requests=_get_int_env("THROTTLE_GLOBAL_REQUESTS", 240, 1),
        per_ip_requests=_get_int_env("THROTTLE_PER_IP_REQUESTS", 60, 1),
        max_tracked_ip_buckets=_get_int_env("MAX_TRACKED_IP_BUCKETS", 5000, 100),
        error_message=THROTTLE_ERROR_MESSAGE,
    )


_GA4_MEASUREMENT_ID_RE = re.compile(r"^G-[A-Z0-9]{4,12}$")

# GA4 (gtag.js) measurement ID. It is a public, client-side identifier (rendered into the page
# for every visitor), so it is safe to keep in source. Defaults to the OpenSAI GA4 property;
# override per environment with GA4_MEASUREMENT_ID, or set it to "" / "off" to disable analytics
# entirely (e.g. in local development, to avoid polluting the property with test traffic).
_DEFAULT_GA4_MEASUREMENT_ID = "G-LT6N15C8NF"


def _resolve_ga4_measurement_id() -> str:
    raw = os.getenv("GA4_MEASUREMENT_ID")
    candidate = _DEFAULT_GA4_MEASUREMENT_ID if raw is None else raw.strip()
    if candidate.lower() in {"", "off", "false", "no", "none", "disabled"}:
        return ""
    if not _GA4_MEASUREMENT_ID_RE.match(candidate):
        logger.warning("Invalid GA4_MEASUREMENT_ID=%r, disabling analytics", candidate)
        return ""
    return candidate


def load_settings() -> AppSettings:
    timeout_cap_seconds = 120.0
    app_env = os.getenv("APP_ENV", "development").strip().lower()
    templates_directory = str(Path(__file__).resolve().parent.parent / "templates")
    strict_security_mode = _resolve_strict_security_mode(app_env)

    return AppSettings(
        app_env=app_env,
        strict_security_mode=strict_security_mode,
        cors_allow_origins=_resolve_cors_allow_origins(strict_security_mode),
        public_base_url_raw=os.getenv("PUBLIC_BASE_URL", "").strip(),
        ga4_measurement_id=_resolve_ga4_measurement_id(),
        templates_directory=templates_directory,
        static_directory=str(Path(__file__).resolve().parent.parent / "static"),
        timeout_cap_seconds=timeout_cap_seconds,
        search=_load_search_settings(timeout_cap_seconds),
        socrata=_load_socrata_settings(timeout_cap_seconds),
        throttle=_load_throttle_settings(),
    )


settings = load_settings()
