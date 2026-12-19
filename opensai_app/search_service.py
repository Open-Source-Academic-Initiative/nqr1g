import asyncio
import re
import time
import unicodedata
from dataclasses import dataclass, field

from .conciliation import quote, reconcile_page
from .config import DIRECT, SOURCES, UPSTREAM_FAILURE_MESSAGE, settings
from .observability import SEARCHES, STALE, logger
from .pagination import Cursor, fingerprint, merge_rows
from .socrata_client import SOURCE_ERRORS, Batch, SocrataClient

MODES = {"nombre": "Nombre", "exacto": "Nombre exacto", "nit": "NIT o documento"}


@dataclass
class SearchExecution:
    contractor: str | None
    year: int
    current_page: int
    current_year: int
    mode: str = "nombre"
    direct: bool = False
    warnings: list[str] = field(default_factory=list)
    rows: list[dict] = field(default_factory=list)
    stale: list[str] = field(default_factory=list)
    revisions: dict[str, str] = field(default_factory=dict)
    error: str | None = None
    status: int = 200
    partial: bool = False
    no_results: bool = False
    limited_results: bool = False
    total: int | None = None
    previous: str = ""
    following: str = ""

    def observe(self, name: str, data: Batch) -> None:
        self.revisions[name] = data.modified
        if data.stale:
            STALE.labels(name).inc()
            self.stale.append(name.replace("_", " ").replace("DIRECTO", "directo"))


def clean_input(text: str) -> str:
    return " ".join(unicodedata.normalize("NFC", text or "").split())


def validate_search_inputs(contractor, year, current_year, mode="nombre"):
    term = clean_input(contractor)
    if mode not in MODES:
        raise ValueError("Seleccione una forma de búsqueda válida.")
    if mode == "nit":
        if not re.fullmatch(r"[0-9. ]+(?:-[0-9])?", term):
            raise ValueError("Escriba el documento sin letras. Puede incluir el dígito después de un guion.")
        term = re.sub(r"[. ]", "", term.split("-")[0])
        if not 3 <= len(term) <= 20:
            raise ValueError("El documento debe tener entre 3 y 20 dígitos.")
    elif not 3 <= len(term) <= 160 or any(unicodedata.category(c).startswith("C") for c in term):
        raise ValueError("Escriba entre 3 y 160 caracteres válidos.")
    if not 2000 <= year <= current_year + 1:
        raise ValueError(f"El año debe estar entre 2000 y {current_year + 1}.")
    return term


def build_contractor_search_expression(col_map, contractor, mode="nombre"):
    if mode == "nit":
        return f"{col_map['documento']} = {quote(contractor)}"
    column = col_map["contratista"]
    if mode == "exacto":
        return f"{column} = {quote(contractor)}"
    if settings.search.use_unaccent:
        contractor = "".join(
            c for c in unicodedata.normalize("NFKD", contractor) if not unicodedata.combining(c)
        )
        column = f"unaccent({column})"
    term = contractor.upper()
    field_expr = f"upper({column})"
    if settings.search.search_mode == "contains":
        return f"contains({field_expr}, {quote(term)})"
    prefix = f"starts_with({field_expr}, {quote(term)})"
    if settings.search.search_mode == "starts_with":
        return prefix
    # Prefijo de palabra, tanto al comienzo como después de un espacio.
    return f"{prefix} OR contains({field_expr}, {quote(' ' + term)})"


def build_where_clause(col_map, contractor, year, mode="nombre"):
    date = col_map["fecha"]
    expression = build_contractor_search_expression(col_map, contractor, mode)
    return f"{date} >= '{year}-01-01T00:00:00' AND {date} < '{year + 1}-01-01T00:00:00' AND ({expression})"


def build_source_where_clause(source_name, col_map, contractor, year, mode="nombre"):
    where = build_where_clause(col_map, contractor, year, mode)
    return f"({where}) AND origen = 'SECOPI'" if source_name == "SECOP_I" else where


class SearchService:
    def __init__(self, socrata_client: SocrataClient):
        self.client = socrata_client

    async def execute_search(
        self,
        contractor: str | None,
        year: int,
        page: int,
        current_year: int,
        *,
        mode: str = "nombre",
        direct: bool = False,
        cursor: str = "",
        include_total: bool = False,
    ) -> SearchExecution:
        result = SearchExecution(contractor, year, page, current_year, mode, direct)
        if contractor is None:
            return result
        sources = {"SECOP_I_DIRECTO": DIRECT} if direct else SOURCES
        cfg = settings.search
        try:
            term = validate_search_inputs(contractor, year, current_year, mode)
            if page < 1 or (page - 1) * cfg.per_page >= cfg.max_query_window:
                raise ValueError("Página fuera del límite de navegación.")
            scope = fingerprint([term, year, mode, direct, cfg.per_page, cfg.search_mode, cfg.use_unaccent])
            boundary = Cursor.decode(cursor, scope, sources, page) if cursor else None
        except ValueError as exc:
            result.status = 400
            result.error = str(exc)
            return result
        await self._page(result, sources, term, scope, boundary, include_total)
        if result.error:
            outcome = "error"
        elif result.partial:
            outcome = "partial"
        else:
            outcome = "empty" if result.no_results else "complete"
        SEARCHES.labels(mode, outcome).inc()
        return result

    async def _page(self, result, sources, term, scope, boundary, include_total):
        cfg = settings.search
        deadline = time.monotonic() + cfg.request_budget_seconds - cfg.response_reserve_seconds
        start = (result.current_page - 1) * cfg.per_page
        size = min(cfg.per_page, cfg.max_query_window - start)
        reverse = bool(boundary and boundary.reverse)
        # Solo los enlaces antiguos con page y sin cursor requieren reconstruir el prefijo.
        skip = 0 if boundary else start
        limit = skip + size + 1
        filters = {
            name: build_source_where_clause(name, src.cols, term, result.year, result.mode)
            for name, src in sources.items()
        }
        end = min(deadline, time.monotonic() + cfg.rows_phase_budget_seconds)

        async def read(name, src):
            where = filters[name]
            if boundary:
                where += " AND " + boundary.condition(name, sources)
            return await self.client.query_source_rows(name, src, where, limit, deadline=end, reverse=reverse)

        replies = await asyncio.gather(*(read(n, s) for n, s in sources.items()), return_exceptions=True)
        batches = {}
        for name, reply in zip(sources, replies, strict=True):
            if isinstance(reply, SOURCE_ERRORS):
                logger.warning("Fuente incompleta %s (%s)", name, type(reply).__name__)
                result.warnings.append(f"No se pudo consultar {name.replace('_', ' ')}.")
                result.partial = True
            elif isinstance(reply, BaseException):
                raise reply
            else:
                batches[name] = reply
                result.observe(name, reply)

        if not batches:
            result.partial = False
            result.error, result.status = UPSTREAM_FAILURE_MESSAGE, 503
            return
        version = fingerprint(result.revisions)
        if boundary and not result.partial and version != boundary.version:
            result.error = "Las fuentes cambiaron desde la página anterior. Reinicie la búsqueda."
            result.status = 409
            return
        if result.partial and (boundary or start):
            result.error = "La consulta está incompleta. Vuelva a intentar esta página."
            result.status = 503
            return

        rows = merge_rows(batches, reverse)
        visible = rows[skip : skip + size]
        if (boundary or start) and (not visible or (reverse and len(visible) < size)):
            result.error, result.status = "La página ya no está disponible. Reinicie la búsqueda.", 409
            return
        result.rows = visible[::-1] if reverse else visible
        more = reverse or len(rows) > skip + size
        if not result.partial and include_total and not boundary:
            await self._count(result, sources, filters, batches, limit, deadline)
        if not result.partial:
            result.no_results = not visible
            if not more:
                result.total = start + len(visible)
            if start:
                result.previous = Cursor.encode(result.rows[0], True, scope, version, result.current_page - 1)
            if more and start + size < cfg.max_query_window:
                result.following = Cursor.encode(
                    result.rows[-1], False, scope, version, result.current_page + 1
                )
            elif more:
                result.limited_results = True
        await self._contrast(result, deadline)

    async def _contrast(self, result, deadline):
        integrated = [r for r in result.rows if r["fuente"] == "SECOP_I"]
        if integrated:
            try:
                revision = await reconcile_page(self.client, integrated, min(deadline, time.monotonic() + 4))
                if revision:
                    result.observe("SECOP_I_DIRECTO", revision)
            except SOURCE_ERRORS:
                result.warnings.append("No se pudo contrastar la cuantía con SECOP I directo.")
            if any(not row.get("relacion") for row in integrated):
                result.warnings.append(
                    "Hay registros sin cruce único. Verifique las cuantías en el expediente."
                )

    async def _count(self, result, sources, filters, batches, limit, deadline):
        end = min(deadline, time.monotonic() + settings.search.count_phase_budget_seconds)
        totals = await asyncio.gather(
            *(
                self.client.query_source_count(name, src, filters[name], deadline=end)
                for name, src in sources.items()
            ),
            return_exceptions=True,
        )
        for name, total in zip(sources, totals, strict=True):
            if isinstance(total, BaseException) and not isinstance(total, SOURCE_ERRORS):
                raise total
            if isinstance(total, SOURCE_ERRORS) or len(batches[name].rows) != min(total, limit):
                result.partial = True
                result.total = None
                result.warnings.append(
                    "Conteo incompleto o inconsistente. Repita la consulta sin solicitar el total."
                )
                return
        result.total = sum(totals)
