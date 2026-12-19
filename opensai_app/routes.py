import os
import time
from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import FastAPI, Query, Request
from fastapi.responses import (
    HTMLResponse,
    JSONResponse,
    PlainTextResponse,
    RedirectResponse,
)
from fastapi.staticfiles import StaticFiles

from .config import settings
from .details import contract_details
from .middleware import configure_middleware
from .observability import configure_logging, logger, render_metrics
from .presentation import BOGOTA, render_search_page, templates
from .search_service import SearchExecution, SearchService, clean_input
from .security import SearchThrottle, get_client_ip, is_local_metrics_request
from .socrata_client import SocrataClient

_MAX_PAGE = max(1, settings.search.max_query_window // max(1, settings.search.per_page) + 1)


def create_app() -> FastAPI:
    configure_logging()
    socrata_client = SocrataClient()
    search_service = SearchService(socrata_client=socrata_client)
    search_throttle = SearchThrottle()

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        try:
            yield
        finally:
            await socrata_client.close()

    fastapi_kwargs: dict = {"title": "OpenSAI - SECOP API", "version": "3.0.0", "lifespan": lifespan}
    if settings.strict_security_mode:
        fastapi_kwargs.update(docs_url=None, redoc_url=None, openapi_url=None)
    app = FastAPI(**fastapi_kwargs)
    app.state.socrata_client = socrata_client
    app.state.search_service = search_service
    app.state.search_throttle = search_throttle
    configure_middleware(app)
    app.mount("/static", StaticFiles(directory=settings.static_directory), name="static")

    @app.exception_handler(Exception)
    async def unexpected_error(request: Request, exc: Exception):
        logger.error("Error interno de la aplicación", exc_info=exc)
        return PlainTextResponse("No fue posible procesar la consulta.", status_code=500)

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok", "service": "opensai-secops", "revision": os.getenv("APP_REVISION", "local")}

    @app.get("/favicon.ico", include_in_schema=False)
    async def favicon() -> RedirectResponse:
        return RedirectResponse(url="/static/favicon.ico", status_code=307)

    @app.get("/healthz/upstream")
    async def healthz_upstream():
        deadline = time.monotonic() + settings.socrata.health_timeout_seconds + 0.5
        ok, details = await socrata_client.check_health(deadline=deadline)
        status_code = 200 if ok else 503
        return JSONResponse(
            {"status": "ok" if ok else "degraded", "upstream": "datos.gov.co", "sources": details},
            status_code=status_code,
        )

    @app.get("/metrics", response_class=PlainTextResponse, include_in_schema=False)
    async def metrics(request: Request) -> PlainTextResponse:
        if not is_local_metrics_request(request):
            logger.warning(
                "Blocked non-local metrics access client_ip=%s host=%s",
                request.client.host if request.client else "unknown",
                request.headers.get("Host", ""),
            )
            return PlainTextResponse("Forbidden", status_code=403)
        payload, content_type = render_metrics()
        return PlainTextResponse(payload, media_type=content_type)

    @app.get("/detalle", response_class=HTMLResponse)
    async def detail(request: Request, contrato: str = Query(pattern=r"^[A-Za-z0-9_.-]{3,100}$")):
        allowed, _ = await search_throttle.allow_request(request)
        if not allowed:
            return PlainTextResponse(
                settings.throttle.error_message,
                status_code=429,
                headers={"Retry-After": str(settings.throttle.window_seconds)},
            )
        data = await contract_details(socrata_client, contrato)
        return templates.TemplateResponse(
            request=request, name="detail.html", context=data, status_code=200 if data["stamps"] else 503
        )

    @app.get("/", response_class=HTMLResponse)
    async def index(
        request: Request,
        contratista: str | None = Query(None, max_length=160),
        modo: str = Query("nombre", max_length=12),
        directa: bool = Query(False),
        total: bool = Query(False),
        cursor: str = Query("", max_length=800),
        anio: int | None = Query(None),
        page: int = Query(1, ge=1, le=_MAX_PAGE),
    ):
        current_year = datetime.now(BOGOTA).year
        selected_year = anio if anio is not None else current_year
        if contratista and len(clean_input(contratista)) >= 3:
            allowed, throttle_reason = await search_throttle.allow_request(request)
            if not allowed:
                logger.warning(
                    "throttle_blocked reason=%s ip=%s path=%s",
                    throttle_reason,
                    get_client_ip(request),
                    request.url.path,
                )
                execution = SearchExecution(contratista, selected_year, page, current_year, modo, directa)
                execution.error = settings.throttle.error_message
                return render_search_page(
                    request,
                    execution,
                    status_code=429,
                    headers={"Retry-After": str(settings.throttle.window_seconds)},
                )

        execution = await search_service.execute_search(
            contratista,
            selected_year,
            page,
            current_year,
            mode=modo,
            direct=directa,
            cursor=cursor,
            include_total=total,
        )
        return render_search_page(request, execution)

    return app


app = create_app()
