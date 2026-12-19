from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from urllib.parse import urlencode, urlsplit

from fastapi import Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from .config import settings
from .search_service import MODES, SearchExecution
from .security import resolve_public_base_url

BOGOTA = timezone(timedelta(hours=-5))
templates = Jinja2Templates(directory=settings.templates_directory)


def format_currency_value(value, currency="COP"):
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return "Sin dato"
    if not amount.is_finite() or abs(amount.adjusted()) > 40 or amount.as_tuple().exponent < -40:
        return "Sin dato"
    number = format(amount, ",f").translate(str.maketrans(".,", ",."))
    return (
        f"${number} COP"
        if currency in ("COP", "Peso Colombiano")
        else f"{number} {currency or '(moneda sin informar)'}"
    )


def process_url(value):
    if isinstance(value, dict):
        value = value.get("url")
    if not isinstance(value, str):
        return ""
    try:
        parsed = urlsplit(value.strip())
        if parsed.scheme in ("http", "https") and parsed.hostname:
            return value.strip()
    except ValueError:
        pass
    return ""


def localdate(stamp):
    try:
        return parsedate_to_datetime(stamp).astimezone(BOGOTA).strftime("%d/%m/%Y %H:%M (Bogotá)")
    except (ValueError, TypeError, OverflowError):
        return "Sin fecha de actualización"


templates.env.filters.update(money=format_currency_value, process_url=process_url, localdate=localdate)


def render_search_page(
    request: Request, execution: SearchExecution, status_code=None, headers=None
) -> HTMLResponse:
    args = {"contratista": execution.contractor or "", "anio": execution.year, "modo": execution.mode}
    if execution.direct:
        args["directa"] = "1"

    def link(**params):
        return "/?" + urlencode({**args, **params})

    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={
            "search": execution,
            "modes": MODES,
            "link": link,
            "start": (execution.current_page - 1) * settings.search.per_page + 1,
            "csp_nonce": getattr(request.state, "csp_nonce", ""),
            "public_base_url": resolve_public_base_url(request),
            "ga4_measurement_id": settings.ga4_measurement_id if not execution.contractor else "",
            "c_val": execution.contractor or "",
            "y_val": execution.year,
            "current_year": execution.current_year,
            "now": datetime.now(BOGOTA).strftime("%d/%m/%Y %H:%M"),
        },
        status_code=status_code or execution.status,
        headers=headers,
    )
