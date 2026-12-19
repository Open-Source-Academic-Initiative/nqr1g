"""Frontera global por fecha, prioridad de fuente e identificador nativo de Socrata."""

import base64
import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime


def fingerprint(value) -> str:
    encoded = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
    return hashlib.sha256(encoded).hexdigest()[:24]


@dataclass(frozen=True)
class Cursor:
    date: str
    source: str
    row_id: str
    reverse: bool
    version: str

    @staticmethod
    def encode(row, reverse, query, version, page):
        values = [row["fecha"], row["fuente"], row["row_id"], reverse, version, query, page]
        return base64.urlsafe_b64encode(json.dumps(values).encode()).decode()

    @classmethod
    def decode(cls, token, query, sources, page):
        try:
            raw = json.loads(base64.b64decode(token, altchars=b"-_", validate=True))
            date, source, key, reverse, version, scope, target = raw
            if (
                not isinstance(raw, list)
                or source not in sources
                or scope != query
                or target != page
                or type(reverse) is not bool
                or not re.fullmatch(r"[a-f0-9]{24}", version)
                or not re.fullmatch(r"[\w.~-]{1,100}", key)
                or datetime.fromisoformat(date).isoformat(timespec="milliseconds") != date
                or len(date) != 23
            ):
                raise ValueError
            return cls(date, source, key, reverse, version)
        except (ValueError, TypeError, RecursionError) as exc:
            raise ValueError("La página no corresponde a esta consulta. Reinicie la búsqueda.") from exc

    def condition(self, source, sources):
        field = sources[source].cols["fecha"]
        op = ">" if self.reverse else "<"
        if self.source == source:
            return f"({field} {op} '{self.date}' OR ({field} = '{self.date}' AND :id {op} '{self.row_id}'))"
        order = list(sources)
        # En un empate, solo una de las fuentes puede incluir el instante de la frontera.
        if (order.index(source) > order.index(self.source)) != self.reverse:
            op += "="
        return f"{field} {op} '{self.date}'"


def merge_rows(batches, reverse=False):
    # La ordenación estable conserva la prioridad de fuente y el orden opaco de :id.
    names = list(batches)
    if reverse:
        names.reverse()
    rows = (row for name in names for row in batches[name].rows)
    return sorted(rows, key=lambda row: row["fecha"], reverse=not reverse)
