"""Cruce de solo lectura. Los registros complementarios nunca se suman a la lista."""

import re
import unicodedata
from collections import defaultdict

from .config import DIRECT
from .socrata_client import InvalidPayload, SocrataClient


def normalize(value):
    return " ".join(unicodedata.normalize("NFC", str(value or "")).upper().split())


def quote(value):
    return "'" + value.replace("'", "''") + "'"


def match_direct(integrated, direct):
    by_code = defaultdict(list)
    for item in direct:
        by_code[item.get("constancia")].append(item)
    identity = ("proceso", "documento", "tipo_doc", "contratista")
    fields = ("relacion", "referencia", "presupuesto", "firma", "adiciones", "divisa", "estado")
    for item in integrated:
        candidates = by_code.get(item.get("constancia"), [])
        if not candidates:
            item["cruce"] = "Sin coincidencia directa"
            continue
        matches = [
            row
            for row in candidates
            if row.get("relacion")
            and row.get("referencia")
            and row.get("fecha") == item.get("fecha")
            and all(normalize(item.get(k)) and normalize(row.get(k)) == normalize(item[k]) for k in identity)
        ]
        variants = {tuple(row.get(k) for k in fields) for row in matches}
        if len(variants) != 1:
            item["cruce"] = "Varias adjudicaciones o versiones" if variants else "Datos sin conciliar"
            continue
        row = matches[0]
        if any(other.get("relacion") == row["relacion"] and other not in matches for other in candidates):
            item["cruce"] = "Versiones incompatibles"
            continue
        item.update({k: row.get(k) for k in fields if k != "estado"})
        item["estado_directo"] = row.get("estado")
        item["cruce"] = "Cruce con SECOP I directo"


async def reconcile_page(client: SocrataClient, rows, deadline):
    codes = sorted(
        {row["constancia"] for row in rows if re.fullmatch(r"[0-9-]{3,32}", row.get("constancia") or "")}
    )
    if not codes:
        return None
    candidates = []
    revision = None
    # Lotes acotados para limitar la URL y detectar resultados truncados.
    for start in range(0, len(codes), 75):
        literals = ",".join(map(quote, codes[start : start + 75]))
        data = await client.query_source_rows(
            "CONTRASTE_I",
            DIRECT,
            f"numero_de_constancia IN ({literals}) AND fecha_de_firma_del_contrato IS NOT NULL",
            1001,
            deadline=deadline,
        )
        if len(data.rows) > 1000 or (revision and revision.modified != data.modified):
            raise InvalidPayload()
        if revision:
            data.stale |= revision.stale
        revision = data
        candidates.extend(data.rows)
    match_direct(rows, candidates)
    return revision
