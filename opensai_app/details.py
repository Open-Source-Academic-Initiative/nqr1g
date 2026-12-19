"""Consultas de SECOP II iniciadas expresamente al abrir una ficha."""

import asyncio
import time

from .conciliation import normalize, quote
from .config import SOURCES, settings
from .socrata_client import SOURCE_ERRORS


async def contract_details(client, key):
    end = time.monotonic() + settings.search.rows_phase_budget_seconds
    warnings = []
    stamps = {}

    async def read(dataset, name, columns, field, value, limit=2):
        if not isinstance(value, str) or not value.strip():
            warnings.append(f"Falta la clave para consultar {name}.")
            return []
        params = {"$select": columns, "$where": f"{field} = {quote(value)}", "$order": ":id", "$limit": limit}
        if dataset == "p6dx-8zbt":
            params["$group"] = columns
            params["$order"] = "id_del_proceso"
        try:
            batch = await client.fetch(dataset, params, name + ":detail", end)
        except SOURCE_ERRORS:
            warnings.append(f"No se pudo consultar {name}.")
            return []
        stamps[dataset] = batch.modified
        if batch.stale:
            warnings.append(f"{name} reporta posible desfase.")
        if not batch.rows:
            warnings.append(f"Sin coincidencia en {name}.")
            return []
        if len(batch.rows) == limit:
            warnings.append(f"No se obtuvo una coincidencia inequívoca en {name}.")
            return []
        return batch.rows

    contracts = await read(
        SOURCES["SECOP_II"].dataset_id,
        "Contratos Electrónicos",
        "id_contrato,proceso_de_compra,codigo_proveedor,proveedor_adjudicado,documento_proveedor,es_grupo",
        "id_contrato",
        key,
    )
    result = {"key": key, "warnings": warnings, "stamps": stamps}
    if not contracts:
        return result
    item = contracts[0]
    code = item.get("codigo_proveedor")
    jobs = [
        read(
            "p6dx-8zbt",
            "Procesos",
            "id_del_proceso,referencia_del_proceso,nombre_del_procedimiento,precio_base",
            "id_del_portafolio",
            item.get("proceso_de_compra"),
        ),
        read("qmzu-gj57", "Proveedores", "nombre,nit,es_grupo", "codigo", code),
    ]
    if normalize(item.get("es_grupo")) in ("SI", "SÍ"):
        jobs.append(
            read(
                "ceth-n4bn",
                "Grupos",
                "nombre_grupo,nombre_participante,participacion",
                "codigo_grupo",
                code,
                101,
            )
        )
    processes, providers, *groups = await asyncio.gather(*jobs)
    if processes:
        result["process"] = processes[0]
    if providers:
        provider = providers[0]
        if (
            provider.get("nombre")
            and provider.get("nit")
            and provider["nit"] == item.get("documento_proveedor")
            and normalize(provider.get("nombre")) == normalize(item.get("proveedor_adjudicado"))
        ):
            result["provider"] = provider["nombre"]
        else:
            warnings.append("El código de proveedor coincide, pero no se confirmó el nombre y el documento.")
    if groups and groups[0]:
        if item.get("proveedor_adjudicado") and all(
            normalize(r.get("nombre_grupo")) == normalize(item.get("proveedor_adjudicado")) for r in groups[0]
        ):
            result["members"] = groups[0]
        else:
            warnings.append("El nombre del grupo difiere entre fuentes. Revise el expediente.")
    warnings.sort()
    return result
