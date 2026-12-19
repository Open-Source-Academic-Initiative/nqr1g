import unittest
from dataclasses import replace
from unittest.mock import AsyncMock, patch

import httpx

from opensai_app.config import SOURCES, settings
from opensai_app.search_service import SearchService, build_where_clause
from opensai_app.socrata_client import SocrataClient


class SourcePartitionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = SocrataClient()
        self.calls = []
        self.integrated = [self.row("I-1", "SECOPI"), self.row("II-copia", "SECOPII")]
        self.direct = [self.row("II-1", "SECOPII")]
        self.failed_rows = None

    async def asyncTearDown(self):
        await self.client.close()

    @staticmethod
    def row(identifier, origin):
        return {
            "id_contrato": identifier,
            "row_id": identifier,
            "fecha": "2025-01-02T00:00:00",
            "origen_publicado": origin,
        }

    async def reply(self, url, **kwargs):
        params = kwargs["params"]
        source = "SECOP_I" if SOURCES["SECOP_I"].dataset_id in url else "SECOP_II"
        self.calls.append((source, params))
        rows = self.integrated if source == "SECOP_I" else self.direct
        # Simula el filtro en el servidor; la aplicación recibe solo su proyección.
        if "origen = 'SECOPI'" in params["$where"]:
            rows = [r for r in rows if r["origen_publicado"] == "SECOPI"]
        is_count = params["$select"] == "count(*) as total"
        if not is_count and source == self.failed_rows:
            return httpx.Response(400, request=httpx.Request("GET", url), json=[])
        payload = (
            [{"total": str(len(rows))}]
            if is_count
            else [{k: v for k, v in r.items() if k != "origen_publicado"} for r in rows[: params["$limit"]]]
        )
        return httpx.Response(200, request=httpx.Request("GET", url), json=payload)

    async def search(self, page=1, total=False):
        with patch.object(self.client._client, "get", AsyncMock(side_effect=self.reply)):
            return await SearchService(self.client).execute_search(
                "Entidad de prueba", 2025, page, 2026, include_total=total
            )

    async def test_predicado_en_conteo_y_filas_solo_secop_i(self):
        result = await self.search(total=True)
        self.assertIsNone(result.error)
        self.assertEqual(len(self.calls), 4)
        for source, params in self.calls:
            before = build_where_clause(SOURCES[source].cols, "Entidad de prueba", 2025)
            if source == "SECOP_I":
                self.assertEqual(params["$where"], f"({before}) AND origen = 'SECOPI'")
            else:
                self.assertEqual(params["$where"], before)
                self.assertNotIn("origen", params["$where"])
            self.assertIn("2025-01-01T00:00:00", params["$where"])
            self.assertIn("2026-01-01T00:00:00", params["$where"])
            self.assertIn("ENTIDAD DE PRUEBA", params["$where"])
        for source in SOURCES:
            operations = [p["$select"] == "count(*) as total" for s, p in self.calls if s == source]
            self.assertEqual(operations, [False, True])

    async def test_rama_i_recibe_solo_origen_i_desde_el_servidor(self):
        result = await self.search()
        branch = [r["id_contrato"] for r in result.rows if r["fuente"] == "SECOP_I"]
        self.assertEqual(branch, ["I-1"])
        self.assertEqual({r["id_contrato"] for r in result.rows}, {"I-1", "II-1"})
        self.assertEqual(result.total, 2)
        self.assertEqual(len(self.calls), 2)

    async def test_enlaces_antiguos_y_limite_de_navegacion(self):
        self.integrated += [self.row("I-2", "SECOPI"), self.row("I-3", "SECOPI")]
        self.direct += [self.row("II-2", "SECOPII")]
        small = replace(settings, search=replace(settings.search, per_page=2))
        with patch("opensai_app.search_service.settings", small):
            for requested, visible in ((1, 2), (2, 2), (3, 1)):
                with self.subTest(pagina=requested):
                    self.calls.clear()
                    result = await self.search(requested, total=True)
                    self.assertEqual((result.total, result.current_page), (5, requested))
                    self.assertEqual(len(result.rows), visible)
                    self.assertEqual(len(self.calls), 4)
                    self.assertEqual([p["$limit"] for _, p in self.calls[:2]], [requested * 2 + 1] * 2)
            self.assertEqual((await self.search(4)).status, 409)

    async def test_fuente_vacia_no_requiere_conteos(self):
        self.integrated = [self.row("II-copia", "SECOPII")]
        result = await self.search()
        self.assertEqual(result.total, 1)
        self.assertEqual([r["fuente"] for r in result.rows], ["SECOP_II"])
        self.assertEqual(len(self.calls), 2)
        self.assertFalse(any("count(" in p["$select"] for _, p in self.calls))

    async def test_fallo_de_filas_de_cada_fuente_conserva_la_otra(self):
        for source in SOURCES:
            with self.subTest(fuente_fallida=source):
                self.failed_rows = source
                result = await self.search()
                self.assertEqual(len(result.rows), 1)
                self.assertTrue(result.partial)
                self.assertIsNone(result.total)
                self.assertNotEqual(result.rows[0]["fuente"], source)
                self.assertTrue(any(source.replace("_", " ") in w for w in result.warnings))
