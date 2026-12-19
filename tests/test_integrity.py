import asyncio
import time
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from opensai_app.conciliation import match_direct
from opensai_app.config import SOURCES
from opensai_app.presentation import format_currency_value
from opensai_app.routes import create_app
from opensai_app.search_service import (
    build_where_clause,
    clean_input,
    validate_search_inputs,
)
from opensai_app.socrata_client import (
    InvalidPayload,
    RequestBudgetExceeded,
    _CircuitBreaker,
)


class DataTests(unittest.TestCase):
    def test_importes(self):
        for raw in (None, "", "ilegible", "NaN", "Infinity"):
            self.assertEqual(format_currency_value(raw), "Sin dato")
        self.assertEqual(format_currency_value("0"), "$0 COP")
        self.assertEqual(format_currency_value("42907876.50"), "$42.907.876,50 COP")
        self.assertEqual(format_currency_value("115.30", "USD"), "115,30 USD")

    def test_texto_documento_y_fecha(self):
        self.assertEqual(clean_input("  Peña  GÜIZA  "), "Peña GÜIZA")
        self.assertEqual(validate_search_inputs("860.009.578-6", 2025, 2026, "nit"), "860009578")
        with self.assertRaises(ValueError):
            validate_search_inputs("ACME", 2025, 2026, "nit")
        for source in SOURCES.values():
            clause = build_where_clause(source.cols, "O'Brien", 2025)
            self.assertIn("O''BRIEN", clause)
            self.assertIn("< '2026-01-01T00:00:00'", clause)
            self.assertNotIn("BETWEEN", clause)
            self.assertNotIn("upper(", build_where_clause(source.cols, "123", 2025, "nit"))

    def test_conciliacion_conserva_valores_y_rechaza_ambiguedad(self):
        item = {
            "constancia": "25-13-14589065",
            "fecha": "2025-12-23",
            "documento": "123",
            "tipo_doc": "NIT",
            "proceso": "MC-PR",
            "contratista": "Empresa",
            "integrado": "1201900",
        }
        direct = dict(item, referencia="001", relacion="abc", firma="904400", presupuesto="1201900")
        row = item.copy()
        match_direct([row], [direct, direct.copy()])
        self.assertEqual((row["firma"], row["integrado"]), ("904400", "1201900"))
        for candidates in (
            [],
            [dict(direct, documento="999")],
            [dict(direct, tipo_doc="CC")],
            [dict(direct, fecha="2025-12-22")],
            [direct, dict(direct, firma="200")],
            [direct, dict(direct, relacion="otro")],
        ):
            row = item.copy()
            match_direct([row], candidates)
            self.assertNotIn("firma", row)

    def test_sonda_unica(self):
        circuit = _CircuitBreaker(1, 30)
        self.assertTrue(circuit.on_failure(0))
        self.assertFalse(circuit.allow(29))
        self.assertTrue(circuit.allow(30))
        self.assertFalse(circuit.allow(30))
        circuit.on_failure(31)
        self.assertFalse(circuit.allow(32))
        self.assertTrue(circuit.allow(61))
        circuit.on_success()
        self.assertTrue(circuit.allow(61))


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app = create_app()
        self.client = app.state.socrata_client
        self.local = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://localhost")
        self.addAsyncCleanup(self.local.aclose)
        self.addAsyncCleanup(self.client.close)

    @staticmethod
    def response(data, code=200):
        return httpx.Response(code, json=data, request=httpx.Request("GET", "https://example.org"))

    async def test_conteos_invalidos(self):
        for data in ([], [{}], [{"total": "?"}], [{"total": -1}], [{"total": True}], [{"total": 1.5}]):
            with (
                patch.object(self.client._client, "get", AsyncMock(return_value=self.response(data))),
                self.assertRaises(InvalidPayload),
            ):
                await self.client.query_source_count(str(data), SOURCES["SECOP_I"], "true")

    async def test_plazo_incluye_cola_y_lectura(self):
        with (
            patch.object(self.client, "_request_semaphore", asyncio.Semaphore(0)),
            patch.object(self.client._client, "get", AsyncMock()) as get,
        ):
            with self.assertRaises(RequestBudgetExceeded):
                await self.client.soda_get("https://example.org", {}, "A", time.monotonic() + 0.03)
            get.assert_not_awaited()

        async def slow(*args, **kwargs):
            await asyncio.sleep(1)

        with patch.object(self.client._client, "get", slow), self.assertRaises(RequestBudgetExceeded):
            await self.client.soda_get("https://example.org", {}, "B", time.monotonic() + 0.03)

    async def test_salud_valida_todas_las_fuentes_y_cache(self):
        async def reply(url, **kwargs):
            return self.response([{"row_id": "1"}], 202 if "jbjy" in url else 200)

        with patch.object(self.client._client, "get", AsyncMock(side_effect=reply)) as get:
            response = await self.local.get("/healthz/upstream")
            self.assertEqual(response.status_code, 503)
            self.assertFalse(response.json()["sources"]["SECOP_II"]["ok"])
            await self.local.get("/healthz/upstream")
            self.assertEqual(get.await_count, 3)

    async def test_cero_real_parcial_y_caida(self):
        for codes in [(200, 200), (400, 200), (400, 400)]:

            async def reply(url, codes=codes, **kwargs):
                return self.response([], codes[int("jbjy" in url)])

            with patch.object(self.client._client, "get", reply):
                r = await self.local.get("/?contratista=ACME&anio=2025")
                self.assertEqual("No se encontraron coincidencias" in r.text, codes == (200, 200))
                self.assertEqual("Consulta parcial" in r.text, codes == (400, 200))
                self.assertEqual(r.status_code, 503 if codes == (400, 400) else 200)

    async def test_respuesta_corta_con_conteo(self):
        async def reply(url, **kw):
            if "count(" in kw["params"]["$select"]:
                return self.response([{"total": "55"}])
            return self.response([{"row_id": "r", "fecha": "2025-11-01T00:00:00.000"}])

        with patch.object(self.client._client, "get", reply):
            r = await self.local.get("/?contratista=ACME&total=1&anio=2025")
            self.assertIn("Conteo incompleto", r.text)
            self.assertNotIn("registros en total", r.text)
            self.assertNotIn(">Siguiente<", r.text)

    async def test_detalle_usa_portafolio_y_separa_grupo(self):
        async def reply(url, **kw):
            if "jbjy" in url:
                return self.response(
                    [
                        {
                            "proceso_de_compra": "CO1.BDOS.1",
                            "codigo_proveedor": "G1",
                            "es_grupo": "Si",
                            "proveedor_adjudicado": "Grupo",
                        }
                    ]
                )
            if "p6dx" in url:
                self.assertEqual(kw["params"]["$where"], "id_del_portafolio = 'CO1.BDOS.1'")
                return self.response([{"id_del_proceso": "CO1.REQ.2", "precio_base": "1200"}])
            if "ceth" in url:
                return self.response([{"nombre_grupo": "Grupo", "nombre_participante": "Empresa"}])
            return self.response([])

        with patch.object(self.client._client, "get", reply):
            response = await self.local.get("/detalle?contrato=CO1.PCCNTR.1")
            self.assertIn("CO1.REQ.2", response.text)
            self.assertIn("Empresa", response.text)
            self.assertIn("Sin coincidencia en Proveedores", response.text)

    async def test_indisponibilidad_del_cruce_no_inventa_cuantia(self):
        async def reply(url, **kw):
            if "f789" in url:
                return self.response([], 400)
            if "jbjy" in url:
                return self.response([])
            return self.response(
                [
                    {
                        "row_id": "a",
                        "fecha": "2025-06-05T12:15:17.021",
                        "integrado": "1201900",
                        "constancia": "25-13-14589065",
                    }
                ]
            )

        with patch.object(self.client._client, "get", reply):
            r = await self.local.get("/?contratista=ACME&anio=2025")
            self.assertEqual(r.status_code, 200)
            self.assertIn("No se pudo contrastar", r.text)
            self.assertIn("Puede ser el presupuesto", r.text)
            self.assertNotIn("Cuantía de firma", r.text)

    async def test_respuestas_invalidas_no_producen_un_cero(self):
        for data in ([{"row_id": "r", "fecha": "2025-02-31T00:00:00.001"}], {}, [{"total": 0}]):
            with patch.object(self.client._client, "get", AsyncMock(return_value=self.response(data))):
                r = await self.local.get("/?contratista=ACME&anio=2025")
                self.assertEqual(r.status_code, 503)
                self.assertNotIn("No se encontraron", r.text)

    async def test_documento_y_paginacion_conservan_modo(self):
        async def reply(url, **kw):
            params = kw["params"]
            self.assertEqual(params["$limit"], 51)
            self.assertIn("documento_proveedor = '123456'", params["$where"])
            if "jbjy" in url:
                return self.response(
                    [
                        {
                            "row_id": str(k),
                            "fecha": "2025-03-17T00:00:00.000",
                            "clave": "CO1.PCCNTR.1",
                            "portafolio": "CO1.BDOS.1",
                        }
                        for k in range(51)
                    ]
                )
            return self.response([])

        with patch.object(self.client._client, "get", reply):
            r = await self.local.get("/?contratista=123.456&modo=nit&anio=2025")
            self.assertIn("Portafolio de compra", r.text)
            self.assertIn("modo=nit&amp;page=2&amp;cursor=", r.text)
            self.assertNotIn("googletagmanager", r.text)
            self.assertIn("Consultar total", r.text)
