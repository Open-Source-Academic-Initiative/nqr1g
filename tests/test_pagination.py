import re
import unittest
from dataclasses import replace
from unittest.mock import patch

from opensai_app.config import settings
from opensai_app.search_service import SearchService
from opensai_app.socrata_client import Batch, InvalidPayload


class OrderedPortal:
    """El orden nativo de la fuente es deliberadamente distinto del textual."""

    def __init__(self):
        self.stamp = "corte-1"
        self.failed = None
        self.limits = []
        self.rows = {}
        for name in ("SECOP_I", "SECOP_II"):
            self.rows[name] = [
                {"fuente": name, "row_id": f"fila-{i}", "fecha": f"2025-03-0{3 - i // 10}T00:00:00.001"}
                for i in range(23)
            ]

    async def query_source_rows(self, name, cfg, where, limit, *, deadline, reverse):
        if name == self.failed:
            raise InvalidPayload()
        self.limits.append(limit)
        rows = self.rows[name]
        anchor = re.search(r":id ([<>]) 'fila-(\d+)'", where)
        if anchor:
            pos = int(anchor[2])
            rows = rows[:pos] if anchor[1] == ">" else rows[pos + 1 :]
        else:
            mark = re.search(r"([<>]=?) '(2025-03-0\dT[^']+)'", where)
            if mark:
                op, date = mark.groups()
                rows = [
                    r
                    for r in rows
                    if {
                        "<": r["fecha"] < date,
                        "<=": r["fecha"] <= date,
                        ">": r["fecha"] > date,
                        ">=": r["fecha"] >= date,
                    }[op]
                ]
        if reverse:
            rows = rows[::-1]
        return Batch(rows[:limit], modified=self.stamp)


class PaginationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.portal = OrderedPortal()
        self.service = SearchService(self.portal)

    async def page(self, n, cursor="", term="ACME"):
        return await self.service.execute_search(term, 2025, n, 2026, cursor=cursor)

    async def test_recorrido_completo_en_ambos_sentidos(self):
        complete = sorted(
            self.portal.rows["SECOP_I"] + self.portal.rows["SECOP_II"], key=lambda r: r["fecha"], reverse=True
        )
        for size in (1, 2, 7, 10, 23):
            with (
                self.subTest(size=size),
                patch(
                    "opensai_app.search_service.settings",
                    replace(settings, search=replace(settings.search, per_page=size)),
                ),
            ):
                self.portal.limits.clear()
                pages = [complete[k : k + size] for k in range(0, len(complete), size)]
                cursor = ""
                for number, expected in enumerate(pages, 1):
                    result = await self.page(number, cursor)
                    self.assertEqual(result.rows, expected)
                    cursor = result.following
                self.assertFalse(cursor)
                self.assertEqual(result.total, len(complete))
                for number in reversed(range(1, len(pages))):
                    result = await self.page(number, result.previous)
                    self.assertEqual(result.rows, pages[number - 1])
                self.assertFalse(result.previous)
                self.assertEqual(set(self.portal.limits), {size + 1})

    async def test_cambio_de_corte_falla_y_recuperacion(self):
        with patch(
            "opensai_app.search_service.settings",
            replace(settings, search=replace(settings.search, per_page=5)),
        ):
            cursor = (await self.page(1)).following
            self.assertEqual((await self.page(2, cursor, "OTRA")).status, 400)
            self.assertEqual((await self.page(3, cursor)).status, 400)
            self.portal.stamp = "corte-2"
            self.assertEqual((await self.page(2, cursor)).status, 409)
            self.portal.stamp = "corte-1"
            self.portal.failed = "SECOP_I"
            failed = await self.page(2, cursor)
            self.assertEqual(failed.status, 503)
            self.assertFalse(failed.following or failed.previous or failed.rows)
            self.portal.failed = None
            self.assertEqual(len((await self.page(2, cursor)).rows), 5)

    async def test_ventana_no_divisible(self):
        with patch(
            "opensai_app.search_service.settings",
            replace(settings, search=replace(settings.search, per_page=7, max_query_window=9)),
        ):
            first = await self.page(1)
            last = await self.page(2, first.following)
            self.assertEqual(len(last.rows), 2)
            self.assertTrue(last.limited_results)
            self.assertFalse(last.following)
            self.assertEqual((await self.page(1, last.previous)).rows, first.rows)
