"""Control opcional sin red sobre la evidencia del 19 de diciembre de 2026."""

import json
import sys
import unittest
from decimal import Decimal
from pathlib import Path

from opensai_app.conciliation import match_direct
from opensai_app.config import DIRECT, SOURCES
from opensai_app.pagination import merge_rows
from opensai_app.socrata_client import Batch


def project(config, raw):
    # La captura omitió el documento común del filtro. Se usa una clave de prueba.
    row = {key: raw[col] for key, col in config.cols.items() if col in raw}
    return {**row, "row_id": raw["row_id"], "documento": "muestra"}


class AuditTests(unittest.TestCase):
    def test_valores_y_cobertura(self):
        integrated = [project(SOURCES["SECOP_I"], r) for r in self.data["integrado"]]
        direct = [project(DIRECT, r | self.amounts[r["row_id"]]) for r in self.data["directo"]]
        match_direct(integrated, direct)
        self.assertEqual(len(direct), 108)
        self.assertEqual(len({r["relacion"] for r in direct}), 84)
        self.assertEqual(len(integrated), 60)
        self.assertEqual(len({r["relacion"] for r in integrated}), 60)
        self.assertEqual(sum(r["integrado"] != r["firma"] for r in integrated), 23)
        for key, amount in [("presupuesto", 610496706), ("firma", 564578527), ("adiciones", 582359118)]:
            self.assertEqual(sum(Decimal(r[key]) for r in integrated), amount)

    def test_orden_del_servidor(self):
        def merged(name):
            rows = [project(SOURCES["SECOP_I"], r) for r in self.data[name]]
            return merge_rows({"SECOP_I": Batch(rows)})

        both = merged("I_serie_50") + merged("I_serie")[50:]
        self.assertEqual(len({r["row_id"] for r in both}), 100)
        self.assertEqual([r["row_id"] for r in both], [r["row_id"] for r in self.data["I_serie"]])


if __name__ == "__main__":
    path = Path(sys.argv.pop(1))
    AuditTests.data = {x["caso"]: x["datos"] for x in json.loads((path / "conciliacion.json").read_text())}
    AuditTests.amounts = {x["row_id"]: x for x in json.loads((path / "cuantias.json").read_text())["datos"]}
    unittest.main()
