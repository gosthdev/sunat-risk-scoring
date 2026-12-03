"""Cortes por versión del dataset (mes de la foto del Padrón + fecha de corte)."""

import unittest

from dataset_versions import (
    VERSION_CORTES,
    cortes_inferencia,
    cortes_solo_inferencia,
    fecha_de_version,
    mes_de_version,
    parse_cortes,
)


class TestDatasetVersions(unittest.TestCase):
    def test_sin_valor_usa_todas_las_versiones(self):
        esperado = list(VERSION_CORTES.values())
        self.assertEqual(parse_cortes(""), esperado)
        self.assertEqual(parse_cortes("todas"), esperado)
        self.assertEqual(
            esperado,
            [
                ("202506", "2025-06-30"),
                ("202512", "2025-12-31"),
                ("202603", "2026-03-31"),
            ],
        )

    def test_lista_configurable(self):
        self.assertEqual(
            parse_cortes("202503:2025-03-31, 202509:2025-09-30"),
            [("202503", "2025-03-31"), ("202509", "2025-09-30")],
        )

    def test_corte_mal_formado_falla(self):
        for malo in ("2025:2025-06-30", "202513:2025-06-30", "202506:30-06-2025"):
            with self.assertRaises(ValueError):
                parse_cortes(malo)

    def test_cortes_inferencia_solo_meses_nuevos(self):
        self.assertEqual(
            cortes_inferencia(["202601", "202603", "202604", 202602, "202604"]),
            [("202604", "2026-04-30")],
        )
        self.assertEqual(cortes_inferencia(["202602"]), [])
        self.assertEqual(cortes_inferencia(["202702"]), [("202702", "2027-02-28")])

    def test_cortes_solo_inferencia(self):
        self.assertEqual(
            cortes_solo_inferencia("padron_ruc=2026-04"), "202604:2026-04-30"
        )
        self.assertEqual(
            cortes_solo_inferencia("padron_ruc=2026-04,2026-05"),
            "202604:2026-04-30,202605:2026-05-31",
        )
        # Cualquier otra cosa recalcula gold entero.
        for pending in (
            "",
            "padron_ruc=FULL",
            "padron_ruc=2026-03",
            "padron_ruc=2026-03,2026-04",
            "padron_ruc=2026-04 ordenes_compra=2026-04",
            "padron_ruc=2026-04;see=2026-04",
        ):
            self.assertEqual(cortes_solo_inferencia(pending), "", pending)

    def test_mes_de_version(self):
        self.assertEqual(mes_de_version("v1"), "202506")
        self.assertEqual(mes_de_version("v2"), "202512")
        self.assertEqual(mes_de_version("v3"), "202603")
        self.assertEqual(fecha_de_version("v3"), "2026-03-31")
        with self.assertRaises(ValueError):
            mes_de_version("v9")
        with self.assertRaises(ValueError):
            fecha_de_version("v9")


if __name__ == "__main__":
    unittest.main()
