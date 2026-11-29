import importlib
import unittest
from datetime import date

from pyspark.sql import SparkSession

job07 = importlib.import_module("07_dataset_inferencia")

TIPO = "SOCIEDAD ANONIMA CERRADA"
ESQUEMA_FEATURES = (
    "RUC long, mes_referencia string, tipo_contribuyente string, Estado string,"
    " see_afiliado int, ciiu_principal string, departamento string,"
    " ruc_correlativo long, es_prico boolean"
)


class TestDatasetInferencia(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("test-job07")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @staticmethod
    def _feat(ruc, mes, ciiu="4659", tipo=TIPO):
        return (ruc, mes, tipo, "ACTIVO", 1, ciiu, "LIMA", 5, False)

    def _correr(self):
        s = self.spark
        feats = s.createDataFrame(
            [
                self._feat(20100000001, "202603"),  # corte de entrenamiento: se ignora
                self._feat(20100000001, "202604"),
                self._feat(20100000002, "202604"),  # PRICO
                self._feat(20100000003, "202604"),  # ya SSCO al corte
                self._feat(20100000004, "202605", ciiu="9999"),  # CIIU sin train
                self._feat(20100000005, "202604", tipo="OTRO"),  # no elegible
            ],
            ESQUEMA_FEATURES,
        )
        ssco = s.createDataFrame(
            [(20100000003, date(2026, 4, 10)), (20100000004, date(2026, 6, 1))],
            "RUC long, fecha_emision date",
        )
        pricos = s.createDataFrame([(20100000002,)], "RUC long")
        # 4 RUC de train con CIIU 4659 y 1 positivo
        train = s.createDataFrame(
            [(f"x{i}", "4659", "LIMA", 5, i, int(i == 0)) for i in range(4)],
            "ruc string, ciiu_principal string, departamento string,"
            " ruc_correlativo long, fold int, label int",
        )
        return job07.construir_inferencia(feats, ssco, pricos, train, "v3")

    def test_seleccion_filtros_y_ya_ssco(self):
        out = {(r["ruc"], r["mes_referencia"]): r for r in self._correr().collect()}
        self.assertEqual(
            set(out),
            {
                ("20100000001", "202604"),
                ("20100000003", "202604"),
                ("20100000004", "202605"),
            },
        )
        self.assertEqual(out[("20100000003", "202604")]["ya_ssco"], 1)
        self.assertEqual(out[("20100000001", "202604")]["ya_ssco"], 0)
        # emitido después del corte del mes: todavía no era SSCO
        self.assertEqual(out[("20100000004", "202605")]["ya_ssco"], 0)

    def test_sin_label_split_fold(self):
        cols = set(self._correr().columns)
        self.assertFalse(cols & {"split", "fold", "label", "es_prico", "RUC"})
        self.assertTrue(
            {"ruc", "ya_ssco", "dataset_version_te", "te_ciiu", "te_ciiu_depto"} <= cols
        )

    def test_te_es_tasa_de_todo_train(self):
        out = {r["ruc"]: r for r in self._correr().collect()}
        # prevalencia 1/4; (1 + 100 * 0.25) / (4 + 100); las filas de inferencia no suman
        self.assertAlmostEqual(out["20100000001"]["te_ciiu"], 26 / 104)
        # categoría sin train: prevalencia
        self.assertAlmostEqual(out["20100000004"]["te_ciiu"], 0.25)

    def test_sin_meses_de_inferencia(self):
        feats = self.spark.createDataFrame([self._feat(1, "202603")], ESQUEMA_FEATURES)
        self.assertIsNone(job07.construir_inferencia(feats, None, None, None, "v3"))

    def test_main_sin_train_falla(self):
        # model_inputs inexistente (o sin train de la versión): error explícito, no TE en 0
        from unittest import mock

        feats = self.spark.createDataFrame([self._feat(1, "202604")], ESQUEMA_FEATURES)
        with (
            mock.patch.object(job07, "create_spark_session") as cs,
            mock.patch.object(job07, "existe", return_value=False),
        ):
            cs.return_value.read.parquet.return_value = feats
            with self.assertRaisesRegex(RuntimeError, "model_inputs sin train"):
                job07.main()


if __name__ == "__main__":
    unittest.main()
