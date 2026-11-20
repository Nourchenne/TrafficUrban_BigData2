"""Fonctions partagées entre la préparation batch et le streaming.

Les règles de transformation reprennent celles du notebook 02_preparation,
afin que les nouvelles observations du flux soient traitées exactement comme
les données d'entraînement.
"""

import json
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Schéma du CSV UCI d'origine. En streaming, le schéma doit être fourni :
# Spark ne peut pas l'inférer sur un dossier qui se remplit progressivement.
RAW_SCHEMA = StructType([
    StructField("holiday", StringType(), True),
    StructField("temp", DoubleType(), True),
    StructField("rain_1h", DoubleType(), True),
    StructField("snow_1h", DoubleType(), True),
    StructField("clouds_all", IntegerType(), True),
    StructField("weather_main", StringType(), True),
    StructField("weather_description", StringType(), True),
    StructField("date_time", TimestampType(), True),
    StructField("traffic_volume", IntegerType(), True),
])

RAW_COLUMNS = [field.name for field in RAW_SCHEMA.fields]

# Variables d'entrée attendues par les pipelines des notebooks 03 et 04.
FEATURE_COLUMNS = [
    "temp_c",
    "rain_1h",
    "snow_1h",
    "clouds_all",
    "weather_main",
    "hour",
    "day_of_week",
    "month",
    "is_weekend",
    "is_holiday",
]

CONGESTION_LABELS = ["faible", "moyen", "élevé"]


def build_features(df: DataFrame) -> DataFrame:
    """Applique les règles du notebook 02 à des lignes au format brut UCI.

    Différence volontaire avec le batch : aucune ligne n'est supprimée.
    Une observation du flux doit toujours recevoir une prédiction ; les
    valeurs invalides deviennent null et sont imputées par le pipeline
    avec les valeurs apprises sur le train.
    """
    return (
        df
        .withColumn(
            "temp",
            F.when(F.col("temp") <= 0, F.lit(None).cast("double"))
             .otherwise(F.col("temp")),
        )
        .withColumn(
            "rain_1h",
            F.when(F.col("rain_1h") > 100, F.lit(None).cast("double"))
             .otherwise(F.col("rain_1h")),
        )
        .withColumn(
            "traffic_volume",
            F.when(F.col("traffic_volume") <= 0, F.lit(None).cast("int"))
             .otherwise(F.col("traffic_volume")),
        )
        .withColumn("temp_c", F.round(F.col("temp") - F.lit(273.15), 2))
        .withColumn("hour", F.hour("date_time"))
        .withColumn("day_of_week", F.dayofweek("date_time"))
        .withColumn("month", F.month("date_time"))
        .withColumn(
            "is_weekend",
            F.when(F.dayofweek("date_time").isin([1, 7]), 1).otherwise(0),
        )
        .withColumn(
            "is_holiday",
            F.when(
                F.col("holiday").isNotNull() & (F.col("holiday") != "None"), 1
            ).otherwise(0),
        )
        .select("date_time", "traffic_volume", *FEATURE_COLUMNS)
    )


def congestion_from_volume(volume_col, seuil_1: float, seuil_2: float):
    """Niveau de congestion d'un volume, avec les seuils fixes du train."""
    return (
        F.when(volume_col.isNull(), F.lit(None).cast("string"))
         .when(volume_col <= seuil_1, F.lit("faible"))
         .when(volume_col <= seuil_2, F.lit("moyen"))
         .otherwise(F.lit("élevé"))
    )


def label_from_prediction(prediction_col):
    """Convertit la sortie du classifieur (0.0, 1.0, 2.0) en libellé."""
    return (
        F.when(prediction_col == 0.0, F.lit("faible"))
         .when(prediction_col == 1.0, F.lit("moyen"))
         .when(prediction_col == 2.0, F.lit("élevé"))
    )


def _numbers(obj):
    """Toutes les valeurs numériques d'un JSON, dans l'ordre de lecture."""
    if isinstance(obj, bool):
        return []
    if isinstance(obj, (int, float)):
        return [float(obj)]
    if isinstance(obj, dict):
        return [n for value in obj.values() for n in _numbers(value)]
    if isinstance(obj, list):
        return [n for value in obj for n in _numbers(value)]
    return []


def load_thresholds(path: Path):
    """Lit les deux seuils de congestion écrits par le notebook 04."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(data, dict) and {"seuil_1", "seuil_2"} <= data.keys():
        return float(data["seuil_1"]), float(data["seuil_2"])
    values = sorted(_numbers(data))
    if len(values) < 2:
        raise ValueError(f"Impossible de lire deux seuils dans {path} : {data}")
    return values[0], values[-1]


def load_split_cutoff(path: Path, default: str = "2017-11-01 20:00:00"):
    """Date de début du test temporel, lue dans outputs/split_info.json."""
    import pandas as pd

    path = Path(path)
    if not path.exists():
        return pd.Timestamp(default)
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        return pd.Timestamp(default)

    def score(key: str) -> int:
        key = key.lower()
        if any(word in key for word in ("cut", "coup", "split")):
            return 2
        if "test" in key and any(w in key for w in ("start", "debut", "début", "min")):
            return 2
        return 0

    dates = []
    for key, value in data.items():
        if isinstance(value, str):
            try:
                dates.append((score(key), pd.Timestamp(value)))
            except ValueError:
                continue
    best = [d for s, d in dates if s > 0]
    if best:
        return best[0]
    if len(dates) == 1:
        return dates[0][1]
    return pd.Timestamp(default)


def load_pipeline(spark, path: Path, use_jvm_loader: bool = False) -> PipelineModel:
    """Recharge un PipelineModel sauvegardé.

    Sous Windows, PipelineModel.load peut faire planter les Python workers ;
    le chargement direct par la JVM contourne le problème (voir passation).
    """
    if not (Path(path) / "metadata").exists():
        raise FileNotFoundError(
            f"Modèle introuvable : {path}\n"
            "Le dossier models/ n'est pas versionné sur GitHub. Exécuter le notebook "
            "03_regression puis 04_classification pour le recréer, ou copier le "
            "dossier models/ du membre B à la racine du projet."
        )
    path = str(path)
    if not use_jvm_loader:
        try:
            return PipelineModel.load(path)
        except Exception as error:  # noqa: BLE001
            print(f"PipelineModel.load a échoué ({type(error).__name__}), "
                  "chargement par la JVM.")
    java_model = spark._jvm.org.apache.spark.ml.PipelineModel.load(path)
    return PipelineModel._from_java(java_model)
