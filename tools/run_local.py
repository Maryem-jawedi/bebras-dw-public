"""Exécute un notebook Databricks (format source .py) en local avec PySpark.

Sert à tester la logique hors Databricks :
* Unity Catalog / Volumes / Delta sont remplacés par des vues temporaires en mémoire ;
* chaque table écrite est aussi sauvegardée en Parquet dans local_out/ (rechargée aux exécutions suivantes,
  et utilisable directement dans Power BI Desktop pour avancer sans Databricks).

Usage :
    .venv/Scripts/python.exe tools/run_local.py notebooks/01_bronze_ingestion.py [notebooks/02_....py ...]
Prérequis : Java 11/17 (JAVA_HOME), pip install pyspark==3.5.3 pandas pyarrow rapidfuzz scikit-learn
"""
from __future__ import annotations

import os
import re
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
OUT_DIR = ROOT / "local_out"
OUT_DIR.mkdir(exist_ok=True)

if "JAVA_HOME" not in os.environ:
    for cand in [r"C:\Program Files\Java\jdk-11.0.17", r"C:\Program Files\Java\jdk-17"]:
        if Path(cand).exists():
            os.environ["JAVA_HOME"] = cand
            break
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

from pyspark.sql import DataFrameWriter, SparkSession  # noqa: E402

real_spark = (SparkSession.builder.master("local[4]").appName("bebras-local")
              .config("spark.sql.shuffle.partitions", "8")
              .config("spark.driver.memory", "4g")   # 1 Go par défaut : insuffisant pour enchaîner les 7 notebooks
              .config("spark.ui.enabled", "false")
              .config("spark.sql.session.timeZone", "UTC")
              .getOrCreate())
real_spark.sparkContext.setLogLevel("ERROR")


def short(name: str) -> str:
    return name.strip().strip("`").split(".")[-1]


def rewrite_sql(q: str) -> str | None:
    s = q.strip().rstrip(";")
    if not s:
        return None
    if re.match(r"(?is)^\s*(CREATE\s+(SCHEMA|DATABASE|VOLUME)|USE\s|OPTIMIZE|VACUUM|ANALYZE|COMMENT\s+ON|ALTER\s+TABLE)", s):
        return None  # sans objet en local
    s = re.sub(r"\bworkspace\.bebras\.", "", s)
    # Delta -> vues temporaires : CREATE OR REPLACE TABLE x AS ... -> CREATE OR REPLACE TEMP VIEW x AS ...
    s = re.sub(r"(?is)^CREATE\s+OR\s+REPLACE\s+TABLE\s+(\S+)\s+(USING\s+DELTA\s+)?AS", r"CREATE OR REPLACE TEMP VIEW \1 AS", s)
    return s


def persist(df, name: str):
    name = short(name)
    df = df.cache()
    df.createOrReplaceTempView(name)
    pdf = df.toPandas()
    # microsecondes : Spark 3.5 ne relit pas les timestamps en nanosecondes écrits par pandas
    pdf.to_parquet(OUT_DIR / f"{name}.parquet", index=False, coerce_timestamps="us",
                   allow_truncated_timestamps=True)
    print(f"   [local] table {name}: {len(pdf)} lignes -> local_out/{name}.parquet")


def _save_as_table(self, name, *a, **k):
    persist(self._df, name)


DataFrameWriter.saveAsTable = _save_as_table


class SparkProxy:
    def __init__(self, s):
        self._s = s

    def __getattr__(self, item):
        return getattr(self._s, item)

    def sql(self, q, *a, **k):
        s = rewrite_sql(q)
        if s is None:
            return self._s.createDataFrame([], "ok string")
        df = self._s.sql(s, *a, **k)
        m = re.match(r"(?is)^CREATE OR REPLACE TEMP VIEW (\S+) AS", s)
        if m:
            persist(self._s.table(short(m.group(1))), m.group(1))
        return df

    def table(self, name):
        return self._s.table(short(name))


spark = SparkProxy(real_spark)

# Recharger les tables produites par les exécutions précédentes
for p in OUT_DIR.glob("*.parquet"):
    real_spark.read.parquet(str(p)).createOrReplaceTempView(p.stem)


def display(obj, *a, **k):
    if hasattr(obj, "show"):
        obj.show(30, truncate=60)
    else:
        print(obj)


class _FS:
    def ls(self, path):
        return [str(p) for p in Path(path).iterdir()]


dbutils = types.SimpleNamespace(fs=_FS(), widgets=types.SimpleNamespace(get=lambda k: ""))


def run_notebook(path: Path):
    print(f"\n######## {path.name} ########")
    src = path.read_text(encoding="utf-8")
    cells = src.split("# COMMAND ----------")
    ns = {"spark": spark, "display": display, "dbutils": dbutils,
          "RAW_PATH_OVERRIDE": str(DATA_DIR).replace("\\", "/"), "__name__": "__main__"}
    for i, cell in enumerate(cells):
        body = cell.replace("# Databricks notebook source", "").strip()
        if not body:
            continue
        lines = body.splitlines()
        if lines[0].startswith("# MAGIC %md"):
            continue
        if lines[0].startswith("# MAGIC %sql"):
            sql = "\n".join(l.replace("# MAGIC", "", 1) for l in lines).replace("%sql", "", 1)
            sql = "\n".join(l for l in sql.splitlines() if not l.strip().startswith("--"))
            last = None
            for stmt in [x for x in sql.split(";") if x.strip()]:
                last = spark.sql(stmt)
            if last is not None and last.columns != ["ok"]:
                last.show(30, truncate=60)
            continue
        print(f"--- cellule {i}")
        exec(compile(body, f"{path.name}[cell {i}]", "exec"), ns)


if __name__ == "__main__":
    for nb in sys.argv[1:]:
        run_notebook(Path(nb))
