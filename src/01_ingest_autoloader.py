# Databricks notebook source
# MAGIC %md
# MAGIC # 01. Auto Loader によるセンサーデータの増分取り込み（Bronze）
# MAGIC
# MAGIC **製造業の課題:** 工場のゲートウェイから数分おきに大量の小さなファイルが届く。
# MAGIC 「どこまで処理したか」の管理、スキーマ変更（センサー追加）への追従、取り込み失敗時の再実行が辛い。
# MAGIC
# MAGIC | Databricks の機能 | 何が嬉しいか |
# MAGIC |---|---|
# MAGIC | **Auto Loader (`cloudFiles`)** | 新着ファイルだけを自動検出し exactly-once で取り込み。処理済み管理はチェックポイントが担う |
# MAGIC | **スキーマ推論 & 進化** | センサー項目が増えても `addNewColumns` で自動追従。型が合わない値は `_rescued_data` に退避して欠損させない |
# MAGIC | **`trigger(availableNow=True)`** | 同じコードで「バッチ的に定期実行」も「常時ストリーミング」も切替可能 |
# MAGIC | **`_metadata` 列** | 取り込み元ファイルパスを自動付与 → トレーサビリティ |
# MAGIC
# MAGIC > 💡 **他クラウドとの違い:** AWS Glue のジョブブックマーク / S3 イベント + Lambda、
# MAGIC > Azure Data Factory の増分コピーなどを組み合わせる構成に比べ、**数行のコードで増分・スキーマ進化・再実行性** が揃います。
# MAGIC > また Spark Structured Streaming ベースなので、ストリーミングとバッチでコードを分ける必要がありません（Lambda アーキテクチャ不要）。

# COMMAND ----------

dbutils.widgets.text("catalog", "mfg_demo", "Catalog")
dbutils.widgets.text("schema", "predictive_maintenance", "Schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

volume_path = f"/Volumes/{catalog}/{schema}/raw"
checkpoint = f"{volume_path}/_checkpoints/bronze_sensors"
target_table = f"{catalog}.{schema}.bronze_sensors"

# COMMAND ----------

from pyspark.sql import functions as F

def ingest_sensors():
    """Auto Loader で新着 JSON だけを Bronze テーブルへ取り込む。何度実行しても重複しない。"""
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{checkpoint}/_schema")   # 推論したスキーマの保存先
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")      # 新しい列が来たら自動追加
        .option("cloudFiles.schemaHints", "ts STRING, rpm INT")         # 推論のヒント（部分指定でOK）
        .load(f"{volume_path}/sensors")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    query = (
        stream.writeStream
        .option("checkpointLocation", checkpoint)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)     # 溜まっている分を処理して停止（ジョブ向け）。常時ストリームなら processingTime="1 minute"
        .toTable(target_table)
    )
    query.awaitTermination()
    return query.lastProgress

progress = ingest_sensors()
print("取り込み行数:", progress["numInputRows"] if progress else 0)

# COMMAND ----------

display(spark.sql(f"""
  SELECT count(*) AS rows, count(DISTINCT _source_file) AS files, min(ts) AS min_ts, max(ts) AS max_ts
  FROM {target_table}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 「後から届いたファイル」を投入して、もう一度実行してみる
# MAGIC 新しいファイルだけが処理され、既存ファイルは再処理されないことを確認します。
# MAGIC （ついでに `humidity` 列を持つファイルも混ぜて、スキーマ進化を体験）

# COMMAND ----------

late_dir = f"{volume_path}/sensors_late_arrival"
try:
    late_files = [f for f in dbutils.fs.ls(late_dir) if f.name.endswith(".json")]
except Exception:
    late_files = []

for f in late_files:
    dbutils.fs.mv(f.path, f"{volume_path}/sensors/late_{f.name}")

# 新しいセンサー（湿度）が追加されたファイル
if late_files:
    (spark.read.json(f"{volume_path}/sensors/late_*")
        .limit(1000)
        .withColumn("humidity", F.round(F.rand() * 20 + 40, 1))
        .coalesce(1).write.mode("append").json(f"{volume_path}/sensors/with_humidity"))

print(f"moved {len(late_files)} files")

# COMMAND ----------

# スキーマ進化が起きると、最初の実行は「新しい列を検出した」として意図的に停止する（安全側の設計）。
# リトライすれば新しいスキーマで続行される。ジョブではタスクのリトライ設定で吸収するのが定石。
for attempt in range(2):
    try:
        progress = ingest_sensors()
        print(f"attempt {attempt + 1}: 取り込み行数 =", progress["numInputRows"] if progress else 0)
        break
    except Exception as e:
        if "UNKNOWN_FIELD_EXCEPTION" in str(e) or "UnknownFieldException" in str(e):
            print("新しい列を検出 → スキーマを更新して再実行します")
        else:
            raise

# COMMAND ----------

display(spark.sql(f"""
  SELECT count(*) AS rows, count(DISTINCT _source_file) AS files,
         count(humidity) AS rows_with_humidity, max(ts) AS max_ts
  FROM {target_table}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Bronze 完成。次は `pipelines/sensor_pipeline.py`（Lakeflow 宣言型パイプライン）で Silver / Gold を作ります。
