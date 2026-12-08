# Databricks notebook source
# MAGIC %md
# MAGIC # 00. セットアップ ― 製造業「予知保全」デモ環境の構築
# MAGIC
# MAGIC **お題:** 工場の設備（CNC・プレス機）が突発停止し、ラインが止まる。
# MAGIC センサーデータ・設備マスタ・保全記録（自由記述）がバラバラに管理されていて、
# MAGIC 「故障の予兆」を掴めない。
# MAGIC
# MAGIC このノートブックでは以下を作ります。
# MAGIC
# MAGIC | 作るもの | Databricks の機能 | ポイント |
# MAGIC |---|---|---|
# MAGIC | カタログ / スキーマ | **Unity Catalog** | 3階層 `catalog.schema.table` で全データ資産（テーブル・ファイル・モデル・関数）を一元管理 |
# MAGIC | Volume | **UC Volumes** | 構造化前の生ファイル（JSON/CSV/画像）も同じ権限モデルで管理 |
# MAGIC | 疑似データ | Spark | 50台 × 7日 × 1分間隔のセンサーデータ（約50万行）、故障前に劣化傾向を注入 |
# MAGIC
# MAGIC > 💡 **他クラウドとの違い (PSA トーク):** AWS なら S3 + Glue Data Catalog + Lake Formation、
# MAGIC > Azure なら ADLS + Purview…とストレージ・カタログ・権限が別サービスに分かれがち。
# MAGIC > Unity Catalog は **テーブル・ファイル・MLモデル・関数・ダッシュボード** を1つのガバナンス層で扱え、
# MAGIC > しかも AWS / Azure / GCP どこでも同じ操作感です。

# COMMAND ----------

dbutils.widgets.text("catalog", "mfg_demo", "Catalog")
dbutils.widgets.text("schema", "predictive_maintenance", "Schema")
dbutils.widgets.dropdown("reset", "false", ["true", "false"], "Reset raw data")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
reset = dbutils.widgets.get("reset") == "true"

volume_path = f"/Volumes/{catalog}/{schema}/raw"
print(f"catalog={catalog}, schema={schema}, volume={volume_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Unity Catalog オブジェクトの作成
# MAGIC `CREATE CATALOG` 権限がない場合は、既存カタログ名をウィジェットに指定してください。

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '製造業 予知保全デモ'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.raw COMMENT 'センサー・設備マスタ・保全記録の生ファイル置き場'")

spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# COMMAND ----------

def path_exists(p: str) -> bool:
    try:
        dbutils.fs.ls(p)
        return True
    except Exception:
        return False

if reset:
    for sub in ["sensors", "sensors_late_arrival", "machines_cdc", "maintenance_logs", "_checkpoints"]:
        dbutils.fs.rm(f"{volume_path}/{sub}", recurse=True)
    spark.sql("DROP TABLE IF EXISTS bronze_sensors")
    spark.sql("DROP TABLE IF EXISTS failure_events")
    spark.sql("DROP TABLE IF EXISTS work_orders")
    print("raw data reset done")

already_generated = path_exists(f"{volume_path}/sensors")
print("already generated:", already_generated)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. 設備マスタ & 故障イベント（正解ラベル）

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timedelta

N_MACHINES = 50
DAYS = 7
START = datetime(2026, 11, 1)

machines = spark.range(N_MACHINES).select(
    F.format_string("M-%03d", "id").alias("machine_id"),
    F.format_string("LINE-%d", (F.col("id") % 5) + 1).alias("line_id"),
    F.when(F.col("id") < 25, "TOKYO").otherwise("OSAKA").alias("plant_id"),
    F.element_at(
        F.array(F.lit("CNC-A100"), F.lit("CNC-B200"), F.lit("PRESS-X300")),
        (F.col("id") % 3 + 1).cast("int"),
    ).alias("model"),
    F.date_sub(F.lit(START.date()), ((F.col("id") * 37) % 2000).cast("int")).alias("install_date"),
    F.col("id"),
)

# 7台に1台が期間中に故障する（id % 7 == 3）
failures = (
    machines.where(F.col("id") % 7 == 3)
    .select(
        "machine_id",
        (F.lit(START) + F.make_interval(days=((F.col("id") * 13) % 5 + 2).cast("int"),
                                        hours=((F.col("id") * 7) % 24).cast("int"))).alias("failure_ts"),
        F.element_at(
            F.array(F.lit("BEARING_WEAR"), F.lit("SPINDLE_OVERHEAT"), F.lit("HYDRAULIC_LEAK")),
            (F.col("id") % 3 + 1).cast("int"),
        ).alias("failure_type"),
    )
)

if not already_generated:
    failures.write.mode("overwrite").saveAsTable("failure_events")
    spark.sql("COMMENT ON TABLE failure_events IS '設備の故障イベント（MLの正解ラベル）'")

display(spark.table("failure_events"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. センサーデータ（JSON）を Volume に出力
# MAGIC - 故障の **48時間前から** 振動・温度が徐々に上昇（＝予兆）
# MAGIC - 0.1% の確率で欠損・異常値（Lakeflow Pipelines の Expectations で弾く対象）
# MAGIC - 最終日分は `sensors_late_arrival/` に退避 → 01 で「後から届いたファイル」として投入し、Auto Loader の増分処理を体験

# COMMAND ----------

minutes = spark.range(DAYS * 24 * 60).select((F.lit(START) + F.make_interval(mins=F.col("id").cast("int"))).alias("ts"))

f = failures.select("machine_id", "failure_ts")
sensors = (
    machines.drop("id", "install_date", "model")
    .crossJoin(minutes)
    .join(f, "machine_id", "left")
    .withColumn("hours_to_failure", (F.unix_timestamp("failure_ts") - F.unix_timestamp("ts")) / 3600)
    .withColumn(
        "deg",  # 劣化度 0〜1
        F.when(F.col("hours_to_failure").between(0, 48), (48 - F.col("hours_to_failure")) / 48).otherwise(0.0),
    )
    # 故障後 6 時間は停止中（データなし）
    .where(~F.col("hours_to_failure").between(-6, 0) | F.col("hours_to_failure").isNull())
    .select(
        "machine_id", "line_id", "plant_id",
        F.date_format("ts", "yyyy-MM-dd'T'HH:mm:ss").alias("ts"),
        F.round(60 + F.randn(1) * 2.5 + 25 * F.col("deg"), 2).alias("temperature"),
        F.round(2.0 + F.randn(2) * 0.3 + 4 * F.pow("deg", 2), 3).alias("vibration"),
        F.round(100 + F.randn(3) * 3 - 10 * F.col("deg"), 2).alias("pressure"),
        F.round(1500 + F.randn(4) * 20 - 200 * F.col("deg"), 0).cast("int").alias("rpm"),
        F.round(15 + F.randn(5) * 1.0 + 5 * F.col("deg"), 2).alias("power_kw"),
    )
    # ダーティデータ注入
    .withColumn("temperature", F.when(F.rand(6) < 0.001, F.lit(None)).when(F.rand(7) < 0.0005, F.lit(-999.0)).otherwise(F.col("temperature")))
    .withColumn("machine_id", F.when(F.rand(8) < 0.0005, F.lit(None)).otherwise(F.col("machine_id")))
)

last_day = (START + timedelta(days=DAYS - 1)).strftime("%Y-%m-%d")

if not already_generated:
    (sensors.where(F.col("ts") < last_day)
        .repartition(24).write.mode("overwrite").json(f"{volume_path}/sensors"))
    (sensors.where(F.col("ts") >= last_day)
        .repartition(4).write.mode("overwrite").json(f"{volume_path}/sensors_late_arrival"))

display(dbutils.fs.ls(f"{volume_path}/sensors")[:5])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. 設備マスタの変更履歴（CDC フィード, CSV）
# MAGIC 基幹システム（ERP/MES）から出てくる変更ログを想定。ファームウェア更新や設備移設が発生する。
# MAGIC → 02 の Pipeline で **SCD Type 2** の履歴テーブルにします。

# COMMAND ----------

initial = machines.select(
    "machine_id", "line_id", "plant_id", "model",
    F.col("install_date").cast("string").alias("install_date"),
    F.lit("v1.0.0").alias("firmware_version"),
    F.lit("UPSERT").alias("operation"),
    F.lit(START - timedelta(days=1)).alias("updated_at"),
)
fw_update = initial.where(F.col("machine_id").isin("M-003", "M-010", "M-017")).select(
    *[c for c in initial.columns if c not in ("firmware_version", "updated_at")],
    F.lit("v1.1.0").alias("firmware_version"),
    F.lit(START + timedelta(days=3)).alias("updated_at"),
).select(*initial.columns)
relocation = initial.where(F.col("machine_id") == "M-020").select(
    "machine_id", F.lit("LINE-5").alias("line_id"), F.lit("OSAKA").alias("plant_id"), "model",
    "install_date", "firmware_version", "operation", F.lit(START + timedelta(days=4)).alias("updated_at"),
)
retired = initial.where(F.col("machine_id") == "M-049").select(
    *[c for c in initial.columns if c not in ("operation", "updated_at")],
    F.lit("DELETE").alias("operation"), F.lit(START + timedelta(days=5)).alias("updated_at"),
).select(*initial.columns)

if not already_generated:
    (initial.unionByName(fw_update).unionByName(relocation).unionByName(retired)
        .coalesce(1).write.mode("overwrite").option("header", True).csv(f"{volume_path}/machines_cdc"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. 保全記録（作業者の自由記述・日本語）
# MAGIC 非構造化テキストは従来 DWH では扱いづらい領域。05 で **AI Functions** を使って構造化します。

# COMMAND ----------

notes = [
    "主軸付近から異音あり。ベアリング摩耗の可能性が高い。グリスを補充して様子見。",
    "油圧ユニット下に油だまりを確認。ホース継手からの漏れ。シールテープで応急処置。",
    "主軸温度が80℃を超えアラーム停止。クーラント流量低下。フィルタ清掃で復旧。",
    "定期点検。異常なし。各部グリスアップ実施。",
    "振動センサーの値が不安定。配線の接触不良と思われる。コネクタ再接続。",
    "サーボモーターから焦げ臭。ドライバ基板交換を手配、本日は稼働停止。",
    "加工面に周期的なビビリ。主軸ベアリングのガタを確認。交換部品発注済み。",
    "非常停止ボタンの誤作動。スイッチ交換で対応完了。",
    "油圧圧力が規定値を下回る。ポンプ吸込み側のフィルタ詰まり。交換して正常化。",
    "冷却ファン停止により制御盤内温度上昇。ファン交換。",
]
technicians = ["佐藤", "鈴木", "高橋", "田中", "伊藤", "渡辺"]

logs = (
    spark.range(300)
    .select(
        F.format_string("WO-%05d", F.col("id") + 1).alias("work_order_id"),
        F.format_string("M-%03d", (F.col("id") * 17) % N_MACHINES).alias("machine_id"),
        F.when(((F.col("id") * 17) % N_MACHINES) < 25, "TOKYO").otherwise("OSAKA").alias("plant_id"),
        (F.lit(START - timedelta(days=60)) + F.make_interval(hours=(F.col("id") * 5).cast("int"))).alias("reported_at"),
        F.element_at(F.array(*[F.lit(t) for t in technicians]), (F.col("id") % len(technicians) + 1).cast("int")).alias("technician"),
        F.element_at(F.array(*[F.lit(n) for n in notes]), ((F.col("id") * 7) % len(notes) + 1).cast("int")).alias("note"),
        F.round(F.rand(9) * 300 + 30).cast("int").alias("downtime_min"),
    )
)

if not already_generated:
    logs.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{volume_path}/maintenance_logs")

display(logs.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ セットアップ完了。次は `01_ingest_autoloader` へ。
