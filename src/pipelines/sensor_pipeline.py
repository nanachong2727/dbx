# Lakeflow Spark Declarative Pipelines（旧 Delta Live Tables / DLT）
#
# 製造業の課題:
#   - 「どのテーブルがどのテーブルに依存しているか」「どの順で更新するか」を手書きのジョブで管理している
#   - 品質不良データ（欠損・異常値）が下流のダッシュボードやMLに紛れ込む
#   - 設備マスタの変更履歴（いつ・どのラインにあったか）を残せていない
#
# このファイルで見せる Databricks の機能:
#   1. 宣言型パイプライン  : 「何を作るか」だけを書けば、依存関係の解決・実行順序・リトライ・インフラ管理は自動
#   2. Expectations        : データ品質ルールをコードに埋め込み、違反行を「警告 / 除外 / 停止」。品質メトリクスは自動記録
#   3. AUTO CDC (SCD Type2): MERGE を書かずに変更履歴テーブルを作れる（順序の乱れたCDCも sequence_by で吸収）
#   4. Materialized View   : 増分リフレッシュ（Enzyme）で集計を効率的に更新
#   5. Liquid Clustering   : パーティション設計不要。cluster_by で後からでもキーを変えられる
#
# 他クラウドとの違い:
#   AWS Glue / Step Functions、Azure Data Factory、GCP Dataform 等ではオーケストレーションと
#   変換処理と品質チェック（Great Expectations 等）を別々に組み合わせることが多い。
#   Lakeflow は「変換・依存関係・品質・CDC・インフラ（サーバーレス）」を1つの宣言で表現する。
#
# 実行方法: databricks.yml の Pipeline リソースとしてデプロイ（パイプラインの configuration で catalog / schema を渡す）
# ※ `import dlt` の旧APIでも同じことが書けます（@dlt.table, @dlt.expect_or_drop, dlt.apply_changes など）

from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("catalog")
schema = spark.conf.get("schema")
volume_path = f"/Volumes/{catalog}/{schema}/raw"


# ---------------------------------------------------------------------------
# Silver: センサーデータのクレンジング
# ---------------------------------------------------------------------------
@dp.table(
    name="silver_sensors",
    comment="クレンジング済みセンサーデータ（1分粒度）。異常値は除外済み",
    cluster_by=["machine_id", "ts"],  # Liquid Clustering
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("machine_id_not_null", "machine_id IS NOT NULL")                 # 違反行を除外
@dp.expect_or_drop("temperature_in_range", "temperature BETWEEN -20 AND 200")      # センサー故障値 -999 などを除外
@dp.expect("vibration_reasonable", "vibration < 15")                                # 警告のみ（行は残す・件数は記録）
@dp.expect_or_fail("ts_parsable", "ts IS NOT NULL")                                 # 違反があればパイプライン停止
def silver_sensors():
    return (
        spark.readStream.table(f"{catalog}.{schema}.bronze_sensors")  # 01 の Auto Loader が作った Bronze をストリームで読む
        .select(
            "machine_id", "line_id", "plant_id",
            F.to_timestamp("ts").alias("ts"),
            "temperature", "vibration", "pressure", "rpm", "power_kw",
            "humidity",
        )
        .withWatermark("ts", "1 hour")
        .dropDuplicatesWithinWatermark(["machine_id", "ts"])  # ゲートウェイの再送による重複を除去
    )


# ---------------------------------------------------------------------------
# 設備マスタ: CDC フィード → SCD Type 2
# ---------------------------------------------------------------------------
@dp.temporary_view(comment="ERP/MES から出力される設備マスタの変更ログ")
def machines_cdc_feed():
    return (
        spark.readStream.format("cloudFiles")  # パイプライン内でも Auto Loader が使える
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{volume_path}/machines_cdc")
        .withColumn("updated_at", F.to_timestamp("updated_at"))
    )


dp.create_streaming_table(
    name="dim_machines",
    comment="設備マスタ（SCD Type 2: __START_AT / __END_AT で履歴を保持）",
)

dp.create_auto_cdc_flow(
    target="dim_machines",
    source="machines_cdc_feed",
    keys=["machine_id"],
    sequence_by=F.col("updated_at"),               # 到着順ではなく業務上の更新時刻で順序付け
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "_rescued_data"],
    stored_as_scd_type=2,                           # 1 にすれば最新値のみ保持
)


# ---------------------------------------------------------------------------
# Gold: 設備×1時間の特徴量（ML / BI 共通で利用）
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name="gold_machine_hourly",
    comment="設備ごと1時間単位のセンサー統計。予知保全モデルの特徴量・ダッシュボードで共用",
    cluster_by=["machine_id", "window_start"],
)
def gold_machine_hourly():
    sensors = spark.read.table("silver_sensors")
    current_machines = (
        spark.read.table("dim_machines")
        .where("__END_AT IS NULL")
        .select("machine_id", "model", "firmware_version", "install_date")
    )
    return (
        sensors.groupBy("machine_id", "line_id", "plant_id", F.window("ts", "1 hour"))
        .agg(
            F.avg("temperature").alias("temp_avg"),
            F.max("temperature").alias("temp_max"),
            F.avg("vibration").alias("vib_avg"),
            F.max("vibration").alias("vib_max"),
            F.stddev("vibration").alias("vib_std"),
            F.avg("pressure").alias("pressure_avg"),
            F.avg("rpm").alias("rpm_avg"),
            F.avg("power_kw").alias("power_avg"),
            F.count("*").alias("sample_count"),
        )
        .select(F.col("window.start").alias("window_start"), "*")
        .drop("window")
        .join(current_machines, "machine_id", "left")
        .withColumn("machine_age_days", F.datediff(F.col("window_start"), F.col("install_date")))
    )


@dp.materialized_view(
    name="gold_plant_daily_kpi",
    comment="工場・ライン別の日次KPI（稼働率の目安・異常アラート件数）。工場長向けダッシュボード用",
)
def gold_plant_daily_kpi():
    return (
        spark.read.table("gold_machine_hourly")
        .groupBy("plant_id", "line_id", F.to_date("window_start").alias("date"))
        .agg(
            F.countDistinct("machine_id").alias("active_machines"),
            # 1分×60サンプル×24時間 に対するデータ取得率 ≒ 稼働率の目安
            F.round(F.sum("sample_count") / (F.countDistinct("machine_id") * 60 * 24), 3).alias("uptime_ratio"),
            F.sum(F.when(F.col("vib_max") > 4.0, 1).otherwise(0)).alias("high_vibration_hours"),
            F.sum(F.when(F.col("temp_max") > 75, 1).otherwise(0)).alias("high_temp_hours"),
        )
    )
