# Databricks notebook source
# MAGIC %md
# MAGIC # 04. 故障予測モデル ― Feature Store × MLflow × Unity Catalog
# MAGIC
# MAGIC **製造業の課題:**
# MAGIC - データサイエンティストがCSVを手元に落として分析 → 本番化できない／再現できない
# MAGIC - 学習時と推論時で特徴量の計算ロジックがズレる（Training-Serving Skew）
# MAGIC - 「未来のデータ」を使って学習してしまう（時系列のリーク）
# MAGIC
# MAGIC **予測タスク:** 各設備の直近1時間のセンサー統計から「**24時間以内に故障するか**」を二値分類。
# MAGIC
# MAGIC | 機能 | 何が嬉しいか |
# MAGIC |---|---|
# MAGIC | **Feature Engineering in UC** | 特徴量テーブルを UC で管理。**Point-in-Time Join** で時系列リークを防止 |
# MAGIC | **MLflow (マネージド)** | パラメータ・メトリクス・モデル・データ系譜を自動記録（OSS の MLflow がそのまま動く） |
# MAGIC | **Models in UC** | モデルもテーブルと同じ権限・リネージ管理。`@champion` エイリアスで本番切替 |
# MAGIC | **score_batch** | 推論時は主キーを渡すだけで、学習時と同じ特徴量を自動結合 |
# MAGIC | **Model Serving** | 同じモデルをサーバーレスの REST エンドポイントとして公開 |
# MAGIC
# MAGIC > 💡 **他クラウドとの違い:** SageMaker / Azure ML / Vertex AI は「データ基盤とは別のML基盤」で、
# MAGIC > データのコピーや権限の二重管理が発生しがち。Databricks は **データと同じ場所・同じガバナンスでMLが完結**し、
# MAGIC > 「どのテーブルから学習したモデルか」までリネージで辿れます。

# COMMAND ----------

# MAGIC %pip install -q databricks-feature-engineering
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("catalog", "mfg_demo", "Catalog")
dbutils.widgets.text("schema", "predictive_maintenance", "Schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

feature_table = f"{catalog}.{schema}.machine_hourly_features"
model_name = f"{catalog}.{schema}.failure_predictor"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. 特徴量テーブルを作成（時系列キー付き）
# MAGIC Gold テーブルからローリング特徴量（直近6時間の振動トレンドなど）を追加して登録します。

# COMMAND ----------

from pyspark.sql import functions as F, Window
from databricks.feature_engineering import FeatureEngineeringClient, FeatureLookup

fe = FeatureEngineeringClient()

w6 = Window.partitionBy("machine_id").orderBy("window_start").rowsBetween(-5, 0)
features_df = (
    spark.table("gold_machine_hourly")
    .withColumn("vib_avg_6h", F.avg("vib_avg").over(w6))
    .withColumn("temp_avg_6h", F.avg("temp_avg").over(w6))
    .withColumn("vib_trend_6h", F.col("vib_avg") - F.first("vib_avg").over(w6))   # 6時間での上昇幅
    .withColumn("temp_trend_6h", F.col("temp_avg") - F.first("temp_avg").over(w6))
    .select(
        "machine_id", "window_start",
        "temp_avg", "temp_max", "vib_avg", "vib_max", "vib_std",
        "pressure_avg", "rpm_avg", "power_avg", "machine_age_days",
        "vib_avg_6h", "temp_avg_6h", "vib_trend_6h", "temp_trend_6h",
    )
)

if not spark.catalog.tableExists(feature_table):
    fe.create_table(
        name=feature_table,
        primary_keys=["machine_id", "window_start"],
        timeseries_column="window_start",   # これが Point-in-Time Join の鍵（古いクライアントでは timeseries_columns）
        df=features_df,
        description="設備×1時間のセンサー特徴量（故障予測用）",
    )
else:
    fe.write_table(name=feature_table, df=features_df, mode="merge")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. ラベル作成 & Point-in-Time Join で学習データセット
# MAGIC ラベル側は「(設備, 時刻) と 正解」だけ持てばよく、特徴量は **その時刻以前の最新値** が自動結合されます。

# COMMAND ----------

labels = (
    spark.table("gold_machine_hourly").select("machine_id", "window_start")
    .join(spark.table("failure_events"), "machine_id", "left")
    .withColumn(
        "label",
        F.when(
            (F.col("failure_ts") > F.col("window_start"))
            & (F.col("failure_ts") <= F.col("window_start") + F.expr("INTERVAL 24 HOURS")),
            1,
        ).otherwise(0),
    )
    .select("machine_id", "window_start", "label")
)

training_set = fe.create_training_set(
    df=labels,
    feature_lookups=[
        FeatureLookup(
            table_name=feature_table,
            lookup_key="machine_id",
            timestamp_lookup_key="window_start",
        )
    ],
    label="label",
    exclude_columns=["machine_id", "window_start"],
)
train_pdf = training_set.load_df().toPandas()
print(train_pdf["label"].value_counts())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. 学習 & MLflow で自動トラッキング → Unity Catalog に登録

# COMMAND ----------

import mlflow
from mlflow.tracking import MlflowClient
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import roc_auc_score, average_precision_score, classification_report

mlflow.set_registry_uri("databricks-uc")
mlflow.sklearn.autolog(log_models=False)  # モデルは fe.log_model で特徴量メタデータ付きで記録する

X = train_pdf.drop(columns=["label"])
y = train_pdf["label"]
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.25, stratify=y, random_state=42)

with mlflow.start_run(run_name="hgb_failure_24h") as run:
    model = HistGradientBoostingClassifier(max_iter=200, learning_rate=0.05, class_weight="balanced", random_state=42)
    model.fit(X_train, y_train)

    proba = model.predict_proba(X_test)[:, 1]
    mlflow.log_metrics({
        "test_roc_auc": roc_auc_score(y_test, proba),
        "test_pr_auc": average_precision_score(y_test, proba),   # 不均衡データなので PR-AUC を重視
    })
    print(classification_report(y_test, (proba > 0.5).astype(int)))

    # 推論時に「故障確率」を返すよう pyfunc でラップ（列順も固定して Training-Serving Skew を防ぐ）
    class FailureRiskModel(mlflow.pyfunc.PythonModel):
        def __init__(self, model, feature_cols):
            self.model, self.feature_cols = model, feature_cols

        def predict(self, context, model_input):
            return self.model.predict_proba(model_input[self.feature_cols])[:, 1]

    fe.log_model(
        model=FailureRiskModel(model, list(X.columns)),
        artifact_path="model",
        flavor=mlflow.pyfunc,
        training_set=training_set,          # どの特徴量テーブルから学習したかをモデルに埋め込む
        registered_model_name=model_name,   # UC に登録（catalog.schema.model）
    )

# COMMAND ----------

client = MlflowClient()
latest = max(client.search_model_versions(f"name='{model_name}'"), key=lambda v: int(v.version))
client.set_registered_model_alias(model_name, "champion", latest.version)
print(f"{model_name} v{latest.version} を @champion に設定")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. バッチ推論 ― 主キーを渡すだけ（特徴量は自動結合）
# MAGIC 最新時刻の各設備について故障リスクをスコアリングし、保全計画用のテーブルに保存します。

# COMMAND ----------

latest_ts = spark.table(feature_table).agg(F.max("window_start")).first()[0]
to_score = spark.table(feature_table).where(F.col("window_start") == latest_ts).select("machine_id", "window_start")

predictions = fe.score_batch(
    model_uri=f"models:/{model_name}@champion",
    df=to_score,
    result_type="double",
)
(predictions
    .withColumnRenamed("prediction", "failure_risk")
    .withColumn("scored_at", F.current_timestamp())
    .write.mode("overwrite").saveAsTable("failure_risk_scores"))

display(spark.table("failure_risk_scores").orderBy(F.desc("failure_risk")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. （任意）リアルタイム推論エンドポイント
# MAGIC 下記を実行するとサーバーレスの Model Serving エンドポイントが作成されます（課金が発生するのでデモ時のみ）。
# MAGIC 特徴量を Online Feature Store に公開すれば、エンドポイントは `machine_id` だけ受け取って推論可能になります。
# MAGIC
# MAGIC ```python
# MAGIC from databricks.sdk import WorkspaceClient
# MAGIC from databricks.sdk.service.serving import EndpointCoreConfigInput, ServedEntityInput
# MAGIC
# MAGIC w = WorkspaceClient()
# MAGIC w.serving_endpoints.create_and_wait(
# MAGIC     name="failure-predictor",
# MAGIC     config=EndpointCoreConfigInput(served_entities=[
# MAGIC         ServedEntityInput(entity_name=model_name, entity_version=latest.version,
# MAGIC                           workload_size="Small", scale_to_zero_enabled=True)
# MAGIC     ]),
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC ✅ 次は `05_genai_sql` で保全記録（自由記述）を生成AIで構造化します。
