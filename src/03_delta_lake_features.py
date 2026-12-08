# Databricks notebook source
# MAGIC %md
# MAGIC # 03. Delta Lake ― 保全作業指示（Work Order）テーブルで見る「レイクなのに DB のように扱える」機能
# MAGIC
# MAGIC **製造業の課題:**
# MAGIC - 保全システムから日次で差分が届くが、データレイク（ただのファイル）だと **UPDATE / MERGE ができない**
# MAGIC - 監査（ISO 9001 / IATF 16949 など）で「この時点のデータはどうだったか」を説明できない
# MAGIC - 誤って更新したデータを戻せない
# MAGIC
# MAGIC | 機能 | 製造業での使いどころ |
# MAGIC |---|---|
# MAGIC | `read_files()` | SQL だけで Volume 上の CSV を直接読む |
# MAGIC | **ACID / MERGE** | 保全システムからの差分を upsert |
# MAGIC | **Time Travel** | 監査対応：「先月末時点の作業指示一覧」を再現 |
# MAGIC | **RESTORE** | 誤更新を秒で巻き戻し |
# MAGIC | **Change Data Feed** | 変更行だけを下流（MES・BI）へ連携 |
# MAGIC | **Liquid Clustering / Predictive Optimization** | パーティション設計・OPTIMIZE 運用から解放 |
# MAGIC | **UniForm (Iceberg)** | 同じデータを Snowflake / Athena / BigQuery 等の Iceberg クライアントからも読める |
# MAGIC
# MAGIC > 💡 **他クラウドとの違い:** Delta Lake は OSS（Linux Foundation）。データは顧客自身のクラウドストレージ上に
# MAGIC > オープンフォーマット（Parquet + トランザクションログ）で置かれ、ベンダーロックインを避けられる。
# MAGIC > Redshift / Synapse 専用プール / BigQuery ネイティブストレージのように「DWH の中にデータを預ける」形と対照的。

# COMMAND ----------

dbutils.widgets.text("catalog", "mfg_demo", "Catalog")
dbutils.widgets.text("schema", "predictive_maintenance", "Schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")
volume_path = f"/Volumes/{catalog}/{schema}/raw"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `read_files()` で CSV から直接テーブル作成（Liquid Clustering + CDF + UniForm 有効）

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE work_orders
CLUSTER BY (machine_id, reported_at)
TBLPROPERTIES (
  'delta.enableChangeDataFeed' = 'true',
  'delta.columnMapping.mode' = 'name',
  'delta.enableDeletionVectors' = 'false',   -- IcebergCompatV2 の要件
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg'
)
COMMENT '保全作業指示。作業者の自由記述(note)を含む'
AS SELECT
  work_order_id, machine_id, plant_id,
  CAST(reported_at AS TIMESTAMP) AS reported_at,
  technician, note,
  CAST(downtime_min AS INT) AS downtime_min,
  'CLOSED' AS status
FROM read_files('{volume_path}/maintenance_logs', format => 'csv', header => true)
""")

display(spark.sql("SELECT * FROM work_orders ORDER BY reported_at DESC LIMIT 10"))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- バージョン履歴：誰が・いつ・どんな操作をしたかが全て残る
# MAGIC DESCRIBE HISTORY work_orders

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. MERGE ― 保全システムからの差分（新規 + ステータス更新）を upsert

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW work_order_updates AS
# MAGIC SELECT * FROM VALUES
# MAGIC   ('WO-00001', 'M-000', 'TOKYO', TIMESTAMP'2026-09-02 05:00:00', '佐藤', '主軸付近から異音あり。ベアリング交換完了。', 240, 'CLOSED'),
# MAGIC   ('WO-90001', 'M-003', 'TOKYO', TIMESTAMP'2026-11-04 08:30:00', '鈴木', '振動値上昇のアラート。点検予定。', 0, 'OPEN'),
# MAGIC   ('WO-90002', 'M-031', 'OSAKA', TIMESTAMP'2026-11-04 09:10:00', '田中', '油圧低下の警告。ポンプ点検を手配。', 0, 'OPEN')
# MAGIC AS t(work_order_id, machine_id, plant_id, reported_at, technician, note, downtime_min, status);
# MAGIC
# MAGIC MERGE INTO work_orders AS t
# MAGIC USING work_order_updates AS s
# MAGIC ON t.work_order_id = s.work_order_id
# MAGIC WHEN MATCHED AND (t.note <> s.note OR t.status <> s.status) THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Time Travel ― 監査対応「MERGE 前はどうだったか？」

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'current' AS version, count(*) AS cnt, count_if(status = 'OPEN') AS open_cnt FROM work_orders
# MAGIC UNION ALL
# MAGIC SELECT 'v0 (初期ロード時点)', count(*), count_if(status = 'OPEN') FROM work_orders VERSION AS OF 0
# MAGIC -- タイムスタンプ指定も可: FROM work_orders TIMESTAMP AS OF '2026-11-30T00:00:00'

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Change Data Feed ― 変更された行だけを取り出して下流へ
# MAGIC MES や BI への連携で「全件洗い替え」が不要になります。

# COMMAND ----------

merge_version = spark.sql(
    "SELECT max(version) AS v FROM (DESCRIBE HISTORY work_orders) WHERE operation = 'MERGE'"
).first()["v"]
display(spark.sql(f"""
  SELECT _change_type, _commit_version, work_order_id, machine_id, status, note
  FROM table_changes('work_orders', {merge_version}, {merge_version})
  ORDER BY work_order_id, _change_type
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. 誤操作 → RESTORE で巻き戻し

# COMMAND ----------

# MAGIC %sql
# MAGIC -- うっかり WHERE 句を書き忘れて全件 OPEN に…
# MAGIC UPDATE work_orders SET status = 'OPEN';
# MAGIC SELECT status, count(*) FROM work_orders GROUP BY status;

# COMMAND ----------

last_good = spark.sql("""
  SELECT max(version) AS v FROM (DESCRIBE HISTORY work_orders) WHERE operation = 'MERGE'
""").first()["v"]
spark.sql(f"RESTORE TABLE work_orders TO VERSION AS OF {last_good}")
display(spark.sql("SELECT status, count(*) AS cnt FROM work_orders GROUP BY status"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. メンテナンス系
# MAGIC - Liquid Clustering のキーは後から変更可能（パーティションの切り直し＝全件書き換えが不要）
# MAGIC - Unity Catalog マネージドテーブルなら **Predictive Optimization** が OPTIMIZE / VACUUM / ANALYZE を自動実行
# MAGIC   （`CLUSTER BY AUTO` にすればクラスタリングキーもクエリ傾向から自動選択）

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE work_orders CLUSTER BY (plant_id, machine_id);
# MAGIC OPTIMIZE work_orders;   -- Predictive Optimization 有効時は通常不要
# MAGIC DESCRIBE DETAIL work_orders;

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ 次は `04_ml_mlflow` で故障予測モデルを作ります。
