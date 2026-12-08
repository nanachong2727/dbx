# Databricks notebook source
# MAGIC %md
# MAGIC # 06. ガバナンス & データ共有 ― 工場別アクセス制御・リネージ・サプライヤーとの共有
# MAGIC
# MAGIC **製造業の課題:**
# MAGIC - 東京工場の担当者には東京のデータだけ見せたい（工場ごとにテーブルを複製しがち）
# MAGIC - 作業者氏名などの個人情報はマスクしたい
# MAGIC - 設備メーカー・部品サプライヤーと稼働データを共有したいが、CSV をメールや FTP で送っている
# MAGIC - 「このダッシュボードの数字はどこから来たのか」を説明できない
# MAGIC
# MAGIC | 機能 | 何が嬉しいか |
# MAGIC |---|---|
# MAGIC | **Row Filter / Column Mask** | 1つのテーブルのまま、ユーザーのグループに応じて行・列を出し分け |
# MAGIC | **自動リネージ** | 列レベルまで自動取得。ノートブック・ジョブ・ダッシュボード・モデルまで繋がる |
# MAGIC | **System Tables** | 監査ログ・課金・リネージ・クエリ履歴を SQL で分析できる |
# MAGIC | **Delta Sharing** | オープンプロトコルでデータをコピーせずに共有。相手が Databricks でなくても可（pandas / Power BI / Spark 等） |
# MAGIC
# MAGIC > 💡 **他クラウドとの違い:** Snowflake のデータ共有は基本的に Snowflake 同士、
# MAGIC > Redshift / BigQuery の共有も同一サービス内が中心。Delta Sharing は **オープンプロトコル** で、
# MAGIC > クラウド・リージョン・プラットフォームを越えてサプライチェーン全体と共有できるのが強み。
# MAGIC
# MAGIC ※ グループ（`plant_tokyo` など）は事前にアカウントコンソールで作成してください。存在しない場合 GRANT はスキップします。

# COMMAND ----------

dbutils.widgets.text("catalog", "mfg_demo", "Catalog")
dbutils.widgets.text("schema", "predictive_maintenance", "Schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

def try_sql(stmt: str):
    try:
        spark.sql(stmt)
        print("OK  :", stmt.strip().splitlines()[0][:100])
    except Exception as e:
        print("SKIP:", stmt.strip().splitlines()[0][:100], "->", str(e).splitlines()[0][:120])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. 権限付与（ANSI SQL の GRANT）
# MAGIC 権限はカタログ → スキーマ → テーブルへ継承されます。

# COMMAND ----------

try_sql(f"GRANT USE CATALOG ON CATALOG {catalog} TO `plant_tokyo`")
try_sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {catalog}.{schema} TO `plant_tokyo`")
try_sql(f"GRANT USE CATALOG ON CATALOG {catalog} TO `data_scientists`")
try_sql(f"GRANT USE SCHEMA, SELECT, CREATE TABLE, CREATE MODEL ON SCHEMA {catalog}.{schema} TO `data_scientists`")
try_sql(f"GRANT EXECUTE ON MODEL {catalog}.{schema}.failure_predictor TO `plant_tokyo`")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Row Filter ― 工場ごとに見える行を制限
# MAGIC フィルタは SQL UDF。UC の関数として管理されるので、複数テーブルで再利用できます。

# COMMAND ----------

me = spark.sql("SELECT current_user()").first()[0]   # デモ実行者自身は全件見えるようにしておく

spark.sql(f"""
CREATE OR REPLACE FUNCTION plant_row_filter(plant_id STRING)
COMMENT '工場別の行レベルアクセス制御'
RETURN
  is_account_group_member('admins')                                   -- 管理者は全件
  OR is_account_group_member('data_scientists')                       -- 分析者は全件
  OR (plant_id = 'TOKYO' AND is_account_group_member('plant_tokyo'))
  OR (plant_id = 'OSAKA' AND is_account_group_member('plant_osaka'))
  OR current_user() = '{me}'
""")
spark.sql("ALTER TABLE work_orders SET ROW FILTER plant_row_filter ON (plant_id)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Column Mask ― 作業者氏名をマスク

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION mask_technician(technician STRING)
# MAGIC RETURN CASE
# MAGIC   WHEN is_account_group_member('hr') OR is_account_group_member('admins') THEN technician
# MAGIC   ELSE concat(left(technician, 1), '**')
# MAGIC END;
# MAGIC
# MAGIC ALTER TABLE work_orders ALTER COLUMN technician SET MASK mask_technician;
# MAGIC
# MAGIC SELECT work_order_id, plant_id, technician, note FROM work_orders LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC > 💡 大規模環境では **ABAC（属性ベースアクセス制御）**: 列に `pii` などの **タグ** を付け、
# MAGIC > 「`pii` タグの列はマスク」というポリシーをカタログ単位で一括適用する方式も使えます（テーブルごとの設定が不要）。

# COMMAND ----------

try_sql("ALTER TABLE work_orders ALTER COLUMN technician SET TAGS ('pii' = 'name')")
try_sql("ALTER TABLE work_orders SET TAGS ('domain' = 'maintenance', 'sensitivity' = 'internal')")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. リネージ & 監査 ― System Tables を SQL で
# MAGIC UI では Catalog Explorer の「Lineage」タブでグラフ表示されます。
# MAGIC ※ システムテーブルはメタストア管理者が `system.access` 等のスキーマを有効化しておく必要があります。

# COMMAND ----------

# MAGIC %sql
# MAGIC -- failure_risk_scores（ML の予測結果）はどこから来たのか？
# MAGIC SELECT source_table_full_name, target_table_full_name, entity_type, max(event_time) AS last_seen
# MAGIC FROM system.access.table_lineage
# MAGIC WHERE target_table_catalog = current_catalog() AND target_table_schema = current_schema()
# MAGIC GROUP BY ALL
# MAGIC ORDER BY last_seen DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- このデモのコスト（DBU）を製品別に
# MAGIC SELECT usage_date, billing_origin_product, sku_name, round(sum(usage_quantity), 2) AS dbus
# MAGIC FROM system.billing.usage
# MAGIC WHERE usage_date >= current_date() - INTERVAL 7 DAYS
# MAGIC   AND identity_metadata.run_as = current_user()
# MAGIC GROUP BY ALL
# MAGIC ORDER BY usage_date DESC, dbus DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Delta Sharing ― 設備メーカー（サプライヤー）と稼働データを共有
# MAGIC シナリオ: 設備メーカーに **自社製設備の稼働データだけ** を共有し、故障解析・保守提案に役立ててもらう。
# MAGIC - データはコピーされず、受信側は常に最新データを参照
# MAGIC - 受信者が Databricks を使っていれば UC 経由で即利用、そうでなければ認証ファイルで pandas / Power BI / Spark から参照
# MAGIC - 共有は監査ログに記録され、いつでも取り消し可能

# COMMAND ----------

# 共有用ビュー（作業者氏名などは含めず、特定機種だけに絞る）
spark.sql("""
CREATE OR REPLACE VIEW shared_cnc_a100_health
COMMENT '設備メーカー向け: CNC-A100 の時間別稼働データ（匿名化済み）'
AS SELECT sha2(machine_id, 256) AS machine_key, window_start, model, firmware_version,
          temp_avg, temp_max, vib_avg, vib_max, rpm_avg, power_avg
   FROM gold_machine_hourly
   WHERE model = 'CNC-A100'
""")

try_sql("CREATE SHARE IF NOT EXISTS cnc_vendor_share COMMENT '設備メーカー向け稼働データ'")
try_sql(f"ALTER SHARE cnc_vendor_share ADD VIEW {catalog}.{schema}.shared_cnc_a100_health")

# 受信者の作成（オープン共有＝相手が Databricks 以外の場合。相手が Databricks なら USING ID '<sharing identifier>'）
try_sql("CREATE RECIPIENT IF NOT EXISTS cnc_vendor_corp COMMENT '設備メーカー（デモ）'")
try_sql("GRANT SELECT ON SHARE cnc_vendor_share TO RECIPIENT cnc_vendor_corp")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW ALL IN SHARE cnc_vendor_share

# COMMAND ----------

# MAGIC %md
# MAGIC ### 受信側（設備メーカー）のコード例 ― Databricks 不要
# MAGIC ```python
# MAGIC # pip install delta-sharing
# MAGIC import delta_sharing
# MAGIC profile = "config.share"   # 共有元から受け取った認証ファイル
# MAGIC df = delta_sharing.load_as_pandas(f"{profile}#cnc_vendor_share.predictive_maintenance.shared_cnc_a100_health")
# MAGIC ```
# MAGIC
# MAGIC ✅ 以上でデモ終了。`databricks.yml` を使えば、ここまでの一連の処理を **Databricks Asset Bundles** でジョブとして CI/CD できます。
