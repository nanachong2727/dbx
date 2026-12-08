# Databricks notebook source
# MAGIC %md
# MAGIC # 05. 生成AI × SQL ― 保全記録（自由記述）の構造化と、現場向けの自然言語分析
# MAGIC
# MAGIC **製造業の課題:**
# MAGIC - 保全記録は作業者の自由記述。「ベアリング起因の停止は月に何時間？」が集計できない
# MAGIC - ベテランのノウハウが文章に埋もれていて、若手が活用できない
# MAGIC - 現場・工場長は SQL を書けない
# MAGIC
# MAGIC | 機能 | 何が嬉しいか |
# MAGIC |---|---|
# MAGIC | **AI Functions** (`ai_classify`, `ai_extract`, `ai_query` …) | SQL 1行で LLM を全行に適用。ETL の一部として生成AIを使える |
# MAGIC | **Foundation Model APIs** | Llama / Claude / GPT-OSS 等をサーバーレスで従量課金利用。データはガバナンス境界内 |
# MAGIC | **Databricks SQL (サーバーレス SQL Warehouse)** | BI ツールからも同じテーブルを高速に参照 |
# MAGIC | **AI/BI Genie** | テーブルのコメントやメタデータを活かして、日本語の質問を SQL に変換 |
# MAGIC
# MAGIC > 💡 **他クラウドとの違い:** Bedrock / Azure OpenAI / Vertex AI を使う場合、データを API に渡す
# MAGIC > アプリ側の実装と権限設計が別途必要。Databricks では **テーブルに対する SQL の延長** で LLM を呼べ、
# MAGIC > 実行権限・監査ログ・コストも Unity Catalog / システムテーブルで一元管理されます。
# MAGIC
# MAGIC ※ AI Functions の利用可否・モデル名はリージョンにより異なります。Serving 画面で利用可能なエンドポイント名を確認してください。

# COMMAND ----------

dbutils.widgets.text("catalog", "mfg_demo", "Catalog")
dbutils.widgets.text("schema", "predictive_maintenance", "Schema")
dbutils.widgets.text("llm_endpoint", "databricks-meta-llama-3-3-70b-instruct", "LLM endpoint")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
llm_endpoint = dbutils.widgets.get("llm_endpoint")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. タスク特化型 AI Functions ― プロンプト不要で分類・抽出

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   work_order_id,
# MAGIC   note,
# MAGIC   ai_classify(note, ARRAY('機械系(ベアリング・主軸)', '油圧系', '電気系', 'センサー・配線', '定期点検')) AS failure_category,
# MAGIC   ai_extract(note, ARRAY('部品', '症状', '対応内容')) AS extracted,
# MAGIC   ai_analyze_sentiment(note) AS sentiment
# MAGIC FROM work_orders
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `ai_query` ― 任意の LLM + 構造化出力（JSON スキーマ）で全件をテーブル化
# MAGIC バッチ推論として並列実行されるため、数十万行でも SQL 1本で処理できます。

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE work_orders_enriched
COMMENT '保全記録をLLMで構造化したテーブル（故障部位・原因・再発リスク）'
AS
WITH parsed AS (
  SELECT
    *,
    from_json(
      ai_query(
        '{llm_endpoint}',
        CONCAT(
          'あなたは工作機械の保全エンジニアです。次の保全記録を分析してください。\\n',
          '記録: ', note
        ),
        responseFormat => '{{
          "type": "json_schema",
          "json_schema": {{
            "name": "maintenance_analysis",
            "schema": {{
              "type": "object",
              "properties": {{
                "component":   {{"type": "string", "description": "故障部位（例: 主軸ベアリング, 油圧ホース）"}},
                "root_cause":  {{"type": "string", "description": "推定される根本原因"}},
                "is_temporary_fix": {{"type": "boolean", "description": "応急処置のみで恒久対策が未実施か"}},
                "recurrence_risk": {{"type": "string", "enum": ["HIGH", "MEDIUM", "LOW"]}}
              }},
              "required": ["component", "root_cause", "is_temporary_fix", "recurrence_risk"]
            }},
            "strict": true
          }}
        }}',
        failOnError => false
      ).result,
      'component STRING, root_cause STRING, is_temporary_fix BOOLEAN, recurrence_risk STRING'
    ) AS ai
  FROM work_orders
)
SELECT
  work_order_id, machine_id, plant_id, reported_at, technician, note, downtime_min,
  ai.component, ai.root_cause, ai.is_temporary_fix, ai.recurrence_risk
FROM parsed
""")

display(spark.table("work_orders_enriched").limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. 構造化できれば、あとは普通の SQL ― 「応急処置のまま再発リスクが高い設備」×「MLの故障リスク」

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH risky_history AS (
# MAGIC   SELECT machine_id,
# MAGIC          count_if(is_temporary_fix AND recurrence_risk = 'HIGH') AS open_risks,
# MAGIC          sum(downtime_min)                                        AS total_downtime_min,
# MAGIC          array_join(collect_set(component), ', ')                 AS components
# MAGIC   FROM work_orders_enriched
# MAGIC   GROUP BY machine_id
# MAGIC )
# MAGIC SELECT s.machine_id,
# MAGIC        round(s.failure_risk, 3) AS ml_failure_risk_24h,   -- 04 の予測結果
# MAGIC        h.open_risks, h.total_downtime_min, h.components
# MAGIC FROM failure_risk_scores s
# MAGIC LEFT JOIN risky_history h USING (machine_id)
# MAGIC ORDER BY ml_failure_risk_24h DESC, open_risks DESC
# MAGIC LIMIT 15

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. AI/BI Genie のためのメタデータ整備
# MAGIC Genie（自然言語→SQL）や Unity Catalog の検索は **テーブル・列コメント** を手掛かりにします。
# MAGIC コメントは「AI が生成した候補を人がレビューする」機能も UI にあります。
# MAGIC
# MAGIC 整備後、Genie スペースを作成して以下のような質問を試してください:
# MAGIC - 「先週、大阪工場で振動が高かった設備トップ5は？」
# MAGIC - 「応急処置のまま再発リスクが高い保全記録を設備ごとに数えて」

# COMMAND ----------

column_comments = {
    "gold_machine_hourly": {
        "vib_max": "1時間内の最大振動値 (mm/s)。4.0 を超えると要注意",
        "temp_max": "1時間内の最大温度 (℃)。75 を超えると要注意",
        "plant_id": "工場コード。TOKYO=東京工場, OSAKA=大阪工場",
    },
    "work_orders_enriched": {
        "recurrence_risk": "LLMが判定した再発リスク (HIGH/MEDIUM/LOW)",
        "is_temporary_fix": "応急処置のみで恒久対策が未実施なら true",
    },
}
for table, cols in column_comments.items():
    for col, comment in cols.items():
        try:
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT '{comment}'")
        except Exception as e:
            # パイプライン管理のテーブル（MV）はパイプライン定義側でスキーマ/コメントを指定する
            print(f"skip {table}.{col}: {type(e).__name__}")

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ 次は `06_governance_sharing` でガバナンスとパートナー（サプライヤー）へのデータ共有を見ます。
