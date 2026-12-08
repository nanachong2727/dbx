# Databricks notebook source
# MAGIC %md
# MAGIC # 02. KPI を1か所で定義する（Metric Views）＋ 販促効果（トレードプロモーション ROI）分析
# MAGIC
# MAGIC **消費財メーカーの課題:**
# MAGIC - 「売上」「欠品率」の定義が、営業・SCM・経営企画で Excel やダッシュボードごとに微妙に違う
# MAGIC - 販促費は売上の約2割に上るのに、**どの販促が本当に売上を伸ばしたか（増分）** が分からない
# MAGIC
# MAGIC | 機能 | 何が嬉しいか |
# MAGIC |---|---|
# MAGIC | **UC Metric Views** | ディメンションとメジャー（KPI 計算式）を YAML で Unity Catalog に1回だけ定義。AI/BI ダッシュボード・Genie・SQL・外部 BI から同じ定義を使える |
# MAGIC | **Databricks SQL** | ウィンドウ関数・`GROUP BY ALL`・`QUALIFY` などで分析 SQL を短く書ける |
# MAGIC | **AI/BI ダッシュボード / Genie** | Metric View をそのままデータソースにでき、Genie も KPI の定義を理解して回答する |
# MAGIC
# MAGIC > 💡 **他社との違い:** Looker（LookML）・Power BI のセマンティックモデル・dbt Semantic Layer のように、
# MAGIC > 「BI ツール側」にある KPI 定義を **データ基盤（カタログ）側** に置ける。BI ツールを変えても KPI の定義が変わらず、
# MAGIC > 権限やリネージもテーブルと同じように管理される。

# COMMAND ----------

dbutils.widgets.text("catalog", "cg_demo", "Catalog")
dbutils.widgets.text("schema", "demand_planning", "Schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Metric View を作成
# MAGIC 「欠品率」「販促売上比率」のような比率の KPI も、どの粒度で集計しても正しく再計算されます
# MAGIC （事前に集計したテーブルの比率をさらに平均してしまう、よくあるミスを防げる）。

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW sales_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 0.1
source: {catalog}.{schema}.gold_daily_sales

dimensions:
  - name: date
    expr: date
  - name: month
    expr: DATE_TRUNC('MONTH', date)
  - name: category
    expr: category
  - name: brand
    expr: brand
  - name: retailer
    expr: retailer_name
  - name: region
    expr: region
  - name: promo_status
    expr: CASE WHEN on_promo THEN 'promo' ELSE 'regular' END

measures:
  - name: net_sales
    expr: SUM(net_sales)
  - name: units_sold
    expr: SUM(units_sold)
  - name: avg_selling_price
    expr: SUM(net_sales) / NULLIF(SUM(units_sold), 0)
  - name: oos_rate
    expr: AVG(CASE WHEN is_out_of_stock THEN 1.0 ELSE 0.0 END)
  - name: promo_sales_ratio
    expr: SUM(CASE WHEN on_promo THEN net_sales ELSE 0 END) / NULLIF(SUM(net_sales), 0)
  - name: active_skus
    expr: COUNT(DISTINCT sku)
$$
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 利用側は MEASURE() で呼ぶだけ。粒度を変えても KPI の定義は変わらない
# MAGIC SELECT
# MAGIC   month, category,
# MAGIC   MEASURE(net_sales)          AS net_sales,
# MAGIC   MEASURE(oos_rate)           AS oos_rate,
# MAGIC   MEASURE(promo_sales_ratio)  AS promo_sales_ratio
# MAGIC FROM sales_metrics
# MAGIC WHERE month >= DATE'2026-01-01'
# MAGIC GROUP BY ALL
# MAGIC ORDER BY month, category

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 同じ Metric View を小売チェーン×地域の粒度で
# MAGIC SELECT retailer, region, MEASURE(net_sales) AS net_sales, MEASURE(oos_rate) AS oos_rate
# MAGIC FROM sales_metrics
# MAGIC GROUP BY ALL
# MAGIC ORDER BY oos_rate DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. 販促効果分析 ― ベースライン（販促がなかった場合の販売数）と比べた増分
# MAGIC
# MAGIC 1. **ベースライン**: 同じ店舗×SKUで、販促前28日間の「販促なし・欠品なし」の日の平均販売数
# MAGIC 2. **増分数量** = 販促期間の実績 − ベースライン × 日数
# MAGIC 3. **ROI** = (増分による粗利 − 値引きコスト − 協賛金) ÷ (値引きコスト + 協賛金)
# MAGIC
# MAGIC ※ デモ用に単純化しています（実務では、他商品の売上を奪う効果や、販促後の売上の落ち込みも考慮します）。粗利率は 35% と仮定。

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE promo_effectiveness
COMMENT '販促ごとの増分売上とROI（簡易ベースライン法）'
AS
WITH daily AS (
  SELECT *,
    AVG(CASE WHEN NOT on_promo AND NOT is_out_of_stock THEN units_sold END) OVER (
      PARTITION BY store_id, sku ORDER BY date
      ROWS BETWEEN 28 PRECEDING AND 1 PRECEDING
    ) AS baseline_units
  FROM gold_daily_sales
),
promo_store AS (
  SELECT
    promo_id, retailer_code, store_id, sku, category, promo_type, discount_rate,
    SUM(units_sold)                                 AS promo_units,
    SUM(baseline_units)                             AS baseline_units,
    SUM(net_sales)                                  AS promo_net_sales,
    SUM(net_sales / (1 - discount_rate) * discount_rate) AS discount_cost
  FROM daily
  WHERE on_promo
  GROUP BY ALL
),
promo AS (
  SELECT
    ps.promo_id, ps.retailer_code, ps.sku, ps.category, ps.promo_type, ps.discount_rate,
    SUM(promo_units)                          AS promo_units,
    SUM(baseline_units)                       AS baseline_units,
    SUM(promo_units) - SUM(baseline_units)    AS incremental_units,
    SUM(promo_net_sales)                      AS promo_net_sales,
    SUM(discount_cost)                        AS discount_cost,
    ANY_VALUE(tp.fixed_fee_jpy)               AS fixed_fee_jpy,
    SUM(promo_net_sales) / NULLIF(SUM(promo_units), 0) AS unit_price
  FROM promo_store ps
  JOIN trade_promotions tp USING (promo_id)
  GROUP BY ALL
)
SELECT *,
  ROUND(incremental_units / NULLIF(baseline_units, 0), 3)                   AS uplift_ratio,
  ROUND(incremental_units * unit_price * 0.35, 0)                           AS incremental_gross_profit,
  ROUND((incremental_units * unit_price * 0.35 - discount_cost - fixed_fee_jpy)
        / NULLIF(discount_cost + fixed_fee_jpy, 0), 3)                      AS roi
FROM promo
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 販促タイプ × 値引き率ごとの効果。「深い値引きほど儲かる」とは限らないことが分かる
# MAGIC SELECT promo_type, discount_rate,
# MAGIC        count(*)                     AS promos,
# MAGIC        round(avg(uplift_ratio), 2)  AS avg_uplift,
# MAGIC        round(avg(roi), 2)           AS avg_roi,
# MAGIC        count_if(roi < 0)            AS loss_making_promos
# MAGIC FROM promo_effectiveness
# MAGIC WHERE baseline_units > 0
# MAGIC GROUP BY ALL
# MAGIC ORDER BY promo_type, discount_rate

# COMMAND ----------

# MAGIC %sql
# MAGIC -- カテゴリごとに ROI ワースト3の販促（次回の販促計画で見直す候補）
# MAGIC SELECT category, promo_id, retailer_code, sku, promo_type, discount_rate, uplift_ratio, roi
# MAGIC FROM promo_effectiveness
# MAGIC WHERE baseline_units > 0
# MAGIC QUALIFY row_number() OVER (PARTITION BY category ORDER BY roi) <= 3
# MAGIC ORDER BY category, roi

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. AI/BI で現場に届ける
# MAGIC - **AI/BI ダッシュボード**: `sales_metrics` と `promo_effectiveness` をデータソースにしてダッシュボードを作成
# MAGIC - **Genie スペース**: 同じテーブルを登録し、以下のような質問を試す
# MAGIC   - 「先月、関西のドラッグストアBで欠品率が高かったカテゴリは？」
# MAGIC   - 「ROI がマイナスの販促を販促タイプ別に数えて」
# MAGIC
# MAGIC ✅ 次は `03_demand_forecast` で SKU×店舗の需要予測を行います。
