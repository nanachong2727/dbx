# Databricks notebook source
# MAGIC %md
# MAGIC # 00. セットアップ ― 消費財メーカー（CPG）「需要予測と小売連携」デモ環境
# MAGIC
# MAGIC **お題:** 飲料・菓子・日用品・化粧品を製造する消費財メーカー。
# MAGIC 小売チェーン（スーパー / ドラッグストア / コンビニ）経由で販売しているが、
# MAGIC
# MAGIC - 店舗×SKU 単位の需要が読めず、**欠品（機会損失）と過剰在庫（廃棄・値引き）** が同時に起きている
# MAGIC - 売上の約2割にもなる **販促費（トレードプロモーション）** の効果が分からない
# MAGIC - 小売から届く POS データの形式がバラバラで、共有も CSV / EDI 頼み
# MAGIC - EC やSNSのレビューに品質クレームの兆候が埋もれている
# MAGIC
# MAGIC | 作るデータ | 規模 | 想定ソース |
# MAGIC |---|---|---|
# MAGIC | 商品マスタ（CDC） | 40 SKU | 基幹システム（SAP 等） |
# MAGIC | 店舗マスタ | 3チェーン × 計30店舗 | 営業システム |
# MAGIC | 日次 POS | 40 SKU × 30店舗 × 730日 ≒ 88万行 | 小売各社から CSV |
# MAGIC | 販促計画 | 約1万件 | TPM（Trade Promotion Management）システム |
# MAGIC | 商品レビュー | 1,500件（日本語・英語混在） | EC サイト / SNS |

# COMMAND ----------

dbutils.widgets.text("catalog", "cg_demo", "Catalog")
dbutils.widgets.text("schema", "demand_planning", "Schema")
dbutils.widgets.dropdown("reset", "false", ["true", "false"], "Reset raw data")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
reset = dbutils.widgets.get("reset") == "true"
volume_path = f"/Volumes/{catalog}/{schema}/raw"

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '消費財 需要予測・小売連携デモ'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.raw")
spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

def path_exists(p):
    try:
        dbutils.fs.ls(p)
        return True
    except Exception:
        return False

if reset:
    for sub in ["pos", "products_cdc", "reviews"]:
        dbutils.fs.rm(f"{volume_path}/{sub}", recurse=True)
    for t in ["stores", "trade_promotions"]:
        spark.sql(f"DROP TABLE IF EXISTS {t}")

already_generated = path_exists(f"{volume_path}/pos")
print("already generated:", already_generated)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. 商品マスタ・店舗マスタ

# COMMAND ----------

import random
from datetime import date, datetime, timedelta
from pyspark.sql import functions as F

random.seed(42)
START = date(2024, 12, 1)
DAYS = 730

CATEGORIES = {
    # category: (brand, 商品名の例, 基本価格, 年間季節性の振幅, ピーク日(年内通算日))
    "飲料":   ("サンリーフ", ["緑茶 500ml", "スポーツドリンク 500ml", "無糖炭酸水 500ml", "麦茶 2L", "微糖コーヒー 185g", "乳酸菌飲料 6本", "レモンティー 500ml", "天然水 2L", "トマトジュース 900ml", "エナジードリンク 250ml"], 150, 0.35, 205),
    "スナック": ("カリコ",   ["うすしお ポテトチップス", "コンソメ ポテトチップス", "チョコクッキー", "柿の種", "プレッツェル", "ミックスナッツ", "ビターチョコ", "グミ ぶどう", "えびせん", "ポップコーン"], 180, 0.10, 350),
    "日用品":  ("クリンネ",  ["食器用洗剤", "衣料用洗剤 詰替", "柔軟剤 詰替", "ハンドソープ", "トイレ洗剤", "キッチンペーパー", "ティッシュ 5箱", "ゴミ袋 45L", "除菌シート", "歯磨き粉"], 400, 0.05, 90),
    "化粧品":  ("ルミエ",    ["化粧水", "乳液", "日焼け止め", "クレンジング", "シャンプー", "コンディショナー", "リップクリーム", "ハンドクリーム", "ボディソープ", "洗顔フォーム"], 900, 0.20, 180),
}

products = []
i = 1
for cat, (brand, names, price, amp, peak) in CATEGORIES.items():
    for n in names:
        products.append(dict(
            sku=f"SKU-{i:04d}", product_name=f"{brand} {n}", category=cat, brand=brand,
            base_price=float(round(price * random.uniform(0.7, 1.5), -1)),
            base_demand=round(random.uniform(3, 25), 1),
            season_amp=amp if not (cat == "化粧品" and "日焼け止め" not in n) else 0.05,
            season_peak=peak, trend=round(random.uniform(-0.3, 0.5), 2),
        ))
        i += 1
products_df = spark.createDataFrame(products)

RETAILERS = [("RA", "スーパーA", 1.30, 12), ("RB", "ドラッグストアB", 1.10, 10), ("RC", "コンビニC", 1.00, 8)]
REGIONS = ["関東", "関西", "中部", "九州"]
stores = []
k = 1
for code, name, weekend, n in RETAILERS:
    for _ in range(n):
        stores.append(dict(store_id=f"ST-{k:03d}", retailer_code=code, retailer_name=name,
                           region=random.choice(REGIONS), store_scale=round(random.uniform(0.5, 2.0), 2),
                           weekend_factor=weekend))
        k += 1
stores_df = spark.createDataFrame(stores)

if not already_generated:
    stores_df.drop("store_scale", "weekend_factor").write.mode("overwrite").saveAsTable("stores")
    spark.sql("COMMENT ON TABLE stores IS '店舗マスタ（小売チェーン・地域）'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. 販促計画（TPM システムから連携済みの想定で Delta テーブルに直接作成）

# COMMAND ----------

weeks = spark.range(DAYS // 7 + 1).select(F.date_add(F.lit(START), (F.col("id") * 7).cast("int")).alias("start_date"))
retailers_df = spark.createDataFrame([(r[0],) for r in RETAILERS], "retailer_code STRING")

promos = (
    retailers_df.crossJoin(products_df.select("sku")).crossJoin(weeks)
    .where(F.rand(11) < 0.08)
    .select(
        F.concat(F.lit("PR-"), F.col("retailer_code"), F.lit("-"), F.col("sku"), F.lit("-"), F.date_format("start_date", "yyyyMMdd")).alias("promo_id"),
        "retailer_code", "sku", "start_date",
        F.date_add("start_date", 6).alias("end_date"),
        F.element_at(F.array(F.lit("値引き"), F.lit("チラシ掲載"), F.lit("エンド陳列")), (F.floor(F.rand(12) * 3) + 1).cast("int")).alias("promo_type"),
        (F.lit(0.1) + F.floor(F.rand(13) * 3) * 0.1).alias("discount_rate"),
        (F.floor(F.rand(14) * 5) * 50000 + 50000).alias("fixed_fee_jpy"),   # 小売に支払う協賛金
    )
)
if not already_generated:
    promos.write.mode("overwrite").saveAsTable("trade_promotions")
    spark.sql("COMMENT ON TABLE trade_promotions IS '販促計画（値引き率・協賛金）。TPMシステム由来'")

display(spark.table("trade_promotions").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. 日次 POS（小売各社から CSV で届く想定）
# MAGIC 需要 = 基本需要 × 店舗規模 × 曜日 × 年間季節性 × トレンド × 販促効果 + ノイズ。
# MAGIC さらに **欠品（在庫ゼロで売上ゼロ）**、返品（マイナス数量）、欠損を混ぜます。

# COMMAND ----------

dates = spark.range(DAYS).select(F.date_add(F.lit(START), F.col("id").cast("int")).alias("date"), F.col("id").alias("day_idx"))
p = spark.table("trade_promotions").select(
    "promo_id", F.col("retailer_code").alias("p_retailer"), F.col("sku").alias("p_sku"),
    "start_date", "end_date", "promo_type", "discount_rate",
)

lam = (
    F.col("base_demand") * F.col("store_scale")
    * F.when(F.dayofweek("date").isin(1, 7), F.col("weekend_factor")).otherwise(1.0)
    * (1 + F.col("season_amp") * F.cos(2 * 3.14159 * (F.dayofyear("date") - F.col("season_peak")) / 365))
    * (1 + F.col("trend") * F.col("day_idx") / DAYS)
    * F.when(F.col("promo_id").isNotNull(),
             1 + 3 * F.col("discount_rate") + F.when(F.col("promo_type") == "エンド陳列", 0.4).otherwise(0.0)).otherwise(1.0)
)

pos = (
    products_df.crossJoin(stores_df).crossJoin(dates)
    .join(p,
          on=(F.col("retailer_code") == F.col("p_retailer")) & (F.col("sku") == F.col("p_sku"))
             & F.col("date").between(F.col("start_date"), F.col("end_date")),
          how="left")
    .drop("p_retailer", "p_sku")
    .withColumn("lam", lam)
    .withColumn("is_oos", F.rand(21) < 0.015)
    .withColumn("units_sold", F.when(F.col("is_oos"), 0)
                .otherwise(F.greatest(F.lit(0), F.round(F.col("lam") + F.randn(22) * F.sqrt("lam")))).cast("int"))
    .withColumn("units_sold", F.when(F.rand(23) < 0.003, -F.lit(1)).otherwise(F.col("units_sold")))  # 返品
    .withColumn("on_hand_qty", F.when(F.col("is_oos"), 0).otherwise(F.round(F.col("lam") * (2 + F.rand(24) * 5)) + 1).cast("int"))
    .withColumn("net_sales", F.round(F.col("units_sold") * F.col("base_price") * (1 - F.coalesce(F.col("discount_rate"), F.lit(0.0)))))
    .withColumn("sku", F.when(F.rand(25) < 0.0005, F.lit(None)).otherwise(F.col("sku")))
    .select(F.date_format("date", "yyyy-MM-dd").alias("date"), "retailer_code", "store_id", "sku",
            "units_sold", "net_sales", "on_hand_qty")
)

if not already_generated:
    # 小売ごとにフォルダを分けて出力（実際は各社フォーマットが違うことが多い）
    for code, _, _, _ in RETAILERS:
        (pos.where(F.col("retailer_code") == code).repartition(12)
            .write.mode("overwrite").option("header", True).csv(f"{volume_path}/pos/{code}"))

display(dbutils.fs.ls(f"{volume_path}/pos"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. 商品マスタの変更ログ（価格改定・新商品・終売）

# COMMAND ----------

T0 = datetime(2024, 11, 30)
base_cols = ["sku", "product_name", "category", "brand", "base_price"]
init = products_df.select(*base_cols, F.lit("UPSERT").alias("operation"), F.lit(T0).alias("updated_at"))
price_up = (products_df.where(F.col("category") == "スナック")
            .select("sku", "product_name", "category", "brand", F.round(F.col("base_price") * 1.1, -1).alias("base_price"),
                    F.lit("UPSERT").alias("operation"), F.lit(datetime(2025, 10, 1)).alias("updated_at")))
renamed = (products_df.where(F.col("sku") == "SKU-0001")
           .select("sku", F.concat(F.col("product_name"), F.lit(" リニューアル")).alias("product_name"), "category", "brand", "base_price",
                   F.lit("UPSERT").alias("operation"), F.lit(datetime(2026, 3, 1)).alias("updated_at")))
discontinued = (products_df.where(F.col("sku") == "SKU-0040")
                .select(*base_cols, F.lit("DELETE").alias("operation"), F.lit(datetime(2026, 9, 1)).alias("updated_at")))

if not already_generated:
    (init.unionByName(price_up).unionByName(renamed).unionByName(discontinued)
        .coalesce(1).write.mode("overwrite").option("header", True).csv(f"{volume_path}/products_cdc"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. 商品レビュー（JSON, 日本語・英語混在）

# COMMAND ----------

REVIEW_TEMPLATES = [
    (5, "味がとても好みでリピートしています。家族にも好評です。"),
    (4, "コスパが良い。ただもう少し量が欲しい。"),
    (2, "最近パッケージが変わって開けにくくなった。改善してほしい。"),
    (1, "届いた商品の容器が破損して中身が漏れていた。品質管理を見直してほしい。"),
    (2, "近所の店でいつも売り切れていて買えない。"),
    (3, "値上がりしてから割高に感じる。"),
    (1, "いつもと味が違う気がする。ロットによって品質にばらつきがあるのでは。"),
    (5, "肌に優しく、敏感肌でも問題なく使えました。"),
    (2, "香りが強すぎて自分には合わなかった。"),
    (4, "セールのときにまとめ買いしています。"),
    (1, "The bottle cap was broken and it leaked all over my bag."),
    (5, "Great taste, I buy this every week."),
    (2, "Hard to find in stores near me, always sold out."),
]

reviews = (
    spark.range(1500)
    .select(
        F.format_string("RV-%05d", F.col("id") + 1).alias("review_id"),
        F.format_string("SKU-%04d", (F.col("id") * 7919 % 40) + 1).alias("sku"),
        F.date_add(F.lit(START), (F.col("id") * 13 % DAYS).cast("int")).cast("string").alias("review_date"),
        F.element_at(F.array(*[F.lit(f"{r}|{t}") for r, t in REVIEW_TEMPLATES]),
                     ((F.col("id") * 31) % len(REVIEW_TEMPLATES) + 1).cast("int")).alias("rt"),
        F.element_at(F.array(F.lit("EC_SITE"), F.lit("SNS"), F.lit("CALL_CENTER")), (F.col("id") % 3 + 1).cast("int")).alias("channel"),
    )
    .withColumn("rating", F.split("rt", r"\|")[0].cast("int"))
    .withColumn("review_text", F.split("rt", r"\|")[1])
    .drop("rt")
)
if not already_generated:
    reviews.coalesce(2).write.mode("overwrite").json(f"{volume_path}/reviews")

display(reviews.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ 次は `01_pipeline_sql.sql`（SQL で書く Lakeflow 宣言型パイプライン）を Pipeline として実行します。
