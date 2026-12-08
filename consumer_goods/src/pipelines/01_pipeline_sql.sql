-- =============================================================================
-- 01. Lakeflow 宣言型パイプラインを SQL で書く（POS / 商品マスタ / 販促 → 分析用 Gold）
-- =============================================================================
-- 消費財メーカーの課題:
--   - 小売3社から届く POS の取り込み・品質チェックを担当者が Excel / 手作業で行っている
--   - 商品マスタ（価格改定・終売）の反映漏れで、売上集計と実態がズレる
--   - SQL は書けるが Spark / Python は書けないアナリストが多い
--
-- このファイルで見せること（製造業版は Python で書いた。同じことが SQL だけでもできる）:
--   - STREAM read_files()              : Auto Loader 相当の増分取り込みを SQL で
--   - CONSTRAINT ... EXPECT            : データ品質ルール（除外 / 警告）を SQL で宣言
--   - AUTO CDC ... STORED AS SCD TYPE 1: MERGE を書かずに最新の商品マスタを維持
--   - MATERIALIZED VIEW                : 結合・集計を自動で増分リフレッシュ
--   - ${catalog} / ${schema}           : パイプラインの configuration を SQL 内で参照
--
-- 他クラウドとの違い:
--   dbt + Airflow + Great Expectations のような組み合わせを、1つのマネージドなパイプラインで実現できる。
--   Snowflake Dynamic Tables / BigQuery の Dataform と比べると、取り込み（ファイル・Kafka・CDC）から
--   品質ルール・SCD まで同じ宣言の中で書けるのが特徴。
-- =============================================================================


-- ---------------------------------------------------------------------------
-- Bronze: 小売から届いた POS CSV を増分で取り込む
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE bronze_pos
COMMENT '小売各社から届く日次POS（生データ）'
AS SELECT
  *,
  _metadata.file_path  AS _source_file,
  current_timestamp()  AS _ingested_at
FROM STREAM read_files(
  '/Volumes/${catalog}/${schema}/raw/pos/*/',
  format      => 'csv',
  header      => true,
  schemaHints => 'date DATE, units_sold INT, net_sales DOUBLE, on_hand_qty INT'
);


-- ---------------------------------------------------------------------------
-- Silver: 品質ルールを適用したクリーンな POS
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE silver_pos (
  CONSTRAINT sku_not_null      EXPECT (sku IS NOT NULL)          ON VIOLATION DROP ROW,
  CONSTRAINT store_not_null    EXPECT (store_id IS NOT NULL)     ON VIOLATION DROP ROW,
  CONSTRAINT no_returns        EXPECT (units_sold >= 0)          ON VIOLATION DROP ROW,  -- 返品は別テーブルで扱う
  CONSTRAINT price_reasonable  EXPECT (net_sales <= units_sold * 5000)                   -- 警告のみ（件数を記録）
)
COMMENT '品質チェック済みの日次POS。欠品フラグ付き'
CLUSTER BY (sku, date)
AS SELECT
  date, retailer_code, store_id, sku, units_sold, net_sales, on_hand_qty,
  (on_hand_qty = 0 AND units_sold = 0) AS is_out_of_stock   -- 在庫ゼロで売上ゼロ = 欠品（需要が観測されていない）
FROM STREAM(bronze_pos);


-- 返品データは捨てずに別テーブルへ（品質クレーム分析で使う）
CREATE OR REFRESH STREAMING TABLE silver_returns
COMMENT '返品（マイナス数量）のPOSレコード'
AS SELECT date, retailer_code, store_id, sku, units_sold AS returned_units
FROM STREAM(bronze_pos)
WHERE units_sold < 0 AND sku IS NOT NULL;


-- ---------------------------------------------------------------------------
-- 商品マスタ: CDC ログ → 最新状態（SCD Type 1）
-- ---------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE bronze_products_cdc
COMMENT '基幹システムから出力される商品マスタの変更ログ'
AS SELECT * FROM STREAM read_files(
  '/Volumes/${catalog}/${schema}/raw/products_cdc',
  format      => 'csv',
  header      => true,
  schemaHints => 'base_price DOUBLE, updated_at TIMESTAMP'
);

CREATE OR REFRESH STREAMING TABLE dim_products
COMMENT '商品マスタ（最新, SCD Type 1）。終売品は削除済み';

CREATE FLOW products_cdc_flow AS AUTO CDC INTO dim_products
FROM STREAM(bronze_products_cdc)
KEYS (sku)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY updated_at
COLUMNS * EXCEPT (operation, _rescued_data)
STORED AS SCD TYPE 1;


-- ---------------------------------------------------------------------------
-- Gold: 分析・予測・BI で共通に使う日次売上テーブル
-- ---------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_sales
COMMENT 'SKU×店舗×日の売上。商品・店舗・販促情報を結合済み。需要予測と販促効果分析の共通インプット'
CLUSTER BY (sku, date)
AS SELECT
  p.date,
  p.retailer_code,
  s.retailer_name,
  s.region,
  p.store_id,
  p.sku,
  d.product_name,
  d.category,
  d.brand,
  p.units_sold,
  p.net_sales,
  p.on_hand_qty,
  p.is_out_of_stock,
  tp.promo_id,
  tp.promo_type,
  coalesce(tp.discount_rate, 0)  AS discount_rate,
  tp.promo_id IS NOT NULL        AS on_promo
FROM silver_pos p
LEFT JOIN dim_products d
  ON p.sku = d.sku
LEFT JOIN ${catalog}.${schema}.stores s
  ON p.store_id = s.store_id
LEFT JOIN ${catalog}.${schema}.trade_promotions tp
  ON  tp.retailer_code = p.retailer_code
  AND tp.sku = p.sku
  AND p.date BETWEEN tp.start_date AND tp.end_date;


CREATE OR REFRESH MATERIALIZED VIEW gold_weekly_category_kpi
COMMENT '週次×カテゴリ×小売チェーンのKPI（売上・欠品率・販促比率）。営業・SCM 向けダッシュボード用'
AS SELECT
  date_trunc('WEEK', date)                                   AS week_start,
  category,
  retailer_name,
  sum(net_sales)                                             AS net_sales,
  sum(units_sold)                                            AS units_sold,
  round(avg(CASE WHEN is_out_of_stock THEN 1 ELSE 0 END), 4) AS oos_rate,
  round(sum(CASE WHEN on_promo THEN net_sales ELSE 0 END) / nullif(sum(net_sales), 0), 4) AS promo_sales_ratio
FROM gold_daily_sales
GROUP BY ALL;
