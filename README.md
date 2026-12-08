# 製造業「予知保全」で学ぶ Databricks ― Partner Solution Architect 向けサンプル

## お題：設備の突発停止をなくしたい

| よくある課題 | このサンプルでの解決 | 使う Databricks の機能 |
|---|---|---|
| センサーデータが大量の小さなファイルで届き、取り込みが不安定 | 新しく届いたファイルだけを自動で取り込む | Auto Loader |
| 欠損・異常値がダッシュボードや ML に紛れ込む | 品質ルールを宣言して違反行を除外 | Lakeflow 宣言型パイプライン + Expectations |
| 設備マスタの変更履歴（移設・FW更新）が残らない | MERGE を書かずに SCD Type 2 を作る | AUTO CDC |
| 監査で「当時のデータ」を説明できない／誤更新を戻せない | 過去バージョンの参照と巻き戻し | Delta Lake の Time Travel / RESTORE |
| ML が PoC 止まり。学習と推論で特徴量の計算がズレる | 特徴量を UC で管理し、時点を揃えて結合（Point-in-Time Join） | Feature Engineering in UC, MLflow, Models in UC |
| 保全記録が自由記述で集計できない | SQL から LLM を呼んで構造化 | AI Functions（`ai_query`, `ai_classify`） |
| 工場ごとにテーブルを複製して権限管理している | 1つのテーブルを行・列単位で出し分け | Row Filter / Column Mask / ABAC |
| サプライヤーとのデータ連携が CSV のメール送付 | コピーせずにオープンプロトコルで共有 | Delta Sharing |
| 本番化・環境の切り替えが手作業 | コードとインフラ定義を Git でまとめて管理 | Databricks Asset Bundles |

## 構成

```
.
├── databricks.yml                     # Asset Bundle（ジョブ + パイプライン定義, dev/prod）
└── src/
    ├── 00_setup.py                    # Unity Catalog / Volume / 疑似データ生成
    ├── 01_ingest_autoloader.py        # Bronze: Auto Loader（増分取り込み・スキーマ進化）
    ├── pipelines/sensor_pipeline.py   # 02. Silver/Gold: Lakeflow 宣言型パイプライン（Expectations, AUTO CDC, MV）
    ├── 03_delta_lake_features.py      # MERGE / Time Travel / CDF / RESTORE / Liquid Clustering / UniForm
    ├── 04_ml_mlflow.py                # Feature Store + MLflow + UC モデル登録 + バッチ推論
    ├── 05_genai_sql.py                # AI Functions で保全記録を構造化、Genie 向けメタデータ整備
    └── 06_governance_sharing.py       # GRANT / Row Filter / Column Mask / System Tables / Delta Sharing
```

```
 [工場ゲートウェイ]     [ERP/MES]          [保全システム]
   JSON (1分毎)         CSV (CDC)          CSV (自由記述)
        │                   │                   │
        ▼                   ▼                   ▼
 ┌─────────────── Unity Catalog Volume（/Volumes/.../raw）───────────────┐
 └───────┬───────────────────┬───────────────────┬───────────────────────┘
   Auto Loader               │ Auto Loader         │ read_files()
        ▼                   ▼                   ▼
   bronze_sensors      dim_machines (SCD2)    work_orders ──MERGE/TimeTravel/CDF
        │ Lakeflow + Expectations │                   │
        ▼                   │                   ▼ AI Functions
   silver_sensors ──────────┤             work_orders_enriched
        ▼                   │                   │
   gold_machine_hourly ◀────┘                   │
        │      └─▶ gold_plant_daily_kpi（ダッシュボード）│
        ▼                                       │
   Feature Table ─▶ MLflow ─▶ UC Model @champion  │
        ▼                                       ▼
   failure_risk_scores ──────────────▶  「危ない設備」リスト（SQL / Genie）
        │
        └─▶ Delta Sharing ─▶ 設備メーカー（Databricks以外でも可）
```

## 実行方法

### A. Asset Bundle でまとめてデプロイ（推奨）
```bash
databricks auth login --host https://<your-workspace>
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run mfg_e2e_job -t dev
```

### B. 手動で実行
1. `src/` をワークスペースにインポートし、`00` → `01` の順にノートブックを実行
2. **Jobs & Pipelines → ETL パイプライン作成** で `src/pipelines/sensor_pipeline.py` を指定
   - サーバーレス、デフォルトのカタログ/スキーマを `mfg_demo.predictive_maintenance` に設定
   - Configuration に `catalog=mfg_demo`、`schema=predictive_maintenance` を追加して実行
3. `03` → `04` → `05` → `06` の順に実行

**前提:** Unity Catalog が有効なワークスペース、サーバーレスコンピュート（またはDBR 15.4 LTS 以降、04 は ML Runtime 推奨）。
`05` は Foundation Model APIs が使えるリージョンが必要です。`06` のシステムテーブルはメタストア管理者による有効化が必要です。

---

## PSA として押さえるべき「他クラウドとの違い」

### 1. 主要クラウドのネイティブサービスとの対応

| 領域 | Databricks | AWS | Azure | Google Cloud |
|---|---|---|---|---|
| ストレージ形式 | **Delta Lake**（OSS）+ UniForm で Iceberg 互換 | S3 + Iceberg（S3 Tables） | ADLS / OneLake（Delta） | GCS + BigLake / BigQuery ストレージ |
| カタログ・ガバナンス | **Unity Catalog**（OSS 版あり） | Glue Data Catalog + Lake Formation | Purview / OneLake カタログ | Dataplex / BigLake |
| データ取り込み・ETL | Auto Loader, **Lakeflow**（Connect / 宣言型パイプライン / Jobs） | Glue, EMR, Kinesis, Step Functions | Data Factory, Fabric Data Engineering | Dataflow, Dataproc, Dataform |
| DWH・BI | **Databricks SQL**, AI/BI ダッシュボード, Genie | Redshift, QuickSight | Synapse / Fabric Warehouse, Power BI | BigQuery, Looker |
| ML | **MLflow**, Feature Store, Model Serving | SageMaker | Azure ML | Vertex AI |
| 生成AI | Foundation Model APIs, AI Functions, Agent Bricks / Mosaic AI Agent Framework, Vector Search | Bedrock | Azure OpenAI / AI Foundry | Vertex AI (Gemini) |
| データ共有 | **Delta Sharing**（オープンプロトコル） | Data Exchange, Redshift data sharing | Fabric / Purview の共有機能 | Analytics Hub |
| OLTP | Lakebase（マネージド Postgres） | RDS / Aurora | Azure SQL / Cosmos DB | Cloud SQL / AlloyDB |

> 名称や提供状況は頻繁に変わります。顧客提案の前に各社の最新ドキュメントで確認してください。

### 2. 差別化ポイント（顧客・パートナーへの説明の軸）

1. **レイクハウス = 1つのコピー、1つのガバナンス**
   ETL・BI・ML・生成AIが同じ Delta テーブルを直接使う。ネイティブサービスを組み合わせる構成では、
   サービスの間でデータのコピーと権限の二重管理が起きやすい。→ 00, 04, 05, 06
2. **オープン（ロックインしにくい）**
   Delta Lake / Unity Catalog / MLflow / Delta Sharing / Apache Spark はすべて OSS。
   データは顧客自身のクラウドストレージに置く。UniForm を使えば Iceberg クライアントからも読める。→ 03, 06
3. **マルチクラウドで同じ体験**
   AWS・Azure・GCP で同じ API・UI・Unity Catalog を使える。M&A やグループ会社ごとにクラウドが違う製造業で効く。
4. **データとAIを同じ基盤で**
   特徴量・モデル・エンドポイント・LLM 呼び出しまでリネージと権限が繋がる（「どのデータから学習したモデルか」を説明できる）。→ 04, 05
5. **サーバーレスと自動最適化**
   サーバーレスコンピュート、Photon、Predictive Optimization、Liquid Clustering により、チューニングや運用の負荷を下げる。→ 02, 03

### 3. 「Databricks をどのクラウドで動かすか」による違い

| 観点 | AWS | Azure | GCP |
|---|---|---|---|
| 提供形態 | Databricks が提供（AWS Marketplace 経由の契約も可） | **Azure Databricks = Microsoft のファーストパーティサービス**（Azure の請求・サポートに統合） | Databricks が提供（GCP Marketplace 経由） |
| ID 連携 | IAM Identity Center / Okta など（SCIM） | **Microsoft Entra ID とネイティブに統合** | Google Cloud Identity |
| UC からストレージへのアクセス | IAM ロール（Storage Credential） | Access Connector（マネージド ID） | サービスアカウント |
| ネットワーク | PrivateLink, 顧客管理 VPC | Private Link, VNet インジェクション | Private Service Connect, 顧客管理 VPC |
| 周辺サービスとの連携例 | Kinesis, Glue カタログのフェデレーション, Redshift | Power BI, Fabric / OneLake, Event Hubs, Purview | BigQuery, Pub/Sub, Looker |

※ サーバーレス機能・Foundation Model の対応状況はクラウドとリージョンによって異なります（提案時に必ず確認）。

### 4. Partner SA の視点で使うポイント

- **競合ではなく補完として話す:** 例「Power BI はそのまま使い、裏のデータ基盤を Databricks SQL に」「SageMaker の既存資産は MLflow で一緒に管理」。
- **製造業の定番ユースケース:** 予知保全（本サンプル）、品質異常検知（画像・センサー）、需要予測、サプライチェーン可視化、デジタルツイン、IT/OT データ統合。
- **パートナーの勝ちパターン:** 本サンプルのような業界向け資産を **Brickbuilder Solutions** として作り込むと、再利用できる提案素材になる。
- **学習・認定:** Databricks Academy の Data Engineer Associate / Professional、Machine Learning Associate、Generative AI Engineer Associate と、クラウド別の Platform Architect 系認定。

---

## 拡張課題（次のステップ）

- [ ] `gold_plant_daily_kpi` を使って **AI/BI ダッシュボード** を作り、Genie スペースを公開する
- [ ] `01` を `trigger(processingTime="1 minute")` にして常時ストリーミング化 → 02 も `continuous: true` にする
- [ ] Lakeflow Connect で SAP / Salesforce / SQL Server から設備マスタや受注データを取り込む
- [ ] 保全記録を Vector Search でインデックス化し、「過去の類似トラブルと対処法」を返す RAG エージェントを作る（Agent Bricks / Agent Framework）
- [ ] Databricks Apps で現場向けの「設備リスク一覧」Web アプリを作る（Lakebase に書き戻し）
