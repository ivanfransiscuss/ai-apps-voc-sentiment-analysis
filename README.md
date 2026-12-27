# AI Apps Voice of Customer (VoC) & Aspect Sentiment Pipeline: Google Gemini vs ChatGPT

End-to-end **Data Engineering, GPU NLP, Statistical Analysis, and Business Intelligence** project analyzing Indonesian user feedback for **Google Gemini** (`com.google.android.apps.bard`) vs **ChatGPT** (`com.openai.chatgpt`) across **Google Play Store** and social media discussions (**X / Threads**).

---

## Business Problem & Product Questions

Mobile AI assistants compete heavily on daily reliability, reasoning accuracy, multimodal features, and subscription limits. While both apps have tens of millions of downloads, their store ratings and user complaints diverge noticeably in Indonesia (`ChatGPT ~4.80★` vs `Google Gemini ~4.58★`).

Moving beyond basic positive/negative sentiment labels, this project builds a **Voice of Customer (VoC) Intelligence Pipeline** to answer:
1. **Perception & Rating Paradox:** How well do star ratings align with actual written review sentiment, and how often do users leave paradoxical feedback (e.g., `5★` rating with severe bug complaints)?
2. **Aspect-Level Pain Points (ABSA):** Across 6 core AI product dimensions—**Accuracy & Reasoning**, **Productivity & Coding**, **Voice/Multimodal & Assistant UI**, **Performance & Bugs**, **Pricing & Usage Limits**, and **Indonesian Language Quality**—where does each product win or lose users?
3. **Behavioral & Engagement Drivers:** How do complaint length, multi-aspect complexity, and sentiment intensity drive star ratings and community helpfulness votes (`thumbsUpCount` / engagement)?
4. **Product Recommendations:** What concrete engineering and UX priorities should product teams address for Indonesian mobile users?

---

## System Architecture (3-Tier Hybrid Pipeline)

This project separates **Automated ETL Data Engineering**, **Interactive GPU NLP & Statistical Modeling**, and **BI Semantic Modeling** across three environments:

```mermaid
flowchart TD
    subgraph Sources["Multi-Source User Feedback (Indonesia)"]
        PS["Google Play Store<br/>(Newest + Most Relevant Cohorts)"]
        SM["X / Threads<br/>(Social Discussions & Comparisons)"]
    end

    subgraph Tier1["Tier 1: Local Data Engineering (.py + Prefect 3 + MongoDB)"]
        BR[("MongoDB + Parquet<br/>Bronze Layer (Raw Immutable)")]
        TR["Structural Cleaning, Spam Filtering,<br/>Deduplication & Schema Unification"]
        SV[("MongoDB + Parquet<br/>Silver Layer (Unified Clean Dataset)")]
        EX["Served Silver Bundle<br/>(silver_unified_reviews.parquet)"]
    end

    subgraph Tier2["Tier 2: Interactive NLP & Statistics (.ipynb on Google Colab T4 GPU)"]
        TXT["Interactive Linguistic Preprocessing<br/>(Indonesian Slang, AI Jargon & Emoji Signals)"]
        NLP["Hybrid Sentiment Engine<br/>(Pretrained IndoBERT GPU + AI Domain Lexicon)"]
        ABSA["Contrast-Clause ABSA<br/>(6 AI Product Aspects)"]
        STAT["Statistical Analysis Suite<br/>(Descriptive, Skewness, IQR, Chi-Square,<br/>Pearson/Spearman, Odds Ratio, Linear Regression R²)"]
        GOLD["Gold Star Schema CSV Bundle<br/>(Dim_App, Dim_Date, Dim_Aspect, Fact_Reviews, Fact_Review_Aspects)"]
    end

    subgraph Tier3["Tier 3: Business Intelligence (Power BI Desktop)"]
        PBI["Relational Star Schema + Custom DAX Measures<br/>3-Page Executive VoC Dashboard"]
    end

    PS --> BR
    SM --> BR
    BR --> TR --> SV --> EX
    EX --> TXT --> NLP --> ABSA --> STAT --> GOLD
    GOLD --> PBI
```

---

## Tech Stack

| Layer | Tools & Technologies | Purpose |
| :--- | :--- | :--- |
| **Orchestration** | `Prefect 3` (`.py` modules) | Task orchestration, retries, caching (`--reuse-bronze`), logging, and structural quality gates |
| **Database & Storage** | `MongoDB` (`PyMongo`) + `Apache Parquet` (`PyArrow`) | Local Medallion storage (`bronze` / `silver` / `gold`) inspectable in MongoDB Compass + columnar exports |
| **Data Extraction** | `google-play-scraper`, `tweet-harvest` / Social CSV Ingest | Dual-cohort Play Store extraction (`NEWEST` + `MOST_RELEVANT`) and modular X/Threads ingestion |
| **NLP & ABSA (Colab GPU)** | `Jupyter/Colab (.ipynb)`, `PyTorch`, `HuggingFace Transformers` (`IndoBERT`) | Interactive Indonesian slang normalization, batched FP16 Transformer inference, and 6-aspect clause scoring |
| **Statistical Analysis** | `SciPy`, `Scikit-Learn`, `Pandas` | Descriptive stats, Skewness, IQR outlier detection, Chi-Square (`p-value`), Pearson & Spearman correlations, Odds Ratios, and Multiple Linear Regression ($R^2$) |
| **BI & Visualization** | `Power BI Desktop`, `Power Query`, `DAX` | Multi-table Star Schema semantic model and 3-page interactive executive report |

---

## Medallion Data Model & Star Schema

### 1. Tier 1 — Structural ETL Layers (Local `.py` + MongoDB `ai_apps_voc`)
- **Bronze (`bronze_app_metadata`, `bronze_playstore_reviews`, `bronze_social_posts`):** Raw immutable payloads preserved with ingestion timestamps and cohort tags so downstream logic can be re-run without re-scraping.
- **Silver (`silver_unified_reviews`):** Structurally unified, deduplicated, commercial-spam-filtered dataset combining app reviews and social posts into one consistent schema ready for notebook exploration.

### 2. Tier 2 & 3 — Linguistic Enrichment & Gold Analytical Star Schema (Colab `.ipynb` → Power BI)
- **Dimension Tables:** `Dim_App`, `Dim_Date`, `Dim_Aspect` (6 AI product aspects), `Dim_Source`
- **Fact Tables:**
  - `Fact_Reviews` (review-level sentiment polarity, label, rating paradox flag, competitor mention flag, IQR word-count outlier flag)
  - `Fact_Review_Aspects` (clause-level aspect sentiment bridge table enabling native Power BI cross-filtering by product aspect)
  - `Fact_Statistical_Summary`, `Fact_Hypothesis_And_Drivers`, `Fact_Correlation_Matrix`, `Fact_Top_Ngrams`

---

## 6-Aspect AI Product Taxonomy (ABSA)

| Aspect Key | Product Dimension | Example Indonesian User Signals |
| :--- | :--- | :--- |
| `accuracy_reasoning` | **Accuracy, Logic & Hallucination** | *akurat, pintar, halusinasi (halu), ngaco, salah jawab, fakta, update* |
| `productivity_coding` | **Productivity, Study & Coding** | *coding, python, skripsi, tugas kuliah, kerja, rangkum, rumus* |
| `multimodal_voice_ui` | **Voice, Vision & Assistant UI** | *suara, Gemini Live, upload gambar/PDF, tampilan, Google Assistant* |
| `performance_bugs` | **App Speed, Login & Stability** | *error, bug, lemot, loading lama, force close, gagal login, server* |
| `pricing_limits` | **Pricing, Quotas & Subscriptions** | *kena limit, kuota habis, gratis, mahal, langganan Plus / Advanced* |
| `language_indonesian` | **Indonesian Language Naturalness** | *bahasa Indonesia, kaku, natural, terjemahan, gaya bahasa* |

---

## Repository Structure

```text
ai-apps-voc-sentiment-analysis/
├── flows/
│   └── etl_serve_flow.py                       # Prefect 3 ETL pipeline (Extract -> Bronze -> Silver -> Serve)
├── src/
│   ├── extract/                                # Play Store dual-cohort & modular X/Threads extractors
│   ├── transform/                              # Structural cleaning, spam filter, schema unification & QA
│   └── utils/                                  # Config, DualStorage (MongoDB + Parquet) & Gold sync helper
├── notebooks/
│   └── 01_colab_nlp_absa_and_statistics.ipynb  # Interactive NLP cleaning, IndoBERT GPU, ABSA & Statistics
├── dashboard/                                  # Power BI assets & report previews
├── tests/                                      # Pytest unit tests for ETL schema & quality rules
├── .env.example                                # Environment variable template
├── requirements.txt                            # Local Data Engineering Python dependencies
└── README.md
```

---

## Quick Start (Local ETL Setup)

```powershell
# 1. Activate virtual environment
.\.venv\Scripts\Activate.ps1

# 2. Configure environment variables (uses mongodb://localhost:27017 by default)
Copy-Item .env.example .env

# 3. Run Prefect ETL & export unified Silver dataset for Google Colab
python -m flows.etl_serve_flow --newest-count 7500 --relevant-count 3500
```

---

## Project Roadmap

- [x] **Phase 0 — Project Setup & Architecture:** Repository initialization, local MongoDB & Prefect environment verification, and Medallion + Star Schema design.
- [ ] **Phase 1 — Multi-Source Data Crawling (Bronze):** Play Store dual-cohort extraction (`Gemini` & `ChatGPT`), X/Threads social ingestion, and raw persistence in MongoDB.
- [ ] **Phase 2 — Structural ETL & Prefect Orchestration (Silver):** Schema unification, deduplication, commercial spam removal, Data Quality validation, and Parquet export.
- [ ] **Phase 3 — Interactive NLP, ABSA & Statistical Analysis (Gold on Google Colab GPU):** Linguistic slang normalization, `IndoBERT` + lexicon sentiment inference, 6-aspect Contrast-Clause ABSA, statistical hypothesis/regression analysis, and Star Schema export.
- [ ] **Phase 4 — Power BI Executive Dashboard & Insights:** Relational Star Schema modeling, custom DAX measures, 3-page comparative dashboard, and product recommendations.
