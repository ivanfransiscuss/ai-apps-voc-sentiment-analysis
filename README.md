# AI Apps Voice of Customer (VoC) & Aspect Sentiment Pipeline: Google Gemini vs ChatGPT

End-to-end **Data Engineering, GPU NLP, Statistical Analysis, and Business Intelligence** project analyzing Indonesian user feedback for **Google Gemini** (`com.google.android.apps.bard`) vs **ChatGPT** (`com.openai.chatgpt`) across **Google Play Store** and **X (Twitter)**.

---

## Business Problem & Product Questions

Mobile AI assistants compete heavily on daily reliability, reasoning accuracy, multimodal features, and subscription limits. While both apps have tens of millions of downloads, their store ratings and user complaints diverge noticeably in Indonesia (`ChatGPT ~4.80★` vs `Google Gemini ~4.58★`).

Moving beyond basic positive/negative sentiment labels, this project builds a **Voice of Customer (VoC) Intelligence Pipeline** to answer:
1. **Perception & Rating Paradox:** How well do star ratings align with actual written review sentiment, and how often do users leave paradoxical feedback (e.g., `5★` rating with severe bug complaints)?
2. **Aspect-Level Pain Points (ABSA):** Across 6 core AI product dimensions—**Accuracy & Reasoning**, **Productivity & Coding**, **Voice/Multimodal & Assistant UI**, **Performance & Bugs**, **Pricing & Usage Limits**, and **Indonesian Language Quality**—where does each product win or lose users?
3. **Behavioral & Engagement Drivers:** How do complaint length, multi-aspect complexity, and sentiment intensity drive star ratings and community helpfulness votes (`thumbsUpCount`)?
4. **Product Recommendations:** What concrete engineering and UX priorities should product teams address for Indonesian mobile users?

---

## System Architecture (3-Tier Hybrid Pipeline)

This project separates **ETL Data Engineering**, **GPU Deep Learning & Statistics**, and **BI Data Modeling** across the exact environments used in modern analytics teams:

```mermaid
flowchart TD
    subgraph Sources["Multi-Source User Feedback (Indonesia)"]
        PS["Google Play Store<br/>(Newest + Most Relevant Cohorts)"]
        XT["X / Twitter<br/>(Modular Social Stream / CSV Drop-in)"]
    end

    subgraph Tier1["Tier 1: Local Data Engineering (Python 3.13 + Prefect 3 + MongoDB)"]
        BR[("MongoDB + Parquet<br/>Bronze Layer (Raw Immutable)")]
        TR["Unified Cleaning, Slang Normalization,<br/>Deduplication & Quality Gate"]
        SV[("MongoDB + Parquet<br/>Silver Layer (28-Col Unified Schema)")]
        EX["Colab Serve Bundle<br/>(silver_unified_reviews.parquet + Manifest)"]
    end

    subgraph Tier2["Tier 2: NLP & Statistical Enrichment (Google Colab T4 GPU)"]
        NLP["Hybrid Sentiment Engine<br/>(Pretrained IndoBERT GPU + AI Domain Lexicon)"]
        ABSA["Contrast-Clause ABSA<br/>(6 AI Product Aspects)"]
        STAT["Statistical Analysis Suite<br/>(Descriptive, Skewness, IQR, Chi-Square,<br/>Pearson/Spearman, Odds Ratio, Linear Regression R²)"]
        GOLD["Gold Star Schema CSV Bundle<br/>(Dim_App, Dim_Date, Dim_Aspect, Fact_Reviews, Fact_Review_Aspects)"]
    end

    subgraph Tier3["Tier 3: Business Intelligence (Power BI Desktop)"]
        PBI["Relational Star Schema + Custom DAX Measures<br/>3-Page Executive VoC Dashboard"]
    end

    PS --> BR
    XT --> BR
    BR --> TR --> SV --> EX
    EX --> NLP --> ABSA --> STAT --> GOLD
    GOLD --> PBI
```

---

## Tech Stack

| Layer | Tools & Technologies | Purpose |
| :--- | :--- | :--- |
| **Orchestration** | `Prefect 3` | Task orchestration, retries, caching (`--reuse-bronze`), logging, and quality gates |
| **Database & Storage** | `MongoDB` (`PyMongo`) + `Apache Parquet` (`PyArrow`) | Local Medallion storage (`bronze` / `silver` / `gold`) inspectable in MongoDB Compass + fast columnar exports |
| **Data Extraction** | `google-play-scraper`, `tweet-harvest` (Node.js) | Dual-cohort Play Store extraction (`NEWEST` + `MOST_RELEVANT`) and modular X/Twitter ingestion |
| **NLP & ABSA (Colab GPU)** | `PyTorch`, `HuggingFace Transformers` (`IndoBERT`), Regex Contrast-Clause Parser | Batched FP16 Transformer sentiment inference blended with AI-jargon lexicon & 6-aspect clause scoring |
| **Statistical Analysis** | `SciPy`, `Scikit-Learn`, `Pandas` | Descriptive stats, Skewness, IQR outlier detection, Chi-Square (`p-value`), Pearson & Spearman correlations, Odds Ratios, and Multiple Linear Regression ($R^2$) |
| **BI & Visualization** | `Power BI Desktop`, `Power Query`, `DAX` | Multi-table Star Schema semantic model and 3-page interactive executive report |

---

## Medallion Data Model & Star Schema

### 1. Local ETL Layers (MongoDB `ai_apps_voc`)
- **Bronze (`bronze_app_metadata`, `bronze_playstore_reviews`, `bronze_twitter_posts`):** Raw immutable payloads preserved with ingestion timestamps and cohort tags so downstream logic can be re-run without re-scraping.
- **Silver (`silver_unified_reviews`):** Deduplicated, standardized 28-column dataset featuring **dual text representations**—contextual sentence text (`text_for_transformer`) for IndoBERT tokenization and slang-normalized tokens (`text_clean_norm`) for Indonesian ABSA & n-gram mining—plus automated Data Quality manifest validation.

### 2. Gold Analytical Star Schema (Served from Google Colab to Power BI)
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
├── docs/
│   └── EXECUTION_BLUEPRINT.md              # Full granular architecture, schema, stats & DAX spec
├── flows/
│   └── etl_serve_flow.py                   # Prefect 3 ETL pipeline (Extract -> Bronze -> Silver -> Serve)
├── src/
│   ├── extract/                            # Play Store dual-cohort & modular X/Twitter extractors
│   ├── transform/                          # Dual text normalizer, schema unifier & quality gates
│   └── utils/                              # Config, DualStorage (MongoDB + Parquet) & Gold sync helper
├── notebooks/
│   └── 01_colab_nlp_absa_and_statistics.ipynb  # Google Colab T4 GPU NLP, ABSA & Statistical Suite
├── dashboard/                              # Power BI assets & report previews
├── tests/                                  # Pytest unit tests for text cleaning, schema & quality rules
├── .env.example                            # Environment variable template
├── requirements.txt                        # Local Data Engineering Python dependencies
└── README.md
```

> For the complete micro-level engineering specification—including exact column contracts, regex normalization rules, statistical formulas, Star Schema relationships, and verbatim Power BI DAX measures—see **[docs/EXECUTION_BLUEPRINT.md](docs/EXECUTION_BLUEPRINT.md)**.

---

## Quick Start (Local Tier 1 Setup)

```powershell
# 1. Activate virtual environment
.\.venv\Scripts\Activate.ps1

# 2. Configure environment variables (uses mongodb://localhost:27017 by default)
Copy-Item .env.example .env

# 3. (After Milestone 2 implementation) Run Prefect ETL & export Silver bundle for Google Colab
python -m flows.etl_serve_flow --newest-count 7500 --relevant-count 3500
```

---

## Project Roadmap

- [x] **Milestone 0 — Architecture & Specification:** Repository setup, MongoDB & Prefect environment verification, and full 3-tier technical blueprint (`docs/EXECUTION_BLUEPRINT.md`).
- [ ] **Milestone 1 — Multi-Source Bronze Ingestion:** `DualStorage` (MongoDB + Parquet), dual-cohort Play Store scraper (`Gemini` & `ChatGPT`), and modular X/Twitter extractor.
- [ ] **Milestone 2 — Silver Transformation & Prefect Orchestration:** Dual-mode Indonesian/AI text normalizer, 28-column unified Silver schema, Data Quality gate, `pytest` suite, and Colab bundle export.
- [ ] **Milestone 3 — Google Colab GPU NLP & Statistical Suite:** Batched `IndoBERT` + AI-lexicon sentiment inference, Contrast-Clause 6-Aspect ABSA, statistical analysis (`Descriptive + Skewness + IQR`, `Chi-Square`, `Pearson/Spearman`, `Odds Ratio`, `Multiple Linear Regression R²`), and Gold Star Schema CSV export.
- [ ] **Milestone 4 — Power BI Executive Dashboard & Insights Report:** Relational Star Schema modeling, custom `_Measures` DAX catalog, 3-page comparative dashboard, and final product recommendations.
