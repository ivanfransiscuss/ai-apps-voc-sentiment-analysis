# Full Engineering & Analytical Blueprint: Google Gemini vs ChatGPT VoC Pipeline

> **Purpose of This Document**
> This document is the authoritative, micro-level architectural and implementation specification for the **`ai-apps-voc-sentiment-analysis`** repository. It is designed so that every milestone can be executed deterministically (including by faster execution models such as **Gemini Neon**) without ambiguity, scope drift, or unapproved statistical methods.

---

## 1. Executive Objective & System Boundaries

### 1.1 Business & Product Context
Analyze Indonesian Voice of Customer (VoC) feedback comparing **Google Gemini** (`com.google.android.apps.bard`) and **ChatGPT** (`com.openai.chatgpt`) across **Google Play Store** (primary high-volume structured reviews) and **X / Twitter** (modular secondary social discussion) to answer four product questions:
1. **Perception Gap:** Why does ChatGPT hold a higher global/local Play Store rating (`~4.80`) compared to Google Gemini (`~4.58`), and does text sentiment confirm or contradict star ratings (*Rating Paradox*)?
2. **Aspect Drivers (ABSA):** Across 6 core AI product aspects (*Accuracy/Hallucination, Productivity/Coding, Multimodal/Voice/UI, Performance/Bugs, Pricing/Limits, Indonesian Language Quality*), which specific pain points drive negative reviews for each app?
3. **Behavioral & Engagement Dynamics:** How do review length, aspect complexity, negative emotion, and time of day correlate with star ratings and community helpfulness votes (`thumbsUpCount` / engagement)?
4. **Actionable Product Roadmap:** What concrete product & engineering fixes should the Google Gemini mobile team prioritize for Indonesian users?

### 1.2 Strict 3-Tier Environment Separation
Unlike monolithic single-machine scripts, this project enforces a realistic **3-Tier Hybrid Data & Analytics Architecture**:

| Tier | Environment | Responsibility Boundary | Inputs | Outputs |
| :--- | :--- | :--- | :--- | :--- |
| **Tier 1: Data Engineering (ETL -> Serve)** | **Local Machine** (`Python 3.13` + `Prefect 3` + `MongoDB Compass` + `Parquet`) | Multi-source extraction, raw Bronze persistence, deduplication, Indonesian slang/text cleaning, unified schema standardization, Data Quality gate, and **serving clean Silver artifacts**. *(Stops at Silver export; NO heavy NLP or Power BI generation here.)* | Play Store API (`google-play-scraper`), optional X/Twitter (`tweet-harvest` / CSV drop-in) | MongoDB `bronze_*` & `silver_unified_reviews` + `data/exports/colab_bundle/*` |
| **Tier 2: NLP & Statistical Enrichment (Silver -> Gold)** | **Google Colab** (`Free T4 GPU` + `PyTorch` + `HuggingFace Transformers` + `SciPy/Scikit-Learn`) | GPU-accelerated Indonesian Transformer sentiment inference (`IndoBERT`) + AI-lexicon guardrail, Contrast-Clause 6-Aspect ABSA, **Approved Statistical Suite**, and **Gold Star Schema CSV export**. | `silver_unified_reviews.parquet` + `app_metadata.json` | `gold_powerbi_star_schema.zip` (9 Star Schema & summary CSVs) + `gold_sentiment_reviews.parquet` |
| **Tier 3: Business Intelligence & Storytelling** | **Power BI Desktop** (`Power Query` + `Star Schema Model` + `DAX`) | Relational Star Schema modeling, custom `_Measures` DAX implementation, and a 3-page interactive executive dashboard built natively in Power BI Desktop. | Unpacked CSVs from `gold_powerbi_star_schema.zip` | `Gemini_vs_ChatGPT_VoC.pbix` + LinkedIn portfolio case study |

---

## 2. Complete Repository Directory Specification

```text
ai-apps-voc-sentiment-analysis/
├── .env.example                            # Environment config template
├── .gitignore                              # Excludes .venv, .env, data/, *.parquet, *.pbix
├── README.md                               # Portfolio-ready GitHub documentation
├── requirements.txt                        # Tier 1 local DE & testing dependencies
├── docs/
│   ├── EXECUTION_BLUEPRINT.md              # This full technical specification
│   └── POWERBI_DAX_AND_MODEL_GUIDE.md      # (Milestone 4) Step-by-step Power BI & DAX build guide
├── flows/
│   ├── __init__.py
│   └── etl_serve_flow.py                   # (Milestone 2) Prefect 3 flow: Extract -> Bronze -> Silver -> Serve
├── src/
│   ├── __init__.py
│   ├── utils/
│   │   ├── __init__.py
│   │   ├── config.py                       # (Milestone 1) Typed settings, app registry, paths, env loader
│   │   ├── storage.py                      # (Milestone 1) DualStorage (Parquet + idempotent MongoDB upserts)
│   │   └── sync_gold_to_mongo.py           # (Milestone 3) Optional helper to load Colab Gold output into MongoDB
│   ├── extract/
│   │   ├── __init__.py
│   │   ├── playstore_extractor.py          # (Milestone 1) Dual-cohort Play Store scraper + app metadata
│   │   └── twitter_extractor.py            # (Milestone 1) Modular tweet-harvest runner + CSV drop-in loader
│   └── transform/
│       ├── __init__.py
│       ├── text_normalizer.py              # (Milestone 2) Dual-mode cleaner (Transformer text vs Normalized text)
│       ├── silver_transformer.py           # (Milestone 2) Schema unifier, deduplicator, feature engineer
│       └── data_quality.py                 # (Milestone 2) Silver quality assertions & manifest generator
├── notebooks/
│   └── 01_colab_nlp_absa_and_statistics.ipynb  # (Milestone 3) Turnkey Google Colab T4 GPU notebook
├── dashboard/
│   └── .gitkeep                            # Reserved for Power BI template exports / dashboard screenshots
└── tests/
    ├── __init__.py
    ├── test_text_normalizer.py             # (Milestone 2) Unit tests for slang, AI terms, dual cleaning
    ├── test_silver_transformer.py          # (Milestone 2) Unit tests for schema unification & deduplication
    └── test_data_quality.py                # (Milestone 2) Unit tests for Silver quality gate
```

*(Note: `src/nlp/` is intentionally unneeded locally because NLP execution lives cleanly inside `notebooks/01_colab_nlp_absa_and_statistics.ipynb` on Google Colab GPU; remove or leave `src/nlp/` empty if unused.)*

---

## 3. Target Applications & Source Schemas (Bronze Layer)

### 3.1 Target Application Registry (`src/utils/config.py`)

```python
TARGET_APPS = {
    "gemini": {
        "app_key": "gemini",
        "app_name": "Google Gemini",
        "developer": "Google LLC",
        "playstore_id": "com.google.android.apps.bard",
        "twitter_queries": [
            '("google gemini" OR "gemini ai" OR "aplikasi gemini") lang:id -is:retweet',
        ],
        "competitor_patterns": r"\b(?:chatgpt|chat\s*gpt|openai|gpt\s*4|gpt)\b",
    },
    "chatgpt": {
        "app_key": "chatgpt",
        "app_name": "ChatGPT",
        "developer": "OpenAI",
        "playstore_id": "com.openai.chatgpt",
        "twitter_queries": [
            '("chatgpt" OR "chat gpt") lang:id -is:retweet',
        ],
        "competitor_patterns": r"\b(?:gemini|bard|google\s*ai)\b",
    },
}
```

### 3.2 Bronze Collection 1: `bronze_app_metadata`
Fetched once per run via `google_play_scraper.app(playstore_id, lang="id", country="id")`.
- **Unique Key:** `app_key` (`"gemini"` | `"chatgpt"`)
- **Fields:**
  - `app_key` (`str`), `app_name` (`str`), `playstore_id` (`str`), `developer` (`str`)
  - `store_score` (`float`), `store_ratings_total` (`int`), `store_reviews_total` (`int`)
  - `installs` (`str`), `current_version` (`str`), `last_updated_epoch` (`int | None`)
  - `histogram_1` .. `histogram_5` (`int` — official 1★ to 5★ global/locale distribution array `info["histogram"]`)
  - `scraped_at_utc` (`datetime`)

### 3.3 Bronze Collection 2: `bronze_playstore_reviews`
Fetched via `google_play_scraper.reviews()` using **2 cohorts per app**:
1. **`newest` (`Sort.NEWEST`):** Default `7,500` per app (`15,000` total). Captures unbiased recent organic distribution and latest app versions.
2. **`most_relevant` (`Sort.MOST_RELEVANT`):** Default `3,500` per app (`7,000` total). Captures substantive, multi-aspect reviews with high `thumbsUpCount`.

- **Pagination Rules:** Batch size `200` per API call; stop when collected `>= target_count` or `continuation_token is None`; polite delay `0.25s` between batches; max `3` retries per batch with exponential backoff (`1s, 2s, 4s`).
- **Unique Key (`key_field`):** `bronze_row_id = f"ps_{app_key}_{sort_cohort}_{reviewId}"` (preserves raw rows from both cohorts prior to Silver deduplication).
- **MongoDB Indexes:** `bronze_row_id` (unique), `review_id`, `app_key`, `sort_cohort`, `at`.
- **Fields Stored Verbatim:**
  - `bronze_row_id` (`str`), `review_id` (`str` from `reviewId`), `source_platform` (`"playstore"`)
  - `app_key` (`str`), `app_name` (`str`), `playstore_id` (`str`), `sort_cohort` (`"newest"` | `"most_relevant"`)
  - `user_name` (`str`), `content` (`str`), `score` (`int` 1–5), `thumbs_up_count` (`int`)
  - `review_created_version` (`str | None`), `app_version` (`str | None`)
  - `at` (`datetime`), `reply_content` (`str | None`), `replied_at` (`datetime | None`)
  - `scraped_at_utc` (`datetime`)

### 3.4 Bronze Collection 3: `bronze_twitter_posts` (Modular & Fault-Tolerant)
Implemented in `src/extract/twitter_extractor.py` with **three graceful operating modes**:
1. **Mode A — Live `tweet-harvest` CLI (`ENABLE_TWITTER_SCRAPE=true` and `TWITTER_AUTH_TOKEN` non-empty):**
   - Invokes `npx -y tweet-harvest@2.6.1 -o "<filename>.csv" -s "<query>" --tab "LATEST" -l <limit> --token <TWITTER_AUTH_TOKEN>` via `subprocess.run(..., timeout=180)`.
   - Reads output CSV from `tweets-data/` into `data/raw_drops/` and parses into Bronze schema.
2. **Mode B — Local CSV Drop-In (`data/raw_drops/twitter_*.csv` present):**
   - Even if `ENABLE_TWITTER_SCRAPE=false`, if the user places any CSV exported from `tweet-harvest` (or manual X scrape) inside `data/raw_drops/` (e.g., `twitter_gemini.csv`, `twitter_chatgpt.csv`), the extractor automatically ingests and maps standard `tweet-harvest` columns (`id_str`, `full_text`, `created_at`, `favorite_count`, `retweet_count`, `reply_count`, `username`, `tweet_url`).
3. **Mode C — Clean No-Op Skip (Default when neither token nor CSV drop exists):**
   - Returns an empty typed DataFrame, logs `[Twitter] Skipped (no token or drop-in CSV; running Play Store cohort cleanly)`, and **never fails the Prefect flow**.

- **Unique Key (`key_field`):** `bronze_row_id = f"tw_{app_key}_{tweet_id}"`
- **Fields:**
  - `bronze_row_id` (`str`), `post_id` (`str`), `source_platform` (`"x_twitter"`)
  - `app_key` (`"gemini"` | `"chatgpt"`), `app_name` (`str`), `search_query` (`str`)
  - `username` (`str`), `full_text` (`str`), `created_at` (`datetime`)
  - `favorite_count` (`int`), `retweet_count` (`int`), `reply_count` (`int`), `quote_count` (`int`)
  - `tweet_url` (`str | None`), `scraped_at_utc` (`datetime`)
- **Dual-Mention Handling for X Posts:** If a single tweet mentions **both** `"gemini"` and `"chatgpt"`, assign `app_key` based on the primary query/file it came from (or create 1 record per target app only if explicitly comparative? **Rule:** Keep **1 unique record** in `silver_unified_reviews` keyed by `tw_<post_id>` assigned to its source query `app_key`, and set `mentions_competitor = True` so total post counts are never artificially inflated!).

---

## 4. Transformation & Unified Schema Specification (Silver Layer)

### 4.1 Dual-Output Indonesian + AI Text Normalizer (`src/transform/text_normalizer.py`)
Because Google Colab uses **both** a Pretrained Transformer (`IndoBERT`) and keyword/lexicon/n-gram methods, Silver **must** generate two distinct cleaned text columns from `raw_text`:

1. **`text_for_transformer` (`str`) — Contextual Cleaning for IndoBERT:**
   - Strip URLs (`https?://\S+|www\.\S+`), `@mentions`, and hashtag symbols (`#gemini` -> `gemini`).
   - Replace newlines/tabs with single spaces and collapse repeated whitespace.
   - Collapse extreme character elongation `>= 3` identical chars (`r"(.)\1{2,}"` -> `r"\1"`, e.g. `"bagussss"` -> `"bagus"`, `"lemotttt"` -> `"lemot"`).
   - **Keep** natural sentence punctuation (`. , ! ?`) and **do NOT** strip stopwords or aggressively destroy clause structure, because IndoBERT's WordPiece tokenizer relies on natural sentence context and negation placement!
   - Truncate safely at `1,000` characters max.

2. **`text_clean_norm` (`str`) — Normalized Token String for ABSA, Lexicon & N-Grams:**
   - Lowercase `text_for_transformer`.
   - Apply **Multi-Word AI & Indonesian Phrase Replacements** *before* punctuation removal:
     - `"chat gpt"` -> `"chatgpt"`, `"open ai"` -> `"openai"`, `"google gemini"` -> `"gemini"`, `"gemini live"` -> `"geminilive"`, `"google assistant"` / `"asisten google"` -> `"googleassistant"`
     - `"force close"` / `"keluar sendiri"` -> `"forceclose"`, `"tidak bisa"` / `"ga bisa"` / `"gak bisa"` / `"nggak bisa"` -> `"tidak bisa"`, `"ga nyambung"` / `"gak nyambung"` -> `"tidak nyambung"`, `"kurang akurat"` -> `"tidak akurat"`, `"salah terus"` -> `"salah"`
   - Replace non-alphanumeric characters (`[^a-z0-9\s]`) with spaces.
   - Map tokens through **`SLANG_MAP`** (~150–200 high-frequency Indonesian informal/slang words):
     - Negations: `ga, gak, gk, ngga, nggak, kagak, kaga, tak, tdk, gaada` -> `tidak` (and `gaada` -> `tidak ada`); `blm, belom` -> `belum`; `jgn` -> `jangan`; `bkn` -> `bukan`; `krg` -> `kurang`
     - Intensifiers: `bgt, bgtt, bngt` -> `banget`; `bener, bnr` -> `benar`; `skali, skl` -> `sekali`; `prh` -> `parah`; `sgt` -> `sangat`
     - Contrast conjunctions (crucial for Contrast-Clause ABSA!): `tp, tpi` -> `tapi`; `cm, cma, cuman` -> `cuma`; `pdhl` -> `padahal`; `wlpn, walau` -> `walaupun`; `meski` -> `meskipun`; `syg, sayangnya` -> `sayangnya`
     - AI & App UX domain terms: `halu` -> `halusinasi`; `eror, err` -> `error`; `ngelag, lag, lelet, lola` -> `lemot`; `apk, app, apps` -> `aplikasi`; `hp, hape` -> `handphone`; `bhs` -> `bahasa`; `indo` -> `indonesia`; `byr` -> `bayar`; `mhl` -> `mahal`; `skrg` -> `sekarang`; `udh, sdh, udah` -> `sudah`; `klo, kl, kalo` -> `kalau`; `krn, karna` -> `karena`; `utk, tuk` -> `untuk`; `yg` -> `yang`; `dgn, dg` -> `dengan`; `sm, ama` -> `sama`; `bantu, ngebantu` -> `membantu`; `bgs` -> `bagus`; `kerenn` -> `keren`; `mantul, jos, joss` -> `mantap`; `jelek, ampas, burik, sampah, payah` -> `buruk`
   - Collapse multiple spaces and `.strip()`.

3. **Emoji Signal Extraction (from `raw_text` before stripping):**
   - `POS_EMOJI_SET = set("👍❤️😍🔥✨😊🥰👏💯🤩😁😄😃😀👌🥳⭐🌟💖🧠🚀")`
   - `NEG_EMOJI_SET = set("😡🤬👎😢😭💔😤🤮😒😞😔😠😖😣😩😫🙄😑💩🗑️")`
   - Count `emoji_pos_count` (`int`) and `emoji_neg_count` (`int`).

### 4.2 Deduplication & Cohort Merging Rules (`src/transform/silver_transformer.py`)
1. **Play Store Deduplication:**
   - A `review_id` can appear in both `newest` and `most_relevant`.
   - Group/deduplicate by `review_id`:
     - `in_newest_cohort = True` if seen in `newest`
     - `in_relevant_cohort = True` if seen in `most_relevant`
     - `primary_cohort = "both"` if both True, `"newest"` if only newest, `"most_relevant"` if only most_relevant.
     - Keep the most recently scraped / highest `thumbs_up_count` snapshot of metadata fields.
   - Build `unified_id = f"ps_{review_id}"`.
2. **X / Twitter Deduplication:**
   - Deduplicate by `post_id`.
   - Set `in_newest_cohort = True`, `in_relevant_cohort = False`, `primary_cohort = "social_stream"`.
   - Build `unified_id = f"tw_{post_id}"`.
   - Compute `engagement_count = favorite_count + retweet_count + reply_count`.
3. **Noise Filtering:**
   - Drop rows where `raw_text` is null/empty OR (`word_count == 0` AND `emoji_pos_count + emoji_neg_count == 0`).

### 4.3 Strict 26-Column `silver_unified_reviews` Contract

| # | Column Name | Pandas / Arrow Type | Nullable? | Description |
| :- | :--- | :--- | :--- | :--- |
| 1 | `unified_id` | `string` | No (PK) | `ps_<review_id>` or `tw_<post_id>` (Unique index in MongoDB) |
| 2 | `source_id` | `string` | No | Original `review_id` or `post_id` |
| 3 | `source_platform` | `string` | No | `"playstore"` or `"x_twitter"` |
| 4 | `app_key` | `string` | No | `"gemini"` or `"chatgpt"` |
| 5 | `app_name` | `string` | No | `"Google Gemini"` or `"ChatGPT"` |
| 6 | `in_newest_cohort` | `bool` | No | True if present in unbiased `newest` / social stream |
| 7 | `in_relevant_cohort` | `bool` | No | True if present in Play Store `most_relevant` |
| 8 | `primary_cohort` | `string` | No | `"newest"`, `"most_relevant"`, `"both"`, or `"social_stream"` |
| 9 | `created_at_utc` | `datetime64[ns, UTC]` | No | Standardized UTC timestamp |
| 10 | `created_at_wib` | `datetime64[ns]` | No | Asia/Jakarta (`UTC+7`) naive local datetime for temporal slicing |
| 11 | `review_date` | `string` | No | `YYYY-MM-DD` (WIB date, maps to `Dim_Date`) |
| 12 | `year_month` | `string` | No | `YYYY-MM` (WIB) |
| 13 | `day_of_week_num` | `int64` | No | `1` (Monday) .. `7` (Sunday) |
| 14 | `hour_wib` | `int64` | No | `0` .. `23` |
| 15 | `star_rating` | `Int64` (nullable int) | Yes (for X) | `1..5` for Play Store; `<NA>` / `None` for X/Twitter |
| 16 | `engagement_count` | `int64` | No | `thumbs_up_count` (Play Store) or `likes+retweets+replies` (X) |
| 17 | `log_engagement` | `float64` | No | `np.log1p(engagement_count)` ($\ln(1 + x)$) |
| 18 | `app_version_raw` | `string` | Yes | Raw version string (`"1.2026.349"`, etc.) or `"unknown"` |
| 19 | `major_version` | `string` | No | Extracted `^\d+\.\d+` (e.g. `"1.2026"`) or `"unknown"` |
| 20 | `has_dev_reply` | `bool` | No | `True` if developer replied on Play Store, else `False` |
| 21 | `raw_text` | `string` | No | Original unmodified review/tweet text |
| 22 | `text_for_transformer` | `string` | No | Lightly cleaned sentence text for IndoBERT GPU inference |
| 23 | `text_clean_norm` | `string` | No | Lowercase slang-normalized text for ABSA regex & n-grams |
| 24 | `char_length` | `int64` | No | Character count of `raw_text.strip()` |
| 25 | `word_count` | `int64` | No | Token count of `text_clean_norm.split()` |
| 26 | `emoji_pos_count` | `int64` | No | Count of positive emojis in `raw_text` |
| 27 | `emoji_neg_count` | `int64` | No | Count of negative emojis in `raw_text` |
| 28 | `mentions_competitor` | `bool` | No | `True` if Gemini review mentions ChatGPT/OpenAI or vice versa |

*(28 columns total — keep exact column names above across Tier 1, Tier 2, and Tier 3!)*

### 4.4 Silver Data Quality Gate & Colab Serve Bundle (`src/transform/data_quality.py` + `flows/etl_serve_flow.py`)
Before Prefect marks the flow `Completed`, `validate_and_serve_colab_bundle` must verify:
1. `silver_df["unified_id"].is_unique` is `True`.
2. `set(silver_df["app_key"].unique()) == {"gemini", "chatgpt"}`.
3. Zero nulls in non-nullable columns (`unified_id`, `app_key`, `source_platform`, `review_date`, `raw_text`, `word_count`).
4. For `source_platform == "playstore"`, `star_rating.isin([1, 2, 3, 4, 5]).all()` is `True`.
5. Export the **Colab Bundle** to `data/exports/colab_bundle/`:
   - `silver_unified_reviews.parquet` (Snappy compressed — primary upload to Google Colab)
   - `silver_unified_reviews.csv` (UTF-8 backup)
   - `app_metadata.json` (Play Store official scores, ratings counts, 1–5★ histograms)
   - `silver_quality_manifest.json` (timestamp, row counts per app/cohort/source, date min/max, SHA-256 hash of Parquet file).

### 4.5 Prefect Flow CLI Contract (`flows/etl_serve_flow.py`)
Must be runnable directly from root workspace via:
```powershell
.\.venv\Scripts\python.exe -m flows.etl_serve_flow --newest-count 7500 --relevant-count 3500
```
Supported CLI flags:
- `--newest-count INT` (default `7500`)
- `--relevant-count INT` (default `3500`)
- `--include-twitter` (boolean flag to trigger live `tweet-harvest` if `TWITTER_AUTH_TOKEN` is configured; CSV drops in `data/raw_drops/` are always checked automatically)
- `--reuse-bronze` (boolean flag to skip network scraping and re-run Silver transformation from cached Bronze Parquet/MongoDB — great for fast testing & iteration!).

---

## 5. Tier 2 Specification: Google Colab GPU Notebook (`notebooks/01_colab_nlp_absa_and_statistics.ipynb`)

The notebook **must** be committed to `notebooks/01_colab_nlp_absa_and_statistics.ipynb` as valid nbformat v4 JSON, cleanly structured into **7 numbered Markdown + Code sections**, self-contained (zero dependency on local `src/` files so it runs standalone when uploaded to `colab.research.google.com`!).

### Section 1: Environment Setup & GPU Verification
- Install/verify packages: `!pip install -q transformers accelerate pyarrow scipy scikit-learn`
- Detect device: `device = "cuda" if torch.cuda.is_available() else "cpu"`, enable FP16 (`torch.float16`) when `device == "cuda"`. Print GPU name (e.g., `Tesla T4`).

### Section 2: Ingest `silver_unified_reviews.parquet` (+ optional `app_metadata.json`)
- Provide clean loader supporting **3 convenient options** (auto-detects whichever is present):
  1. Direct upload in Colab session (`/content/silver_unified_reviews.parquet`)
  2. Mounted Google Drive (`/content/drive/MyDrive/ai_apps_voc/silver_unified_reviews.parquet`)
  3. Interactive `google.colab.files.upload()` prompt if file not found on disk.
- Print dataset shape, app breakdown, source breakdown, and date coverage.

### Section 3: Hybrid Transformer + AI-Domain Lexicon Sentiment Analysis
1. **IndoBERT Transformer Inference (Primary Weight = `0.75`):**
   - Default HuggingFace checkpoint: **`mdhugol/indonesia-bert-sentiment-classification`** (3 labels: `LABEL_0` = Positive, `LABEL_1` = Neutral, `LABEL_2` = Negative — **IMPORTANT:** dynamically inspect `model.config.id2label` and verify polarity direction with 2 sanity sentences `"aplikasi ini sangat bagus dan membantu"` vs `"aplikasi buruk sering error dan lambat"` at load time so label IDs can NEVER be inverted!).
   - Tokenize `text_for_transformer` (`padding=True, truncation=True, max_length=128`), run batched `torch.no_grad()` inference (`batch_size=64` on GPU, `32` on CPU) with `softmax` probabilities `prob_pos`, `prob_neu`, `prob_neg`.
   - Continuous Transformer polarity:
     $$s_{\text{transformer}} = P(\text{pos}) - P(\text{neg}) \in [-1.0, +1.0]$$
2. **AI-Domain Indonesian Lexicon Guardrail (Secondary Weight = `0.25`; or `0.50` when `word_count <= 2`):**
   - Compact embedded dictionary (~120 positive/negative Indonesian & AI-specific terms + negation inverter `-0.85x` within 2 tokens + intensifier `1.35x` + emoji score `+0.35 / -0.35`), compressed via $\tanh(\text{raw\_sum} / 2.5) \in [-1.0, +1.0]$.
   - Specifically catches AI domain complaints (`halusinasi: -1.6`, `ngaco: -1.5`, `tidak nyambung: -1.5`, `kena limit: -1.3`, `forceclose: -1.6`) and short praise (`mantap: +1.5`, `membantu: +1.4`).
3. **Final Fused Sentiment & Paradox Flag:**
   - For `word_count >= 3`: `final_sentiment_score = 0.75 * transformer_score + 0.25 * lexicon_score`
   - For `word_count <= 2`: `final_sentiment_score = 0.50 * transformer_score + 0.50 * lexicon_score`
   - Classification thresholds:
     - `final_sentiment_score >= +0.15` -> `"Positive"`
     - `final_sentiment_score <= -0.15` -> `"Negative"`
     - Otherwise -> `"Neutral"`
   - **Rating Paradox (`is_rating_paradox: bool`):**
     - `True` when `(star_rating == 5 and final_sentiment_score <= -0.20)` OR `(star_rating == 1 and final_sentiment_score >= +0.20)` (only evaluated where `star_rating` is non-null).

### Section 4: 6-Aspect AI VoC Taxonomy & Contrast-Clause ABSA
1. **Closed-Domain 6-Aspect Taxonomy (Apple-to-Apple Gemini vs ChatGPT):**

| `aspect_key` | `aspect_name_id` | Regex Seed Patterns (word-boundary `\b` matched on `text_clean_norm`) |
| :--- | :--- | :--- |
| `accuracy_reasoning` | **Akurasi & Penalaran** | `akurat\|akurasi\|pintar\|cerdas\|logika\|fakta\|halusinasi\|ngaco\|ngawur\|salah\|nyambung\|paham\|mengerti\|jawaban\|informasi\|data\|update` |
| `productivity_coding` | **Tugas, Kerja & Coding** | `tugas\|kuliah\|skripsi\|belajar\|kerja\|kantor\|coding\|kode\|program\|python\|script\|rumus\|matematika\|rangkum\|ringkas\|tulis\|artikel\|email` |
| `multimodal_voice_ui` | **Voice, Gambar & UI/Asisten** | `suara\|voice\|geminilive\|ngobrol\|bicara\|gambar\|foto\|kamera\|upload\|file\|pdf\|dokumen\|tampilan\|desain\|ui\|tema\|googleassistant\|asisten` |
| `performance_bugs` | **Performa, Login & Bug** | `error\|bug\|lemot\|lambat\|cepat\|lancar\|loading\|forceclose\|crash\|macet\|blank\|login\|masuk\|akun\|server\|jaringan\|koneksi\|gagal` |
| `pricing_limits` | **Harga, Limit & Langganan** | `limit\|batas\|kuota\|gratis\|bayar\|berbayar\|mahal\|murah\|harga\|langganan\|premium\|plus\|pro\|advanced\|token\|akses` |
| `language_indonesian` | **Bahasa & Gaya Komunikasi** | `bahasa\|indonesia\|inggris\|terjemah\|translate\|kaku\|natural\|luwes\|sopan\|gaul\|baku\|gaya\|nada` |

2. **Contrast-Clause Local Sentiment Scoring:**
   - Split `text_clean_norm` on Indonesian contrast conjunctions: `\b(?:tapi|tetapi|namun|cuma|sayangnya|padahal|walaupun|meskipun)\b`.
   - For each detected aspect $a$ in review $i$:
     - Find the clause(s) $c_k$ matching aspect $a$'s regex.
     - Compute local lexicon polarity $s_{\text{lex}}(c_k)$ on that clause.
     - If $|s_{\text{lex}}(c_k)| \ge 0.08$, set `aspect_sentiment_score = 0.70 * s_lex(c_k) + 0.30 * final_sentiment_score`; else fallback to `final_sentiment_score`.
     - Label `aspect_sentiment_label` using the same `±0.15` thresholds (`Positive`, `Neutral`, `Negative`).
   - Determine `primary_aspect_key` (aspect with strongest match count / strongest absolute sentiment, or `"general_unclassified"` if `aspect_count == 0`).

### Section 5: Approved Statistical Analysis Suite (STRICT ALLOWLIST & BLOCKLIST)

> **CRITICAL CONSTRAINT FOR EXECUTION MODEL (NEON):**
> Every statistical metric in this project MUST come strictly from the **Approved Allowlist** below so the author can defend 100% of the math during academic/job interviews.
>
> - **STRICTLY FORBIDDEN (DO NOT USE ANYWHERE IN CODE, NOTEBOOK, OR REPORTS):**
>   ❌ Mann-Whitney $U$ test, ❌ Welch's $t$-test / Student's $t$-test, ❌ Cohen's $d$, ❌ Cramér's $V$, ❌ Kurtosis, ❌ Shapiro-Wilk / Kolmogorov-Smirnov normality tests, ❌ Weighted Log-Odds z-score (Monroe et al.).

#### Approved Statistical Methods (Implement All 6 Cleanly):
1. **Descriptive Statistics, Skewness & IQR Outlier Detection (Per App & Cohort):**
   - Apply to `star_rating` (Play Store `in_newest_cohort == True` for unbiased comparison, plus overall), `word_count`, `final_sentiment_score`, and `engagement_count`:
     - `count`, `mean`, `std`, `variance` (`ddof=1`), `min`, `q1` (25%), `median` (50%), `q3` (75%), `max`, `mode`
     - `iqr = q3 - q1`, `lower_fence = q1 - 1.5 * iqr`, `upper_fence = q3 + 1.5 * iqr`, `iqr_outlier_count`, `iqr_outlier_pct`
     - **`skewness`** (`scipy.stats.skew(..., bias=False)`) — with automated plain-Indonesian interpretation (e.g., negative skewness on star ratings means mass concentrates at 4★–5★ with a long left tail toward 1★).
   - Add boolean column `is_word_outlier_iqr` to `Fact_Reviews` based on per-app `word_count > upper_fence`.

2. **Chi-Square Test of Independence ($\chi^2$ Contingency Table + `p-value` ONLY):**
   - **Test A (`2 × 3` App × Sentiment Label):** Cross-tabulate `app_name` (`Google Gemini`, `ChatGPT`) vs `sentiment_label` (`Positive`, `Neutral`, `Negative`). Output observed counts, row percentages (`%`), expected counts, `chi2_stat`, `dof = 2`, `p_value`, and boolean `is_significant_005` (`p_value < 0.05`). *(Do NOT compute Cramér's V!)*
   - **Test B (`2 × 2` App × Aspect Mention per Aspect):** Cross-tabulate whether each of the 6 aspects is mentioned (`1` vs `0`) across Gemini vs ChatGPT; report `chi2_stat` and `p_value`.

3. **Odds Ratio (OR) for Aspect Dominance (Gemini vs ChatGPT):**
   - For each of the 6 aspects, construct the `2 × 2` table (with `+0.5` Haldane-Anscombe zero-cell safety only if a cell is 0):
     - $a =$ Gemini reviews mentioning aspect, $b =$ Gemini reviews NOT mentioning aspect
     - $c =$ ChatGPT reviews mentioning aspect, $d =$ ChatGPT reviews NOT mentioning aspect
     - $\text{OR} = \frac{a / b}{c / d} = \frac{a \cdot d}{b \cdot c}$
   - Plain interpretation rule:
     - `OR > 1.0`: Aspect is `OR` times more likely to be discussed in **Google Gemini** reviews.
     - `OR < 1.0`: Aspect is `1 / OR` times more likely to be discussed in **ChatGPT** reviews.
   - Also compute **Negative Pain Odds Ratio** (among reviews mentioning aspect $k$, odds of being `Negative` in Gemini vs ChatGPT).

4. **Pearson ($r$) & Spearman ($\rho$) Correlation Analysis:**
   - **Pearson ($r$):**
     1. Daily review volume co-movement between Gemini & ChatGPT (`r`, `p_value`).
     2. Hourly active pattern (`0..23 WIB`, 24 points) volume co-movement between Gemini & ChatGPT (`r`, `p_value`).
     3. Linear correlation between `final_sentiment_score` and `star_rating` on Play Store (`r`, `p_value`).
   - **Spearman Rank ($\rho$):**
     - Compute `6 × 6` Spearman correlation matrix (separately for `Google Gemini` and `ChatGPT`) across:
       `[star_rating, word_count, log_engagement, aspect_count, emoji_neg_count, final_sentiment_score]`.
     - Save tidy long-form rows (`app_key`, `var_x`, `var_y`, `spearman_rho`, `p_value`) to `Fact_Correlation_Matrix.csv`.

5. **Simple & Multiple Linear Regression ($R^2$ & $\beta$ Drivers via `scikit-learn` / OLS formula):**
   - **Regression 1 (Simple Linear Regression):** `star_rating ~ final_sentiment_score` (per app) -> outputs equation $\hat{y} = \beta_0 + \beta_1 x$ and **$R^2$**.
   - **Regression 2 (Multiple Linear Regression — Rating Drivers):**
     $$\text{star\_rating} = \beta_0 + \beta_1(\text{final\_sentiment\_score}) + \beta_2(\text{word\_count}) + \beta_3(\text{aspect\_count}) + \beta_4(\text{emoji\_neg\_count}) + \epsilon$$
     - Standardize features (`z-score`) in a secondary column (`beta_standardized`) alongside raw `beta_raw` so feature importance magnitude can be compared directly, plus **$R^2$** and **Adjusted $R^2$**!
   - **Regression 3 (Multiple Linear Regression — Community Engagement Drivers on `in_relevant_cohort`):**
     $$\text{log\_engagement} = \beta_0 + \beta_1(\text{word\_count}) + \beta_2(\text{aspect\_count}) + \beta_3(|\text{final\_sentiment\_score}|) + \epsilon$$
     - Reports **$R^2$**, Adjusted $R^2$, and coefficients (testing whether longer, multi-aspect, strongly opinionated reviews receive more community thumbs-up).

6. **Top Unigram & Bigram Frequency (`CountVectorizer` / `TfidfVectorizer`):**
   - Extract Top 15 Positive & Top 15 Negative bigrams (`ngram_range=(2, 2)`, Indonesian boilerplate stopwords excluded) per app with exact mention count and `% share` -> saved to `Fact_Top_Ngrams.csv`.

### Section 6 & 7: Notebook Visual Preview + Gold Star Schema Export (`gold_powerbi_star_schema.zip`)
The final cell packages and triggers download of `gold_powerbi_star_schema.zip` containing **9 clean UTF-8 CSV files** (plus `gold_sentiment_reviews.parquet` for optional local MongoDB sync):

| CSV File Name | Grain (1 Row Per...) | Key Columns |
| :--- | :--- | :--- |
| `Dim_App.csv` | `app_key` (2 rows) | `app_key`, `app_name`, `developer`, `playstore_id`, `store_score`, `store_ratings_total`, `store_reviews_total` |
| `Dim_Date.csv` | Calendar day (`min_date`..`max_date`, continuous!) | `date_key` (`YYYYMMDD` int), `review_date` (`YYYY-MM-DD`), `year`, `quarter`, `month_num`, `month_name`, `year_month`, `week_start_date`, `day_of_week_num`, `day_name`, `is_weekend` |
| `Dim_Aspect.csv` | `aspect_key` (7 rows: 6 aspects + `general_unclassified`) | `aspect_key`, `aspect_name_id`, `aspect_category`, `sort_order` |
| `Dim_Source.csv` | `source_platform` (2 rows) | `source_platform`, `source_display_name`, `supports_star_rating` |
| `Fact_Reviews.csv` | `unified_id` (~18k–22k rows) | `unified_id`, `app_key`, `date_key`, `review_date`, `hour_wib`, `source_platform`, `primary_cohort`, `in_newest_cohort`, `in_relevant_cohort`, `star_rating`, `engagement_count`, `log_engagement`, `major_version`, `has_dev_reply`, `word_count`, `char_length`, `emoji_pos_count`, `emoji_neg_count`, `is_word_outlier_iqr`, `mentions_competitor`, `transformer_score`, `lexicon_score`, `final_sentiment_score`, `sentiment_label`, `is_rating_paradox`, `primary_aspect_key`, `aspect_count`, `review_snippet` (first 220 chars of `raw_text`, newlines stripped for clean CSV parsing!) |
| `Fact_Review_Aspects.csv` | `(unified_id, aspect_key)` detected | `unified_id`, `app_key`, `date_key`, `source_platform`, `in_newest_cohort`, `aspect_key`, `aspect_sentiment_score`, `aspect_sentiment_label`, `star_rating` |
| `Fact_Statistical_Summary.csv` | `(app_key, cohort_scope, metric_name)` | `app_key`, `cohort_scope`, `metric_name`, `count`, `mean`, `std`, `variance`, `min`, `q1`, `median`, `q3`, `max`, `mode`, `iqr`, `upper_fence`, `iqr_outlier_pct`, `skewness` |
| `Fact_Hypothesis_And_Drivers.csv` | Test / model parameter row | Stores Chi-Square (`chi2_stat`, `p_value`), Aspect Odds Ratios (`odds_ratio`, `pain_odds_ratio`), Pearson tests, and Linear Regression (`model_name`, `r_squared`, `adj_r_squared`, `feature_name`, `beta_raw`, `beta_standardized`) |
| `Fact_Correlation_And_Ngrams.csv` | Tidy correlation cell OR top bigram row | Split cleanly into `Fact_Correlation_Matrix.csv` (`app_key`, `var_x`, `var_y`, `spearman_rho`, `p_value`) and `Fact_Top_Ngrams.csv` (`app_key`, `sentiment_group`, `ngram`, `mention_count`, `share_pct`) -> *10 CSVs total inside zip* |

*(Important CSV Hygiene Rule for Power BI: Always export CSVs with `encoding="utf-8-sig"`, `index=False`, `quoting=csv.QUOTE_MINIMAL`, and sanitize `\r` / `\n` inside `review_snippet` to single spaces so Power Query never breaks rows across lines!)*

---

## 6. Tier 3 Specification: Power BI Desktop Star Schema & DAX Blueprint

To ensure the author builds and masters the Power BI layer cleanly, Milestone 4 will generate `docs/POWERBI_DAX_AND_MODEL_GUIDE.md` containing the exact clicks, relationships, DAX formulas, and layout guide below.

### 6.1 Star Schema Relationships (Model View — Zero Ambiguity!)

```text
          [Dim_Date]                       [Dim_App]
      (date_key, 1-to-*)               (app_key, 1-to-*)
              │                                │
              └───────────┐        ┌───────────┘
                          ▼        ▼
                        [Fact_Reviews]  ◀──── (source_platform, *-to-1) ──── [Dim_Source]
                       (unified_id, 1)
                              │
                   (1-to-*, Single Dir)
                              ▼
                    [Fact_Review_Aspects] ◀── (aspect_key, *-to-1) ───────── [Dim_Aspect]
```

**Relationship Configuration Rules in Power BI Model View:**
1. `Dim_App[app_key]` (1) ──▶ (*) `Fact_Reviews[app_key]` | Active | Cross-filter: **Single**
2. `Dim_Date[date_key]` (1) ──▶ (*) `Fact_Reviews[date_key]` | Active | Cross-filter: **Single** *(Mark `Dim_Date` as Date Table on `review_date`)*
3. `Dim_Source[source_platform]` (1) ──▶ (*) `Fact_Reviews[source_platform]` | Active | Cross-filter: **Single**
4. `Fact_Reviews[unified_id]` (1) ──▶ (*) `Fact_Review_Aspects[unified_id]` | Active | Cross-filter: **Single** *(Propagates App, Date, Source, and Star Rating filters cleanly down to `Fact_Review_Aspects` without creating diamond loops! Do NOT also connect `Dim_App` directly to `Fact_Review_Aspects` while `Fact_Reviews -> Fact_Review_Aspects` is active.)*
5. `Dim_Aspect[aspect_key]` (1) ──▶ (*) `Fact_Review_Aspects[aspect_key]` | Active | Cross-filter: **Single**
6. Auxiliary summary tables (`Fact_Statistical_Summary`, `Fact_Correlation_Matrix`, `Fact_Top_Ngrams`) connect `*-to-1` to `Dim_App[app_key]` (Single direction).

### 6.2 Verbatim `_Measures` DAX Catalog (Using Foundational DAX Only)
Create an empty table named `_Measures` in Power BI and add these 14 measures:

```dax
// 1. Volume & Unbiased Cohort Volume
Total Reviews = COUNTROWS('Fact_Reviews')

Newest Cohort Reviews =
CALCULATE(
    COUNTROWS('Fact_Reviews'),
    'Fact_Reviews'[in_newest_cohort] = TRUE()
)

// 2. Star Rating (Automatically ignores null X/Twitter ratings)
Avg Star Rating = AVERAGE('Fact_Reviews'[star_rating])

Unbiased Avg Star Rating =
CALCULATE(
    AVERAGE('Fact_Reviews'[star_rating]),
    'Fact_Reviews'[in_newest_cohort] = TRUE()
)

// 3. Sentiment Breakdown & Net Sentiment Score (NSS)
Positive Reviews =
CALCULATE(
    COUNTROWS('Fact_Reviews'),
    'Fact_Reviews'[sentiment_label] = "Positive"
)

Negative Reviews =
CALCULATE(
    COUNTROWS('Fact_Reviews'),
    'Fact_Reviews'[sentiment_label] = "Negative"
)

Neutral Reviews =
CALCULATE(
    COUNTROWS('Fact_Reviews'),
    'Fact_Reviews'[sentiment_label] = "Neutral"
)

Positive % = DIVIDE([Positive Reviews], [Total Reviews], 0)

Negative % = DIVIDE([Negative Reviews], [Total Reviews], 0)

Net Sentiment Score = [Positive %] - [Negative %]

Avg Polarity Score = AVERAGE('Fact_Reviews'[final_sentiment_score])

// 4. Product Insights: Paradox, Competitor Mentions & IQR Outliers
Rating Paradox % =
VAR ParadoxCount =
    CALCULATE(
        COUNTROWS('Fact_Reviews'),
        'Fact_Reviews'[is_rating_paradox] = TRUE()
    )
VAR RatedCount =
    CALCULATE(
        COUNTROWS('Fact_Reviews'),
        NOT ISBLANK('Fact_Reviews'[star_rating])
    )
RETURN
    DIVIDE(ParadoxCount, RatedCount, 0)

Competitor Mention % =
VAR CompCount =
    CALCULATE(
        COUNTROWS('Fact_Reviews'),
        'Fact_Reviews'[mentions_competitor] = TRUE()
    )
RETURN
    DIVIDE(CompCount, [Total Reviews], 0)

IQR Long Review Outlier % =
VAR OutlierCount =
    CALCULATE(
        COUNTROWS('Fact_Reviews'),
        'Fact_Reviews'[is_word_outlier_iqr] = TRUE()
    )
RETURN
    DIVIDE(OutlierCount, [Total Reviews], 0)

// 5. Aspect-Level Measures (Evaluated over Fact_Review_Aspects)
Aspect Mentions = COUNTROWS('Fact_Review_Aspects')

Aspect Share of Reviews % =
DIVIDE([Aspect Mentions], [Total Reviews], 0)

Aspect Negative % =
VAR NegAspect =
    CALCULATE(
        COUNTROWS('Fact_Review_Aspects'),
        'Fact_Review_Aspects'[aspect_sentiment_label] = "Negative"
    )
RETURN
    DIVIDE(NegAspect, [Aspect Mentions], 0)

Aspect Net Sentiment =
VAR PosAspect =
    CALCULATE(
        COUNTROWS('Fact_Review_Aspects'),
        'Fact_Review_Aspects'[aspect_sentiment_label] = "Positive"
    )
VAR NegAspect =
    CALCULATE(
        COUNTROWS('Fact_Review_Aspects'),
        'Fact_Review_Aspects'[aspect_sentiment_label] = "Negative"
    )
RETURN
    DIVIDE(PosAspect - NegAspect, [Aspect Mentions], 0)
```

### 6.3 3-Page Dashboard Wireframe (16:9 Canvas `1280 × 720`)
- **Global Top Slicers (Synced across all 3 pages):** `Dim_App[app_name]`, `Dim_Date[year_month]`, `Dim_Source[source_display_name]`, `Fact_Reviews[in_newest_cohort]`.
- **Page 1 — Executive Head-to-Head (`Gemini vs ChatGPT Overview`):**
  - Top KPI Strip (6 Cards): `Total Reviews`, `Unbiased Avg Star Rating`, `Net Sentiment Score`, `Negative %`, `Rating Paradox %`, `Competitor Mention %`.
  - Left Main Visual: Monthly `Net Sentiment Score` & Review Volume Combo Chart (`Gemini` vs `ChatGPT`).
  - Right Top Visual: `100% Stacked Bar` of `Positive / Neutral / Negative` by App (with subtitle showing Chi-Square `p-value` from `Fact_Hypothesis_And_Drivers`).
  - Right Bottom Visual: `1★ to 5★` Rating Distribution Clustered Column + `Skewness` & `Median` summary table.
- **Page 2 — Aspect Pain Points & Product Gaps (`ABSA Deep Dive`):**
  - Left Visual: Clustered Bar of `Aspect Share of Reviews %` & `Aspect Net Sentiment` across the 6 AI Aspects (`Google Gemini` vs `ChatGPT`).
  - Center Visual: **Aspect Odds Ratio** Bar Chart (`OR > 1` Gemini-dominant vs `OR < 1` ChatGPT-dominant) highlighting specific product differentiators (e.g. *Voice/Google Assistant* vs *Pricing/Limits*).
  - Right Visual: Top Negative & Positive Bigrams Matrix (`Fact_Top_Ngrams`).
  - Bottom Visual: Interactive Voice-of-Customer Verbatim Table (`app_name`, `star_rating`, `sentiment_label`, `review_snippet`, `engagement_count`) dynamically filtered when clicking any aspect bar!
- **Page 3 — Statistical & Behavioral Drivers (`Correlation & Regression`):**
  - Top Left: Descriptive Stats & **IQR Outlier** Summary Matrix (`Mean`, `Median`, `IQR`, `Upper Fence`, `Outlier %`, `Skewness` from `Fact_Statistical_Summary`).
  - Top Right: **Multiple Linear Regression ($R^2$)** Feature Drivers Bar Chart (`beta_standardized` + card displaying `R²` for Rating Drivers & Engagement Drivers).
  - Bottom Left: **Spearman Correlation ($\rho$)** Matrix (`Conditional Formatting Background Color` from `-1` red to `+1` teal on `Fact_Correlation_Matrix`).
  - Bottom Right: `24-Hour WIB` User Activity Line Chart (`hour_wib` vs Review Count for Gemini vs ChatGPT + Pearson `r` badge).

---

## 7. Step-by-Step Execution Plan for **Gemini Neon**

To save model quota and keep every step verifiable, execute this blueprint in **4 clean milestones** using **Gemini Neon**:

### Milestone 1: Core Config, DualStorage & Multi-Source Extractors (Bronze)
- **Files to Create:**
  - `src/utils/config.py`
  - `src/utils/storage.py`
  - `src/extract/playstore_extractor.py`
  - `src/extract/twitter_extractor.py`
- **Acceptance Gate 1:**
  - Run a quick smoke test scraping `50` newest + `50` relevant Play Store reviews per app (`Gemini` & `ChatGPT`), verify `bronze_app_metadata` (`2` docs) and `bronze_playstore_reviews` (`200` docs) appear in local MongoDB (`ai_apps_voc`) and `data/bronze/*.parquet`, and verify `twitter_extractor` cleanly skips when no token/CSV drop is present.

### Milestone 2: Dual Text Normalizer, Silver Unifier, Quality Gate & Prefect Flow
- **Files to Create:**
  - `src/transform/text_normalizer.py`
  - `src/transform/silver_transformer.py`
  - `src/transform/data_quality.py`
  - `flows/etl_serve_flow.py`
  - `tests/test_text_normalizer.py`, `tests/test_silver_transformer.py`, `tests/test_data_quality.py`
- **Acceptance Gate 2:**
  1. `.\.venv\Scripts\pytest.exe -q` passes 100%.
  2. Run full production Tier 1 Prefect pipeline:
     ```powershell
     .\.venv\Scripts\python.exe -m flows.etl_serve_flow --newest-count 7500 --relevant-count 3500
     ```
  3. Verify MongoDB `ai_apps_voc.silver_unified_reviews` contains ~`16,000–21,000` unique deduplicated reviews and `data/exports/colab_bundle/silver_unified_reviews.parquet` + `silver_quality_manifest.json` are generated cleanly.

### Milestone 3: Turnkey Google Colab GPU Notebook + MongoDB Gold Sync Utility
- **Files to Create:**
  - `notebooks/01_colab_nlp_absa_and_statistics.ipynb`
  - `src/utils/sync_gold_to_mongo.py`
- **Acceptance Gate 3:**
  1. Validate `.ipynb` JSON structure & syntax-check all code cells via Python `ast.parse` (ensuring zero syntax errors and zero forbidden statistical functions in code!).
  2. User uploads `silver_unified_reviews.parquet` to Google Colab Free T4 GPU, runs all cells (~3–5 mins), and downloads `gold_powerbi_star_schema.zip` (+ optional `gold_sentiment_reviews.parquet` synced back to local MongoDB Compass via `python -m src.utils.sync_gold_to_mongo`).

### Milestone 4: Power BI Construction Guide & Portfolio Storytelling Polish
- **Files to Create:**
  - `docs/POWERBI_DAX_AND_MODEL_GUIDE.md` (exact step-by-step clicks in Power Query, Model View Star Schema wiring, copy-paste DAX measures, and visual formatting checklist)
  - Final `README.md` update with real empirical findings, key statistics, and dashboard screenshots for LinkedIn!
