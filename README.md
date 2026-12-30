# Google Gemini vs ChatGPT — Indonesian User Sentiment & VoC Analysis

Data engineering and sentiment analysis project comparing Indonesian user feedback on **Google Gemini** (`com.google.android.apps.bard`) and **ChatGPT** (`com.openai.chatgpt`) from **Google Play Store** and social media (**X / Threads**).

The goal of this project is to build a structured ETL pipeline locally using **Prefect** and **MongoDB**, perform text preprocessing, aspect-based sentiment analysis, and statistical testing in **Google Colab**, and visualize product comparisons in **Power BI**.

## Key Questions

1. **Rating vs Text Sentiment:** Why does ChatGPT hold a higher average Play Store score (`~4.80`) compared to Google Gemini (`~4.58`) among Indonesian users, and how often does written sentiment contradict the star rating given?
2. **Product Aspect Breakdown:** Across 6 product aspects (*Accuracy & Hallucination, Study/Work & Coding, Voice/Image & Assistant UI, App Speed & Bugs, Pricing & Usage Limits, Indonesian Language Naturalness*), which areas drive the most complaints for each app?
3. **User Behavior & Engagement:** How do review length, number of discussed aspects, and sentiment score relate to star ratings and helpfulness votes (`thumbsUpCount`)?

## Workflow Overview

```mermaid
flowchart TD
    A["Google Play Store + X / Threads"] --> B["Bronze Layer (MongoDB & Parquet)<br/>Raw scraped data"]
    B --> C["Silver Layer (Prefect ETL .py)<br/>Schema unification, deduplication & spam filter"]
    C --> D["Google Colab Notebook (.ipynb)<br/>Indonesian slang cleaning, Sentiment/ABSA & Statistical tests"]
    D --> E["Gold Star Schema CSVs<br/>Fact & Dimension tables"]
    E --> F["Power BI Desktop<br/>Star Schema model, DAX measures & 3-page dashboard"]
```

## Tech Stack

- **ETL & Orchestration:** Python, Prefect, MongoDB (via PyMongo), Parquet (PyArrow)
- **Data Collection:** `google-play-scraper`, `tweet-harvest` / social CSV import
- **NLP & Statistics (Google Colab):** Pandas, Scikit-Learn (`TF-IDF`, `Logistic Regression` / `SVM` / `Naive Bayes`), optional `IndoBERT` (`transformers`), SciPy, Matplotlib / Seaborn
- **Dashboard:** Power BI Desktop (Power Query, Star Schema, DAX)

## Project Structure

```text
ai-apps-voc-sentiment-analysis/
├── flows/
│   └── etl_serve_flow.py                       # Prefect flow (Extract -> Bronze -> Silver -> Export)
├── src/
│   ├── extract/                                # Play Store & social media scraping scripts
│   ├── transform/                              # Deduplication, spam filtering & unified Silver table
│   └── utils/                                  # Config & MongoDB / Parquet helper functions
├── notebooks/
│   └── 01_colab_nlp_absa_and_statistics.ipynb  # Text cleaning, sentiment modeling & statistical tests
├── dashboard/                                  # Power BI file & dashboard screenshots
├── .env.example                                # Environment config template
├── requirements.txt                            # Local Python dependencies
└── README.md
```

## Local Setup

```powershell
# activate virtual environment
.\.venv\Scripts\Activate.ps1

# copy environment config
Copy-Item .env.example .env

# run local Prefect ETL pipeline
python -m flows.etl_serve_flow
```

## Progress

- [x] Project folder setup, MongoDB connection check, and pipeline design
- [x] Play Store & X/Threads data collection into MongoDB (`bronze`)
- [ ] Unified table cleaning, spam filtering, and Prefect flow (`silver`)
- [ ] Indonesian text preprocessing, sentiment/aspect modeling, and statistical analysis in Google Colab (`gold`)
- [ ] Power BI Star Schema modeling, DAX measures, and comparative dashboard
