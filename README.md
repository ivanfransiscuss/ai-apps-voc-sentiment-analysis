# AI Apps Voice of Customer (VoC) Sentiment Pipeline

End-to-end Data Engineering & NLP pipeline to analyze user feedback and sentiment for **Google Gemini** vs **ChatGPT** from **Google Play Store** and **X (Twitter)**.

## Architecture (Medallion Pattern)

```text
[Google Play Store] + [X / Twitter]
               │
               ▼  Extract (Python + Prefect)
     MongoDB: bronze_raw_reviews
               │
               ▼  Transform & Unify Schema (Python + Prefect)
     MongoDB: silver_clean_reviews
               │
               ▼  NLP Sentiment & Aspect Analysis
     MongoDB: gold_sentiment_reviews
               │
               ▼  Serve
     Interactive Dashboard (Streamlit / Looker Studio)
```

## Tech Stack
- **Language:** Python 3.13
- **Orchestration:** Prefect
- **Storage:** MongoDB (Bronze / Silver / Gold collections)
- **Data Sources:** Google Play Store (`google-play-scraper`), X/Twitter (`tweet-harvest`)
- **NLP:** Indonesian/Multilingual Sentiment & Aspect Analysis (Phase 3)
- **Visualization:** Streamlit / Looker Studio (Phase 4)

## Project Structure

```text
ai-apps-voc-sentiment-analysis/
├── flows/                  # Prefect pipeline flows (orchestration)
├── src/
│   ├── extract/            # Scrapers (Play Store, X/Twitter) -> Bronze
│   ├── transform/          # Cleaning, deduplication, unified schema -> Silver
│   ├── nlp/                # Sentiment & aspect enrichment -> Gold
│   └── utils/              # MongoDB connection & config helpers
├── dashboard/              # Visualization app (Phase 4)
├── .env.example            # Environment variable template
├── requirements.txt        # Python dependencies
└── README.md
```

## Roadmap
- [x] Project setup, GitHub repository, and Medallion folder structure
- [ ] **Phase 1:** Play Store extraction (Google Gemini & ChatGPT) -> MongoDB `bronze_raw_reviews` orchestrated with Prefect
- [ ] **Phase 2:** X/Twitter ingestion + unified cleaning & deduplication -> `silver_clean_reviews`
- [ ] **Phase 3:** Sentiment & Aspect-Based Analysis (ABSA) -> `gold_sentiment_reviews`
- [ ] **Phase 4:** Interactive VoC Dashboard & business insights report
