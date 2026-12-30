import os
from dotenv import load_dotenv

# memuat konfigurasi dari file .env di root project
load_dotenv()

# menentukan lokasi folder utama dan folder penyimpanan lokal
BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DATA_DIR = os.path.join(BASE_DIR, "data")
BRONZE_DIR = os.path.join(DATA_DIR, "bronze")
SILVER_DIR = os.path.join(DATA_DIR, "silver")
RAW_DROPS_DIR = os.path.join(DATA_DIR, "raw_drops")
COLAB_BUNDLE_DIR = os.path.join(DATA_DIR, "exports", "colab_bundle")
GOLD_DIR = os.path.join(DATA_DIR, "exports", "gold_powerbi")

# mengambil pengaturan koneksi dan nama koleksi mongodb
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "ai_apps_voc")

BRONZE_META_COLLECTION = os.getenv("BRONZE_META_COLLECTION", "bronze_app_metadata")
BRONZE_PLAYSTORE_COLLECTION = os.getenv("BRONZE_PLAYSTORE_COLLECTION", "bronze_playstore_reviews")
BRONZE_SOCIAL_COLLECTION = os.getenv("BRONZE_SOCIAL_COLLECTION", "bronze_social_posts")
SILVER_COLLECTION = os.getenv("SILVER_COLLECTION", "silver_unified_reviews")
GOLD_COLLECTION = os.getenv("GOLD_COLLECTION", "gold_sentiment_reviews")

# mengatur parameter default scraping google play store indonesia
PLAYSTORE_LANG = os.getenv("PLAYSTORE_LANG", "id")
PLAYSTORE_COUNTRY = os.getenv("PLAYSTORE_COUNTRY", "id")
PLAYSTORE_NEWEST_COUNT = int(os.getenv("PLAYSTORE_NEWEST_COUNT", "15000"))
PLAYSTORE_RELEVANT_COUNT = int(os.getenv("PLAYSTORE_RELEVANT_COUNT", "10000"))
PLAYSTORE_BATCH_SIZE = 200
PLAYSTORE_SLEEP_SECONDS = 0.25

# mengatur parameter opsional untuk scraping x, threads, dan apify
ENABLE_TWITTER_SCRAPE = os.getenv("ENABLE_TWITTER_SCRAPE", "false").lower() == "true"
TWITTER_AUTH_TOKEN = os.getenv("TWITTER_AUTH_TOKEN", "").strip()
TWITTER_LIMIT_PER_APP = int(os.getenv("TWITTER_LIMIT_PER_APP", "500"))
APIFY_TOKEN = os.getenv("APIFY_TOKEN", "").strip()

# menentukan apakah pipeline memakai ulang data bronze lama atau scrape baru
REUSE_BRONZE = False

# menyimpan daftar aplikasi target beserta id play store dan pola nama kompetitor
TARGET_APPS = {
    "gemini": {
        "app_key": "gemini",
        "app_name": "Google Gemini",
        "developer": "Google LLC",
        "playstore_id": "com.google.android.apps.bard",
        "competitor_regex": r"\b(?:chatgpt|chat\s*gpt|openai|gpt\s*4|gpt)\b",
    },
    "chatgpt": {
        "app_key": "chatgpt",
        "app_name": "ChatGPT",
        "developer": "OpenAI",
        "playstore_id": "com.openai.chatgpt",
        "competitor_regex": r"\b(?:gemini|bard|google\s*ai)\b",
    },
}


def ensure_data_folders():
    # membuat folder data lokal otomatis kalau belum ada
    folders = [
        DATA_DIR,
        BRONZE_DIR,
        SILVER_DIR,
        RAW_DROPS_DIR,
        COLAB_BUNDLE_DIR,
        GOLD_DIR,
    ]
    for folder in folders:
        os.makedirs(folder, exist_ok=True)
