from datetime import datetime, timezone
import json
import os
import shutil
import subprocess
import time
import pandas as pd
import requests

from src.utils.config import (
    APIFY_TOKEN,
    BASE_DIR,
    ENABLE_TWITTER_SCRAPE,
    RAW_DROPS_DIR,
    TARGET_APPS,
    TWITTER_AUTH_TOKEN,
    TWITTER_LIMIT_PER_APP,
    ensure_data_folders,
)

# menyimpan query pencarian x tanpa lang:id memakai kata khas bahasa indonesia
TWITTER_QUERIES = {
    "gemini": "gemini ai (gak OR banget OR pakai OR pake OR udah OR buat OR lemot OR halu OR bagus) -zodiak -jual -murah -sharing -netflix",
    "chatgpt": "chatgpt (gak OR banget OR pakai OR pake OR udah OR buat OR lemot OR halu OR tugas OR skripsi) -jual -murah -sharing -netflix -canva",
}

# menyimpan potongan rentang tanggal untuk penarikan bertahap memo23 agar tidak dobel
MEMO23_DATE_WINDOWS = [
    ("2026-12-15", "2026-12-24"),
    ("2026-12-01", "2026-12-15"),
    ("2026-11-15", "2026-12-01"),
    ("2026-11-01", "2026-11-15"),
    ("2026-10-01", "2026-11-01"),
]


def to_int_safe(value):
    # mengubah angka teks dari csv menjadi integer aman tanpa error kalau kosong
    if value is None or pd.isna(value):
        return 0
    text = str(value).strip().replace(",", "")
    if text == "":
        return 0
    try:
        return int(float(text))
    except Exception:
        return 0


def detect_app_and_platform(filename):
    # menebak platform asal dan nama aplikasi dari pola nama file csv
    lower_name = filename.lower()

    if "thread" in lower_name:
        platform = "threads"
    else:
        platform = "x_twitter"

    if "gemini" in lower_name:
        app_key = "gemini"
    elif "chatgpt" in lower_name or "gpt" in lower_name:
        app_key = "chatgpt"
    else:
        app_key = None

    return platform, app_key


def normalize_timestamp_text(value):
    # mengubah angka epoch detik (seperti createdUtc dari getanyapi) menjadi format iso utc
    if value is None:
        return None
    text = str(value).strip()
    if text == "" or text.lower() == "none" or text.lower() == "nan":
        return None
    if text.isdigit() and len(text) == 10:
        try:
            return datetime.fromtimestamp(int(text), tz=timezone.utc).isoformat()
        except Exception:
            return text
    return text


def run_apify_getanyapi(app_key, since_date=None, until_date=None, max_items=490, custom_query=None):
    # memastikan folder dan token apify sudah tersedia sebelum memanggil actor getanyapi
    ensure_data_folders()

    if not APIFY_TOKEN:
        print("APIFY_TOKEN masih kosong di .env, melewati penarikan Apify getanyapi.")
        return None

    base_query = custom_query if custom_query else TWITTER_QUERIES[app_key]
    query = f"{base_query} -filter:retweets"
    if since_date:
        query = f"{query} since:{since_date}"
    if until_date:
        query = f"{query} until:{until_date}"

    endpoint = "https://api.apify.com/v2/acts/getanyapi~twitter-search-scraper/run-sync-get-dataset-items"
    headers = {
        "Authorization": f"Bearer {APIFY_TOKEN}",
        "Content-Type": "application/json",
    }
    payload = {
        "query": query,
        "queryType": "Latest",
        "maxItems": max_items,
    }

    print(f"Memanggil Apify getanyapi untuk {app_key} ({since_date or 'awal'} s/d {until_date or 'terbaru'}, maks={max_items})...")

    # mencoba mengirim request ke api apify dan menangkap kendala jaringan atau batas plan
    try:
        resp = requests.post(
            endpoint,
            headers=headers,
            params={"timeout": 240},
            json=payload,
            timeout=260,
        )
        if resp.status_code not in (200, 201):
            print(f"Apify getanyapi gagal (HTTP {resp.status_code}): {resp.text[:300]}")
            return None
        items = resp.json()
    except Exception as e:
        print(f"Gagal memanggil Apify getanyapi untuk {app_key}: {e}")
        return None

    tweets = []
    if isinstance(items, list):
        for it in items:
            if isinstance(it, dict) and (it.get("text") or it.get("fullText") or it.get("full_text")):
                tweets.append(it)

    if not tweets:
        print(f"Tidak ada tweet yang kembali dari getanyapi untuk {app_key}.")
        return None

    date_tag = f"{since_date or 'all'}_{until_date or 'now'}".replace("-", "")
    output_filename = f"twitter_{app_key}_getanyapi_{date_tag}.json"
    output_path = os.path.join(RAW_DROPS_DIR, output_filename)

    # menyimpan hasil json mentah ke folder data/raw_drops
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(tweets, f, indent=2, ensure_ascii=False)

    print(f"Berhasil menyimpan {len(tweets)} tweet ke {output_filename}.")
    return output_path


def run_apify_memo23(app_key, since_date=None, until_date=None, max_tweets=100, custom_query=None):
    # memastikan folder dan token apify sudah tersedia sebelum memanggil rest api
    ensure_data_folders()

    if not APIFY_TOKEN:
        print("APIFY_TOKEN masih kosong di .env, melewati penarikan Apify memo23.")
        return None

    base_query = custom_query if custom_query else TWITTER_QUERIES[app_key]
    query = base_query
    if since_date:
        query = f"{query} since:{since_date}"
    if until_date:
        query = f"{query} until:{until_date}"

    endpoint = "https://api.apify.com/v2/acts/memo23~x-twitter-search-scraper/run-sync-get-dataset-items"
    headers = {
        "Authorization": f"Bearer {APIFY_TOKEN}",
        "Content-Type": "application/json",
    }
    payload = {
        "searchQueries": [query],
        "searchType": "Latest",
        "maxTweetsPerQuery": max_tweets,
        "excludeRetweets": True,
    }

    print(f"Memanggil Apify memo23 untuk {app_key} ({since_date or 'awal'} s/d {until_date or 'terbaru'}, maks={max_tweets})...")

    # mencoba mengirim request ke api apify dan menangkap kendala jaringan atau batas plan
    try:
        resp = requests.post(
            endpoint,
            headers=headers,
            params={"timeout": 180},
            json=payload,
            timeout=200,
        )
        if resp.status_code not in (200, 201):
            print(f"Apify memo23 gagal (HTTP {resp.status_code}): {resp.text[:300]}")
            return None
        items = resp.json()
    except Exception as e:
        print(f"Gagal memanggil Apify memo23 untuk {app_key}: {e}")
        return None

    # menyaring hanya item bertipe tweet agar tidak tercampur pesan metadata
    tweets = []
    if isinstance(items, list):
        for it in items:
            if isinstance(it, dict) and (it.get("text") or it.get("fullText") or it.get("full_text")):
                tweets.append(it)

    if not tweets:
        print(f"Tidak ada tweet yang kembali dari memo23 untuk {app_key} ({since_date} s/d {until_date}).")
        return None

    date_tag = f"{since_date or 'all'}_{until_date or 'now'}".replace("-", "")
    output_filename = f"twitter_{app_key}_memo23_{date_tag}.json"
    output_path = os.path.join(RAW_DROPS_DIR, output_filename)

    # menyimpan hasil json mentah ke folder data/raw_drops
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(tweets, f, indent=2, ensure_ascii=False)

    print(f"Berhasil menyimpan {len(tweets)} tweet ke {output_filename}.")
    return output_path


def run_memo23_daily_batch(date_windows=None, max_tweets=100, pause_seconds=3):
    # menjalankan beberapa potongan tanggal sekaligus untuk gemini dan chatgpt (maks 10 run/hari di free plan)
    windows = date_windows if date_windows else MEMO23_DATE_WINDOWS
    saved_files = []

    for since_date, until_date in windows:
        for app_key in ["gemini", "chatgpt"]:
            path = run_apify_memo23(
                app_key=app_key,
                since_date=since_date,
                until_date=until_date,
                max_tweets=max_tweets,
            )
            if path:
                saved_files.append(path)
            time.sleep(pause_seconds)

    print(f"Batch memo23 selesai: {len(saved_files)} file tersimpan di data/raw_drops.")
    return saved_files


def run_tweet_harvest(app_key, limit=TWITTER_LIMIT_PER_APP, custom_query=None):
    # memastikan folder penyimpanan sudah siap sebelum menjalankan tweet-harvest
    ensure_data_folders()

    if not TWITTER_AUTH_TOKEN:
        print("TWITTER_AUTH_TOKEN masih kosong di .env, melewati penarikan X live.")
        return None

    if app_key not in TWITTER_QUERIES and not custom_query:
        print(f"Query default tidak ditemukan untuk app_key={app_key}.")
        return None

    query = custom_query if custom_query else TWITTER_QUERIES[app_key]
    timestamp_tag = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_filename = f"twitter_{app_key}_{timestamp_tag}.csv"

    npx_path = shutil.which("npx") or "npx.cmd"
    cmd = [
        npx_path,
        "-y",
        "tweet-harvest@2.7.1",
        "-o",
        output_filename,
        "-s",
        query,
        "--tab",
        "LATEST",
        "-l",
        str(limit),
        "--token",
        TWITTER_AUTH_TOKEN,
    ]

    print(f"Menjalankan tweet-harvest untuk {app_key} (target={limit} tweet)...")
    print(f"Query yang dipakai: {query}")

    # mencoba menjalankan npx tweet-harvest dan menangkap error kalau gagal atau timeout
    try:
        result = subprocess.run(
            cmd,
            cwd=BASE_DIR,
            timeout=300,
            check=False,
        )
        if result.returncode != 0:
            print(f"tweet-harvest selesai dengan kode {result.returncode}, cek output di atas.")
    except Exception as e:
        print(f"Gagal menjalankan tweet-harvest untuk {app_key}: {e}")
        return None

    # memindahkan hasil csv dari folder bawaan tweets-data ke data/raw_drops
    default_output = os.path.join(BASE_DIR, "tweets-data", output_filename)
    target_path = os.path.join(RAW_DROPS_DIR, output_filename)

    if os.path.exists(default_output):
        shutil.move(default_output, target_path)
        print(f"File hasil scraping dipindahkan ke: {target_path}")
        return target_path

    if os.path.exists(target_path):
        return target_path

    print(f"File output {output_filename} tidak ditemukan setelah tweet-harvest selesai.")
    return None


def pick_first_value(rec, column_names, default=""):
    # memilih nilai teks pertama yang tidak kosong dari beberapa kemungkinan nama kolom
    for col in column_names:
        if col in rec and pd.notna(rec[col]):
            val = str(rec[col]).strip()
            if val != "" and val.lower() != "nan":
                return val
    return default


def parse_social_file(file_path):
    # membaca satu file csv atau json hasil x/threads lalu merapikan ke skema bronze_social_posts
    filename = os.path.basename(file_path)
    platform, app_key = detect_app_and_platform(filename)

    if app_key is None or app_key not in TARGET_APPS:
        print(f"Melewati file {filename} karena nama file belum memuat kata 'gemini' atau 'chatgpt'.")
        return pd.DataFrame()

    try:
        if filename.lower().endswith(".json"):
            with open(file_path, "r", encoding="utf-8") as f:
                raw_json = json.load(f)
            raw_df = pd.DataFrame(raw_json)
        else:
            raw_df = pd.read_csv(file_path, dtype=str)
    except Exception as e:
        print(f"Gagal membaca file {filename}: {e}")
        return pd.DataFrame()

    if raw_df.empty:
        print(f"File {filename} kosong, melewati file ini.")
        return pd.DataFrame()

    prefix = "th" if platform == "threads" else "tw"
    app_name = TARGET_APPS[app_key]["app_name"]
    scraped_at = datetime.now(timezone.utc)
    rows = []

    # mengambil kolom penting dari variasi format apify scweet, memo23, tweet-harvest, atau threads
    for idx, rec in raw_df.iterrows():
        post_id = pick_first_value(
            rec,
            ["id_str", "tweet_id", "tweetId", "id", "post_code", "conversation_id_str", "conversation_id"],
            default=f"row_{idx}",
        )
        if post_id.startswith("tweet-"):
            post_id = post_id.replace("tweet-", "", 1)

        # memilih kolom text terlebih dulu karena di apify kolom text memuat teks utuh tidak terpotong
        full_text = pick_first_value(rec, ["text", "text_content", "full_text", "fullText", "caption"], default="")
        if full_text == "":
            continue

        raw_created = pick_first_value(
            rec,
            ["created_at", "createdAt", "createdUtc", "published_at", "timestamp"],
            default=None,
        )
        created_at = normalize_timestamp_text(raw_created)
        username = pick_first_value(
            rec,
            ["handle", "username", "authorUsername", "authorHandle", "author/userName", "screen_name", "user_id_str"],
            default="",
        )
        post_url = pick_first_value(rec, ["tweet_url", "post_url", "url", "twitterUrl"], default=None)
        lang_code = pick_first_value(rec, ["lang", "language"], default="")

        fav_count = to_int_safe(pick_first_value(rec, ["favorite_count", "likeCount", "likes", "like_count"], default="0"))
        rt_count = to_int_safe(pick_first_value(rec, ["retweet_count", "retweetCount", "retweets", "repost_count"], default="0"))
        reply_count = to_int_safe(pick_first_value(rec, ["reply_count", "replyCount", "replies"], default="0"))
        quote_count = to_int_safe(pick_first_value(rec, ["quote_count", "quoteCount", "quotes"], default="0"))
        view_count = to_int_safe(pick_first_value(rec, ["view_count", "viewCount", "views"], default="0"))

        rows.append(
            {
                "bronze_row_id": f"{prefix}_{app_key}_{post_id}",
                "post_id": post_id,
                "source_platform": platform,
                "app_key": app_key,
                "app_name": app_name,
                "source_file": filename,
                "username": username,
                "lang": lang_code,
                "full_text": full_text,
                "created_at": created_at,
                "favorite_count": fav_count,
                "retweet_count": rt_count,
                "reply_count": reply_count,
                "quote_count": quote_count,
                "view_count": view_count,
                "post_url": post_url,
                "scraped_at_utc": scraped_at,
            }
        )

    df_parsed = pd.DataFrame(rows)
    print(f"Berhasil membaca {len(df_parsed)} baris dari {filename} ({platform} / {app_key}).")
    return df_parsed


def load_social_drops():
    # mengecek folder data/raw_drops dan memuat semua file csv atau json x/threads yang tersedia
    ensure_data_folders()

    drop_files = []
    for name in sorted(os.listdir(RAW_DROPS_DIR)):
        lower = name.lower()
        if lower.endswith(".csv") or lower.endswith(".json"):
            drop_files.append(os.path.join(RAW_DROPS_DIR, name))

    if not drop_files:
        print("Belum ada file CSV/JSON di data/raw_drops, melewati sumber X/Threads untuk sementara.")
        return pd.DataFrame()

    parts = []
    for path in drop_files:
        df_part = parse_social_file(path)
        if not df_part.empty:
            parts.append(df_part)

    if not parts:
        print("Semua file di data/raw_drops kosong atau tidak valid.")
        return pd.DataFrame()

    df_all = pd.concat(parts, ignore_index=True)
    # menghapus baris duplikat jika ada tweet yang sama di beberapa batch file
    before_count = len(df_all)
    df_all = df_all.drop_duplicates(subset=["bronze_row_id"], keep="first").reset_index(drop=True)
    if len(df_all) < before_count:
        print(f"Menghapus {before_count - len(df_all)} duplikat antar file sosial media.")

    print(f"Total data sosial media terbaca: {len(df_all)} baris.")
    return df_all


def extract_all_social(run_live=ENABLE_TWITTER_SCRAPE, limit=TWITTER_LIMIT_PER_APP):
    # menjalankan penarikan x live jika diaktifkan lalu membaca seluruh csv dari data/raw_drops
    ensure_data_folders()

    if run_live:
        for app_key in TARGET_APPS:
            run_tweet_harvest(app_key=app_key, limit=limit)
    else:
        print("Mode live scraping X tidak aktif, langsung mengecek file CSV di data/raw_drops.")

    return load_social_drops()
