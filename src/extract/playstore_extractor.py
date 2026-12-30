from datetime import datetime, timezone
import time
import pandas as pd
from google_play_scraper import Sort, app, reviews

from src.utils.config import (
    PLAYSTORE_BATCH_SIZE,
    PLAYSTORE_COUNTRY,
    PLAYSTORE_LANG,
    PLAYSTORE_NEWEST_COUNT,
    PLAYSTORE_RELEVANT_COUNT,
    PLAYSTORE_SLEEP_SECONDS,
    TARGET_APPS,
)


def fetch_app_metadata():
    # mengambil metadata global aplikasi dan distribusi bintang 1 sampai 5
    rows = []
    scraped_at = datetime.now(timezone.utc)

    for app_key, info in TARGET_APPS.items():
        playstore_id = info["playstore_id"]
        print(f"Mengambil metadata {info['app_name']} ({playstore_id})...")

        try:
            data = app(playstore_id, lang=PLAYSTORE_LANG, country=PLAYSTORE_COUNTRY)
        except Exception as e:
            print(f"Gagal mengambil metadata {info['app_name']}: {e}")
            continue

        histogram = data.get("histogram") or [0, 0, 0, 0, 0]
        if len(histogram) < 5:
            histogram = [0, 0, 0, 0, 0]

        rows.append(
            {
                "app_key": app_key,
                "app_name": info["app_name"],
                "playstore_id": playstore_id,
                "developer": info["developer"],
                "store_score": data.get("score"),
                "store_ratings_total": data.get("ratings"),
                "store_reviews_total": data.get("reviews"),
                "installs": data.get("installs"),
                "current_version": data.get("version"),
                "last_updated_epoch": data.get("updated"),
                "histogram_1": histogram[0],
                "histogram_2": histogram[1],
                "histogram_3": histogram[2],
                "histogram_4": histogram[3],
                "histogram_5": histogram[4],
                "scraped_at_utc": scraped_at,
            }
        )

    return pd.DataFrame(rows)


def scrape_playstore_cohort(app_key, sort_name, target_count, batch_size=PLAYSTORE_BATCH_SIZE):
    # menyiapkan konfigurasi aplikasi dan metode pengurutan play store
    info = TARGET_APPS[app_key]
    playstore_id = info["playstore_id"]

    if sort_name == "newest":
        sort_mode = Sort.NEWEST
    elif sort_name == "most_relevant":
        sort_mode = Sort.MOST_RELEVANT
    else:
        raise ValueError(f"sort_name tidak dikenali: {sort_name}")

    collected = []
    continuation_token = None
    batch_num = 0
    last_printed = 0
    scraped_at = datetime.now(timezone.utc)

    print(f"Mulai menarik {target_count} ulasan {info['app_name']} (cohort={sort_name})...")

    # menarik ulasan secara bertahap per batch sampai target terpenuhi atau token habis
    while len(collected) < target_count:
        sisa = target_count - len(collected)
        current_count = min(batch_size, sisa)
        batch_num += 1

        batch_reviews = None
        next_token = None

        # mencoba request batch dengan retry sederhana kalau koneksi terputus
        for attempt in range(1, 4):
            try:
                batch_reviews, next_token = reviews(
                    playstore_id,
                    lang=PLAYSTORE_LANG,
                    country=PLAYSTORE_COUNTRY,
                    sort=sort_mode,
                    count=current_count,
                    continuation_token=continuation_token,
                )
                break
            except Exception as e:
                wait_seconds = 2 * attempt
                print(
                    f"Gagal pada batch {batch_num} (percobaan {attempt}/3): {e}. "
                    f"Menunggu {wait_seconds} detik..."
                )
                time.sleep(wait_seconds)

        if not batch_reviews:
            print(f"Batch {batch_num} kosong atau gagal diambil, menghentikan penarikan.")
            break

        # menyusun setiap ulasan mentah dengan penanda cohort dan kunci unik bronze
        for item in batch_reviews:
            review_id = item.get("reviewId")
            if not review_id:
                continue

            collected.append(
                {
                    "bronze_row_id": f"ps_{app_key}_{sort_name}_{review_id}",
                    "review_id": review_id,
                    "source_platform": "playstore",
                    "app_key": app_key,
                    "app_name": info["app_name"],
                    "playstore_id": playstore_id,
                    "sort_cohort": sort_name,
                    "user_name": item.get("userName"),
                    "user_image": item.get("userImage"),
                    "content": item.get("content"),
                    "score": item.get("score"),
                    "thumbs_up_count": item.get("thumbsUpCount"),
                    "review_created_version": item.get("reviewCreatedVersion"),
                    "app_version": item.get("appVersion"),
                    "at": item.get("at"),
                    "reply_content": item.get("replyContent"),
                    "replied_at": item.get("repliedAt"),
                    "scraped_at_utc": scraped_at,
                }
            )

        if len(collected) - last_printed >= 1000:
            print(f"  Progres {info['app_name']} ({sort_name}): {len(collected)}/{target_count} ulasan (batch {batch_num})")
            last_printed = len(collected)

        # menghentikan loop kalau server sudah tidak mengirim token halaman berikutnya
        if next_token is None:
            print(f"  Token halaman habis di batch {batch_num}, semua ulasan tersedia sudah terambil.")
            break

        continuation_token = next_token

        # memberi jeda singkat antar-batch agar tidak membebani server play store
        if len(collected) < target_count:
            time.sleep(PLAYSTORE_SLEEP_SECONDS)

    df_cohort = pd.DataFrame(collected)
    print(f"Selesai {info['app_name']} ({sort_name}): terkumpul {len(df_cohort)} ulasan dalam {batch_num} batch.")
    return df_cohort


def extract_all_playstore(
    newest_count=PLAYSTORE_NEWEST_COUNT,
    relevant_count=PLAYSTORE_RELEVANT_COUNT,
    batch_size=PLAYSTORE_BATCH_SIZE,
):
    # mengambil metadata lalu menggabungkan seluruh cohort ulasan untuk semua aplikasi target
    df_meta = fetch_app_metadata()
    all_parts = []

    for app_key in TARGET_APPS:
        if newest_count > 0:
            df_new = scrape_playstore_cohort(
                app_key=app_key,
                sort_name="newest",
                target_count=newest_count,
                batch_size=batch_size,
            )
            all_parts.append(df_new)

        if relevant_count > 0:
            df_rel = scrape_playstore_cohort(
                app_key=app_key,
                sort_name="most_relevant",
                target_count=relevant_count,
                batch_size=batch_size,
            )
            all_parts.append(df_rel)

    if all_parts:
        df_reviews = pd.concat(all_parts, ignore_index=True)
    else:
        df_reviews = pd.DataFrame()

    print(f"Total keseluruhan ulasan mentah Play Store: {len(df_reviews)} baris.")
    return df_meta, df_reviews
