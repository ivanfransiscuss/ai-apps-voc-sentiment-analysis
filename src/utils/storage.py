from datetime import datetime
import os
import numpy as np
import pandas as pd
from pymongo import MongoClient, ReplaceOne

from src.utils.config import MONGO_DB_NAME, MONGO_URI


def get_mongo_client():
    # mencoba koneksi ke mongodb lokal dengan batas waktu 3 detik
    try:
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
        client.admin.command("ping")
        return client, client[MONGO_DB_NAME]
    except Exception as e:
        print(f"Gagal connect ke MongoDB ({MONGO_URI}): {e}")
        return None, None


def clean_value_for_mongo(value):
    # membersihkan tipe data pandas atau numpy agar aman disimpan ke format bson mongodb
    if value is None or value is pd.NaT:
        return None
    if isinstance(value, dict):
        cleaned = {}
        for k, v in value.items():
            cleaned[str(k)] = clean_value_for_mongo(v)
        return cleaned
    if isinstance(value, (list, tuple)):
        return [clean_value_for_mongo(v) for v in value]
    if isinstance(value, np.ndarray):
        return [clean_value_for_mongo(v) for v in value.tolist()]
    if isinstance(value, np.bool_):
        return bool(value)
    if isinstance(value, np.integer):
        return int(value)
    if isinstance(value, (np.floating, float)):
        num = float(value)
        if np.isnan(num) or np.isinf(num):
            return None
        return num
    if isinstance(value, pd.Timestamp):
        if pd.isna(value):
            return None
        return value.to_pydatetime()
    if isinstance(value, datetime):
        return value
    try:
        if pd.isna(value):
            return None
    except Exception:
        pass
    return value


def clean_record_for_mongo(row_dict):
    # mengubah satu baris dictionary agar seluruh nilainya valid untuk mongodb
    doc = {}
    for key, val in row_dict.items():
        doc[str(key)] = clean_value_for_mongo(val)
    return doc


def save_dataframe(df, parquet_path, collection_name, key_col, index_cols=None, chunk_size=2000):
    # memastikan folder tujuan file parquet sudah ada
    parent_dir = os.path.dirname(parquet_path)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)

    # membuang duplikat key_col di dalam dataframe sebelum simpan agar upsert tidak bentrok
    if not df.empty and key_col in df.columns:
        before_len = len(df)
        df = df.drop_duplicates(subset=[key_col], keep="first").reset_index(drop=True)
        if len(df) < before_len:
            print(f"Menghapus {before_len - len(df)} duplikat {key_col} sebelum disimpan ke {collection_name}.")

    # menyimpan salinan lokal ke format parquet terlebih dulu
    df.to_parquet(parquet_path, index=False)
    print(f"Tersimpan {len(df)} baris ke file Parquet: {parquet_path}")

    mongo_upserted = 0
    if df.empty:
        print(f"Dataframe kosong, melewati penulisan ke koleksi MongoDB {collection_name}.")
        return {"rows_saved": 0, "mongo_upserted": 0, "collection": collection_name}

    client, db = get_mongo_client()
    if db is None:
        print(f"MongoDB tidak aktif, data hanya tersimpan di Parquet lokal ({parquet_path}).")
        return {"rows_saved": len(df), "mongo_upserted": 0, "collection": collection_name}

    try:
        col = db[collection_name]

        # membuat unique index pada key_col agar satu id tidak mungkin tersimpan ganda
        col.create_index(key_col, unique=True)
        if index_cols:
            for idx_col in index_cols:
                if idx_col != key_col and idx_col in df.columns:
                    col.create_index(idx_col)

        # mengirim data per chunk 2000 baris memakai ReplaceOne upsert agar hemat memori
        records = df.to_dict(orient="records")
        for start in range(0, len(records), chunk_size):
            chunk = records[start : start + chunk_size]
            operations = []
            for rec in chunk:
                doc = clean_record_for_mongo(rec)
                operations.append(
                    ReplaceOne(
                        {key_col: doc[key_col]},
                        doc,
                        upsert=True,
                    )
                )
            if operations:
                col.bulk_write(operations, ordered=False)
                mongo_upserted += len(operations)

        print(f"Berhasil upsert {mongo_upserted} dokumen ke MongoDB: {MONGO_DB_NAME}.{collection_name}")
    except Exception as e:
        print(f"Gagal menyimpan ke MongoDB ({collection_name}): {e}")
    finally:
        if client is not None:
            client.close()

    return {
        "rows_saved": len(df),
        "mongo_upserted": mongo_upserted,
        "collection": collection_name,
    }


def load_dataframe(parquet_path, collection_name):
    # membaca data dari file parquet lokal dulu karena jauh lebih cepat
    if os.path.exists(parquet_path):
        df = pd.read_parquet(parquet_path)
        print(f"Memuat {len(df)} baris dari Parquet: {parquet_path}")
        return df

    # mengambil data dari mongodb kalau file parquet lokal belum ada
    client, db = get_mongo_client()
    if db is None:
        raise FileNotFoundError(f"File {parquet_path} tidak ditemukan dan MongoDB tidak aktif.")

    try:
        docs = list(db[collection_name].find({}, {"_id": 0}))
        df = pd.DataFrame(docs)
        print(f"Memuat {len(df)} baris dari MongoDB: {MONGO_DB_NAME}.{collection_name}")
        return df
    finally:
        if client is not None:
            client.close()


def get_collection_counts():
    # mengecek jumlah dokumen di seluruh koleksi dalam database mongodb proyek
    client, db = get_mongo_client()
    if db is None:
        return {}

    try:
        counts = {}
        for name in sorted(db.list_collection_names()):
            counts[name] = db[name].count_documents({})
        return counts
    finally:
        if client is not None:
            client.close()
