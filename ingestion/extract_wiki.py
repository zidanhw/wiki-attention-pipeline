"""
EXTRACT (huruf E di ELT)
========================
Menarik data harian dari Wikimedia API untuk SEMUA artikel di seed
dbt/seeds/ref_articles.csv, lalu menyimpannya apa adanya sebagai Parquet
(landing zone) di data/raw/.

Yang ditarik per artikel:
  1. Pageviews harian (agent=user)              -> data/raw/pageviews/
  2. Jumlah edit harian                         -> data/raw/edits/
  3. Perubahan byte harian (net & absolut)      -> (digabung ke file edits)

Artikel yang pindah judul (dbt/seeds/ref_article_aliases.csv):
  pageviews judul lama ikut ditarik dengan article_id yang sama, HANYA sampai
  valid_to (hari sebelum judul baru dipakai). Edit tidak, karena riwayat edit
  sudah ikut pindah ke judul baru. Penjumlahan dilakukan di fct_pageviews_daily.

Cara pakai (di dalam container):
    python /opt/airflow/ingestion/extract_wiki.py                       # seluruh periode
    python /opt/airflow/ingestion/extract_wiki.py --start 2026-10-01 --end 2026-10-31
    python /opt/airflow/ingestion/extract_wiki.py --limit 3             # uji 3 artikel saja

Catatan penting tentang API:
  - Hari dengan 0 views / 0 edit TIDAK dikirim API. Mengisi 0 adalah tugas dbt.
  - Edits & bytes API maksimal ~1 tahun per request -> rentang dipecah per 360 hari.
"""
import argparse
import csv
import os
import sys
import time
import urllib.parse
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

# ---------------------------------------------------------------- konfigurasi
PROJECT = "id.wikipedia.org"
BASE = "https://wikimedia.org/api/rest_v1/metrics"
DEFAULT_START = "2024-09-22"   # 28 hari sebelum EV001 (untuk baseline)
DEFAULT_END = "2026-10-31"     # akhir periode analisis
SEED_ARTICLES = Path(os.environ.get("SEED_ARTICLES", "/opt/airflow/dbt/seeds/ref_articles.csv"))
SEED_ALIASES = Path(os.environ.get("SEED_ALIASES", "/opt/airflow/dbt/seeds/ref_article_aliases.csv"))
RAW_DIR = Path(os.environ.get("RAW_DIR", "/opt/airflow/data/raw"))
PAUSE = 0.2                    # jeda antar-request (sopan ke server Wikimedia)

UA = os.environ.get("WIKI_USER_AGENT", "")
if not UA or "example.com" in UA:
    sys.exit("Isi WIKI_USER_AGENT di file .env dengan email Anda dulu.")

session = requests.Session()
session.headers.update({"User-Agent": UA})


# ---------------------------------------------------------------- helper
def api_get(url, retries=5):
    """GET dengan retry. 404 = artikel/periode tanpa data -> dikembalikan {}.
    Yang dicoba ulang: server sibuk (429/5xx) DAN gangguan jaringan (timeout, koneksi putus)."""
    for attempt in range(retries):
        try:
            r = session.get(url, timeout=60)
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            if attempt == retries - 1:
                raise
            wait = 2 ** attempt
            print(f"    ! {type(e).__name__}, coba lagi dalam {wait} detik")
            time.sleep(wait)
            continue
        if r.status_code == 404:
            return {}
        if r.status_code in (429, 500, 502, 503, 504):
            wait = 2 ** attempt
            print(f"    ! HTTP {r.status_code}, coba lagi dalam {wait} detik")
            time.sleep(wait)
            continue
        r.raise_for_status()
        return r.json()
    r.raise_for_status()


def enc(title):
    """Judul -> format URL. safe='' supaya '/' ikut di-encode (contoh AR010)."""
    return urllib.parse.quote(title.replace(" ", "_"), safe="")


def ymd(d):
    return d.strftime("%Y%m%d")


def chunks(start, end, days=360):
    """Pecah [start, end] jadi potongan <= 360 hari (batas API edits ~1 tahun)."""
    s = start
    while s <= end:
        e = min(s + timedelta(days=days), end)
        yield s, e
        s = e + timedelta(days=1)


def load_articles(limit=None):
    with open(SEED_ARTICLES, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    return rows[:limit] if limit else rows


def load_aliases():
    """Judul lama artikel yang pindah judul -> {article_id: [(alias_title, valid_to), ...]}.
    File tidak ada -> {} (extract berjalan seperti biasa)."""
    if not SEED_ALIASES.exists():
        return {}
    out = {}
    with open(SEED_ALIASES, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            out.setdefault(r["article_id"], []).append(
                (r["alias_title"], date.fromisoformat(r["valid_to"])))
    return out


# ---------------------------------------------------------------- extract per sumber
def fetch_pageviews(art, start, end):
    url = (f"{BASE}/pageviews/per-article/{PROJECT}/all-access/user/"
           f"{enc(art['title'])}/daily/{ymd(start)}/{ymd(end)}")
    d = api_get(url)
    return [{"article_id": art["article_id"], "title": art["title"],
             "date": i["timestamp"][:8], "views": i["views"]}
            for i in d.get("items", [])]


def fetch_alias_pageviews(art, aliases, start, end):
    """Pageviews judul lama, hanya untuk rentang start .. min(end, valid_to).
    Run harian (rentang terbaru) otomatis tidak memanggil judul lama."""
    rows = []
    for alias_title, valid_to in aliases.get(art["article_id"], []):
        alias_end = min(end, valid_to)
        if start <= alias_end:
            alias = {"article_id": art["article_id"], "title": alias_title}
            rows += fetch_pageviews(alias, start, alias_end)
            time.sleep(PAUSE)
    return rows


def fetch_daily_results(path, art, start, end):
    """Edits & bytes-difference punya bentuk respons yang sama: items[].results[].
    Dikembalikan dict {tanggal: nilai}. Ujung rentang dibuat +1 hari karena
    ujung akhir API ini bisa bersifat eksklusif; kelebihan hari dibuang di bawah."""
    out = {}
    for s, e in chunks(start, end):
        url = (f"{BASE}/{path}/{PROJECT}/{enc(art['title'])}/all-editor-types/"
               f"daily/{ymd(s)}/{ymd(e + timedelta(days=1))}")
        for item in api_get(url).get("items", []):
            for res in item.get("results", []):
                day = res["timestamp"][:10].replace("-", "")
                value = next(v for k, v in res.items() if k != "timestamp")
                out[day] = value
        time.sleep(PAUSE)
    lo, hi = ymd(start), ymd(end)
    return {k: v for k, v in out.items() if lo <= k <= hi}


def fetch_edits(art, start, end):
    edits = fetch_daily_results("edits/per-page", art, start, end)
    net = fetch_daily_results("bytes-difference/net/per-page", art, start, end)
    absb = fetch_daily_results("bytes-difference/absolute/per-page", art, start, end)
    days = sorted(set(edits) | set(net) | set(absb))
    return [{"article_id": art["article_id"], "title": art["title"], "date": day,
             "edits": edits.get(day, 0), "net_bytes": net.get(day, 0),
             "abs_bytes": absb.get(day, 0)}
            for day in days]


# ---------------------------------------------------------------- main
def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start", default=DEFAULT_START, help="YYYY-MM-DD")
    p.add_argument("--end", default=DEFAULT_END, help="YYYY-MM-DD (inklusif)")
    p.add_argument("--limit", type=int, help="ambil N artikel pertama saja (uji coba)")
    p.add_argument("--only", choices=["all","pageviews","edits"], default="all", help="data yang ditarik (default: all)")
    a = p.parse_args()
    start, end = date.fromisoformat(a.start), date.fromisoformat(a.end)

    articles = load_articles(a.limit)
    aliases = load_aliases()
    print(f"Extract {len(articles)} artikel, {start} s.d. {end} "
          f"({len(aliases)} artikel punya judul lama)")

    pv_rows, ed_rows, kosong = [], [], []
    for n, art in enumerate(articles, 1):
        pv, pv_alias, ed = [], [], []
        if a.only in ("all", "pageviews"):
            pv = fetch_pageviews(art, start, end)
            time.sleep(PAUSE)
            pv_alias = fetch_alias_pageviews(art, aliases, start, end)
            pv_rows += pv + pv_alias
            if not pv:
                kosong.append(f"{art['article_id']} {art['title']}")

        if a.only in ("all", "edits"):
            ed = fetch_edits(art, start, end)
            ed_rows += ed
            time.sleep(PAUSE)

        info_alias = f" (+{len(pv_alias)} judul lama)" if pv_alias else ""
        print(f"  [{n:>2}/{len(articles)}] {art['article_id']} {art['title'][:45]:<45} "
                f"views: {len(pv):>3} hari{info_alias} | edit: {len(ed):>3} hari")

    extracted_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    tag = f"{ymd(start)}_{ymd(end)}"
    targets = []
    if a.only in ("all", "pageviews"):
        targets.append(("pageviews", pv_rows))
    if a.only in ("all", "edits"):
        targets.append(("edits", ed_rows))

    for name, rows in targets:
        df = pd.DataFrame(rows)
        df["extracted_at"] = extracted_at
        out = RAW_DIR / name / f"{name}_{tag}.parquet"
        out.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(out, index=False)   # file dengan rentang sama ditimpa -> idempoten
        print(f"Tersimpan {len(df):>6} baris -> {out}")

    if kosong:
        print("\nPERHATIAN, artikel tanpa pageviews sama sekali (cek judulnya):")
        for k in kosong:
            print("  -", k)


if __name__ == "__main__":
    main()
