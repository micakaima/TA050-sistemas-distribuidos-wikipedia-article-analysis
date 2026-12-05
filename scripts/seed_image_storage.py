#!/usr/bin/env python3
"""
Uso:
  python3 scripts/seed_image_storage.py --input-dir data/input --storage-dir data/storage/images
"""

import argparse
import datetime
import glob
import os
import sys
import time
import urllib.error
import urllib.request

import pyarrow.parquet as pq

USER_AGENT = "Wikipedia-Article-Analysis/1.0"
ERROR_404 = b"Status Not Found (Error 404)"
LIMIT_MS = int(datetime.datetime(2021, 1, 1, tzinfo=datetime.timezone.utc).timestamp() * 1000)

FNV_OFFSET = 0xCBF29CE484222325
FNV_PRIME = 0x100000001B3
MASK64 = (1 << 64) - 1


def fnv1a64(text):
    h = FNV_OFFSET
    for byte in text.encode("utf-8"):
        h ^= byte
        h = (h * FNV_PRIME) & MASK64
    return h


def base_path(storage_dir, image_url):
    return os.path.join(storage_dir, f"{fnv1a64(image_url):016x}")


def write_atomic(target, data):
    tmp = f"{target}.tmp-{os.getpid()}-{time.time_ns()}"
    try:
        with open(tmp, "xb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, target)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)
    dir_fd = os.open(os.path.dirname(target) or ".", os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def to_ms(value):
    if value is None:
        return None
    if isinstance(value, datetime.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=datetime.timezone.utc)
        return int(value.timestamp() * 1000)
    if isinstance(value, (int, float)):
        return int(value)
    return None


def collect_candidates(input_dir):
    files = sorted(glob.glob(os.path.join(input_dir, "**", "*.parquet"), recursive=True))
    print(f"Archivos parquet encontrados: {len(files)}")
    urls = {}
    for path in files:
        try:
            table = pq.read_table(path, columns=["identifier", "image", "sections", "date_modified"])
        except Exception as e:
            print(f"[!] No se pudo leer {path}: {e}")
            continue
        for row in table.to_pylist():
            ms = to_ms(row["date_modified"])
            if ms is None or ms >= LIMIT_MS:
                continue
            sections = (row["sections"] or "").lower()
            if "biography" not in sections and "biographie" not in sections:
                continue
            image = row["image"] if isinstance(row["image"], dict) else {}
            image_url = image.get("content_url") or ""
            if image_url:
                urls.setdefault(image_url, str(row["identifier"]))
    return urls


def retry_after_of(err, default):
    raw = (err.headers.get("Retry-After") or "").strip()
    try:
        return max(int(raw), 1)
    except ValueError:
        return default


def fetch(image_url, max_retries, timeout, default_retry_after):
    """Devuelve ("img", bytes), ("noimage", None) o ("skip", motivo)."""
    attempt = 0
    while attempt < max_retries:
        req = urllib.request.Request(image_url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read()
                if resp.status == 200 and body:
                    return "img", body
                reason = f"status={resp.status}"
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return "noimage", None
            if e.code == 429:
                wait = retry_after_of(e, default_retry_after)
                print(f"      429: esperando {wait}s (Retry-After)")
                time.sleep(wait)
                continue  # igual que el sistema: el 429 no consume reintentos
            reason = f"status={e.code}"
        except Exception as e:
            reason = str(e)
        attempt += 1
        if attempt < max_retries:
            time.sleep(2 ** (attempt - 1))
    return "skip", reason


def main():
    parser = argparse.ArgumentParser(description="Precarga el storage de imagenes del image_downloader")
    parser.add_argument("--input-dir", default="data/input")
    parser.add_argument("--storage-dir", default="data/storage/images")
    parser.add_argument("--delay", type=float, default=0.25, help="Pausa entre requests (s)")
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=10)
    parser.add_argument("--default-retry-after", type=int, default=5)
    args = parser.parse_args()

    os.makedirs(args.storage_dir, exist_ok=True)
    urls = collect_candidates(args.input_dir)
    missing = [
        (url, aid) for url, aid in urls.items()
        if not os.path.exists(base_path(args.storage_dir, url) + ".img")
        and not os.path.exists(base_path(args.storage_dir, url) + ".noimage")
    ]
    print(f"ImageURLs distintas: {len(urls)} | ya en storage: {len(urls) - len(missing)} | faltantes: {len(missing)}")

    saved = 0
    for idx, (url, aid) in enumerate(missing, 1):
        kind, payload = fetch(url, args.max_retries, args.timeout, args.default_retry_after)
        base = base_path(args.storage_dir, url)
        if kind == "img":
            write_atomic(base + ".img", payload)
            saved += 1
        elif kind == "noimage":
            write_atomic(base + ".noimage", ERROR_404)
            saved += 1
        print(f"[{idx}/{len(missing)}] article={aid} -> {kind}{'' if kind != 'skip' else f' ({payload})'}")
        time.sleep(args.delay)

    print(f"Guardados: {saved}/{len(missing)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
