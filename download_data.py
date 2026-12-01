#!/usr/bin/env python3
"""Download all BiomarkerKB datasets from https://data.biomarkerkb.org/.

The site (https://data.biomarkerkb.org/) is a React single-page app that talks to
a JSON dataset API under /dsapi. This script mirrors what the app does:

  1. POST /dsapi/dataset/getall           -> catalog of every dataset (bcoid, filename, ...)
  2. POST /dsapi/dataset/detail {bcoid}   -> per-dataset detail incl. a static "downloadurl"
  3. GET  <downloadurl>                    -> the actual data file (tsv / csv / json / gz)

Files are written to the ./data folder, and a data/manifest.json records what was
fetched (bcoid, title, filename, filetype, source URL, size, description).
"""

import json
import os
import ssl
import sys
import time
import urllib.request
import urllib.error

BASE = "https://data.biomarkerkb.org"
GETALL_URL = f"{BASE}/dsapi/dataset/getall"
DETAIL_URL = f"{BASE}/dsapi/dataset/detail"

DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json",
    "User-Agent": "biomarkerkb-downloader/1.0",
}

# Set to an unverified context by --insecure; None means default verification.
SSL_CONTEXT = None


def post_json(url, payload, retries=3, timeout=60):
    """POST a JSON body and return the parsed JSON response."""
    data = json.dumps(payload).encode("utf-8")
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, data=data, headers=HEADERS, method="POST")
            with urllib.request.urlopen(req, timeout=timeout, context=SSL_CONTEXT) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError) as e:
            last_err = e
            time.sleep(2 * attempt)
    raise RuntimeError(f"POST {url} failed after {retries} attempts: {last_err}")


def download_file(url, dest, retries=3, timeout=300):
    """Stream a URL to a local file."""
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": HEADERS["User-Agent"]})
            with urllib.request.urlopen(req, timeout=timeout, context=SSL_CONTEXT) as resp, \
                    open(dest, "wb") as fh:
                while True:
                    chunk = resp.read(1 << 16)
                    if not chunk:
                        break
                    fh.write(chunk)
            return os.path.getsize(dest)
        except (urllib.error.URLError, TimeoutError) as e:
            last_err = e
            time.sleep(2 * attempt)
    raise RuntimeError(f"GET {url} failed after {retries} attempts: {last_err}")


def main():
    global SSL_CONTEXT
    if "--insecure" in sys.argv[1:]:
        print("WARNING: SSL certificate verification is disabled.\n")
        SSL_CONTEXT = ssl._create_unverified_context()

    os.makedirs(DATA_DIR, exist_ok=True)

    print("Fetching dataset catalog ...")
    catalog = post_json(GETALL_URL, {})
    records = catalog.get("recordlist", [])
    print(f"Found {len(records)} datasets.\n")

    manifest = []
    failures = []

    for i, rec in enumerate(records, 1):
        bcoid = rec.get("bcoid")
        title = rec.get("title", "")
        filename = rec.get("filename", f"{bcoid}.dat")
        filetype = rec.get("filetype", "")

        print(f"[{i}/{len(records)}] {bcoid}  {filename}  ({filetype})")

        # Resolve the static download URL via the detail endpoint.
        try:
            detail = post_json(DETAIL_URL, {"bcoid": bcoid})
            extract = detail.get("record", {}).get("extract", {})
            rel_url = extract.get("downloadurl")
            if not rel_url:
                raise RuntimeError("no downloadurl in detail response")
        except Exception as e:  # noqa: BLE001
            print(f"    ! could not resolve download url: {e}")
            failures.append({"bcoid": bcoid, "filename": filename, "error": str(e)})
            continue

        src = rel_url if rel_url.startswith("http") else BASE + rel_url
        dest = os.path.join(DATA_DIR, filename)

        try:
            size = download_file(src, dest)
            print(f"    -> saved {filename}  ({size:,} bytes)")
        except Exception as e:  # noqa: BLE001
            print(f"    ! download failed: {e}")
            failures.append({"bcoid": bcoid, "filename": filename, "url": src, "error": str(e)})
            continue

        manifest.append({
            "bcoid": bcoid,
            "title": title,
            "filename": filename,
            "filetype": filetype,
            "source_url": src,
            "bytes": size,
            "description": rec.get("description", ""),
        })

    manifest_path = os.path.join(DATA_DIR, "manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, indent=2)

    print(f"\nDone. {len(manifest)} files downloaded to {DATA_DIR}")
    print(f"Manifest written to {manifest_path}")
    if failures:
        print(f"\n{len(failures)} dataset(s) failed:")
        for f in failures:
            print(f"  - {f['bcoid']} {f['filename']}: {f['error']}")
        sys.exit(1)


if __name__ == "__main__":
    main()
