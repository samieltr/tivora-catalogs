#!/usr/bin/env python3
"""
Tivora Global Catalog Sync Script (1M+ User CDN Pipeline)

Fetches regional Movie/TV & Rent/Buy catalogs once per 12h from TMDB across all
14 supported countries and writes compact JSON files into catalog-sync/output/.
Served via GitHub + jsDelivr global CDN so 1M+ TV boxes generate ~280 TMDB calls/day
total instead of per-device API calls, while keeping TMDB credentials out of the APK.
"""

import argparse
import datetime
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

REGIONS = [
    ("TR", "tr-TR", [8, 119, 337, 1899]),
    ("US", "en-US", [8, 9, 337, 1899]),
    ("GB", "en-GB", [8, 9, 337, 350]),
    ("DE", "de-DE", [8, 9, 337, 350]),
    ("FR", "fr-FR", [8, 119, 337, 350]),
    ("ES", "es-ES", [8, 119, 337, 1899]),
    ("IT", "it-IT", [8, 119, 337, 350]),
    ("NL", "nl-NL", [8, 119, 337, 1899]),
    ("CA", "en-CA", [8, 119, 337, 350]),
    ("AU", "en-AU", [8, 119, 337, 350]),
    ("BR", "pt-BR", [8, 119, 337, 1899]),
    ("JP", "ja-JP", [8, 9, 337, 350]),
    ("KR", "ko-KR", [8, 119, 337, 350]),
    ("IN", "en-IN", [8, 119, 122, 350]),
]

PROVIDERS = {
    8: ("Netflix", "com.netflix.ninja", "flatrate"),
    9: ("Prime Video", "com.amazon.amazonvideo.livingroom", "flatrate"),
    119: ("Prime Video", "com.amazon.amazonvideo.livingroom", "flatrate"),
    337: ("Disney+", "com.disney.disneyplus", "flatrate"),
    1899: ("Max", "com.wbd.stream", "flatrate"),
    350: ("Apple TV+", "com.apple.atve.androidtv.appletv", "flatrate"),
    122: ("Disney+", "com.disney.disneyplus", "flatrate"),
    3: ("Google TV", "com.google.android.videos", "rent|buy"),
    2: ("Apple TV", "com.apple.atve.androidtv.appletv", "rent|buy"),
}

GENRE_MAP = {
    28: "Action",
    10759: "Action",
    12: "Adventure",
    16: "Animation",
    35: "Comedy",
    80: "Crime",
    99: "Documentary",
    18: "Drama",
    10751: "Family",
    14: "Sci-Fi",
    10765: "Sci-Fi",
    36: "History",
    27: "Horror",
    9648: "Mystery",
    10749: "Romance",
    878: "Sci-Fi",
    53: "Thriller",
    10752: "War",
}


def deep_link_for(package_name: str, title: str) -> str:
    q = urllib.parse.quote_plus(title)
    if package_name == "com.google.android.videos":
        return f"https://play.google.com/store/search?q={q}&c=movies"
    if package_name == "com.apple.atve.androidtv.appletv":
        return f"https://tv.apple.com/search?term={q}"
    if package_name == "com.amazon.amazonvideo.livingroom":
        return f"https://app.primevideo.com/search?phrase={q}"
    if package_name == "com.netflix.ninja":
        return f"https://www.netflix.com/search?q={q}"
    if package_name == "com.disney.disneyplus":
        return f"https://www.disneyplus.com/search?q={q}"
    if package_name == "com.wbd.stream":
        return f"https://play.max.com/search?q={q}"
    return f"https://play.google.com/store/search?q={q}&c=movies"


def tmdb_get(path_and_query: str, token: str, api_key: str) -> dict:
    base = f"https://api.themoviedb.org/3{path_and_query}"
    headers = {"Accept": "application/json", "User-Agent": "TivoraCatalogSync/1.0"}
    url = base
    if token:
        headers["Authorization"] = f"Bearer {token}"
    elif api_key:
        sep = "&" if "?" in base else "?"
        url = f"{base}{sep}api_key={urllib.parse.quote_plus(api_key)}"
    else:
        raise RuntimeError("Missing TMDB_READ_TOKEN or TMDB_API_KEY")

    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=12) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_provider_items(
    media_type: str,
    provider_id: int,
    watch_region: str,
    tmdb_lang: str,
    token: str,
    api_key: str,
) -> list:
    name, pkg, monetization = PROVIDERS[provider_id]
    enc_monetization = urllib.parse.quote(monetization, safe="")
    path = (
        f"/discover/{media_type}?language={tmdb_lang}&watch_region={watch_region}"
        f"&with_watch_providers={provider_id}"
        f"&with_watch_monetization_types={enc_monetization}"
        f"&sort_by=popularity.desc&page=1"
    )
    try:
        data = tmdb_get(path, token, api_key)
    except Exception as exc:
        print(f"  WARN {watch_region} {media_type} p={provider_id}: {exc}", file=sys.stderr)
        return []

    is_movie = media_type == "movie"
    out = []
    for obj in (data.get("results") or [])[:16]:
        tmdb_id = obj.get("id") or 0
        title = (obj.get("title") if is_movie else obj.get("name") or "").strip()
        if not tmdb_id or not title:
            continue

        backdrop_path = obj.get("backdrop_path") or ""
        poster_path = obj.get("poster_path") or ""
        desc = (obj.get("overview") or "").strip()
        date_str = (obj.get("release_date") if is_movie else obj.get("first_air_date") or "")
        year = date_str[:4]
        vote = float(obj.get("vote_average") or 0.0)
        rating = f"{vote:.1f}" if vote > 0.1 else ""
        genres = ", ".join(
            dict.fromkeys(
                GENRE_MAP[g]
                for g in (obj.get("genre_ids") or [])[:3]
                if g in GENRE_MAP
            )
        )

        out.append(
            {
                "id": f"tmdb:{media_type}:{tmdb_id}",
                "title": title,
                "type": "movie" if is_movie else "series",
                "platformName": name,
                "targetPackage": pkg,
                "deepLinkUrl": deep_link_for(pkg, title),
                "trailerYoutubeId": None,
                "backdropUrl": f"https://image.tmdb.org/t/p/w1280{backdrop_path}"
                if backdrop_path.startswith("/")
                else None,
                "posterUrl": f"https://image.tmdb.org/t/p/w500{poster_path}"
                if poster_path.startswith("/")
                else None,
                "description": desc,
                "year": year,
                "rating": rating,
                "genres": genres,
            }
        )
    return out


def merge_round_robin(pools: list, combined: list, seen: set, limit: int) -> None:
    if not pools:
        return
    max_len = max(len(p) for p in pools)
    for idx in range(max_len):
        for pool in pools:
            if idx < len(pool):
                item = pool[idx]
                if item["id"] not in seen:
                    seen.add(item["id"])
                    combined.append(item)
                    if len(combined) >= limit:
                        return


def sync_region(code: str, tmdb_lang: str, sub_ids: list, token: str, api_key: str) -> list:
    sub_pools = []
    for pid in sub_ids[:4]:
        if pid not in PROVIDERS:
            continue
        sub_pools.append(fetch_provider_items("movie", pid, code, tmdb_lang, token, api_key))
        sub_pools.append(fetch_provider_items("tv", pid, code, tmdb_lang, token, api_key))
    sub_pools = [p for p in sub_pools if p]

    rent_pools = [
        fetch_provider_items("movie", 3, code, tmdb_lang, token, api_key),
        fetch_provider_items("movie", 2, code, tmdb_lang, token, api_key),
    ]
    rent_pools = [p for p in rent_pools if p]

    combined = []
    seen = set()
    merge_round_robin(sub_pools, combined, seen, 48)
    merge_round_robin(rent_pools, combined, seen, 60)
    return combined


def main() -> int:
    parser = argparse.ArgumentParser(description="Sync Tivora regional TMDB catalogs")
    parser.add_argument(
        "--out-dir",
        default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "output"),
        help="Directory to write catalog_<CODE>.json files",
    )
    args = parser.parse_args()

    token = os.environ.get("TMDB_READ_TOKEN", "").strip()
    api_key = os.environ.get("TMDB_API_KEY", "").strip()
    if not token and not api_key:
        print("ERROR: Set TMDB_READ_TOKEN or TMDB_API_KEY in environment.", file=sys.stderr)
        return 1

    os.makedirs(args.out_dir, exist_ok=True)
    counts = {}

    for code, lang, sub_ids in REGIONS:
        items = sync_region(code, lang, sub_ids, token, api_key)
        counts[code] = len(items)
        out_path = os.path.join(args.out_dir, f"catalog_{code}.json")
        if items:
            with open(out_path, "w", encoding="utf-8") as f:
                json.dump(items, f, ensure_ascii=False, separators=(",", ":"))
        print(f"Synced {code} ({lang}): {len(items)} items")

    meta = {
        "updatedAtUtc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "regions": counts,
    }
    with open(os.path.join(args.out_dir, "meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
