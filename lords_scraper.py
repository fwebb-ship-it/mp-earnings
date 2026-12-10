#!/usr/bin/env python3
"""Track the House of Lords Register of Interests.

Unlike the Commons RMFI there is no bulk CSV release, so this pulls the
register through the official Members API: enumerate current peers, then
fetch each peer's registered interests. Interest IDs are stable, so new,
amended and ceased entries can be detected directly rather than by hashing.

Note: the Lords register rarely includes monetary amounts (peers are not
required to declare how much they earn), so `value` is only populated where
a GBP figure appears in the free text.
"""
import re
import json
import time
import sqlite3
from datetime import datetime
from pathlib import Path

import requests

API_BASE = "https://members-api.parliament.uk/api"
HOUSE_LORDS = 2
PAGE_SIZE = 20
REQUEST_DELAY = 0.1  # be polite to the API

DB_PATH = Path("data/mp_earnings.db")
DATA_DIR = Path("data")
OUTPUT_DIR = Path("outputs")

session = requests.Session()
session.headers["User-Agent"] = "mp-earnings-tracker (register of interests monitor)"


def setup_directories():
    DATA_DIR.mkdir(exist_ok=True)
    OUTPUT_DIR.mkdir(exist_ok=True)


def get_json(url, params=None, retries=3):
    for attempt in range(retries):
        try:
            resp = session.get(url, params=params, timeout=30)
            if resp.status_code == 200:
                return resp.json()
            print(f"  HTTP {resp.status_code} for {url}")
        except Exception as e:
            print(f"  Error ({attempt + 1}/{retries}) for {url}: {e}")
        time.sleep(1 + attempt)
    return None


def fetch_current_lords():
    """All current members of the House of Lords."""
    members = []
    skip = 0
    while True:
        data = get_json(f"{API_BASE}/Members/Search", params={
            "House": HOUSE_LORDS, "IsCurrentMember": "true",
            "skip": skip, "take": PAGE_SIZE,
        })
        if data is None:
            break
        for item in data.get("items", []):
            v = item["value"]
            members.append({
                "member_id": v["id"],
                "name": v["nameDisplayAs"],
                "party": (v.get("latestParty") or {}).get("name"),
            })
        total = data.get("totalResults", 0)
        skip += PAGE_SIZE
        if skip >= total:
            break
        time.sleep(REQUEST_DELAY)
    return members


def fetch_member_interests(member_id):
    """Registered interests for one peer, flattened across categories."""
    data = get_json(f"{API_BASE}/Members/{member_id}/RegisteredInterests")
    if data is None:
        return []
    entries = []
    for cat in data.get("value", []):
        for interest in cat.get("interests", []):
            entries.append({
                "interest_id": interest["id"],
                "category": cat.get("name"),
                "interest": interest.get("interest"),
                "created": interest.get("createdWhen"),
                "last_amended": interest.get("lastAmendedWhen"),
                "deleted": interest.get("deletedWhen"),
                "is_correction": bool(interest.get("isCorrection")),
            })
            for child in interest.get("childInterests") or []:
                entries.append({
                    "interest_id": child["id"],
                    "category": cat.get("name"),
                    "interest": child.get("interest"),
                    "created": child.get("createdWhen"),
                    "last_amended": child.get("lastAmendedWhen"),
                    "deleted": child.get("deletedWhen"),
                    "is_correction": bool(child.get("isCorrection")),
                })
    return entries


VALUE_RE = re.compile(r"£\s*([\d,]+(?:\.\d{1,2})?)")
CEASED_RE = re.compile(r"interest ceased", re.IGNORECASE)


def extract_value(text):
    """Largest GBP amount mentioned in the entry text, if any."""
    if not text:
        return None
    amounts = [float(m.replace(",", "")) for m in VALUE_RE.findall(text)]
    return max(amounts) if amounts else None


def init_lords_tables(conn):
    cursor = conn.cursor()
    cursor.execute("""CREATE TABLE IF NOT EXISTS lords_interests (
        interest_id INTEGER PRIMARY KEY, member_id INTEGER, member TEXT,
        party TEXT, category TEXT, interest TEXT, value REAL, ceased INTEGER,
        created TEXT, last_amended TEXT, deleted TEXT, is_correction INTEGER,
        raw_json TEXT, first_seen TEXT, last_seen TEXT)""")
    cursor.execute("""CREATE TABLE IF NOT EXISTS lords_changes (
        id INTEGER PRIMARY KEY AUTOINCREMENT, interest_id INTEGER,
        change_type TEXT, detected_at TEXT, old_value TEXT, new_value TEXT,
        member TEXT, category TEXT)""")
    conn.commit()


def sync_lords_to_database(conn, members):
    cursor = conn.cursor()
    now = datetime.now().isoformat()
    stats = {"members": 0, "total": 0, "new": 0, "amended": 0, "ceased": 0}

    for i, member in enumerate(members):
        entries = fetch_member_interests(member["member_id"])
        if entries:
            stats["members"] += 1
        if (i + 1) % 100 == 0:
            print(f"  ...{i + 1}/{len(members)} peers checked")
        time.sleep(REQUEST_DELAY)

        for e in entries:
            stats["total"] += 1
            value = extract_value(e["interest"])
            ceased = 1 if (e["deleted"] or CEASED_RE.search(e["interest"] or "")) else 0
            cursor.execute(
                "SELECT interest, ceased FROM lords_interests WHERE interest_id = ?",
                (e["interest_id"],))
            existing = cursor.fetchone()

            if existing is None:
                cursor.execute("""INSERT INTO lords_interests (interest_id, member_id,
                    member, party, category, interest, value, ceased, created,
                    last_amended, deleted, is_correction, raw_json, first_seen, last_seen)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (e["interest_id"], member["member_id"], member["name"],
                     member["party"], e["category"], e["interest"], value, ceased,
                     e["created"], e["last_amended"], e["deleted"],
                     int(e["is_correction"]), json.dumps(e, default=str), now, now))
                cursor.execute("""INSERT INTO lords_changes (interest_id, change_type,
                    detected_at, new_value, member, category) VALUES (?, 'new', ?, ?, ?, ?)""",
                    (e["interest_id"], now, e["interest"], member["name"], e["category"]))
                stats["new"] += 1
            else:
                old_text, old_ceased = existing
                if old_text != e["interest"]:
                    cursor.execute("""INSERT INTO lords_changes (interest_id, change_type,
                        detected_at, old_value, new_value, member, category)
                        VALUES (?, 'amended', ?, ?, ?, ?, ?)""",
                        (e["interest_id"], now, old_text, e["interest"],
                         member["name"], e["category"]))
                    stats["amended"] += 1
                if not old_ceased and ceased:
                    cursor.execute("""INSERT INTO lords_changes (interest_id, change_type,
                        detected_at, new_value, member, category)
                        VALUES (?, 'ceased', ?, ?, ?, ?)""",
                        (e["interest_id"], now, e["interest"], member["name"], e["category"]))
                    stats["ceased"] += 1
                cursor.execute("""UPDATE lords_interests SET member = ?, party = ?,
                    category = ?, interest = ?, value = ?, ceased = ?, last_amended = ?,
                    deleted = ?, is_correction = ?, raw_json = ?, last_seen = ?
                    WHERE interest_id = ?""",
                    (member["name"], member["party"], e["category"], e["interest"],
                     value, ceased, e["last_amended"], e["deleted"],
                     int(e["is_correction"]), json.dumps(e, default=str), now,
                     e["interest_id"]))
        conn.commit()
    return stats


def export_lords_reports(conn):
    import pandas as pd
    pd.read_sql_query(
        """SELECT member, party, category, interest, value, ceased, created,
           last_amended, first_seen FROM lords_interests
           ORDER BY member, category""", conn).to_csv(
        OUTPUT_DIR / "lords_register_full.csv", index=False)
    pd.read_sql_query(
        """SELECT * FROM lords_changes ORDER BY detected_at DESC LIMIT 500""",
        conn).to_csv(OUTPUT_DIR / "lords_recent_changes.csv", index=False)
    pd.read_sql_query(
        """SELECT member, party, COUNT(*) as num_interests,
           SUM(CASE WHEN ceased = 0 THEN 1 ELSE 0 END) as active_interests
           FROM lords_interests GROUP BY member
           ORDER BY active_interests DESC""", conn).to_csv(
        OUTPUT_DIR / "lords_interest_counts.csv", index=False)
    print(f"Lords reports exported to {OUTPUT_DIR}/")


def run_sync():
    print("=" * 60)
    print(f"Lords Register Scraper - {datetime.now().strftime('%Y-%m-%d %H:%M')}")
    print("=" * 60)
    setup_directories()
    conn = sqlite3.connect(DB_PATH)
    init_lords_tables(conn)
    print("\n📥 Fetching current members of the House of Lords...")
    members = fetch_current_lords()
    print(f"  -> {len(members)} peers")
    print("\n📥 Fetching registered interests (this takes a few minutes)...")
    stats = sync_lords_to_database(conn, members)
    print(f"\n✅ Sync complete! Peers with interests: {stats['members']}, "
          f"entries: {stats['total']}, new: {stats['new']}, "
          f"amended: {stats['amended']}, ceased: {stats['ceased']}")
    print("\n📊 Generating reports...")
    export_lords_reports(conn)
    conn.close()


if __name__ == "__main__":
    run_sync()
