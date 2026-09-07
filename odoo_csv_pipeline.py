"""
╔══════════════════════════════════════════════════════════════╗
║   ODOO → CSV PIPELINE — PROJECT MODULE                        ║
║   بسيط وسريع — بدون Spark / Delta / Java خالص                 ║
║                                                                ║
║   البيانات بتتكتب ملفات CSV في مجلد محلي:                     ║
║      ./csv_data/<table_name>.csv                              ║
║                                                                ║
║   Models: project.task, project.achievement                   ║
╚══════════════════════════════════════════════════════════════╝

تثبيت (مرة واحدة فقط):
    pip install pandas requests

تشغيل:
    python odoo_csv_pipeline.py
"""

import os
import sys
import warnings
import requests
import pandas as pd
from datetime import datetime

if sys.stdout.encoding is None or sys.stdout.encoding.lower() != "utf-8":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

warnings.filterwarnings("ignore", category=pd.errors.PerformanceWarning)

# ── LOCAL STORAGE ROOT ──────────────────────────────────────────
BASE_DIR = os.path.join(os.getcwd(), "csv_data")
os.makedirs(BASE_DIR, exist_ok=True)

# ── CONFIG ────────────────────────────────────────────────────
URL      = "https://hadi-bin-shujaa-live-18220308.dev.odoo.com"
DB       = "hadi-bin-shujaa-live-18220308"
USERNAME = os.environ.get("ODOO_USERNAME", "")
PASSWORD = os.environ.get("ODOO_PASSWORD", "")

if not PASSWORD:
    raise RuntimeError(
        "❌ ODOO_PASSWORD غير موجود. حدده كمتغير بيئة قبل التشغيل:\n"
        '   setx ODOO_PASSWORD "your_password_or_api_key"   (ثم افتح CMD جديد)'
    )

RUN_TIME = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
print(f"[START] Project pipeline started at: {RUN_TIME}")


# ── YEAR DEFINITIONS ──────────────────────────────────────────
YEARS = [
    {"label": "2024", "from": "2024-01-01 00:00:00", "to": "2024-12-31 23:59:59"},
    {"label": "2025", "from": "2025-01-01 00:00:00", "to": "2025-12-31 23:59:59"},
    {"label": "2026", "from": "2026-01-01 00:00:00", "to": "2026-12-31 23:59:59"},
]

# ── COMPANY MAPPING ─────────────────────────────────────────────
COMPANY_SUFFIX_MAP = {
    "شركة الراية النجدية للمقاولات": "al_raya",
    "Al Raya":                        "al_raya",
    "شركة هادي بن شجاع للمقاولات":   "bin_shujaa",
    "Main Branch":                    "bin_shujaa",
}
COMPANIES = {
    "al_raya":    "شركة الراية النجدية للمقاولات",
    "bin_shujaa": "شركة هادي بن شجاع للمقاولات",
}

# ── BLACKLISTED FIELDS ────────────────────────────────────────
BLACKLIST = {
    "message_has_sms_error", "message_follower_ids", "message_ids",
    "message_main_attachment_id", "website_message_ids", "activity_ids",
    "rating_ids", "rating_last_feedback", "rating_last_text",
    "rating_last_reset", "activity_state", "activity_user_id",
    "activity_type_id", "activity_type_icon", "activity_date_deadline",
    "my_activity_date_deadline", "activity_summary",
    "activity_exception_decoration", "activity_exception_icon",
    "activity_calendar_event_id",
}


# ═══════════════════════════════════════════════════════════════
# 1.  AUTHENTICATE
# ═══════════════════════════════════════════════════════════════
session = requests.Session()
auth_result = session.post(f"{URL}/web/session/authenticate", json={
    "jsonrpc": "2.0", "method": "call",
    "params": {"db": DB, "login": USERNAME, "password": PASSWORD}
}).json().get("result", {})

uid = auth_result.get("uid")
if not uid:
    raise RuntimeError("[ERROR] Authentication failed — check credentials.")
print(f"[OK] Logged in as UID: {uid}")


# ═══════════════════════════════════════════════════════════════
# 2.  FIELD DISCOVERY
# ═══════════════════════════════════════════════════════════════
def get_fields_full(model: str) -> dict:
    try:
        result = session.post(f"{URL}/web/dataset/call_kw", json={
            "jsonrpc": "2.0", "method": "call",
            "params": {
                "model": model, "method": "fields_get",
                "args": [], "kwargs": {
                    "attributes": ["string", "type"],
                    "context": {"allowed_company_ids": [1, 2]}
                }
            }
        }).json().get("result", {})
        return {
            fname: finfo for fname, finfo in result.items()
            if finfo.get("type") not in ("one2many", "many2many", "binary")
            and fname not in BLACKLIST
        }
    except Exception as exc:
        print(f"  [ERROR] get_fields_full error for {model}: {exc}")
        return {}


print("\n[INFO] Discovering fields for project.task and project.achievement...")
discovered_task_fields        = get_fields_full("project.task")
discovered_achievement_fields = get_fields_full("project.achievement")
print(f"  project.task fields: {len(discovered_task_fields)}")
print(f"  project.achievement fields: {len(discovered_achievement_fields)}")


# ═══════════════════════════════════════════════════════════════
# 3.  FETCH
# ═══════════════════════════════════════════════════════════════
def fetch_all(model: str, fields: list, date_field: str,
              date_from: str, date_to: str, batch_size: int = 1000) -> list:
    domain = [[date_field, ">=", date_from], [date_field, "<=", date_to]]
    fallback_used = False
    all_records, offset = [], 0

    while True:
        try:
            resp = session.post(f"{URL}/web/dataset/call_kw", json={
                "jsonrpc": "2.0", "method": "call",
                "params": {
                    "model": model, "method": "search_read",
                    "args": [domain], "kwargs": {
                        "fields": fields, "limit": batch_size, "offset": offset,
                        "context": {"allowed_company_ids": [1, 2]}
                    }
                }
            }).json()

            if "error" in resp and not fallback_used:
                print(f"  [WARN] Domain filter failed, retrying without date filter…")
                domain, fallback_used, offset, all_records = [], True, 0, []
                continue

            batch = resp.get("result", [])
            if not batch:
                break
            all_records.extend(batch)
            offset += batch_size
            print(f"  -> {len(all_records):,} records fetched…", end="\r")

        except Exception as exc:
            print(f"\n  [ERROR] fetch error at offset {offset}: {exc}")
            break

    print(f"\n  [OK] Total fetched: {len(all_records):,}")
    return all_records


# ═══════════════════════════════════════════════════════════════
# 4.  FLATTEN & TYPE-CAST
# ═══════════════════════════════════════════════════════════════
def _resolve_odoo_value(val):
    if val is False or val is None:
        return None
    if isinstance(val, list):
        return val[1] if len(val) == 2 else None
    if isinstance(val, dict):
        return str(val)
    return val


def flatten_records(records: list) -> pd.DataFrame:
    df = pd.DataFrame(records)
    df = df.drop(columns=[c for c in df.columns if c in BLACKLIST], errors="ignore")
    for c in df.columns:
        df[c] = df[c].apply(_resolve_odoo_value)
    return df


def _safe_bool(series):
    def convert(val):
        if pd.isna(val): return None
        if isinstance(val, bool): return val
        if isinstance(val, str): return val.lower() in ('true', '1', 'yes', 'on')
        if isinstance(val, (int, float)): return bool(val)
        return None
    return series.apply(convert)


def _safe_date(series):
    if series.empty:
        return pd.Series(dtype='object')
    clean = series.apply(lambda x: None if (pd.isna(x) or x is False or str(x).lower() in ('false','none','nat')) else str(x))
    parsed = pd.to_datetime(clean, errors='coerce')
    non_null = parsed.dropna()
    if non_null.empty:
        return pd.Series([None] * len(series), index=series.index)
    has_time = (non_null.dt.hour != 0).any() or (non_null.dt.minute != 0).any() or (non_null.dt.second != 0).any()
    fmt = "%Y-%m-%d %H:%M:%S" if has_time else "%Y-%m-%d"
    return parsed.dt.strftime(fmt).where(parsed.notna(), None)


def apply_dtypes_generic(df, field_meta):
    for c in df.columns:
        ftype = field_meta.get(c, {}).get("type", "char")
        try:
            if ftype in ("date", "datetime"):
                df[c] = _safe_date(df[c])
            elif ftype == "boolean":
                df[c] = _safe_bool(df[c])
            elif ftype == "integer":
                df[c] = pd.to_numeric(df[c], errors="coerce")
            elif ftype in ("float", "monetary"):
                df[c] = pd.to_numeric(df[c], errors="coerce").astype("float64")
            else:
                df[c] = df[c].apply(lambda x: str(x) if pd.notna(x) else None)
        except Exception as exc:
            print(f"  [WARN] dtype cast failed for '{c}': {exc}")
            df[c] = df[c].apply(lambda x: str(x) if pd.notna(x) else None)
    return df


def remove_void_columns(df):
    cols_to_drop = []
    for c in df.columns:
        if df[c].isna().all():
            cols_to_drop.append(c)
            continue
        try:
            sample = df[c].dropna().iloc[0] if df[c].dropna().size else None
            if isinstance(sample, (list, dict, tuple)):
                cols_to_drop.append(c)
        except Exception:
            cols_to_drop.append(c)
    if cols_to_drop:
        df = df.drop(columns=cols_to_drop)
        print(f"  [INFO] Removed {len(cols_to_drop)} empty/complex columns")
    return df


def add_metadata(df, year_label):
    meta = pd.DataFrame({
        "_pipeline_updated_at": RUN_TIME,
        "_year": year_label,
        "_record_count": len(df),
    }, index=df.index)
    return pd.concat([df, meta], axis=1)


# ═══════════════════════════════════════════════════════════════
# 5.  SPLIT BY COMPANY
# ═══════════════════════════════════════════════════════════════
def detect_company_col(df):
    for candidate in ("company_id", "branch_id"):
        if candidate in df.columns:
            if any(v in COMPANY_SUFFIX_MAP for v in df[candidate].dropna().unique()):
                return candidate
    return None


def split_by_company(df):
    company_col = detect_company_col(df)
    if company_col is None:
        print("  [WARN] No company column detected — keeping all data together")
        return {"all": df}

    splits = {}
    for suffix, label in COMPANIES.items():
        aliases = {k for k, v in COMPANY_SUFFIX_MAP.items() if v == suffix}
        mask = df[company_col].isin(aliases)
        if mask.any():
            splits[suffix] = df[mask].copy()
            print(f"  [COMPANY] {label} ({suffix}): {mask.sum():,} rows")

    unmapped = ~df[company_col].isin(COMPANY_SUFFIX_MAP)
    if unmapped.any():
        splits["unknown"] = df[unmapped].copy()
    return splits


# ═══════════════════════════════════════════════════════════════
# 6.  SAVE — plain CSV
# ═══════════════════════════════════════════════════════════════
def save_table_csv(df: pd.DataFrame, table_name: str, company_suffix: str, year_label: str) -> bool:
    if df.empty:
        print(f"  [SKIP] {table_name}_{company_suffix}_{year_label}: no rows")
        return False

    full_name = f"{table_name}_{company_suffix}_{year_label}"
    csv_path = os.path.join(BASE_DIR, f"{full_name}.csv")

    try:
        df = remove_void_columns(df)
        if df.empty or len(df.columns) == 0:
            print(f"  [SKIP] {full_name}: no valid columns")
            return False

        df.to_csv(csv_path, index=False, encoding="utf-8-sig")
        print(f"  [OK] {full_name}: {len(df):,} rows | {len(df.columns)} cols -> {csv_path}")
        return True

    except Exception as exc:
        print(f"  [ERROR] {full_name}: {exc}")
        return False


# ═══════════════════════════════════════════════════════════════
# 7.  TARGETS & RUN
# ═══════════════════════════════════════════════════════════════
TARGETS = [
    ("project.task",        "project_task",        "create_date"),
    ("project.achievement", "project_achievement", "create_date"),
]

print("\n[RUN] Starting CSV Pipeline...\n" + "-" * 60)

log_rows = []
field_meta_cache = {
    "project.task": discovered_task_fields,
    "project.achievement": discovered_achievement_fields,
}

for year in YEARS:
    y_label, y_from, y_to = year["label"], year["from"], year["to"]
    print(f"\n{'='*60}\n[YEAR] {y_label}\n{'='*60}")

    for model, table_name, date_field in TARGETS:
        print(f"\n[FETCH] {model}  filter: {date_field}  |  year: {y_label}")
        field_meta = field_meta_cache.get(model, {})
        fields = list(field_meta.keys())
        if not fields:
            continue

        records = fetch_all(model, fields, date_field, y_from, y_to)
        if not records:
            print(f"  [INFO] No records for {y_label} — skipping")
            continue

        df = flatten_records(records)
        df = apply_dtypes_generic(df, field_meta)
        df = add_metadata(df, y_label)

        splits = split_by_company(df)
        for suffix, sub_df in splits.items():
            ok = save_table_csv(sub_df, table_name, suffix, y_label)
            log_rows.append({
                "table_name": f"{table_name}_{suffix}_{y_label}",
                "status": "success" if ok else "failed",
                "record_count": len(sub_df) if ok else 0,
                "updated_at": RUN_TIME,
            })


# ═══════════════════════════════════════════════════════════════
# 8.  SUMMARY
# ═══════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("[SUMMARY] CSV PIPELINE COMPLETE")
print("=" * 60)
total = 0
for row in log_rows:
    icon = "OK" if row["status"] == "success" else "SKIP"
    print(f"  [{icon}]  {row['table_name']:<45}  {row['record_count']:>6,} rows")
    total += row["record_count"]
print("-" * 60)
print(f"  Run time      : {RUN_TIME}")
print(f"  Total records : {total:,}")
print(f"  CSV folder    : {BASE_DIR}")
print("=" * 60)
