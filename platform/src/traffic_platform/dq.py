"""Data quality: jalankan aturan, tulis `dq_report` + quarantine, dan gate publish.

Cakupan saat ini:
- `dim_camera`, `dim_weather`, `dim_calendar` (data nyata, ada di Silver lokal).
- `violation`, `vehicle_seen` (aturan siap; baru berjalan kalau Silver stream Kesan
  tersedia di `silver/traffic.violation.v1` dan `silver/traffic.vehicle_seen.v1`).
- `cross_dataset_facts` (butuh Gold `fact_vehicle_pass`/`fact_violation`; A6 belum ada).

Keluaran:
- `silver/dq_report` (append, satu baris per aturan + satu ringkasan per dataset)
- `silver/quarantine_<dataset>` (MERGE per natural key + aturan)

Threshold (rencana §8): rasio error > 1% -> degraded, > 5% -> blocked.
Gate default hanya menghitung severity `error`; `--include-warn` ikut menghitung `warn`.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

import pandas as pd
from deltalake import DeltaTable, write_deltalake

from .config import REPO_ROOT, Settings
from .storage import delta_uri, storage_options

DEGRADED_RATIO = 0.01
BLOCK_RATIO = 0.05

DATASET_PATHS = {
    "dim_camera": "dim_camera",
    "dim_weather": "dim_weather",
    "dim_calendar": "dim_calendar",
    "violation": "traffic.violation.v1",
    "vehicle_seen": "traffic.vehicle_seen.v1",
}

QUARANTINE_NAMES = {
    "dim_camera": "quarantine_dim_camera",
    "dim_weather": "quarantine_dim_weather",
    "dim_calendar": "quarantine_dim_calendar",
    "violation": "quarantine_violation",
    "vehicle_seen": "quarantine_vehicle_seen",
}

KEY_COLUMNS = {
    "dim_camera": ["camera_id"],
    "dim_weather": ["adm4", "local_datetime"],
    "dim_calendar": ["date"],
    "violation": ["event_id"],
    "vehicle_seen": ["event_id"],
}

REPORT_COLUMNS = [
    "run_id",
    "checked_at",
    "dataset",
    "rule",
    "severity",
    "total",
    "failed",
    "ratio",
    "error_ratio",
    "all_ratio",
    "status",
    "threshold_degraded",
    "threshold_block",
    "note",
]


@dataclass(frozen=True)
class Context:
    camera_ids: set[str]
    camera_adm4: set[str]
    rule_catalog: set[str]
    now_ms: int


@dataclass(frozen=True)
class Rule:
    name: str
    severity: str
    description: str
    check: Callable[[pd.DataFrame, Context], pd.Series]


def _all_true(frame: pd.DataFrame) -> pd.Series:
    return pd.Series(True, index=frame.index)


def not_null(*columns: str):
    def check(frame: pd.DataFrame, _context: Context) -> pd.Series:
        mask = _all_true(frame)
        for column in columns:
            if column not in frame.columns:
                return pd.Series(False, index=frame.index)
            values = frame[column]
            mask &= values.notna() & (values.astype(str).str.strip() != "")
        return mask

    return check


def unique(columns: list[str]):
    def check(frame: pd.DataFrame, _context: Context) -> pd.Series:
        if any(column not in frame.columns for column in columns):
            return pd.Series(False, index=frame.index)
        return ~frame.duplicated(columns, keep=False)

    return check


def between(column: str, low: float, high: float):
    def check(frame: pd.DataFrame, _context: Context) -> pd.Series:
        if column not in frame.columns:
            return pd.Series(False, index=frame.index)
        values = pd.to_numeric(frame[column], errors="coerce")
        return values.notna() & (values >= low) & (values <= high)

    return check


def at_least(column: str, minimum: float):
    def check(frame: pd.DataFrame, _context: Context) -> pd.Series:
        if column not in frame.columns:
            return pd.Series(False, index=frame.index)
        values = pd.to_numeric(frame[column], errors="coerce")
        return values.notna() & (values >= minimum)

    return check


def precipitation_valid(frame: pd.DataFrame, _context: Context) -> pd.Series:
    """BMKG kadang tidak mengirim tp. NULL berbeda dengan curah hujan nol."""
    if "tp" not in frame:
        return pd.Series(False, index=frame.index)
    values = pd.to_numeric(frame["tp"], errors="coerce")
    return frame["tp"].isna() | ((values >= 0) & (values < float("inf")))


def in_set(column: str, values_fn: Callable[[Context], set[str]]):
    def check(frame: pd.DataFrame, context: Context) -> pd.Series:
        if column not in frame.columns:
            return pd.Series(False, index=frame.index)
        allowed = values_fn(context)
        return frame[column].astype(str).isin(allowed)

    return check


def _coord_range(frame: pd.DataFrame, _context: Context) -> pd.Series:
    return between("latitude", -90, 90)(frame, _context) & between(
        "longitude", -180, 180
    )(frame, _context)


def _active_camera_has_adm4(frame: pd.DataFrame, _context: Context) -> pd.Series:
    if "is_active_edge" not in frame.columns or "adm4" not in frame.columns:
        return pd.Series(False, index=frame.index)
    active = frame["is_active_edge"].fillna(False).astype(bool)
    has_adm4 = frame["adm4"].notna() & (frame["adm4"].astype(str).str.strip() != "")
    return (~active) | has_adm4


def _anchor_range(frame: pd.DataFrame, _context: Context) -> pd.Series:
    return between("anchor_x", 0, 1)(frame, _context) & between("anchor_y", 0, 1)(
        frame, _context
    )


def _event_window(frame: pd.DataFrame, context: Context) -> pd.Series:
    if "event_ts" not in frame.columns:
        return pd.Series(False, index=frame.index)
    stamps = pd.to_numeric(frame["event_ts"], errors="coerce")
    return (stamps >= context.now_ms - 7 * 86_400_000) & (
        stamps <= context.now_ms + 5 * 60_000
    )


RULES: dict[str, list[Rule]] = {
    "dim_camera": [
        Rule("camera_id_not_null", "error", "camera_id wajib", not_null("camera_id")),
        Rule("camera_id_unique", "error", "camera_id unik", unique(["camera_id"])),
        Rule("coord_range", "error", "lat -90..90, lon -180..180", _coord_range),
        Rule(
            "active_camera_has_adm4",
            "error",
            "kamera aktif wajib punya adm4",
            _active_camera_has_adm4,
        ),
        Rule("adm4_coverage", "warn", "adm4 terisi untuk semua kamera", not_null("adm4")),
        Rule(
            "stream_slug_not_null",
            "warn",
            "slug stream terisi",
            not_null("stream_slug"),
        ),
    ],
    "dim_weather": [
        Rule("adm4_not_null", "error", "adm4 wajib", not_null("adm4")),
        Rule(
            "local_datetime_not_null",
            "error",
            "local_datetime wajib",
            not_null("local_datetime"),
        ),
        Rule(
            "weather_unique",
            "error",
            "unik per adm4+local_datetime",
            unique(["adm4", "local_datetime"]),
        ),
        Rule("humidity_range", "error", "hu 0..100", between("hu", 0, 100)),
        Rule("precip_non_negative", "error", "tp terisi harus >= 0", precipitation_valid),
        Rule("precip_available", "warn", "BMKG tidak menyediakan tp", not_null("tp")),
        Rule("temp_range", "error", "t -10..50", between("t", -10, 50)),
        Rule(
            "adm4_in_dim_camera",
            "error",
            "adm4 ada di dim_camera",
            in_set("adm4", lambda c: c.camera_adm4),
        ),
    ],
    "dim_calendar": [
        Rule("date_not_null", "error", "date wajib", not_null("date")),
        Rule("date_unique", "error", "date unik", unique(["date"])),
        Rule(
            "holiday_type_not_null",
            "warn",
            "holiday_type terisi",
            not_null("holiday_type"),
        ),
    ],
    "violation": [
        Rule("event_id_not_null", "error", "event_id wajib", not_null("event_id")),
        Rule("event_id_unique", "error", "event_id unik", unique(["event_id"])),
        Rule("camera_not_null", "error", "camera_id wajib", not_null("camera_id")),
        Rule("event_ts_not_null", "error", "event_ts wajib", not_null("event_ts")),
        Rule("rule_not_null", "error", "rule wajib", not_null("rule")),
        Rule("kind_not_null", "error", "kind wajib", not_null("kind")),
        Rule("anchor_range", "error", "anchor 0..1", _anchor_range),
        Rule("duration_positive", "error", "duration_s >= 0", at_least("duration_s", 0)),
        Rule(
            "camera_in_dim",
            "error",
            "camera_id ada di dim_camera",
            in_set("camera_id", lambda c: c.camera_ids),
        ),
        Rule(
            "rule_in_catalog",
            "error",
            "rule ada di rules.json",
            in_set("rule", lambda c: c.rule_catalog),
        ),
        Rule(
            "event_time_window",
            "warn",
            "event_ts dalam [now-7d, now+5m]",
            _event_window,
        ),
    ],
    "vehicle_seen": [
        Rule("event_id_not_null", "error", "event_id wajib", not_null("event_id")),
        Rule("event_id_unique", "error", "event_id unik", unique(["event_id"])),
        Rule("camera_not_null", "error", "camera_id wajib", not_null("camera_id")),
        Rule(
            "first_seen_not_null",
            "error",
            "first_seen_ts wajib",
            not_null("first_seen_ts"),
        ),
        Rule("conf_range", "error", "conf_max 0..1", between("conf_max", 0, 1)),
        Rule(
            "camera_in_dim",
            "error",
            "camera_id ada di dim_camera",
            in_set("camera_id", lambda c: c.camera_ids),
        ),
    ],
}


def classify(
    error_ratio: float,
    all_ratio: float,
    include_warn: bool = False,
    degraded: float = DEGRADED_RATIO,
    block: float = BLOCK_RATIO,
) -> str:
    ratio = all_ratio if include_warn else error_ratio
    if ratio > block:
        return "blocked"
    if ratio > degraded:
        return "degraded"
    return "pass"


def evaluate_gate(results: list[dict], required, *, include_warn: bool = False,
                  block: float = BLOCK_RATIO) -> dict:
    """Hanya gunakan hasil run ini. Dataset wajib yang tidak diperiksa juga memblokir."""
    if not required:
        raise ValueError("Tidak ada dataset wajib")
    if not 0 <= block <= 1:
        raise ValueError("Ambang DQ harus dalam rentang 0..1")
    by_name = {item["dataset"]: item for item in results}
    blocked, degraded = [], []
    for name in required:
        row = by_name.get(name)
        ratio = row.get("all_ratio" if include_warn else "error_ratio") if row else None
        if (not row or row["status"] not in {"pass", "degraded", "blocked"} or ratio is None
                or not 0 <= ratio <= block or (not row["rows"] and name != "violation")):
            blocked.append(name)
        elif ratio > DEGRADED_RATIO:
            degraded.append(name)
    if blocked:
        raise RuntimeError("DQ blocked: " + ", ".join(blocked))
    return {"status": "degraded" if degraded else "allowed",
            "datasets": list(required), "degraded": degraded}


def _load_table(settings: Settings, dataset: str) -> pd.DataFrame | None:
    path = DATASET_PATHS.get(dataset, dataset)
    uri = delta_uri(settings, "silver", path)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return None
    return DeltaTable(uri, storage_options=options).to_pyarrow_table().to_pandas()


def load_context(settings: Settings) -> Context:
    cameras = _load_table(settings, "dim_camera")
    camera_ids: set[str] = set()
    camera_adm4: set[str] = set()
    if cameras is not None:
        camera_ids = set(cameras["camera_id"].dropna().astype(str))
        camera_adm4 = set(cameras["adm4"].dropna().astype(str))
    catalog = json.loads((REPO_ROOT / "rules.json").read_text(encoding="utf-8"))
    return Context(
        camera_ids=camera_ids,
        camera_adm4=camera_adm4,
        rule_catalog=set(catalog.get("rules", {})),
        now_ms=int(datetime.now(timezone.utc).timestamp() * 1000),
    )


def _append_report(settings: Settings, rows: list[dict]) -> None:
    if not rows:
        return
    uri = delta_uri(settings, "silver", "dq_report")
    options = storage_options(settings)
    frame = pd.DataFrame(rows, columns=REPORT_COLUMNS)
    mode = "append" if DeltaTable.is_deltatable(uri, storage_options=options) else "overwrite"
    write_deltalake(uri, frame, mode=mode, storage_options=options)


def _merge_quarantine(settings: Settings, dataset: str, frame: pd.DataFrame) -> int:
    if frame.empty:
        return 0
    name = QUARANTINE_NAMES[dataset]
    uri = delta_uri(settings, "silver", name)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        write_deltalake(uri, frame, mode="overwrite", storage_options=options)
    else:
        predicate = " AND ".join(
            f"target.{column} = source.{column}" for column in KEY_COLUMNS[dataset]
        )
        predicate += " AND target._rule = source._rule"
        (
            DeltaTable(uri, storage_options=options)
            .merge(
                frame,
                predicate=predicate,
                source_alias="source",
                target_alias="target",
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )
    return len(frame)


def run_dataset(
    settings: Settings,
    dataset: str,
    run_id: str,
    degraded: float = DEGRADED_RATIO,
    block: float = BLOCK_RATIO,
) -> dict:
    frame = _load_table(settings, dataset)
    if frame is None:
        return {
            "dataset": dataset,
            "status": "missing",
            "rows": 0,
            "error_ratio": None,
            "all_ratio": None,
            "quarantined": 0,
            "failed_rules": [],
        }

    context = load_context(settings)
    total = len(frame)
    checked_at = datetime.now(timezone.utc).isoformat()
    rows: list[dict] = []
    quarantine_parts: list[pd.DataFrame] = []
    error_union = pd.Series(False, index=frame.index)
    all_union = pd.Series(False, index=frame.index)
    failed_rules: list[str] = []

    for rule in RULES[dataset]:
        valid = rule.check(frame, context)
        invalid = ~valid.fillna(False)
        failed = int(invalid.sum())
        ratio = failed / total if total else 0.0
        if failed:
            failed_rules.append(rule.name)
            part = frame.loc[invalid, KEY_COLUMNS[dataset]].copy()
            part = part.reset_index(drop=True)
            part["_rule"] = rule.name
            part["_severity"] = rule.severity
            part["_dataset"] = dataset
            part["_checked_at"] = checked_at
            part["_run_id"] = run_id
            quarantine_parts.append(part)
        if rule.severity == "error":
            error_union |= invalid
        all_union |= invalid
        rows.append(
            {
                "run_id": run_id,
                "checked_at": checked_at,
                "dataset": dataset,
                "rule": rule.name,
                "severity": rule.severity,
                "total": total,
                "failed": failed,
                "ratio": round(ratio, 6),
                "error_ratio": round(ratio if rule.severity == "error" else 0.0, 6),
                "all_ratio": round(ratio, 6),
                "status": "fail" if failed else "pass",
                "threshold_degraded": degraded,
                "threshold_block": block,
                "note": rule.description,
            }
        )

    error_ratio = float(error_union.sum()) / total if total else 0.0
    all_ratio = float(all_union.sum()) / total if total else 0.0
    status = classify(error_ratio, all_ratio, False, degraded, block)
    rows.append(
        {
            "run_id": run_id,
            "checked_at": checked_at,
            "dataset": dataset,
            "rule": "__dataset__",
            "severity": "error",
            "total": total,
            "failed": int(error_union.sum()),
            "ratio": round(error_ratio, 6),
            "error_ratio": round(error_ratio, 6),
            "all_ratio": round(all_ratio, 6),
            "status": status,
            "threshold_degraded": degraded,
            "threshold_block": block,
            "note": "ringkasan dataset (gate default: severity error)",
        }
    )
    _append_report(settings, rows)

    quarantined = 0
    if quarantine_parts:
        quarantined = _merge_quarantine(settings, dataset, pd.concat(quarantine_parts))
    return {
        "dataset": dataset,
        "status": status,
        "rows": total,
        "error_ratio": error_ratio,
        "all_ratio": all_ratio,
        "quarantined": quarantined,
        "failed_rules": failed_rules,
    }


def run_cross_dataset(settings: Settings, run_id: str,
                      degraded: float = DEGRADED_RATIO, block: float = BLOCK_RATIO) -> dict:
    """Bandingkan jumlah kendaraan vs pelanggaran per jam (butuh Gold/A6)."""
    options = storage_options(settings)
    vehicle_uri = delta_uri(settings, "gold", "fact_vehicle_pass")
    violation_uri = delta_uri(settings, "gold", "fact_violation")
    if not (
        DeltaTable.is_deltatable(vehicle_uri, storage_options=options)
        and DeltaTable.is_deltatable(violation_uri, storage_options=options)
    ):
        return {
            "dataset": "cross_dataset_facts",
            "status": "missing",
            "rows": 0,
            "error_ratio": None,
            "all_ratio": None,
            "quarantined": 0,
            "failed_rules": [],
            "note": "menunggu Gold fact_* dari A6",
        }

    vehicles = DeltaTable(vehicle_uri, storage_options=options).to_pyarrow_table().to_pandas()
    violations = DeltaTable(
        violation_uri, storage_options=options
    ).to_pyarrow_table().to_pandas()
    for frame, label in ((vehicles, "fact_vehicle_pass"), (violations, "fact_violation")):
        if "camera_id" not in frame.columns or "hour_start" not in frame.columns:
            return {
                "dataset": "cross_dataset_facts",
                "status": "missing",
                "rows": 0,
                "error_ratio": None,
                "all_ratio": None,
                "quarantined": 0,
                "failed_rules": [],
                "note": f"{label} belum punya kolom camera_id+hour_start",
            }

    vcount = vehicles.groupby(["camera_id", "hour_start"]).size().rename("vehicles")
    ncount = violations.groupby(["camera_id", "hour_start"]).size().rename("violations")
    merged = pd.concat([vcount, ncount], axis=1).fillna(0)
    bad = merged[merged["vehicles"] < merged["violations"]]
    total = len(merged)
    ratio = len(bad) / total if total else 0.0
    checked_at = datetime.now(timezone.utc).isoformat()
    _append_report(
        settings,
        [
            {
                "run_id": run_id,
                "checked_at": checked_at,
                "dataset": "cross_dataset_facts",
                "rule": "vehicles_ge_violations",
                "severity": "error",
                "total": total,
                "failed": len(bad),
                "ratio": round(ratio, 6),
                "error_ratio": round(ratio, 6),
                "all_ratio": round(ratio, 6),
                "status": "fail" if len(bad) else "pass",
                "threshold_degraded": degraded,
                "threshold_block": block,
                "note": "fact_vehicle_pass >= fact_violation per kamera/jam",
            },
            {
                "run_id": run_id,
                "checked_at": checked_at,
                "dataset": "cross_dataset_facts",
                "rule": "__dataset__",
                "severity": "error",
                "total": total,
                "failed": len(bad),
                "ratio": round(ratio, 6),
                "error_ratio": round(ratio, 6),
                "all_ratio": round(ratio, 6),
                "status": classify(ratio, ratio, degraded=degraded, block=block),
                "threshold_degraded": degraded,
                "threshold_block": block,
                "note": "ringkasan cross-dataset",
            },
        ],
    )
    return {
        "dataset": "cross_dataset_facts",
        "status": classify(ratio, ratio, degraded=degraded, block=block),
        "rows": total,
        "error_ratio": ratio,
        "all_ratio": ratio,
        "quarantined": 0,
        "failed_rules": ["vehicles_ge_violations"] if len(bad) else [],
    }


def _read_report(settings: Settings) -> pd.DataFrame:
    uri = delta_uri(settings, "silver", "dq_report")
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return pd.DataFrame(columns=REPORT_COLUMNS)
    return DeltaTable(uri, storage_options=options).to_pyarrow_table().to_pandas()


def latest_summary(settings: Settings, dataset: str | None = None) -> pd.DataFrame:
    report = _read_report(settings)
    if report.empty:
        return report
    summary = report[report["rule"] == "__dataset__"].copy()
    if dataset:
        summary = summary[summary["dataset"] == dataset]
    if summary.empty:
        return summary
    latest = summary.sort_values("checked_at").groupby("dataset", as_index=False).tail(1)
    return latest.sort_values("dataset")


def main_run(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Jalankan aturan DQ")
    ap.add_argument(
        "--dataset",
        action="append",
        choices=list(DATASET_PATHS) + ["cross_dataset_facts"],
        help="boleh diulang; default semua",
    )
    ap.add_argument("--degraded", type=float, default=DEGRADED_RATIO)
    ap.add_argument("--block", type=float, default=BLOCK_RATIO)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    settings = Settings.from_env()
    run_id = datetime.now(timezone.utc).strftime("dq-%Y%m%dT%H%M%S%f")
    datasets = args.dataset or list(DATASET_PATHS)
    datasets = [dataset for dataset in datasets if dataset != "cross_dataset_facts"]
    results = [
        run_dataset(settings, dataset, run_id, args.degraded, args.block)
        for dataset in datasets
    ]
    if not args.dataset or "cross_dataset_facts" in args.dataset:
        results.append(run_cross_dataset(settings, run_id))

    if args.json:
        print(json.dumps({"run_id": run_id, "results": results}, indent=2, ensure_ascii=False))
        return 0
    print(f"run {run_id}")
    print(f"{'dataset':22} {'rows':>5} {'err':>7} {'all':>7}  status")
    for item in results:
        error_ratio = "-" if item["error_ratio"] is None else f"{item['error_ratio']:.4f}"
        all_ratio = "-" if item["all_ratio"] is None else f"{item['all_ratio']:.4f}"
        print(
            f"{item['dataset']:22} {item['rows']:5} {error_ratio:>7} {all_ratio:>7}  "
            f"{item['status']}"
        )
        if item["failed_rules"]:
            print(f"  gagal: {', '.join(item['failed_rules'])}")
    return 0


def main_report(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Lihat ringkasan dq_report terbaru")
    ap.add_argument("--dataset")
    ap.add_argument("--all-rules", action="store_true", help="tampilkan semua baris aturan run terbaru")
    args = ap.parse_args(argv)

    settings = Settings.from_env()
    summary = latest_summary(settings, args.dataset)
    if summary.empty:
        print("dq_report belum ada")
        return 0
    print(f"{'dataset':22} {'rows':>5} {'err':>7} {'all':>7}  status")
    for _, row in summary.iterrows():
        print(
            f"{row['dataset']:22} {row['total']:5} {row['error_ratio']:7.4f} "
            f"{row['all_ratio']:7.4f}  {row['status']}"
        )

    if args.all_rules:
        report = _read_report(settings)
        run_id = summary.iloc[0]["run_id"]
        rows = report[(report["run_id"] == run_id) & (report["rule"] != "__dataset__")]
        for _, row in rows.iterrows():
            print(
                f"  {row['dataset']:22} {row['rule']:28} {row['severity']:5} "
                f"gagal={row['failed']:>4} rasio={row['ratio']:.4f}"
            )
    return 0


def main_quarantine(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Lihat isi tabel quarantine")
    ap.add_argument("--dataset", default="dim_camera", choices=list(QUARANTINE_NAMES))
    ap.add_argument("--head", type=int, default=5)
    args = ap.parse_args(argv)

    settings = Settings.from_env()
    name = QUARANTINE_NAMES[args.dataset]
    uri = delta_uri(settings, "silver", name)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        print(f"{name} belum ada")
        return 0
    arrow = DeltaTable(uri, storage_options=options).to_pyarrow_table()
    print(f"{name} rows={arrow.num_rows}")
    if args.head:
        print(arrow.slice(0, args.head).to_pandas().to_string(index=False))
    return 0


def main_gate(argv=None) -> int:
    ap = argparse.ArgumentParser(
        description="Gate publish: gagal (exit 2) kalau rasio invalid melewati batas"
    )
    ap.add_argument("--dataset", action="append", help="boleh diulang; default semua")
    ap.add_argument("--include-warn", action="store_true")
    ap.add_argument("--degraded", type=float, default=DEGRADED_RATIO)
    ap.add_argument("--max-invalid-ratio", type=float, default=BLOCK_RATIO)
    args = ap.parse_args(argv)

    settings = Settings.from_env()
    summary = latest_summary(settings)
    if summary.empty:
        print("BLOCKED: dq_report belum ada; jalankan dq-run dulu")
        return 2
    if args.dataset:
        summary = summary[summary["dataset"].isin(args.dataset)]
        if set(args.dataset) - set(summary["dataset"]):
            print("BLOCKED: dataset tidak punya ringkasan DQ")
            return 2

    blocked = []
    for _, row in summary.iterrows():
        ratio = row["all_ratio"] if args.include_warn else row["error_ratio"]
        status = classify(ratio, ratio, False, args.degraded, args.max_invalid_ratio)
        print(
            f"{row['dataset']:22} ratio={ratio:.4f} "
            f"(mode={'all' if args.include_warn else 'error'}) -> {status.upper()}"
        )
        if status == "blocked":
            blocked.append(row["dataset"])

    if blocked:
        print(f"PUBLISH DIBLOKIR: {', '.join(blocked)} melewati {args.max_invalid_ratio:.2%}")
        return 2
    print("PUBLISH DIIZINKAN")
    return 0


if __name__ == "__main__":
    sys.exit(main_run())
