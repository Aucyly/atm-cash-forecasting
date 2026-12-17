"""Контракт набора правил и безопасное представление результатов."""
import csv
import hashlib
import json
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timezone
from uuid import uuid4

import yaml

from src.utils.config import ROOT

SPLITS = ("train", "test")
BOTH = set("""atm_null atm_blank day_null unexpected gaps dup_key dup_full conflict dup_no
invalid bad_day bad_target bad_id inconsistent split_invalid split_mismatch spaces format
negative special amounts outside load_ok artifact_ok identity_ok written_ok read_ok hash_ok
bounds_ok successful newer""".split())
TEST = {"horizon_dates", "horizon_known", "history", "short_window", "empty_window"}
WARN = {"gaps", "spaces", "format", "short_window", "empty_window", "newer"}
CATEGORIES = {"completeness": "Полнота", "uniqueness": "Уникальность", "types": "Типы",
              "validity": "Допустимость", "range": "Диапазоны",
              "references": "Ссылки", "freshness": "Актуальность"}


def read_policy():
    policy = yaml.safe_load((ROOT / "config/quality.yaml").read_text(encoding="utf-8"))
    validate_policy(policy)
    return policy


def validate_policy(policy):
    required = BOTH | TEST | {"overlap"}
    if not policy["version"] or len(policy["rules"]) != len(required):
        raise ValueError("Неполная конфигурация качества")
    for rule in policy["rules"]:
        code = rule["code"]
        scope = "both" if code in BOTH else "test" if code in TEST else "pair"
        severity = "warn" if code in WARN else "info" if code == "amounts" else "fail"
        if (code not in required or rule["scope"] != scope or rule["severity"] != severity
                or rule["category"] not in CATEGORIES
                or not all(rule[x] for x in ("title", "description", "unit", "category", "action"))):
            raise ValueError("Неверное описание правила")
        required.remove(code)
    for name in ("window", "horizon"):
        if type(policy[name]) is not int or policy[name] < 1:
            raise ValueError("Некорректное окно")
    for split in SPLITS:
        lo, hi = policy["archive"][split]
        if not isinstance(lo, date) or not isinstance(hi, date) or hi < lo:
            raise ValueError("Некорректные границы архива")
    if set(policy["allowed_splits"]) != set(SPLITS):
        raise ValueError("Некорректные выборки")


def json_bytes(obj):
    return json.dumps(obj, sort_keys=True, default=str, allow_nan=False,
                      separators=(",", ":")).encode("utf-8")


def digest(obj):
    return hashlib.sha256(json_bytes(obj)).hexdigest()


def fingerprint(policy, source):
    data = [policy, source.source_code, source.keys, source.schema_version]
    return hashlib.sha256(json.dumps(data, sort_keys=True, default=str).encode()).hexdigest()


def manifest(policy):
    return {f"{scope}:{r['code']}": r for r in policy["rules"]
            for scope in (SPLITS if r["scope"] == "both" else (r["scope"],))}


@dataclass
class Result:
    rule_code: str
    category: str
    load_id: int
    scope: str
    status: str
    checked: int
    failed_count: int
    unit: str
    title: str
    description: str
    severity: str
    action: str
    metrics: dict


def decision(statuses):
    if not statuses or "fail" in statuses:
        return "blocked"
    return "allowed_with_warnings" if "warn" in statuses else "allowed"


@dataclass
class Run:
    loads: dict
    version: str
    signature: str
    dry_run: bool
    quality_run_id: str = field(default_factory=lambda: str(uuid4()))
    started_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    seconds: float = 0
    results: list = field(default_factory=list)
    summaries: dict = field(default_factory=dict)
    gaps: list = field(default_factory=list, repr=False)
    periods: list = field(default_factory=list, repr=False)

    def metadata(self):
        counts = Counter(r.status for r in self.results)
        return dict(quality_run_id=self.quality_run_id, rules_version=self.version,
                    signature=self.signature, loads=self.loads, started_at=self.started_at,
                    seconds=self.seconds, dry_run=self.dry_run, total=len(self.results),
                    counts={k: counts[k] for k in ("pass", "warn", "fail")},
                    decision=decision(counts))

    def summary(self):
        m = self.metadata()
        lines = [f"Контроль {self.quality_run_id} | правила {self.version} | {self.seconds:.3f} с",
                 "Без записи в БД" if self.dry_run else "Результаты сохранены в БД"]
        for split, info in self.summaries.items():
            lines.append(f"{split} load_id={self.loads[split]} | строк {info['rows']} | "
                         f"банкоматов {info['atms']} | известных {info['known']} | пустых {info['nulls']}")
        lines.append(f"Строк всего {sum(v['rows'] for v in self.summaries.values())}")
        for category in dict.fromkeys(r.category for r in self.results):
            items = [r for r in self.results if r.category == category]
            counts = Counter(r.status for r in items)
            lines.append(f"{CATEGORIES[category]:14} правил {len(items):2}   pass {counts['pass']:2}   "
                         f"warn {counts['warn']}   fail {counts['fail']}")
        for r in self.results:
            if r.status != "pass":
                lines.append(f"{r.status} {r.scope}.{r.rule_code}  {r.title} — {r.failed_count} {r.unit}")
        lines.append(f"Всего {m['total']} | " + " | ".join(f"{k} {v}" for k,v in m["counts"].items()))
        labels = {"allowed": "разрешена", "allowed_with_warnings": "разрешена с предупреждениями",
                  "blocked": "заблокирована"}
        lines.append("Публикация в core — " + labels[m["decision"]])
        return "\n".join(lines)

    def write(self, directory):
        directory.mkdir(parents=True, exist_ok=True)
        data = dict(**self.metadata(), summaries=self.summaries, results=[asdict(r) for r in self.results])
        (directory / "summary.txt").write_text(self.summary()+"\n", encoding="utf-8-sig")
        (directory / "summary.json").write_text(
            json.dumps(data, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        for name, rows in [("rules", data["results"]), ("calendar_gaps", self.gaps),
                           ("forecast_periods", self.periods)]:
            with (directory / f"{name}.csv").open("w", encoding="utf-8-sig", newline="") as out:
                if rows:
                    writer = csv.DictWriter(out, fieldnames=rows[0].keys())
                    writer.writeheader()
                    for row in rows:
                        writer.writerow({k: json.dumps(v, ensure_ascii=False, default=str)
                                         if isinstance(v, dict) else v for k,v in row.items()})
