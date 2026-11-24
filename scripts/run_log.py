"""정기 실행 기록: 받은 날 하나에 한 줄 (결정 41, bot_handoff_prep_2026-11-24.md 3절 할 일 1).

logs/run_log.csv에 날짜(UTC, 받은 데이터의 날), 받은 줄 수, 시간 파일 ok·missing 수, Gold에 실린 이벤트 수, 빌드 수와 dbt 결과,
실패·재시도·재시도로 복구된 수를 적는다. 같은 날을 다시 적으면 그 줄을 바꾼다(멱등).
실패와 재시도는 logs/alerts.log, logs/retries.log(dags/alerting.py)에서 "처리한 날"(받은 날의 다음 날, UTC)에 찍힌 줄을 센다.
ingest_gh가 03:00 UTC에 전날을 받으므로 그날의 일은 다음 날에 일어난다. 손으로 옛날을 채운 실행은 돌린 날로 잡힌다.
4주 뒤 요약은 이 파일을 그대로 읽는다. 추정해서 쓰지 않는다.

사용 (bot-job 컨테이너 안): python -m scripts.run_log 2026-11-23
"""
import csv
import datetime as dt
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAGS = {"ingest_gh", "bot_build", "late_truth", "rule_backfill", "column_lineage", "run_log"}  # 운영 DAG만 센다(시험 DAG 제외)
FIELDS = ["day", "processed_on", "raw_lines", "hours_ok", "hours_missing", "gold_events", "builds", "dbt_status",
          "failures", "retries", "recovered", "written_at"]


def _jsonl(path, on):
    if not path.exists():
        return []
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    return [r for r in rows if r["at"][:10] == on and r["dag_id"] in DAGS]


def _gold(day, on, db):
    """Gold에 실린 그날 이벤트 수, 처리한 날의 빌드 수와 마지막 dbt 결과. Gold가 없거나 잠겨 있으면 빈 값."""
    try:
        import duckdb
        con = duckdb.connect(str(db), read_only=True)
        events = con.execute("select count(*) from main.real_user_events where event_date = ?", [day]).fetchone()[0]
        builds = con.execute("select count(*), max_by(cast(dbt_status as varchar), built_at) from ops.build_record "
                             "where cast(built_at as date) = ?", [on]).fetchone()
        return events, builds[0], builds[1] or ""
    except Exception as e:  # 기록은 남긴다. 무엇이 비었는지는 dbt_status 칸에
        return "", "", f"읽기 실패: {type(e).__name__}"


def row(day, root=ROOT):
    on = (dt.date.fromisoformat(day) + dt.timedelta(days=1)).isoformat()
    man = [json.loads(p.read_text(encoding="utf-8")) for p in (root / "raw" / f"dt={day}").glob("hour=*/_manifest.json")]
    ok = [m for m in man if m["status"] == "ok"]
    fails, retries = _jsonl(root / "logs" / "alerts.log", on), _jsonl(root / "logs" / "retries.log", on)
    failed = {(r["dag_id"], r["task_id"], r["run_id"], r["map_index"]) for r in fails}
    retried = {(r["dag_id"], r["task_id"], r["run_id"], r["map_index"]) for r in retries}
    events, builds, status = _gold(day, on, root / "warehouse_local" / "gold.duckdb")
    return {"day": day, "processed_on": on, "raw_lines": sum(m["lines"] for m in ok), "hours_ok": len(ok),
            "hours_missing": 24 - len(ok), "gold_events": events, "builds": builds, "dbt_status": status,
            "failures": len(fails), "retries": len(retries), "recovered": len(retried - failed),
            "written_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}


def write(r, path):
    rows = list(csv.DictReader(path.open(encoding="utf-8"))) if path.exists() else []
    rows = sorted([x for x in rows if x["day"] != r["day"]] + [r], key=lambda x: x["day"])
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, FIELDS)
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    r = row(sys.argv[1])
    write(r, ROOT / "logs" / "run_log.csv")
    print(r)
