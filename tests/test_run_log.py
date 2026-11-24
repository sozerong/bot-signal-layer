"""scripts/run_log.py: 받은 줄 수, 누락 시간, 재시도로 복구된 수, 같은 날 다시 적기 (결정 41)."""
import csv
import json

from scripts import run_log


def test_row_counts_and_rewrite(tmp_path):
    for h, status in [(0, "ok"), (1, "ok"), (2, "missing")]:
        d = tmp_path / "raw" / "dt=2026-11-23" / f"hour={h:02d}"
        d.mkdir(parents=True)
        (d / "_manifest.json").write_text(json.dumps({"status": status, "lines": 10}), encoding="utf-8")
    logs = tmp_path / "logs"
    logs.mkdir()
    ev = lambda task, run, at="2026-11-24T03:05:00+00:00": json.dumps(  # noqa: E731
        {"at": at, "dag_id": "ingest_gh", "task_id": task, "run_id": run, "map_index": -1})
    # a는 재시도 뒤 복구, b는 재시도 뒤 끝내 실패, c는 다른 날 재시도라 세지 않는다
    (logs / "retries.log").write_text("\n".join([ev("a", "r1"), ev("b", "r1"), ev("c", "r1", "2026-11-25T03:05:00+00:00")]),
                                      encoding="utf-8")
    (logs / "alerts.log").write_text(ev("b", "r1"), encoding="utf-8")

    r = run_log.row("2026-11-23", tmp_path)
    assert (r["raw_lines"], r["hours_ok"], r["hours_missing"]) == (20, 2, 22)
    assert (r["failures"], r["retries"], r["recovered"]) == (1, 2, 1)

    out = logs / "run_log.csv"
    run_log.write(r, out)
    run_log.write({**r, "raw_lines": 99}, out)  # 같은 날을 다시 적으면 줄이 늘지 않고 바뀐다
    rows = list(csv.DictReader(out.open(encoding="utf-8")))
    assert len(rows) == 1 and rows[0]["raw_lines"] == "99"
