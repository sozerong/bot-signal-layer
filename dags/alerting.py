"""DAG 실패 알림과 재시도 기록 (결정 40, 41).

작업이 재시도까지 모두 실패하면 레포 logs/alerts.log(JSON Lines, 컨테이너 안 /opt/project/logs/alerts.log)에 한 줄 남긴다.
환경 변수 SLACK_WEBHOOK_URL이 있으면 같은 내용을 슬랙에도 보낸다. 없으면 파일에만 남긴다.
재시도로 넘어갈 때마다 logs/retries.log에 한 줄 남긴다(알림은 없음). 실행 기록(scripts/run_log.py)이 둘을 센다.
서울 동네 찾기 dags/alerting.py의 notify_failure, send_slack에서 가져왔다. 가져오지 않은 것: ops.failure_log 표(GH에는
운영 DB가 없다), 에이전트 신호, 빌드 요약. 필요해지면 그때 옮긴다.
"""
import datetime
import json
import logging
import os
import urllib.request
from pathlib import Path

ALERT_FILE = Path("/opt/project/logs/alerts.log")
RETRY_FILE = Path("/opt/project/logs/retries.log")


def send_slack(text):
    """웹훅으로 메시지 하나. 주소가 없으면 False. 보내다 실패하면 예외(삼키지 않는다)."""
    url = os.environ.get("SLACK_WEBHOOK_URL")
    if not url:
        return False
    body = json.dumps({"text": text}, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=10) as response:
        response.read()
    return True


def _record(context):
    ti = context["task_instance"]
    return ti, {
        "at": datetime.datetime.now().astimezone().isoformat(timespec="seconds"),
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "map_index": ti.map_index,
        "run_id": ti.run_id,
        "try_number": ti.try_number,
        "error": repr(context.get("exception"))[:500],
    }


def _append(path, record):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception:  # 기록 때문에 실패 처리가 깨지면 안 된다. 원인은 작업 로그에 남는다
        logging.exception("%s 기록 실패", path.name)


def log_retry(context):
    """on_retry_callback: 재시도로 넘어갈 때 한 줄. 알림은 보내지 않는다(복구될 수 있으니)."""
    _append(RETRY_FILE, _record(context)[1])


def notify_failure(context):
    """on_failure_callback: 어느 DAG, 어느 작업, 어느 실행이 몇 번째 시도에서 왜 실패했는지 한 줄로 남긴다."""
    ti, record = _record(context)
    _append(ALERT_FILE, record)
    try:
        send_slack(f"[실패] {ti.dag_id}.{ti.task_id} (run {ti.run_id}, 시도 {ti.try_number}): {record['error']}")
    except Exception:
        logging.exception("슬랙 실패 알림 전송 실패")
