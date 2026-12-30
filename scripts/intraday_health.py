"""Runner-local health checks, independent of the scan poller and restored state."""
from datetime import datetime
import json
import os
from pathlib import Path
import sys
import time
from zoneinfo import ZoneInfo

from scripts.intraday_monitor import send_pushplus


def fresh_heartbeat(path, marker, now, limit):
    try:
        if path.stat().st_mtime_ns <= marker.stat().st_mtime_ns:
            return False
        state = json.loads(path.read_text(encoding="utf-8"))
        started = datetime.fromisoformat(state["provider"]["integration_verification"]["started_at"])
        updated = datetime.fromisoformat(state["updated_at"])
        return (started.tzinfo is not None and updated.tzinfo is not None
                and int(marker.stat().st_mtime) <= started.timestamp()
                and started <= updated <= now
                and started.astimezone(now.tzinfo).date() == now.date()
                and (now - updated).total_seconds() <= limit)
    except (OSError, KeyError, TypeError, ValueError, OverflowError):
        return False


def alert(reason):
    print(f"::error::{reason}", flush=True)
    token = os.getenv("PUSHPLUS_TOKEN", "").strip()
    if not token or not send_pushplus(
        token=token, topic=os.getenv("PUSHPLUS_TOPIC", "").strip(),
        title=reason,
        content=(f"时段 {os.environ['SESSION']}，运行编号 {os.environ['GITHUB_RUN_ID']}。"
                 "请立即核查主监控，扫描子任务独立运行。"),
        timeout_seconds=10.0,
    ):
        print("::warning::主监控故障告警发送失败", flush=True)


def main(mode):
    if mode == "exit":
        alert(f"盘中主监控异常退出（退出码 {int(sys.argv[2])}）")
        return 0
    marker = Path(os.environ["RUNNER_TEMP"]) / "intraday-start"
    state = Path("data/intraday/session_state.json")
    zone = ZoneInfo("Asia/Shanghai")
    if mode == "verify":
        if not fresh_heartbeat(state, marker, datetime.now(zone), 3600 * 5):
            print("::error::缺少本次启动后的当日心跳，禁止使用历史报告")
            return 1
        return 0
    limit = max(300, 180 + max(float(os.getenv(f"INTRADAY_{key}_INTERVAL_SECONDS", "0"))
                               for key in ("NORMAL", "FAST", "DEGRADED")))
    notified = False
    while True:
        time.sleep(30)
        now = datetime.now(zone)
        if now.timestamp() - marker.stat().st_mtime < limit:
            continue
        if fresh_heartbeat(state, marker, now, limit):
            notified = False
        elif not notified:
            alert(f"盘中主监控超过 {limit:g} 秒未写入有效心跳")
            notified = True


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
