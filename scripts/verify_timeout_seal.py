#!/usr/bin/env python3
"""恢复等待超时结论锁定 · 回归验证器（仅 Python 标准库）。

对应现场缺陷剧本：
  维修员用普通信号向暂停的检具发出 11、12；排空静默窗口 drain_idle_ms=1500，
  恢复请求 wait_timeout=0.2。旧实现中 resume 超时先把轮次收口为
  drain_timeout / 12=pending_verify 并落盘，约 1.5s 后晚到的 drained
  事件又把同一轮改成 drained / 12=merged 并重写 report.json，导致超时
  响应、后续查询与落盘报告互相矛盾。

本脚本验证修复后的契约：
  1. 超时响应即本轮结论：status=drain_timeout，实收顺序锁定为超时时刻
     的 [11]，12 仍为 pending_verify（不判合并）；
  2. 此后 GET 原轮与读取 report.json，status / received_order /
     逐号判定（及 drained_confirmed、汇总）与超时响应完全一致；
  3. 晚到的 received / drained / process_exited 仍出现在原轮
     events 时间线、audit.jsonl 与 gauge/receipts.jsonl；
  4. 超时后无需等待旧进程退出，下一轮可立即建轮并正常试跑；
  5. 等待时限内确认 drained / 检具提前退出，仍沿用原有对账规则
     （drained → 未收编号 merged；exit_before_drain → pending_verify）；
  6. 引擎级竞态：锁定后才到达的 received/drained 只入运行记录，
     不改变快照结论与已落盘报告。

用法：
  python3 scripts/verify_timeout_seal.py                # 自动拉起 API
  BASE_URL=http://127.0.0.1:8080 python3 scripts/verify_timeout_seal.py
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

_checks: List[Tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: Any = "") -> None:
    _checks.append((name, bool(cond), str(detail)))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f"  -- {detail}" if detail != "" else ""), flush=True)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def api(method: str, path: str, body: Optional[Dict[str, Any]] = None,
        base: str = "", timeout: float = 30.0) -> Tuple[int, Any]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def verdict_map(snap: Dict[str, Any]) -> Dict[int, str]:
    return {item["id"]: item["verdict"] for item in snap["reconciliation"]}


def conclusion_core(snap: Dict[str, Any]) -> Dict[str, Any]:
    """跨响应/查询/报告比对的“本轮结论”核心字段。"""
    return {
        "status": snap["status"],
        "sealed": bool(snap.get("sealed")),
        "received_order": list(snap["received_order"]),
        "verdicts": verdict_map(snap),
        "drained_confirmed": bool(snap["drained_confirmed"]),
        "reconcile_reason": snap["reconcile_reason"],
        "summary": dict(snap["summary"]),
    }


def wait_health(base: str, timeout: float = 20.0) -> Dict[str, Any]:
    deadline = time.time() + timeout
    last: Optional[Exception] = None
    while time.time() < deadline:
        try:
            status, data = api("GET", "/api/health", base=base)
            if status == 200 and data.get("status") == "ok":
                return data
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.25)
    raise RuntimeError(f"health check failed: {last}")


# ---------------------------------------------------------------------------
# Part A：引擎级确定性竞态（锁定后晚到事件不得改写结论/报告）
# ---------------------------------------------------------------------------
def engine_race_test() -> Path:
    import pathlib
    from diagnose_api.engine import Round, RoundManager

    data_dir = Path(tempfile.mkdtemp(prefix="ogd-seal-unit-"))
    manager = RoundManager(gauge_bin=str(ROOT / "gauge_sample" / "gauge_receiver"),
                           data_dir=data_dir)
    r = Round(round_id="r-seal-unit", mode="normal", exit_before_drain=False,
              gauge_bin=str(ROOT / "gauge_sample" / "gauge_receiver"),
              data_dir=data_dir, drain_idle_ms=1500)
    manager._rounds[r.round_id] = r  # noqa: SLF001（测试同包内行为）
    r.batches.append({
        "batch_index": 1, "batch_id": "b-unit", "created_at": "t",
        "ids": [11, 12],
        "results": [
            {"id": 11, "ok": True, "rc": 0, "errno": 0},
            {"id": 12, "ok": True, "rc": 0, "errno": 0},
        ],
    })
    r.sent_ids.update({11, 12})

    # 超时时刻之前：仅 11 的实收事件到达（与真实 1500ms/0.2s 剧本一致）。
    manager._on_gauge_event(r, {"event": "received", "order": 1, "id": 11,
                                "signal": 10, "si_code": -1})
    with manager._lock:  # noqa: SLF001
        manager._finalize_timeout_locked(r, 0.2)  # noqa: SLF001

    sealed_snap = manager.snapshot(r)
    core = conclusion_core(sealed_snap)
    check("引擎竞态：超时锁定结论为 drain_timeout/[11]/12=pending",
          core["status"] == "drain_timeout" and core["sealed"] is True
          and core["received_order"] == [11]
          and core["verdicts"] == {11: "received", 12: "pending_verify"}
          and core["drained_confirmed"] is False, core)

    report_path = r.report_path
    check("引擎竞态：超时时刻已落盘 report.json", report_path.exists())
    disk_at_timeout = json.loads(report_path.read_text(encoding="utf-8"))
    check("引擎竞态：落盘报告与超时结论一致",
          conclusion_core(disk_at_timeout) == core)

    # ---- 超时之后：12 的实收、drained 确认、进程退出才晚到 ----
    manager._on_gauge_event(r, {"event": "received", "order": 2, "id": 12,
                                "signal": 10, "si_code": -1})
    manager._on_gauge_event(r, {"event": "drained", "received_count": 2,
                                "received_order": [11, 12]})

    class _FakeProc:
        returncode = 0

        def wait(self) -> int:
            return 0

    r.proc = _FakeProc()  # type: ignore[assignment]
    manager._reap(r)  # 直接驱动收口线程逻辑（含 process_exited 留痕）

    later = manager.snapshot(r)
    check("引擎竞态：晚到事件后快照结论仍与超时一致",
          conclusion_core(later) == core,
          (conclusion_core(later), core))
    check("引擎竞态：晚到实收进入 late_receipts 而非对账序列",
          [rc["id"] for rc in later["late_receipts"]] == [12]
          and later["received_order"] == [11]
          and {x["id"]: x.get("received_order") for x in later["reconciliation"]}
          == {11: 1, 12: None},
          {"late": later["late_receipts"], "order": later["received_order"]})
    check("引擎竞态：晚到 drained 只留痕（late_drained_at）不改状态",
          later["late_drained_at"] is not None
          and later["status"] == "drain_timeout"
          and later["drained_confirmed"] is False)
    ev_names = [e.get("event") for e in later["events"]]
    check("引擎竞态：事件线保留晚到 received/drained/process_exited",
          {"received", "drained", "process_exited"} <= set(ev_names), ev_names)

    disk_after = json.loads(report_path.read_text(encoding="utf-8"))
    check("引擎竞态：report.json 未被晚到 drained 改写结论",
          conclusion_core(disk_after) == core
          and verdict_map(disk_after)[12] == "pending_verify",
          conclusion_core(disk_after))

    audit_lines = (manager.audit_path.read_text(encoding="utf-8")
                   if manager.audit_path.exists() else "")
    # 注：drain_timeout 动作审计由 resume() 层写入，HTTP 部分覆盖；
    # 这里直接驱动事件/收口路径，应留下晚到事件与退出的审计。
    check("引擎竞态：audit.jsonl 记录晚到 gauge_received/gauge_drained/退出",
          '"action": "gauge_received"' in audit_lines
          and '"action": "gauge_drained"' in audit_lines
          and '"action": "process_exited"' in audit_lines,
          audit_lines[-400:])
    return data_dir


# ---------------------------------------------------------------------------
# Part B：真实 ELF + HTTP 的 1500ms / 0.2s 现场剧本
# ---------------------------------------------------------------------------
def http_scenario(base: str, data_dir: Optional[Path]) -> None:
    health = wait_health(base)
    check("HTTP：健康检查 ELF 就绪", health.get("gauge_available") is True,
          health.get("gauge_bin"))

    # ---- 主剧本：drain 静默 1500ms，恢复只等 0.2s，发送 [11,12] ----
    status, r = api("POST", "/api/rounds",
                    {"mode": "normal", "drain_idle_ms": 1500}, base=base)
    check("HTTP 主剧本：建轮 201 且 paused",
          status == 201 and r.get("status") == "paused", (status, r.get("status")))
    rid = r["round_id"]

    status, r = api("POST", f"/api/rounds/{rid}/batches", {"ids": [11, 12]},
                    base=base)
    check("HTTP 主剧本：[11,12] 两发均发送成功",
          status == 201
          and [x["ok"] for x in r["batches"][-1]["results"]] == [True, True],
          status)

    t0 = time.monotonic()
    status, tout = api("POST", f"/api/rounds/{rid}/resume",
                       {"wait_timeout": 0.2}, base=base, timeout=10)
    elapsed = time.monotonic() - t0
    check("HTTP 主剧本：恢复请求约 0.2s 即返回（不等到 1500ms 排空窗口）",
          status == 200 and elapsed < 1.0, f"HTTP {status}, {elapsed:.3f}s")

    core_tout = conclusion_core(tout)
    check("HTTP 主剧本：超时响应即结论 drain_timeout",
          tout.get("status") == "drain_timeout"
          and tout.get("sealed") is True
          and tout.get("timeout_wait_s") == 0.2,
          {"status": tout.get("status"), "sealed": tout.get("sealed"),
           "wait": tout.get("timeout_wait_s")})
    check("HTTP 主剧本：保留超时时刻实收顺序 [11]",
          tout.get("received_order") == [11], tout.get("received_order"))
    v = verdict_map(tout)
    check("HTTP 主剧本：11=received，12 继续 pending_verify（不得提前合并）",
          v.get(11) == "received" and v.get(12) == "pending_verify", v)
    check("HTTP 主剧本：汇总 merged=0 pending=1 received=1",
          tout["summary"] == {"sent": 2, "send_ok": 2, "send_failed": 0,
                              "received": 1, "merged": 0, "pending_verify": 1},
          tout["summary"])
    check("HTTP 主剧本：超时诊断明确 12 保留待核且结论锁定",
          "待核" in tout.get("diagnosis", "") and "12" in tout.get("diagnosis", ""),
          tout.get("diagnosis"))

    # ---- 旧轮仍在后台走完 1500ms 排空；不等它，立即试跑下一轮 ----
    status, r2 = api("POST", "/api/rounds",
                     {"mode": "normal", "drain_idle_ms": 200}, base=base)
    rid2 = r2.get("round_id")
    check("HTTP 下一轮：超时后可立即建轮（旧轮尚未晚到排空）",
          status == 201 and r2.get("status") == "paused", (status, r2.get("status")))
    if rid2:
        status, r2 = api("POST", f"/api/rounds/{rid2}/batches", {"ids": [7, 8]},
                         base=base)
        status, r2 = api("POST", f"/api/rounds/{rid2}/resume",
                         {"wait_timeout": 5}, base=base)
        check("HTTP 下一轮：立即试跑正常收口 drained（普通合并 [7]，8=merged）",
              status == 200 and r2.get("status") == "drained"
              and r2.get("received_order") == [7]
              and verdict_map(r2).get(8) == "merged",
              (status, r2.get("status"), r2.get("received_order"),
               verdict_map(r2)))

    # ---- 等待旧轮晚到事件（drain 窗口 1500ms + 余量）----
    time.sleep(2.4)
    status, later = api("GET", f"/api/rounds/{rid}", base=base)
    check("HTTP 一致性：超时后 GET 原轮 200", status == 200, status)
    check("HTTP 一致性：GET 原轮结论与超时响应完全一致",
          conclusion_core(later) == core_tout,
          {"timeout": core_tout, "later": conclusion_core(later)})
    ev_names = [e.get("event") for e in later.get("events", [])]
    check("HTTP 运行记录：原轮事件线可查晚到 drained 与 process_exited",
          "drained" in ev_names and "process_exited" in ev_names, ev_names)
    check("HTTP 运行记录：晚到 drained 后仍为锁定的 drain_timeout",
          later.get("status") == "drain_timeout"
          and later.get("late_drained_at") is not None,
          {"status": later.get("status"),
           "late_drained_at": later.get("late_drained_at")})

    # ---- 落盘报告一致性（自拉起时 data_dir 已知；Compose 下尝试挂载目录）----
    report_path: Optional[Path] = None
    if data_dir is not None:
        report_path = Path(data_dir) / "rounds" / rid / "report.json"
    else:
        compose_report = ROOT / "data" / "rounds" / rid / "report.json"
        if compose_report.exists():
            report_path = compose_report
    if report_path is not None and report_path.exists():
        disk = json.loads(report_path.read_text(encoding="utf-8"))
        check("HTTP 落盘：report.json 结论与超时响应一致",
              conclusion_core(disk) == core_tout,
              {"disk": conclusion_core(disk), "timeout": core_tout})
        check("HTTP 落盘：报告中 12 仍为 pending_verify（未被改写为 merged）",
              verdict_map(disk).get(12) == "pending_verify"
              and disk.get("status") == "drain_timeout",
              verdict_map(disk))
        audit_path = report_path.parent.parent.parent / "audit.jsonl"
        if audit_path.exists():
            audit_text = audit_path.read_text(encoding="utf-8")
            check("HTTP 落盘审计：audit.jsonl 含 drain_timeout/gauge_drained/退出",
                  '"action": "drain_timeout"' in audit_text
                  and '"action": "gauge_drained"' in audit_text
                  and '"action": "process_exited"' in audit_text,
                  audit_path)
        receipts_log = report_path.parent / "gauge" / "receipts.jsonl"
        check("HTTP 收据日志：gauge/receipts.jsonl 保留 received 11 与 drained",
              receipts_log.exists()
              and '"event":"received","order":1,"id":11' in
              receipts_log.read_text(encoding="utf-8").replace(" ", "")
              and '"event":"drained"' in receipts_log.read_text(encoding="utf-8"),
              str(receipts_log))
    else:
        check("HTTP 落盘：可定位 report.json 做一致性比对", False,
              f"report not found under {data_dir or ROOT/'data'}")

    # ---- 等待时限内：drained 确认沿用原对账规则（1500ms 窗口但等 5s）----
    status, r = api("POST", "/api/rounds",
                    {"mode": "normal", "drain_idle_ms": 1500}, base=base)
    rid3 = r["round_id"]
    api("POST", f"/api/rounds/{rid3}/batches", {"ids": [11, 12]}, base=base)
    status, r3 = api("POST", f"/api/rounds/{rid3}/resume",
                     {"wait_timeout": 5}, base=base, timeout=15)
    v3 = verdict_map(r3)
    check("时限内规则：长等待收到 drained → status=drained，[11] received、"
          "12=merged（原对账规则不变）",
          status == 200 and r3.get("status") == "drained"
          and r3.get("received_order") == [11]
          and v3.get(11) == "received" and v3.get(12) == "merged",
          (status, r3.get("status"), r3.get("received_order"), v3))

    # ---- 等待时限内：检具提前退出沿用原对账规则（12 → pending_verify）----
    status, r = api("POST", "/api/rounds",
                    {"mode": "normal", "exit_before_drain": True,
                     "drain_idle_ms": 400}, base=base)
    rid4 = r["round_id"]
    api("POST", f"/api/rounds/{rid4}/batches", {"ids": [11, 12]}, base=base)
    status, r4 = api("POST", f"/api/rounds/{rid4}/resume",
                     {"wait_timeout": 2}, base=base, timeout=10)
    v4 = verdict_map(r4)
    check("时限内规则：提前退出 → receiver_exited，11 received、"
          "12=pending_verify（不判合并）",
          status == 200 and r4.get("status") == "receiver_exited"
          and r4.get("received_order") == [11]
          and v4.get(11) == "received" and v4.get(12) == "pending_verify",
          (status, r4.get("status"), r4.get("received_order"), v4))


def main() -> int:
    external_base = os.environ.get("BASE_URL", "").rstrip("/")
    server_proc: Optional[subprocess.Popen] = None
    server_log = None
    data_dir: Optional[Path] = None
    base = external_base

    try:
        unit_data = engine_race_test()
    except Exception as exc:  # noqa: BLE001
        check("引擎级竞态测试执行", False, repr(exc))
        unit_data = None

    if not base:
        port = int(os.environ["VERIFY_PORT"]) if os.environ.get("VERIFY_PORT") \
            else free_port()
        data_dir = Path(tempfile.mkdtemp(prefix="ogd-timeout-seal-"))
        log_path = data_dir / "server.log"
        server_log = open(log_path, "wb")  # noqa: SIM115
        env = {**os.environ, "PORT": str(port), "HOST": "127.0.0.1",
               "GAUGE_BIN": str(ROOT / "gauge_sample" / "gauge_receiver"),
               "DATA_DIR": str(data_dir), "PYTHONPATH": str(ROOT)}
        print(f"[verify-seal] spawning API on 127.0.0.1:{port} "
              f"(data={data_dir})", flush=True)
        server_proc = subprocess.Popen(
            [sys.executable, "-m", "diagnose_api.main"], cwd=str(ROOT),
            env=env, stdout=server_log, stderr=subprocess.STDOUT)
        base = f"http://127.0.0.1:{port}"
        try:
            wait_health(base)
        except Exception as exc:  # noqa: BLE001
            check("HTTP 服务健康检查", False, exc)
            if server_log is not None:
                server_log.close()
            print(log_path.read_text(errors="replace")[-4000:])
            return 2
    else:
        print(f"[verify-seal] using external BASE_URL={base}", flush=True)

    try:
        http_scenario(base, data_dir)
    finally:
        if server_proc is not None:
            server_proc.terminate()
            try:
                server_proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server_proc.kill()
                server_proc.wait(timeout=5)
        if server_log is not None:
            server_log.close()

    failed = [c for c in _checks if not c[1]]
    print("\n" + "=" * 72)
    print(f"超时锁定回归验证项 {len(_checks)} 个，通过 {len(_checks) - len(failed)}，"
          f"失败 {len(failed)}")
    if failed:
        print("失败项：")
        for name, _, detail in failed:
            print(f"  - {name} :: {detail}")
        return 1
    print("TIMEOUT_SEAL_CHECKS_PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
