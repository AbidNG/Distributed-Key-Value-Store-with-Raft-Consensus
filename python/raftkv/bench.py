from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import time
from pathlib import Path

import httpx


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = int((len(sorted_vals) - 1) * pct)
    return sorted_vals[idx]


def _fmt_ms(seconds: float) -> str:
    ms = seconds * 1000.0
    if ms < 1.0:
        return f"{ms * 1000.0:.0f}µs"
    return f"{ms:.2f}ms"


def print_resource_usage(data_dir: Path, pid_prefix: str = "") -> None:
    pid_dir = data_dir / "pids"
    if not pid_dir.exists():
        return
    pid_files = sorted(pid_dir.glob(f"{pid_prefix}*.pid"))
    if not pid_files:
        return
    print("=== Node Resource Usage ===")
    for pf in pid_files:
        node = pf.stem
        pid = pf.read_text(encoding="utf-8").strip()
        cpu_str, rss_str = "n/a", "n/a"
        try:
            out = subprocess.check_output(
                ["ps", "-p", pid, "-o", "%cpu=,rss="],
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()
            parts = out.split()
            if len(parts) == 2:
                cpu_str = f"{parts[0]}%"
                rss_str = f"{float(parts[1]) / 1024.0:.2f} MB"
        except Exception:
            pass

        db_total = 0
        node_dir = data_dir / node
        for fname in ("raftkv.db", "raftkv.db-wal", "raftkv.db-shm"):
            fp = node_dir / fname
            if fp.exists():
                db_total += fp.stat().st_size
        db_str = f"{db_total / (1024.0 * 1024.0):.2f} MB" if db_total > 0 else "n/a"
        print(f"{node} (PID {pid}): CPU={cpu_str}, RSS={rss_str}, DB={db_str}")


async def run_benchmark(
    targets: list[str],
    duration: float,
    interval: float,
    concurrency: int,
    write_pct: int,
    key_space: int,
    data_dir: Path,
    pid_prefix: str,
) -> None:
    limits = httpx.Limits(
        max_connections=concurrency * 4,
        max_keepalive_connections=concurrency * 2,
    )
    async with httpx.AsyncClient(timeout=httpx.Timeout(5.0), limits=limits) as client:
        # Pre-populate keys so read-heavy runs hit existing keys.
        for i in range(key_space):
            payload = json.dumps({"value": f"init-{i}"})
            try:
                await client.put(
                    f"{targets[i % len(targets)]}/kv/bench:{i}",
                    content=payload,
                    headers={"Content-Type": "application/json"},
                )
            except Exception:
                pass

        total_ops = 0
        write_ops = 0
        read_ops = 0
        err_ops = 0
        latencies: list[float] = []
        interval_lat: list[float] = []

        start = time.perf_counter()
        stop_at = start + duration
        stop_flag = False

        async def checkpoint_loop() -> None:
            prev_ops = 0
            prev_err = 0
            while not stop_flag:
                await asyncio.sleep(interval)
                if stop_flag:
                    break
                cur_ops = total_ops
                cur_err = err_ops
                delta_ok = (cur_ops - prev_ops) - (cur_err - prev_err)
                prev_ops = cur_ops
                prev_err = cur_err

                sample = sorted(interval_lat)
                interval_lat.clear()
                avg = sum(sample) / len(sample) if sample else 0.0
                p50 = _percentile(sample, 0.50)
                p95 = _percentile(sample, 0.95)
                p99 = _percentile(sample, 0.99)
                elapsed_s = time.perf_counter() - start
                print(
                    f"[checkpoint {elapsed_s:.0f}s] throughput={delta_ok / interval:.2f} ops/s, "
                    f"total_ops={cur_ops}, errors={cur_err}, "
                    f"avg={_fmt_ms(avg)}, p50={_fmt_ms(p50)}, p95={_fmt_ms(p95)}, p99={_fmt_ms(p99)}"
                )
                print_resource_usage(data_dir, pid_prefix)

        async def worker(wid: int) -> None:
            nonlocal total_ops, write_ops, read_ops, err_ops
            i = 0
            while time.perf_counter() < stop_at:
                target = targets[(wid + i) % len(targets)]
                key = f"bench:{(wid * 1000 + i) % key_space}"
                t0 = time.perf_counter()
                is_write = ((i * 37 + wid * 13) % 100) < write_pct
                ok = False
                try:
                    if is_write:
                        write_ops += 1
                        resp = await client.put(
                            f"{target}/kv/{key}",
                            content=json.dumps({"value": f"v-{wid}-{i}"}),
                            headers={"Content-Type": "application/json"},
                        )
                    else:
                        read_ops += 1
                        resp = await client.get(f"{target}/kv/{key}")
                    ok = resp.status_code in (200, 404)
                except Exception:
                    ok = False

                dt = time.perf_counter() - t0
                total_ops += 1
                if ok:
                    latencies.append(dt)
                    if interval > 0:
                        interval_lat.append(dt)
                else:
                    err_ops += 1
                i += 1

        cp_task = asyncio.create_task(checkpoint_loop()) if interval > 0 else None
        await asyncio.gather(*(worker(w) for w in range(concurrency)))
        stop_flag = True
        if cp_task is not None:
            cp_task.cancel()
            await asyncio.gather(cp_task, return_exceptions=True)

        elapsed = time.perf_counter() - start
        latencies.sort()
        ok_ops = total_ops - err_ops
        avg = sum(latencies) / len(latencies) if latencies else 0.0
        p50 = _percentile(latencies, 0.50)
        p95 = _percentile(latencies, 0.95)
        p99 = _percentile(latencies, 0.99)
        max_lat = latencies[-1] if latencies else 0.0
        err_rate = (err_ops / total_ops * 100.0) if total_ops > 0 else 0.0

        print("=== RaftKV Benchmark Results ===")
        print(f"Duration:       {elapsed:.3f}s")
        print(f"Concurrency:    {concurrency} workers ({write_pct}% writes / {100 - write_pct}% reads)")
        print(
            f"Total Ops:      {total_ops} (writes={write_ops}, reads={read_ops}, "
            f"errors={err_ops}, error_rate={err_rate:.2f}%)"
        )
        print(f"Throughput:     {ok_ops / elapsed:.2f} ops/sec")
        print(f"Latency Avg:    {_fmt_ms(avg)}")
        print(f"Latency P50:    {_fmt_ms(p50)}")
        print(f"Latency P95:    {_fmt_ms(p95)}")
        print(f"Latency P99:    {_fmt_ms(p99)}")
        print(f"Latency Max:    {_fmt_ms(max_lat)}")
        print_resource_usage(data_dir, pid_prefix)


def main() -> None:
    parser = argparse.ArgumentParser(description="RaftKV Benchmark Driver")
    parser.add_argument(
        "--targets",
        default="http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083",
    )
    parser.add_argument("--duration", type=float, default=15.0, help="Duration in seconds")
    parser.add_argument("--interval", type=float, default=0.0, help="Checkpoint interval in seconds")
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--write-pct", type=int, default=70)
    parser.add_argument("--keys", type=int, default=200)
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--pid-prefix", default="")
    args = parser.parse_args()

    targets = [t.strip().rstrip("/") for t in args.targets.split(",") if t.strip()]
    asyncio.run(
        run_benchmark(
            targets=targets,
            duration=args.duration,
            interval=args.interval,
            concurrency=args.concurrency,
            write_pct=args.write_pct,
            key_space=args.keys,
            data_dir=Path(args.data_dir),
            pid_prefix=args.pid_prefix,
        )
    )


if __name__ == "__main__":
    main()
