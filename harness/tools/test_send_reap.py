#!/usr/bin/env python3
"""[send-reap 2026-10-28] The ordered replay must not deadlock with a server that writes large responses synchronously.

Shard doubles from test_live_arm_barrier.py answer every GET hit with --get_bytes (8 MiB) and the dependent trace carries
--put_bytes (8 MiB) PUTs, so a worker that blocks in a plain write of a PUT while the server blocks in the write of an
earlier response on the same connection hangs forever (lab 10-28, ilsi_2 worker 43). No migration. PASS = the run with
the given client completes within --limit seconds with every op answered (no DEAD worker). To see the hang, run it with
a client built before the fix: it times out.
Usage: python3 tools/test_send_reap.py [--client build/userclient] [--limit 90]
"""
import argparse, re, shutil, subprocess, sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_live_arm_barrier import Cluster, REPO  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--client", default=str(REPO / "build" / "userclient"))
    ap.add_argument("--get_bytes", type=int, default=8 << 20)
    ap.add_argument("--put_bytes", type=int, default=8 << 20)
    ap.add_argument("--limit", type=float, default=90.0)
    a = ap.parse_args()
    scratch = REPO / "build" / "_test_send_reap"
    shutil.rmtree(scratch, ignore_errors=True); scratch.mkdir(parents=True)
    trace = scratch / "dep_big.rtrace"
    subprocess.run([sys.executable, str(REPO / "tools" / "make_synth_rtrace.py"), "--out", str(trace), "--dep", "v2",
                    "--dep_requests", "300", "--dep_put_bytes", str(a.put_bytes)], check=True, capture_output=True)
    cl = Cluster(src=1, dst=0, put_delay_ms=0.0, big_get_bytes=a.get_bytes)
    try:
        common = [str(Path(a.client).resolve()), f"--shards=127.0.0.1:{cl.ports[0]},127.0.0.1:{cl.ports[1]}", "--mode=keyrange",
                  "--key_space=20000", "--value_size=0", "--workload=trace", f"--trace_file={trace}"]
        subprocess.run(common + ["--phase=load", "--threads=4", "--pipeline=64"], cwd=scratch, check=True, capture_output=True, timeout=120)
        cl.delaying = True
        t0 = time.monotonic()
        try:
            res = subprocess.run(common + ["--phase=run", "--run_seconds=6", f"--out_dir={scratch}", "--trace_rate=400",
                                           "--trace_status_s=2", "--trace_order=1", "--trace_workers=2"],
                                 cwd=scratch, capture_output=True, text=True, timeout=a.limit)
        except subprocess.TimeoutExpired:
            print(f"RESULT FAIL: the client did not finish within {a.limit:.0f} s (deadlock)"); return 1
        log = res.stdout + res.stderr
        dead = re.findall(r"ordered worker \d+ DEAD.*", log)
        gets = re.search(r"^\s*GET\s+n=(\d+)", log, re.M)
        print(f"client rc={res.returncode} in {time.monotonic() - t0:.1f} s, GET n={gets.group(1) if gets else '?'}, dead={dead[:2]}, shard errors={cl.errors[:2]}")
        ok = res.returncode == 0 and not dead and not cl.errors
        print("RESULT", "PASS" if ok else "FAIL")
        if ok: shutil.rmtree(scratch, ignore_errors=True)
        return 0 if ok else 1
    finally:
        cl.close()


if __name__ == "__main__":
    sys.exit(main())
