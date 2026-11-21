#!/usr/bin/env python3
"""Read-only cluster workload inventory usable before source deployment."""
import inspect


def remote_snapshot(proc_root="/proc", exclude_pids=()):
    """Return active workloads with Linux start ticks as their process identity.

    Inspect argument positions, never arbitrary command text: an SSH Python -c
    probe contains this function's source and must not match itself. Explicit
    exclusions let the pipeline ignore its own live controller PID on its node.
    """
    from pathlib import Path
    import re

    binaries = {"db_bench", "serverclient", "userclient"}
    scripts = {"prepare_sst_latency.py", "build_sst_latency_node.py", "mixgraph_runner.py"}
    excluded = {int(pid) for pid in exclude_pids}
    result = []
    for directory in Path(proc_root).iterdir():
        if not directory.name.isdigit() or int(directory.name) in excluded:
            continue
        name = None
        try:
            comm = (directory / "comm").read_text().strip()
            if comm in binaries:
                name = comm
        except (FileNotFoundError, ProcessLookupError):
            continue
        except PermissionError:
            comm = None
        try:
            argv = [part.decode("utf-8", errors="replace")
                    for part in (directory / "cmdline").read_bytes().split(b"\0") if part]
            executable = Path(argv[0]).name if argv else ""
            if executable in binaries or executable in scripts:
                name = executable
            elif re.fullmatch(r"python(?:\d+(?:\.\d+)*)?", executable):
                position = 2 if len(argv) > 1 and argv[1] == "-B" else 1
                if len(argv) > position and not argv[position].startswith("-"):
                    candidate = Path(argv[position]).name
                    if candidate in scripts:
                        name = candidate
        except (FileNotFoundError, ProcessLookupError):
            continue
        except PermissionError:
            # A matched binary is still busy when its arguments are private.
            pass
        if name is None:
            continue
        try:
            fields = (directory / "stat").read_text().rsplit(")", 1)[1].split()
            if fields[0] == "Z":
                continue
            start_ticks = fields[19]
            int(start_ticks)  # A partial or malformed stat must never look idle.
            result.append({"pid": int(directory.name), "name": name,
                           "start_ticks": start_ticks})
        except (FileNotFoundError, ProcessLookupError):
            continue
        except (PermissionError, ValueError, IndexError):
            result.append({"pid": int(directory.name), "name": name,
                           "start_ticks": None, "state": "unreadable"})
    return sorted(result, key=lambda row: row["pid"])


# Pipeline.remote invokes python -c SOURCE JSON. Embedding the same function
# avoids importing a source checkout that does not exist on a host yet.
IDLE_CODE = (
    "import json, sys\n" + inspect.getsource(remote_snapshot) +
    "\na = json.loads(sys.argv[1])\n"
    "print(json.dumps(remote_snapshot(a.get('proc_root', '/proc'), a.get('exclude_pids', ()))))\n"
)
