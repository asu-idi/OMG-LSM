#!/bin/bash
# cg_exec.sh — confine a launch to our per-user cgroup slice, then exec it.
#
#     cg_exec.sh <cmd> [args...]
#
# [2026-09-17 shared-cluster regime] the lab now shares 54/87/88 (and 71) via per-user cgroup
# slices (/sys/fs/cgroup/<user>, cgroup v2: cpuset = the NUMA node owning the 100G NIC, memory.max
# set).  Moving a pid into the slice needs root (v2 common-ancestor rule), so a sudo-NOPASSWD
# root helper is used: `<helper> write <cgroup-file> <value>` (== `sudo sh -c "echo VALUE > PATH"`).
# Node 71 has no slice/helper: there a rootless `systemd-run --user --scope -p MemoryMax=` caps
# memory and `taskset` pins CPUs.
#
# Behaviour is keyed on the env (all pass-through from run/run_group.sh's CGENV prefix):
#   CG_NAME     unset/empty => `exec "$@"` immediately: zero side effects, no output. This is the
#               isolation default — every launch line is byte-identical to the pre-cgroup harness.
#   CG_NAME=X   1. /sys/fs/cgroup/X exists AND a helper is found (first executable of: $CG_HELPER,
#                  /usr/local/bin/cgroup_helper.sh (87/88), /data/viraj/.../root_cgroup_helper.sh (54))
#                  => `sudo -n <helper> write /sys/fs/cgroup/X/cgroup.procs $$`, verify via
#                  /proc/self/cgroup, print one receipt line to stderr, exec. Failure => WARN, next.
#               2. else CG_MEM_MAX set and systemd-run usable => rootless transient scope:
#                  `systemd-run --user --scope -q -p MemoryMax=$CG_MEM_MAX [taskset -c $CG_CPUS] cmd`
#                  ★ REQUIRES `loginctl enable-linger` for our user on that host (one-time, no sudo:
#                  `loginctl enable-linger $(id -un)`). A --user scope lives in user@UID.service, whose
#                  lifetime is bound to our logind sessions unless linger is on: the detached RUN driver
#                  (setsid nohup … &, ssh returns at once) would then survive only as long as run_group's
#                  ControlMaster session — a master drop/reconnect (the lsass ~300s path) ends the last
#                  session, stops user@, stops the scope and SIGTERMs userclient mid-run. setsid/nohup
#                  do NOT protect against that. No linger => WARN and fall to 3 (never a doomed scope).
#               3. else WARN "running unconfined" and exec — unless CG_STRICT=1: exit 7, cmd NOT run.
#   CG_HELPER   optional explicit helper path (tried first).
#   CG_MEM_MAX  memory cap for the systemd-run fallback (e.g. 200G). Ignored on the helper path
#               (the slice's memory.max is authoritative there).
#   CG_CPUS     taskset cpu list for the systemd-run fallback only (e.g. "0-27,56-83"). Ignored on the
#               helper path (the slice's cpuset applies; a taskset OUTSIDE the cpuset would EINVAL).
#   CG_STRICT   1 => never run unconfined (exit 7 instead). Default 0.
#
# The pid moved is $$ (this script), which `exec` then BECOMES, so the launched process — and every
# child it forks (csa_server via start_csa.sh, userclient via bash -c, procp's JVM) — inherits the
# slice. Never touches a cgroup file directly; the only sudo is `sudo -n <helper>`.
# Exit codes (own): 2 usage | 7 CG_STRICT=1 and no confinement mechanism. Otherwise the command's.
set -u

[ $# -ge 1 ] || { echo "usage: cg_exec.sh <cmd> [args...]" >&2; exit 2; }

CG_NAME=${CG_NAME:-}
CG_MEM_MAX=${CG_MEM_MAX:-}
CG_CPUS=${CG_CPUS:-}
CG_STRICT=${CG_STRICT:-0}
CG_HELPER=${CG_HELPER:-}

# ---- off: the default. No output, no side effects. ----
[ -n "$CG_NAME" ] || exec "$@"

HN=$(hostname 2>/dev/null || echo '?')
CGDIR="/sys/fs/cgroup/$CG_NAME"

# ---- 1. root-helper path (54/87/88): move $$ into the pre-created slice ----
helper=""
for h in "$CG_HELPER" /usr/local/bin/cgroup_helper.sh \
         /data/viraj/projects/trace-llm-project/LLM-Trace-Auto-Tuning/utils/root_cgroup_helper.sh; do
  [ -n "$h" ] && [ -x "$h" ] && { helper="$h"; break; }
done
if [ -d "$CGDIR" ] && [ -n "$helper" ]; then
  # -n: never prompt (no tty on the ssh/nohup path). The helper's own output is kept for the WARN.
  _out=$(sudo -n "$helper" write "$CGDIR/cgroup.procs" "$$" 2>&1); _rc=$?
  # cgroup v2: /proc/<pid>/cgroup has exactly one line "0::/<path>". Verify the move actually
  # landed here — a helper that exits 0 without moving us must not pass as confined.
  if [ "$_rc" -eq 0 ] && grep -qx "0::/$CG_NAME" "/proc/$$/cgroup" 2>/dev/null; then
    echo "[cg_exec] $HN pid=$$ -> $CGDIR cpus=$(cat "$CGDIR/cpuset.cpus.effective" 2>/dev/null || echo '?') mem=$(cat "$CGDIR/memory.max" 2>/dev/null || echo '?')" >&2
    exec "$@"
  fi
  echo "[cg_exec] WARN $HN: helper $helper failed to move pid $$ into $CGDIR (rc=$_rc, now in '$(cat "/proc/$$/cgroup" 2>/dev/null)'): ${_out:-<no output>} -- trying next mechanism" >&2
elif [ ! -d "$CGDIR" ]; then
  echo "[cg_exec] WARN $HN: $CGDIR does not exist -- trying next mechanism" >&2
else
  echo "[cg_exec] WARN $HN: no cgroup helper found (CG_HELPER/ /usr/local/bin/cgroup_helper.sh/ root_cgroup_helper.sh) -- trying next mechanism" >&2
fi

# ---- 2. rootless fallback (71): transient user scope with a memory cap (+ optional taskset) ----
if [ -n "$CG_MEM_MAX" ] && command -v systemd-run >/dev/null 2>&1; then
  _uid=$(id -u)
  export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$_uid}"
  export DBUS_SESSION_BUS_ADDRESS="${DBUS_SESSION_BUS_ADDRESS:-unix:path=/run/user/$_uid/bus}"
  # Without the user bus systemd-run fails and (being exec'd) the command would NEVER start; treat
  # that as "no mechanism" so the CG_STRICT verdict below decides, instead of a silent dead launch.
  # Without LINGER the scope dies with our last logind session (see header): a launch that runs for
  # minutes and then gets SIGTERMed is worse than an unconfined one, so that is "no mechanism" too.
  _linger=$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null || echo '?')
  if [ ! -S "/run/user/$_uid/bus" ]; then
    echo "[cg_exec] WARN $HN: systemd-run present but no user bus at /run/user/$_uid/bus" >&2
  elif [ "$_linger" != yes ]; then
    echo "[cg_exec] WARN $HN: systemd-run --user scope refused: linger is '$_linger' (need yes; one-time: loginctl enable-linger $(id -un)) -- a detached launch would be SIGTERMed when the last ssh session ends" >&2
  else
    echo "[cg_exec] $HN pid=$$ -> systemd-run --user --scope MemoryMax=$CG_MEM_MAX${CG_CPUS:+ taskset -c $CG_CPUS} (no $CGDIR slice here, linger=yes)" >&2
    exec systemd-run --user --scope -q -p "MemoryMax=$CG_MEM_MAX" ${CG_CPUS:+taskset -c "$CG_CPUS"} "$@"
  fi
fi

# ---- 3. nothing worked ----
if [ "$CG_STRICT" = 1 ]; then
  echo "[cg_exec] FATAL $HN: CG_STRICT=1 and no cgroup mechanism (slice+helper / systemd-run+CG_MEM_MAX); NOT running: $*" >&2
  exit 7
fi
echo "[cg_exec] WARN no cgroup mechanism on $HN; running unconfined" >&2
exec "$@"
