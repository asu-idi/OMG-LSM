#!/usr/bin/env python3
"""Site configuration of the harness: every host address, path and account, read from cluster.env.

cluster.env (cluster.env.example in the harness root documents it) is the shell file the launchers source. It is read
here the same way, by bash (``set -a; . FILE; env -0``), so ``$(...)`` and ``$HOME`` in it are evaluated on this node.
The file is $OMG_CLUSTER_ENV, default <harness root>/cluster.env. Without the file, the generic defaults of
cluster.env.example apply so that the unit tests run anywhere; a script that touches the cluster calls require() first.

Nodes are named by the last octet of their data-network address: node N is host(N) = OMG_SUBNET.N.
"""
import os
from pathlib import Path
import re
import socket
import subprocess


HARNESS_ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = Path(os.path.abspath(os.path.expanduser(
    os.environ.get("OMG_CLUSTER_ENV") or str(HARNESS_ROOT / "cluster.env"))))

# The values of cluster.env.example, used when no cluster.env exists.
DEFAULTS = {
    "OMG_SUBNET": "10.0.0", "OMG_CN_A": "11", "OMG_CN_B": "12", "OMG_DRIVER": "13", "SN_HOSTS": "21 22",
    "OMG_NN": "21", "OMG_NN_PORT": "9000",
    "OMG_NODE_ROOT": "/data/omg", "OMG_HARNESS_DIR": "/data/omg/harness", "OMG_ENGINE_SRC": "/data/omg/engine",
    "OMG_ENGINE_BUILD": "/data/omg/engine/build", "OMG_LOCAL_DIR": "/nvme/omg",
    "OMG_JAVA_HOME": "/usr/lib/jvm/java-11-openjdk-amd64", "OMG_HADOOP_HOME": "/opt/hadoop-3.3.1",
    "OMG_HDFS_USER": "hdfs", "OMG_SSH_CONFIG": os.path.expanduser("~/.ssh/config"),
}
# A cluster.env must set these (run/run_group.sh checks the same list, plus the storage nodes). The others have
# defaults: OMG_NN_PORT 9000, OMG_LOCAL_DIR $OMG_NODE_ROOT/local, OMG_SSH_CONFIG $HOME/.ssh/config.
REQUIRED = ("OMG_SUBNET", "OMG_CN_A", "OMG_CN_B", "OMG_DRIVER", "SN_HOSTS", "OMG_NN", "OMG_NODE_ROOT",
            "OMG_HARNESS_DIR", "OMG_ENGINE_SRC", "OMG_ENGINE_BUILD", "OMG_JAVA_HOME", "OMG_HADOOP_HOME",
            "OMG_HDFS_USER")


def _evaluate(path):
    """The environment after sourcing the file with every assignment exported; None if there is no file."""
    if not path.is_file():
        return None
    # The file's own output goes to stderr so that only env -0 reaches stdout.
    script = 'set -a; . "$OMG_CLUSTER_ENV" >&2 || exit $?; env -0'
    result = subprocess.run(["bash", "-c", script], env=dict(os.environ, OMG_CLUSTER_ENV=str(path)),
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
    if result.returncode:
        raise RuntimeError(f"{path}: sourcing with bash exited {result.returncode}: "
                           + result.stderr.decode(errors="replace").strip())
    pairs = (item.split("=", 1) for item in result.stdout.decode(errors="surrogateescape").split("\0") if "=" in item)
    return dict(pairs)


_ENV = _evaluate(ENV_FILE)
FOUND = _ENV is not None
MISSING = tuple(key for key in REQUIRED if FOUND and not _ENV.get(key, "").strip())


def _value(key):
    value = _ENV.get(key, "").strip() if FOUND else ""
    return value or DEFAULTS[key]


SUBNET = _value("OMG_SUBNET")
CN_A = _value("OMG_CN_A")          # compute node A: shard s0; the controller node of the scripts
CN_B = _value("OMG_CN_B")          # compute node B: shard s1
DRIVER = _value("OMG_DRIVER")      # load generator (userclient)
SN_HOSTS = tuple(_value("SN_HOSTS").split())   # storage nodes: HDFS DataNodes + compaction service agents
NN = _value("OMG_NN")              # HDFS NameNode
NN_PORT = _value("OMG_NN_PORT")
NODE_ROOT = Path(_value("OMG_NODE_ROOT"))
HARNESS_DIR = Path(_value("OMG_HARNESS_DIR"))
ENGINE_SRC = Path(_value("OMG_ENGINE_SRC"))
ENGINE_BUILD = Path(_value("OMG_ENGINE_BUILD"))
_LOCAL = _ENV.get("OMG_LOCAL_DIR", "").strip() if FOUND else DEFAULTS["OMG_LOCAL_DIR"]
LOCAL_DIR = Path(_LOCAL) if _LOCAL else NODE_ROOT / "local"   # node-local scratch (run_group.sh's default)
LOCAL_TMP = LOCAL_DIR / "tmp"      # TMPDIR of builds and tools; created on demand
JAVA_HOME = Path(_value("OMG_JAVA_HOME"))
HADOOP_HOME = Path(_value("OMG_HADOOP_HOME"))
HDFS_USER = _value("OMG_HDFS_USER")
SSH_CONFIG = Path(_value("OMG_SSH_CONFIG"))
# Every node the scripts drive, in role order, each once.
ALL_NODES = tuple(dict.fromkeys((CN_A, CN_B, DRIVER) + SN_HOSTS))


def host(octet):
    """Data-network address of node <octet>."""
    return f"{SUBNET}.{octet}"


NAMENODE_URI = f"hdfs://{host(NN)}:{NN_PORT}"


def roles(octet):
    """The roles of node <octet>: a subset of {"compute", "driver", "storage"}."""
    octet = str(octet)
    return frozenset(name for name, members in (("compute", (CN_A, CN_B)), ("driver", (DRIVER,)),
                                                ("storage", SN_HOSTS)) if octet in members)


def require():
    """Exit unless a complete, well-formed cluster.env was read: placeholder defaults must never reach real nodes."""
    if not FOUND:
        raise SystemExit(f"{ENV_FILE} not found: copy cluster.env.example to cluster.env and edit it "
                         "(or point OMG_CLUSTER_ENV at the file)")
    problems = ["not set: " + " ".join(MISSING)] if MISSING else []
    if not re.fullmatch(r"\d{1,3}\.\d{1,3}\.\d{1,3}", SUBNET):
        problems.append(f"OMG_SUBNET={SUBNET!r} is not the first three octets of an IPv4 address")
    named = [("OMG_CN_A", CN_A), ("OMG_CN_B", CN_B), ("OMG_DRIVER", DRIVER), ("OMG_NN", NN)]
    for name, octet in named + [("SN_HOSTS", octet) for octet in SN_HOSTS]:
        if not re.fullmatch(r"\d{1,3}", octet) or int(octet) > 255:
            problems.append(f"{name}: {octet!r} is not the last octet of an address")
    if not NN_PORT.isdigit():
        problems.append(f"OMG_NN_PORT={NN_PORT!r} is not a port number")
    if problems:
        raise SystemExit(f"{ENV_FILE}: " + "; ".join(problems))


def is_this_node(octet):
    """True when this machine owns the data-network address of node <octet>."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.bind((host(octet), 0))
    except OSError:
        return False
    return True


def export_to_children():
    """Make child processes read this cluster.env. A deployment clone has none of its own (cluster.env is untracked)."""
    os.environ["OMG_CLUSTER_ENV"] = str(ENV_FILE)


def remote_command(argv):
    """argv for another node reached over ssh. Every node keeps its own cluster.env at the same path
    (the harness checkout is at the same place on every node), so the remote side reads that path."""
    return ["env", "OMG_CLUSTER_ENV=" + str(ENV_FILE)] + [str(arg) for arg in argv]


def source_layout(location):
    """(clone source, subdirectory of the tree in the clone) for a source repository argument.

    A local directory inside a Git work tree stands for that work tree's repository: Git cannot clone a
    subdirectory, and the release keeps engine/ and harness/ in one repository, so its engine tree is <clone>/engine.
    A repository root, a URL, or a path that is not a local work tree is cloned as given (subdirectory "").
    """
    location = str(location)
    if not Path(location).is_dir():
        return location, ""
    env = {key: value for key, value in os.environ.items()
           if key not in ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE")}
    try:
        result = subprocess.run(["git", "-C", location, "rev-parse", "--show-toplevel", "--show-prefix"],
                                env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.DEVNULL, text=True, timeout=60, check=True)
        top, prefix = result.stdout.split("\n")[:2]
    except (OSError, subprocess.SubprocessError, ValueError):
        return location, ""
    return top, prefix.strip().rstrip("/")
