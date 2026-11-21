#!/usr/bin/env python3
"""Build one isolated SST latency experiment node from exact published revisions.

Run this through a detached server-side launcher. This script never updates source
checkouts, changes existing service processes, or writes into shared build trees.
The cached gRPC *source* is read from the established engine build (OMG_ENGINE_BUILD
of cluster.env); all generated files and object files are placed in this experiment's
dedicated build directory. What a node builds follows its roles in cluster.env.
"""

import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import time

import site_config


GRPC_REVISION = "0ef13a7555dbaadd4633399242524129eef5e231"
NODES = site_config.ALL_NODES
# The engine target each role needs; a node with several roles builds each of them.
ROLE_TARGETS = (("compute", "rocksdb-shared"), ("driver", "procp_server"), ("storage", "csa_server"))
# ROOT/engine and ROOT/experiment are clones of the repositories holding these
# sources; the trees are the clones' subdirectories matching the sources' places.
SOURCES = {"engine": site_config.ENGINE_SRC, "experiment": site_config.HARNESS_DIR}
TOOL_TARGETS = frozenset(("storage_cp_recover", "storage_cp_recovery_plan_test",
                          "storage_ownership_registry_test"))
GTEST_SPECS = {
    "db_flush_test": ("*Ownership*", 9),
    "external_sst_file_basic_test": ("*Ownership*", 2),
    "import_column_family_test": ("*Ownership*", 1),
    "lru_cache_test": (":".join((
        "LRUCacheTest.BlockHitCountingCountsLookupHitsOnly",
        "LRUCacheTest.CacheWarmupInsertByRecency",
        "LRUCacheTest.CacheWarmupInsertByRecencyMoreCases",
        "CacheWarmupPullTest.CatalogCarriesBlockHitCounts",
    )), 4),
}


def verified_gtest_count(path, target, minimum):
    """A successful process exit alone does not prove that its filter ran."""
    import xml.etree.ElementTree as ET

    if not path.is_file():
        raise RuntimeError(f"{target}: missing gtest XML receipt: {path}")
    root = ET.parse(path).getroot()
    count = int(root.attrib.get("tests", "0"))
    if count < minimum:
        raise RuntimeError(f"{target}: gtest filter selected {count} tests; expected at least {minimum}")
    if any(int(root.attrib.get(field, "0")) for field in ("failures", "errors", "disabled", "skipped")):
        raise RuntimeError(f"{target}: gtest XML contains failures, errors, disabled, or skipped tests")
    if any(case.find("skipped") is not None or case.attrib.get("result") == "skipped"
           for case in root.iter("testcase")):
        raise RuntimeError(f"{target}: selected gtest cases were skipped")
    return count


def binary_path(build_dir, target):
    # CMake emits targets declared in tools/CMakeLists.txt in its subdirectory.
    return build_dir / "tools" / target if target in TOOL_TARGETS else build_dir / target


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def output(args, env=None):
    return subprocess.check_output(args, text=True, env=env).strip()


def run(args, env):
    print("RUN " + json.dumps([str(arg) for arg in args]), flush=True)
    subprocess.run([str(arg) for arg in args], check=True, env=env)


def run_logged(args, env, path, timeout=None):
    print("RUN " + json.dumps([str(arg) for arg in args]) + " LOG " + str(path), flush=True)
    with path.open("w") as log:
        subprocess.run([str(arg) for arg in args], check=True, env=env,
                       stdout=log, stderr=subprocess.STDOUT, timeout=timeout)


def save(path, document):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(document, indent=2) + "\n")
    temporary.replace(path)


def revision(value):
    if len(value) != 40 or any(char not in "0123456789abcdef" for char in value):
        raise argparse.ArgumentTypeError("expected a full, lowercase Git SHA-1")
    return value


def subdirectory(value):
    """A tree's relative place inside its clone ("" = the clone itself)."""
    if (value.startswith("/") or ".." in PurePosixPath(value).parts or
            not re.fullmatch(r"[A-Za-z0-9_./-]*", value)):
        raise argparse.ArgumentTypeError("expected a relative subdirectory without '..'")
    return value.strip("/")


def add_subdir_arguments(parser, names=tuple(SOURCES)):
    for name in names:
        parser.add_argument(f"--{name}-subdir", type=subdirectory,
                            help=f"tree inside the ROOT/{name} clone; default: where {SOURCES[name]} "
                                 "lies in its own repository")


def resolve_subdirs(args):
    for name, source in SOURCES.items():
        if hasattr(args, name + "_subdir") and getattr(args, name + "_subdir") is None:
            setattr(args, name + "_subdir", site_config.source_layout(source)[1])


def established_grpc_source():
    """gRPC source of the node's established engine build: the directory its configure was
    given (FETCHCONTENT_SOURCE_DIR_GRPC), else the one FetchContent populated."""
    engine_build = Path(site_config.ENGINE_BUILD)
    cache = engine_build / "CMakeCache.txt"
    if cache.is_file():
        for line in cache.read_text(errors="replace").splitlines():
            if line.startswith("FETCHCONTENT_SOURCE_DIR_GRPC:") and line.split("=", 1)[-1].strip():
                return Path(line.split("=", 1)[1].strip())
    return engine_build / "_deps/grpc-src"


def attest_checkout(path, expected):
    actual = output(["git", "-C", str(path), "rev-parse", "HEAD"])
    if actual != expected:
        raise RuntimeError(f"{path}: expected {expected}, found {actual}")
    status = output(["git", "-C", str(path), "status", "--porcelain",
                     "--untracked-files=no"])
    if status:
        raise RuntimeError(f"{path}: tracked source changes present: {status}")
    return actual


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def build(args, status):
    root = args.root.resolve()
    engine = root / "engine" / getattr(args, "engine_subdir", "")
    experiment = root / "experiment" / getattr(args, "experiment_subdir", "")
    verify = getattr(args, "verify_ownership", False)
    build_dir = root / ("build_debug" if verify else "build")
    # Only dedicated deployment roots are accepted; accidental use of the node's
    # main engine checkout would overwrite a different experiment's build.
    if root.parent != Path(site_config.NODE_ROOT).resolve() or not (root.name.startswith("sst_latency_") or
            (verify and root.name.startswith("ownership_publish_"))):
        raise RuntimeError("dedicated SST or ownership validation root required")
    status["engine_revision"] = attest_checkout(engine, args.engine_revision)
    status["experiment_revision"] = attest_checkout(experiment, args.experiment_revision)

    grpc_source = established_grpc_source()
    grpc_actual = attest_checkout(grpc_source, GRPC_REVISION)
    for relative in ("include/grpcpp", "third_party/protobuf/src/google/protobuf",
                     "third_party/abseil-cpp/absl", "third_party/boringssl-with-bazel",
                     "third_party/cares/cares", "third_party/re2"):
        if not (grpc_source / relative).is_dir():
            raise RuntimeError(f"cached gRPC dependency missing: {relative}")
    status["grpc_revision"] = grpc_actual
    status["grpc_source"] = str(grpc_source)

    # This node's JDK and Hadoop (a node's cluster.env may probe for them).
    hadoop = Path(site_config.HADOOP_HOME)
    java = Path(site_config.JAVA_HOME)
    for required in (hadoop / "include/hdfs.h", hadoop / "lib/native/libhdfs.so",
                     java / "include/jni.h", java / "lib/server/libjvm.so"):
        if not required.is_file():
            raise RuntimeError(f"missing prerequisite: {required}")
    temporary = Path(site_config.LOCAL_TMP)
    try:
        temporary.mkdir(parents=True, exist_ok=True)
    except OSError:
        pass  # reported just below
    if not temporary.is_dir() or not os.access(temporary, os.W_OK):
        raise RuntimeError(f"TMPDIR is not writable: {temporary}")
    if not Path("/usr/bin/ld.gold").is_file():
        raise RuntimeError("GNU gold linker is required")

    env = os.environ.copy()
    env.update({
        "TMPDIR": str(temporary), "JAVA_HOME": str(java),
        "HADOOP_HOME": str(hadoop), "HADOOP_USER_NAME": site_config.HDFS_USER,
        "CPATH": f"{hadoop}/include:{java}/include:{java}/include/linux",
        "LIBRARY_PATH": f"{hadoop}/lib/native:{java}/lib/server:{java}/lib",
        "LD_LIBRARY_PATH": f"{hadoop}/lib/native:{java}/lib/server:{java}/lib",
        "CAAS_SRC": str(engine), "CAAS_BUILD": str(build_dir),
        # NotifyLink is a migration coordinator RPC. These experiments have no
        # migration. Runtime SST own/release remains enabled inside librocksdb.
        "STORAGE_CP": "0",
    })
    # HDFS builds in this fork initialize the default Env through libhdfs,
    # including test executables. JNI needs the Hadoop jars even when the test
    # fixture overrides its filesystem with POSIX below.
    env["CLASSPATH"] = output([str(hadoop / "bin/hadoop"), "classpath", "--glob"], env)
    if not env["CLASSPATH"]:
        raise RuntimeError("Hadoop classpath is empty")
    # An inherited ownership destination must not arm a process used for a build
    # or dependency check. The experiment launcher supplies these to services.
    for key in ("STORAGE_CP_ADDR", "STORAGE_CP_SHARD", "PRO_CP_ADDR", "STORAGE_CP_STATE_DIR", "SST_CREATION_TRACE"):
        env.pop(key, None)
    linker = (f"-L{hadoop}/lib/native -L{java}/lib/server -L{java}/lib "
              "-fuse-ld=gold -Wl,--threads,--thread-count=32")
    configure = [
        "cmake", "-S", str(engine), "-B", str(build_dir),
        f"-DCMAKE_BUILD_TYPE={'Debug' if verify else 'Release'}", "-DGRPC_FETCHCONTENT=ON",
        f"-DFETCHCONTENT_SOURCE_DIR_GRPC={grpc_source}",
        "-DFETCHCONTENT_UPDATES_DISCONNECTED=ON", "-DROCKSDB_BUILD_SHARED=ON",
        # RE2's default random_test target conflicts with RocksDB's full test
        # suite. Explicit OFF also repairs a cache from a previous configure.
        "-DRE2_BUILD_TESTING=OFF", "-DgRPC_BUILD_TESTS=OFF",
        # Match the cluster's validated CSA recipe: embedded gRPC targets
        # cannot be exported for installation, and require RTTI in Release.
        "-DCMAKE_SKIP_INSTALL_RULES=ON", "-DUSE_RTTI=ON",
        "-DWITH_HDFS=ON", "-DWITH_TESTS=ON", f"-DWITH_ALL_TESTS={'ON' if verify else 'OFF'}",
        "-DWITH_GFLAGS=OFF", "-DFAIL_ON_WARNINGS=OFF",
        "-DWITH_BENCHMARK_TOOLS=OFF", "-DWITH_CORE_TOOLS=OFF",
        f"-DWITH_TOOLS={'ON' if verify else 'OFF'}", "-DWITH_TRACE_TOOLS=OFF", "-DWITH_EXAMPLES=OFF",
        "-DWITH_SNAPPY=OFF", "-DWITH_LZ4=OFF", "-DWITH_ZSTD=OFF",
        "-DWITH_ZLIB=OFF", "-DWITH_BZ2=OFF", "-DPORTABLE=OFF",
        "-DCMAKE_CXX_FLAGS=-include cstdint",
        f"-DCMAKE_SHARED_LINKER_FLAGS={linker}",
        f"-DCMAKE_EXE_LINKER_FLAGS={linker}",
    ]
    if shutil.which("ccache"):
        cache = root / "ccache"
        cache.mkdir(exist_ok=True)
        env["CCACHE_DIR"] = str(cache)
        env["CCACHE_TEMPDIR"] = str(temporary)
        configure += ["-DCMAKE_C_COMPILER_LAUNCHER=ccache",
                      "-DCMAKE_CXX_COMPILER_LAUNCHER=ccache"]
    status.update({"tmpdir": str(temporary), "java_home": str(java),
                   "configure": configure, "compiler": output(["g++", "--version"]).splitlines()[0]})
    if verify:
        logs = root / "verify_logs"
        logs.mkdir(exist_ok=True)
        run_logged(configure, env, logs / "configure.log")
    else:
        run(configure, env)
    roles = site_config.roles(args.node)
    # With ROCKSDB_BUILD_SHARED=ON, service targets depend on rocksdb-shared;
    # invoking them does not also compile a second, static engine library.
    targets = (["rocksdb-shared", "procp_server", "csa_server", "storage_cp_recover",
                "db_flush_test", "external_sst_file_basic_test", "import_column_family_test",
                "storage_cp_recovery_plan_test", "storage_ownership_registry_test", "lru_cache_test"]
               if verify else [target for role, target in ROLE_TARGETS if role in roles])
    if not targets:
        raise RuntimeError(f"node {args.node} has no role in cluster.env")
    if verify:
        status["build_targets"] = {}
        for name in targets:
            status.update(state="building", active_target=name)
            save(args.status_path or root / "build_status.json", status)
            log = logs / ("build_" + name + ".log")
            run_logged(["cmake", "--build", build_dir, "--target", name, "-j32"], env, log)
            status["build_targets"][name] = {"state": "passed", "log": str(log)}
    else:
        run(["cmake", "--build", build_dir, "--target", *targets, "-j32"], env)
    artifacts = [build_dir / "librocksdb.so.7.9.0"]
    if verify:
        test_dir = root / "test_tmp"
        test_dir.mkdir(exist_ok=True)
        env["TEST_TMPDIR"] = str(test_dir)
        # These DB tests inject ownership RPC/manifest outcomes via SyncPoint.
        # Their file, WAL, and cleanup fixtures require POSIX semantics; the
        # actual workload services still use HDFS through runtime_env().
        env.pop("TEST_ENV_URI", None)
        env["TEST_FS_URI"] = "posix://"
        status["test_filesystem"] = env["TEST_FS_URI"]
        artifacts += [binary_path(build_dir, name) for name in targets if name != "rocksdb-shared"]
        status["tests"] = {}
        for name in ("db_flush_test", "external_sst_file_basic_test", "import_column_family_test",
                     "storage_cp_recovery_plan_test", "storage_ownership_registry_test", "lru_cache_test"):
            status.update(state="testing", active_target=name)
            save(args.status_path or root / "build_status.json", status)
            command = [binary_path(build_dir, name)]
            xml = logs / (name + ".xml")
            spec = GTEST_SPECS.get(name)
            if name == "storage_ownership_registry_test":
                registry_work = root / "registry_test_work"
                registry_work.mkdir(exist_ok=True)
                command.append(registry_work)
            elif spec:
                # Reject stale receipts if a test exits without writing XML.
                xml.unlink(missing_ok=True)
                command += ["--gtest_filter=" + spec[0], "--gtest_output=xml:" + str(xml)]
            log = logs / ("test_" + name + ".log")
            run_logged(command, env, log, timeout=600)
            tests = verified_gtest_count(xml, name, spec[1]) if spec else None
            status["tests"][name] = {"state": "passed", "log": str(log), "test_count": tests}
            if spec:
                status["tests"][name].update(gtest_filter=spec[0], minimum_test_count=spec[1],
                                            xml=str(xml))

    if verify or "compute" in roles:
        env["CXX"] = "g++ -fuse-ld=gold -Wl,--threads,--thread-count=32"
        if verify:
            status.update(state="building", active_target="experiment_clients")
            save(args.status_path or root / "build_status.json", status)
            log = logs / "build_experiment_clients.log"
            run_logged(["bash", experiment / "build.sh"], env, log)
            status["build_targets"]["experiment_clients"] = {"state": "passed", "log": str(log)}
        else:
            run(["bash", experiment / "build.sh"], env)
        artifacts += [experiment / "build/serverclient", experiment / "build/userclient"]
    elif "driver" in roles:
        client_dir = experiment / "build"
        client_dir.mkdir(exist_ok=True)
        run(["g++", "-std=c++17", "-O2", "-I" + str(experiment),
             "-I" + str(experiment / "userclient"),
             experiment / "userclient/client_main.cc", "-lpthread",
             "-fuse-ld=gold", "-Wl,--threads,--thread-count=32",
             "-o", client_dir / "userclient"], env)
        artifacts.append(client_dir / "userclient")
    if not verify:
        artifacts += [build_dir / name for name in ("procp_server", "csa_server") if name in targets]

    status["artifacts"] = {}
    for path in artifacts:
        dependencies = output(["ldd", str(path)], env=env)
        if "not found" in dependencies:
            raise RuntimeError(f"unresolved runtime dependency for {path}: {dependencies}")
        if path.name in ("serverclient", "csa_server", "procp_server"):
            expected_library = str(build_dir / "librocksdb.so")
            if expected_library not in dependencies:
                raise RuntimeError(f"{path}: librocksdb did not resolve to dedicated build: {dependencies}")
        status["artifacts"][str(path)] = {
            "sha256": checksum(path), "bytes": path.stat().st_size,
            "mtime_ns": path.stat().st_mtime_ns, "ldd": dependencies,
        }
    # Detect edits or a checkout change during the build, before marking it ready.
    attest_checkout(engine, args.engine_revision)
    attest_checkout(experiment, args.experiment_revision)


def workload_processes(proc_root=Path("/proc")):
    """Read only; never signal someone else's clients or servers."""
    found = []
    for directory in proc_root.iterdir():
        if not directory.name.isdigit():
            continue
        name = None
        try:
            name = (directory / "comm").read_text().strip()
            if name not in ("serverclient", "userclient"):
                continue
            fields = (directory / "stat").read_text().rsplit(")", 1)[1].split()
            if fields[0] == "Z":
                continue
            found.append({"pid": int(directory.name), "name": name, "start_ticks": fields[19]})
        except (FileNotFoundError, ProcessLookupError):
            continue
        except PermissionError:
            # A matching but unreadable workload is still a reason to wait.
            if name in ("serverclient", "userclient"):
                found.append({"pid": int(directory.name), "name": name, "state": "unreadable"})
    return sorted(found, key=lambda row: row["pid"])


def wait_for_idle(status, status_file):
    while True:
        workloads = workload_processes()
        status.update(state="waiting_for_idle" if workloads else "building",
                      last_idle_check=now(), blocking_workloads=workloads)
        save(status_file, status)
        print(json.dumps({"event": "idle_check", "time": now(), "blocking_workloads": workloads}), flush=True)
        if not workloads:
            return
        time.sleep(60)


def finish_verification(args, status, status_file, started):
    status.update({"state": "ready", "finished_at": now(),
                   "elapsed_seconds": time.monotonic() - started})
    save(status_file, status)
    print(json.dumps(status), flush=True)
    # A promotion error must not turn a successful build/test receipt into a
    # failed build. The helper writes its own promotion_status.json and exits
    # nonzero on failed guards or a rejected non-force push.
    if getattr(args, "promote_main", False):
        subdir = getattr(args, "experiment_subdir", "")
        return subprocess.run([
            sys.executable, str(args.root / "experiment" / subdir / "run/promote_ownership.py"),
            "--root", str(args.root), "--engine-revision", args.engine_revision,
            "--experiment-revision", args.experiment_revision, "--experiment-subdir", subdir, "--apply",
        ], check=False).returncode
    return 0


def main():
    node_root = site_config.NODE_ROOT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node", choices=NODES, required=True,
                        help="this node's last address octet (cluster.env)")
    parser.add_argument("--root", type=Path, default=node_root / "sst_latency_1004")
    parser.add_argument("--engine-revision", type=revision, required=True)
    parser.add_argument("--experiment-revision", type=revision, required=True)
    add_subdir_arguments(parser)
    parser.add_argument("--verify-ownership", action="store_true",
                        help="isolated Debug build and focused ownership/cache tests on compute node A")
    parser.add_argument("--wait-for-idle", action="store_true",
                        help="wait 60 s between checks while workload processes are active")
    parser.add_argument("--promote-main", action="store_true",
                        help="after successful verification, promote both exact refs to main")
    parser.add_argument("--status-path", type=Path,
                        help="atomic status JSON; default: ROOT/build_status.json")
    args = parser.parse_args()
    site_config.require()
    resolve_subdirs(args)
    if args.promote_main and not args.verify_ownership:
        parser.error("--promote-main requires --verify-ownership")
    root = args.root.resolve()
    if root.parent != node_root.resolve() or not (root.name.startswith("sst_latency_") or
            (args.verify_ownership and root.name.startswith("ownership_publish_"))):
        parser.error("dedicated SST or ownership validation root required")
    if args.verify_ownership and (args.node != site_config.CN_A or not site_config.is_this_node(site_config.CN_A)):
        parser.error("ownership verification must run on compute node A")
    if not root.is_dir():
        parser.error("deployment root must already contain the Git source checkouts")
    status_file = (args.status_path or root / "build_status.json").resolve()
    if node_root.resolve() not in status_file.parents:
        parser.error(f"--status-path must be under {node_root}")
    # The promotion helper runs from the deployment clone, which holds no cluster.env.
    site_config.export_to_children()
    status_file.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    status = {"state": "building", "node": args.node,
              "hostname": output(["hostname"]), "pid": os.getpid(), "started_at": now()}
    save(status_file, status)
    try:
        if args.wait_for_idle:
            wait_for_idle(status, status_file)
        build(args, status)
    except Exception as error:
        status.update({"state": "failed", "error": str(error),
                       "finished_at": now(), "elapsed_seconds": time.monotonic() - started})
        save(status_file, status)
        raise
    return finish_verification(args, status, status_file, started)


if __name__ == "__main__":
    sys.exit(main())
