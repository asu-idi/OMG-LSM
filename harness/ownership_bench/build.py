#!/usr/bin/env python3
"""Build without RocksDB/HDFS, using the cluster's existing gRPC dependency cache."""
import argparse
import json
import os
from pathlib import Path
import shlex
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--caas-build', required=True, help='engine build directory (gRPC/protobuf from its _deps)')
    parser.add_argument('--build-dir', default=str(Path(__file__).resolve().parent / 'build'))
    args = parser.parse_args()
    source = Path(__file__).resolve().parent
    build = Path(args.build_dir).resolve()
    cache = Path(args.caas_build).resolve()
    grpc_src = cache / '_deps/grpc-src'
    grpc_build = cache / '_deps/grpc-build'
    manifest = cache / 'CMakeFiles/procp_server.dir/link.txt'
    archives = []
    for token in shlex.split(manifest.read_text()):
        if token.endswith('.a') and '_deps/' in token:
            path = (cache / token).resolve()
            if path not in archives:
                archives.append(path)
    if not archives:
        raise RuntimeError('No gRPC static archives in ' + str(manifest))
    includes = [grpc_src / 'include', grpc_src / 'third_party/protobuf/src',
                grpc_src / 'third_party/abseil-cpp']
    protoc = grpc_build / 'third_party/protobuf/protoc'
    plugin = grpc_build / 'grpc_cpp_plugin'
    for path in archives + includes + [protoc, plugin]:
        if not path.exists():
            raise FileNotFoundError(path)
    build.mkdir(parents=True, exist_ok=True)
    # All generated files stay in the dedicated build directory.
    def cmake_string(value):
        return '"' + str(value).replace('\\', '/').replace('"', '\\"').replace(';', '\\;') + '"'
    settings = {'BENCH_PROTOC': [protoc], 'BENCH_GRPC_PLUGIN': [plugin],
                'BENCH_GRPC_INCLUDES': includes, 'BENCH_GRPC_ARCHIVES': archives}
    (build / 'grpc_deps.cmake').write_text('\n'.join(
        'set(' + key + '\n  ' + '\n  '.join(map(cmake_string, values)) + '\n)'
        for key, values in settings.items()) + '\n')
    revision = subprocess.check_output(['git', '-C', str(source), 'rev-parse', 'HEAD'], text=True).strip()
    (build / 'build_manifest.json').write_text(json.dumps({
        'revision': revision, 'source': str(source), 'caas_build': str(cache),
        'archives': list(map(str, archives)), 'protoc': str(protoc),
        'protoc_version': subprocess.check_output([str(protoc), '--version'], text=True).strip(),
        'compiler': os.environ.get('CXX', 'c++'),
        'link_manifest': str(manifest), 'links_rocksdb': False, 'links_hdfs': False,
    }, indent=2) + '\n')
    subprocess.run(['cmake', '-S', str(source), '-B', str(build), '-DCMAKE_BUILD_TYPE=Release',
                    '-DCMAKE_EXE_LINKER_FLAGS=-fuse-ld=gold -Wl,--threads,--thread-count=32'], check=True)
    subprocess.run(['cmake', '--build', str(build), '-j', '32'], check=True)
    # Node 53 has an older CTest that silently ignores --test-dir.
    subprocess.run(['ctest', '--output-on-failure'], cwd=str(build), check=True)
    (build / 'BUILD_OK').write_text(revision + '\n')


if __name__ == '__main__':
    main()
