# MyRocks on the OMG engine

The OLAP experiment runs MySQL (Percona Server 8.0.35-27, MyRocks storage engine) on top of this repository's engine,
with every RocksDB file on HDFS and the migration agent loaded into `mysqld`.

`omg_myrocks.patch` (against the tag `Percona-Server-8.0.35-27`) adds:

- building MyRocks against an external RocksDB (this engine) and creating the libhdfs JVM in `mysqld_main()` before
  plugins load (`MYSQLD_JVM_PRESTART`; MyRocks would otherwise create it inside `dlopen()` and deadlock);
- `rdb_migagent.cc`: loads `libmigagent.so` (the harness's shard server built in library mode, `harness/build.sh migagent`)
  next to the open MyRocks database (`rocksdb_migagent_port`, `_lib`, `_addr`, `_shard_id`, `_log`), maps tenants to
  key ranges through the index-id map, and adds a commit-time write fence for ranges being moved;
- `rocksdb_index_aligned_sst` (compaction outputs cut at table boundaries, so one tenant's files can be relinked alone)
  and `rocksdb_no_wal`;
- a unit test (`rdb_migagent_test.cc`, `rdb_migagent_test.sh`).

## Build and run

```bash
myrocks/build.sh <work dir>                  # engine build for mysqld (gcc-11, local gRPC/protobuf symbols), clone +
                                             # patch Percona Server, build, install into <work dir>/install
cd harness && CXX=g++-11 CAAS_SRC=../engine CAAS_BUILD=<work dir>/engine_build ./build.sh migagent   # libmigagent.so
MYROCKS_DIR=<work dir> SHARD=0 myrocks/mysqld_hdfs.sh init      # data dictionary (local); RocksDB data goes to HDFS
MYROCKS_DIR=<work dir> SHARD=0 myrocks/mysqld_hdfs.sh start     # on compute node A; SHARD=1 on node B
MYROCKS_DIR=<work dir> SHARD=0 myrocks/mysqld_hdfs.sh plugins   # MyRocks information_schema tables the agent reads
MYROCKS_DIR=<work dir> SHARD=0 myrocks/mysqld_hdfs.sh user      # the CAB driver's account (password in <work dir>/cab_pw)
```

`my_hdfs.cnf.template` holds the server configuration (8 GB block cache, 1 GB memtables, no WAL, no compression,
index-aligned SSTs). The agent reads `MIG_RELINK_MODE` (`inplace` = OMG, which needs `STORAGE_CP_ADDR`; `rename` =
lock-OMG), `MIG_CACHE_POLICY`, `MIGAGENT_MEMTABLE` and `MIGAGENT_PHASE_CSV` from the environment of `mysqld`. The CAB
driver (`workloads/cab/`) expects `MYROCKS_DIR/scripts` to point at this directory.
