# CAB (multi-tenant OLAP) on MyRocks

The OLAP experiment replays the Cloud Analytics Benchmark (CAB) against MyRocks running on the two compute nodes
(`myrocks/`): 20 tenants (one TPC-H database each, scaled down by k), all initially on compute node A, and the hot small
tenants move to node B. The migration runs through the in-process agents (`MIG=inplace` = OMG, `rename` = lock-OMG,
`iter` = key iteration, `sst_copy` = SST shipping).

Inputs (not redistributed): CAB's query streams (`query_stream_<dbid>.json`, generated with the CAB generator) and the
TPC-H `dbgen` tool (tpch-kit). Set `CAB_DIR` and `MYROCKS_DIR` in `harness/cluster.env`, then lay out `CAB_DIR` as:

```
$CAB_DIR/scripts -> <repo>/workloads/cab      (on the driver and both compute nodes)
$CAB_DIR/streams/small_1tb_10cpu/             CAB query streams
$CAB_DIR/dl/tpch-kit/                         dbgen
$MYROCKS_DIR/scripts -> <repo>/myrocks        (on both compute nodes)
```

| script | what |
|---|---|
| `gen_scaled.sh <k> [procs]` | generate the 20 tenants at SF/k into `$CAB_DIR/data/k<k>/db<dbid>/` (+ `tenants.txt`) |
| `load_hdfs.sh <k> <dbids|all> [procs]` | bulk-load tenants into the MyRocks on this compute node (`ddl_tenant.sql`) |
| `replay_tcp.py` | the open-loop driver: replays each tenant's stream at CAB's arrival times against the host it is routed to; hold / route / kill hooks for stop-and-go; Q23 write fence and retry (`--q23 commit`) |
| `run_cab.sh` | the cell runner on compute node A: `run_cab.sh probe <speed> ...` (load runs), `MIG=<mode> run_cab.sh emul <speed> <cpus|all> <dbids> [at_s]` (a real migration of tenant set `<dbids>` at `at_s`), with CN samplers and the per-phase migration traces |
| `kiter.cc` / `kiter.sh`, `ship_copy.sh` | key-iteration and SST-copy data paths used by the emulated baselines |
| `restore_orders.py` | reverts the Q23 updates of a run |
| `cn_sampler.sh` / `cn_sampler.py`, `cn_window.py` | CPU / RSS / NIC samplers on the compute nodes and their per-window summary |
| `queries_mysql/` | the 22 TPC-H queries + Q23 in MySQL dialect, as CAB issues them |

The driver needs `pymysql` (`CAB_PYTHON` = an interpreter that has it) and a MySQL account for the tenants
(`$MYROCKS_DIR/cab_pw` holds its password; `run_cab.sh` writes the driver's client config from it).
