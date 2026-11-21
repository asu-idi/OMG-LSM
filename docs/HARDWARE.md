# Testbeds

The evaluation ran on three five-node clusters with the same roles. If you cannot get comparable hardware, the
two Chameleon Cloud configurations below can be reserved by anyone with a Chameleon allocation.

| role | nodes | what runs there |
|---|---|---|
| compute node A | 1 | shard server(s) `serverclient` (one LSM-KVS instance per shard), the ProCP / Storage-CP `procp_server`, and `run/run_group.sh` |
| compute node B | 1 | shard server(s) |
| driver | 1 | load generator `userclient` (also the migration coordinator; the separate Migration Module `migcoord` in fault-tolerance runs) |
| storage nodes | 2 | HDFS DataNodes (the first one also runs the NameNode) and the compaction service agents `csa_server` |

All traffic of an experiment (HDFS, client requests, migration, RDMA) uses one data network; ssh uses another.

## Lab cluster (most experiments)

| | compute node A | compute node B | driver | storage nodes (x2) |
|---|---|---|---|---|
| server | Dell PowerEdge R650 | Dell PowerEdge R650 | Dell PowerEdge R640 | Dell PowerEdge R550 |
| CPU | 2x Xeon Gold 6330 (Ice Lake), 56 cores / 112 threads, 3.1 GHz max | same as A | 2x Xeon Gold 6230 (Cascade Lake), 40 cores / 80 threads | 2x Xeon Silver 4310 (Ice Lake), 24 cores / 48 threads |
| RAM | 751 GiB | 62 GiB | 251 GiB | 62 GiB |
| data NIC | Mellanox ConnectX-5 Ex 100 GbE (RoCE v2) | ConnectX-5 100 GbE (RoCE v2) | ConnectX-5 Ex 100 GbE | ConnectX-5 100 GbE |
| storage | NVMe Samsung 980 PRO 2 TB (local scratch), SAS SSDs | same | SAS SSD | **Samsung 980 PRO 2 TB NVMe = HDFS data**, NameNode metadata on the first one |
| OS | Ubuntu 22.04, kernel 6.8 | Ubuntu 22.04, kernel 6.8 | Ubuntu 22.04, kernel 6.8 | Ubuntu 24.04 |

- Data network: 100 GbE switch, MTU 9000, RoCE v2 (active RDMA MTU 4096). Measured RDMA pull between the two compute
  nodes: ~10.5 GB/s (`harness/tools/rdma_selftest.cc`).
- Storage-node settings used by the experiments: each DataNode and `csa_server` pinned to 16 logical CPUs (8 cores + HT)
  on the NUMA node that owns the NIC and the NVMe (`SN_CPUS`), DataNode memory capped at 2.5 GiB including its page cache
  (`harness/hdfsbench/dn_ctl.sh start_capped 1`), HDFS replication 1.
- Measured HDFS ceilings with that setting (two DataNodes, 64 outstanding requests): reads 465 MB/s at 4 KiB,
  ~5.1 GB/s at 64-256 KiB, 9.1 GB/s at 4 MiB; writes 2.0-2.7 GB/s (bounded by the NVMe drives, not the network).
- The 980 PRO is a consumer TLC drive: writes burst to ~5 GB/s for ~30 s (SLC cache), then ~2.5 GB/s, and its write
  latency grows over days of deletes. **Run `fstrim` on the storage nodes' HDFS volume before every experiment.**
- Software: Temurin JDK 11.0.24+8, Hadoop 3.3.1, gcc 9-13, cmake >= 3.19, `ld.gold` for linking.

## Chameleon Cloud, cluster A (CHI@UC)

| | compute nodes A, B + driver (x3) | storage nodes (x2) |
|---|---|---|
| node type | `compute_cascadelake_r` | `storage_nvme` |
| CPU | 2x Xeon Gold 6240R, 48 cores / 96 threads | 2x AMD EPYC 7352, 48 cores (SMT on one node, off on the other) |
| RAM | 192 GiB | 256 GiB |
| storage | 480 GB SATA SSD | 2x Samsung PM1733 7.68 TB NVMe (one used for HDFS) |
| data NIC | 2x Mellanox ConnectX-4 Lx 25 GbE (RoCE v2) | same |

- Image `CC-Ubuntu22.04`; one dedicated VLAN as the data network (MTU 1500, RDMA path MTU 1024). Measured RoCE between
  the compute nodes: ~23 Gb/s.
- Storage-node settings: 32 vCPUs per node for the DataNode and the CSA (`SN_CPUS_<last octet>`), DataNode page cache
  capped at 10 GiB, `CSA_TASKS=48` (`run/modes.sh site chameleon_a`).
- A sixth node with a floating IP served as the ssh gateway.

## Chameleon Cloud, cluster B (CHI@UC)

| | compute nodes A, B | driver | storage nodes (x2) |
|---|---|---|---|
| node type | `compute_cascadelake_r` | `fpga` (FPGA unused) | `compute_skylake` |
| CPU | 2x Xeon Gold 6240R, 96 threads | 2x Xeon Gold 6126, 48 threads | 2x Xeon Gold 6126, 48 threads |
| RAM | 192 GiB | 192 GiB | 192 GiB |
| storage | 480 GB SATA SSD | 240 GB SATA SSD | one SATA SSD (480 GB and 240 GB) holding the OS and HDFS |
| data NIC | ConnectX-4 Lx 25 GbE | Intel X710 10 GbE | Intel X710 10 GbE |

- Storage-node settings: 16 vCPUs for the DataNode and the CSA, DataNode memory capped at 2.5 GiB, 20 GiB reserved
  space, `DN_DISK_RE=sda` for the disk sampler, `CSA_TASKS=16`; compute nodes pinned to 32 vCPUs (`CN_CORES`)
  (`run/modes.sh site chameleon_b`). `fstrim` on every node before every experiment (the OS and HDFS share one SSD).
- The 10 GbE driver limits workloads whose client traffic exceeds ~1 GB/s.

## What to reserve elsewhere

Two compute nodes with RDMA-capable NICs on a shared data network, one driver with enough cores for the open-loop
client (64-1024 threads per pool), and two storage nodes with fast NVMe for HDFS. The harness takes every address and
path from `harness/cluster.env`; any five Linux hosts that reach each other over ssh with one data network work.
Without RDMA, select the TCP transports: `MIG_MEMTABLE_TRANSPORT=tcp` (the memtable handoff defaults to RDMA) and
`MIG_CACHE_TRANSPORT=tcp` (put it after `$(arm ...)`, whose cache arms use `rdma_push`).
