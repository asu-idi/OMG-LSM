-- One CAB tenant = these 8 tables with suffix _@T@ (CAB names them <table>_<database_id>).
-- Column names/types follow CAB's create_table_ddl.sql. CAB's DDL has no keys; MyRocks
-- needs an explicit PK (else hidden PK), so PKs are the TPC-H natural keys, and secondary
-- indexes are limited to what TPC-H permits (foreign keys and single date columns).
CREATE TABLE region_@T@ (
  r_regionkey INT NOT NULL, r_name VARCHAR(64), r_comment VARCHAR(160),
  PRIMARY KEY (r_regionkey)
) ENGINE=ROCKSDB DEFAULT CHARSET=latin1 COLLATE=latin1_bin;

CREATE TABLE nation_@T@ (
  n_nationkey INT NOT NULL, n_name VARCHAR(64), n_regionkey INT, n_comment VARCHAR(160),
  PRIMARY KEY (n_nationkey), KEY n_rk (n_regionkey)
) ENGINE=ROCKSDB DEFAULT CHARSET=latin1 COLLATE=latin1_bin;

CREATE TABLE supplier_@T@ (
  s_suppkey INT NOT NULL, s_name VARCHAR(64), s_address VARCHAR(64), s_nationkey INT,
  s_phone VARCHAR(18), s_acctbal DECIMAL(13,2), s_comment VARCHAR(105),
  PRIMARY KEY (s_suppkey), KEY s_nk (s_nationkey)
) ENGINE=ROCKSDB DEFAULT CHARSET=latin1 COLLATE=latin1_bin;

CREATE TABLE customer_@T@ (
  c_custkey INT NOT NULL, c_name VARCHAR(64), c_address VARCHAR(64), c_nationkey INT,
  c_phone VARCHAR(64), c_acctbal DECIMAL(13,2), c_mktsegment VARCHAR(64), c_comment VARCHAR(120),
  PRIMARY KEY (c_custkey), KEY c_nk (c_nationkey)
) ENGINE=ROCKSDB DEFAULT CHARSET=latin1 COLLATE=latin1_bin;

CREATE TABLE part_@T@ (
  p_partkey INT NOT NULL, p_name VARCHAR(64), p_mfgr VARCHAR(64), p_brand VARCHAR(64),
  p_type VARCHAR(64), p_size INT, p_container VARCHAR(64), p_retailprice DECIMAL(13,2),
  p_comment VARCHAR(64),
  PRIMARY KEY (p_partkey)
) ENGINE=ROCKSDB DEFAULT CHARSET=latin1 COLLATE=latin1_bin;

CREATE TABLE partsupp_@T@ (
  ps_partkey INT NOT NULL, ps_suppkey INT NOT NULL, ps_availqty INT,
  ps_supplycost DECIMAL(13,2), ps_comment VARCHAR(200),
  PRIMARY KEY (ps_partkey, ps_suppkey), KEY ps_sk (ps_suppkey)
) ENGINE=ROCKSDB DEFAULT CHARSET=latin1 COLLATE=latin1_bin;

CREATE TABLE orders_@T@ (
  o_orderkey INT NOT NULL, o_custkey INT, o_orderstatus VARCHAR(64), o_totalprice DECIMAL(13,2),
  o_orderdate DATETIME, o_orderpriority VARCHAR(15), o_clerk VARCHAR(64), o_shippriority INT,
  o_comment VARCHAR(80),
  PRIMARY KEY (o_orderkey), KEY o_ck (o_custkey), KEY o_od (o_orderdate)
) ENGINE=ROCKSDB DEFAULT CHARSET=latin1 COLLATE=latin1_bin;

CREATE TABLE lineitem_@T@ (
  l_orderkey INT NOT NULL, l_partkey INT, l_suppkey INT, l_linenumber INT NOT NULL,
  l_quantity INT, l_extendedprice DECIMAL(13,2), l_discount DECIMAL(13,2), l_tax DECIMAL(13,2),
  l_returnflag VARCHAR(64), l_linestatus VARCHAR(64), l_shipdate DATETIME, l_commitdate DATETIME,
  l_receiptdate DATETIME, l_shipinstruct VARCHAR(64), l_shipmode VARCHAR(64), l_comment VARCHAR(64),
  PRIMARY KEY (l_orderkey, l_linenumber), KEY l_pk_sk (l_partkey, l_suppkey), KEY l_sk (l_suppkey),
  KEY l_sd (l_shipdate)
) ENGINE=ROCKSDB DEFAULT CHARSET=latin1 COLLATE=latin1_bin;
