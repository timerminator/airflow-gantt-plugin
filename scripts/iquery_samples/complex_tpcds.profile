Query (id=a240988505b05192:4c11b10a00000000):
  DEBUG MODE WARNING: Query profile created while running a DEBUG build of Impala. Use RELEASE builds to measure query performance.
  Summary:
    Session ID: 90433d8aaa134b05:d9e7ba8305935e9d
    Session Type: HIVESERVER2
    HiveServer2 Protocol Version: V6
    Start Time: 2026-05-18 20:27:18.608458000
    End Time: 2026-05-18 20:27:19.303225000
    Duration: 694.767ms (694767 us)
    Query Type: QUERY
    Query State: FINISHED
    Impala Query State: FINISHED
    Query Status: OK
    Impala Version: impalad version 5.0.0-SNAPSHOT DEBUG (build fc52e7d96b31a8197766df71b2d9737c3ece9741)
    User: gokulkolady
    Connected User: gokulkolady
    Delegated User: 
    Network Address: 127.0.0.1:53440
    Default Db: default
    Sql Statement: with customer_total_return as (select sr_customer_sk as ctr_customer_sk, sr_store_sk as ctr_store_sk, sum(sr_fee) as ctr_total_return from tpcds.store_returns, tpcds.date_dim where sr_returned_date_sk = d_date_sk and d_year = 2000 group by sr_customer_sk, sr_store_sk) select c_customer_id from customer_total_return ctr1, tpcds.store, tpcds.customer where ctr1.ctr_total_return > (select avg(ctr_total_return) * 1.2 from customer_total_return ctr2 where ctr1.ctr_store_sk = ctr2.ctr_store_sk) and s_store_sk = ctr1.ctr_store_sk and s_state = 'TN' and ctr1.ctr_customer_sk = c_customer_sk order by c_customer_id limit 100
    Coordinator: cldr-21738:27000
    Query Options (set by configuration): RUNTIME_FILTER_WAIT_TIME_MS=10000,MAX_NUM_RUNTIME_FILTERS=50,MT_DOP=12,RUNTIME_FILTER_MIN_SIZE=8192,RUNTIME_FILTER_MAX_SIZE=2097152,TIMEZONE=UTC,CLIENT_IDENTIFIER=Impala Shell v5.0.0-SNAPSHOT (fc52e7d) built on Mon May 18 08:17:47 PM PDT 2026,RUNTIME_FILTER_ERROR_RATE=0.1,MINMAX_FILTER_THRESHOLD=0.5,MINMAX_FILTERING_LEVEL=PAGE,MAX_FRAGMENT_INSTANCES_PER_NODE=12
    Query Options (set by configuration and planner): RUNTIME_FILTER_WAIT_TIME_MS=10000,MAX_NUM_RUNTIME_FILTERS=50,MT_DOP=12,RUNTIME_FILTER_MIN_SIZE=8192,RUNTIME_FILTER_MAX_SIZE=2097152,TIMEZONE=UTC,CLIENT_IDENTIFIER=Impala Shell v5.0.0-SNAPSHOT (fc52e7d) built on Mon May 18 08:17:47 PM PDT 2026,RUNTIME_FILTER_ERROR_RATE=0.1,MINMAX_FILTER_THRESHOLD=0.5,MINMAX_FILTERING_LEVEL=PAGE,MAX_FRAGMENT_INSTANCES_PER_NODE=12
    Tables Queried: tpcds.customer,tpcds.store_returns,tpcds.date_dim,tpcds.store
    Select Columns: tpcds.customer.c_customer_id,tpcds.store_returns.sr_customer_sk,tpcds.store_returns.sr_fee,tpcds.store_returns.sr_store_sk
    Where Columns: tpcds.customer.c_customer_sk,tpcds.date_dim.d_date_sk,tpcds.date_dim.d_year,tpcds.store.s_state,tpcds.store.s_store_sk,tpcds.store_returns.sr_customer_sk,tpcds.store_returns.sr_returned_date_sk,tpcds.store_returns.sr_store_sk
    Join Columns: tpcds.customer.c_customer_sk,tpcds.date_dim.d_date_sk,tpcds.store.s_store_sk,tpcds.store_returns.sr_customer_sk,tpcds.store_returns.sr_fee,tpcds.store_returns.sr_returned_date_sk,tpcds.store_returns.sr_store_sk
    Aggregate Columns: tpcds.store_returns.sr_customer_sk,tpcds.store_returns.sr_store_sk
    OrderBy Columns: tpcds.customer.c_customer_id
    Plan: 
----------------
Max Per-Host Resource Reservation: Memory=207.89MB Threads=15
Per-Host Resource Estimates: Memory=387MB
Analyzed query: WITH customer_total_return AS (SELECT sr_customer_sk
ctr_customer_sk, sr_store_sk ctr_store_sk, sum(sr_fee) ctr_total_return FROM
tpcds.store_returns, tpcds.date_dim WHERE sr_returned_date_sk = d_date_sk AND
d_year = CAST(2000 AS INT) GROUP BY sr_customer_sk, sr_store_sk) SELECT
c_customer_id FROM customer_total_return ctr1, tpcds.store, tpcds.customer LEFT
SEMI JOIN (SELECT avg(ctr_total_return) * CAST(1.2 AS DECIMAL(2,1)),
ctr2.ctr_store_sk FROM customer_total_return ctr2 GROUP BY ctr2.ctr_store_sk)
`$a$1` (`$c$1`, `$c$2`) ON ctr1.ctr_store_sk = `$a$1`.`$c$2` AND
ctr1.ctr_total_return > `$a$1`.`$c$1` WHERE TRUE AND s_store_sk =
ctr1.ctr_store_sk AND s_state = 'TN' AND ctr1.ctr_customer_sk = c_customer_sk
ORDER BY c_customer_id ASC LIMIT CAST(100 AS TINYINT)

F09:PLAN FRAGMENT [UNPARTITIONED] hosts=1 instances=1
|  Per-Instance Resources: mem-estimate=4.02MB mem-reservation=4.00MB thread-reservation=1
PLAN-ROOT SINK
|  output exprs: c_customer_id
|  mem-estimate=4.00MB mem-reservation=4.00MB spill-buffer=2.00MB thread-reservation=0
|
26:MERGING-EXCHANGE [UNPARTITIONED]
|  order by: c_customer_id ASC
|  limit: 100
|  mem-estimate=16.00KB mem-reservation=0B thread-reservation=0
|  tuple-ids=13 row-size=28B cardinality=100
|  in pipelines: 14(GETNEXT)
|
F00:PLAN FRAGMENT [RANDOM] hosts=1 instances=1
Per-Host Shared Resources: mem-estimate=64.00KB mem-reservation=64.00KB thread-reservation=0 runtime-filters-memory=64.00KB
Per-Instance Resources: mem-estimate=24.00MB mem-reservation=8.00MB thread-reservation=1
14:TOP-N [LIMIT=100]
|  order by: c_customer_id ASC
|  mem-estimate=2.73KB mem-reservation=0B thread-reservation=0
|  tuple-ids=13 row-size=28B cardinality=100
|  in pipelines: 14(GETNEXT), 05(OPEN)
|
13:HASH JOIN [LEFT SEMI JOIN, BROADCAST]
|  hash-table-id=00
|  hash predicates: sr_store_sk = ctr2.ctr_store_sk
|  other join predicates: sum(sr_fee) > avg(ctr_total_return) * CAST(1.2 AS DECIMAL(2,1))
|  mem-estimate=0B mem-reservation=0B spill-buffer=64.00KB thread-reservation=0
|  tuple-ids=5,2,4 row-size=74B cardinality=53.81K
|  in pipelines: 05(GETNEXT), 24(OPEN)
|
|--F10:PLAN FRAGMENT [RANDOM] hosts=1 instances=1
|  |  Per-Instance Resources: mem-estimate=23.27MB mem-reservation=23.26MB thread-reservation=1 runtime-filters-memory=8.00KB
|  JOIN BUILD
|  |  join-table-id=00 plan-id=01 cohort-id=01
|  |  build expressions: ctr2.ctr_store_sk
|  |  runtime filters: RF000[bloom] <- ctr2.ctr_store_sk
|  |  mem-estimate=23.25MB mem-reservation=23.25MB spill-buffer=64.00KB thread-reservation=0
|  |
|  25:EXCHANGE [BROADCAST]
|  |  mem-estimate=16.00KB mem-reservation=0B thread-reservation=0
|  |  tuple-ids=11 row-size=20B cardinality=6
|  |  in pipelines: 24(GETNEXT)
|  |
|  F08:PLAN FRAGMENT [HASH(ctr2.ctr_store_sk)] hosts=1 instances=1
|  Per-Instance Resources: mem-estimate=10.09MB mem-reservation=1.94MB thread-reservation=1
|  24:AGGREGATE [FINALIZE]
|  |  output: avg:merge(ctr_total_return)
|  |  group by: ctr2.ctr_store_sk
|  |  mem-estimate=10.00MB mem-reservation=1.94MB spill-buffer=64.00KB thread-reservation=0
|  |  tuple-ids=11 row-size=20B cardinality=6
|  |  in pipelines: 24(GETNEXT), 22(OPEN)
|  |
|  23:EXCHANGE [HASH(ctr2.ctr_store_sk)]
|  |  mem-estimate=16.00KB mem-reservation=0B thread-reservation=0
|  |  tuple-ids=10 row-size=20B cardinality=6
|  |  in pipelines: 22(GETNEXT)
|  |
|  F07:PLAN FRAGMENT [HASH(sr_customer_sk,sr_store_sk)] hosts=1 instances=1
|  Per-Instance Resources: mem-estimate=21.26MB mem-reservation=4.88MB thread-reservation=1
|  10:AGGREGATE [STREAMING]
|  |  output: avg(sum(sr_fee))
|  |  group by: sr_store_sk
|  |  mem-estimate=10.00MB mem-reservation=2.00MB spill-buffer=64.00KB thread-reservation=0
|  |  tuple-ids=10 row-size=20B cardinality=6
|  |  in pipelines: 22(GETNEXT)
|  |
|  22:AGGREGATE [FINALIZE]
|  |  output: sum:merge(sr_fee)
|  |  group by: sr_customer_sk, sr_store_sk
|  |  mem-estimate=10.00MB mem-reservation=2.88MB spill-buffer=128.00KB thread-reservation=0
|  |  tuple-ids=8 row-size=24B cardinality=53.81K
|  |  in pipelines: 22(GETNEXT), 06(OPEN)
|  |
|  21:EXCHANGE [HASH(sr_customer_sk,sr_store_sk)]
|  |  mem-estimate=1.26MB mem-reservation=0B thread-reservation=0
|  |  tuple-ids=8 row-size=24B cardinality=53.81K
|  |  in pipelines: 06(GETNEXT)
|  |
|  F05:PLAN FRAGMENT [RANDOM] hosts=1 instances=1
|  Per-Host Shared Resources: mem-estimate=8.00KB mem-reservation=8.00KB thread-reservation=0 runtime-filters-memory=8.00KB
|  Per-Instance Resources: mem-estimate=50.11MB mem-reservation=10.00MB thread-reservation=1
|  09:AGGREGATE [STREAMING]
|  |  output: sum(sr_fee)
|  |  group by: sr_customer_sk, sr_store_sk
|  |  mem-estimate=10.00MB mem-reservation=2.00MB spill-buffer=64.00KB thread-reservation=0
|  |  tuple-ids=8 row-size=24B cardinality=53.81K
|  |  in pipelines: 06(GETNEXT)
|  |
|  08:HASH JOIN [INNER JOIN, BROADCAST]
|  |  hash-table-id=01
|  |  hash predicates: sr_returned_date_sk = d_date_sk
|  |  fk/pk conjuncts: sr_returned_date_sk = d_date_sk
|  |  mem-estimate=0B mem-reservation=0B spill-buffer=64.00KB thread-reservation=0
|  |  tuple-ids=6,7 row-size=24B cardinality=53.81K
|  |  in pipelines: 06(GETNEXT), 07(OPEN)
|  |
|  |--F11:PLAN FRAGMENT [RANDOM] hosts=1 instances=1
|  |  |  Per-Instance Resources: mem-estimate=23.27MB mem-reservation=23.26MB thread-reservation=1 runtime-filters-memory=8.00KB
|  |  JOIN BUILD
|  |  |  join-table-id=01 plan-id=02 cohort-id=02
|  |  |  build expressions: d_date_sk
|  |  |  runtime filters: RF008[bloom] <- d_date_sk
|  |  |  mem-estimate=23.25MB mem-reservation=23.25MB spill-buffer=64.00KB thread-reservation=0
|  |  |
|  |  20:EXCHANGE [BROADCAST]
|  |  |  mem-estimate=16.00KB mem-reservation=0B thread-reservation=0
|  |  |  tuple-ids=7 row-size=8B cardinality=373
|  |  |  in pipelines: 07(GETNEXT)
|  |  |
|  |  F06:PLAN FRAGMENT [RANDOM] hosts=1 instances=1
|  |  Per-Instance Resources: mem-estimate=24.05MB mem-reservation=8.00MB thread-reservation=1
|  |  07:SCAN HDFS [tpcds.date_dim, RANDOM]
|  |     HDFS partitions=1/1 files=1 size=9.84MB
|  |     predicates: d_year = CAST(2000 AS INT)
|  |     stored statistics:
|  |       table: rows=73.05K size=9.84MB
|  |       columns: all
|  |     extrapolated-rows=disabled max-scan-range-rows=73.05K
|  |     mem-estimate=24.00MB mem-reservation=8.00MB thread-reservation=0
|  |     tuple-ids=7 row-size=8B cardinality=373
|  |     in pipelines: 07(GETNEXT)
|  |
|  06:SCAN HDFS [tpcds.store_returns, RANDOM]
|     HDFS partitions=1/1 files=1 size=31.19MB
|     runtime filters: RF008[bloom] -> sr_returned_date_sk
|     stored statistics:
|       table: rows=287.51K size=31.19MB
|       columns: all
|     extrapolated-rows=disabled max-scan-range-rows=287.51K
|     mem-estimate=40.00MB mem-reservation=8.00MB thread-reservation=0
|     tuple-ids=6 row-size=16B cardinality=287.51K
|     in pipelines: 06(GETNEXT)
|
12:HASH JOIN [INNER JOIN, BROADCAST]
|  hash-table-id=02
|  hash predicates: sr_store_sk = s_store_sk
|  fk/pk conjuncts: sr_store_sk = s_store_sk
|  mem-estimate=0B mem-reservation=0B spill-buffer=64.00KB thread-reservation=0
|  tuple-ids=5,2,4 row-size=74B cardinality=53.81K
|  in pipelines: 05(GETNEXT), 04(OPEN)
|
|--F12:PLAN FRAGMENT [RANDOM] hosts=1 instances=1
|  |  Per-Instance Resources: mem-estimate=23.27MB mem-reservation=23.26MB thread-reservation=1 runtime-filters-memory=8.00KB
|  JOIN BUILD
|  |  join-table-id=02 plan-id=03 cohort-id=01
|  |  build expressions: s_store_sk
|  |  runtime filters: RF002[bloom] <- s_store_sk
|  |  mem-estimate=23.25MB mem-reservation=23.25MB spill-buffer=64.00KB thread-reservation=0
|  |
|  19:EXCHANGE [BROADCAST]
|  |  mem-estimate=16.00KB mem-reservation=0B thread-reservation=0
|  |  tuple-ids=4 row-size=18B cardinality=12
|  |  in pipelines: 04(GETNEXT)
|  |
|  F04:PLAN FRAGMENT [RANDOM] hosts=1 instances=1
|  Per-Host Shared Resources: mem-estimate=8.00KB mem-reservation=8.00KB thread-reservation=0 runtime-filters-memory=8.00KB
|  Per-Instance Resources: mem-estimate=16.09MB mem-reservation=8.00KB thread-reservation=1
|  04:SCAN HDFS [tpcds.store, RANDOM]
|     HDFS partitions=1/1 files=1 size=3.08KB
|     predicates: s_state = 'TN'
|     runtime filters: RF000[bloom] -> tpcds.store.s_store_sk
|     stored statistics:
|       table: rows=12 size=3.08KB
|       columns: all
|     extrapolated-rows=disabled max-scan-range-rows=12
|     mem-estimate=16.00MB mem-reservation=8.00KB thread-reservation=0
|     tuple-ids=4 row-size=18B cardinality=12
|     in pipelines: 04(GETNEXT)
|
11:HASH JOIN [INNER JOIN, BROADCAST]
|  hash-table-id=03
|  hash predicates: c_customer_sk = sr_customer_sk
|  fk/pk conjuncts: none
|  mem-estimate=0B mem-reservation=0B spill-buffer=256.00KB thread-reservation=0
|  tuple-ids=5,2 row-size=56B cardinality=53.81K
|  in pipelines: 05(GETNEXT), 17(OPEN)
|
|--F13:PLAN FRAGMENT [RANDOM] hosts=1 instances=1
|  |  Per-Instance Resources: mem-estimate=58.32MB mem-reservation=57.06MB thread-reservation=1 runtime-filters-memory=64.00KB
|  JOIN BUILD
|  |  join-table-id=03 plan-id=04 cohort-id=01
|  |  build expressions: sr_customer_sk
|  |  runtime filters: RF004[bloom] <- sr_customer_sk
|  |  mem-estimate=57.00MB mem-reservation=57.00MB spill-buffer=256.00KB thread-reservation=0
|  |
|  18:EXCHANGE [BROADCAST]
|  |  mem-estimate=1.26MB mem-reservation=0B thread-reservation=0
|  |  tuple-ids=2 row-size=24B cardinality=53.81K
|  |  in pipelines: 17(GETNEXT)
|  |
|  F03:PLAN FRAGMENT [HASH(sr_customer_sk,sr_store_sk)] hosts=1 instances=1
|  Per-Instance Resources: mem-estimate=11.26MB mem-reservation=2.88MB thread-reservation=1
|  17:AGGREGATE [FINALIZE]
|  |  output: sum:merge(sr_fee)
|  |  group by: sr_customer_sk, sr_store_sk
|  |  mem-estimate=10.00MB mem-reservation=2.88MB spill-buffer=128.00KB thread-reservation=0
|  |  tuple-ids=2 row-size=24B cardinality=53.81K
|  |  in pipelines: 17(GETNEXT), 00(OPEN)
|  |
|  16:EXCHANGE [HASH(sr_customer_sk,sr_store_sk)]
|  |  mem-estimate=1.26MB mem-reservation=0B thread-reservation=0
|  |  tuple-ids=2 row-size=24B cardinality=53.81K
|  |  in pipelines: 00(GETNEXT)
|  |
|  F01:PLAN FRAGMENT [RANDOM] hosts=1 instances=1
|  Per-Host Shared Resources: mem-estimate=24.00KB mem-reservation=24.00KB thread-reservation=0 runtime-filters-memory=24.00KB
|  Per-Instance Resources: mem-estimate=50.11MB mem-reservation=10.00MB thread-reservation=1
|  03:AGGREGATE [STREAMING]
|  |  output: sum(sr_fee)
|  |  group by: sr_customer_sk, sr_store_sk
|  |  mem-estimate=10.00MB mem-reservation=2.00MB spill-buffer=64.00KB thread-reservation=0
|  |  tuple-ids=2 row-size=24B cardinality=53.81K
|  |  in pipelines: 00(GETNEXT)
|  |
|  02:HASH JOIN [INNER JOIN, BROADCAST]
|  |  hash-table-id=04
|  |  hash predicates: sr_returned_date_sk = d_date_sk
|  |  fk/pk conjuncts: sr_returned_date_sk = d_date_sk
|  |  mem-estimate=0B mem-reservation=0B spill-buffer=64.00KB thread-reservation=0
|  |  tuple-ids=0,1 row-size=24B cardinality=53.81K
|  |  in pipelines: 00(GETNEXT), 01(OPEN)
|  |
|  |--F14:PLAN FRAGMENT [RANDOM] hosts=1 instances=1
|  |  |  Per-Instance Resources: mem-estimate=23.27MB mem-reservation=23.26MB thread-reservation=1 runtime-filters-memory=8.00KB
|  |  JOIN BUILD
|  |  |  join-table-id=04 plan-id=05 cohort-id=03
|  |  |  build expressions: d_date_sk
|  |  |  runtime filters: RF006[bloom] <- d_date_sk
|  |  |  mem-estimate=23.25MB mem-reservation=23.25MB spill-buffer=64.00KB thread-reservation=0
|  |  |
|  |  15:EXCHANGE [BROADCAST]
|  |  |  mem-estimate=16.00KB mem-reservation=0B thread-reservation=0
|  |  |  tuple-ids=1 row-size=8B cardinality=373
|  |  |  in pipelines: 01(GETNEXT)
|  |  |
|  |  F02:PLAN FRAGMENT [RANDOM] hosts=1 instances=1
|  |  Per-Instance Resources: mem-estimate=24.05MB mem-reservation=8.00MB thread-reservation=1
|  |  01:SCAN HDFS [tpcds.date_dim, RANDOM]
|  |     HDFS partitions=1/1 files=1 size=9.84MB
|  |     predicates: d_year = CAST(2000 AS INT)
|  |     stored statistics:
|  |       table: rows=73.05K size=9.84MB
|  |       columns: all
|  |     extrapolated-rows=disabled max-scan-range-rows=73.05K
|  |     mem-estimate=24.00MB mem-reservation=8.00MB thread-reservation=0
|  |     tuple-ids=1 row-size=8B cardinality=373
|  |     in pipelines: 01(GETNEXT)
|  |
|  00:SCAN HDFS [tpcds.store_returns, RANDOM]
|     HDFS partitions=1/1 files=1 size=31.19MB
|     runtime filters: RF000[bloom] -> tpcds.store_returns.sr_store_sk, RF002[bloom] -> tpcds.store_returns.sr_store_sk, RF006[bloom] -> sr_returned_date_sk
|     stored statistics:
|       table: rows=287.51K size=31.19MB
|       columns: all
|     extrapolated-rows=disabled max-scan-range-rows=287.51K
|     mem-estimate=40.00MB mem-reservation=8.00MB thread-reservation=0
|     tuple-ids=0 row-size=16B cardinality=287.51K
|     in pipelines: 00(GETNEXT)
|
05:SCAN HDFS [tpcds.customer, RANDOM]
   HDFS partitions=1/1 files=1 size=12.60MB
   runtime filters: RF004[bloom] -> c_customer_sk
   stored statistics:
     table: rows=100.00K size=12.60MB
     columns: all
   extrapolated-rows=disabled max-scan-range-rows=100.00K
   mem-estimate=24.00MB mem-reservation=8.00MB thread-reservation=0
   tuple-ids=5 row-size=32B cardinality=100.00K
   in pipelines: 05(GETNEXT)
----------------
    Estimated Per-Host Mem: 405321984
    Request Pool: default-pool
    Per Host Min Memory Reservation: cldr-21738:27000(207.89 MB)
    Per Host Number of Fragment Instances: cldr-21738:27000(15)
    Admission result: Admitted immediately
    Cluster Memory Admitted: 386.55 MB
    Executor Group: default
    Number of running queries in designated executor group when admitted: 1
    ExecSummary: 
Operator                    #Hosts  #Inst   Avg Time   Max Time    #Rows  Est. #Rows   Peak Mem  Est. Peak Mem  Detail                           
-------------------------------------------------------------------------------------------------------------------------------------------------
F09:ROOT                         1      1  200.921us  200.921us                         4.01 MB        4.00 MB                                   
26:MERGING-EXCHANGE              1      1   21.520us   21.520us      100         100   16.00 KB       16.00 KB  UNPARTITIONED                    
F00:EXCHANGE SENDER              1      1   47.105us   47.105us                         2.83 KB      128.00 KB                                   
14:TOP-N                         1      1  815.693us  815.693us      100         100  346.00 KB        2.73 KB                                   
13:HASH JOIN                     1      1    5.826ms    5.826ms   18.98K      53.81K  198.12 KB              0  LEFT SEMI JOIN, BROADCAST        
|--F10:JOIN BUILD                1      1  268.320us  268.320us                        23.27 MB       23.25 MB                                   
|  25:EXCHANGE                   1      1   28.215us   28.215us        7           6   64.00 KB       16.00 KB  BROADCAST                        
|  F08:EXCHANGE SENDER           1      1   66.481us   66.481us                         62.00 B       96.00 KB                                   
|  24:AGGREGATE                  1      1  640.623us  640.623us        7           6    2.08 MB       10.00 MB  FINALIZE                         
|  23:EXCHANGE                   1      1   64.143us   64.143us        7           6   64.00 KB       16.00 KB  HASH(ctr2.ctr_store_sk)          
|  F07:EXCHANGE SENDER           1      1   90.625us   90.625us                         62.00 B       96.00 KB                                   
|  10:AGGREGATE                  1      1    1.957ms    1.957ms        7           6    2.02 MB       10.00 MB  STREAMING                        
|  22:AGGREGATE                  1      1    9.037ms    9.037ms   50.44K      53.81K    4.40 MB       10.00 MB  FINALIZE                         
|  21:EXCHANGE                   1      1  155.359us  155.359us   50.44K      53.81K  768.00 KB        1.26 MB  HASH(sr_customer_sk,sr_store_sk) 
|  F05:EXCHANGE SENDER           1      1    2.076ms    2.076ms                        50.00 KB      112.00 KB                                   
|  09:AGGREGATE                  1      1    9.017ms    9.017ms   50.44K      53.81K    3.76 MB       10.00 MB  STREAMING                        
|  08:HASH JOIN                  1      1   11.302ms   11.302ms   55.82K      53.81K   42.12 KB              0  INNER JOIN, BROADCAST            
|  |--F11:JOIN BUILD             1      1  430.397us  430.397us                        23.27 MB       23.25 MB                                   
|  |  20:EXCHANGE                1      1   10.241us   10.241us      366         373   16.00 KB       16.00 KB  BROADCAST                        
|  |  F06:EXCHANGE SENDER        1      1  102.307us  102.307us                         3.22 KB       48.00 KB                                   
|  |  07:SCAN HDFS               1      1   32.599ms   32.599ms      366         373   16.01 MB       24.00 MB  tpcds.date_dim                   
|  06:SCAN HDFS                  1      1   77.812ms   77.812ms  287.51K     287.51K   24.00 MB       40.00 MB  tpcds.store_returns              
12:HASH JOIN                     1      1    2.142ms    2.142ms   49.93K      53.81K  186.12 KB              0  INNER JOIN, BROADCAST            
|--F12:JOIN BUILD                1      1  291.052us  291.052us                        23.27 MB       23.25 MB                                   
|  19:EXCHANGE                   1      1    7.252us    7.252us       12          12   16.00 KB       16.00 KB  BROADCAST                        
|  F04:EXCHANGE SENDER           1      1   32.691us   32.691us                        205.00 B       88.00 KB                                   
|  04:SCAN HDFS                  1      1  272.107ms  272.107ms       12          12   16.00 KB       16.00 MB  tpcds.store                      
11:HASH JOIN                     1      1    5.805ms    5.805ms   50.43K      53.81K   76.12 KB              0  INNER JOIN, BROADCAST            
|--F13:JOIN BUILD                1      1    4.716ms    4.716ms                        57.02 MB       57.00 MB                                   
|  18:EXCHANGE                   1      1  179.166us  179.166us   50.44K      53.81K  120.00 KB        1.26 MB  BROADCAST                        
|  F03:EXCHANGE SENDER           1      1    1.578ms    1.578ms                        50.00 KB      112.00 KB                                   
|  17:AGGREGATE                  1      1    8.036ms    8.036ms   50.44K      53.81K    4.40 MB       10.00 MB  FINALIZE                         
|  16:EXCHANGE                   1      1  137.116us  137.116us   50.44K      53.81K  512.00 KB        1.26 MB  HASH(sr_customer_sk,sr_store_sk) 
|  F01:EXCHANGE SENDER           1      1    1.594ms    1.594ms                        50.00 KB      112.00 KB                                   
|  03:AGGREGATE                  1      1    8.673ms    8.673ms   50.44K      53.81K    3.82 MB       10.00 MB  STREAMING                        
|  02:HASH JOIN                  1      1   11.039ms   11.039ms   55.82K      53.81K   42.12 KB              0  INNER JOIN, BROADCAST            
|  |--F14:JOIN BUILD             1      1  299.436us  299.436us                        23.27 MB       23.25 MB                                   
|  |  15:EXCHANGE                1      1    8.233us    8.233us      366         373   16.00 KB       16.00 KB  BROADCAST                        
|  |  F02:EXCHANGE SENDER        1      1  145.468us  145.468us                         3.22 KB       48.00 KB                                   
|  |  01:SCAN HDFS               1      1   28.555ms   28.555ms      366         373   16.01 MB       24.00 MB  tpcds.date_dim                   
|  00:SCAN HDFS                  1      1  207.713ms  207.713ms  287.51K     287.51K   24.00 MB       40.00 MB  tpcds.store_returns              
05:SCAN HDFS                     1      1   29.403ms   29.403ms  100.00K     100.00K   16.00 MB       24.00 MB  tpcds.customer
    Errors: 
  ImpalaServer:
     - NumRowsFetched: 100 (100)
