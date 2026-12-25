# Performance and troubleshooting evidence

Measured on this machine; times vary with hardware and caching.

## T05 Large-to-small join

- Before (SortMergeJoin, shuffles both sides): 0.272 s
- After (BroadcastHashJoin, 500 product rows): 0.209 s
- Broadcast is used only because the dimension fits easily in memory.

## Mission 7 Filter early and select required columns

- Before (join everything, then filter): 0.093 s
- After (filter, select columns, broadcast): 0.063 s
- Note: Catalyst already pushes many filters down; compare PartitionFilters and ReadSchema in the two plans.

## T07 / T03 Join multiplication

| version | rows | net sales |
|---|---|---|
| source lines | 122220 | 893392853.51 |
| before: join raw payments | 129432 | 947027206.62 |
| after: aggregate to order first | 122220 | 893392853.51 |

## T02 Too many small files

| version | files | avg bytes | write s |
|---|---|---|---|
| before: repartition(200) + partitionBy | 2400 | 1425 | 6.562 |
| after: repartition(order_month) + partitionBy | 12 | 76500 | 0.240 |

## T01 Data skew

| city | rows | share |
|---|---|---|
| Hyderabad | 55133 | 45.1% |
| Bengaluru | 14815 | 12.1% |
| Vijayawada | 12484 | 10.2% |
| Mumbai | 10693 | 8.7% |
| Chennai | 9869 | 8.1% |
| Delhi | 8460 | 6.9% |
| Pune | 5755 | 4.7% |
| Visakhapatnam | 4911 | 4.0% |
| Unknown | 100 | 0.1% |

- Rows per task when shuffled by city (before): [55133, 20562, 14815, 12484, 10666, 8460, 100]
- Rows per task when shuffled by order_id (after): [15611, 15455, 15409, 15399, 15161, 15132, 15082, 14971]
- A join or window keyed on city would put the hot city in one task. We join on high-cardinality keys, and sum() aggregations pre-aggregate on the map side, so salting is not needed here.
