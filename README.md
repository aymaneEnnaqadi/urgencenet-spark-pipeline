**English** | [Français](README.fr.md)

# UrgenceNet: real-time emergency-room pipeline

![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9.1-231F20?logo=apachekafka&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2.1-00ADD4)
![Scala](https://img.shields.io/badge/Scala-2.12-DC322F?logo=scala&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-2496ED?logo=docker&logoColor=white)

A data pipeline for a fictional Moroccan network of **40 hospitals**. It processes emergency-room events in batch and in real time, stores them in a Bronze / Silver / Gold data lake, and analyses patient transfers as a graph.

Everything runs locally with Docker Compose: a Spark cluster, Kafka, MinIO and JupyterLab.

> University project (EMSI, Big Data 2), done in a pair. **All data is synthetic**: hospitals, patients and events come from `producer.py`.

<p align="center"><img src="screens/partie6_graphe_ght_nord.png" width="620" alt="Transfer graph of the GHT-Nord hospital group"></p>
<p align="center"><em>Transfers inside one hospital group: the university hospital (CHU) receives 62 of the 169 internal transfers.</em></p>

## Architecture

```mermaid
flowchart LR
    P["producer.py<br/>synthetic events"] -->|"live, 20 events/s"| K["Kafka<br/>3 partitions"]
    P -->|"50,000 events"| BH[("Bronze<br/>history")]
    K --> SS["Spark<br/>Structured Streaming"]
    SS --> BR[("Bronze<br/>raw JSON")]
    SS --> SC[("Silver<br/>Parquet")]
    SS --> G[("Gold<br/>Delta KPIs")]
    BH --> SB["Spark batch<br/>RDD / DataFrames"]
    SB --> SH[("Silver<br/>Parquet")]
    SH --> GR["GraphFrames (Python)<br/>GraphX (Scala)"]
    GR --> GA[("Gold<br/>graph analysis")]
```
Storage: MinIO (S3-compatible). Each streaming query has its own checkpoint in the lake.

## What it does

| Step | Notebook | Content |
|---|---|---|
| 1. Cluster | [01_cluster](notebooks/01_cluster.ipynb) | Spark standalone: 1 master, 2 workers |
| 2. RDD | [02_rdd](notebooks/02_rdd.ipynb) | Average waits, top hospitals, lineage and shuffle |
| 3. DataFrames | [03_dataframes](notebooks/03_dataframes.ipynb) | Explicit schemas, broadcast join, UDF against native functions, partitioned Parquet |
| 4. Streaming | [04_streaming](notebooks/04_streaming.ipynb) | Kafka source, raw Bronze copy, output modes, watermark on late events |
| 5. Pipeline | [05_pipeline](notebooks/05_pipeline.ipynb) | Deduplication, enrichment, 3 types of window, Delta KPIs, restart test |
| 6. Graphs | [06_graphs](notebooks/06_graphs.ipynb), [Scala](graphx/graph_analysis.scala) | Motifs, degrees, PageRank, connected components, anomaly rules |

## Results

### A restart with no loss and no duplicates
I stopped the pipeline, sent 2,597 more events, then restarted it. During the restart the Kafka container also crashed because its disk was full, so the test covers a real failure too.

| | Before | After |
|---|---|---|
| Silver rows | 17,173 | 19,744 |
| Distinct events in Kafka | 17,173 | 19,744 |
| Lost / duplicated | | **0 / 0** |

The Gold KPIs written by the stream are identical to the same KPIs recomputed in batch.

<img src="screens/partie5_restart_proof.png" width="720" alt="Counts before and after the restart">

### Late events: the delay alone does not decide
About 5% of events arrive up to 15 minutes late. With a 10-minute watermark, an event 14.5 minutes late was **counted**, while another only 10.8 minutes late was **dropped**: its time window had just closed.

<img src="screens/partie4_watermark_dropped.png" width="430" alt="Watermark and dropped rows per batch">

### The transfer graph
6,693 vertices (patients, hospitals, departments) and 25,805 edges, including 1,005 transfers.

- **12 transfers** break the rule "another hospital group only through a CHU"
- **110 chains** A → B → C and **13 loops** A → B → A for the same patient within 24 hours
- **Identical degrees** in GraphFrames and GraphX for all 40 hospitals
- The "receives a large share of transfers" alert flagged only 2 CHUs. That is their normal role, so both are false alarms

<img src="screens/partie6_graphx_result.png" width="560" alt="PageRank per hospital group computed with GraphX">

### Inside Spark
The 40 hospitals are broadcast to every worker, so the join needs no shuffle:

<img src="screens/partie3_sql_plan_join.png" width="560" alt="Spark SQL plan with a broadcast hash join">

More captures are in [screens/](screens).

## Technical choices

- **Raw copy first.** Bronze keeps the exact Kafka messages, so everything can be recomputed if a cleaning rule is wrong.
- **Explicit schemas.** No schema inference, so a malformed message gives nulls instead of changing the column types.
- **Delta for Gold.** Each micro-batch is one transaction. A replayed batch is recognised and not written twice.
- **Weighted PageRank.** GraphX's `pageRank` ignores edge weights, so each edge is repeated once per transfer.

## Run it

You need Docker with **8 GB of memory** and a few GB of free disk. With 4 GB, Kafka and the Spark executors ran out of memory.

```bash
# 1. Build the image and start the cluster
git clone https://github.com/aymaneEnnaqadi/urgencenet-spark-pipeline.git
cd urgencenet-spark-pipeline
docker compose build
docker compose up -d

# 2. Create the history and put it in the lake
docker compose exec jupyter python producer.py --mode file --n 50000
docker compose exec -T minio sh -c 'mc alias set local http://localhost:9000 minioadmin minioadmin'
docker compose exec -T minio mc pipe local/lake/bronze/history/urgences_history.jsonl < data/urgences_history.jsonl
docker compose exec -T minio mc pipe local/lake/bronze/reference/facilities.json < data/facilities.json

# 3. Get the JupyterLab link
docker compose logs jupyter | grep "127.0.0.1:8888/lab?token"
```

Run the notebooks in order, one at a time: an open Spark session takes all the cores, so end each one with `spark.stop()`. Two steps happen in a terminal:

```bash
# While notebooks 04 and 05 are running: send live events
docker compose exec jupyter python producer.py --mode kafka --rate 20 --duration 120

# In notebook 06, after the export cell: the GraphX analysis (about 90 s)
docker compose exec jupyter bash -c "spark-shell --master spark://spark-master:7077 --conf spark.cores.max=2 -i /workspace/graphx/graph_analysis.scala"
```

| Service | URL |
|---|---|
| Spark master | http://localhost:8086 |
| JupyterLab | http://localhost:8888 |
| MinIO console | http://localhost:9001 (`minioadmin` / `minioadmin`, local demo only) |
| Spark application | http://localhost:4040 |

The history file is reproducible (fixed seed). Live events are random, so the streaming counts will differ from the ones above.

## Known limits

- Everything runs on one machine, with one Kafka broker. It shows how the parts work together, not performance at scale.
- Events more than 10 minutes late can be dropped from Silver. They remain in Bronze.
- Deduplication uses `dropDuplicates(visit_id, status)`. Spark does not clear this state with the watermark, so it grows over time. `dropDuplicatesWithinWatermark` would fix that in a long-running pipeline.
- PageRank describes a hospital's place in the network. It does not show a problem or bad practice.
