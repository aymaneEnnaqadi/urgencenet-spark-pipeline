[English](README.md) | **Français**

# UrgenceNet : pipeline temps réel pour les urgences

![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9.1-231F20?logo=apachekafka&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2.1-00ADD4)
![Scala](https://img.shields.io/badge/Scala-2.12-DC322F?logo=scala&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-2496ED?logo=docker&logoColor=white)

Un pipeline de données pour un réseau marocain fictif de **40 hôpitaux**. Il traite les événements des urgences en batch et en temps réel, les stocke dans un data lake Bronze / Silver / Gold, puis analyse les transferts de patients sous forme de graphe.

Tout fonctionne en local avec Docker Compose : un cluster Spark, Kafka, MinIO et JupyterLab.

> Projet universitaire (EMSI, Big Data 2), réalisé en binôme. **Toutes les données sont simulées** : les hôpitaux, les patients et les événements viennent de `producer.py`.

<p align="center"><img src="screens/partie6_graphe_ght_nord.png" width="620" alt="Graphe des transferts du groupe GHT-Nord"></p>
<p align="center"><em>Transferts dans un groupe hospitalier : le CHU reçoit 62 des 169 transferts internes.</em></p>

## Architecture

```mermaid
flowchart LR
    P["producer.py<br/>événements simulés"] -->|"direct, 20 événements/s"| K["Kafka<br/>3 partitions"]
    P -->|"50 000 événements"| BH[("Bronze<br/>history")]
    K --> SS["Spark<br/>Structured Streaming"]
    SS --> BR[("Bronze<br/>raw JSON")]
    SS --> SC[("Silver<br/>Parquet")]
    SS --> G[("Gold<br/>Delta KPIs")]
    BH --> SB["Spark batch<br/>RDD / DataFrames"]
    SB --> SH[("Silver<br/>Parquet")]
    SH --> GR["GraphFrames (Python)<br/>GraphX (Scala)"]
    GR --> GA[("Gold<br/>graph analysis")]
```
Stockage : MinIO (compatible S3). Chaque requête de streaming a son propre checkpoint dans le lake.

## Contenu du projet

| Étape | Notebook | Contenu |
|---|---|---|
| 1. Cluster | [01_cluster](notebooks/01_cluster.ipynb) | Spark standalone : 1 master, 2 workers |
| 2. RDD | [02_rdd](notebooks/02_rdd.ipynb) | Attente moyenne, top des hôpitaux, lineage et shuffle |
| 3. DataFrames | [03_dataframes](notebooks/03_dataframes.ipynb) | Schémas explicites, broadcast join, UDF ou fonctions natives, Parquet partitionné |
| 4. Streaming | [04_streaming](notebooks/04_streaming.ipynb) | Source Kafka, copie brute en Bronze, modes de sortie, watermark et retards |
| 5. Pipeline | [05_pipeline](notebooks/05_pipeline.ipynb) | Dédoublonnage, enrichissement, 3 types de fenêtres, KPI Delta, test de reprise |
| 6. Graphes | [06_graphs](notebooks/06_graphs.ipynb), [Scala](graphx/graph_analysis.scala) | Motifs, degrés, PageRank, composantes connexes, règles d'anomalie |

Les notebooks sont commentés en anglais.

## Résultats

### Une reprise sans perte ni doublon
J'ai arrêté le pipeline, envoyé 2 597 nouveaux événements, puis je l'ai relancé. Pendant la reprise, le conteneur Kafka est aussi tombé en panne, car son disque était plein : le test couvre donc une vraie panne.

| | Avant | Après |
|---|---|---|
| Lignes dans Silver | 17 173 | 19 744 |
| Événements distincts dans Kafka | 17 173 | 19 744 |
| Perdus / en double | | **0 / 0** |

Les KPI Gold écrits par le flux sont identiques aux mêmes KPI recalculés en batch.

<img src="screens/partie5_restart_proof.png" width="720" alt="Comptages avant et après la reprise">

### Événements en retard : le délai seul ne décide pas
Environ 5 % des événements arrivent avec jusqu'à 15 minutes de retard. Avec un watermark de 10 minutes, un événement en retard de 14,5 minutes a été **compté**, alors qu'un autre, en retard de seulement 10,8 minutes, a été **ignoré** : sa fenêtre venait de se fermer.

<img src="screens/partie4_watermark_dropped.png" width="430" alt="Watermark et lignes ignorées par batch">

### Le graphe des transferts
6 693 sommets (patients, hôpitaux, services) et 25 805 arêtes, dont 1 005 transferts.

- **12 transferts** ne respectent pas la règle « vers un autre groupe hospitalier, uniquement par un CHU »
- **110 chaînes** A → B → C et **13 boucles** A → B → A pour un même patient en moins de 24 heures
- **Degrés identiques** dans GraphFrames et GraphX pour les 40 hôpitaux
- L'alerte « reçoit une grande part des transferts » n'a signalé que 2 CHU. C'est leur rôle normal : ce sont donc deux fausses alertes

<img src="screens/partie6_graphx_result.png" width="560" alt="PageRank par groupe hospitalier calculé avec GraphX">

### Dans Spark
Les 40 hôpitaux sont copiés sur chaque worker (broadcast), donc la jointure ne demande aucun shuffle :

<img src="screens/partie3_sql_plan_join.png" width="560" alt="Plan Spark SQL avec un broadcast hash join">

Les autres captures sont dans [screens/](screens).

## Choix techniques

- **La copie brute d'abord.** Bronze garde les messages Kafka exacts : on peut tout recalculer si une règle de nettoyage est fausse.
- **Schémas explicites.** Pas d'inférence : un message mal formé donne des valeurs nulles, sans changer le type des colonnes.
- **Delta pour Gold.** Chaque micro-batch est une transaction. Un batch rejoué est reconnu et n'est pas écrit deux fois.
- **PageRank pondéré.** Le `pageRank` de GraphX ignore le poids des arêtes : chaque arête est donc répétée une fois par transfert.

## Lancer le projet

Il faut Docker avec **8 Go de mémoire** et quelques Go de disque libre. Avec 4 Go, Kafka et les executors Spark manquaient de mémoire.

```bash
# 1. Construire l'image et démarrer le cluster
git clone https://github.com/aymaneEnnaqadi/urgencenet-spark-pipeline.git
cd urgencenet-spark-pipeline
docker compose build
docker compose up -d

# 2. Créer l'historique et le copier dans le lake
docker compose exec jupyter python producer.py --mode file --n 50000
docker compose exec -T minio sh -c 'mc alias set local http://localhost:9000 minioadmin minioadmin'
docker compose exec -T minio mc pipe local/lake/bronze/history/urgences_history.jsonl < data/urgences_history.jsonl
docker compose exec -T minio mc pipe local/lake/bronze/reference/facilities.json < data/facilities.json

# 3. Obtenir le lien JupyterLab
docker compose logs jupyter | grep "127.0.0.1:8888/lab?token"
```

Exécuter les notebooks dans l'ordre, un seul à la fois : une session Spark ouverte prend tous les cœurs, il faut donc terminer chaque notebook par `spark.stop()`. Deux étapes se font dans un terminal :

```bash
# Pendant les notebooks 04 et 05 : envoyer des événements en direct
docker compose exec jupyter python producer.py --mode kafka --rate 20 --duration 120

# Dans le notebook 06, après la cellule d'export : l'analyse GraphX (environ 90 s)
docker compose exec jupyter bash -c "spark-shell --master spark://spark-master:7077 --conf spark.cores.max=2 -i /workspace/graphx/graph_analysis.scala"
```

| Service | URL |
|---|---|
| Spark master | http://localhost:8086 |
| JupyterLab | http://localhost:8888 |
| Console MinIO | http://localhost:9001 (`minioadmin` / `minioadmin`, démo locale uniquement) |
| Application Spark | http://localhost:4040 |

L'historique est reproductible (graine fixe). Les événements en direct sont aléatoires : les comptages du streaming seront donc différents de ceux ci-dessus.

## Limites connues

- Tout tourne sur une seule machine, avec un seul broker Kafka. Le projet montre comment les outils fonctionnent ensemble, pas les performances à grande échelle.
- Les événements en retard de plus de 10 minutes peuvent être absents de Silver. Ils restent dans Bronze.
- Le dédoublonnage utilise `dropDuplicates(visit_id, status)`. Spark ne vide pas cet état avec le watermark, donc il grandit avec le temps. `dropDuplicatesWithinWatermark` corrigerait ce point dans un pipeline permanent.
- Le PageRank décrit la place d'un hôpital dans le réseau. Il ne prouve ni un problème ni une mauvaise pratique.
