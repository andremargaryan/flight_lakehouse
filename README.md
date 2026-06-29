# FlightOps Lakehouse ✈️

> Plateforme de monitoring du trafic aérien en quasi-temps réel : ingestion (streaming + batch),
> architecture lakehouse **bronze / silver / gold**, traitement **Spark**, transformation **dbt**,
> orchestration **Airflow**, et dashboard **Streamlit**.

**Statut :** 🚧 en construction — Phase 1 (ingestion streaming opérationnelle).

---

## Architecture (cible)

```
OpenSky API ──► Producer Python ──► Redpanda (Kafka) ──► Spark Structured Streaming ─┐
                                                                                     ▼
AviationStack API ──► Airflow DAG (batch) ──► Bronze (MinIO + Delta) ──► Spark jobs ─► Silver (Delta)
                                                                                     │
                                                                          dbt (DuckDB) ─► Gold
                                                                                     │
                                                                          Streamlit dashboard (+ ML)
```

## Stack technique

| Couche | Techno | Statut |
|---|---|---|
| Ingestion temps réel | Redpanda (Kafka-compatible) | ✅ producer OpenSky → topic |
| Ingestion batch | Python + dataset Kaggle Flight Delays | ✅ CSV → Bronze (delta-rs) |
| Stockage lakehouse | MinIO (S3) + **Delta Lake** | ✅ Bronze peuplé (5.8M vols, partitionné mois) |
| Traitement distribué | Apache Spark (PySpark) | ⬜ |
| Transformation analytique | dbt + DuckDB | ⬜ |
| Orchestration | Apache Airflow (slim, LocalExecutor) | ✅ DAG bronze (download→ingest→validate) |
| Infra as Code | Terraform | ⬜ |
| Conteneurisation | Docker + docker-compose | ⬜ |
| Visualisation | Streamlit | ⬜ |

## Contraintes & choix d'architecture

- **Machine de dev : 8 GB RAM, disque limité** → les services Docker sont lancés **par phase**
  (jamais toute la stack en même temps). Redpanda est préféré à Kafka pour sa légèreté.
- **Local-first** : tout tourne via Docker Compose ; le déploiement cloud (AWS) est *documenté*
  via Terraform mais pas actif en permanence (maîtrise des coûts).

## Démarrage

```bash
# Prérequis : Docker, uv
uv sync                              # venv + dépendances de base
uv sync --extra streaming            # client Kafka (Phase 1)

# Infrastructure (profil "core" = Redpanda + Console + MinIO) :
docker compose --profile core up -d  # Console: http://localhost:8085 | MinIO: http://localhost:9001
docker compose --profile core down   # tout arrêter

# Ingestion temps réel : OpenSky -> topic Kafka "flight-positions"
uv run python -m ingestion.streaming.opensky_producer --once       # un cycle
uv run python -m ingestion.streaming.opensky_producer --interval 15 # boucle

# Ingestion batch : dataset Kaggle -> couche Bronze (Delta sur MinIO)
uv sync --extra lake                       # deltalake, pandas, pyarrow
bash scripts/download_dataset.sh           # nécessite ~/.kaggle/kaggle.json
uv run python -m ingestion.batch.ingest_flights

# Orchestration Airflow (profil dédié ; arrêter "core" avant pour la RAM) :
docker compose --profile airflow up -d --build   # UI: http://localhost:8088 (admin/admin)
docker compose --profile airflow down            # tout arrêter
```

> ⚠️ Machine 8 GB : la VM Docker (~3.8 GB) ne fait pas tourner toute la stack à la fois.
> Les services sont rangés en **profils** (`core`, puis `airflow`, `spark`) à lancer à la carte.

## Structure du repo

```
ingestion/   producers streaming + jobs batch
spark/       jobs Spark (streaming & batch)
dbt/         projet dbt (modèles silver → gold)
airflow/     DAGs d'orchestration
dashboard/   app Streamlit
terraform/   infra as code (AWS)
data/        lac local (gitignoré)
docs/        diagrammes & notes d'architecture
```
