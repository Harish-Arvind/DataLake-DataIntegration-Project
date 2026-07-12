# paris-cycling-lake

**Paris Cycling Intelligence** — un data lake pour la mobilité cycliste
urbaine à Paris, construit pour le projet final du cours *Data Lakes &
Data Integration* (EFREI, 2025-2026).

---

## 1. Présentation du projet

Le projet ingère, raffine et sert des données sur le vélo à Paris, puis
applique du Machine Learning pour prédire la saturation des stations
Vélib' et détecter des anomalies. Deux sources hétérogènes alimentent le
lake : un **flux temps réel** (disponibilité des stations Vélib', mise à
jour toutes les minutes) et un **fichier historique** (compteurs
permanents de trafic vélo à travers Paris).

Ce domaine a été choisi parce qu'il illustre naturellement les notions du
cours : données hétérogènes (JSON temps réel + CSV volumineux), un besoin
réel d'ingestion planifiée (le flux change en continu — exactement ce pour
quoi Airflow existe), une dimension géospatiale et temporelle, et un cas
d'usage ML concret et présentable en portfolio (prédire quand une station
Vélib' sera vide ou pleine).

Toute la stack démarre avec `docker compose up` et une poignée de
commandes documentées ci-dessous (§4) — testées de bout en bout sur une
machine propre avant rédaction de ce document.

## 2. Architecture

```mermaid
flowchart TB
    subgraph Sources
        A1["Vélib' GBFS API<br/>(temps réel, ~1 min)"]
        A2["Paris Open Data<br/>(fallback GBFS)"]
        B1["Comptage vélo CSV<br/>(historique, fichier)"]
    end

    subgraph Airflow["Apache Airflow (LocalExecutor)"]
        D1["dag_ingest_velib_realtime<br/>(schedule: 10 min)"]
        D2["dag_bootstrap_historical<br/>(manuel)"]
        D3["dag_raw_to_staging<br/>(déclenché via XCom/conf)"]
        D4["dag_staging_to_curated<br/>(déclenché + filet horaire)"]
        D5["dag_train_models<br/>(hebdomadaire + manuel)"]
    end

    subgraph Lake["Data Lake"]
        RAW[("Raw — MinIO (S3)<br/>JSON / CSV bruts")]
        STG[("Staging — MinIO (S3)<br/>Parquet validé")]
        CUR[("Curated — PostgreSQL<br/>tables relationnelles")]
        MDL[("Models — MinIO (S3)<br/>joblib + metrics.json")]
    end

    API["API Gateway (FastAPI)<br/>/raw /staging /curated /health /stats<br/>/ingest /ingest_fast"]

    A1 -->|"toutes les 10 min"| D1
    A2 -.->|fallback si A1 indisponible| D1
    B1 -->|déclenché manuellement| D2

    D1 -->|"écrit snapshots JSON"| RAW
    D2 -->|"écrit CSV brut"| RAW
    D1 -->|"XCom: batch_id, object_keys"| D3
    D2 -->|"trigger_dag(conf=...)"| D3
    RAW -->|"lecture + validation pandera"| D3
    D3 -->|"Parquet valide"| STG
    D3 -->|"trigger_dag(conf=summary)"| D4
    STG -->|"lecture partitions"| D4
    D4 -->|"UPSERT (ON CONFLICT)"| CUR
    D4 -->|"charge le modèle latest"| MDL
    D4 -->|"prédictions + anomalies"| CUR
    D5 -->|"entraîne + versionne"| MDL

    RAW --> API
    STG --> API
    CUR --> API
    MDL --> API
```

| Zone | Stockage | Format | Contenu |
|---|---|---|---|
| **raw** | MinIO, bucket `raw` | JSON / CSV, tel que reçu | Snapshots Vélib' partitionnés par timestamp, CSV compteurs |
| **staging** | MinIO, bucket `staging` | Parquet | Données validées, typées, dédupliquées, partitionnées par date |
| **curated** | PostgreSQL, base `lake_curated` | Tables relationnelles | `stations`, `station_availability`, `counter_counts`, `station_predictions`, `anomalies` |
| models | MinIO, bucket `models` | joblib + JSON | Modèles versionnés + métriques |

Détail complet (partitionnement, idempotence, usage d'XCom) dans
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## 3. Choix techniques justifiés

- **MinIO pour la zone raw** : satisfait la contrainte "S3" de la
  consigne — même API que S3 (`boto3` fonctionne sans modification),
  gratuit, reproductible localement, et migrable vers AWS S3 en
  production en changeant uniquement l'URL d'endpoint.
- **Parquet pour staging** : format colonnaire, typé, compressé — standard
  pour la zone intermédiaire d'un pipeline lake.
- **PostgreSQL pour curated** : la zone curated sert des requêtes
  précises et filtrées via l'API ; un magasin relationnel avec index
  convient mieux ici qu'un stockage objet.
- **Airflow plutôt que DVC** : le projet est piloté par le temps (un flux
  à interroger à intervalle régulier) — le cœur du modèle d'Airflow, que
  DVC (centré sur le versionnement) n'offre pas nativement.
- **FastAPI** : validation Pydantic native, documentation interactive
  gratuite (`/docs`), support `async` utilisé par `/ingest_fast`.
- **HistGradientBoostingRegressor (scikit-learn) + IsolationForest** :
  aucune dépendance ML supplémentaire (scikit-learn est déjà utilisé),
  robuste sur un jeu de données de taille modeste.

Justification détaillée de chaque choix (avec alternatives écartées) :
[`docs/CHOIX_TECHNIQUES.md`](docs/CHOIX_TECHNIQUES.md).

## 4. Installation & build

### Prérequis

- Docker + Docker Compose v2 (`docker compose version`)
- ~4 Go de RAM disponibles pour Docker (Postgres + Airflow x2 + MinIO +
  Redis + API)
- Ports libres sur la machine hôte : `8000` (API), `8080` (Airflow),
  `9000`/`9001` (MinIO), `5432` (Postgres), `6379` (Redis)
- Aucune clé d'API requise — toutes les sources de données sont publiques

### Étapes (testées de bout en bout sur une machine propre)

```bash
git clone https://github.com/Harish-Arvind/DataLake-DataIntegration-Project.git paris-cycling-lake
cd paris-cycling-lake

cp .env.example .env        # aucun secret à éditer, les valeurs par défaut fonctionnent
```

#### Sous Linux/macOS (avec Make) :
```bash
make up                     # docker compose up -d --build (~1 min la première fois)
make init                   # attend que tout soit sain, vérifie les buckets/DB
make demo                   # charge l'échantillon + déclenche un cycle complet (~20-30s)
```

#### Sous Windows (ou sans Make) :
Si la commande `make` n'est pas reconnue, exécutez directement :
```powershell
docker compose up -d --build
docker compose exec -T api python scripts/wait_for_healthy.py
docker compose exec -T api python scripts/seed_demo.py
```

**État attendu après chaque étape :**

- Après `make up` : `docker compose ps` montre 7 services `healthy` (minio,
  postgres, redis, airflow-webserver, airflow-scheduler, api) — `airflow-init`
  et `minio-init` doivent être `Exited (0)` (ce sont des jobs one-shot, pas
  des services longue durée).
- Après `make init` : un rapport `[OK]` pour MinIO, PostgreSQL, Redis, le
  flux Vélib', et les trois buckets.
- Après `make demo` : un résumé montrant des lignes dans les trois zones
  (voir §5 pour un exemple réel).

**Interfaces web** (identifiants par défaut dans `.env.example`) :

- API + documentation interactive : http://localhost:8000/docs
- Interface Airflow : http://localhost:8080 (`admin` / `admin123`)
- Console MinIO : http://localhost:9001 (`lakeadmin` / `lakeadmin123`)

**Autres commandes utiles :**

```bash
make test        # tests unitaires + API (rapides, sans la stack)
make test-e2e    # smoke test contre la stack réelle (nécessite make demo au préalable)
make bench       # benchmark réel /ingest vs /ingest_fast (niveau avancé, ~1-2 min)
make logs        # logs de tous les services
make down        # arrête les conteneurs (conserve les volumes)
make clean       # arrête et supprime les volumes (reset complet)
```

## 5. Utilisation de l'API

Documentation interactive complète sur `/docs`. Voici un exemple réel pour
chaque endpoint (sortie capturée sur une exécution réelle de la stack,
après `make demo`).

### `GET /health`

```bash
curl -s http://localhost:8000/health | python3 -m json.tool
```

```json
{
    "status": "healthy",
    "services": [
        {"name": "minio", "status": "up", "latency_ms": 6.81, "detail": null},
        {"name": "postgres", "status": "up", "latency_ms": 0.39, "detail": null},
        {"name": "redis", "status": "up", "latency_ms": 0.13, "detail": null},
        {"name": "airflow", "status": "up", "latency_ms": 15.27, "detail": null}
    ],
    "checked_at": "2026-07-06T12:20:29.623390Z"
}
```

### `GET /stats`

```bash
curl -s http://localhost:8000/stats | python3 -m json.tool
```

```json
{
    "generated_at": "2026-07-06T12:20:12.154416Z",
    "cached": true,
    "raw": {
        "velib": {"object_count": 4, "total_bytes": 1674334, "row_count": null},
        "counters": {"object_count": 1, "total_bytes": 1149074, "row_count": null},
        "_rejects": {"object_count": 0, "total_bytes": 0, "row_count": null}
    },
    "staging": {
        "velib_status": {"object_count": 39, "total_bytes": 523991, "row_count": null},
        "counter_counts": {"object_count": 4, "total_bytes": 62298, "row_count": null}
    },
    "curated": {
        "stations": {"object_count": null, "total_bytes": null, "row_count": 1517},
        "availability": {"object_count": null, "total_bytes": null, "row_count": 1577},
        "counter_counts": {"object_count": null, "total_bytes": null, "row_count": 5745},
        "predictions": {"object_count": null, "total_bytes": null, "row_count": 0},
        "anomalies": {"object_count": null, "total_bytes": null, "row_count": 0}
    },
    "ingestion": [
        {"source": "counter_counts", "last_success_at": "2026-07-06T12:19:55.215426Z", "last_status": "success", "rows_rejected_total": 0},
        {"source": "velib_status", "last_success_at": "2026-07-06T12:20:05.275267Z", "last_status": "success", "rows_rejected_total": 0}
    ],
    "dags": [
        {"dag_id": "dag_ingest_velib_realtime", "last_run_state": "success", "last_run_at": "2026-07-06T12:19:53.864314Z"},
        {"dag_id": "dag_bootstrap_historical", "last_run_state": "success", "last_run_at": "2026-07-06T12:19:50.647090Z"},
        {"dag_id": "dag_raw_to_staging", "last_run_state": "success", "last_run_at": "2026-07-06T12:20:02.579229Z"},
        {"dag_id": "dag_staging_to_curated", "last_run_state": "success", "last_run_at": "2026-07-06T12:20:05.762627Z"},
        {"dag_id": "dag_train_models", "last_run_state": "success", "last_run_at": "2026-06-25T00:00:00Z"}
    ],
    "current_model_versions": {
        "saturation_forecast": "20260706_121918_986681",
        "anomaly_isolation_forest": "20260706_121914_718314"
    }
}
```

`predictions`/`anomalies` sont vides juste après `make demo` : l'inférence
a besoin d'un peu d'historique réel par station (voir §8, limites
connues) — laissez l'ingestion planifiée tourner quelques heures, ou
consultez `tests/unit/test_ml_predict.py` qui exerce ce chemin de code
avec un historique synthétique suffisant.

### `GET /raw`

```bash
curl -s "http://localhost:8000/raw?source=velib&limit=2" | python3 -m json.tool
```

```json
{
    "source": "velib",
    "count": 4,
    "limit": 2,
    "offset": 0,
    "objects": [
        {"key": "velib/station_status/2026/07/06/12/2001.json", "size": 463593, "last_modified": "2026-07-06T12:20:01.074000Z", "content": null},
        {"key": "velib/station_status/2026/07/06/12/1954.json", "size": 463593, "last_modified": "2026-07-06T12:19:54.817000Z", "content": null}
    ]
}
```

### `GET /staging`

```bash
curl -s "http://localhost:8000/staging?dataset=counter_counts&limit=2" | python3 -m json.tool
```

```json
{
    "dataset": "counter_counts",
    "date": null,
    "count": 5745,
    "limit": 2,
    "offset": 0,
    "records": [
        {"counter_id": "100056041", "site_name": "147 avenue d'Italie", "observed_at": "2026-07-02 21:00:00+00:00", "count": 42, "lat": 48.82026, "lon": 2.35919},
        {"counter_id": "100056042", "site_name": "33 avenue des Champs Elysées", "observed_at": "2026-07-02 21:00:00+00:00", "count": 109, "lat": 48.86999, "lon": 2.30722}
    ]
}
```

### `GET /curated`

```bash
curl -s "http://localhost:8000/curated?table=stations&limit=2" | python3 -m json.tool
```

```json
{
    "table": "stations",
    "count": 1517,
    "limit": 2,
    "offset": 0,
    "rows": [
        {"station_id": "1026", "name": "Place du Lieutenant Henri Karcher", "lat": 48.863490871724466, "lon": 2.3400671035051346, "capacity": 30, "first_seen": "2026-07-06T12:10:29Z", "last_seen": "2026-07-06T12:10:36Z"},
        {"station_id": "15131", "name": "Charles Lecocq - Lecourbe", "lat": 48.84044, "lon": 2.294867, "capacity": 48, "first_seen": "2026-07-06T12:10:15Z", "last_seen": "2026-07-06T12:10:36Z"}
    ]
}
```

Autres tables : `?table=availability`, `?table=counter_counts`,
`?table=predictions`, `?table=anomalies` — filtres disponibles :
`station_id`, `from`, `to`, `min_score` (uniquement pour `anomalies`).

### `POST /ingest` (niveau avancé — baseline)

```bash
curl -s -X POST http://localhost:8000/ingest -H "Content-Type: application/json" -d '{
  "data": {
    "records": [
      {"station_id": "1026", "num_bikes_available": 5, "num_ebikes_available": 2,
       "num_docks_available": 28, "is_renting": true, "last_reported": "2026-07-06T14:32:01+02:00"}
    ]
  }
}' | python3 -m json.tool
```

```json
{
    "batch_id": "42f556e3-03aa-4c02-8e08-4b8f94c467d3",
    "records_received": 1,
    "records_valid": 1,
    "records_rejected": 0,
    "timings_ms": {"validate": 400.803, "raw": 6.012, "staging": 5.973, "curated": 4.716, "inference": 125.335, "total": 542.839},
    "pipeline": "baseline",
    "rejected_reasons": []
}
```

### `POST /ingest_fast` (niveau avancé — optimisé)

```bash
curl -s -X POST http://localhost:8000/ingest_fast -H "Content-Type: application/json" -d '{
  "data": {
    "records": [
      {"station_id": "1026", "num_bikes_available": 6, "num_ebikes_available": 3,
       "num_docks_available": 27, "is_renting": true, "last_reported": "2026-07-06T14:35:01+02:00"}
    ]
  }
}' | python3 -m json.tool
```

```json
{
    "batch_id": "faf30c1a-c563-4bf8-9cb2-35444dbdf562",
    "records_received": 1,
    "records_valid": 1,
    "records_rejected": 0,
    "timings_ms": {"validate": 14.595, "raw": 11.077, "staging": 12.496, "curated": 10.502, "inference": 28.312, "total": 56.605},
    "pipeline": "fast",
    "rejected_reasons": []
}
```

Même appel, ~10x plus rapide — voir §7.

## 6. Pipeline Airflow

Cinq DAGs, tous avec retries (≥2, backoff exponentiel), `catchup=False`,
tâches idempotentes :

| DAG | Schedule | Rôle |
|---|---|---|
| `dag_ingest_velib_realtime` | toutes les 10 min | Interroge le flux Vélib' (primaire + fallback automatique), écrit les snapshots bruts, déclenche `dag_raw_to_staging` |
| `dag_bootstrap_historical` | manuel | Charge le CSV des compteurs (échantillon par défaut) dans la zone raw |
| `dag_raw_to_staging` | déclenché (ou manuel avec un paramètre `date`) | Valide, déduplique, écrit le Parquet, quarantaine les rejets |
| `dag_staging_to_curated` | déclenché + filet de sécurité horaire | Upsert vers PostgreSQL, lance l'inférence ML ; les runs horaires appliquent aussi la rétention (purge `anomalies` + `_rejects`) et déclenchent un ré-entraînement dès qu'assez d'historique réel est accumulé |
| `dag_train_models` | hebdomadaire + manuel | Entraîne et promeut (ou non) les modèles ML |

**Usage d'XCom** (demandé explicitement par la consigne) :
`dag_ingest_velib_realtime` pousse un dict `{key, source, fetched_at,
record_count}` depuis `fetch_station_information` et
`fetch_station_status` (XCom automatique via l'API TaskFlow `@task`).
`register_batch` combine ces deux XCom en un payload unique `{batch_id,
object_keys, record_count, fetched_at}`, qu'il retourne — poussé lui aussi
en XCom. `trigger_transform` le relit (comme argument de fonction, résolu
depuis XCom) et le transmet comme `conf` au DAG `dag_raw_to_staging`
déclenché, qui sait ainsi exactement quels objets traiter sans re-scanner
tout le bucket. Détail dans
[`airflow/dags/dag_ingest_velib_realtime.py`](airflow/dags/dag_ingest_velib_realtime.py).

Déclencher un DAG manuellement :

```bash
docker compose exec airflow-scheduler airflow dags trigger dag_bootstrap_historical
docker compose exec airflow-scheduler airflow dags trigger dag_train_models
```

## 7. Niveau avancé — `/ingest` vs `/ingest_fast`

Les deux endpoints partagent un seul contrat (`api/models.py`) et
exécutent le même pipeline complet (validation → raw → staging → curated →
inférence). `/ingest` est une implémentation naïve mais honnête (boucle
par enregistrement, une requête/écriture par ligne, connexions fraîches) ;
`/ingest_fast` applique six optimisations documentées en détail dans
[`docs/CHOIX_TECHNIQUES.md §8`](docs/CHOIX_TECHNIQUES.md#8-niveau-avancé--ingest-vs-ingest_fast)
: validation vectorisée, I/O par batch, I/O concurrente (`asyncio.gather`),
cache Redis + cache mémoire des modèles, client/pool réutilisés, `orjson`.

**Résultats mesurés** (protocole complet, machine de test, et méthodologie
dans [`docs/PERFORMANCE.md`](docs/PERFORMANCE.md), généré par
`scripts/benchmark.py` — jamais copiés à la main) :

| Batch size | `/ingest` (mean) | `/ingest_fast` (mean) | Speedup |
|---|---|---|---|
| 1 | 60.57 ms | 24.12 ms | **60.2 %** |
| 100 | 4775.52 ms | 181.23 ms | **96.2 %** |

Objectif de la consigne (≥30 %) largement dépassé aux deux tailles de
batch. Reproduire : `make demo` puis `make bench`.

![Benchmark chart](docs/assets/benchmark_chart.png)

## 8. Tests, limites connues, pistes d'amélioration

### Tests

```bash
make test        # tests/unit + tests/api — rapides, sans la stack (mocks : moto pour S3, monkeypatch pour Postgres/Redis)
make test-e2e    # tests/e2e — contre la stack réelle, nécessite `make demo` au préalable
```

64 tests unitaires/API + 13 tests e2e, tous verts au moment de la
rédaction. CI (`.github/workflows/ci.yml`) : lint (`ruff`, `black`) +
tests unitaires/API à chaque push.

### Limites connues

- **Historique Vélib' limité en démo courte** : le flux GBFS n'a pas
  d'archive historique gratuite. Une session de démo de quelques minutes
  n'accumule pas assez d'historique par station pour que l'inférence ML
  produise des prédictions (elle a besoin d'environ 60 à 70 minutes
  d'historique réel par station). `dag_train_models` bascule alors
  automatiquement sur un jeu de données synthétique **explicitement
  étiqueté** (`training_source: "synthetic_seed"`) pour pouvoir démontrer
  le pipeline ML de bout en bout — jamais présenté comme une donnée réelle.
  Dès qu'assez d'historique réel s'est accumulé (~6-7h d'ingestion
  planifiée), le filet horaire de `dag_staging_to_curated` déclenche
  automatiquement un ré-entraînement sur données réelles (voir
  `docs/ARCHITECTURE.md`, section « Rétention & cycle de vie »).
- **`/stats` met en cache 30s dans Redis** : un `make demo` suivi
  immédiatement d'un `curl /stats` peut renvoyer un instantané légèrement
  périmé si un autre appel a peuplé le cache entre-temps (`cached: true`
  dans la réponse l'indique).
- **Le dataset de compteurs complet n'est pas commité** (seul un échantillon
  de ~8000 lignes réelles l'est, pour que le projet reste testable hors
  ligne) — `scripts/download_historical.py` permet de récupérer davantage
  de données.

### Améliorations implémentées depuis la v1

- **Ré-entraînement automatique sur seuil d'historique réel** : le filet
  horaire de `dag_staging_to_curated` déclenche `dag_train_models` dès que
  le modèle promu est synthétique et qu'assez d'historique réel existe
  (`src/lake/ml/train.py::should_retrain_on_real_history`) — plus besoin
  d'attendre le schedule hebdomadaire.
- **Purge/rétention** sur la table `anomalies`
  (`ANOMALIES_RETENTION_DAYS`, défaut 30 j) et sur la zone de quarantaine
  `staging/_rejects/` (`REJECTS_RETENTION_DAYS`, défaut 14 j) —
  `src/lake/maintenance/retention.py`, appliquée par les runs horaires de
  `dag_staging_to_curated` ; `0` désactive la purge.

### Pistes d'amélioration

- Exposer un endpoint de suppression/purge RGPD-like si le projet devait
  traiter des données personnelles (non applicable ici : toutes les
  sources sont des données publiques open data).
- CeleryExecutor pour Airflow si le volume d'ingestion devait grossir
  au-delà de ce qu'un seul scheduler `LocalExecutor` absorbe confortablement.

## 9. Annexe — tableau de conformité

| Exigence de la consigne | Implémentation |
|---|---|
| Zones raw / staging / curated | `docs/ARCHITECTURE.md` §2, `infra/postgres-init/02-curated-schema.sql` |
| Zone raw sur S3 (ou Elasticsearch) | MinIO, service `minio` dans `docker-compose.yml`, `src/lake/clients/minio_client.py` |
| Deux sources de données (fichier + API) | API : `src/lake/clients/velib_api.py` (Vélib' GBFS + fallback) ; Fichier : `data/sample/comptage_velo_sample.csv` + `scripts/download_historical.py` |
| Pipeline d'intégration (Airflow) | `airflow/dags/*.py` (5 DAGs) |
| Scheduling de l'ingestion API | `dag_ingest_velib_realtime`, schedule = `VELIB_INGEST_SCHEDULE_MINUTES` (10 min par défaut) |
| Usage d'XCom | `dag_ingest_velib_realtime.py` — `register_batch` / `trigger_transform` (voir §6) |
| `GET /raw` | `api/routers/raw.py` |
| `GET /staging` | `api/routers/staging.py` |
| `GET /curated` | `api/routers/curated.py` |
| `GET /health` | `api/routers/health.py` |
| `GET /stats` | `api/routers/stats.py` |
| `POST /ingest` (niveau avancé) | `api/pipeline/ingest_baseline.py` |
| `POST /ingest_fast` (niveau avancé) | `api/pipeline/ingest_fast.py` |
| Gain de perf ≥30 % documenté | `docs/PERFORMANCE.md` (généré par `scripts/benchmark.py`) — 60.2 % (batch=1), 96.2 % (batch=100) |
| Robustesse / gestion des cas limites | `src/lake/quality/` (pandera + quarantaine), `tests/unit/test_transform_*.py` (batch vide, nulls, doublons, timestamps malformés, station inconnue, BOM/délimiteur CSV) |
| Gestion d'erreurs API explicite | `src/lake/common/errors.py`, gestionnaires d'exceptions dans `api/main.py`, enveloppe `{"error": {...}}` uniforme |
| Code commenté, organisé, typé | Type hints partout, `ruff`+`black` configurés (`pyproject.toml`), docstrings sur chaque module/fonction publique |
| Documentation complète | Ce README, `docs/ARCHITECTURE.md`, `docs/CHOIX_TECHNIQUES.md`, `docs/WALKTHROUGH.md`, `docs/PERFORMANCE.md` |
| Composant Machine Learning | `src/lake/ml/` (prévision + détection d'anomalies), `dag_train_models`, servis via `/curated?table=predictions\|anomalies` |
