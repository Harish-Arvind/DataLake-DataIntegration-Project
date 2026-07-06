# Architecture — paris-cycling-lake

## Vue d'ensemble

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
    D3 -->|"lignes rejetées + raison"| STG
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

## Tableau des zones

| Zone | Stockage | Format | Contenu |
|---|---|---|---|
| **raw** | MinIO, bucket `raw` | JSON / CSV, tel que reçu | `velib/station_status/AAAA/MM/JJ/HH/mmss.json`, `velib/station_information/...`, `counters/comptage_velo_<label>.csv` |
| **staging** | MinIO, bucket `staging` | Parquet | `velib_status/date=AAAA-MM-JJ/*.parquet`, `counter_counts/date=AAAA-MM-JJ/*.parquet`, rejets sous `_rejects/<dataset>/date=.../*.parquet` |
| **curated** | PostgreSQL, base `lake_curated` | Tables relationnelles indexées | `stations`, `station_availability`, `counter_counts`, `station_predictions`, `anomalies`, `ingestion_runs` |
| models | MinIO, bucket `models` | joblib + JSON | `{model}/{version}/model.joblib`, `{model}/{version}/metrics.json`, `{model}/latest/...` |

## Partitionnement

- **raw** (Vélib') : partitionné par timestamp **UTC** de récupération — ce
  sont des clés de snapshot immuables, pas une date métier, donc l'UTC
  évite toute ambiguïté de fuseau/DST à la frontière du jour.
- **staging** : partitionné par **date calendaire Europe/Paris**
  (`lake.common.timeutils.to_paris_date`) — c'est la date qui a un sens
  pour un analyste regardant les données, contrairement à l'UTC brut.

## Idempotence

Chaque étape est conçue pour être rejouée sans dupliquer :

- **raw** : clé = timestamp de récupération → un nouveau run crée un
  nouvel objet, jamais un doublon logique.
- **staging** : déduplication sur la clé métier (`station_id` +
  `last_reported` pour Vélib', `counter_id` + `observed_at` pour les
  compteurs) avant écriture.
- **curated** : tous les upserts utilisent `INSERT ... ON CONFLICT` (voir
  `src/lake/transform/curated_upsert.py` et
  `src/lake/ml/predict.py::_UPSERT_PREDICTIONS`).

## XCom (Airflow)

`dag_ingest_velib_realtime` illustre l'usage d'XCom demandé par la
consigne : les tâches `fetch_station_information` et
`fetch_station_status` renvoient chacune un dict (`{key, source,
fetched_at, record_count}`), automatiquement poussé/récupéré via XCom par
l'API TaskFlow (`@task`). La tâche `register_batch` combine ces deux XCom
en un seul payload `{batch_id, object_keys, record_count, fetched_at,
dataset}`, que `trigger_transform` relit depuis XCom et transmet comme
`conf` au DAG `dag_raw_to_staging` déclenché — qui sait ainsi exactement
quels objets raw traiter, sans re-scanner tout le bucket.

## Pourquoi ce domaine

Vélib' + compteurs vélo combine deux natures de données hétérogènes (flux
JSON temps réel vs CSV historique volumineux), justifie naturellement un
scheduler (le flux change toutes les minutes), a une dimension
géospatiale + temporelle, et débouche sur un cas d'usage ML concret et
présentable en portfolio (prédire la saturation d'une station Vélib').

Voir `docs/CHOIX_TECHNIQUES.md` pour la justification détaillée de chaque
choix technique, et `docs/WALKTHROUGH.md` pour le parcours complet d'un
enregistrement à travers le système.
