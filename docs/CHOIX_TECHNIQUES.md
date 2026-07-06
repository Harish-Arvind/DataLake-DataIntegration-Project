# Choix techniques — paris-cycling-lake

Ce document détaille et justifie chaque choix technique du projet. Le
README renvoie ici pour le détail ; on n'y répète que l'essentiel.

## 1. Zones du data lake : raw / staging / curated

Structure classique enseignée en cours, retenue plutôt qu'une structure
alternative parce que le projet combine deux natures de données très
différentes (un flux JSON temps réel et un CSV historique volumineux) : la
séparation raw/staging/curated donne un point de contrôle clair à chaque
transformation (validation, typage, agrégation) et permet de rejouer une
étape sans tout ré-ingérer.

## 2. MinIO pour la zone raw (≡ S3)

La consigne impose *elasticsearch ou un S3* pour la zone raw. MinIO a été
choisi parce que :

- il expose **la même API S3** (`boto3`/`botocore` fonctionnent sans
  modification — voir `src/lake/clients/minio_client.py`, qui est le seul
  fichier du projet à importer `boto3`) ;
- il est **auto-hébergeable et gratuit**, donc reproductible par n'importe
  qui avec `docker compose up`, sans compte AWS ni coûts ;
- **passer en production sur AWS S3 ne demande de changer qu'une variable
  d'environnement** (`MINIO_ENDPOINT` → `s3.amazonaws.com`, + les
  identifiants) — aucun changement de code.

Trois buckets : `raw`, `staging`, `models`. Le zonage `staging`/`raw` vit
tous les deux sur MinIO (des buckets différents), ce qui reste cohérent
avec l'esprit "S3" de la consigne pour ces deux zones.

## 3. Parquet pour la zone staging

Format colonnaire, typé, compressé, et nativement supporté par
`pandas`/`pyarrow` (déjà utilisés partout dans le projet). Comparé à du CSV
ou du JSON en staging, Parquet :

- conserve les types (int, bool, timestamp) sans reparsing à la lecture ;
- compresse mieux (colonnes homogènes) ;
- se lit partiellement par colonne, utile si la zone staging grossit.

C'est le format standard des pipelines lake modernes pour la zone
intermédiaire — aucune raison de s'en écarter ici.

## 4. PostgreSQL pour la zone curated

La zone curated sert des requêtes précises et filtrées via l'API
(`GET /curated?table=...&station_id=...&from=...`). Un magasin relationnel
avec index (`station_id`, `observed_at`, etc. — voir
`infra/postgres-init/02-curated-schema.sql`) convient mieux ici qu'un objet
stockage : jointures (`stations` ⋈ `station_availability`), contraintes
(`CHECK (capacity >= 0)`), et upserts idempotents (`ON CONFLICT`) sont soit
impossibles soit bien plus complexes à obtenir proprement sur S3/MinIO.
PostgreSQL héberge aussi, dans une base séparée (`airflow_meta`), les
métadonnées d'Airflow — un seul serveur Postgres pour tout le stack, plus
simple à opérer que deux moteurs différents.

## 5. Apache Airflow plutôt que DVC

Le projet est piloté par le **temps** : un flux à interroger à intervalle
régulier (Vélib' toutes les `VELIB_INGEST_SCHEDULE_MINUTES` minutes), un
entraînement hebdomadaire, un filet de sécurité horaire pour la
zone curated. C'est exactement le modèle d'Airflow (scheduler + DAGs).
DVC est centré sur le versionnement de données/pipelines reproductibles à
la demande — il n'a pas d'ordonnanceur temporel intégré et aurait demandé
un cron externe pour obtenir la même chose, sans gagner grand-chose en
échange (Airflow apporte en prime l'UI, les retries avec backoff, XCom,
et une API REST déjà utilisée par `/stats`).

## 6. FastAPI pour l'API Gateway

Validation des requêtes/réponses par Pydantic (réutilise directement les
schémas de `api/models.py`), documentation interactive gratuite
(`/docs`), support natif d'`async def` (utilisé par `/ingest_fast` pour
paralléliser les écritures raw/staging/curated via `asyncio.gather`), et
un existant `TestClient` qui a permis d'écrire toute la suite de tests
`tests/api/` sans dépendance externe.

## 7. Modèles de Machine Learning

**Prévision de saturation** : `HistGradientBoostingRegressor` (scikit-learn)
plutôt que XGBoost — même famille d'algorithme (gradient boosting sur
arbres), mais scikit-learn est déjà une dépendance du projet (aucune
librairie supplémentaire à installer/maintenir), et `HistGradientBoosting`
est en particulier conçu pour bien gérer nativement les valeurs manquantes
et rester rapide sur des jeux de données de taille modeste comme le nôtre.
Évalué contre une baseline de persistance naïve (« rien ne change dans les
`horizon_minutes` à venir ») — battre cette baseline est le test
d'honnêteté avant toute promotion de version (voir
`lake/ml/train.py::train_forecast_model`).

**Détection d'anomalies** : `IsolationForest` (non supervisé), sur des
features d'occupation (variation brutale, volatilité récente) — modèle
standard pour ce type de détection, aucune donnée labellisée n'étant
disponible pour une approche supervisée.

**Source d'entraînement** (`ML_TRAINING_SOURCE=auto` par défaut) : le flux
GBFS Vélib' n'a pas d'archive historique gratuite, donc une session de
démo courte n'a pas encore assez d'historique réel par station. Le mode
`auto` utilise l'historique réel de `station_availability` s'il est
suffisant, et bascule sinon vers un jeu de données **synthétique,
explicitement étiqueté** (`training_source: "synthetic_seed"` dans
`metrics.json`) — généré à partir des vraies stations/capacités connues,
avec une saisonnalité journalière/hebdomadaire plausible. Ce n'est **jamais
présenté comme une donnée réelle** : c'est un mécanisme pour pouvoir
démontrer le pipeline ML de bout en bout avant que l'ingestion en continu
n'ait eu le temps d'accumuler des heures d'historique. Voir
`src/lake/ml/train.py` pour le détail.

## 8. Niveau avancé — `/ingest` vs `/ingest_fast`

Les deux endpoints partagent le même contrat (`api/models.py`) et
appellent les mêmes fonctions pures de validation
(`lake.transform.velib.enrich_and_validate`) — seule *l'orchestration I/O*
diffère. `/ingest` est une implémentation raisonnable, non dégradée
volontairement : ce qu'un développeur écrirait sans penser au débit.
`/ingest_fast` (`api/pipeline/ingest_fast.py`) applique six optimisations,
chacune réelle et mesurable :

1. **Validation vectorisée** — tout le batch devient un seul DataFrame,
   validé en un seul passage pandera, au lieu d'une validation + d'une
   requête Postgres par enregistrement.
2. **I/O par batch** — un seul objet S3 (JSON Lines) pour tout le batch au
   lieu d'un `put_object` par enregistrement ; un seul fichier Parquet ; un
   seul `execute_values` Postgres au lieu d'un `INSERT` par ligne.
3. **I/O concurrente** — l'écriture raw, l'écriture staging et l'upsert
   curated ne dépendent que du DataFrame déjà validé (pas les unes des
   autres), donc elles s'exécutent en parallèle via `asyncio.gather` sur
   un pool de threads.
4. **Cache** — les métadonnées de station sont mises en cache dans Redis
   (`lake/clients/station_cache.py`, TTL 1h) ; les modèles ML chargés sont
   mis en cache en mémoire du process pendant 5 minutes
   (`api/pipeline/ingest_fast.py::_get_cached_models`).
5. **Client MinIO et pool Postgres réutilisés** — un seul client MinIO
   partagé pour la durée du process (au lieu d'en recréer un, avec son pool
   de connexions botocore, à chaque appel) ; le pool de connexions
   Postgres existant (`lake/clients/postgres.py`) est réutilisé au lieu
   d'ouvrir une connexion `psycopg2.connect` neuve.
6. **`orjson`** pour la sérialisation au lieu du module `json` standard.

Résultats mesurés (voir `docs/PERFORMANCE.md`, généré par
`scripts/benchmark.py`, jamais copiés à la main) : **65 % plus rapide** à
batch=1 et **96 % plus rapide** à batch=100 — largement au-delà de
l'objectif de 30 %.
