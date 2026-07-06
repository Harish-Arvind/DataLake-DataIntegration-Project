# Walkthrough — préparation à l'oral

Ce document sert de support pour la soutenance : le parcours d'un
enregistrement de bout en bout, le comportement en cas de panne de chaque
composant, les choix techniques face aux alternatives, comment le gain de
30 % est obtenu, et dix questions probables avec des réponses concises.

## 1. Parcours d'un enregistrement, étape par étape

### Cas A — via le flux temps réel (Airflow)

1. **`dag_ingest_velib_realtime`** se déclenche toutes les
   `VELIB_INGEST_SCHEDULE_MINUTES` minutes (10 par défaut).
2. `fetch_station_status` appelle `lake.clients.velib_api.VelibClient`, qui
   interroge le flux GBFS primaire (avec retries/backoff via `tenacity`) ;
   si indisponible après épuisement des tentatives, bascule automatiquement
   sur le fallback Paris Open Data.
3. La réponse JSON est écrite **telle quelle** dans
   `raw/velib/station_status/AAAA/MM/JJ/HH/mmss.json` (MinIO).
4. `register_batch` combine cette clé avec celle de
   `fetch_station_information` (rafraîchie au plus une fois par 24h) en un
   payload `{batch_id, object_keys, record_count, fetched_at}`, transmis
   via **XCom**.
5. `trigger_transform` relit ce payload et déclenche
   **`dag_raw_to_staging`** avec ce `conf`.
6. `dag_raw_to_staging` relit les objets raw, les parse
   (`lake.transform.velib.parse_station_status` /
   `parse_station_information`), les enrichit et les valide en un seul
   passage (`enrich_and_validate`, schéma pandera `VelibStatusSchema`).
   Les lignes valides deviennent un Parquet dans
   `staging/velib_status/date=.../*.parquet` ; les rejets (avec la raison)
   vont sous `staging/_rejects/velib_status/...`.
7. Un résumé (lignes en entrée / valides / rejetées) est écrit dans
   `ingestion_runs` (Postgres) et transmis en `conf` à
   **`dag_staging_to_curated`**, déclenché à son tour.
8. `dag_staging_to_curated` relit les partitions Parquet indiquées, upsert
   dans `stations` (dimension) et `station_availability` (fait) via
   `INSERT ... ON CONFLICT`, puis lance l'inférence ML
   (`lake.ml.predict.run_inference_for_latest`) : si un modèle est
   disponible et qu'il y a assez d'historique récent pour la station,
   une prédiction d'occupation à `ML_FORECAST_HORIZON_MINUTES` et un score
   d'anomalie sont écrits dans `station_predictions`/`anomalies`.
9. L'enregistrement est maintenant visible via `GET /raw`, `GET /staging`
   et `GET /curated`.

### Cas B — via `POST /ingest` ou `POST /ingest_fast`

Le même enregistrement, mais synchrone dans un seul appel HTTP : validation
→ écriture raw → écriture staging → upsert curated → inférence, avec la
réponse contenant le détail du temps de chaque étape
(`timings_ms`). Les deux endpoints appellent les **mêmes fonctions pures**
de validation que les DAGs (`enrich_and_validate`) — seule l'orchestration
I/O diffère (voir `docs/CHOIX_TECHNIQUES.md §8`).

## 2. Comportement en cas de panne

| Composant en panne | Comportement observé |
|---|---|
| Flux GBFS primaire | Bascule automatique sur le fallback Paris Open Data (`VelibClient`) ; si les deux échouent, la tâche Airflow échoue bruyamment (retries épuisés), aucun échec silencieux. |
| MinIO | `/health` passe `degraded`/`down` (503) ; les tâches Airflow échouent avec retries+backoff ; `GET /raw`/`/staging` renvoient une erreur 503 explicite (`dependency_unavailable`). |
| PostgreSQL | Idem : `/health` détecte la panne (`SELECT 1` échoue) ; `/curated`, `/stats`, `/ingest*` renvoient 503 avec l'enveloppe d'erreur standard. |
| Redis | `/health` le signale `down`, mais l'API **continue de fonctionner** en dégradé (cache simplement ignoré — `lake.clients.redis_cache` avale les erreurs Redis et journalise un warning). |
| Airflow webserver | `/health` le signale ; `/stats` marque le statut des DAGs `"unknown"` au lieu de planter. |
| Aucun modèle entraîné | L'inférence lève `NotFoundError`, capturée par l'appelant (DAG ou pipeline `/ingest*`) qui journalise un avertissement et continue — 0 prédiction écrite, jamais un crash. |
| Station inconnue (dans `station_status` mais pas dans `station_information`) | La ligne échoue la validation pandera (nom/lat/lon/capacité manquants) et part en quarantaine avec une raison explicite — jamais silencieusement perdue. |

## 3. Choix techniques face aux alternatives (résumé express)

Voir `docs/CHOIX_TECHNIQUES.md` pour le détail ; en une ligne chacun :

- **MinIO vs S3 réel** : même API, gratuit, reproductible, bascule vers
  AWS en changeant une URL.
- **Parquet vs CSV/JSON en staging** : typé, colonnaire, compressé.
- **PostgreSQL vs objet stockage pour curated** : requêtes filtrées,
  jointures, contraintes, upserts idempotents.
- **Airflow vs DVC** : le projet est piloté par le temps (scheduler), pas
  par le versionnement.
- **HistGradientBoostingRegressor vs XGBoost** : même famille d'algorithme,
  zéro dépendance supplémentaire (scikit-learn est déjà utilisé).
- **FastAPI vs Flask/Django** : validation Pydantic native, `/docs`
  gratuit, support `async` utilisé par `/ingest_fast`.

## 4. Comment le gain de 30 % (mesuré : 65–96 %) est obtenu

Résumé (détail complet dans `docs/CHOIX_TECHNIQUES.md §8` et
`docs/PERFORMANCE.md`) :

1. Validation vectorisée (un seul passage pandera par batch, pas un par
   enregistrement).
2. I/O par batch (un seul objet S3 JSON Lines, un seul Parquet, un seul
   `execute_values` Postgres).
3. I/O concurrente (`asyncio.gather` sur des threads pour raw/staging/curated).
4. Cache Redis pour les métadonnées de station + cache en mémoire pour les
   modèles ML chargés.
5. Client MinIO et pool Postgres réutilisés au lieu de connexions fraîches.
6. `orjson` au lieu de `json`.

La mesure elle-même (`scripts/benchmark.py`) : 3 appels d'échauffement puis
20 appels mesurés par (endpoint, taille de batch), avec des `station_id`
réels et un `last_reported` unique à chaque appel pour que chaque appel
déclenche un vrai `INSERT` (pas un `ON CONFLICT DO NOTHING` artificiellement
rapide). La métrique comparée est `timings_ms.total`, calculée côté serveur.

## 5. Dix questions probables

**Q1. Pourquoi ne pas avoir utilisé Elasticsearch pour la zone raw ?**
La consigne offre le choix entre Elasticsearch et S3 ; MinIO/S3 convient
mieux à des payloads JSON/CSV immuables stockés tels quels — Elasticsearch
est un moteur de recherche, pas un stockage d'objets brut, et aurait ajouté
un service supplémentaire sans bénéfice pour ce cas d'usage.

**Q2. Que se passe-t-il si le flux Vélib' change de schéma ?**
`parse_station_status`/`parse_station_information` sont des fonctions
pures isolées (`lake/transform/velib.py`) ; un changement de schéma ferait
échouer la validation pandera sur les champs concernés, avec les lignes
affectées mises en quarantaine (raison explicite) plutôt qu'un crash
silencieux. Le code de parsing lui-même devrait être adapté, mais c'est
localisé à un seul fichier.

**Q3. Pourquoi Vélib' est-il ingéré toutes les 10 minutes et pas plus
souvent ?**
Compromis entre fraîcheur et charge sur l'API publique (gratuite, sans
clé) — 10 minutes suffit pour les features de prévision (fenêtres de
10 à 60 minutes) sans solliciter excessivement le service tiers.
Configurable via `VELIB_INGEST_SCHEDULE_MINUTES`.

**Q4. Le modèle de prévision a-t-il vraiment été entraîné, ou est-ce
fabriqué ?**
Réellement entraîné — `dag_train_models` (ou `make bench`/tests) exécute
`lake.ml.train.train_forecast_model`, qui produit un `metrics.json` réel
avec MAE/RMSE mesurés sur un vrai split temporel train/test, comparés à
une baseline de persistance naïve. Le champ `training_source` dans
`metrics.json` indique honnêtement si l'historique curated réel était
suffisant, ou si un jeu de données synthétique étiqueté a été utilisé
(voir §7 de `docs/CHOIX_TECHNIQUES.md`).

**Q5. Que se passe-t-il si `/ingest` reçoit un batch avec des doublons ?**
`enrich_and_validate` déduplique sur `(station_id, last_reported)` avant
validation — les doublons exacts sont silencieusement réduits à une seule
ligne (comportement voulu et testé, pas un rejet puisqu'il ne s'agit pas
de données invalides).

**Q6. Comment est garantie l'idempotence si une tâche Airflow est
relancée ?**
Raw = clé de snapshot par timestamp (jamais de collision logique) ;
curated = `INSERT ... ON CONFLICT` partout — un re-run ne duplique rien
(`station_availability` : `DO NOTHING` sur la même observation ;
`stations`/`counter_counts` : `DO UPDATE` avec les dernières valeurs).

**Q7. Pourquoi `/ingest` n'est-il pas artificiellement ralenti pour
gonfler l'écart avec `/ingest_fast` ?**
Le code de `/ingest` (`api/pipeline/ingest_baseline.py`) est une
implémentation raisonnable, sans `sleep()` ni pénalité artificielle : il
fait vraiment une requête Postgres par station, vraiment un `put_object`
par enregistrement, etc. — l'écart mesuré vient uniquement de choix
d'implémentation naïfs mais réalistes.

**Q8. Comment l'API sait-elle qu'une dépendance est en panne ?**
`GET /health` interroge chaque dépendance avec un timeout court (MinIO :
`list_buckets`, Postgres : `SELECT 1`, Redis : `PING`, Airflow : son propre
endpoint `/health`) et retourne `healthy`/`degraded`/`down` avec le détail
par service — voir `api/routers/health.py`.

**Q9. Pourquoi PostgreSQL et pas juste des fichiers Parquet pour tout ?**
La zone curated sert des requêtes filtrées à la volée
(`station_id`, plages de dates, score d'anomalie minimum) — Parquet sur
S3 n'a pas d'index et demanderait de scanner des fichiers entiers pour
chaque requête filtrée, ce qui ne passerait pas à l'échelle pour une API
servant des requêtes ad-hoc.

**Q10. Que couvrent les tests, et comment sont-ils exécutés sans la stack
complète ?**
Trois niveaux : `tests/unit` (fonctions pures, aucune dépendance),
`tests/api` (FastAPI `TestClient` + MinIO simulé par `moto` + Postgres/Redis
monkeypatchés), `tests/e2e` (contre la vraie stack Docker). `make test`
lance les deux premiers niveaux (rapides, sans stack) ; `make test-e2e`
lance le troisième contre la stack démarrée. Voir `docs/PERFORMANCE.md`
et le tableau de conformité du README pour le détail.
