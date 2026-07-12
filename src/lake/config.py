"""Centralized configuration, loaded from environment variables (.env).

Every component (API, Airflow DAGs, scripts) imports `settings` from this
module instead of reading `os.environ` directly, so configuration stays in
one place and is fully typed.
"""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    environment: str = "development"
    tz: str = "Europe/Paris"
    log_level: str = "INFO"

    # MinIO / S3
    minio_root_user: str = "lakeadmin"
    minio_root_password: str = "lakeadmin123"
    minio_endpoint: str = "minio:9000"
    minio_endpoint_external: str = "localhost:9000"
    minio_use_ssl: bool = False
    minio_bucket_raw: str = "raw"
    minio_bucket_staging: str = "staging"
    minio_bucket_models: str = "models"

    # Postgres
    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_user: str = "lake"
    postgres_password: str = "lakepassword123"
    postgres_db_airflow: str = "airflow_meta"
    postgres_db_curated: str = "lake_curated"

    # Redis
    redis_host: str = "redis"
    redis_port: int = 6379
    redis_db: int = 0
    redis_stats_ttl_seconds: int = 30

    # Vélib'
    velib_gbfs_discovery_url: str = (
        "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/gbfs.json"
    )
    velib_station_information_url: str = (
        "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_information.json"
    )
    velib_station_status_url: str = (
        "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json"
    )
    velib_fallback_url: str = (
        "https://opendata.paris.fr/api/explore/v2.1/catalog/datasets/"
        "velib-disponibilite-en-temps-reel/records"
    )
    velib_http_timeout_seconds: float = 15.0
    velib_max_retries: int = 3

    # Counters
    counters_dataset_export_url: str = (
        "https://opendata.paris.fr/api/explore/v2.1/catalog/datasets/"
        "comptage-velo-donnees-compteurs/exports/csv"
    )
    counters_sample_csv_path: str = "data/sample/comptage_velo_sample.csv"

    # Airflow
    velib_ingest_schedule_minutes: int = 10
    airflow_api_base_url: str = "http://airflow-webserver:8080"
    airflow_admin_user: str = "admin"
    airflow_admin_password: str = "admin123"

    # API
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    api_default_page_limit: int = 100
    api_max_page_limit: int = 500
    api_cors_origins: str = "*"

    # ML
    ml_forecast_horizon_minutes: int = 60
    ml_model_name_forecast: str = "saturation_forecast"
    ml_model_name_anomaly: str = "anomaly_isolation_forest"
    ml_training_source: str = "auto"

    # Retention (housekeeping) — 0 or negative disables the purge
    anomalies_retention_days: int = 30
    rejects_retention_days: int = 14

    @property
    def postgres_curated_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db_curated}"
        )

    @property
    def minio_endpoint_url(self) -> str:
        scheme = "https" if self.minio_use_ssl else "http"
        return f"{scheme}://{self.minio_endpoint}"


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
