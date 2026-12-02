import os
from urllib.parse import quote_plus

# Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "terremotos.live")
KAFKA_REPLAY_TOPIC = os.getenv("KAFKA_REPLAY_TOPIC", "terremotos.replay")

# PostgreSQL (soporte tanto para Docker local como para Supabase con SSL)
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "observatorio")
POSTGRES_USER = os.getenv("POSTGRES_USER", "observatorio")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "observatorio_secret_pw")
POSTGRES_SSLMODE = os.getenv("POSTGRES_SSLMODE", "prefer")

# String de conexión para psycopg2 y asyncpg (con URL-encoding para caracteres especiales)
_DEFAULT_DB_URL = (
    f"postgresql://{quote_plus(POSTGRES_USER)}:{quote_plus(POSTGRES_PASSWORD)}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}?sslmode={POSTGRES_SSLMODE}"
)
DATABASE_URL_SYNC = os.getenv("DATABASE_URL", _DEFAULT_DB_URL)
DATABASE_URL_ASYNC = os.getenv("DATABASE_URL", _DEFAULT_DB_URL)

# Ingesta USGS
USGS_FEED_URL = os.getenv("USGS_FEED_URL", "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson")
INGESTION_INTERVAL_SECONDS = int(os.getenv("INGESTION_INTERVAL_SECONDS", "60"))

# API
API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = int(os.getenv("API_PORT", "8000"))
CORS_ORIGINS = [origin.strip() for origin in os.getenv("CORS_ORIGINS", "http://localhost:4200,http://127.0.0.1:4200").split(",") if origin.strip()]
