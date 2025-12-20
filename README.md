# Pub-Sub Log Aggregator Terdistribusi

Youtube: https://youtu.be/SX3WMaaTV78



- Docker & Docker Compose
- Python 3.11+ (untuk development lokal)

### Menjalankan dengan Docker Compose

```bash
# Clone dan masuk ke direktori
cd uas

# Build dan jalankan semua services
docker compose up --build

# Atau jalankan di background
docker compose up --build -d

# Lihat logs
docker compose logs -f aggregator

# Stop services
docker compose down

# Hapus volumes (reset data)
docker compose down -v
```

### Akses Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `http://localhost:8080/` | GET | Info service |
| `http://localhost:8080/health` | GET | Health check |
| `http://localhost:8080/publish` | POST | Publish single event |
| `http://localhost:8080/publish/batch` | POST | Publish batch events |
| `http://localhost:8080/publish/batch/atomic` | POST | Publish batch atomik |
| `http://localhost:8080/events` | GET | List events |
| `http://localhost:8080/events?topic=X` | GET | Filter by topic |
| `http://localhost:8080/stats` | GET | Statistics |

### Test

```bash
pip install pytest pytest-asyncio pytest-cov httpx

pytest tests/ -v

pytest tests/ -v --cov=aggregator

pytest tests/test_dedup.py -v

pytest tests/test_integration.py -v -m integration
```

## Struktur Project

```
uas/
├── docker-compose.yml      # Docker Compose configuration
├── .env.example            # Environment variables example
├── README.md               # This file
├── report.md               # Theory answers & report
│
├── aggregator/             # Aggregator service
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── app/
│   │   ├── main.py         # FastAPI app & endpoints
│   │   ├── models.py       # Pydantic models
│   │   ├── database.py     # PostgreSQL operations
│   │   ├── broker.py       # Redis integration
│   │   ├── consumer.py     # Idempotent consumer
│   │   └── config.py       # Settings
│   └── sql/
│       └── init.sql        # Database schema
│
├── publisher/              # Publisher service
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py             # Event generator
│
└── tests/                  # Test suite
    ├── conftest.py
    ├── test_schema.py
    ├── test_dedup.py
    ├── test_api.py
    ├── test_concurrency.py
    ├── test_stress.py
    └── test_integration.py

```
