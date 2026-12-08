import json
import os
from datetime import datetime
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError

HW7 = Path(__file__).resolve().parents[1]
REPO = HW7.parent


def _load_env(path):
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


_load_env(REPO / ".env")

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_CONTAINER = "hw7-kafka"
TOPIC_VACANCIES = "vacancies"
TOPIC_ANSWERS = "answers"
GROUP_DECISION = "decision-service"
GROUP_SINK = "iceberg-sink"

OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://localhost:11434")
MODEL = os.environ.get("OLLAMA_MODEL", "qwen2.5:3b")
CHUNK_CHARS = 1200

CATALOG_DB = REPO / "hw6" / "catalog" / "catalog.db"
WAREHOUSE = "s3://hh-iceberg/warehouse"
SILVER = "silver.php_vacancies"
BRONZE = "bronze.it_vacancies"
ANSWERS_TABLE = "stream.vacancy_answers"

BATCH_FILE = HW7 / "data" / "batch.jsonl"
SCHEMAS = HW7 / "schemas"
LOGS = HW7 / "logs"
RESULTS = HW7 / "results"

S3_PROPS = {
    "s3.endpoint": os.environ.get("S3_ENDPOINT", "http://localhost:19000"),
    "s3.access-key-id": os.environ.get("RUSTFS_ACCESS_KEY", ""),
    "s3.secret-access-key": os.environ.get("RUSTFS_SECRET_KEY", ""),
    "s3.region": "us-east-1",
    "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
}


def catalog():
    cat = SqlCatalog("hw6", uri=f"sqlite:///{CATALOG_DB}", warehouse=WAREHOUSE, **S3_PROPS)
    try:
        cat.create_namespace("stream")
    except NamespaceAlreadyExistsError:
        pass
    return cat


def schema(name):
    return json.loads((SCHEMAS / f"{name}.schema.json").read_text(encoding="utf-8"))


def now_iso():
    return datetime.now().isoformat(timespec="seconds")


def log(*parts):
    print(now_iso(), *parts, flush=True)
