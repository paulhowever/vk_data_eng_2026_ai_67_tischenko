import os
from pathlib import Path

from pyarrow import fs as pafs
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyspark.sql import SparkSession

HW6 = Path(__file__).resolve().parents[1]
REPO = HW6.parent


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

ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:19000")
ACCESS_KEY = os.environ.get("RUSTFS_ACCESS_KEY", "")
SECRET_KEY = os.environ.get("RUSTFS_SECRET_KEY", "")
REGION = "us-east-1"
WAREHOUSE_BUCKET = "hh-iceberg"
WAREHOUSE = f"s3://{WAREHOUSE_BUCKET}/warehouse"
CATALOG_DB = HW6 / "catalog" / "catalog.db"
DATASET = Path(os.path.expanduser(os.environ.get("DATASET_PATH", "~/Downloads/it_vacancies_2024.csv")))
HW3_RESULTS = REPO / "results"

BRONZE = "bronze.it_vacancies"
SILVER = "silver.php_vacancies"
GOLD = "gold.skill_stacks"
HW3_TAG = "hw3"

ROLE = "Программист, разработчик"
KEYWORD = "php"
NET_FACTOR = 0.87
MIN_SALARY = 20_000
MAX_SALARY = 1_000_000

S3_PROPS = {
    "s3.endpoint": ENDPOINT,
    "s3.access-key-id": ACCESS_KEY,
    "s3.secret-access-key": SECRET_KEY,
    "s3.region": REGION,
    "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
}


def ensure_bucket():
    scheme, host = ENDPOINT.split("://", 1)
    s3 = pafs.S3FileSystem(
        endpoint_override=host, scheme=scheme, access_key=ACCESS_KEY, secret_key=SECRET_KEY, region=REGION,
        allow_bucket_creation=True,
    )
    if s3.get_file_info(WAREHOUSE_BUCKET).type == pafs.FileType.NotFound:
        s3.create_dir(WAREHOUSE_BUCKET)


def catalog():
    ensure_bucket()
    CATALOG_DB.parent.mkdir(parents=True, exist_ok=True)
    cat = SqlCatalog("hw6", uri=f"sqlite:///{CATALOG_DB}", warehouse=WAREHOUSE, **S3_PROPS)
    for namespace in ("bronze", "silver", "gold"):
        try:
            cat.create_namespace(namespace)
        except NamespaceAlreadyExistsError:
            pass
    return cat


def recreate(cat, name, schema):
    try:
        cat.purge_table(name)
    except NoSuchTableError:
        pass
    return cat.create_table(name, schema=schema)


def spark(app):
    session = (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    return session


def read_table(session, table, snapshot_id=None, columns=("*",)):
    arrow = table.scan(selected_fields=tuple(columns), snapshot_id=snapshot_id).to_arrow()
    return session.createDataFrame(arrow)


def title(text):
    print(f"\n=== {text} ===")
