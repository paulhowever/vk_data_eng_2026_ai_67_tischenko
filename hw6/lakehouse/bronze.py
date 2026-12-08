import csv
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv

from . import common


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as handle:
        names = next(csv.reader(handle))
    return pacsv.read_csv(
        path,
        parse_options=pacsv.ParseOptions(newlines_in_values=True),
        convert_options=pacsv.ConvertOptions(
            column_types={name: pa.string() for name in names},
            strings_can_be_null=False,
            quoted_strings_can_be_null=False,
        ),
    )


def main():
    started = time.perf_counter()
    table = read_csv(common.DATASET)
    print(f"read {common.DATASET}: {table.num_rows:,} rows, {table.num_columns} columns, "
          f"{table.nbytes / 2**20:,.0f} MiB in Arrow, {time.perf_counter() - started:.1f} s")
    print(f"column types: {sorted({str(field.type) for field in table.schema})}")
    print(f"unique vacancy_id: {pc.count_distinct(table['vacancy_id']).as_py():,}")

    cat = common.catalog()
    bronze = common.recreate(cat, common.BRONZE, table.schema)
    bronze.append(table)
    bronze = cat.load_table(common.BRONZE)

    common.title(f"{common.BRONZE} schema")
    print(bronze.schema())
    common.title(f"{common.BRONZE} current snapshot")
    snapshot = bronze.current_snapshot()
    print(f"snapshot_id {snapshot.snapshot_id}, operation {snapshot.summary.operation.value}")
    for key in ("added-records", "added-data-files", "added-files-size", "total-records"):
        print(f"  {key}: {snapshot.summary[key]}")
    common.title(f"{common.BRONZE} data files")
    files = bronze.inspect.files().select(["file_path", "file_format", "record_count", "file_size_in_bytes"])
    for row in files.to_pylist():
        print(f"  {row['file_format']}  {row['record_count']:>8,} rows  {row['file_size_in_bytes'] / 2**20:7.1f} MiB  "
              f"{row['file_path']}")
    print(f"\ntotal {time.perf_counter() - started:.1f} s")


if __name__ == "__main__":
    main()
