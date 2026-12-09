import csv
import os
import sys
from datetime import datetime

import psycopg2

DB_HOST = os.getenv("DB_HOST", "postgres")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "shipping")
DB_USER = os.getenv("DB_USER", "shipping")
DB_PASSWORD = os.getenv("DB_PASSWORD", "shipping")

OUTPUT_DIR = os.getenv("OUTPUT_DIR", "/data")
TABLE = os.getenv("TABLE", "shipments")


def export_table():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    filepath = os.path.join(OUTPUT_DIR, f"{TABLE}_{ts}.csv")

    print(f"Connecting to {DB_HOST}:{DB_PORT}/{DB_NAME} as {DB_USER}")
    conn = psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )

    with conn, conn.cursor() as cur:
        cur.execute(f"SELECT * FROM {TABLE}")
        columns = [desc[0] for desc in cur.description]
        rows = cur.fetchall()

        print(f"Read {len(rows)} rows from {TABLE}")

        with open(filepath, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(columns)
            writer.writerows(rows)

    conn.close()

    size = os.path.getsize(filepath)
    print(f"Exported {len(rows)} rows to {filepath} ({size} bytes)")

    # Показать первые 3 строки для наглядности в логах
    print("--- preview ---")
    with open(filepath, "r", encoding="utf-8") as f:
        for i, line in enumerate(f):
            if i > 3:
                break
            print(line.rstrip())


if __name__ == "__main__":
    try:
        export_table()
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)