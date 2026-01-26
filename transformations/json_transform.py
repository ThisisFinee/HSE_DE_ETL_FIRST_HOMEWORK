from __future__ import annotations

import json
from pathlib import Path
from airflow.providers.postgres.hooks.postgres import PostgresHook

def flatten_json_dir_to_postgres(
    in_dir: str,
    postgres_conn_id: str = "postgres_default",
    table: str = "public.json_food_prefs",
    truncate: bool = True,
) -> int:
    in_path = Path(in_dir)
    pg = PostgresHook(postgres_conn_id=postgres_conn_id)

    pg.run(f"""
    CREATE TABLE IF NOT EXISTS {table} (
      name text,
      species text,
      food text,
      preference text
    );
    """)

    if truncate:
        pg.run(f"TRUNCATE TABLE {table};")

    rows = []
    for fp in sorted(in_path.glob("*.json")):
        data = json.loads(fp.read_text(encoding="utf-8"))
        for obj in data:
            name = obj.get("name")
            species = obj.get("species")
            foods = obj.get("foods") or {}
            for item in (foods.get("likes") or []):
                rows.append((name, species, item, "like"))
            for item in (foods.get("dislikes") or []):
                rows.append((name, species, item, "dislike"))

    if rows:
        pg.insert_rows(
            table=table,
            rows=rows,
            target_fields=["name", "species", "food", "preference"],
            commit_every=1000,
        )

    return len(rows)
