from __future__ import annotations

from pathlib import Path
import xml.etree.ElementTree as ET
from airflow.providers.postgres.hooks.postgres import PostgresHook

def _text(node):
    if node is None or node.text is None:
        return None
    return node.text.strip()

def flatten_xml_dir_to_postgres(
    in_dir: str,
    postgres_conn_id: str = "postgres_default",
    table: str = "public.xml_foods",
    truncate: bool = True,
) -> int:
    in_path = Path(in_dir)
    pg = PostgresHook(postgres_conn_id=postgres_conn_id)

    pg.run(f"""
    CREATE TABLE IF NOT EXISTS {table} (
      name text,
      mfr text,
      serving text,
      serving_units text,
      calories_total text,
      calories_fat text,
      total_fat text,
      saturated_fat text,
      cholesterol text,
      sodium text,
      carb text,
      fiber text,
      protein text,
      vit_a text,
      vit_c text,
      min_ca text,
      min_fe text
    );
    """)

    if truncate:
        pg.run(f"TRUNCATE TABLE {table};")

    rows = []
    for fp in sorted(in_path.glob("*.xml")):
        root = ET.parse(fp).getroot()
        for food in root.findall("./food"):
            serving = food.find("./serving")
            calories = food.find("./calories")
            vitamins = food.find("./vitamins")
            minerals = food.find("./minerals")

            rows.append((
                _text(food.find("./name")),
                _text(food.find("./mfr")),
                _text(serving),
                serving.attrib.get("units") if serving is not None else None,
                calories.attrib.get("total") if calories is not None else None,
                calories.attrib.get("fat") if calories is not None else None,
                _text(food.find("./total-fat")),
                _text(food.find("./saturated-fat")),
                _text(food.find("./cholesterol")),
                _text(food.find("./sodium")),
                _text(food.find("./carb")),
                _text(food.find("./fiber")),
                _text(food.find("./protein")),
                _text(vitamins.find("./a")) if vitamins is not None else None,
                _text(vitamins.find("./c")) if vitamins is not None else None,
                _text(minerals.find("./ca")) if minerals is not None else None,
                _text(minerals.find("./fe")) if minerals is not None else None,
            ))

    if rows:
        pg.insert_rows(
            table=table,
            rows=rows,
            target_fields=[
                "name","mfr","serving","serving_units","calories_total","calories_fat",
                "total_fat","saturated_fat","cholesterol","sodium","carb","fiber","protein",
                "vit_a","vit_c","min_ca","min_fe"
            ],
            commit_every=500,
        )

    return len(rows)
