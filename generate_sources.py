"""Génère les trois sources de l'atelier NovaRetail dans sources/.

- commandes.csv : 50 lignes (40 valides, 10 anomalies, une seule anomalie par ligne)
- produits.db : base SQLite, table produits (P001 à P010)
- categories.json : une catégorie par produit, servie ensuite en HTTP

La génération est déterministe (graine fixe) : relancer le script produit
exactement les mêmes fichiers.
"""

import csv
import json
import random
import sqlite3
from datetime import date, timedelta
from pathlib import Path

SOURCES_DIR = Path(__file__).resolve().parent / 'sources'
SEED = 2026

PRODUITS = [
  ('P001', 'Gourde isotherme 750 ml', 'Accessoires', '15.00'),
  ('P002', 'Tapis de yoga', 'Equipements', '29.90'),
  ('P003', 'Haltères 2 x 5 kg', 'Equipements', '39.00'),
  ('P004', 'T-shirt respirant', 'Textile', '19.90'),
  ('P005', 'Short de running', 'Textile', '24.50'),
  ('P006', 'Sac de sport 40 L', 'Accessoires', '34.90'),
  ('P007', 'Barre protéinée (lot de 12)', 'Nutrition', '18.00'),
  ('P008', 'Boisson isotonique (pack de 6)', 'Nutrition', '9.90'),
  ('P009', 'Corde à sauter', 'Equipements', '12.00'),
  ('P010', 'Chaussettes techniques', 'Textile', '8.50'),
]

CSV_HEADER = ['ligne_id', 'date', 'produit_id', 'quantite', 'prix_unitaire_ht']


def build_valid_lines(rng: random.Random) -> list[list[str]]:
  start = date(2026, 11, 20)
  lines = []
  for i in range(1, 41):
    produit_id, _, _, prix = rng.choice(PRODUITS)
    jour = start + timedelta(days=rng.randint(0, 6))
    lines.append([f'L{i:03d}', jour.isoformat(), produit_id, str(rng.randint(1, 5)), prix])
  return lines


def build_orders() -> list[list[str]]:
  rng = random.Random(SEED)
  lines = build_valid_lines(rng)

  # Anomalies : une seule règle violée par ligne, identifiants L041 à L048.
  anomalies = [
    ['L041', '2026-11-21', 'P002', '-1', '29.90'],   # quantité négative
    ['L042', '2026-11-24', 'P007', '-3', '18.00'],   # quantité négative
    ['L043', '2026-11-22', 'P011', '2', '14.00'],    # produit inexistant
    ['L044', '2026-11-25', 'P099', '1', '22.00'],    # produit inexistant
    ['L045', '2026-02-30', 'P001', '2', '15.00'],    # date invalide (30 février)
    ['L046', '2026-13-05', 'P004', '1', '19.90'],    # date invalide (mois 13)
    ['L047', '2026-11-23', 'P009', '3', ''],         # prix manquant
    ['L048', '2026-11-26', 'P010', '2', ''],         # prix manquant
  ]

  # Les anomalies sont réparties dans le fichier, pas regroupées à la fin.
  positions = [6, 11, 17, 22, 27, 31, 36, 40]
  for pos, line in zip(positions, anomalies):
    lines.insert(pos, line)

  # Doublons exacts de lignes valides, placés après leur original.
  for original_id in ('L005', 'L018'):
    original = next(line for line in lines if line[0] == original_id)
    idx = lines.index(original)
    lines.insert(idx + 4, list(original))

  return lines


def write_csv(lines: list[list[str]]) -> None:
  with open(SOURCES_DIR / 'commandes.csv', 'w', newline='', encoding='utf-8') as f:
    writer = csv.writer(f, lineterminator='\n')
    writer.writerow(CSV_HEADER)
    writer.writerows(lines)


def write_sqlite() -> None:
  db_path = SOURCES_DIR / 'produits.db'
  db_path.unlink(missing_ok=True)
  with sqlite3.connect(db_path) as conn:
    conn.execute('CREATE TABLE produits (produit_id TEXT PRIMARY KEY, nom_produit TEXT NOT NULL)')
    conn.executemany(
      'INSERT INTO produits (produit_id, nom_produit) VALUES (?, ?)',
      [(pid, nom) for pid, nom, _, _ in PRODUITS],
    )
  conn.close()


def write_categories() -> None:
  data = [{'produit_id': pid, 'categorie': cat} for pid, _, cat, _ in PRODUITS]
  with open(SOURCES_DIR / 'categories.json', 'w', encoding='utf-8') as f:
    json.dump(data, f, ensure_ascii=False, indent=2)
    f.write('\n')


def main() -> None:
  SOURCES_DIR.mkdir(exist_ok=True)
  lines = build_orders()
  assert len(lines) == 50, len(lines)
  write_csv(lines)
  write_sqlite()
  write_categories()
  print(f'Sources générées dans {SOURCES_DIR} : {len(lines)} lignes de commande, {len(PRODUITS)} produits.')


if __name__ == '__main__':
  main()
