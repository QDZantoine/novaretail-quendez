"""Pipeline NovaRetail : ventes journalières par produit.

Étapes : ingestion -> RAW -> CLEANED -> CURATED -> exposition, avec
journalisation, contrôles qualité, rejets motivés, idempotence et
conservation du dernier résultat valide en cas d'incident.

Usage :
  python pipeline.py [--categories-url URL] [--reject-threshold 0.10] [--base-dir DIR]

Codes de sortie :
  0 : succès
  1 : échec technique (le dernier résultat valide est conservé)
  2 : succès avec alerte qualité (taux de rejet supérieur au seuil)
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import logging
import os
import re
import shutil
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Iterator

DEFAULT_CATEGORIES_URL = 'http://127.0.0.1:8000/categories.json'
DEFAULT_REJECT_THRESHOLD = 0.10
HTTP_TIMEOUT_S = 5
HTTP_ATTEMPTS = 3
HTTP_BACKOFF_S = 1.0

EXPECTED_ORDER_COLUMNS = ['ligne_id', 'date', 'produit_id', 'quantite', 'prix_unitaire_ht']
CURATED_COLUMNS = ['date', 'produit_id', 'nom_produit', 'categorie', 'quantite_totale', 'chiffre_affaires_ht']
REJECT_COLUMNS = ['source', 'source_ligne', 'motif', 'detail', *EXPECTED_ORDER_COLUMNS]
REF_REJECT_COLUMNS = ['source', 'motif', 'detail', 'enregistrement']
UNCATEGORIZED = 'Non catégorisé'

DATE_RE = re.compile(r'^\d{4}-\d{2}-\d{2}$')
INT_RE = re.compile(r'^[+-]?\d+$')
CENT = Decimal('0.01')


class TechnicalError(Exception):
  """Erreur bloquante : source indisponible, schéma inattendu, écriture impossible."""


@dataclass
class Config:
  base_dir: Path
  categories_url: str = DEFAULT_CATEGORIES_URL
  reject_threshold: float = DEFAULT_REJECT_THRESHOLD

  @property
  def sources_dir(self) -> Path:
    return self.base_dir / 'sources'

  def dir(self, name: str) -> Path:
    return self.base_dir / name


@dataclass
class RunContext:
  config: Config
  logger: logging.Logger
  run_id: str
  started_at: datetime
  steps: list[dict[str, Any]] = field(default_factory=list)
  metrics: dict[str, Any] = field(default_factory=dict)
  alerts: list[str] = field(default_factory=list)

  @contextmanager
  def step(self, name: str) -> Iterator[None]:
    self.logger.info('Étape %s : début', name)
    t0 = time.perf_counter()
    try:
      yield
    except Exception as exc:
      duration = round(time.perf_counter() - t0, 3)
      self.steps.append({'etape': name, 'statut': 'ECHEC', 'duree_s': duration, 'erreur': str(exc)})
      self.logger.error('Étape %s : échec après %.3f s (%s)', name, duration, exc)
      raise
    duration = round(time.perf_counter() - t0, 3)
    self.steps.append({'etape': name, 'statut': 'OK', 'duree_s': duration})
    self.logger.info('Étape %s : terminée en %.3f s', name, duration)


# ---------------------------------------------------------------------------
# 1. Ingestion
# ---------------------------------------------------------------------------

def read_orders_file(path: Path) -> bytes:
  try:
    return path.read_bytes()
  except OSError as exc:
    raise TechnicalError(f'commandes.csv illisible : {exc}') from exc


def read_products(path: Path) -> list[dict[str, Any]]:
  if not path.exists():
    raise TechnicalError(f'base produits introuvable : {path}')
  try:
    # Lecture seule : le pipeline ne modifie jamais une source.
    with sqlite3.connect(f'file:{path}?mode=ro', uri=True) as conn:
      conn.row_factory = sqlite3.Row
      rows = conn.execute('SELECT produit_id, nom_produit FROM produits ORDER BY produit_id').fetchall()
    conn.close()
  except sqlite3.Error as exc:
    raise TechnicalError(f'lecture SQLite impossible : {exc}') from exc
  return [dict(row) for row in rows]


def fetch_categories(url: str, logger: logging.Logger) -> bytes:
  last_error: Exception | None = None
  for attempt in range(1, HTTP_ATTEMPTS + 1):
    try:
      with urllib.request.urlopen(url, timeout=HTTP_TIMEOUT_S) as response:
        return response.read()
    except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
      last_error = exc
      logger.warning('API catégories : tentative %d/%d échouée (%s)', attempt, HTTP_ATTEMPTS, exc)
      if attempt < HTTP_ATTEMPTS:
        time.sleep(HTTP_BACKOFF_S * attempt)
  raise TechnicalError(f'API catégories indisponible ({url}) après {HTTP_ATTEMPTS} tentatives : {last_error}')


def parse_categories(payload: bytes) -> list[dict[str, Any]]:
  try:
    data = json.loads(payload.decode('utf-8'))
  except (UnicodeDecodeError, json.JSONDecodeError) as exc:
    raise TechnicalError(f'réponse de l\'API catégories non conforme (JSON invalide) : {exc}') from exc
  if not isinstance(data, list):
    raise TechnicalError('réponse de l\'API catégories non conforme : une liste est attendue')
  return data


# ---------------------------------------------------------------------------
# 2. RAW : conservation des sources avec provenance
# ---------------------------------------------------------------------------

def store_raw(ctx: RunContext, source: str, origin: str, payload: bytes, extension: str) -> dict[str, Any]:
  """Stocke la source telle que reçue, adressée par son empreinte SHA-256.

  Une source identique n'est stockée qu'une fois : relancer le pipeline ne
  duplique pas la couche RAW. Chaque récupération reste tracée dans les logs.
  """
  digest = hashlib.sha256(payload).hexdigest()
  target_dir = ctx.config.dir('raw') / source
  target_dir.mkdir(parents=True, exist_ok=True)
  data_path = target_dir / f'{digest[:12]}.{extension}'
  meta_path = target_dir / f'{digest[:12]}.meta.json'
  retrieved_at = datetime.now(timezone.utc).isoformat(timespec='seconds')

  if not data_path.exists():
    write_atomic_bytes(data_path, payload)
    meta = {
      'source': source,
      'origine': origin,
      'sha256': digest,
      'taille_octets': len(payload),
      'premiere_recuperation': retrieved_at,
      'run_id': ctx.run_id,
    }
    write_atomic_bytes(meta_path, (json.dumps(meta, ensure_ascii=False, indent=2) + '\n').encode('utf-8'))
    ctx.logger.info('RAW %s : nouvelle version stockée (%s)', source, data_path.name)
  else:
    ctx.logger.info('RAW %s : version déjà présente (%s), non dupliquée', source, data_path.name)

  return {'source': source, 'origine': origin, 'fichier': str(data_path.relative_to(ctx.config.base_dir)),
          'sha256': digest, 'recupere_le': retrieved_at}


# ---------------------------------------------------------------------------
# 3. CLEANED : normalisation, règles qualité, rejets motivés
# ---------------------------------------------------------------------------

def clean_products(ctx: RunContext, products: list[dict[str, Any]]) -> tuple[dict[str, str], list[dict[str, Any]]]:
  valid: dict[str, str] = {}
  rejects = []
  for record in products:
    pid = str(record.get('produit_id') or '').strip().upper()
    name = str(record.get('nom_produit') or '').strip()
    motif = None
    if not pid:
      motif, detail = 'ID_MANQUANT', 'produit_id vide'
    elif not name:
      motif, detail = 'NOM_MANQUANT', 'nom_produit vide'
    elif pid in valid:
      motif, detail = 'DOUBLON', f'produit_id {pid} déjà présent'
    if motif:
      rejects.append({'source': 'produits.db', 'motif': motif, 'detail': detail,
                      'enregistrement': json.dumps(record, ensure_ascii=False)})
    else:
      valid[pid] = name
  return valid, rejects


def clean_categories(ctx: RunContext, categories: list[Any], product_ids: set[str]) -> tuple[dict[str, str], list[dict[str, Any]]]:
  valid: dict[str, str] = {}
  rejects = []
  for record in categories:
    motif = None
    if not isinstance(record, dict):
      motif, detail = 'FORMAT_INVALIDE', 'objet JSON attendu'
    else:
      pid = str(record.get('produit_id') or '').strip().upper()
      cat = str(record.get('categorie') or '').strip()
      if not pid:
        motif, detail = 'ID_MANQUANT', 'produit_id vide'
      elif not cat:
        motif, detail = 'CATEGORIE_MANQUANTE', f'catégorie vide pour {pid}'
      elif pid not in product_ids:
        motif, detail = 'PRODUIT_INCONNU', f'{pid} absent du référentiel produits'
      elif pid in valid:
        motif, detail = 'DOUBLON', f'catégorie déjà définie pour {pid}'
    if motif:
      rejects.append({'source': 'categories.json', 'motif': motif, 'detail': detail,
                      'enregistrement': json.dumps(record, ensure_ascii=False)})
    else:
      valid[pid] = cat
  return valid, rejects


def check_order(row: dict[str, str], product_ids: set[str]) -> tuple[str, str] | None:
  """Retourne (motif, détail) si la ligne viole une règle, sinon None."""
  if not row['ligne_id']:
    return 'ID_MANQUANT', 'ligne_id vide'

  raw_date = row['date']
  if not DATE_RE.match(raw_date):
    return 'DATE_INVALIDE', f'format attendu AAAA-MM-JJ, reçu "{raw_date}"'
  try:
    datetime.strptime(raw_date, '%Y-%m-%d')
  except ValueError:
    return 'DATE_INVALIDE', f'date inexistante "{raw_date}"'

  if row['produit_id'] not in product_ids:
    return 'PRODUIT_INCONNU', f'"{row["produit_id"]}" absent du référentiel produits'

  raw_qty = row['quantite']
  if not INT_RE.match(raw_qty):
    return 'QUANTITE_INVALIDE', f'entier attendu, reçu "{raw_qty}"'
  if int(raw_qty) <= 0:
    return 'QUANTITE_NON_POSITIVE', f'quantité {int(raw_qty)} (strictement positive attendue)'

  raw_price = row['prix_unitaire_ht']
  if not raw_price:
    return 'PRIX_MANQUANT', 'prix_unitaire_ht vide'
  try:
    price = Decimal(raw_price)
  except InvalidOperation:
    return 'PRIX_INVALIDE', f'numérique attendu, reçu "{raw_price}"'
  if not price.is_finite():
    return 'PRIX_INVALIDE', f'numérique fini attendu, reçu "{raw_price}"'
  if price < 0:
    return 'PRIX_NEGATIF', f'prix {raw_price} (positif ou nul attendu)'

  return None


def clean_orders(ctx: RunContext, payload: bytes, product_ids: set[str]) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
  try:
    text = payload.decode('utf-8-sig')
  except UnicodeDecodeError as exc:
    raise TechnicalError(f'commandes.csv n\'est pas encodé en UTF-8 : {exc}') from exc

  reader = csv.DictReader(io.StringIO(text))
  header = [h.strip() for h in (reader.fieldnames or [])]
  if header != EXPECTED_ORDER_COLUMNS:
    raise TechnicalError(f'schéma de commandes.csv inattendu : {header} (attendu {EXPECTED_ORDER_COLUMNS})')

  cleaned: list[dict[str, Any]] = []
  rejects: list[dict[str, Any]] = []
  first_seen: dict[str, int] = {}
  received = 0

  for line_no, raw_row in enumerate(reader, start=2):
    received += 1
    # Normalisation : espaces superflus, identifiants en majuscules.
    row = {col: (raw_row.get(col) or '').strip() for col in EXPECTED_ORDER_COLUMNS}
    row['ligne_id'] = row['ligne_id'].upper()
    row['produit_id'] = row['produit_id'].upper()

    issue = check_order(row, product_ids)
    if issue is None and row['ligne_id'] in first_seen:
      issue = ('DOUBLON', f'ligne_id déjà retenu en ligne {first_seen[row["ligne_id"]]}')

    if issue:
      motif, detail = issue
      rejects.append({'source': 'commandes.csv', 'source_ligne': line_no,
                      'motif': motif, 'detail': detail, **row})
      continue

    first_seen[row['ligne_id']] = line_no
    cleaned.append({
      'ligne_id': row['ligne_id'],
      'date': row['date'],
      'produit_id': row['produit_id'],
      'quantite': int(row['quantite']),
      'prix_unitaire_ht': Decimal(row['prix_unitaire_ht']).quantize(CENT, ROUND_HALF_UP),
      'source_ligne': line_no,
    })

  return cleaned, rejects, received


# ---------------------------------------------------------------------------
# 4. CURATED : rapprochement et agrégation (une ligne par date et produit)
# ---------------------------------------------------------------------------

def curate(orders: list[dict[str, Any]], products: dict[str, str], categories: dict[str, str]) -> list[dict[str, Any]]:
  aggregates: dict[tuple[str, str], dict[str, Any]] = {}
  for order in orders:
    key = (order['date'], order['produit_id'])
    amount = (order['prix_unitaire_ht'] * order['quantite']).quantize(CENT, ROUND_HALF_UP)
    agg = aggregates.setdefault(key, {
      'date': order['date'],
      'produit_id': order['produit_id'],
      'nom_produit': products[order['produit_id']],
      'categorie': categories.get(order['produit_id'], UNCATEGORIZED),
      'quantite_totale': 0,
      'chiffre_affaires_ht': Decimal('0.00'),
    })
    agg['quantite_totale'] += order['quantite']
    agg['chiffre_affaires_ht'] += amount
  return [aggregates[key] for key in sorted(aggregates)]


# ---------------------------------------------------------------------------
# Écritures : préparation dans un répertoire temporaire, publication atomique
# ---------------------------------------------------------------------------

def write_atomic_bytes(path: Path, data: bytes) -> None:
  tmp = path.with_name(f'.{path.name}.tmp')
  tmp.write_bytes(data)
  os.replace(tmp, path)


def write_csv(path: Path, columns: list[str], rows: list[dict[str, Any]]) -> None:
  path.parent.mkdir(parents=True, exist_ok=True)
  with open(path, 'w', newline='', encoding='utf-8') as f:
    writer = csv.DictWriter(f, fieldnames=columns, extrasaction='ignore', lineterminator='\n')
    writer.writeheader()
    for row in rows:
      writer.writerow({k: (f'{v:.2f}' if isinstance(v, Decimal) else v) for k, v in row.items()})


def publish(ctx: RunContext, staging: Path) -> list[str]:
  """Remplace les sorties par la nouvelle version, fichier par fichier (os.replace).

  Les sorties sont réécrites intégralement à chaque exécution (remplacement,
  pas d'ajout) : c'est ce qui garantit l'idempotence. La couche CURATED est
  publiée en dernier pour n'exposer un résultat qu'une fois tout le reste en place.
  """
  published = []
  order = ['cleaned', 'rejects', 'curated']
  for layer in order:
    layer_dir = staging / layer
    if not layer_dir.exists():
      continue
    target_dir = ctx.config.dir(layer)
    target_dir.mkdir(parents=True, exist_ok=True)
    for file in sorted(layer_dir.iterdir()):
      os.replace(file, target_dir / file.name)
      published.append(f'{layer}/{file.name}')
  return published


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

def build_logger(config: Config, run_id: str) -> logging.Logger:
  config.dir('logs').mkdir(parents=True, exist_ok=True)
  logger = logging.getLogger(f'novaretail.{run_id}')
  logger.setLevel(logging.INFO)
  logger.propagate = False
  fmt = logging.Formatter(f'%(asctime)s | %(levelname)-7s | run={run_id} | %(message)s', '%Y-%m-%d %H:%M:%S')
  file_handler = logging.FileHandler(config.dir('logs') / 'pipeline.log', encoding='utf-8')
  file_handler.setFormatter(fmt)
  console = logging.StreamHandler(sys.stdout)
  console.setFormatter(fmt)
  logger.addHandler(file_handler)
  logger.addHandler(console)
  return logger


def close_logger(logger: logging.Logger) -> None:
  for handler in list(logger.handlers):
    handler.close()
    logger.removeHandler(handler)


def run_pipeline(config: Config) -> dict[str, Any]:
  started_at = datetime.now(timezone.utc)
  run_id = started_at.strftime('%Y%m%dT%H%M%S%fZ')
  logger = build_logger(config, run_id)
  ctx = RunContext(config=config, logger=logger, run_id=run_id, started_at=started_at)
  staging = config.base_dir / f'.staging_{run_id}'
  status = 'ECHEC'
  error = None
  t0 = time.perf_counter()
  logger.info('Démarrage du pipeline NovaRetail (seuil de rejet %.0f %%)', config.reject_threshold * 100)

  try:
    # 1. Ingestion : toutes les sources sont récupérées avant toute écriture.
    with ctx.step('ingestion'):
      orders_payload = read_orders_file(config.sources_dir / 'commandes.csv')
      products_raw = read_products(config.sources_dir / 'produits.db')
      categories_payload = fetch_categories(config.categories_url, logger)
      categories_raw = parse_categories(categories_payload)
      ctx.metrics['sources'] = {
        'commandes.csv': {'octets': len(orders_payload)},
        'produits.db': {'enregistrements': len(products_raw)},
        'categories.json': {'enregistrements': len(categories_raw)},
      }

    # 2. RAW
    with ctx.step('raw'):
      products_payload = (json.dumps(products_raw, ensure_ascii=False, indent=2) + '\n').encode('utf-8')
      # Origines en chemins relatifs : les traces ne dépendent pas de la machine d'exécution.
      ctx.metrics['raw'] = [
        store_raw(ctx, 'commandes', 'sources/commandes.csv', orders_payload, 'csv'),
        store_raw(ctx, 'produits', 'sqlite://sources/produits.db#produits', products_payload, 'json'),
        store_raw(ctx, 'categories', config.categories_url, categories_payload, 'json'),
      ]

    # 3. CLEANED
    with ctx.step('cleaned'):
      products, product_rejects = clean_products(ctx, products_raw)
      categories, category_rejects = clean_categories(ctx, categories_raw, set(products))
      orders, order_rejects, received = clean_orders(ctx, orders_payload, set(products))

      missing_cat = sorted(set(products) - set(categories))
      if missing_cat:
        logger.warning('Produits sans catégorie, classés "%s" : %s', UNCATEGORIZED, ', '.join(missing_cat))

      rate = len(order_rejects) / received if received else 0.0
      ctx.metrics['commandes'] = {
        'recues': received,
        'acceptees': len(orders),
        'rejetees': len(order_rejects),
        'taux_rejet': round(rate, 4),
        'rejets_par_motif': dict(sorted(Counter(r['motif'] for r in order_rejects).items())),
      }
      ctx.metrics['referentiels'] = {
        'produits_valides': len(products),
        'categories_valides': len(categories),
        'rejets_referentiels': len(product_rejects) + len(category_rejects),
      }
      logger.info('Commandes : %d reçues, %d acceptées, %d rejetées (%.1f %%) %s',
                  received, len(orders), len(order_rejects), rate * 100, ctx.metrics['commandes']['rejets_par_motif'])
      for r in order_rejects:
        logger.info('Rejet ligne %s (%s) : %s, %s', r['source_ligne'], r['ligne_id'] or '?', r['motif'], r['detail'])

      if rate > config.reject_threshold:
        alert = (f'ALERTE QUALITE : taux de rejet {rate * 100:.1f} % supérieur au seuil '
                 f'{config.reject_threshold * 100:.0f} % ({len(order_rejects)}/{received} lignes)')
        ctx.alerts.append(alert)
        logger.warning(alert)

      write_csv(staging / 'cleaned' / 'produits.csv', ['produit_id', 'nom_produit'],
                [{'produit_id': k, 'nom_produit': v} for k, v in sorted(products.items())])
      write_csv(staging / 'cleaned' / 'categories.csv', ['produit_id', 'categorie'],
                [{'produit_id': k, 'categorie': v} for k, v in sorted(categories.items())])
      write_csv(staging / 'cleaned' / 'commandes.csv',
                ['ligne_id', 'date', 'produit_id', 'quantite', 'prix_unitaire_ht', 'source_ligne'], orders)
      write_csv(staging / 'rejects' / 'commandes_rejets.csv', REJECT_COLUMNS, order_rejects)
      write_csv(staging / 'rejects' / 'referentiels_rejets.csv', REF_REJECT_COLUMNS, product_rejects + category_rejects)

    # 4. CURATED
    with ctx.step('curated'):
      daily = curate(orders, products, categories)
      total_qty = sum(r['quantite_totale'] for r in daily)
      total_ca = sum((r['chiffre_affaires_ht'] for r in daily), Decimal('0.00'))
      # Contrôle de cohérence : l'agrégat doit conserver les totaux de CLEANED.
      if total_qty != sum(o['quantite'] for o in orders):
        raise TechnicalError('incohérence : la quantité agrégée diffère de la quantité nettoyée')
      ctx.metrics['curated'] = {'lignes': len(daily), 'quantite_totale': total_qty, 'chiffre_affaires_ht': f'{total_ca:.2f}'}
      write_csv(staging / 'curated' / 'ventes_journalieres.csv', CURATED_COLUMNS, daily)

    # 5. Exposition : publication uniquement si toutes les étapes ont réussi.
    with ctx.step('exposition'):
      ctx.metrics['fichiers_publies'] = publish(ctx, staging)

    status = 'SUCCES_AVEC_ALERTE' if ctx.alerts else 'SUCCES'

  except TechnicalError as exc:
    error = str(exc)
    logger.error('Erreur technique : %s', error)
    logger.error('Aucune sortie modifiée : le dernier résultat valide est conservé.')
  except Exception as exc:  # erreur imprévue : on la trace sans rien publier
    error = f'{type(exc).__name__}: {exc}'
    logger.exception('Erreur inattendue : %s', error)
    logger.error('Aucune sortie modifiée : le dernier résultat valide est conservé.')
  finally:
    shutil.rmtree(staging, ignore_errors=True)

  # 6. Journalisation de l'exécution
  duration = round(time.perf_counter() - t0, 3)
  record = {
    'run_id': run_id,
    'debut': started_at.isoformat(timespec='seconds'),
    'fin': datetime.now(timezone.utc).isoformat(timespec='seconds'),
    'duree_s': duration,
    'statut': status,
    'erreur': error,
    'alertes': ctx.alerts,
    'etapes': ctx.steps,
    'metriques': ctx.metrics,
  }
  with open(config.dir('logs') / 'runs.jsonl', 'a', encoding='utf-8') as f:
    f.write(json.dumps(record, ensure_ascii=False) + '\n')

  if status != 'ECHEC':
    write_atomic_bytes(config.dir('curated') / '_dernier_succes.json',
                       (json.dumps({k: record[k] for k in ('run_id', 'fin', 'statut', 'metriques')},
                                   ensure_ascii=False, indent=2) + '\n').encode('utf-8'))

  logger.info('Fin du pipeline : statut %s en %.3f s', status, duration)
  close_logger(logger)
  return record


def parse_args(argv: list[str] | None = None) -> Config:
  parser = argparse.ArgumentParser(description='Pipeline NovaRetail : ventes journalières par produit.')
  parser.add_argument('--base-dir', type=Path, default=Path(__file__).resolve().parent,
                      help='racine du projet (défaut : dossier du script)')
  parser.add_argument('--categories-url', default=os.environ.get('NOVARETAIL_CATEGORIES_URL', DEFAULT_CATEGORIES_URL),
                      help=f'URL de l\'API catégories (défaut : {DEFAULT_CATEGORIES_URL})')
  parser.add_argument('--reject-threshold', type=float,
                      default=float(os.environ.get('NOVARETAIL_REJECT_THRESHOLD', DEFAULT_REJECT_THRESHOLD)),
                      help='seuil d\'alerte sur le taux de rejet, entre 0 et 1 (défaut : 0.10)')
  args = parser.parse_args(argv)
  if not 0 <= args.reject_threshold <= 1:
    parser.error('--reject-threshold doit être compris entre 0 et 1')
  return Config(base_dir=args.base_dir.resolve(), categories_url=args.categories_url,
                reject_threshold=args.reject_threshold)


def main(argv: list[str] | None = None) -> int:
  record = run_pipeline(parse_args(argv))
  return {'SUCCES': 0, 'ECHEC': 1, 'SUCCES_AVEC_ALERTE': 2}[record['statut']]


if __name__ == '__main__':
  sys.exit(main())
