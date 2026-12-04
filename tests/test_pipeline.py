"""Tests automatisés des cinq scénarios de l'atelier NovaRetail.

Chaque test travaille dans une copie isolée du projet (dossier temporaire) et
démarre son propre serveur HTTP local pour l'API catégories.

Lancement : python -m unittest discover -s tests -v
"""

import contextlib
import csv
import io
import hashlib
import http.server
import json
import shutil
import sqlite3
import sys
import tempfile
import threading
import unittest
from decimal import Decimal
from functools import partial
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_DIR))

import generate_sources  # noqa: E402
import pipeline  # noqa: E402


class QuietHandler(http.server.SimpleHTTPRequestHandler):
  def log_message(self, *args):
    pass


class CategoriesServer:
  """Serveur HTTP local servant le dossier sources/ sur un port libre."""

  def __init__(self, directory: Path):
    handler = partial(QuietHandler, directory=str(directory))
    self.httpd = http.server.ThreadingHTTPServer(('127.0.0.1', 0), handler)
    self.port = self.httpd.server_address[1]
    self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

  @property
  def url(self) -> str:
    return f'http://127.0.0.1:{self.port}/categories.json'

  def start(self) -> 'CategoriesServer':
    self.thread.start()
    return self

  def stop(self) -> None:
    self.httpd.shutdown()
    self.httpd.server_close()


def sha256(path: Path) -> str:
  return hashlib.sha256(path.read_bytes()).hexdigest()


def read_csv(path: Path) -> list[dict[str, str]]:
  with open(path, newline='', encoding='utf-8') as f:
    return list(csv.DictReader(f))


class PipelineTestCase(unittest.TestCase):
  def setUp(self):
    self.tmp = Path(tempfile.mkdtemp(prefix='novaretail_test_'))
    shutil.copytree(PROJECT_DIR / 'sources', self.tmp / 'sources')
    self.server = CategoriesServer(self.tmp / 'sources').start()
    pipeline.HTTP_BACKOFF_S = 0.05  # accélère les nouvelles tentatives en test

  def tearDown(self):
    try:
      self.server.stop()
    except Exception:
      pass
    shutil.rmtree(self.tmp, ignore_errors=True)

  def config(self, **kwargs) -> pipeline.Config:
    return pipeline.Config(base_dir=self.tmp, categories_url=kwargs.pop('url', self.server.url), **kwargs)

  def execute(self, config: pipeline.Config) -> dict:
    # Les logs restent écrits dans logs/ ; seule la sortie console est masquée.
    with contextlib.redirect_stdout(io.StringIO()):
      return pipeline.run_pipeline(config)

  def curated(self) -> Path:
    return self.tmp / 'curated' / 'ventes_journalieres.csv'

  def append_order(self, line: str) -> None:
    with open(self.tmp / 'sources' / 'commandes.csv', 'a', encoding='utf-8') as f:
      f.write(line + '\n')


class Test1ExecutionNormale(PipelineTestCase):
  def test_volumes_rejets_et_coherence(self):
    record = self.execute(self.config())
    self.assertIn(record['statut'], ('SUCCES', 'SUCCES_AVEC_ALERTE'))

    m = record['metriques']['commandes']
    self.assertEqual((m['recues'], m['acceptees'], m['rejetees']), (50, 40, 10))
    self.assertEqual(m['rejets_par_motif'], {
      'DATE_INVALIDE': 2, 'DOUBLON': 2, 'PRIX_MANQUANT': 2, 'PRODUIT_INCONNU': 2, 'QUANTITE_NON_POSITIVE': 2,
    })

    # Les doublons rejetés sont bien les secondes occurrences.
    rejets = read_csv(self.tmp / 'rejects' / 'commandes_rejets.csv')
    doublons = [r for r in rejets if r['motif'] == 'DOUBLON']
    self.assertEqual(sorted(r['ligne_id'] for r in doublons), ['L005', 'L018'])

    # Recalcul indépendant depuis la source, sur les 40 lignes valides (L001 à L040).
    with open(self.tmp / 'sources' / 'commandes.csv', newline='', encoding='utf-8') as f:
      valid, seen = [], set()
      for row in csv.DictReader(f):
        n = int(row['ligne_id'][1:])
        if n <= 40 and row['ligne_id'] not in seen:
          seen.add(row['ligne_id'])
          valid.append(row)
    expected_ca = sum(Decimal(r['prix_unitaire_ht']) * int(r['quantite']) for r in valid)
    expected_qty = sum(int(r['quantite']) for r in valid)

    rows = read_csv(self.curated())
    self.assertEqual(list(rows[0].keys()), pipeline.CURATED_COLUMNS)
    self.assertEqual(sum(int(r['quantite_totale']) for r in rows), expected_qty)
    self.assertEqual(sum(Decimal(r['chiffre_affaires_ht']) for r in rows), expected_ca)

    # Granularité : une seule ligne par couple (date, produit), toutes catégorisées.
    keys = [(r['date'], r['produit_id']) for r in rows]
    self.assertEqual(len(keys), len(set(keys)))
    self.assertTrue(all(r['categorie'] and r['nom_produit'] for r in rows))


class Test2NouvelleAnomalie(PipelineTestCase):
  def test_quantite_zero_rejetee(self):
    self.append_order('L049,2026-11-24,P003,0,39.00')
    record = self.execute(self.config())

    rejets = read_csv(self.tmp / 'rejects' / 'commandes_rejets.csv')
    l049 = [r for r in rejets if r['ligne_id'] == 'L049']
    self.assertEqual(len(l049), 1)
    self.assertEqual(l049[0]['motif'], 'QUANTITE_NON_POSITIVE')
    self.assertEqual(record['metriques']['commandes']['rejetees'], 11)

    cleaned_ids = {r['ligne_id'] for r in read_csv(self.tmp / 'cleaned' / 'commandes.csv')}
    self.assertNotIn('L049', cleaned_ids)


class Test3Idempotence(PipelineTestCase):
  def test_deux_executions_identiques(self):
    self.execute(self.config())
    outputs = ['curated/ventes_journalieres.csv', 'cleaned/commandes.csv', 'rejects/commandes_rejets.csv']
    first = {p: sha256(self.tmp / p) for p in outputs}
    raw_first = sorted(p.name for p in (self.tmp / 'raw').rglob('*') if p.is_file())

    self.execute(self.config())
    second = {p: sha256(self.tmp / p) for p in outputs}
    raw_second = sorted(p.name for p in (self.tmp / 'raw').rglob('*') if p.is_file())

    self.assertEqual(first, second)
    self.assertEqual(raw_first, raw_second)  # pas de duplication de la couche RAW
    keys = [(r['date'], r['produit_id']) for r in read_csv(self.curated())]
    self.assertEqual(len(keys), len(set(keys)))


class Test4IncidentEtReprise(PipelineTestCase):
  def test_serveur_arrete_puis_reprise(self):
    ok = self.execute(self.config())
    self.assertNotEqual(ok['statut'], 'ECHEC')
    last_valid = sha256(self.curated())

    url = self.server.url
    self.server.stop()
    failed = self.execute(self.config(url=url))
    self.assertEqual(failed['statut'], 'ECHEC')
    self.assertIn('API catégories indisponible', failed['erreur'])
    self.assertEqual(sha256(self.curated()), last_valid)  # dernier résultat valide conservé
    last_success = json.loads((self.tmp / 'curated' / '_dernier_succes.json').read_text(encoding='utf-8'))
    self.assertEqual(last_success['run_id'], ok['run_id'])

    log = (self.tmp / 'logs' / 'pipeline.log').read_text(encoding='utf-8')
    self.assertIn('Erreur technique', log)

    self.server = CategoriesServer(self.tmp / 'sources').start()
    resumed = self.execute(self.config())
    self.assertNotEqual(resumed['statut'], 'ECHEC')
    self.assertEqual(sha256(self.curated()), last_valid)

    runs = [json.loads(line) for line in (self.tmp / 'logs' / 'runs.jsonl').read_text(encoding='utf-8').splitlines()]
    self.assertEqual([r['statut'] != 'ECHEC' for r in runs], [True, False, True])


class Test5AlerteQualite(PipelineTestCase):
  def test_alerte_si_seuil_depasse(self):
    record = self.execute(self.config(reject_threshold=0.10))
    self.assertEqual(record['statut'], 'SUCCES_AVEC_ALERTE')
    self.assertTrue(record['alertes'][0].startswith('ALERTE QUALITE'))
    log = (self.tmp / 'logs' / 'pipeline.log').read_text(encoding='utf-8')
    self.assertIn('WARNING | run=', log)
    self.assertIn('ALERTE QUALITE', log)

  def test_pas_d_alerte_sous_le_seuil(self):
    record = self.execute(self.config(reject_threshold=0.25))
    self.assertEqual(record['statut'], 'SUCCES')
    self.assertEqual(record['alertes'], [])


class TestSources(unittest.TestCase):
  """Vérifie que les sources respectent le cahier des charges de l'atelier."""

  def test_coherence_des_sources(self):
    lines = generate_sources.build_orders()
    self.assertEqual(len(lines), 50)
    with sqlite3.connect(PROJECT_DIR / 'sources' / 'produits.db') as conn:
      ids = [r[0] for r in conn.execute('SELECT produit_id FROM produits ORDER BY produit_id')]
    conn.close()
    self.assertEqual(ids, [f'P{i:03d}' for i in range(1, 11)])
    cats = json.loads((PROJECT_DIR / 'sources' / 'categories.json').read_text(encoding='utf-8'))
    self.assertEqual(sorted(c['produit_id'] for c in cats), ids)


if __name__ == '__main__':
  unittest.main(verbosity=2)
