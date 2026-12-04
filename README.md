# NovaRetail - Pipeline de ventes journalières

Atelier « Modélisation, architecture Data et pipelines industrialisés ».

NovaRetail veut un **tableau de suivi quotidien de ses ventes**. Pour chaque jour et chaque produit, il doit donner :

- le nom et la catégorie du produit ;
- la quantité totale vendue ;
- le chiffre d'affaires hors taxes.

Les données sont réparties dans trois sources de formats différents : un fichier CSV, une base SQLite et une API HTTP. Ce projet les collecte, les contrôle, les consolide et publie un fichier unique, `curated/ventes_journalieres.csv`. Le pipeline est rejouable sans créer de doublons, et chaque exécution est tracée.

---

## Sommaire

1. [Prérequis](#prérequis)
2. [Démarrage rapide](#démarrage-rapide)
3. [Organisation du projet](#organisation-du-projet)
4. [Architecture](#1-architecture)
5. [Sources de données](#2-sources-de-données)
6. [Couches RAW, CLEANED, CURATED](#3-couches-raw-cleaned-curated)
7. [Modèle de données et granularité](#4-modèle-de-données-et-granularité)
8. [Fonctionnement du pipeline, étape par étape](#5-fonctionnement-du-pipeline-étape-par-étape)
9. [Contrôles qualité](#6-contrôles-qualité)
10. [Gestion des erreurs et des rejets](#7-gestion-des-erreurs-et-des-rejets)
11. [Idempotence et reprise](#8-idempotence-et-reprise)
12. [Journalisation, métriques et alertes](#9-journalisation-métriques-et-alertes)
13. [Configuration et codes de sortie](#10-configuration-et-codes-de-sortie)
14. [Tests : procédure et résultats](#11-tests--procédure-et-résultats)
15. [Dépannage](#12-dépannage)
16. [Limites et évolutions](#13-limites-et-évolutions)

---

## Prérequis

- **Python 3.9 ou plus récent** (testé en 3.9.6).
- **Aucune dépendance à installer** : uniquement la bibliothèque standard (`csv`, `sqlite3`, `urllib`, `json`, `decimal`, `logging`, `unittest`, `http.server`).
- Le port local `8000` doit être libre, pour le serveur HTTP qui expose l'API catégories.

## Démarrage rapide

```bash
git clone https://github.com/QDZantoine/novaretail-quendez.git
cd novaretail-quendez

# 1. Générer les sources. La génération est déterministe : les mêmes fichiers à chaque fois.
python3 generate_sources.py

# 2. Exposer l'API catégories en HTTP, dans un terminal dédié, à laisser ouvert
python3 -m http.server 8000 --bind 127.0.0.1 --directory sources

# 3. Exécuter le pipeline, dans un autre terminal
python3 pipeline.py

# 4. Consulter le résultat
cat curated/ventes_journalieres.csv

# 5. Lancer les tests automatisés des 5 scénarios
python3 -m unittest discover -s tests -v
```

Sortie attendue de l'étape 3, en fin d'exécution :

```
... | WARNING | ... | ALERTE QUALITE : taux de rejet 20.0 % supérieur au seuil 10 % (10/50 lignes)
... | INFO    | ... | Fin du pipeline : statut SUCCES_AVEC_ALERTE en 0.030 s
```

L'alerte est normale : l'énoncé impose 10 anomalies sur 50 lignes, soit 20 % de rejets, au-dessus du seuil de 10 % (voir [test 5](#test-5--alerte-qualité)).

## Organisation du projet

```
novaretail/
  sources/                    Sources de l'atelier, créées par generate_sources.py
    commandes.csv             50 lignes de commande : 40 valides, 10 anomalies
    produits.db               Base SQLite, table produits (P001 à P010)
    categories.json           Catégories, servies en HTTP par un serveur local
  raw/                        Copies brutes des sources, une version par empreinte SHA-256
    commandes/  produits/  categories/
  cleaned/                    Données contrôlées et normalisées
    commandes.csv  produits.csv  categories.csv
  curated/                    Résultat métier exposé
    ventes_journalieres.csv   Livrable : une ligne par jour et par produit
    _dernier_succes.json      Référence du dernier résultat valide
  rejects/                    Lignes rejetées, avec leur provenance et leur motif
    commandes_rejets.csv  referentiels_rejets.csv
  logs/
    pipeline.log              Journal texte lisible
    runs.jsonl                Une ligne JSON par exécution (métriques)
  tests/test_pipeline.py      Tests automatisés des 5 scénarios
  generate_sources.py         Génération des trois sources
  pipeline.py                 Le pipeline
  README.md
```

Les dossiers `raw/`, `cleaned/`, `curated/`, `rejects/` et `logs/` sont versionnés volontairement : ils montrent le résultat des exécutions réalisées pendant l'atelier.

---

## 1. Architecture

```mermaid
flowchart LR
  subgraph SRC[Sources]
    CSV[commandes.csv<br/>fichier]
    DB[(produits.db<br/>SQLite)]
    API[categories.json<br/>API HTTP]
  end

  subgraph ING[1. Ingestion]
    I1[Lecture fichier]
    I2[Requête SQL<br/>lecture seule]
    I3[GET HTTP<br/>timeout 5 s, 3 tentatives]
  end

  subgraph RAW[2. RAW]
    R[raw/source/sha12.ext<br/>+ .meta.json provenance]
  end

  subgraph CLN[3. CLEANED]
    C[cleaned/commandes.csv<br/>cleaned/produits.csv<br/>cleaned/categories.csv]
    REJ[rejects/<br/>commandes_rejets.csv<br/>referentiels_rejets.csv]
  end

  subgraph CUR[4. CURATED]
    K[Rapprochement<br/>commandes x produits x catégories<br/>montant HT, agrégation date x produit]
  end

  subgraph EXP[5. Exposition]
    OUT[curated/ventes_journalieres.csv]
    DASH[Tableau de bord<br/>tableur, BI]
  end

  CSV --> I1 --> R
  DB --> I2 --> R
  API --> I3 --> R
  R --> C
  R -. lignes non conformes .-> REJ
  C --> K --> OUT --> DASH

  LOG[[6. Journalisation<br/>logs/pipeline.log<br/>logs/runs.jsonl<br/>métriques, alertes]]
  ING -.-> LOG
  CLN -.-> LOG
  CUR -.-> LOG
```

### Choix d'architecture

| Choix | Justification |
|---|---|
| **Traitement batch quotidien** | Le besoin est un suivi par jour. Un traitement planifié, par exemple chaque nuit, suffit : le temps réel n'apporterait rien. |
| **ETL en Python** | Les transformations sont faites en Python avant l'écriture des fichiers cibles. La bibliothèque standard couvre les trois sources sans dépendance. |
| **Stockage fichiers en trois couches** | Simple, lisible, versionnable. Pour un volume plus important ou plusieurs consommateurs, CURATED serait chargé dans une base analytique (PostgreSQL, MariaDB) sans changer la logique. |
| **Ingestion complète avant toute écriture** | Si une source manque, le pipeline s'arrête avant d'avoir modifié quoi que ce soit. |
| **Préparation dans un dossier temporaire, publication en fin de traitement** | Les sorties sont écrites dans `.staging_<run_id>/`, puis déplacées par `os.replace` (remplacement atomique, fichier par fichier). CURATED est publié en dernier. Un consommateur ne voit jamais un résultat à moitié écrit. |

---

## 2. Sources de données

Les trois sources sont créées par `generate_sources.py`. Le script utilise une graine aléatoire fixe : il produit toujours exactement les mêmes fichiers.

### Source 1 : `sources/commandes.csv`

Format : `ligne_id,date,produit_id,quantite,prix_unitaire_ht`

```csv
ligne_id,date,produit_id,quantite,prix_unitaire_ht
L001,2026-11-22,P002,5,29.90
L002,2026-11-25,P009,1,12.00
...
```

**50 lignes** : 40 valides (`L001` à `L040`, du 20 au 26 novembre 2026) et **10 anomalies**. Chaque anomalie ne viole qu'une seule règle. Elles sont réparties dans le fichier :

| Ligne du fichier | `ligne_id` | Anomalie | Valeur fautive |
|---|---|---|---|
| 8 | L041 | Quantité négative | `-1` |
| 10 | L005 | Doublon exact de la ligne 6 | ligne identique |
| 14 | L042 | Quantité négative | `-3` |
| 20 | L043 | Produit inexistant | `P011` |
| 25 | L044 | Produit inexistant | `P099` |
| 27 | L018 | Doublon exact de la ligne 23 | ligne identique |
| 31 | L045 | Date invalide | `2026-02-30` (30 février) |
| 35 | L046 | Date invalide | `2026-13-05` (mois 13) |
| 40 | L047 | Prix unitaire manquant | vide |
| 44 | L048 | Prix unitaire manquant | vide |

Le numéro de ligne compte l'en-tête, qui est la ligne 1. Chaque original est placé avant son doublon, comme le demande l'énoncé.

### Source 2 : `sources/produits.db`

Base SQLite contenant une table :

```sql
CREATE TABLE produits (
  produit_id  TEXT PRIMARY KEY,
  nom_produit TEXT NOT NULL
);
```

10 produits, de `P001` à `P010` (gourde, tapis de yoga, haltères, textile, nutrition...).

### Source 3 : `sources/categories.json`

```json
[
  {"produit_id": "P001", "categorie": "Accessoires"},
  {"produit_id": "P002", "categorie": "Equipements"},
  ...
]
```

Une catégorie pour chacun des 10 produits : Accessoires, Equipements, Textile ou Nutrition. Le fichier est servi en HTTP par `python3 -m http.server` et le pipeline l'interroge à l'adresse `http://127.0.0.1:8000/categories.json`.

### Cohérence des identifiants

Les 10 `produit_id` de la base SQLite et de l'API sont identiques. Dans le CSV, seuls `P011` et `P099` sont absents du référentiel, et ils le sont volontairement. Ce point est vérifié par le test `TestSources`.

---

## 3. Couches RAW, CLEANED, CURATED

| Couche | Contenu | Rôle |
|---|---|---|
| **RAW** | `raw/commandes/<sha12>.csv`, `raw/produits/<sha12>.json` (export de la table SQLite), `raw/categories/<sha12>.json`. Chacun est accompagné d'un `.meta.json`. | Garder la donnée **telle que reçue**, pour l'audit et le retraitement. On peut toujours rejouer le pipeline sur une version passée. |
| **CLEANED** | `cleaned/commandes.csv`, `cleaned/produits.csv`, `cleaned/categories.csv`. Les rejets vont dans `rejects/`. | Données **conformes aux règles qualité**, typées et normalisées. Les lignes non conformes sont isolées avec leur motif. |
| **CURATED** | `curated/ventes_journalieres.csv` et `curated/_dernier_succes.json` | Données **prêtes pour le besoin métier** : une ligne par jour et par produit, enrichie du nom et de la catégorie. |

### Exemple de provenance RAW (`raw/commandes/ac7625813d3f.meta.json`)

```json
{
  "source": "commandes",
  "origine": "sources/commandes.csv",
  "sha256": "ac7625813d3f61ef69d7af9fb6b5b95afb425033aa7e9eee1902ffc7d624e26b",
  "taille_octets": 1483,
  "premiere_recuperation": "2026-12-04T10:17:57+00:00",
  "run_id": "20261204T101757859823Z"
}
```

Le nom du fichier est formé des 12 premiers caractères de l'empreinte SHA-256 du contenu. Une source inchangée n'est donc stockée qu'une fois. Une source modifiée, comme au test 2, donne un nouveau fichier à côté de l'ancien. Chaque récupération, même sans nouvelle version, reste datée dans `logs/runs.jsonl`.

### Exemple CLEANED (`cleaned/commandes.csv`)

```csv
ligne_id,date,produit_id,quantite,prix_unitaire_ht,source_ligne
L001,2026-11-22,P002,5,29.90,2
L002,2026-11-25,P009,1,12.00,3
```

La colonne `source_ligne` garde le numéro de ligne du fichier d'origine, pour remonter de CLEANED à la source.

### Exemple CURATED (`curated/ventes_journalieres.csv`)

```csv
date,produit_id,nom_produit,categorie,quantite_totale,chiffre_affaires_ht
2026-11-20,P005,Short de running,Textile,4,98.00
2026-11-20,P008,Boisson isotonique (pack de 6),Nutrition,4,39.60
```

---

## 4. Modèle de données et granularité

### Modèle conceptuel

Un **produit** appartient à une **catégorie**. Une **ligne de commande** porte sur un produit, à une date, pour une quantité et un prix unitaire HT.

### Modèle logique (couche CLEANED)

```mermaid
erDiagram
  CATEGORIE ||--o{ PRODUIT : classe
  PRODUIT ||--o{ LIGNE_COMMANDE : "est vendu dans"

  CATEGORIE {
    TEXT categorie PK "ex. Accessoires"
  }
  PRODUIT {
    TEXT produit_id PK "P001 à P010"
    TEXT nom_produit "obligatoire"
    TEXT categorie FK "issue de l'API"
  }
  LIGNE_COMMANDE {
    TEXT ligne_id PK "unique, non vide"
    DATE date "AAAA-MM-JJ, date réelle"
    TEXT produit_id FK "présent dans PRODUIT"
    INTEGER quantite "strictement positive"
    DECIMAL prix_unitaire_ht "2 décimales, positif ou nul"
  }
```

| Entité | Source | Identifiant | Relations |
|---|---|---|---|
| Produit | SQLite | `produit_id` (clé primaire) | 1 produit a 1 catégorie ; 1 produit apparaît dans 0..n lignes de commande |
| Catégorie | API HTTP | libellé `categorie` | 1 catégorie regroupe 1..n produits |
| Ligne de commande | CSV | `ligne_id` | n lignes pour 1 produit, via `produit_id` |

La source ne contient ni identifiant de commande ni client : le modèle s'arrête au niveau de la ligne de commande.

### Modèle analytique (couche CURATED)

Schéma en étoile minimal :

- **Fait** : la vente, avec les mesures `quantite` et `montant_ht = quantite x prix_unitaire_ht`.
- **Dimensions** : date, produit (avec son nom), catégorie.

### Granularité

| Couche | Granularité | Clé |
|---|---|---|
| CLEANED | une ligne par ligne de commande | `ligne_id` |
| **CURATED** | **une ligne par couple (date, produit)** | `(date, produit_id)`, unicité vérifiée par les tests |

Colonnes exposées : `date, produit_id, nom_produit, categorie, quantite_totale, chiffre_affaires_ht`.

Cette granularité couvre les analyses par jour, par produit et par catégorie. Elle ne permet plus l'analyse par commande ni le calcul du panier moyen : pour cela, il faut repartir de CLEANED.

---

## 5. Fonctionnement du pipeline, étape par étape

`pipeline.py` enchaîne six étapes. Chaque étape est chronométrée et journalisée, de son début à sa fin ou à son échec.

### Étape 1 - Ingestion

| Source | Méthode | Protection |
|---|---|---|
| `commandes.csv` | lecture du fichier en octets | fichier illisible : erreur technique |
| `produits.db` | `SELECT produit_id, nom_produit FROM produits`, connexion en **lecture seule** (`mode=ro`) | base absente ou illisible : erreur technique. Le pipeline ne modifie jamais une source. |
| `categories.json` | `GET` HTTP, timeout de 5 s, **3 tentatives** espacées de 1 s puis 2 s | API injoignable après 3 essais, ou JSON invalide : erreur technique |

Les trois sources sont lues **avant toute écriture**.

### Étape 2 - RAW

Chaque source est stockée telle quelle dans `raw/<source>/`, avec son empreinte SHA-256 et sa provenance (voir [section 3](#3-couches-raw-cleaned-curated)). La table SQLite est exportée en JSON pour être archivable.

### Étape 3 - CLEANED

- **Normalisation** : suppression des espaces superflus, identifiants en majuscules, prix convertis en `Decimal` et arrondis à 2 décimales. Les montants ne passent jamais par des flottants, ce qui évite les erreurs d'arrondi.
- **Contrôle du schéma** : l'en-tête CSV doit être exactement celui attendu. Sinon, le pipeline s'arrête.
- **Règles qualité**, appliquées ligne par ligne (voir [section 6](#6-contrôles-qualité)). Les lignes non conformes vont dans `rejects/` avec leur motif.
- **Doublons** : la première occurrence valide d'un `ligne_id` est conservée, les suivantes sont rejetées.
- **Référentiels** : produits et catégories sont aussi contrôlés (identifiant, nom, doublon, catégorie orpheline).
- **Taux de rejet** calculé et comparé au seuil d'alerte.

### Étape 4 - CURATED

- **Rapprochement** des lignes valides avec le nom du produit (SQLite) et sa catégorie (API). Un produit sans catégorie est classé `Non catégorisé` et signalé dans les logs.
- **Calcul** du montant HT de chaque ligne : `quantite x prix_unitaire_ht`, arrondi au centime.
- **Agrégation** par `(date, produit_id)` : somme des quantités et des montants.
- **Contrôle de cohérence** : la quantité totale agrégée doit être égale à la quantité totale de CLEANED. Sinon, le pipeline s'arrête sans rien publier.
- Tri par date puis par produit, pour un fichier stable d'une exécution à l'autre.

### Étape 5 - Exposition

Publication des fichiers préparés : CLEANED, puis rejets, puis CURATED en dernier. Le dossier temporaire est ensuite supprimé, y compris en cas d'échec.

### Étape 6 - Journalisation

À la fin de chaque exécution, réussie ou non :

- une ligne est ajoutée à `logs/runs.jsonl` ;
- en cas de succès, `curated/_dernier_succes.json` est mis à jour ;
- le statut final est écrit dans `logs/pipeline.log` et à l'écran.

---

## 6. Contrôles qualité

### Lignes de commande

Les règles sont appliquées dans cet ordre. **La première règle violée donne le motif du rejet.**

| # | Règle | Motif de rejet |
|---|---|---|
| 0 | En-tête CSV conforme au schéma attendu | erreur technique (arrêt du pipeline) |
| 1 | `ligne_id` non vide | `ID_MANQUANT` |
| 2 | Date au format `AAAA-MM-JJ` **et** date réelle (le 30 février est refusé) | `DATE_INVALIDE` |
| 3 | `produit_id` présent dans le référentiel SQLite | `PRODUIT_INCONNU` |
| 4 | Quantité entière | `QUANTITE_INVALIDE` |
| 5 | Quantité strictement positive (0 est refusé) | `QUANTITE_NON_POSITIVE` |
| 6 | Prix présent | `PRIX_MANQUANT` |
| 7 | Prix numérique fini (ni `NaN` ni `Infinity`) | `PRIX_INVALIDE` |
| 8 | Prix positif ou nul | `PRIX_NEGATIF` |
| 9 | `ligne_id` unique : la première occurrence valide est conservée, les suivantes rejetées | `DOUBLON` |

Le contrôle des doublons passe en dernier, volontairement : une ligne invalide ne « réserve » pas son identifiant. Si une première occurrence est invalide et la seconde valide, la seconde est conservée.

### Référentiels

| Source | Règle | Motif |
|---|---|---|
| `produits.db` | identifiant non vide | `ID_MANQUANT` |
| `produits.db` | nom non vide | `NOM_MANQUANT` |
| `produits.db` | identifiant unique | `DOUBLON` |
| `categories.json` | enregistrement au format objet JSON | `FORMAT_INVALIDE` |
| `categories.json` | identifiant non vide | `ID_MANQUANT` |
| `categories.json` | catégorie non vide | `CATEGORIE_MANQUANTE` |
| `categories.json` | produit présent dans `produits.db` | `PRODUIT_INCONNU` |
| `categories.json` | une seule catégorie par produit | `DOUBLON` |

Les rejets de référentiel vont dans `rejects/referentiels_rejets.csv`. Il est vide sur les données de l'atelier, qui sont cohérentes.

### Contrôles globaux

- **Taux de rejet** comparé au seuil de 10 % : alerte qualité au-delà.
- **Cohérence CURATED / CLEANED** sur la quantité totale : arrêt en cas d'écart.

---

## 7. Gestion des erreurs et des rejets

Le pipeline distingue deux familles d'erreurs, traitées différemment :

| Type | Exemples | Traitement |
|---|---|---|
| **Erreur de données** | quantité négative, date inexistante, produit inconnu, doublon | La ligne est **isolée** dans `rejects/`, avec sa provenance, son motif et ses valeurs d'origine. **Le traitement continue** avec les lignes valides. |
| **Erreur technique** | API injoignable, base absente, CSV illisible ou de schéma inattendu, incohérence d'agrégat | **L'exécution s'arrête** avec le statut `ECHEC` (code 1). **Aucune sortie n'est modifiée** : le dernier résultat valide reste en place. |

### Fichier de rejets (`rejects/commandes_rejets.csv`)

```csv
source,source_ligne,motif,detail,ligne_id,date,produit_id,quantite,prix_unitaire_ht
commandes.csv,8,QUANTITE_NON_POSITIVE,quantité -1 (strictement positive attendue),L041,2026-11-21,P002,-1,29.90
commandes.csv,10,DOUBLON,ligne_id déjà retenu en ligne 6,L005,2026-11-26,P009,4,12.00
commandes.csv,20,PRODUIT_INCONNU,"""P011"" absent du référentiel produits",L043,2026-11-22,P011,2,14.00
commandes.csv,31,DATE_INVALIDE,"date inexistante ""2026-02-30""",L045,2026-02-30,P001,2,15.00
commandes.csv,40,PRIX_MANQUANT,prix_unitaire_ht vide,L047,2026-11-23,P009,3,
...
```

Chaque rejet indique :

- **où** : `source` et `source_ligne` ;
- **pourquoi** : `motif`, code stable exploitable par un outil, et `detail`, phrase lisible ;
- **quoi** : la ligne d'origine complète, pour la corriger à la source.

Aucune anomalie n'est ignorée en silence : chaque rejet est écrit à la fois dans le fichier de rejets et dans `logs/pipeline.log`.

---

## 8. Idempotence et reprise

**Idempotence** : exécuter le pipeline plusieurs fois sur les mêmes sources donne exactement le même état.

- Les sorties CLEANED, CURATED et rejets sont **remplacées intégralement** à chaque exécution, jamais complétées par ajout.
- La couche RAW est **adressée par contenu** (SHA-256) : relancer avec les mêmes sources ne crée aucun fichier.
- Les sorties ne contiennent **aucune information propre à l'exécution**, ni horodatage ni identifiant de run. Deux exécutions donnent des fichiers **identiques octet par octet**.
- Le tri explicite par `(date, produit_id)` garantit un ordre stable.

**Reprise après incident** :

- En cas d'échec technique, rien n'est publié. Le dernier résultat valide reste en place, et `curated/_dernier_succes.json` indique de quelle exécution il provient.
- Pour reprendre, il suffit de **corriger la cause et de relancer** `python3 pipeline.py`. Comme le pipeline recalcule tout, il n'y a ni état intermédiaire à nettoyer ni étape à rejouer à la main.
- L'API est interrogée trois fois avant de déclarer l'échec, ce qui absorbe les coupures réseau brèves.

---

## 9. Journalisation, métriques et alertes

### `logs/pipeline.log` : journal lisible

Chaque ligne porte l'horodatage, le niveau et l'identifiant du run. Extrait d'une exécution normale :

```
2026-12-04 11:17:57 | INFO    | run=20261204T101757859823Z | Démarrage du pipeline NovaRetail (seuil de rejet 10 %)
2026-12-04 11:17:57 | INFO    | run=20261204T101757859823Z | Étape ingestion : terminée en 0.023 s
2026-12-04 11:17:57 | INFO    | run=20261204T101757859823Z | RAW commandes : nouvelle version stockée (ac7625813d3f.csv)
2026-12-04 11:17:57 | INFO    | run=20261204T101757859823Z | Commandes : 50 reçues, 40 acceptées, 10 rejetées (20.0 %) {'DATE_INVALIDE': 2, 'DOUBLON': 2, ...}
2026-12-04 11:17:57 | INFO    | run=20261204T101757859823Z | Rejet ligne 8 (L041) : QUANTITE_NON_POSITIVE, quantité -1 (strictement positive attendue)
2026-12-04 11:17:57 | WARNING | run=20261204T101757859823Z | ALERTE QUALITE : taux de rejet 20.0 % supérieur au seuil 10 % (10/50 lignes)
2026-12-04 11:17:57 | INFO    | run=20261204T101757859823Z | Fin du pipeline : statut SUCCES_AVEC_ALERTE en 0.030 s
```

### `logs/runs.jsonl` : une ligne JSON par exécution

Ce format est facile à charger dans un outil de supervision (Grafana via Loki, Elastic...) ou un tableur. Exemple, mis en forme :

```json
{
  "run_id": "20261204T102815099399Z",
  "debut": "2026-12-04T10:28:15+00:00",
  "fin": "2026-12-04T10:28:15+00:00",
  "duree_s": 0.011,
  "statut": "SUCCES_AVEC_ALERTE",
  "erreur": null,
  "alertes": ["ALERTE QUALITE : taux de rejet 20.0 % supérieur au seuil 10 % (10/50 lignes)"],
  "etapes": [
    {"etape": "ingestion", "statut": "OK", "duree_s": 0.007},
    {"etape": "raw", "statut": "OK", "duree_s": 0.0},
    {"etape": "cleaned", "statut": "OK", "duree_s": 0.002},
    {"etape": "curated", "statut": "OK", "duree_s": 0.0},
    {"etape": "exposition", "statut": "OK", "duree_s": 0.001}
  ],
  "metriques": {
    "sources": {"commandes.csv": {"octets": 1483}, "produits.db": {"enregistrements": 10}, "categories.json": {"enregistrements": 10}},
    "raw": ["... provenance et empreinte de chaque source ..."],
    "commandes": {
      "recues": 50, "acceptees": 40, "rejetees": 10, "taux_rejet": 0.2,
      "rejets_par_motif": {"DATE_INVALIDE": 2, "DOUBLON": 2, "PRIX_MANQUANT": 2, "PRODUIT_INCONNU": 2, "QUANTITE_NON_POSITIVE": 2}
    },
    "referentiels": {"produits_valides": 10, "categories_valides": 10, "rejets_referentiels": 0},
    "curated": {"lignes": 29, "quantite_totale": 142, "chiffre_affaires_ht": "2855.80"},
    "fichiers_publies": ["cleaned/categories.csv", "...", "curated/ventes_journalieres.csv"]
  }
}
```

### Alerte qualité

Si le taux de rejet (lignes rejetées / lignes reçues) **dépasse le seuil**, fixé à 10 % par défaut :

- une ligne `WARNING ... ALERTE QUALITE` est écrite dans les logs ;
- l'alerte est ajoutée au champ `alertes` de `runs.jsonl` ;
- le statut devient `SUCCES_AVEC_ALERTE` et le **code de sortie vaut 2**, ce qui permet à un ordonnanceur (cron, Jenkins, Airflow) de notifier.

Le résultat est quand même publié : les lignes valides restent exploitables, et l'alerte signale qu'il faut examiner les rejets.

---

## 10. Configuration et codes de sortie

### Options

| Option | Variable d'environnement | Défaut | Rôle |
|---|---|---|---|
| `--categories-url URL` | `NOVARETAIL_CATEGORIES_URL` | `http://127.0.0.1:8000/categories.json` | Adresse de l'API catégories |
| `--reject-threshold X` | `NOVARETAIL_REJECT_THRESHOLD` | `0.10` | Seuil d'alerte, entre 0 et 1 |
| `--base-dir DIR` | - | dossier du script | Racine du projet (utilisée par les tests) |

Exemples :

```bash
python3 pipeline.py --reject-threshold 0.25
NOVARETAIL_CATEGORIES_URL=http://127.0.0.1:9000/categories.json python3 pipeline.py
```

### Codes de sortie

| Code | Statut | Signification |
|---|---|---|
| `0` | `SUCCES` | Résultat publié, taux de rejet sous le seuil |
| `2` | `SUCCES_AVEC_ALERTE` | Résultat publié, taux de rejet au-dessus du seuil |
| `1` | `ECHEC` | Erreur technique : aucune sortie modifiée, dernier résultat valide conservé |

```bash
python3 pipeline.py; echo "code de sortie : $?"
```

---

## 11. Tests : procédure et résultats

Les cinq scénarios de l'énoncé ont été vérifiés de deux façons :

- **automatiquement**, avec `python3 -m unittest discover -s tests -v`. Chaque test s'exécute dans une **copie isolée** du projet (dossier temporaire), avec son propre serveur HTTP sur un port libre : le projet n'est jamais modifié. **Résultat : 7 tests, tous réussis.**
- **manuellement**, sur ce projet avec le serveur HTTP réel. L'historique est dans `logs/` (voir [historique](#historique-des-exécutions)).

```
test_coherence_des_sources (test_pipeline.TestSources) ... ok
test_volumes_rejets_et_coherence (test_pipeline.Test1ExecutionNormale) ... ok
test_quantite_zero_rejetee (test_pipeline.Test2NouvelleAnomalie) ... ok
test_deux_executions_identiques (test_pipeline.Test3Idempotence) ... ok
test_serveur_arrete_puis_reprise (test_pipeline.Test4IncidentEtReprise) ... ok
test_alerte_si_seuil_depasse (test_pipeline.Test5AlerteQualite) ... ok
test_pas_d_alerte_sous_le_seuil (test_pipeline.Test5AlerteQualite) ... ok

Ran 7 tests in 3.753s
OK
```

### Test 1 : exécution normale

**Procédure** : `python3 generate_sources.py`, serveur HTTP démarré, puis `python3 pipeline.py`.

| Indicateur | Attendu | Obtenu |
|---|---|---|
| Lignes reçues | 50 | 50 |
| Lignes acceptées | 40 | 40 |
| Lignes rejetées | 10 | 10, soit 2 par motif : `DOUBLON`, `QUANTITE_NON_POSITIVE`, `PRODUIT_INCONNU`, `DATE_INVALIDE`, `PRIX_MANQUANT` |
| Doublons | originaux conservés | L005 (ligne 10) et L018 (ligne 27) rejetés ; originaux des lignes 6 et 23 conservés |
| Lignes CURATED | - | 29 couples (date, produit), du 20/11/2026 au 26/11/2026 |
| Quantité totale | - | 142 |
| Chiffre d'affaires HT total | - | 2 855,80 |
| Statut | - | `SUCCES_AVEC_ALERTE` (voir test 5) |

**Cohérence** : le test automatisé recalcule la quantité et le chiffre d'affaires directement depuis `sources/commandes.csv`, sur les 40 lignes valides, et retrouve les mêmes totaux que CURATED. Chaque ligne CURATED a un nom et une catégorie, et la clé (date, produit) est unique.

### Test 2 : nouvelle anomalie (quantité égale à zéro)

**Procédure** :

```bash
echo 'L049,2026-11-24,P003,0,39.00' >> sources/commandes.csv
python3 pipeline.py
grep L049 rejects/commandes_rejets.csv       # présente
grep L049 cleaned/commandes.csv              # absente
python3 generate_sources.py                  # retour à l'état de référence
```

**Résultat** :

- 51 lignes reçues, 40 acceptées, 11 rejetées.
- L049 rejetée en ligne 52 avec le motif `QUANTITE_NON_POSITIVE` (« quantité 0 »).
- L049 absente de `cleaned/commandes.csv`. Aucune ligne (2026-11-24, P003) dans CURATED. Totaux inchangés : 142 et 2 855,80.
- La nouvelle version de `commandes.csv` a été stockée en RAW (`raw/commandes/f701b3f436d3.csv`), à côté de la version de référence (`ac7625813d3f.csv`).

### Test 3 : idempotence

**Procédure** : deux exécutions successives sur les mêmes sources, avec comparaison des empreintes.

```bash
python3 pipeline.py; shasum -a 256 curated/*.csv cleaned/*.csv rejects/*.csv > /tmp/run1.txt
python3 pipeline.py; shasum -a 256 curated/*.csv cleaned/*.csv rejects/*.csv > /tmp/run2.txt
diff /tmp/run1.txt /tmp/run2.txt && echo "identique"
```

**Résultat** :

| Fichier | SHA-256 (identique aux deux exécutions) |
|---|---|
| `curated/ventes_journalieres.csv` | `da8b5c75c1d1...` |
| `cleaned/commandes.csv` | `17938cba2d5c...` |
| `rejects/commandes_rejets.csv` | `783262d6eb79...` |

- Aucun fichier RAW ajouté par la seconde exécution : le log indique « version déjà présente, non dupliquée ».
- Aucune ligne dupliquée dans CURATED : la clé (date, produit) reste unique.

### Test 4 : incident technique et reprise

**Procédure** :

1. Arrêter le serveur HTTP (Ctrl+C dans son terminal).
2. `python3 pipeline.py; echo $?`
3. Vérifier que `curated/ventes_journalieres.csv` n'a pas changé.
4. Redémarrer le serveur, relancer `python3 pipeline.py`.

**Résultat** :

```
WARNING | API catégories : tentative 1/3 échouée (<urlopen error [Errno 111] Connection refused>)
WARNING | API catégories : tentative 2/3 échouée (<urlopen error [Errno 111] Connection refused>)
WARNING | API catégories : tentative 3/3 échouée (<urlopen error [Errno 111] Connection refused>)
ERROR   | Erreur technique : API catégories indisponible (http://127.0.0.1:8000/categories.json) après 3 tentatives
ERROR   | Aucune sortie modifiée : le dernier résultat valide est conservé.
INFO    | Fin du pipeline : statut ECHEC en 3.011 s
```

- Statut `ECHEC`, code de sortie 1, durée de 3,0 s (les 3 tentatives).
- `curated/ventes_journalieres.csv` est inchangé (même empreinte), et `_dernier_succes.json` pointe toujours vers l'exécution réussie précédente.
- Après redémarrage du serveur : statut `SUCCES_AVEC_ALERTE`, résultat identique au dernier résultat valide. La reprise ne demande aucune action manuelle.

### Test 5 : alerte qualité

**Procédure** : `python3 pipeline.py` avec le seuil par défaut, puis contre-épreuve avec `python3 pipeline.py --reject-threshold 0.25`.

**Résultat** :

| Seuil | Taux de rejet | Alerte | Statut | Code |
|---|---|---|---|---|
| 10 % (défaut) | 20,0 % (10/50) | `WARNING ... ALERTE QUALITE : taux de rejet 20.0 % supérieur au seuil 10 % (10/50 lignes)` | `SUCCES_AVEC_ALERTE` | 2 |
| 10 %, avec la ligne du test 2 | 21,6 % (11/51) | oui | `SUCCES_AVEC_ALERTE` | 2 |
| 25 % | 20,0 % | aucune | `SUCCES` | 0 |

Avec les 10 anomalies sur 50 lignes imposées par l'énoncé, le jeu de référence dépasse toujours le seuil de 10 %. L'alerte apparaît donc dès le test 1, et c'est le comportement attendu.

### Historique des exécutions

Les 9 exécutions réalisées le 04/12/2026, enregistrées dans `logs/runs.jsonl` :

| # | run_id | Scénario | Reçues | Rejetées | Statut |
|---|---|---|---|---|---|
| 1 | `20261204T101757859823Z` | Test 1 et test 3, 1re exécution | 50 | 10 | `SUCCES_AVEC_ALERTE` |
| 2 | `20261204T101758036258Z` | Test 3, 2e exécution | 50 | 10 | `SUCCES_AVEC_ALERTE` |
| 3 | `20261204T101759217200Z` | Test 4, serveur arrêté | - | - | `ECHEC` |
| 4 | `20261204T101803389355Z` | Test 4, reprise | 50 | 10 | `SUCCES_AVEC_ALERTE` |
| 5 | `20261204T101803539555Z` | Test 5, seuil à 25 % | 50 | 10 | `SUCCES` |
| 6 | `20261204T101808107138Z` | Test 2, quantité à zéro | 51 | 11 | `SUCCES_AVEC_ALERTE` |
| 7 | `20261204T101808282498Z` | Retour à la source de référence | 50 | 10 | `SUCCES_AVEC_ALERTE` |
| 8 | `20261204T102534764100Z` | Vérification | 50 | 10 | `SUCCES_AVEC_ALERTE` |
| 9 | `20261204T102815099399Z` | Vérification finale | 50 | 10 | `SUCCES_AVEC_ALERTE` |

---

## 12. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| `API catégories indisponible ... Connection refused` | Le serveur HTTP n'est pas lancé | `python3 -m http.server 8000 --bind 127.0.0.1 --directory sources` dans un autre terminal |
| `OSError: [Errno 48] Address already in use` au lancement du serveur | Le port 8000 est déjà pris, souvent par un serveur lancé plus tôt | Réutiliser ce serveur, ou en lancer un sur un autre port et passer `--categories-url http://127.0.0.1:<port>/categories.json` |
| `base produits introuvable` | Sources non générées | `python3 generate_sources.py` |
| `schéma de commandes.csv inattendu` | En-tête du CSV modifié | Restaurer l'en-tête `ligne_id,date,produit_id,quantite,prix_unitaire_ht` ou régénérer les sources |
| Code de sortie 2 | Taux de rejet au-dessus du seuil | Comportement normal sur les données de l'atelier. Consulter `rejects/commandes_rejets.csv` |
| Les sources ont été modifiées par un test manuel | - | `python3 generate_sources.py` restaure l'état de référence |

---

## 13. Limites et évolutions

| V1 (ce projet) | Évolutions V2 possibles |
|---|---|
| Script Python unique, lancé à la main ou par cron | Orchestration (Airflow, Prefect, Jenkins) avec dépendances, planification et relance automatique |
| Sorties en fichiers CSV | Chargement de CURATED dans PostgreSQL ou MariaDB, branchement d'un outil BI |
| Publication atomique fichier par fichier | Bascule de dossier versionné ou transaction en base ; verrou contre les exécutions simultanées |
| Logs et `runs.jsonl` | Tableau de bord Grafana, alertes envoyées par mail ou messagerie |
| Rejets conservés dans un fichier | Circuit de correction avec les équipes propriétaires des sources (gouvernance des données) |
| Recalcul complet à chaque exécution | Traitement incrémental par date si les volumes augmentent |
| Seuil d'alerte global | Seuils par motif de rejet, détection d'écarts de volume d'un jour à l'autre |
