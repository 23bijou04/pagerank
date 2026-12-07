# PageRank et PageRank personnalisé (Nantes) sur Wikipedia avec PySpark

**Groupe :** Georgette AGBENDA, Kathleen MARTHE, Aliman ASSAWA
**Cours :** Large Scale Data Management (P. Molli), 2026-2027
**Dépôt :** https://github.com/23bijou04/pagerank.git

---

## 0. Ce qu'on a fait, en bref
 
On a calculé deux choses sur le graphe des liens entre articles de Wikipedia (anglais, 1er mars 2018, jeu de données WikiLinkGraphs) :
 
- le **PageRank classique** : quelle page est la plus « centrale » dans tout Wikipedia ;
- le **PageRank personnalisé (PPR) depuis la page Nantes** : à quoi ressemble Wikipedia vu depuis Nantes.
 
Tout est codé en **PySpark DataFrame** (pas de RDD, pas de GraphFrames), avec 20 itérations, d = 0,85, et la redistribution du rang des pages sans lien sortant. Les calculs ont tourné sur **Google Cloud Dataproc** avec 2, 4 et 6 machines de calcul (workers).
 
**Chiffres du graphe :** 13 685 337 pages, 163 380 007 liens (après suppression des doublons), dont 16 420 pages sans lien sortant.
 
### Fichiers du dépôt
 
| Fichier | Rôle |
|---|---|
| `pagerank.ipynb` | Notebook Colab : validation de l'algorithme sur un mini-graphe (comparaison avec networkx) |
| `convert_parquet.py` | Convertit le `.csv.gz` en Parquet (à faire une seule fois) |
| `pagerank.py` | PageRank + PPR. C'est **cette version** qui a servi aux mesures de temps 2, 4 et 6 workers |
| `pagerank_v2.py` | Même calcul (boucle d'itérations identique) + post-traitement : étude du seuil, liens de Nantes, tri déterministe |
| `plan_iteration.py` | Affiche les plans d'exécution complets d'une itération |
| `make_tables.py` | Fabrique les tableaux Markdown des tops à partir des résultats |
| `logs/` | Logs complets des jobs, description des clusters, statuts des jobs |
| `resultats/` | Tops 20 en CSV pour 2018 (`2018_6w_100pct_v2`) et pour le bonus 2008 (`2008_2w_100pct_v2`). Les rangs complets (260 Mo pour 2018) restent dans le bucket |
| `plan_iteration_complet.txt` | Les trois plans `explain()` d'une itération |
 
**Pourquoi deux versions du calcul (`pagerank.py` et `pagerank_v2.py`) ?** `pagerank.py` est la première version : c'est elle qui a servi aux mesures de temps à 2, 4 et 6 workers (sections 4.2 et 4.3). Après ces mesures, on a écrit `pagerank_v2.py` pour ajouter ce qui manquait au rendu : l'étude du seuil, le nombre de liens de Nantes, le tri déterministe des égalités, la sauvegarde des rangs et l'option `--source_titre` pour le bonus 2008. **La boucle d'itérations est la même.** On a relancé la v2 une fois à 6 workers (section 4.4) : les temps sont du même ordre. Les classements (sections 2 et 3) et le bonus (section 6) viennent de la v2.
 
**Quel fichier prouve quoi ?**
 
| Résultat du README | Fichier |
|---|---|
| Temps de conversion (4.1) | `logs/conversion.txt` |
| Temps à 2, 4 et 6 workers (4.2) | `logs/2w_100pct.txt`, `logs/4w_100pct.txt`, `logs/6w_100pct.txt`, `logs/job_*_100pct_statut.yaml` (durée totale) |
| Configuration des clusters (4) | `logs/cluster_2w.yaml`, `logs/cluster_4w.yaml`, `logs/cluster_6w.yaml` |
| Tops 20, seuil, reproductibilité (2, 3 et 4.4) | `logs/6w_100pct_v2.txt`, `resultats/2018_6w_100pct_v2/` |
| Essais à 10 % (4.4) | `logs/test10pct_a.txt`, `logs/test10pct_b.txt` |
| Plans d'exécution (5) | `plan_iteration_complet.txt`, `logs/plan_iteration.txt` |
| Bonus 2008 (6) | `logs/log_2008.txt`, `resultats/2008_2w_100pct_v2/` |
 
---


## 1. Vérification de l'algorithme (petit graphe)

On a d'abord testé sur un mini-graphe de 4 pages (une page sans lien sortant) et comparé avec `networkx.pagerank`.

| Page 1 | PySpark | networkx |
|---|---|---|
| PageRank | 0.2339937776322253 | 0.23399377763191653 |
| PPR depuis la page 1 | 0.39286459676132246 | 0.3928645967618512 |

Les valeurs sont identiques à environ 1e-12 près. Sur les vraies données, **la somme des rangs vaut 1** (à 1e-12 près) pour le PageRank et pour le PPR, dans toutes les exécutions à 100 %.

---

## 2. Top 20 du PageRank

Résultat identique (mêmes pages, même ordre) avec 2, 4 et 6 workers ; seuls les derniers chiffres décimaux changent (environ 1e-15 d'erreur relative, à cause de l'ordre des additions en virgule flottante).
Valeurs du calcul complet à 6 workers avec `pagerank_v2.py` (log : `logs/6w_100pct_v2.txt`, fichiers : `resultats/2018_6w_100pct_v2/top_pr.csv`).

| # | Page | PageRank |
|---|---|---|
| 1 | United States | 1,415e-3 |
| 2 | World War II | 6,551e-4 |
| 3 | United Kingdom | 6,188e-4 |
| 4 | Germany | 5,575e-4 |
| 5 | The New York Times | 5,273e-4 |
| 6 | Association football | 5,261e-4 |
| 7 | List of sovereign states | 5,239e-4 |
| 8 | Race and ethnicity in the United States Census | 5,002e-4 |
| 9 | India | 4,917e-4 |
| 10 | Canada | 4,687e-4 |
| 11 | New York City | 4,434e-4 |
| 12 | Animal | 4,123e-4 |
| 13 | Catholic Church | 4,095e-4 |
| 14 | China | 4,064e-4 |
| 15 | Australia | 3,971e-4 |
| 16 | Italy | 3,876e-4 |
| 17 | London | 3,850e-4 |
| 18 | Japan | 3,827e-4 |
| 19 | Russia | 3,798e-4 |
| 20 | England | 3,797e-4 |

**Quelle est l'entité au centre de Wikipedia ?** C'est **United States**, avec un PageRank (1,4e-3) plus de deux fois supérieur à celui de la deuxième page (World War II, 6,6e-4). Le reste du classement est surtout composé de grands pays, de villes, de sujets très généraux (Animal, Association football) et de grands journaux. Beaucoup d'articles renvoient vers ces pages, donc elles accumulent du rang.

**Remarque :** « Race and ethnicity in the United States Census » arrive 8ᵉ. On ne sait pas pourquoi, on suppose que beaucoup de pages de communes américaines pointent vers elle,.

---

## 3. PageRank personnalisé depuis Nantes

### 3.1 Top 20 du PPR (brut)

Mêmes pages et même ordre pour 2, 4 et 6 workers. Valeurs du calcul à 6 workers avec `pagerank_v2.py` (`resultats/2018_6w_100pct_v2/top_ppr.csv`).

| # | Page | PPR |
|---|---|---|
| 1 | Nantes | 0,1522 |
| 2 | Departments of France | 1,909e-3 |
| 3 | Communes of France | 1,691e-3 |
| 4 | Paris | 1,222e-3 |
| 5 | World War II | 1,061e-3 |
| 6 | Loire-Atlantique | 1,047e-3 |
| 7 | Loire | 1,040e-3 |
| 8 | United States | 1,038e-3 |
| 9 | Brittany | 8,418e-4 |
| 10 | Pays de la Loire | 8,362e-4 |
| 11 | Germany | 8,251e-4 |
| 12 | United Kingdom | 8,073e-4 |
| 13 | Communes of the Loire-Atlantique department | 7,648e-4 |
| 14 | Prefectures in France | 7,195e-4 |
| 15 | Italy | 6,887e-4 |
| 16 | Marseille | 6,808e-4 |
| 17 | Latin | 6,648e-4 |
| 18 | Nantes Metropolis | 6,444e-4 |
| 19 | French Revolution | 6,378e-4 |
| 20 | Spain | 5,994e-4 |

### 3.2 Top 20 du rapport PPR / PR

Idée : une page importante **partout** (comme United States) a un PPR et un PR élevés, donc un rapport proche de 1 à 10. Une page importante **seulement près de Nantes** a un PPR élevé et un PR faible, donc un rapport énorme.

On exclut la page Nantes elle-même (sinon elle est toujours première) et les pages dont le PPR est ≤ 1e-7 (voir 3.3).

Valeurs du calcul à 6 workers avec `pagerank_v2.py` (`resultats/2018_6w_100pct_v2/top_rapport.csv`). L'ordre des 3 premières pages (même rapport) est fixé par l'identifiant de page dans la v2.

| # | Page | PPR | PR | Rapport |
|---|---|---|---|---|
| 1 | Brittany (region) | 2,211e-4 | 2,672e-8 | 8276 |
| 2 | Château des Ducs de Bretagne | 2,211e-4 | 2,672e-8 | 8276 |
| 3 | Ile de Nantes | 2,211e-4 | 2,672e-8 | 8276 |
| 4 | West France | 2,212e-4 | 2,817e-8 | 7851 |
| 5 | Passage Pommeraye | 2,235e-4 | 2,857e-8 | 7821 |
| 6 | Coupes de France | 2,212e-4 | 2,853e-8 | 7751 |
| 7 | Palais de la Bourse (Nantes) | 2,358e-4 | 3,139e-8 | 7513 |
| 8 | Cantons of Nantes | 2,217e-4 | 2,956e-8 | 7498 |
| 9 | Paul-Louis Rossi | 2,213e-4 | 3,025e-8 | 7318 |
| 10 | Fouace | 2,212e-4 | 3,108e-8 | 7118 |
| 11 | Île de Nantes | 4,109e-4 | 6,123e-8 | 6711 |
| 12 | Tour Bretagne | 2,279e-4 | 3,569e-8 | 6385 |
| 13 | Johanna Rolland | 2,402e-4 | 3,856e-8 | 6230 |
| 14 | Order of the Ladies of the Cord | 2,225e-4 | 3,663e-8 | 6075 |
| 15 | Estuaire (biennale) | 2,235e-4 | 3,681e-8 | 6070 |
| 16 | A Little Tour in France | 2,213e-4 | 3,697e-8 | 5986 |
| 17 | Timeline of Nantes | 2,214e-4 | 3,859e-8 | 5738 |
| 18 | École de design Nantes Atlantique | 2,319e-4 | 4,417e-8 | 5251 |
| 19 | Piriac-sur-Mer | 2,265e-4 | 4,322e-8 | 5242 |
| 20 | Théâtre Graslin | 2,360e-4 | 4,523e-8 | 5218 |

### 3.3 Commentaire : que montrent ces trois listes ?

- **PageRank** : les pages les plus citées de tout Wikipedia (pays, guerre mondiale, grands sujets).
- **PPR brut** : Nantes arrive évidemment en premier (0,152, car le surfeur y revient quand il s'ennuie). Ensuite, on voit des pages liées à la France (Departments of France, Communes of France, Paris, Loire-Atlantique, Loire, Brittany, Pays de la Loire, Nantes Metropolis), mais aussi des pages **très centrales dans tout Wikipedia** (World War II, United States, Germany, United Kingdom, Italy, Spain). Elles sont là parce que presque toutes les pages y mènent : ce n'est pas propre à Nantes. C'est le défaut du PPR brut annoncé dans le sujet.
- **Rapport PPR/PR** : les pages très centrales disparaissent. Il reste des pages vraiment locales : Château des Ducs de Bretagne, Île de Nantes, Passage Pommeraye, Palais de la Bourse, Tour Bretagne, Théâtre Graslin, Johanna Rolland, École de design Nantes Atlantique, Cantons of Nantes, Timeline of Nantes.
- **Pourquoi beaucoup de pages ont presque le même PPR (≈ 2,21e-4) ?** La page Nantes a **585 liens sortants** et un PPR de 0,1522. Chaque page citée directement par Nantes reçoit donc environ 0,85 × 0,1522 / 585 ≈ 2,21e-4. Les pages du classement 1 à 10 sont dans ce cas : elles sont citées par Nantes et reçoivent peu d'autres choses. L'ordre entre elles dépend donc surtout de leur PR (le dénominateur du rapport), pas de leur proximité avec Nantes.
- **Pages inattendues** (Fouace, Order of the Ladies of the Cord, A Little Tour in France, Coupes de France, Piriac-sur-Mer) : elles semblent liées à Nantes ou à la région, mais on n'a **pas vérifié** les liens un par un.
- **Doublon :** « Ile de Nantes » (sans accent) et « Île de Nantes » (avec accent) sont deux pages différentes dans les données, avec des identifiants différents.
- **Limite :** le rapport avantage les pages très peu citées par le reste de Wikipedia (PR très faible) : c'est pour ça que le haut du classement est dominé par des pages « de niche ».

### 3.4 Justification du seuil

Le seuil sert à écarter les pages dont le PPR est si petit que le rapport devient du bruit. Pour le choisir, on a regardé :

- `1/N = 7,3e-8` : c'est le PR d'une page « moyenne » (N = 13 685 337 pages). Notre seuil de 1e-7 vaut environ 1,4 fois `1/N`.
- **7 805 674 pages** sur 13 685 337 ont un PPR strictement positif après 20 itérations (les autres ne sont pas atteintes depuis Nantes).
- On a fait varier le seuil de 1e-9 à 1e-5 et regardé si le top 20 changeait :

| Seuil | Pages retenues | Pages du top 20 communes avec le seuil 1e-7 |
|---|---|---|
| 1e-9 | 5 280 606 | 20 / 20 |
| 1e-8 | 2 674 057 | 20 / 20 |
| **1e-7 (choisi)** | 697 573 | 20 / 20 |
| 1e-6 | 103 098 | 20 / 20 |
| 1e-5 | 8 524 | 20 / 20 |

**Conclusion :** le top 20 ne change pas du tout entre 1e-9 et 1e-5. Le choix du seuil n'a donc pas d'influence sur ce classement. On garde 1e-7 (≈ 1,4 / N), qui écarte déjà les pages quasi non atteintes. On n'a pas testé de seuil supérieur à 1e-5, donc on ne dit rien au-delà.

---

## 4. Temps d'exécution (2, 4 et 6 workers)

**Configuration identique partout :** région `europe-west1`, master et workers en `n2-standard-4` (4 vCPU, 16 Go), disques de 100 Go, image Dataproc `2.2-debian12`, 48 partitions (`P = 48`), AQE et broadcast join désactivés, même code, graphe complet (163 380 007 liens).

Avec 2, 4 et 6 workers, Spark utilise respectivement 8, 16 et 24 cœurs (4, 8 et 12 exécuteurs). Spark ajoute ses exécuteurs au fur et à mesure (allocation dynamique) : au tout début du programme il n'en voit que 2.

### 4.1 Conversion `.gz` → Parquet (faite une seule fois, avec 2 workers)

| Étape | Durée |
|---|---|
| 1. Lecture du `.gz` (**un seul cœur**) → Parquet brut | 3 929,7 s (≈ 65,5 min) |
| 2. Fabrication des tables `liens` et `titres` (tous les cœurs) | 297,2 s (≈ 5 min) |

Le fichier `.gz` ne peut pas être découpé : Spark le lit avec un seul cœur, quelle que soit la taille du cluster. On le lit donc **une seule fois**, on le réécrit en Parquet (découpable en 48 morceaux), et tous les calculs suivants repartent du Parquet. La conversion n'a été mesurée qu'avec 2 workers.

### 4.2 Calcul (préparation séparée du temps par itération)

La **préparation** = lecture du Parquet, déduplication, calcul des degrés, partitionnement, mise en cache.

| | 2 workers | 4 workers | 6 workers |
|---|---|---|---|
| Cœurs / exécuteurs | 8 / 4 | 16 / 8 | 24 / 12 |
| **Préparation** | 181,6 s | 121,7 s | 84,6 s |
| **Itération PageRank** | 41,30 s | 24,20 s | 14,12 s |
| **Itération PPR** | 37,48 s | 22,08 s | 12,30 s |
| 20 itérations PageRank | 826,1 s | 483,9 s | 282,3 s |
| 20 itérations PPR | 749,7 s | 441,6 s | 246,1 s |
| Durée totale du job (début → fin) | 1 826,8 s | 1 118,8 s | 676,5 s |
| Partie non détaillée de la durée totale | ≈ 69 s | ≈ 72 s | ≈ 64 s |

La partie « non détaillée » est la durée totale moins la préparation et les itérations. On ne l'a pas mesurée.

**Identifiants des jobs :** 2 workers `96675255d5a84b0d9daa3300b35f39db`, 4 workers `4e5210b420da4eb0abe92adb5f481867`, 6 workers `a1bf811646ff439ab5efc6c5fa92873d`.

### 4.3 Accélération

| | 2 → 4 workers | 4 → 6 workers | 2 → 6 workers (idéal : ×3) |
|---|---|---|---|
| Préparation | ×1,49 | ×1,44 | ×2,15 |
| Itération PageRank | ×1,71 | ×1,71 | ×2,92 |
| Itération PPR | ×1,70 | ×1,79 | ×3,05 |
| Durée totale | ×1,63 | ×1,65 | ×2,70 |

**Ce qu'on observe :** les itérations accélèrent presque proportionnellement au nombre de machines (×2,9 à ×3,05 pour 3 fois plus de workers). La préparation accélère moins bien (×2,15).
**Explications possibles, non vérifiées :** pour la préparation, une partie du travail ne se parallélise pas (lecture des métadonnées, montée en charge des exécuteurs). Pour l'accélération légèrement supérieure à l'idéal du PPR, une hypothèse est que le cache déborde sur disque avec peu de mémoire. On n'a pas pu consulter l'onglet *Storage* de la Spark UI pour le vérifier.

### 4.4 Reproductibilité

On a refait le calcul avec 6 workers (script `pagerank_v2.py`, même boucle d'itérations) :

| 6 workers | Mesure 1 | Mesure 2 | Écart |
|---|---|---|---|
| Préparation | 84,6 s | 91,3 s | +7,9 % |
| Itération PageRank | 14,12 s | 13,97 s | −1,1 % |
| Itération PPR | 12,30 s | 11,34 s | −7,8 % |

Pour 2 et 4 workers, on n'a qu'une seule mesure par configuration. On a aussi fait deux essais à 10 % des liens avec 2 workers : 66,8 s et 64,2 s de préparation, et 10,3 s de PageRank par itération dans les deux cas.

---

## 5. Plan d'exécution d'une itération et lignée

### 5.1 Méthode

1. **Co-partitionnement.** On découpe les liens par `src` (`repartition(P, "src")`) et les pages/rangs par `page` (`repartition(P, "page")`), avec le **même nombre de partitions P = 48**. Comme la jointure liens/rangs se fait sur `src = page`, chaque partition trouve ses données sur place.
2. **Mise en cache.** Les tables qui ne changent pas (liens avec leur degré, pages, pages sans lien sortant) sont calculées **une seule fois** avec `cache()` puis `count()`.
3. **`spark.sql.shuffle.partitions = P`.** Le `groupBy("dst")` produit donc lui aussi 48 partitions par page, ce qui permet de joindre le résultat avec `pages` sans nouveau shuffle.
4. **AQE et broadcast join désactivés** pour avoir un plan stable et lisible (l'AQE peut regrouper des partitions et changer le plan à l'exécution).
5. **Couper la lignée.** À la fin de chaque itération on appelle `localCheckpoint()` sur les nouveaux rangs : Spark calcule vraiment le résultat et oublie l'historique, sinon le plan grossit à chaque itération.
6. **Vérifier que le partitionnement survit au checkpoint.** On affiche le plan à l'**itération 1** (donc avec des rangs qui viennent d'un checkpoint) : côté rangs, on voit un simple `Scan ExistingRDD` sans `Exchange`.

Gain observé dans le notebook Colab (1 % des données, avant/après partitionnement et cache) : **39 s → 7,7 s par itération**, avec un écart de résultat de 7,4e-16.

### 5.2 Plans (graphe complet, 6 workers, itération 1)

Plan complet dans `plan_iteration_complet.txt`. Version abrégée :

**Plan A : contributions reçues par page**
```
HashAggregate(keys=[dst], sum(rang/deg))
+- Exchange hashpartitioning(dst, 48)            <-- LE shuffle de l'itération
   +- HashAggregate(partial_sum)
      +- Project
         +- SortMergeJoin [src], [page], Inner      (pas d'Exchange sur les deux entrées)
            :- InMemoryTableScan [src, dst, deg]    (liens, en cache)
            +- Scan ExistingRDD [page, rang]        (rangs, après checkpoint)
```

**Plan B : nouveaux rangs (jointure pages / contributions + formule)**
```
Project [page, (1-d)*v + d*(coalesce(recu,0) + v*D)]
+- SortMergeJoin [page], [dst], LeftOuter           (pas d'Exchange propre)
   :- InMemoryTableScan [page]                      (pages, en cache)
   +- HashAggregate(keys=[dst], sum(...))
      +- Exchange hashpartitioning(dst, 48)         <-- le même shuffle que dans le plan A
         +- ... jointure liens/rangs sans Exchange
```

**Plan C : terme D (rang des pages sans lien sortant)**
```
HashAggregate(sum(rang))
+- Exchange SinglePartition                         <-- somme globale de 48 valeurs
   +- ... SortMergeJoin LeftSemi (pas d'Exchange)
```

### 5.3 Ce que ça prouve (et ses limites)

- **Un seul shuffle de données par itération :** celui du regroupement des contributions par page de destination (`Exchange hashpartitioning(dst, 48)`). Les jointures liens/rangs et pages/contributions n'ont aucun `Exchange` propre.
- Les autres `Exchange` du plan sont sous `InMemoryRelation` : ils appartiennent à la **construction du cache**, exécutée une seule fois lors de la préparation.
- **Nuance :** le terme `D` est calculé par une action séparée (`.first()`) qui contient un `Exchange SinglePartition` : c'est un transfert de seulement 48 valeurs, mais ce n'est pas zéro.
- `explain()` montre le plan **prévu** par Spark, pas ce qui a été exécuté. La preuve à l'exécution serait la Spark UI (colonnes *Shuffle Read/Write*), mais on n'a pas réussi à l'ouvrir depuis notre navigateur.
- Les plans ont été obtenus avec l'AQE désactivé. On ne sait pas s'ils seraient identiques avec l'AQE activé.

---

## 6. Bonus : l'instantané de 2008

Calcul fait sur `enwiki.wikilink_graph.2008-03-01.csv.gz` avec le même code (`pagerank_v2.py`, option `--source_titre Nantes`), sur un cluster de 2 workers (8 cœurs), `P = 16` partitions. Le plan d'une itération est le même qu'en 2018 : un seul `Exchange` sur la jointure, celui du regroupement par page de destination. La somme des rangs reste égale à 1,000000000000 après 20 itérations (PR et PPR).

| | 2008 | 2018 |
|---|---|---|
| Pages | 3 676 126 | 13 685 337 |
| Liens | 50 270 571 | 163 380 007 |
| Pages sans lien sortant | 204 408 | 16 420 |
| Identifiant de Nantes | 67 453 | 67 453 |
| Liens sortants de Nantes | 162 | 585 |
| Liens entrants vers Nantes | 705 | 2 769 |
| Pages avec PPR > 0 | 2 253 750 (61 %) | 7 805 674 (57 %) |
| PPR de Nantes | 0,170 | 0,152 |
| Centre de Wikipedia (top 1 PR) | United States (3,50e-03) | United States (1,41e-03) |
| Préparation | 81,4 s | |
| Temps par itération PR / PPR | 10,56 s / 8,83 s | |

Les temps de 2008 ne se comparent pas à ceux de 2018 (autre taille de graphe, autre nombre de partitions, 2 workers seulement).

### 6.1 Top 20 du PageRank 2008

| # | Page | PageRank |
|---|---|---|
| 1 | United States | 3,50e-03 |
| 2 | United Kingdom | 1,41e-03 |
| 3 | 2007 | 1,29e-03 |
| 4 | Germany | 1,20e-03 |
| 5 | 2006 | 1,18e-03 |
| 6 | England | 1,16e-03 |
| 7 | Race and ethnicity in the United States Census | 1,10e-03 |
| 8 | Canada | 1,07e-03 |
| 9 | 2005 | 9,91e-04 |
| 10 | World War II | 9,05e-04 |
| 11 | Australia | 8,28e-04 |
| 12 | 2004 | 8,15e-04 |
| 13 | Japan | 8,00e-04 |
| 14 | English language | 7,72e-04 |
| 15 | India | 7,69e-04 |
| 16 | Italy | 7,22e-04 |
| 17 | 2003 | 6,59e-04 |
| 18 | London | 6,44e-04 |
| 19 | Spain | 6,13e-04 |
| 20 | 2001 | 6,03e-04 |

### 6.2 Top 20 du PPR depuis Nantes en 2008

| # | Page | PPR |
|---|---|---|
| 1 | Nantes | 0,170 |
| 2 | Departments of France | 2,68e-03 |
| 3 | Communes of France | 2,23e-03 |
| 4 | United States | 2,15e-03 |
| 5 | Germany | 1,94e-03 |
| 6 | 2007 | 1,85e-03 |
| 7 | England | 1,82e-03 |
| 8 | Loire-Atlantique | 1,82e-03 |
| 9 | Paris | 1,77e-03 |
| 10 | 2006 | 1,71e-03 |
| 11 | Nantes Cathedral | 1,70e-03 |
| 12 | Château des ducs de Bretagne | 1,68e-03 |
| 13 | Claude Cahun | 1,66e-03 |
| 14 | Brittany | 1,63e-03 |
| 15 | 2005 | 1,61e-03 |
| 16 | French language | 1,52e-03 |
| 17 | Latin | 1,49e-03 |
| 18 | London | 1,47e-03 |
| 19 | 2004 | 1,47e-03 |
| 20 | Pays de la Loire | 1,45e-03 |

### 6.3 Top 20 du rapport PPR / PR en 2008 (seuil 1e-7, Nantes exclue)

Comme en 2018, le seuil ne change rien : de 1e-9 à 1e-5, les 20 mêmes pages sortent (20/20 en commun avec le seuil 1e-7). Le 20ᵉ rapport vaut 4 991.

| # | Page | PPR | PR | PPR / PR |
|---|---|---|---|---|
| 1 | Alain Barbe-Torte | 8,90e-04 | 9,88e-08 | 9006 |
| 2 | Passage Pommeraye | 8,90e-04 | 9,88e-08 | 9006 |
| 3 | Castle of the Dukes of Brittany | 8,90e-04 | 9,88e-08 | 9006 |
| 4 | Nantes cathedral | 8,90e-04 | 9,88e-08 | 9006 |
| 5 | Théâtre Graslin | 8,90e-04 | 1,00e-07 | 8874 |
| 6 | Université de Nantes | 8,90e-04 | 1,01e-07 | 8769 |
| 7 | Chronicle of Nantes | 8,90e-04 | 1,01e-07 | 8768 |
| 8 | Notre-Dame-des-Landes | 8,91e-04 | 1,12e-07 | 7986 |
| 9 | Machines of the Isle of Nantes | 8,90e-04 | 1,14e-07 | 7791 |
| 10 | La Roche sur Yon | 8,90e-04 | 1,34e-07 | 6620 |
| 11 | Lucy Schwob | 8,90e-04 | 1,36e-07 | 6569 |
| 12 | Duchess of Brittany | 8,91e-04 | 1,40e-07 | 6343 |
| 13 | Jean Graton | 8,95e-04 | 1,49e-07 | 6009 |
| 14 | École des mines de Nantes | 8,91e-04 | 1,57e-07 | 5678 |
| 15 | Préfectures in France | 8,90e-04 | 1,57e-07 | 5669 |
| 16 | Claire Bretécher | 8,95e-04 | 1,69e-07 | 5303 |
| 17 | Jean-Marc Ayrault | 8,90e-04 | 1,68e-07 | 5291 |
| 18 | Tri Yann | 8,90e-04 | 1,71e-07 | 5214 |
| 19 | Nantes Atlantique Airport | 8,96e-04 | 1,73e-07 | 5183 |
| 20 | Gallo | 8,90e-04 | 1,78e-07 | 4991 |

### 6.4 Le centre de Wikipedia et le voisinage de Nantes ont-ils changé en dix ans ?

**Le centre n'a pas changé : « United States » est 1ᵉʳ en 2008 comme en 2018.** On retrouve aussi en 2008 les mêmes grands pays et villes (United Kingdom, Germany, Canada, Australia, Japan, India, Italy, London) ainsi que « Race and ethnicity in the United States Census ». Les valeurs brutes ne se comparent pas (3,5e-03 contre 1,4e-03) : le graphe de 2018 a 3,7 fois plus de pages, donc le score se répartit sur beaucoup plus de pages. Il faut comparer les rangs.

Ce qui change :

- **Les pages d'années** : 6 des 20 premières pages de 2008 sont des années (2007, 2006, 2005, 2004, 2003, 2001), et 4 apparaissent aussi dans le PPR. Aucune n'est dans le top 20 de 2018. On n'a pas cherché la cause ; notre hypothèse (non testée) est que les articles liaient beaucoup plus souvent les années à cette époque.
- **Des sujets plus généraux en 2018** : « World War II » passe de la 10ᵉ place (2008) à la 2ᵉ (2018). « The New York Times », « Association football », « Animal » et « Catholic Church » entrent dans le top 20 de 2018 mais pas dans celui de 2008. On n'a pas vérifié pourquoi.

**Voisinage de Nantes.** Le haut du PPR est très stable : Nantes, puis « Departments of France » et « Communes of France », ensuite Loire-Atlantique, Paris, Brittany, Pays de la Loire. Dans les deux années, les pages du top 20 PPR sont des pages françaises générales, plus quelques pages très centrales (United States, Germany, London...). Ce qui diffère : en 2008, « Nantes Cathedral », « Château des ducs de Bretagne » et « Claude Cahun » (11ᵉ à 13ᵉ place) sont dans le top 20, alors que ces pages n'y sont pas en 2018, où l'on trouve à la place des pages plus générales (World War II, French Revolution, Marseille) et « Nantes Metropolis ».

Dans le rapport PPR/PR, on retrouve en 2008 comme en 2018 uniquement des pages locales : monuments (Passage Pommeraye, Théâtre Graslin, Machines of the Isle of Nantes), personnes liées à Nantes (Jean-Marc Ayrault, Claire Bretécher, Jean Graton, Lucy Schwob), institutions (Université de Nantes, École des mines de Nantes) et culture régionale (Tri Yann, Gallo). Passage Pommeraye et Théâtre Graslin (5ᵉ en 2008, 20ᵉ en 2018) sont dans les deux top 20 du rapport.

**Taille de la page Nantes.** Nantes passe de 162 à 585 liens sortants (×3,6) et de 705 à 2 769 liens entrants (×3,9), à peu près comme le graphe entier (×3,7 pages, ×3,3 liens). La page a donc grossi au rythme de Wikipedia, sans devenir plus centrale. Son PPR est un peu plus élevé en 2008 (0,170 contre 0,152), hypothèse non testée : un graphe plus petit et moins dispersé laisse plus de score près de la source.

**Limites.**
- Les égalités du top rapport (les 4 premières pages à 9006, qui ont le même PPR et le même PR) viennent probablement de pages dont le seul lien entrant est Nantes ; nous ne l'avons pas vérifié.
- Les pages « Castle of the Dukes of Brittany » et « Château des ducs de Bretagne », ainsi que « Nantes cathedral » et « Nantes Cathedral », apparaissent comme des pages distinctes en 2008. On n'a pas regardé pourquoi.
- Un seul instantané par année et un seul calcul par instantané : on n'a pas testé de variation.

---

## 7. Comment reproduire

```bash
# 1. Bucket et données (le .gz fait ≈ 2,23 Gio)
gsutil mb -l europe-west1 gs://MON_BUCKET
curl -L -C - -o wiki2018.csv.gz "https://zenodo.org/records/2539424/files/enwiki.wikilink_graph.2018-03-01.csv.gz?download=1"
gzip -t wiki2018.csv.gz && gcloud storage cp wiki2018.csv.gz gs://MON_BUCKET/data/wiki2018.csv.gz

# 2. Cluster (même type de machine pour 2, 4 ou 6 workers)
gcloud dataproc clusters create pr-2w --region=europe-west1 --num-workers=2 \
  --master-machine-type=n2-standard-4 --worker-machine-type=n2-standard-4 \
  --master-boot-disk-size=100 --worker-boot-disk-size=100 \
  --image-version=2.2-debian12 --enable-component-gateway

# 3. Conversion en Parquet (une seule fois)
gcloud dataproc jobs submit pyspark gs://MON_BUCKET/code/convert_parquet.py \
  --cluster=pr-2w --region=europe-west1 -- \
  gs://MON_BUCKET/data/wiki2018.csv.gz gs://MON_BUCKET/parquet/2018

# 4. PageRank + PPR
gcloud dataproc jobs submit pyspark gs://MON_BUCKET/code/pagerank.py \
  --cluster=pr-2w --region=europe-west1 -- \
  --liens gs://MON_BUCKET/parquet/2018/liens --titres gs://MON_BUCKET/parquet/2018/titres \
  --sortie gs://MON_BUCKET/resultats/2018_2w_100pct --P 48 --fraction 1.0

# 5. Supprimer le cluster (il est facturé tant qu'il existe)
gcloud dataproc clusters delete pr-2w --region=europe-west1
```

### Bonus : instantané de 2008

```bash
# 1. Téléchargement (≈ 614 Mo) et envoi dans le bucket
curl -L -C - -o wikilink_2008.csv.gz "https://zenodo.org/records/2539424/files/enwiki.wikilink_graph.2008-03-01.csv.gz?download=1"
gzip -t wikilink_2008.csv.gz && gcloud storage cp wikilink_2008.csv.gz gs://MON_BUCKET/raw/

# 2. Cluster de 2 workers (même commande qu'au-dessus, nom pr-2008), puis conversion
gcloud dataproc jobs submit pyspark gs://MON_BUCKET/code/convert_parquet.py \
  --cluster=pr-2008 --region=europe-west1 -- \
  gs://MON_BUCKET/raw/wikilink_2008.csv.gz gs://MON_BUCKET/parquet/2008

# 3. PageRank + PPR : Nantes est retrouvée par son titre (--source_titre)
gcloud dataproc jobs submit pyspark gs://MON_BUCKET/code/pagerank_v2.py \
  --cluster=pr-2008 --region=europe-west1 -- \
  --liens gs://MON_BUCKET/parquet/2008/liens --titres gs://MON_BUCKET/parquet/2008/titres \
  --sortie gs://MON_BUCKET/resultats/2008_2w_100pct_v2 --P 16 --fraction 1.0 --source_titre Nantes
```

---

## 8. Problèmes rencontrés

- **Téléchargement tronqué :** le premier envoi du `.gz` vers le bucket s'est arrêté à 103 Mo au lieu de 2,23 Gio. On l'a refait avec `curl -C -` (reprise), vérifié avec `gzip -t`, puis envoyé.
- **`PATH_NOT_FOUND` :** un premier lancement de `pagerank.py` a échoué parce que le Parquet n'existait pas encore (conversion pas encore faite).
- **Nombre de cœurs :** `defaultParallelism` valait 2 au démarrage alors qu'on attendait 8 cœurs. C'est l'allocation dynamique : on a vérifié que le total monte à 8, 16 et 24 cœurs après la préparation.
- **Spark UI inaccessible** depuis notre navigateur, donc pas de capture des colonnes de shuffle.
- **Authentification Cloud Shell** perdue plusieurs fois (probablement à cause de plusieurs onglets ouverts), réglée en rouvrant une session propre.
- **Bonus 2008 :** un premier lancement a échoué en 11 secondes (`unrecognized arguments: --source_titre`) parce que le bucket contenait une ancienne version de `pagerank_v2.py`. On a renvoyé la bonne version dans le bucket et relancé.
- **Ordre des ex æquo :** dans le rapport PPR/PR, trois pages ont exactement la même valeur et leur ordre changeait d'un cluster à l'autre. La v2 les départage par l'identifiant de page.

## 9. Limites

- Une seule mesure de temps par configuration pour 2 et 4 workers (deux pour 6 workers).
- Le partitionnement P = 48 est identique pour 2, 4 et 6 workers : ce n'est peut-être pas optimal pour chaque taille de cluster.
- Plans obtenus avec l'AQE désactivé.
- Preuve d'absence de shuffle basée sur `explain()` seulement.

## 10. Références

- Brin & Page (1998), *The Anatomy of a Large-Scale Hypertextual Web Search Engine*.
- Page, Brin, Motwani, Winograd (1999), *The PageRank Citation Ranking* (PageRank personnalisé).
- Haveliwala (2002), *Topic-Sensitive PageRank*.
- Gleich (2015), *PageRank Beyond the Web*.
- Zaharia et al. (2012), *Resilient Distributed Datasets* (NSDI).
- Armbrust et al. (2015), *Spark SQL*.
- Consonni, Laniado, Montresor (2019), *WikiLinkGraphs* (ICWSM) ; données : doi:10.5281/zenodo.2539424.
