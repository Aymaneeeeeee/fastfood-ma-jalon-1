# FastFood.ma — Pipeline Big Data complet, parties 1 à 6

Aymane Sebbagh · 5SDIA G7 · EMSI · Écosystème Big Data 2 · 2026–2027

## 1. Objectif et périmètre

Transformer les commandes de restauration au Maroc en indicateurs exploitables : chiffre d’affaires, panier moyen, activité, annulations et relations clients–restaurants. Le dépôt couvre les six parties : cluster, RDD, SQL, graphes, streaming Kafka et production Delta Lake, pour les deux jalons du sujet.

L’application livrée ajoute un observatoire web responsive en français, utilisable localement avec Python sans dépendance externe. Les scripts Spark assurent les traitements distribués RDD, SQL, GraphFrames et streaming. Les vues batch calculent leurs agrégats depuis le JSONL local ; les vues Graphes et Streaming/Gold lisent les métriques et résultats réels exportés par Spark.

## 2. Données et règles métier

Le référentiel contient 200 restaurants. L’historique simulé fourni contient 50 000 événements, générés avec la graine 42. Un changement de statut est un événement : CREATED, PICKED_UP, DELIVERED ou CANCELLED. Plusieurs statuts pour une même commande sont normaux.

Le dédoublonnage des événements repose sur (order_id, status). Le chiffre d’affaires ne retient que DELIVERED, une fois par order_id. Les montants sont additionnés en centimes de MAD ; le panier moyen est le CA divisé par le nombre de livraisons. Les restaurants absents du référentiel restent dans les agrégats, sous la catégorie « Non référencé ». Les doublons fournis sont des copies ; une stratégie de résolution des événements contradictoires serait nécessaire pour une source réelle.

Les filtres de date portent sur la date UTC de chaque événement, bornes incluses. Ils ne reconstruisent pas une cohorte complète de commandes. Une période sans livraison retourne des totaux nuls sans erreur. La dernière journée de la simulation est partielle : sa baisse ne permet pas de conclure à une baisse commerciale.

## 3. Architecture et traitements

producer.py produit un fichier historique ou des messages Kafka. Le cluster Docker Compose comprend Kafka et son topic orders à trois partitions, MinIO avec le bucket lake, un Master Spark et deux Workers, un History Server et JupyterLab. Bronze conserve le JSONL brut. Silver est écrit en Parquet partitionné par ville après dédoublonnage et jointure externe gauche avec les restaurants.

Partie 1 : connexion au cluster et vérification de la somme 1 à 100. Partie 2 : filter, map et reduceByKey pour le CA par ville, panier et top restaurants, avec lineage et mesures répétées. Partie 3 : égalité DataFrame/SQL, broadcast join, comparaison UDF Python/expression native, écriture et relecture Silver. Partie 4 : graphe biparti clients–restaurants, degrés, PageRank, composantes connexes GraphX, motifs et recommandation ; aggregateMessages est comparé à groupBy. Les livraisons hors référentiel sont exclues des arêtes et comptées séparément.

Le serveur dashboard.py expose une API JSON, un export CSV et les fichiers statiques. L’interface utilise HTML, CSS et JavaScript sans framework ni CDN. Les données sont chargées une fois au lancement : redémarrer le serveur après remplacement de l’historique. Le serveur écoute uniquement sur 127.0.0.1 ; il est destiné à la démonstration locale, sans authentification.

## 4. Résultats locaux vérifiés

50 000 événements bruts ; 48 962 événements uniques ; 1 038 doublons ; 15 354 livraisons uniques. Le CA est de 2 290 108,00 MAD et le panier moyen de 149,15 MAD.

Ville | Livraisons | CA en MAD
--- | ---: | ---:
Casablanca | 6 772 | 1 001 411,50
Rabat | 3 533 | 542 624,00
Marrakech | 2 805 | 407 148,00
Tanger | 2 244 | 338 924,50

Ces totaux concordent avec livraison/controle_reference.json. Les sommes par jour, ville, catégorie et restaurant se réconcilient avec le CA global. Les résultats locaux sont des calculs Python, pas une nouvelle exécution Spark. Les fichiers existants de resultats/ sont conservés avec leur provenance d’origine.

## 5. Interface et démonstration

La vue d’ensemble présente quatre indicateurs, une courbe journalière, les villes et le top 5 des restaurants. La vue Restaurants affiche le classement complet. Qualité explicite les doublons et références absentes ; Architecture décrit le pipeline ; Graphes montre les résultats GraphFrames ; Streaming/Gold affiche les progress et fenêtres Delta exportés. Les filtres concernent les vues batch et leur export CSV, dont revenue est en centimes de MAD.

Parcours de soutenance : ouvrir la vue d’ensemble, sélectionner Rabat et observer 3 533 livraisons, exporter le CSV filtré, réinitialiser, ouvrir la qualité, puis expliquer l’architecture. Les neuf captures dans docs/screenshots proviennent du navigateur exécutant réellement l’application, dont une capture mobile de 390 pixels de large.

## 6. Validation et limites

Sept tests unitaires valident les totaux de référence, les réconciliations, les doublons et restaurants inconnus, le filtre ville, les bornes de date et résultats vides, et l’arrondi monétaire. Le contrôle navigateur valide l’affichage desktop, Rabat, les filtres, la réinitialisation, le CSV filtré, les six vues, les résultats vides, l’absence de débordement mobile, l’absence d’erreur JavaScript et les routes health/404. Le code Python des scripts principaux passe la compilation syntaxique. Un workflow GitHub Actions exécute les tests locaux à chaque push et pull request.

Docker n’est pas installé sur la machine Windows. Le workflow GitHub Full six-part cluster validation a exécuté avec succès le véritable cluster Linux, les six parties, les consommateurs concurrents et les contrôles de reprise. Les plans, sorties, offsets et captures réelles sont conservés. Un test distinct utilise Spark 3.5.6, Parquet et Delta 3.2.0, y compris un événement tardif de quinze minutes. Les identifiants d’exécution, mesures et preuves détaillées figurent dans docs/validation.md.

La validation distribuée vérifie deux Workers ALIVE, le bucket lake et les trois partitions Kafka, exécute les parties 1 à 6, conserve les métriques, les plans, les progress, les résultats Delta et les preuves de reprise. Un déploiement public demanderait authentification, configuration de secrets, serveur adapté et contrôles d’accès. Les données sont synthétiques et ne permettent pas d’inférer le marché réel.

## 7. Reproduction et livrables

Lancer python dashboard.py puis ouvrir http://127.0.0.1:8000. Exécuter python -m unittest discover -s tests -v. Installer requirements-dev.txt puis lancer python tests/browser_check.py pendant que le serveur est actif pour recréer les captures. python tools/build_documents.py régénère le rapport PDF et le PowerPoint. Les dépendances de documentation sont séparées de l’application standard Python.

Le dépôt livre les sources, l’historique, les tests, les preuves locales JSON, neuf captures, le rapport Markdown/PDF et une présentation PowerPoint de soutenance. Le README contient les commandes de l’environnement distribué et les limites de validation.
