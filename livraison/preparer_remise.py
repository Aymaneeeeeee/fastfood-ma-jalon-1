from pathlib import Path
from collections import Counter, defaultdict
from decimal import Decimal
import ast
import csv
import json
import zipfile
from xml.sax.saxutils import escape

from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, PageBreak
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'livraison'
events = [json.loads(line) for line in (OUT / 'orders_history.jsonl').read_text(encoding='utf-8').splitlines()]
unique = {(e['order_id'], e['status']): e for e in events}
delivered = {e['order_id']: e for e in events if e['status'] == 'DELIVERED'}
city = defaultdict(lambda: [0, 0])
rest = Counter()
for e in delivered.values():
    city[e['city']][0] += int(Decimal(str(e['amount_mad'])) * 100)
    city[e['city']][1] += 1
    rest[e['restaurant_id']] += 1
reference = {'methode': 'Contrôle indépendant en Python standard ; ne constitue pas une exécution Spark.',
             'evenements': len(events), 'evenements_uniques': len(unique),
             'livraisons_uniques': len(delivered),
             'villes': {k: {'ca_centimes': v[0], 'livrees': v[1], 'panier_mad': v[0]/v[1]/100} for k, v in sorted(city.items())},
             'top_5_commandes': sorted(rest.items(), key=lambda x: (-x[1], x[0]))[:5]}
(OUT / 'controle_reference.json').write_text(json.dumps(reference, ensure_ascii=False, indent=2), encoding='utf-8')
csv_rows = list(csv.DictReader((ROOT / 'resultats/ca_restaurants_graphframes.csv').open(encoding='utf-8')))
csv_equal = sum(int(r['ca_centimes']) for r in csv_rows) == sum(v[0] for v in city.values())
styles = getSampleStyleSheet()
styles['Normal'].fontSize = 10
styles['Normal'].leading = 14
styles['Normal'].spaceAfter = 7
styles['Title'].textColor = colors.HexColor('#17365d')
story = []
def p(s):
    story.append(Paragraph(s, styles['Normal']))
def h(s):
    story.append(Paragraph(s, styles['Heading2']))
def table(rows, widths=None):
    t = Table([[Paragraph(escape(str(v)), styles['Normal']) for v in r] for r in rows], colWidths=widths, repeatRows=1)
    t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#e8eef5')),('VALIGN',(0,0),(-1,-1),'TOP'),('GRID',(0,0),(-1,-1),.3,colors.lightgrey),('LEFTPADDING',(0,0),(-1,-1),7)]))
    story.append(t)
    story.append(Spacer(1,10))
def page(title):
    if story:
        story.append(PageBreak())
    story.append(Paragraph(title, styles['Title']))

page('FastFood.ma — Jalon 1')
p('<b>Écosystème Big Data 2 — EMSI — Année universitaire 2026–2027</b>')
p('Aymane Sebbagh — 5SDIA G7<br/>Parties 1 à 4 : environnement distribué, batch RDD, Spark SQL et graphes.')
p('Dépôt indiqué par la configuration Git locale : https://github.com/Aymaneeeeeee/fastfood-ma-jalon-1')
h('Périmètre et traçabilité')
p('Ce rapport accompagne les scripts du dépôt. Il se fonde sur le sujet Projet_EcosystemeBigData2.pdf, le code local et les fichiers de résultats déjà présents. Les consignes du sujet définissent les exigences du rendu ; elles ne constituent pas une preuve de leur réalisation.')
p('<b>État de validation :</b> le générateur a été exécuté localement pour produire 50 000 événements. Les tableaux de la partie 2 ci-dessous sont recalculés par un contrôle indépendant en Python standard. Les traitements Spark, les temps, les DAG et les algorithmes GraphFrames n’ont pas été relancés lors de cette préparation : Docker est indisponible dans cet environnement.')
p('Les pièces existantes sont resultats/explain_jointure.txt et resultats/ca_restaurants_graphframes.csv. Leur analyse est distinguée des résultats du contrôle Python. Les captures obligatoires et les métriques Spark restent à joindre avant un rendu complet.')
h('Données et règles de calcul')
p('Le référentiel contient 200 restaurants : Casablanca 85, Rabat 45, Marrakech 40 et Tanger 30. Un événement représente un changement de statut ; une commande peut donc apparaître plusieurs fois sans être un doublon. La clé de dédoublonnage des événements est (order_id, status). Le chiffre d’affaires retient uniquement DELIVERED, une seule fois par commande, avec des sommes en centimes de MAD.')
p('Le jeu du contrôle est produit par producer.py --mode file --n 50000, graine 42 et paramètres temporels par défaut. Le générateur et le référentiel fournis sont inclus dans l’archive. Les parties 5 et 6 et leurs preuves streaming sont hors du périmètre de ce jalon.')

page('Partie 1 — Cluster et choix de Spark')
h('Déploiement prévu par Docker Compose')
p('Kafka 3.9.1 fonctionne en mode KRaft ; kafka-init crée le topic orders avec trois partitions. Spark 3.5.6 est déployé en standalone : un Master, deux Workers de deux cœurs chacun, et Jupyter pour le Driver. MinIO héberge le bucket lake ; le service mc initialise ce bucket. Le History Server conserve les événements Spark pour consulter les applications terminées.')
table([['Composant', 'Rôle dans ce projet'], ['Driver (Jupyter / spark-submit)', 'Exécute le programme, construit le DAG et ordonnance les tâches.'], ['Executors (Workers)', 'Exécutent les tâches sur les partitions et conservent les données mises en cache.'], ['Cluster Manager (Master standalone)', 'Attribue les ressources des Workers aux applications.'], ['SparkContext', 'Relie le Driver au cluster et fournit notamment textFile, parallelize et les groupes de jobs.']], [150, 350])
p('partie_1_cluster.py affiche la version, le master, appName, applicationId et sc.defaultParallelism. Un calcul distribué de la somme de 1 à 100 vérifie la valeur 5 050. Les deux Workers offrent quatre cœurs configurés ; la valeur effective de defaultParallelism doit être relevée à l’exécution.')
h('Deux limites de MapReduce corrigées par Spark')
p('1. Les enchaînements MapReduce matérialisent fréquemment les résultats sur disque. Spark permet de réutiliser des données en mémoire : cela réduit les entrées-sorties pour les analyses répétées et les itérations de PageRank.')
p('2. Le modèle batch MapReduce impose une latence élevée pour des indicateurs continus. Spark réunit calcul batch, SQL, graphes et Structured Streaming : le même écosystème couvre l’historique de ce jalon et le suivi des commandes du jalon suivant.')
h('Preuves à joindre')
p('Capture de http://localhost:8080 montrant deux Workers ALIVE ; capture du bucket lake dans MinIO ; sortie de partie_1_cluster.py ; description Kafka confirmant les trois partitions. Le fichier Compose décrit la configuration, mais ne prouve pas que les services sont actifs.')

page('Partie 2 — RDD et résultats de contrôle')
p('Le script charge les lignes via sc.textFile, applique json.loads puis filter sur DELIVERED. Un reduceByKey sur order_id élimine les doublons livrés. Le CA utilise map et reduceByKey ; le panier moyen agrège un couple (somme, nombre) en un seul passage, puis divise les deux valeurs. takeOrdered retourne le top 5.')
p(f'<b>Contrôle indépendant :</b> {len(events):,} événements, {len(unique):,} couples (order_id, status) distincts et {len(delivered):,} commandes livrées uniques. Ces valeurs ne sont pas présentées comme une sortie Spark.'.replace(',', ' '))
table([['Ville', 'Livrées', 'CA (MAD)', 'Panier (MAD)']] + [[k, v[1], f'{v[0]/100:.2f}', f'{v[0]/v[1]/100:.2f}'] for k,v in sorted(city.items())], [130,70,150,150])
table([['Restaurant', 'Commandes livrées uniques']] + [[k,v] for k,v in reference['top_5_commandes']], [230,270])
h('Évaluation paresseuse, shuffle et lineage')
p('map, filter, mapValues, values et reduceByKey sont des transformations paresseuses. collect et takeOrdered sont des actions qui déclenchent les calculs. textFile crée le RDD source ; toDebugString décrit sa dépendance aux RDD parents sans collecter les résultats métier.')
p('reduceByKey combine les valeurs localement puis redistribue les clés entre partitions : ce shuffle forme une frontière de stages. Le dédoublonnage et l’agrégation par ville peuvent donc introduire plusieurs échanges. Le nombre réel de stages doit être relevé dans Spark UI ; aucune valeur mesurée n’est disponible ici.')
p('Le lineage conserve les transformations nécessaires pour recalculer une partition perdue à partir de ses parents. Spark peut ainsi reconstruire les résultats après la perte d’un Executor, sous réserve que la source demeure accessible.')
p('<b>À joindre :</b> capture du DAG et des stages du job P2 CA par ville, nombre de stages observé et durée médiane enregistrée dans artifacts/partie_2.json.')

page('Partie 3 — DataFrames, SQL et Parquet')
p('Les deux sources sont lues avec des StructType explicites. Les événements sont dédoublonnés sur order_id et status. Le CA par ville est calculé avec groupBy/agg puis avec une vue temporaire et spark.sql. Le script vérifie l’égalité DataFrame/SQL ; la comparaison aux résultats RDD doit porter sur le même historique.')
p('La jointure gauche conserve les commandes dont le restaurant est absent du référentiel. Les catégories manquantes deviennent « Non référencé » pour le CA par ville et catégorie. Les quatre statuts restent dans Silver ; le filtre DELIVERED est appliqué uniquement aux indicateurs concernés. Le résultat enrichi est écrit en Parquet dans s3a://lake/silver/orders_history/, partitionné par city, puis relu.')
h('Lecture du plan explain(True) existant')
p('Parsed Logical Plan montre la jointure gauche sur restaurant_id et le hint broadcast. Analyzed Logical Plan résout les colonnes et leurs types. Optimized Logical Plan traduit notamment le dédoublonnage en agrégations et prépare les opérations avant l’exécution. Le plan physique du fichier fourni contient BroadcastHashJoin, LeftOuter, BuildRight : le référentiel est diffusé aux Executors.')
p('BroadcastExchange construit la relation diffusée. Exchange hashpartitioning(order_id, status, 4) correspond au regroupement nécessaire au dédoublonnage. La stratégie broadcast est explicitement demandée dans le code ; elle ne démontre pas une sélection automatique par Catalyst.')
h('UDF et expression native')
p('distance_band retourne court si la distance est inférieure à 2 km, moyen entre 2 et 5 km inclus, et long au-delà ; les valeurs nulles restent nulles. La version when/otherwise est visible par Catalyst et exécutée dans le moteur Spark. L’UDF Python impose des échanges avec le processus Python et limite certaines optimisations. Un avantage de la version native est attendu, mais son amplitude doit être mesurée.')
table([['API', 'Typage et optimisation'], ['RDD Python', 'Objets Python ; fonctions arbitraires ; pas d’optimisation relationnelle Catalyst.'], ['DataFrame PySpark', 'Schéma de colonnes vérifié à l’analyse ; optimisation Catalyst et moteur Tungsten.'], ['Dataset Scala/Java', 'Typage statique avec encoders ; optimisations structurées. Pas d’API Dataset typée équivalente en PySpark.']], [130,370])
p('measure effectue trois passages et enregistre leur médiane. Aucun temps Spark n’est disponible dans les pièces locales. Les comparaisons doivent préciser les effets du cache, du démarrage et des lectures : elles ne peuvent pas conclure à un gain universel. À joindre : métriques, CA par catégorie, capture du DAG P3 et listing MinIO des partitions Parquet.')

page('Partie 4 — GraphFrames et interprétation')
p('Le graphe est biparti et orienté client vers restaurant. Les sommets portent id et type ; les restaurants ont aussi name, city et category. Une arête par couple (client, restaurant) contient src, dst, commandes et montant_centimes. Seules les livraisons Silver sont utilisées. Les restaurants absents du référentiel sont écartés des arêtes et comptabilisés séparément.')
h('Degrés, PageRank et composantes')
p('inDegrees compte les clients distincts par restaurant ; outDegrees compte les restaurants distincts par client. PageRank utilise resetProbability=0.15 et maxIter=10. Il dépend de la structure des liens et des degrés sortants des clients, alors que le top 5 RDD compte toutes les commandes livrées. Les poids commandes et montant_centimes ne sont pas exploités par cet appel PageRank : les deux classements peuvent donc différer.')
p('Le graphe orienté ne comporte pas de liens retour depuis les restaurants : son PageRank doit être interprété dans ce cadre. Les composantes connexes décrivent la connectivité en ignorant le sens des arêtes. Le code configure un checkpoint partagé puis utilise connectedComponents(algorithm="graphx"). Le nombre de sommets, d’arêtes, de composantes et la taille maximale restent à relever dans artifacts/partie_4.json.')
h('Motifs et recommandation')
p('Le motif (c)-[e1]-&gt;(r1); (c)-[e2]-&gt;(r2), filtré sur une catégorie identique, repère un client ayant fréquenté deux restaurants de la même catégorie. La condition r1.id &lt; r2.id évite les permutations. La recommandation cherche un restaurant non visité, dans une ville et une catégorie des motifs du client, puis privilégie son degré entrant. Aucun résultat n’est garanti si aucun candidat n’est disponible.')
h('GraphX, GraphFrames et échanges de messages')
p('GraphX repose sur les RDD et Graph[VD, ED] dans l’écosystème Scala ; il fournit une API Pregel. GraphFrames représente sommets et arêtes comme des DataFrames et expose notamment les motifs et une API Python. Les opérations relationnelles bénéficient de Catalyst ; certains algorithmes, dont celui de composantes choisi ici, utilisent GraphX.')
p('Pregel procède par super-étapes : les sommets reçoivent des messages, mettent à jour leur état puis en envoient à leurs voisins, jusqu’à convergence ou limite d’itérations. Ce modèle explique l’itération de PageRank. aggregateMessages exprime un envoi et une agrégation sur les arêtes ; un appel isolé ne constitue pas à lui seul toute une boucle Pregel. Ici le montant de chaque arête est envoyé à sa destination puis sommé. Le script compare les résultats avec groupBy(dst) dans les deux sens via exceptAll.')

page('Résultats conservés et pièces de remise')
p('Le CSV déjà présent contient 200 restaurants. Sa somme vaut 2 283 683,50 MAD. Il est présenté comme un fichier de résultats existant, sans prétendre que GraphFrames a été exécuté pendant cette préparation.')
table([['Restaurant', 'CA du CSV (MAD)']] + [[r['restaurant_id'], r['ca_mad']] for r in sorted(csv_rows,key=lambda r:-int(r['ca_centimes']))[:10]], [250,250])
p('Ce tableau classe les restaurants par chiffre d’affaires : il ne remplace pas le top 10 PageRank ni le classement par degré demandés. La somme du CSV ' + ('correspond' if csv_equal else 'ne correspond pas') + ' à la somme du contrôle Python généré pour ce rapport ; cette comparaison globale ne vérifie pas à elle seule chaque restaurant ni aggregateMessages.')
h('Pièces encore nécessaires pour finaliser le rendu')
p('1. Captures réelles : Master avec deux Workers ; bucket lake ; DAG et stages des parties 2 et 3 ; explain(True) ; top 10 PageRank et nombre de composantes ; mc ls --recursive montrant Bronze et Silver pour ce jalon.')
p('2. Sorties artifacts/partie_1.json à partie_4.json : paramètres du cluster, temps mesurés, résultats détaillés, top degrés/PageRank, motifs et vérification des messages. Compléter le rapport avec ces observations et la comparaison effective PageRank/top 5.')
p('3. Vérifier que le dépôt distant contient le code remis et qu’il est accessible au professeur. Le lien cité est celui du remote local, dont l’accessibilité n’a pas été vérifiée. Le sujet prévoit un binôme ; ajouter le second nom si applicable.')
h('Références du travail')
p('Sujet : Projet_EcosystemeBigData2.pdf, sections 3.1 à 3.4 et 4.1. Sources fournies : FastFood_files.zip (producer.py, restaurants.json). Implémentation et preuves disponibles : scripts locaux, README.md, resultats/explain_jointure.txt, resultats/ca_restaurants_graphframes.csv. Contrôle : livraison/controle_reference.json et historique inclus dans l’archive.')

def footer(canvas, doc):
    canvas.setFont('Helvetica', 8)
    canvas.setFillColor(colors.grey)
    canvas.drawString(42, 24, 'FastFood.ma | Jalon 1 | Aymane Sebbagh')
    canvas.drawRightString(553, 24, str(doc.page))

pdf = OUT / 'Rapport_Jalon_1_FastFood.pdf'
SimpleDocTemplate(str(pdf), pagesize=(595.28,841.89), rightMargin=42,leftMargin=42,topMargin=38,bottomMargin=42).build(story,onFirstPage=footer,onLaterPages=footer)

check = '''JALON 1 — PRÉPARATION DE REMISE

Le rapport PDF et le code couvrent les parties 1 à 4.
Le rendu reste à compléter avec les preuves d'exécution Spark obligatoires.
Docker n'était pas disponible pendant la préparation.

À faire sur une machine avec Docker :
1. Suivre README.md pour lancer le cluster et les parties 1 à 4.
2. Conserver artifacts/partie_1.json à partie_4.json et partie_3_explain.txt.
3. Capturer Master (2 Workers ALIVE), MinIO lake, DAG/stages P2 et P3,
   explain(True), top 10 PageRank, composantes et listing Bronze/Silver.
4. Ajouter les captures et résultats mesurés dans le rapport (10 pages maximum).
5. Vérifier le dépôt Git et ajouter le second membre du binôme si applicable.

Dépôt configuré : https://github.com/Aymaneeeeeee/fastfood-ma-jalon-1
Son accessibilité n'a pas été vérifiée ; aucun push effectué.

L'historique de l'archive provient du générateur fourni, graine 42, 50 000 événements.
controle_reference.json est un contrôle Python indépendant, pas une sortie Spark.
resultats/ contient les deux pièces préexistantes, non régénérées avec Spark ici.
'''
(OUT / 'AVANT_ENVOI.txt').write_text(check,encoding='utf-8')
files = ['README.md','docker-compose.yml','Dockerfile','storage.sh','common.py','partie_1_cluster.py','partie_2_rdd.py','partie_3_dataframes.py','partie_4_graphframes.py','producer.py','restaurants.json','.dockerignore','.gitignore','.gitattributes','resultats/explain_jointure.txt','resultats/ca_restaurants_graphframes.csv']
with zipfile.ZipFile(OUT / 'Jalon_1_FastFood_Aymane_Sebbagh.zip','w',zipfile.ZIP_DEFLATED) as z:
    for f in files:
        z.write(ROOT/f, 'Jalon_1_FastFood/'+f)
    for f in [pdf.name,'AVANT_ENVOI.txt','controle_reference.json','orders_history.jsonl']:
        z.write(OUT/f, 'Jalon_1_FastFood/'+f)
for f in ROOT.glob('*.py'):
    ast.parse(f.read_text(encoding='utf-8'),filename=f.name)
print(json.dumps(reference,ensure_ascii=True))
print('PDF et archive produits ; syntaxe des scripts Python vérifiée.')
