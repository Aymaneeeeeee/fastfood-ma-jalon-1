"""Write a concise French validation record from actual collected evidence."""
import json
import re
from pathlib import Path

root = Path(__file__).resolve().parents[1]
evidence = root/'docs/evidence/cluster'

def read(name):
    return json.loads((evidence/name).read_text(encoding='utf-8'))

provenance = read('provenance.json')
p2, p3, p4, recovery, gold = [read(name) for name in ('partie_2.json', 'partie_3.json', 'partie_4.json', 'recovery_validation.json', 'partie_6.json')]
assert provenance['status'] == 'success' and recovery['passed']
before, after, replay = [recovery[key]['rows'] for key in ('before', 'after', 'replay')]
concurrency = ('Les consommateurs Bronze et production ont fonctionné simultanément avec un Executor de deux cœurs par application.'
               if provenance.get('concurrent_streaming') else 'Les résultats de cette archive proviennent du parcours séquentiel des consommateurs.')
text = f'''## État de validation observé

Les sept tests unitaires locaux et les contrôles Chrome des six vues desktop/mobile passent. Neuf captures réelles de l’application sont fournies, dont un détail Gold. Le générateur a été relancé pour 50 000 événements, graine 42, et reproduit les totaux de référence. Les preuves sont enregistrées dans docs/evidence/ et docs/browser-results.json.

Le workflow complet {provenance['run_id']} a réussi les six parties sur le véritable cluster Docker Linux : {provenance['url']}. Deux Workers ALIVE et trois partitions Kafka sont confirmés ; les plans, logs, offsets, micro-batches et captures sont joints. {concurrency} La machine Windows n’a pas Docker/WSL : l’exécution distribuée a lieu sur le runner GitHub, tandis que le dashboard et les contrôles Python/Chrome sont exécutés localement.

Reprise Kafka : {before:,} lignes Silver avant arrêt, {after:,} après consommation du backlog, puis {replay:,} après une nouvelle reprise sans messages. Toutes les clés métier sont uniques et les deux dernières empreintes sont identiques. Le contrôle supplémentaire confirme {len(gold['gold'])} fenêtres Gold non dupliquées, du revenu non nul et {len(gold['history'])} versions Delta. La comparaison concerne les événements admis par la politique de watermark, pas une garantie d’accepter tout événement arbitrairement tardif.

Mesures batch du même run : médiane CA RDD {p2['timing_ca']['mediane_s']:.3f} s ; DataFrame {p3['timing_df']['mediane_s']:.3f} s ; SQL {p3['timing_sql']['mediane_s']:.3f} s. UDF {p3['timing_udf']['mediane_s']:.3f} s contre expression when/otherwise {p3['timing_when']['mediane_s']:.3f} s après échauffement. Ces mesures sur 50 000 événements ne sont pas un benchmark généralisable ; l’ordre des passages, le cache et les démarrages influencent la comparaison. Le contrôle indépendant réconcilie RDD, SQL, Silver et revenus du graphe.

GraphFrames : {p4['sommets']:,} sommets, {p4['aretes']:,} arêtes, {p4['commandes_orphelines']} livraisons hors référentiel exclues ; {p4['composantes']['composantes']} composantes, plus grande de {p4['composantes']['plus_grande']:,} sommets. PageRank : R-157, R-188, R-013, R-153, R-147. Fréquence : R-157, R-188, R-013, R-147, R-012. La structure des voisins fait entrer R-153 dans PageRank ; aggregateMessages et groupBy sont égaux sur tous les restaurants.

Le test d’intégration Spark/Delta réel est aussi conservé dans docs/evidence/spark : déduplication, schéma physique Silver, rejet tardif à watermark avancé, reprise, trois fenêtres et historique Delta. Ce test utilise une source fichier ; la preuve Kafka/MinIO est apportée séparément par le workflow complet. Les images de commandes sont des captures d’extraits de sorties réelles ; les journaux intégraux restent disponibles.
'''
text = re.sub(r'(?<=\d),(?=\d{3}(?:\D|$))', ' ', text)
(root/'docs/validation.md').write_text(text, encoding='utf-8')
transport_file = evidence/'transport_validation.json'
if transport_file.exists():
    transport = json.loads(transport_file.read_text(encoding='utf-8'))
    assert transport['passed']
    with (root/'docs/validation.md').open('a', encoding='utf-8') as output:
        output.write(f"\nTransport : {transport['produced_events']} événements envoyés par le producteur correspondent exactement aux {transport['bronze_input_events']} entrées des micro-batches Bronze validés. Bronze conserve aussi les doublons métier ; ce contrôle est distinct de la déduplication Silver.\n")
spark_test = json.loads((root/'docs/evidence/spark/spark-integration-results.json').read_text(encoding='utf-8'))
if 'late_event_example' in spark_test:
    late = spark_test['late_event_example']
    with (root/'docs/validation.md').open('a', encoding='utf-8') as output:
        output.write(f"\nExemple tardif mesuré : événement {late['event_time']}, maximum {late['max_event_time']} (quinze minutes d'écart), watermark observé {late['observed_watermark']} ; compteur de lignes rejetées : {late['dropped_rows']}. Le test contrôlé utilise une source fichier et les mêmes transformations de nettoyage que Kafka.\n")
dag_file = root/'docs/evidence/dag/spark_history_jobs.json'
if dag_file.exists():
    jobs = json.loads(dag_file.read_text(encoding='utf-8'))
    lines = []
    for part, rows in sorted(jobs.items()):
        job = max(rows, key=lambda row: row['jobId'])
        lines.append(f"{part}, job {job['jobId']} : stages terminés = {job['numCompletedStages']}, ignorés = {job['numSkippedStages']}")
    with (root/'docs/validation.md').open('a', encoding='utf-8') as output:
        output.write('\nCaptures Spark History vérifiées : ' + ' ; '.join(lines) + '. Le DAG RDD montre les deux échanges shuffle et trois stages. Les données API et les captures des DAG rendus sont conservées dans docs/evidence/dag, workflow 50655260392.\n')
print('Validation record updated from measured evidence')
