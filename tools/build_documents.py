"""Generate the French report and slide deck from repository evidence."""
from pathlib import Path
from xml.sax.saxutils import escape
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Image, PageBreak, Table, TableStyle
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.lib import colors
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / 'docs'
styles = getSampleStyleSheet()
for regular, bold in [(Path('C:/Windows/Fonts/arial.ttf'), Path('C:/Windows/Fonts/arialbd.ttf')),
                      (Path('/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf'), Path('/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf'))]:
    if regular.exists() and bold.exists():
        pdfmetrics.registerFont(TTFont('FastFoodBody', str(regular)))
        pdfmetrics.registerFont(TTFont('FastFoodBold', str(bold)))
        for name in ('Normal', 'Title', 'Heading1', 'Heading2'):
            styles[name].fontName = 'FastFoodBody' if name == 'Normal' else 'FastFoodBold'
        break
styles['Normal'].fontSize = 10
styles['Normal'].leading = 13
styles['Normal'].spaceAfter = 6
styles['Title'].textColor = colors.HexColor('#173f30')
styles['Heading2'].textColor = colors.HexColor('#173f30')
story = []
source = '\n\n'.join((DOCS / name).read_text(encoding='utf-8') for name in ('rapport.md', 'theorie.md', 'validation.md'))
for paragraph in source.split('\n\n'):
    if paragraph.startswith('Ville |'):
        rows = [[Paragraph(escape(cell.strip()), styles['Normal']) for cell in line.split('|')]
                for line in paragraph.splitlines() if not line.startswith('---')]
        table = Table(rows, colWidths=[190, 115, 175], repeatRows=1)
        table.setStyle(TableStyle([('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#eaf1dd')),
                                   ('BOTTOMPADDING', (0,0), (-1,-1), 7),
                                   ('TOPPADDING', (0,0), (-1,-1), 7),
                                   ('LINEBELOW', (0,0), (-1,-1), .3, colors.HexColor('#dfe6dd'))]))
        story.append(table)
        story.append(Spacer(1, 10))
        continue
    if paragraph.startswith('# '):
        style, paragraph = 'Title', paragraph[2:]
    elif paragraph.startswith('## '):
        style, paragraph = 'Heading2', paragraph[3:]
    else:
        style = 'Normal'
    story.append(Paragraph(escape(paragraph).replace('\n', '<br/>'), styles[style]))
story.append(PageBreak())
story.append(Paragraph('Captures réelles de l’application et du cluster', styles['Title']))
figures = [(DOCS/'screenshots'/name, title) for name, title in (
    ('01-vue-ensemble.png', 'Vue d’ensemble'),
    ('08-graphes.png', 'GraphFrames : résultats mesurés'),
    ('09-kpi-gold.png', 'Delta Gold : fenêtres mesurées'))]
figures += [(DOCS/'evidence/dag/screenshots'/name, title) for name, title in (
    ('spark-Partie-2-dag.png', 'Partie 2 : DAG RDD, trois stages et deux shuffles'),
    ('spark-Partie-3-dag.png', 'Partie 3 : DAG et stages SQL / DataFrames'))
    if (DOCS/'evidence/dag/screenshots'/name).exists()]
for index, (path, title) in enumerate(figures):
    if index:
        story.append(PageBreak())
    story.append(Paragraph(title, styles['Heading2']))
    image = Image(str(path))
    ratio = min(480/image.imageWidth, 620/image.imageHeight)
    image.drawWidth, image.drawHeight = image.imageWidth*ratio, image.imageHeight*ratio
    story.append(image)

def footer(canvas, doc):
    canvas.setFont('Helvetica', 8)
    canvas.setFillColor(colors.HexColor('#7b8b72'))
    canvas.drawString(42, 25, f'FastFood.ma · Aymane Sebbagh · Projet complet                               {doc.page}')

SimpleDocTemplate(str(DOCS/'Rapport_FastFood_ma.pdf'), author='Aymane Sebbagh',
                  title='FastFood.ma — Pipeline Big Data complet', leftMargin=42, rightMargin=42,
                  topMargin=36, bottomMargin=42).build(story, onFirstPage=footer, onLaterPages=footer)

prs = Presentation()
prs.core_properties.author = 'Aymane Sebbagh'
prs.core_properties.title = 'FastFood.ma — Pipeline Big Data complet'
prs.core_properties.subject = 'Écosystème Big Data 2 · EMSI · Parties 1 à 6'
prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
GREEN = RGBColor.from_string('143D2D')

def text(slide, x, y, w, h, value, size=22, color=GREEN, bold=False):
    box = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    frame = box.text_frame
    frame.word_wrap = True
    for i, line in enumerate(value.split('\n')):
        p = frame.paragraphs[0] if i == 0 else frame.add_paragraph()
        p.text = line
        p.font.size, p.font.bold, p.font.color.rgb = Pt(size), bold, color
        p.space_after = Pt(18)

def slide(title, body='', screenshot=None, notes=''):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    s.background.fill.solid()
    s.background.fill.fore_color.rgb = RGBColor.from_string('F4F7EF')
    text(s, .55, .25, 12, .4, 'FASTFOOD.MA  /  ÉCOSYSTÈME BIG DATA 2', 12)
    text(s, .55, .85, 12, .8, title, 32, bold=True)
    if screenshot:
        from PIL import Image as PILImage
        path = DOCS/'screenshots'/screenshot
        with PILImage.open(path) as image:
            iw, ih = image.size
        scale = min(11.8/iw, 5.1/ih)
        s.shapes.add_picture(str(path), Inches((13.333-iw*scale)/2), Inches(1.8), width=Inches(iw*scale), height=Inches(ih*scale))
    else:
        text(s, .7, 2.1, 11.8, 4.4, body, 23)
    text(s, .6, 7.05, 12, .3, f'Aymane Sebbagh · 5SDIA G7 · EMSI 2026–2027                                           {len(prs.slides):02}', 10)
    s.notes_slide.notes_text_frame.text = notes or body or title

slide('De chaque commande à une décision.', 'Observatoire analytique FastFood.ma\nProjet complet · Parties 1 à 6 · Deux jalons\nBatch, graphes, streaming Kafka et Delta Lake')
slide('Le besoin : rendre l’historique lisible.', 'Suivre le chiffre d’affaires livré et le panier moyen.\nComparer quatre villes et les restaurants.\nIdentifier les doublons et les données hors référentiel.\nExplorer les relations entre clients et restaurants.')
slide('Un historique simulé, des règles explicites.', '50 000 événements · 200 restaurants référencés\nDédoublonnage : (order_id, status)\nCA : DELIVERED, une fois par commande, sommes en centimes\nDates UTC · historique synthétique · graine 42')
slide('Architecture : Bronze → Silver → Gold.', 'Production JSONL / Kafka → MinIO Bronze\nSpark : un Master, deux Workers → Silver Parquet par ville/date\nRDD, SQL et GraphFrames : analyses batch\nStructured Streaming → fenêtres → Delta Lake Gold', notes='Les deux jalons sont implémentés. Les métriques réelles sont exportées vers le dashboard. Voir docs/validation.md pour les tests effectivement terminés.')
slide('Les traitements batch et graphes.', 'P1 · Connexion et contrôle du cluster\nP2 · RDD : CA, panier, top 5, lineage\nP3 · SQL / DataFrames : jointure, UDF, Parquet\nP4 · Graphes : degrés, PageRank, composantes et motifs')
slide('2 290 108 MAD de chiffre d’affaires livré.', '15 354 livraisons uniques · panier moyen : 149,15 MAD\n48 962 événements uniques · 1 038 doublons\nCasablanca : 1 001 411,50 MAD\nRabat : 542 624,00 MAD · Marrakech : 407 148,00 MAD\nTanger : 338 924,50 MAD', notes='Résultats Python locaux concordant avec controle_reference.json. Ces valeurs ne sont pas une nouvelle exécution Spark. La dernière journée est partielle.')
slide('Une vue d’ensemble pour piloter.', screenshot='01-vue-ensemble.png', notes='Montrer les KPI, la courbe en MAD, les quatre villes et le top 5. La baisse du dernier jour correspond à une période partielle.')
slide('Rabat : filtrer, comparer, exporter.', screenshot='02-filtre-rabat.png', notes='Sélectionner Rabat : 3 533 livraisons. Exporter les restaurants ; revenue est en centimes de MAD. Réinitialiser les filtres.')
slide('La qualité reste visible.', screenshot='03-qualite.png', notes='Expliquer les doublons par couple commande/statut et la conservation des restaurants hors référentiel. Les statuts de la vue qualité sont des comptes, pas des montants.')
slide('Le graphe révèle les relations.', screenshot='08-graphes.png', notes='Résultats réellement calculés par GraphFrames : 7 138 sommets, 13 006 arêtes, 16 composantes. Le top PageRank diffère du top commandes, notamment R-153.')
slide('Partie 5 : Kafka devient une table infinie.', 'readStream Kafka → from_json → colonnes typées\nConsole append + Bronze JSON brut + comptes complete\nMicro-batches de 5 secondes · watermark de 10 minutes\nOffsets, débits et rejets tardifs exportés par Spark')
slide('Partie 6 : des résultats durables.', 'Déduplication bornée → jointure statique → Silver Parquet\nTumbling 10 min : commandes et CA → Delta Gold\nSliding 10 min / 5 min : taux d’annulation\nSession 5 min par livreur : activité observée', notes='La déduplication utilise dropDuplicatesWithinWatermark, API Spark 3.5. Les fenêtres lisent Silver dans des requêtes indépendantes. Le taux concerne les statuts terminaux.')
slide('Delta Gold dans l’observatoire.', screenshot='09-kpi-gold.png', notes='Capture réelle des cinq dernières lignes publiées. Commandes = CREATED ; CA = DELIVERED. La table provient du job Spark, pas du calcul Python batch. Les horodatages UTC sont ceux du temps simulé accéléré.')
slide('Arrêter, accumuler, reprendre.', 'Arrêter les consommateurs ; producteur actif deux minutes.\nReprendre avec les mêmes checkpoints.\nComparer comptes et empreintes Silver.\nRejouer sans nouveaux messages : résultats inchangés.\nDESCRIBE HISTORY : versions transactionnelles Gold.', notes='Spark stocke ses offsets dans le checkpoint, pas dans les commits de consumer groups. Console seule ne garantit pas une écriture exactement une fois. Les données tardives restent soumises à la politique de watermark.')
slide('Validation et démonstration en dix minutes.', '7 tests unitaires + vérifications Chrome desktop/mobile\nTest Spark réel : reprise, rejets tardifs, trois fenêtres, Delta\nWorkflow Docker : six parties et captures obligatoires\nÉtat exact et preuves : docs/validation.md\nDémo : batch → graphe → streaming → reprise → Delta')
prs.save(DOCS/'Presentation_FastFood_ma.pptx')
print(f'Generated report and {len(prs.slides)} slides in {DOCS}')
