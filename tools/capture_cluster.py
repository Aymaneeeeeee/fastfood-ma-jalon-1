"""Capture real cluster UI and readable evidence pages from real command output."""
import html
import json
from pathlib import Path
from playwright.sync_api import sync_playwright

root = Path('artifacts')
out = root/'screenshots'
out.mkdir(exist_ok=True)
with sync_playwright() as p:
    browser = p.chromium.launch()
    page = browser.new_page(viewport={'width':1440,'height':1000})
    page.goto('http://127.0.0.1:8080')
    page.screenshot(path=str(out/'spark-master.png'), full_page=True)
    page.goto('http://127.0.0.1:18080')
    page.screenshot(path=str(out/'spark-history.png'), full_page=True)
    # Finished Spark History applications retain the jobs/stages UI.
    apps = page.request.get('http://127.0.0.1:18080/api/v1/applications').json()
    for app in apps:
        for part in ('Partie 2', 'Partie 3'):
            if part in app.get('name',''):
                page.goto(f'http://127.0.0.1:18080/history/{app["id"]}/jobs/')
                page.screenshot(path=str(out/('spark-'+part.replace(' ','-')+'-jobs.png')),full_page=True)
                links=page.locator('a[href*="job/?id="]')
                if links.count():
                    links.first.click()
                    dag=page.get_by_text('DAG Visualization',exact=False)
                    if dag.count(): dag.first.click()
                    page.screenshot(path=str(out/('spark-'+part.replace(' ','-')+'-dag.png')),full_page=True)
    for file in ('partie_3_explain.txt','partie_4_graphframes.log','partie_5_console.log','lake_listing.txt','delta_history.log','consumer_groups_describe.txt','recovery_validation.json'):
        path=root/file
        if not path.exists():
            continue
        text=path.read_text(errors='replace')
        # Preserve all evidence in source logs; bounded excerpts keep captures readable.
        if file=='partie_5_console.log':
            lines=text.splitlines()
            start=next((i for i,l in enumerate(lines) if 'Batch:' in l),0)
            text='\n'.join(lines[start:start+180])
        elif file=='partie_4_graphframes.log':
            lines=text.splitlines()
            start=next((i for i,l in enumerate(lines) if 'Top 10' in l),0)
            text='\n'.join(lines[start:start+160])
        else:
            text=text[-18000:]
        page.set_content(f'<html><head><meta charset="utf-8"><style>body{{background:#102e27;color:#e0edd9;font:15px monospace;padding:32px}}h1{{font:26px sans-serif;color:#c4f172}}pre{{white-space:pre-wrap;line-height:1.6}}</style></head><body><h1>FastFood.ma · {html.escape(file)}</h1><p>Sortie réelle de la validation Docker · extrait</p><pre>{html.escape(text)}</pre></body></html>')
        page.screenshot(path=str(out/(path.stem+'.png')),full_page=True)
    browser.close()
