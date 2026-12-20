"""Run against python dashboard.py; records real application screenshots."""
import json
import re
from pathlib import Path
from playwright.sync_api import sync_playwright

OUT = Path('docs/screenshots')
OUT.mkdir(parents=True, exist_ok=True)
errors = []
with sync_playwright() as p:
    browser = p.chromium.launch(channel='chrome', headless=True)
    page = browser.new_page(viewport={'width': 1440, 'height': 1100}, device_scale_factor=1, locale='fr-FR')
    page.on('pageerror', lambda e: errors.append(str(e)))
    page.goto('http://127.0.0.1:8000/')
    page.wait_for_selector('tbody tr')
    assert re.sub(r'\D', '', page.locator('.metric').nth(1).inner_text()) == '15354'
    page.screenshot(path=str(OUT / '01-vue-ensemble.png'), full_page=True)
    page.select_option('#city', 'Rabat')
    page.wait_for_function("document.querySelectorAll('tbody tr').length > 0 && [...document.querySelectorAll('tbody tr')].every(r=>r.innerText.includes('Rabat'))")
    assert re.sub(r'\D', '', page.locator('.metric').nth(1).inner_text()) == '3533'
    page.screenshot(path=str(OUT / '02-filtre-rabat.png'), full_page=True)
    with page.expect_download() as download:
        page.click('#export')
    content = download.value.path().read_text(encoding='utf-8-sig')
    assert 'Rabat' in content and 'Casablanca' not in content
    page.fill('#start', '2026-11-10')
    page.fill('#end', '2026-11-10')
    page.wait_for_function("document.querySelector('#notice').textContent === ''")
    page.click('#reset')
    page.wait_for_function("document.querySelector('.metric').textContent.includes('MAD') && document.querySelectorAll('.bar-row').length === 4")
    for name, file in [('quality','03-qualite.png'), ('architecture','04-architecture.png'), ('restaurants','05-restaurants.png')]:
        page.click(f'[data-view={name}]')
        page.screenshot(path=str(OUT / file), full_page=name != 'restaurants')
    for name, file in [('streaming','07-streaming-gold.png'),('graphs','08-graphes.png')]:
        page.click(f'[data-view={name}]')
        page.wait_for_function("!document.querySelector('#content').textContent.includes('Lecture des métriques')")
        page.screenshot(path=str(OUT / file), full_page=True)
        if name == 'streaming':
            page.set_viewport_size({'width':950, 'height':1100})
            page.locator('#content > article').last.screenshot(path=str(OUT / '09-kpi-gold.png'))
            page.set_viewport_size({'width':1440, 'height':1100})
    page.click('[data-view=overview]')
    page.fill('#start', '2099-01-01')
    page.wait_for_selector('.empty')
    assert 'Aucun' in page.locator('#content').inner_text()
    page.click('#reset')
    page.wait_for_selector('tbody tr')
    page.set_viewport_size({'width':390, 'height':844})
    assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
    page.screenshot(path=str(OUT / '06-mobile.png'), full_page=True)
    assert not errors, errors
    assert page.request.get('http://127.0.0.1:8000/missing').status == 404
    assert page.request.get('http://127.0.0.1:8000/health').status == 200
    browser.close()
Path('docs/browser-results.json').write_text(json.dumps({'passed': True, 'checks': ['desktop rendering', 'city filter Rabat', 'date filters', 'reset', 'filtered CSV download', 'all six navigation views', 'streaming and graph evidence views', 'empty results', 'mobile no overflow', 'no JavaScript errors', 'HTTP health and 404'], 'screenshots': 9}, indent=2), encoding='utf-8')
print('Browser checks passed; nine screenshots captured.')
