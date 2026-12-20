"""Download a run's artifacts with the existing Git credential helper, never log secrets."""
import argparse
import base64
import io
import json
import subprocess
import urllib.request
import zipfile
import time
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument('--run', required=True)
ap.add_argument('--dest', default='docs/evidence')
args = ap.parse_args()
credential = subprocess.run(['git', 'credential', 'fill'], input='protocol=https\nhost=github.com\n\n',
                            text=True, capture_output=True, check=True)
values = dict(line.split('=', 1) for line in credential.stdout.splitlines() if '=' in line)
auth = base64.b64encode(f"{values['username']}:{values['password']}".encode()).decode()
base = 'https://api.github.com/repos/Aymaneeeeeee/fastfood-ma-jalon-1'


def get(url):
    class Redirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
            redirected.remove_header('Authorization')
            return redirected
    url += ('&' if '?' in url else '?') + 'cache=' + str(time.time_ns())
    request = urllib.request.Request(url, headers={'Authorization': 'Basic '+auth, 'Accept': 'application/vnd.github+json'})
    with urllib.request.build_opener(Redirect()).open(request) as response:
        return response.read()


artifacts = json.loads(get(f'{base}/actions/runs/{args.run}/artifacts'))['artifacts']
destination = Path(args.dest).resolve()
destination.mkdir(parents=True, exist_ok=True)
for artifact in artifacts:
    archive = zipfile.ZipFile(io.BytesIO(get(artifact['archive_download_url'])))
    for entry in archive.infolist():
        target = (destination / entry.filename).resolve()
        if not target.is_relative_to(destination):
            raise ValueError('Artifact entry outside destination')
        if entry.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(archive.read(entry))
    print(f"Downloaded {artifact['name']} to {destination}")
