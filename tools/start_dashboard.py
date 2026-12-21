"""Start the dashboard and open a browser after the server is listening."""
import sys
import webbrowser
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dashboard import Handler, ThreadingHTTPServer


def main():
    try:
        server = ThreadingHTTPServer(('127.0.0.1', 8000), Handler)
    except OSError:
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    with server:
        url = f'http://127.0.0.1:{server.server_port}'
        print(f'FastFood.ma : {url}', flush=True)
        webbrowser.open(url)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == '__main__':
    main()
