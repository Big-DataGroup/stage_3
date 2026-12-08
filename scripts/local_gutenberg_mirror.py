#!/usr/bin/env python3
"""Espejo local y determinista de Project Gutenberg para pruebas y benchmarks.

Sirve /cache/epub/<id>/pg<id>.txt con la misma estructura que Gutenberg
(cabecera, marcador START, cuerpo, marcador END). El contenido depende solo del
id del libro, asi que todos los nodos y todas las ejecuciones obtienen
exactamente los mismos documentos (dataset reproducible).

Uso:
    python scripts/local_gutenberg_mirror.py --port 9000
Y arrancar los workers con:
    --gutenberg-url=http://<ip-de-esta-maquina>:9000
Solo libreria estandar de Python 3.
"""
import argparse
import random
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

AUTHORS = ["Lewis Carroll", "Jane Austen", "Mary Shelley", "Herman Melville", "Bram Stoker"]
LANGUAGES = ["English", "English", "English", "Spanish", "French"]
TOPICS = ["alice", "darcy", "monster", "whale", "dracula", "garden", "river", "castle",
          "letter", "winter", "ship", "mirror", "forest", "music", "storm", "bridge"]
COMMON = ("the of and to in that was it his her with as for had you not be on at by "
          "this which from they were or an but all she said one would there").split()
MAX_ID = 100000


def build_book(book_id: int) -> str:
    rng = random.Random(book_id)
    author = AUTHORS[book_id % len(AUTHORS)]
    language = LANGUAGES[book_id % len(LANGUAGES)]
    year = 1990 + book_id % 30
    main_topic = TOPICS[book_id % len(TOPICS)]
    header = (
        "The Project Gutenberg eBook (local test copy)\n\n"
        f"Title: Test Book {book_id} about {main_topic}\n"
        f"Author: {author}\n"
        f"Release Date: January 1, {year} [eBook #{book_id}]\n"
        f"Language: {language}\n\n"
    )
    # Cada libro tiene su tema principal, dos secundarios fijos y un termino unico
    # (bk<id>): las consultas devuelven conjuntos distintos y se puede comprobar
    # que dos disenos devuelven exactamente lo mismo.
    others = [t for t in TOPICS if t != main_topic]
    secondary = rng.sample(others, 2)
    words = [rng.choice(COMMON) for _ in range(3000)]
    words[:40] = [main_topic] * 40
    for i, topic in enumerate(secondary):
        words[100 + i * 30: 110 + i * 30] = [topic] * 10
    words[500] = f"bk{book_id}"
    body = " ".join(words)
    return (header + "*** START OF THE PROJECT GUTENBERG EBOOK TEST ***\n\n"
            + body + "\n\n*** END OF THE PROJECT GUTENBERG EBOOK TEST ***\n")


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        match = re.fullmatch(r"/cache/epub/(\d+)/pg(\d+)\.txt", self.path)
        if not match or match.group(1) != match.group(2) or not 0 < int(match.group(1)) <= MAX_ID:
            self.send_error(404)
            return
        payload = build_book(int(match.group(1))).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, fmt, *args):
        print("mirror:", fmt % args)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=9000)
    args = parser.parse_args()
    print(f"Espejo local en http://0.0.0.0:{args.port} (ids 1..{MAX_ID})")
    ThreadingHTTPServer(("0.0.0.0", args.port), Handler).serve_forever()
