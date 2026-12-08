#!/usr/bin/env python3
"""
Baixa os arquivos públicos do CNPJ diretamente do compartilhamento da Receita Federal.

O portal https://arquivos.receitafederal.gov.br/index.php/s/YggdBLfdninEJX9 é um
compartilhamento público Nextcloud. Ele aceita WebDAV usando o token do link como
usuário e senha vazia, o que permite listar as competências e baixar os ZIPs sem
interação manual.

Uso (no host, só biblioteca padrão do Python 3):
    python app/download_cnpj.py --listar
    python app/download_cnpj.py --competencia 2026-11 --listar
    python app/download_cnpj.py --competencia 2026-11 --destino dados/raw

Ou dentro do container Spark:
    docker compose --profile tools run --rm --entrypoint python3 spark-submit \
        /opt/cnpj/app/download_cnpj.py --competencia 2026-11 --destino /data/raw

O download é retomável: arquivos completos são pulados e arquivos parciais
(.part) continuam de onde pararam.
"""
import argparse
import base64
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

SHARE_TOKEN = "YggdBLfdninEJX9"
WEBDAV_ROOT = "https://arquivos.receitafederal.gov.br/public.php/webdav/"
NS = {"d": "DAV:"}
CHUNK = 4 * 1024 * 1024

# Arquivos usados pelo ETL (app/etl_cnpj_go.py).
PREFIXOS_ETL = (
    "Estabelecimentos", "Empresas", "Socios", "Simples",
    "Cnaes", "Municipios", "Naturezas", "Qualificacoes", "Paises", "Motivos",
)


def auth_header():
    token = base64.b64encode(f"{SHARE_TOKEN}:".encode()).decode()
    return {"Authorization": f"Basic {token}"}


def propfind(path):
    """Lista um diretório do compartilhamento: [(nome, tamanho_em_bytes, é_diretório)]."""
    url = WEBDAV_ROOT + urllib.parse.quote(path)
    req = urllib.request.Request(url, method="PROPFIND",
                                 headers={**auth_header(), "Depth": "1"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        tree = ET.fromstring(resp.read())
    itens = []
    for r in tree.findall("d:response", NS):
        href = urllib.parse.unquote(r.find("d:href", NS).text)
        nome = href.rstrip("/").rsplit("/", 1)[-1]
        is_dir = r.find(".//d:resourcetype/d:collection", NS) is not None
        tam = r.find(".//d:getcontentlength", NS)
        itens.append((nome, int(tam.text) if tam is not None else 0, is_dir))
    return itens[1:]  # o primeiro item é o próprio diretório


def fmt(n):
    for unidade in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unidade}"
        n /= 1024
    return f"{n:.1f} TB"


def baixar(competencia, nome, tamanho, destino, tentativas=5):
    alvo = destino / nome
    if alvo.exists() and alvo.stat().st_size == tamanho:
        print(f"[pulado] {nome} ({fmt(tamanho)}) já está completo")
        return
    parcial = alvo.with_suffix(alvo.suffix + ".part")
    url = WEBDAV_ROOT + urllib.parse.quote(f"{competencia}/{nome}")

    for tentativa in range(1, tentativas + 1):
        inicio = parcial.stat().st_size if parcial.exists() else 0
        headers = auth_header()
        if inicio:
            headers["Range"] = f"bytes={inicio}-"
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=120) as resp:
                if inicio and resp.status != 206:
                    inicio = 0  # servidor ignorou o Range: recomeça
                modo = "ab" if inicio else "wb"
                baixado, t0, ultimo = inicio, time.time(), 0.0
                with parcial.open(modo) as f:
                    while True:
                        bloco = resp.read(CHUNK)
                        if not bloco:
                            break
                        f.write(bloco)
                        baixado += len(bloco)
                        agora = time.time()
                        if agora - ultimo > 5:
                            vel = (baixado - inicio) / max(agora - t0, 1e-6)
                            print(f"  {nome}: {fmt(baixado)} de {fmt(tamanho)} "
                                  f"({100 * baixado / tamanho:.0f}%, {fmt(vel)}/s)", flush=True)
                            ultimo = agora
            if parcial.stat().st_size != tamanho:
                raise IOError(f"tamanho final {parcial.stat().st_size} != {tamanho}")
            parcial.replace(alvo)
            print(f"[ok] {nome} ({fmt(tamanho)})")
            return
        except (urllib.error.URLError, IOError, TimeoutError) as exc:
            espera = 10 * tentativa
            print(f"[erro] {nome}: {exc}. Nova tentativa em {espera}s "
                  f"({tentativa}/{tentativas})", file=sys.stderr)
            time.sleep(espera)
    raise SystemExit(f"Falha ao baixar {nome} após {tentativas} tentativas.")


def main():
    p = argparse.ArgumentParser(description="Download dos dados abertos do CNPJ (Receita Federal).")
    p.add_argument("--competencia", help="AAAA-MM. Sem ela, lista as competências disponíveis.")
    p.add_argument("--destino", default="dados/raw", help="Pasta onde os ZIPs serão gravados.")
    p.add_argument("--listar", action="store_true", help="Só lista, sem baixar.")
    p.add_argument("--somente", nargs="*", default=None,
                   help="Prefixos a baixar (ex.: Cnaes Municipios). Padrão: todos os usados pelo ETL.")
    args = p.parse_args()

    if not args.competencia:
        comps = sorted(n for n, _, d in propfind("") if d)
        print("Competências disponíveis:", ", ".join(comps))
        print("Mais recente:", comps[-1] if comps else "nenhuma")
        return

    prefixos = tuple(args.somente) if args.somente else PREFIXOS_ETL
    arquivos = [(n, t) for n, t, d in propfind(args.competencia + "/")
                if not d and n.endswith(".zip") and n.startswith(prefixos)]
    if not arquivos:
        raise SystemExit(f"Nenhum arquivo encontrado para {args.competencia}.")

    total = sum(t for _, t in arquivos)
    print(f"Competência {args.competencia}: {len(arquivos)} arquivos, {fmt(total)} no total")
    for nome, tam in arquivos:
        print(f"  {nome:28s} {fmt(tam):>10s}")
    if args.listar:
        return

    destino = Path(args.destino)
    destino.mkdir(parents=True, exist_ok=True)
    antigos = {z.name for z in destino.glob("*.zip")} - {n for n, _ in arquivos}
    if antigos:
        print(f"[aviso] {destino} tem ZIPs que não são desta competência: "
              f"{', '.join(sorted(antigos))}. Não misture competências.", file=sys.stderr)
    for nome, tam in arquivos:
        baixar(args.competencia, nome, tam, destino)
    print("Download concluído.")


if __name__ == "__main__":
    main()
