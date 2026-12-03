"""Scarico dei prezzi orari Alpaca (feed SIP, piano gratuito) per l'universo e caricamento su un dataset HF PRIVATO.

Decisioni (2026-11-30, PROGRESS.md):
  - barre 1Hour grezze (adjustment=raw), pre e post mercato compresi (4:00-20:00 ET). Le barre sono allineate
    all'orologio: la barra delle 9:00 ET contiene pre-mercato + apertura, quella delle 16:00 asta di chiusura + post;
  - per le rettifiche (split, dividendi) si salva solo un FATTORE giornaliero = close(all) / close(raw), dal 1Day
    scaricato nei due modi (1 pagina ciascuno). Prezzo rettificato = prezzo grezzo * fattore del giorno ET;
  - sempre asof=<asof della coppia> (col default Alpaca mappa il ticker sul titolare di OGGI);
  - si tengono solo barre con v > 0 (Alpaca riempie i giorni senza scambi con barre piatte a volume 0) e solo i
    giorni ET dentro [valid_from, valid_to];
  - timestamp in UTC = INIZIO della barra; colonna ts_et (America/New_York) aggiunta per comodita'.

Struttura del dataset (repo HF di tipo dataset, deve essere privato: i dati Alpaca sono per uso personale):
  meta/pairs.csv           coppie da scaricare: cik, symbol, asof, valid_from, valid_to e gruppo (da pairs_v2.csv)
  bars_1h/{cik}_{symbol}.parquet   barre orarie di una coppia
  adj_1d/{cik}_{symbol}.parquet    fattore di rettifica giornaliero della coppia
  meta/backup/             copie di pairs.csv e done.csv prima di ogni aggiornamento
  meta/pairs_removed.csv   coppie uscite dall'elenco (file di prezzi orfani: sono di un'altra societa')
  state/done.csv           coppie finite (anche quelle vuote) con numero di barre e pagine: chi c'e' non si riscarica

Comandi:
  python scripts/alpaca_bars_hf.py prepare --repo UTENTE/NOME     (in locale: carica meta/pairs.csv)
  python scripts/alpaca_bars_hf.py run --repo UTENTE/NOME --max-minutes 320   (GitHub Actions: un blocco, riprende)
  python scripts/alpaca_bars_hf.py status --repo UTENTE/NOME
  python scripts/alpaca_bars_hf.py run --local DIR --pairs-csv FILE --limit 3  (prova senza HF)

Chiavi solo da variabili d'ambiente: APCA_API_KEY_ID, APCA_API_SECRET_KEY, HF_TOKEN (o login locale di HF).
"""
import argparse
import io
import os
import sys
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
PAIRS_SRC = ROOT / "data/universe/pairs_v2.csv"
URL = "https://data.alpaca.markets/v2/stocks/{sym}/bars"
PAIR_COLS = ["cik", "symbol", "asof", "valid_from", "valid_to"]
DONE_COLS = PAIR_COLS + ["status", "n_bars", "n_pages", "first_ts", "last_ts", "n_adj_days", "n_adj_changes",
                         "finished_at"]
ET = "America/New_York"

_lock = threading.Lock()
_next = [0.0]
RATE = [180]  # richieste al minuto, limite del piano 200


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def throttle():
    """Limitatore globale fra i thread: una richiesta ogni 60/RATE secondi."""
    with _lock:
        now = time.time()
        wait_s = _next[0] - now
        _next[0] = max(now, _next[0]) + 60 / RATE[0]
    if wait_s > 0:
        time.sleep(wait_s)


def headers():
    return {"APCA-API-KEY-ID": os.environ["APCA_API_KEY_ID"],
            "APCA-API-SECRET-KEY": os.environ["APCA_API_SECRET_KEY"]}


class FetchError(Exception):
    pass


def get_bars(sym, params, deadline):
    """Tutte le pagine di una richiesta di barre. Ritorna (lista barre, numero pagine)."""
    p = dict(params, feed="sip", limit=10000)
    out, pages, tok = [], 0, None
    h = headers()
    while True:
        if tok:
            p["page_token"] = tok
        for attempt in range(8):
            if time.time() > deadline:
                raise TimeoutError
            throttle()
            try:
                r = requests.get(URL.format(sym=sym), headers=h, params=p, timeout=60)
            except requests.RequestException:
                time.sleep(5 * (attempt + 1))
                continue
            if r.status_code == 429:
                time.sleep(int(r.headers.get("Retry-After", 0) or 15) + 5 * attempt)
                continue
            if r.status_code >= 500:
                time.sleep(5 * (attempt + 1))
                continue
            if r.status_code != 200:
                raise FetchError(f"HTTP {r.status_code}: {r.text[:200]}")
            break
        else:
            raise FetchError("troppi tentativi falliti")
        pages += 1
        j = r.json()
        out.extend(j.get("bars") or [])
        tok = j.get("next_page_token")
        if not tok:
            return out, pages


def to_frame(bars):
    df = pd.DataFrame(bars, columns=["t", "o", "h", "l", "c", "v", "n", "vw"])
    df["t"] = pd.to_datetime(df["t"], utc=True)
    return df


def clip(df, pair):
    """Solo v > 0 e solo giorni ET dentro [valid_from, valid_to]."""
    d = df["t"].dt.tz_convert(ET).dt.strftime("%Y-%m-%d")
    keep = (df["v"] > 0) & (d >= pair["valid_from"]) & (d <= pair["valid_to"])
    return df[keep].reset_index(drop=True), d[keep].reset_index(drop=True)


def clean_factor(a):
    """ratio = close_all / close_raw e' rumoroso (close_all arrotondato al centesimo). Il fattore vero e' costante fra
    due date ex (split o dividendo): si spezza dove il salto di log(ratio) supera 3 volte il rumore massimo
    dell'arrotondamento (0,005 / close_all, minimo 0,02%) e in ogni tratto si usa la mediana."""
    import numpy as np
    a = a.sort_values("date").reset_index(drop=True)
    a["ratio"] = a["close_all"] / a["close_raw"]
    lr = np.log(a["ratio"])
    tol = np.maximum(3 * 0.005 / a["close_all"].clip(lower=0.01), 2e-4)
    seg = (lr.diff().abs() > tol).cumsum()
    a["factor"] = a.groupby(seg)["ratio"].transform("median")
    return a


def download_pair(pair, deadline):
    """Scarica una coppia. Ritorna (barre orarie, fattori giornalieri, riga di stato)."""
    sym = pair["symbol"]
    start = pair["valid_from"] + "T00:00:00Z"
    # +2 giorni: l'ultima barra ET (19:00) inizia a mezzanotte UTC del giorno dopo; il taglio vero e' clip()
    end = (pd.Timestamp(pair["valid_to"]) + pd.Timedelta(days=2)).strftime("%Y-%m-%dT00:00:00Z")
    base = {"start": start, "end": end, "asof": pair["asof"]}
    row = {k: pair[k] for k in PAIR_COLS}
    try:
        h_bars, h_pages = get_bars(sym, dict(base, timeframe="1Hour", adjustment="raw"), deadline)
        d_raw, p1 = get_bars(sym, dict(base, timeframe="1Day", adjustment="raw"), deadline)
        d_all, p2 = get_bars(sym, dict(base, timeframe="1Day", adjustment="all"), deadline)
    except (FetchError, ValueError, KeyError) as e:
        row.update(status=f"error: {type(e).__name__} {e!s:.150}")
        return None, None, row

    hb, _ = clip(to_frame(h_bars), pair)
    hb.insert(0, "ts_et", hb["t"].dt.tz_convert(ET))
    hb = hb.rename(columns={"t": "ts"})[["ts", "ts_et", "o", "h", "l", "c", "v", "n", "vw"]]
    hb.insert(0, "symbol", sym)
    hb.insert(0, "cik", int(pair["cik"]))

    raw, draw = clip(to_frame(d_raw), pair)
    alla, dall = clip(to_frame(d_all), pair)
    a = pd.DataFrame({"date": draw, "close_raw": raw["c"]}).merge(
        pd.DataFrame({"date": dall, "close_all": alla["c"]}), on="date", how="inner")
    a = clean_factor(a)
    ch = int((a["factor"].diff().fillna(0) != 0).sum())

    row.update(status="ok" if len(hb) else "empty", n_bars=len(hb), n_pages=h_pages + p1 + p2,
               first_ts=str(hb["ts"].min()) if len(hb) else "", last_ts=str(hb["ts"].max()) if len(hb) else "",
               n_adj_days=len(a), n_adj_changes=ch)
    return hb, a, row


def fname(pair):
    return f"{int(pair['cik'])}_{pair['symbol']}.parquet"


def key(df):
    return df["cik"].astype(int).astype(str) + "|" + df["symbol"] + "|" + df["asof"]


# ---------------------------------------------------------------- dove stanno i dati: HF o cartella locale

class Store:
    """Interfaccia minima: leggere un CSV, scrivere un lotto di file (atomico su HF)."""

    def __init__(self, repo=None, local=None):
        self.repo, self.local = repo, Path(local) if local else None
        if repo:
            from huggingface_hub import HfApi
            self.api = HfApi(token=os.environ.get("HF_TOKEN") or None)

    def ensure_private(self, create=False):
        if not self.repo:
            self.local.mkdir(parents=True, exist_ok=True)
            return
        if create:
            self.api.create_repo(self.repo, repo_type="dataset", private=True, exist_ok=True)
        info = self.api.repo_info(self.repo, repo_type="dataset")
        if not info.private:
            sys.exit(f"STOP: il dataset {self.repo} e' PUBBLICO. I dati Alpaca devono restare privati.")

    def read_csv(self, path):
        if not self.repo:
            f = self.local / path
            return pd.read_csv(f, dtype=str) if f.exists() else None
        if not self.api.file_exists(self.repo, path, repo_type="dataset"):
            return None
        from huggingface_hub import hf_hub_download
        f = hf_hub_download(self.repo, path, repo_type="dataset", token=self.api.token, force_download=True)
        return pd.read_csv(f, dtype=str)

    def put(self, files, message):
        """files: dict path_in_repo -> bytes."""
        if not self.repo:
            for p, b in files.items():
                (self.local / p).parent.mkdir(parents=True, exist_ok=True)
                (self.local / p).write_bytes(b)
            return
        from huggingface_hub import CommitOperationAdd
        ops = [CommitOperationAdd(path_in_repo=p, path_or_fileobj=b) for p, b in files.items()]
        for attempt in range(5):
            try:
                self.api.create_commit(self.repo, ops, commit_message=message, repo_type="dataset")
                return
            except Exception as e:  # rete o limite di commit di HF: si riprova
                log(f"commit HF fallito ({e!s:.120}), riprovo")
                time.sleep(30 * (attempt + 1))
        raise RuntimeError("commit HF fallito 5 volte")


def parquet_bytes(df):
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, compression="zstd")
    return buf.getvalue()


def csv_bytes(df):
    return df.to_csv(index=False).encode()


# ---------------------------------------------------------------- comandi

def cmd_prepare(args, store):
    """Aggiorna meta/pairs.csv SENZA perdere niente: backup del vecchio, coppie vecchie identiche, nuove in aggiunta.
    Una coppia attiva puo' uscire solo se elencata in --removed (cik, symbol): finisce in meta/pairs_removed.csv."""
    u = pd.read_csv(args.pairs_src, dtype=str)
    cols = PAIR_COLS + (["gruppo"] if "gruppo" in u else [])
    pairs = u[cols].drop_duplicates(PAIR_COLS).reset_index(drop=True)
    log(f"{args.pairs_src.name}: {len(pairs)} coppie, {pairs.cik.nunique()} CIK")
    if "gruppo" in pairs:
        log(f"per gruppo: {pairs.gruppo.value_counts().to_dict()}")
    if pairs[PAIR_COLS].isna().any().any():
        sys.exit("STOP: coppie con campi vuoti")
    if pairs.duplicated(["cik", "symbol"]).any():
        print(pairs[pairs.duplicated(["cik", "symbol"], keep=False)].to_string())
        sys.exit("STOP: stessa coppia (cik, symbol) due volte: il nome file non sarebbe unico.")
    store.ensure_private(create=not args.dry_run)
    old, done = store.read_csv("meta/pairs.csv"), store.read_csv("state/done.csv")
    files = {}
    stamp = time.strftime("%Y%m%d_%H%M%S")
    if old is not None:
        full = lambda d: set(map(tuple, d[PAIR_COLS].values))
        gone, added = full(old) - full(pairs), full(pairs) - full(old)
        log(f"elenco attuale: {len(old)} coppie; invariate {len(full(old) & full(pairs))}, nuove {len(added)}, "
            f"uscite {len(gone)}")
        allowed = set()
        if args.removed:
            allowed = set(map(tuple, pd.read_csv(args.removed, dtype=str)[["cik", "symbol"]].values))
        bad = [g for g in gone if g[:2] not in allowed]
        if bad:
            print(*bad[:20], sep=chr(10))
            sys.exit(f"STOP: {len(bad)} coppie esistenti sparirebbero o cambierebbero (asof o finestra).")
        oldfiles = {(c, y) for c, y, *_ in full(old)}
        redo = [a for a in added if a[:2] in oldfiles and a[:2] in allowed]  # finestra corretta: il file si rifa'
        clash = [a for a in added if a[:2] in oldfiles and a[:2] not in allowed]
        if clash:
            print(*clash[:20], sep=chr(10))
            sys.exit("STOP: coppie nuove con lo stesso nome file di una gia' scaricata: la sovrascriverebbero.")
        files[f"meta/backup/pairs_{stamp}.csv"] = csv_bytes(old)
        if done is not None:
            files[f"meta/backup/done_{stamp}.csv"] = csv_bytes(done)
        if redo:
            log(f"da riscaricare perche' la finestra e' cambiata: {redo}")
            if done is not None:
                done = done[[t not in {a[:2] for a in redo} for t in zip(done.cik, done.symbol)]]
                files["state/done.csv"] = csv_bytes(done)
        if gone:
            g = pd.DataFrame(sorted(gone), columns=PAIR_COLS).assign(removed_at=stamp)
            prev = store.read_csv("meta/pairs_removed.csv")
            files["meta/pairs_removed.csv"] = csv_bytes(pd.concat([prev, g]) if prev is not None else g)
    ok = done[~done.status.str.startswith("error")] if done is not None else pd.DataFrame(columns=DONE_COLS)
    todo = pairs[~key(pairs).isin(set(key(ok)))]
    days = (pd.to_datetime(todo.valid_to) - pd.to_datetime(todo.valid_from)).dt.days
    log(f"da scaricare con lo stato attuale: {len(todo)} coppie, {days.sum():,} giorni di calendario")
    files["meta/pairs.csv"] = csv_bytes(pairs)
    for p, b in files.items():
        log(f"   {'(prova) ' if args.dry_run else ''}{p}  {len(b) / 1e3:.0f} KB")
    if args.dry_run:
        log("--dry-run: niente caricato")
        return
    store.put(files, f"pairs: {len(pairs)} coppie")
    log("meta/pairs.csv caricato, con il backup del precedente")


def load_state(store, pairs_csv):
    pairs = pd.read_csv(pairs_csv, dtype=str) if pairs_csv else store.read_csv("meta/pairs.csv")
    if pairs is None:
        sys.exit("manca meta/pairs.csv: lancia prima 'prepare'")
    done = store.read_csv("state/done.csv")
    if done is None:
        done = pd.DataFrame(columns=DONE_COLS)
    ok = done[~done.status.str.startswith("error")]
    todo = pairs[~key(pairs).isin(set(key(ok)))].reset_index(drop=True)
    return pairs, done, todo


def cmd_status(args, store):
    pairs, done, todo = load_state(store, args.pairs_csv)
    log(f"coppie {len(pairs)}, finite {len(pairs) - len(todo)}, da fare {len(todo)}")
    if "gruppo" in pairs:
        log(f"da fare per gruppo: {todo.gruppo.value_counts().to_dict()}")
    if len(done):
        print(done.status.str.split(":").str[0].value_counts().to_string())
        n = pd.to_numeric(done.n_bars, errors="coerce")
        log(f"barre totali {n.sum():,.0f}")


def cmd_run(args, store):
    RATE[0] = args.rate
    t0 = time.time()
    deadline = t0 + args.max_minutes * 60
    store.ensure_private()
    pairs, done, todo = load_state(store, args.pairs_csv)
    n_left = len(todo)
    if args.limit:
        todo = todo.head(args.limit)
    log(f"coppie {len(pairs)}, gia' finite {len(pairs) - n_left}, "
        f"in questo blocco {len(todo)}, {args.workers} thread, {args.rate} richieste/min, "
        f"limite {args.max_minutes} min")
    if todo.empty:
        log("niente da fare: storico completo")
        return

    done = done[~key(done).isin(set(key(todo)))]  # gli errori vecchi si riprovano: via la riga vecchia
    pending_files, pending_rows, n_ok, n_pages = {}, [], 0, 0
    last_commit = time.time()

    def flush(final=False):
        nonlocal done, pending_files, pending_rows, last_commit
        if not pending_rows:
            return
        done = pd.concat([done, pd.DataFrame(pending_rows)], ignore_index=True)[DONE_COLS]
        files = dict(pending_files, **{"state/done.csv": csv_bytes(done)})
        mb = sum(len(b) for b in files.values()) / 1e6
        store.put(files, f"{len(pending_rows)} coppie ({len(done)} in totale)")
        log(f"salvate {len(pending_rows)} coppie, {mb:.1f} MB{' (finale)' if final else ''}")
        pending_files, pending_rows, last_commit = {}, [], time.time()

    it = iter(todo.to_dict("records"))
    with ThreadPoolExecutor(args.workers) as ex:
        running = set()
        stop = False
        while True:
            while not stop and len(running) < args.workers * 2:
                p = next(it, None)
                if p is None:
                    break
                running.add(ex.submit(download_pair, p, deadline - 120))
            if not running:
                break
            fin, running = wait(running, return_when=FIRST_COMPLETED)
            for f in fin:
                try:
                    hb, adj, row = f.result()
                except TimeoutError:
                    stop = True  # tempo finito: la coppia resta da fare
                    continue
                row["finished_at"] = pd.Timestamp.now(tz="UTC").strftime("%Y-%m-%d %H:%M:%S")
                pending_rows.append(row)
                n_pages += row.get("n_pages", 0) or 0
                if hb is not None:
                    n_ok += 1
                    if len(hb):
                        pending_files["bars_1h/" + fname(row)] = parquet_bytes(hb)
                    if len(adj):
                        pending_files["adj_1d/" + fname(row)] = parquet_bytes(adj)
                log(f"{row['cik']} {row['symbol']:<6} {row['status'][:60]:<10} barre {row.get('n_bars', '-')}"
                    f"  pagine {row.get('n_pages', '-')}")
            if time.time() > deadline - 120:
                stop = True
            if time.time() - last_commit > args.commit_minutes * 60:
                flush()
    flush(final=True)
    # per il workflow: rilanciarsi solo se ci si e' fermati per il tempo (non se restano solo coppie in errore)
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as fh:
            fh.write(f"more={'true' if stop else 'false'}\n")
    el = (time.time() - t0) / 60
    log(f"fine blocco: {n_ok} coppie scaricate, {n_pages} richieste in {el:.1f} min "
        f"({n_pages / max(el, 1e-9):.0f}/min)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["prepare", "run", "status"])
    ap.add_argument("--repo", help="dataset HF, es. utente/alpaca-us-bars (privato)")
    ap.add_argument("--local", help="cartella locale al posto di HF (prove)")
    ap.add_argument("--pairs-src", type=Path, default=PAIRS_SRC, help="prepare: elenco completo delle coppie")
    ap.add_argument("--removed", type=Path, help="prepare: CSV (cik, symbol) delle coppie che possono uscire")
    ap.add_argument("--dry-run", action="store_true", help="prepare: mostra cosa farebbe, senza caricare")
    ap.add_argument("--pairs-csv", help="usa questo elenco di coppie invece di meta/pairs.csv (prove)")
    ap.add_argument("--limit", type=int, default=0, help="massimo coppie in questo blocco")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--rate", type=int, default=180)
    ap.add_argument("--max-minutes", type=float, default=320)
    ap.add_argument("--commit-minutes", type=float, default=15)
    args = ap.parse_args()
    if bool(args.repo) == bool(args.local):
        ap.error("serve esattamente uno fra --repo e --local")
    store = Store(args.repo, args.local)
    {"prepare": cmd_prepare, "run": cmd_run, "status": cmd_status}[args.cmd](args, store)


if __name__ == "__main__":
    main()
