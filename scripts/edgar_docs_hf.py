"""Documenti EDGAR dell'universo (10-K e 8-K con Item 1.01, dal 2018) -> ritaglio v3 -> dataset HF PRIVATO.

Un solo script per le fasi 1, 2 e 7 di docs/PIPELINE.md:
  prepare  (in locale)   crea il dataset privato e carica meta/universe.csv (da data/universe/universe_v2.csv). Le righe
                         anno-CIK gia' presenti devono restare identiche, salvo i CIK in --removed; copia del vecchio
                         file e dell'elenco documenti in meta/backup/
  list     (fase 1)      submissions SEC (archivio submissions.zip, oppure API per CIK con --via-api) -> elenco dei
                         documenti meta/docs.csv + riepilogo meta/docs_report.txt. Se meta/docs.csv c'e' gia' AGGIUNGE
                         soltanto: le righe presenti restano com'erano, i depositi gia' in elenco non cambiano azienda
  fetch    (fase 7)      scarica gli HTML, li ritaglia con scripts/cut_v3.py e carica a blocchi:
                           cuts/<blocco>.jsonl.gz   un record per documento, stesso formato di data/v3/pool_cuts.jsonl
                                                    (anche i documenti senza finestre, con windows = [])
                           html/<blocco>.tar        HTML grezzo compresso (<chunk_id>.htm.gz), per rifare i ritagli
                           state/done.csv           documenti finiti: chi c'e' non si riscarica (gli errori si riprovano)
                         L'ordine di scarico e' casuale ma fisso (hash dell'accession): i primi blocchi sono gia' un
                         campione rappresentativo dell'universo.
  sample   (fase 2)      sceglie dai ritagli scaricati il campione da far etichettare a Opus (un documento per azienda,
                         stratificato per anno e classe di ricavi) -> file locale nel formato di label_cli.py
  status                 avanzamento

Esempi:
  python scripts/edgar_docs_hf.py prepare --repo UTENTE/edgar-universe-docs
  python scripts/edgar_docs_hf.py list    --repo UTENTE/edgar-universe-docs              (GitHub Actions)
  python scripts/edgar_docs_hf.py fetch   --repo UTENTE/edgar-universe-docs --max-minutes 320
  python scripts/edgar_docs_hf.py status  --repo UTENTE/edgar-universe-docs
  python scripts/edgar_docs_hf.py sample  --repo UTENTE/edgar-universe-docs --n10 1000 --n8 1500 --out data/v6/sample_cuts.jsonl
  Prova senza HF: --local DIR al posto di --repo (list con --via-api --limit-ciks 10, fetch con --limit 20).

Variabili d'ambiente: HF_TOKEN (oppure il login locale di HF), SEC_USER_AGENT ("Nome Cognome email": la SEC chiede un
contatto nello User-Agent). Limite SEC: 10 richieste/s per IP; qui 8.
"""
import argparse
import gzip
import hashlib
import io
import json
import os
import random
import sys
import tarfile
import tempfile
import threading
import time
import zipfile
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, ThreadPoolExecutor, wait
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))  # cut_v3.py sta accanto a questo script (anche nel repo GitHub)

UNIVERSE = ROOT / "data/universe/universe_v2.csv"
UNI_COLS = ["year_use", "cik", "name", "name_then", "rev_ttm", "sic", "symbol", "gruppo"]
ZIP_URL = "https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip"
API_URL = "https://data.sec.gov/submissions/{name}"
DOC_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{acc}/{doc}"
START = "2018-01-01"
FORMS_10K = {"10-K", "10-KT", "10-K405"}
DOC_COLS = ["chunk_id", "fonte", "form", "cik", "nome", "data_nota", "accession", "url", "items", "year_use",
            "rev_ttm", "sic", "symbol", "size", "ordine", "gruppo", "aggiunto"]  # gruppo: base / usa_nuove / estere
DONE_COLS = ["chunk_id", "status", "n_windows", "n_par_doc", "bytes", "blocco", "finished_at"]
DEFAULT_UA = "IPOTradingStrategy research script research@example.com"


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ---------------------------------------------------------------- richieste SEC (limite globale fra i thread)

_lock = threading.Lock()
_next = [0.0]
RATE = [8.0]  # richieste al secondo
_tls = threading.local()


class NotFound(Exception):
    pass


class FetchError(Exception):
    pass


def ua():
    return {"User-Agent": os.environ.get("SEC_USER_AGENT") or DEFAULT_UA, "Accept-Encoding": "gzip, deflate"}


def throttle():
    with _lock:
        now = time.time()
        wait_s = _next[0] - now
        _next[0] = max(now, _next[0]) + 1 / RATE[0]
    if wait_s > 0:
        time.sleep(wait_s)


def pause_all(seconds):
    with _lock:
        _next[0] = max(_next[0], time.time() + seconds)


def session():
    if not hasattr(_tls, "s"):
        _tls.s = requests.Session()
    return _tls.s


def sec_get(url, tries=5):
    err = "?"
    for attempt in range(tries):
        throttle()
        try:
            r = session().get(url, headers=ua(), timeout=120)
        except requests.RequestException as e:
            err = f"rete: {e!s:.80}"
            time.sleep(5 * (attempt + 1))
            continue
        if r.status_code == 200:
            return r
        if r.status_code == 404:
            raise NotFound(url)
        if r.status_code in (403, 429):  # soglia SEC superata: blocco di ~10 minuti per l'IP
            log(f"SEC risponde {r.status_code}: pausa di 10 minuti per tutti i thread")
            pause_all(600)
            err = f"http {r.status_code}"
            continue
        err = f"http {r.status_code}"
        time.sleep(5 * (attempt + 1))
    raise FetchError(err)


# ---------------------------------------------------------------- dove stanno i dati: HF o cartella locale

def hf_retry(fn, *a, tries=5, **kw):
    """Chiamata a HF con nuovi tentativi: su alcune reti la connessione TLS viene interrotta a tratti (WinError 10054)."""
    for attempt in range(tries):
        try:
            return fn(*a, **kw)
        except Exception as e:  # noqa: BLE001
            if attempt == tries - 1 or "404" in str(e) or "401" in str(e) or "403" in str(e):
                raise
            log(f"HF non risponde ({type(e).__name__}: {e!s:.80}), riprovo")
            time.sleep(5 * (attempt + 1))


class Store:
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
            hf_retry(self.api.create_repo, self.repo, repo_type="dataset", private=True, exist_ok=True)
        if not hf_retry(self.api.repo_info, self.repo, repo_type="dataset").private:
            sys.exit(f"STOP: il dataset {self.repo} e' PUBBLICO: deve essere privato.")

    def read_csv(self, path):
        if not self.repo:
            f = self.local / path
            return pd.read_csv(f, dtype=str, keep_default_na=False) if f.exists() else None
        if not hf_retry(self.api.file_exists, self.repo, path, repo_type="dataset"):
            return None
        from huggingface_hub import hf_hub_download
        f = hf_retry(hf_hub_download, self.repo, path, repo_type="dataset", token=self.api.token, force_download=True)
        return pd.read_csv(f, dtype=str, keep_default_na=False)

    def put(self, files, message):
        """files: dict path_in_repo -> bytes oppure Path di un file locale."""
        if not self.repo:
            for p, b in files.items():
                dst = self.local / p
                dst.parent.mkdir(parents=True, exist_ok=True)
                dst.write_bytes(b if isinstance(b, bytes) else Path(b).read_bytes())
            return
        from huggingface_hub import CommitOperationAdd
        ops = [CommitOperationAdd(path_in_repo=p, path_or_fileobj=b if isinstance(b, bytes) else str(b))
               for p, b in files.items()]
        for attempt in range(5):
            try:
                self.api.create_commit(self.repo, ops, commit_message=message, repo_type="dataset")
                return
            except Exception as e:  # rete o limite di commit di HF: si riprova
                log(f"commit HF fallito ({e!s:.120}), riprovo")
                time.sleep(30 * (attempt + 1))
        raise RuntimeError("commit HF fallito 5 volte")

    def cut_files(self):
        """Percorsi locali di tutti i cuts/*.jsonl.gz (da HF vengono scaricati in cache)."""
        if not self.repo:
            return sorted((self.local / "cuts").glob("*.jsonl.gz"))
        from huggingface_hub import snapshot_download
        d = hf_retry(snapshot_download, self.repo, repo_type="dataset", allow_patterns=["cuts/*"], token=self.api.token)
        return sorted((Path(d) / "cuts").glob("*.jsonl.gz"))


def csv_bytes(df):
    return df.to_csv(index=False).encode()


# ---------------------------------------------------------------- prepare

def cmd_prepare(args, store):
    u = pd.read_csv(args.universe, dtype=str, keep_default_na=False)
    if "gruppo" not in u:
        u["gruppo"] = "base"
    u = u[UNI_COLS]
    log(f"universo {args.universe.name}: {len(u)} righe anno-azienda, {u.cik.nunique()} CIK, "
        f"anni {u.year_use.min()}-{u.year_use.max()}; CIK per gruppo {u.groupby('gruppo').cik.nunique().to_dict()}")
    store.ensure_private(create=not args.dry_run)
    stamp = time.strftime("%Y%m%d_%H%M%S")
    files = {}
    old = store.read_csv("meta/universe.csv")
    if old is not None:
        files[f"meta/backup/universe_{stamp}.csv"] = csv_bytes(old)
        docs = store.read_csv("meta/docs.csv")
        if docs is not None:
            files[f"meta/backup/docs_{stamp}.csv"] = csv_bytes(docs)
        cols = [c for c in UNI_COLS if c in old]
        new = {(r["year_use"], r["cik"]): r for r in u.to_dict("records")}
        allowed = set(pd.read_csv(args.removed, dtype=str).cik) if args.removed else set()
        gone, changed = [], []
        for r in old.to_dict("records"):
            n = new.get((r["year_use"], r["cik"]))
            if n is None:
                gone.append(r)
            elif any(n[c] != r[c] for c in cols):
                changed.append(r)
        log(f"righe attuali {len(old)}: identiche {len(old) - len(gone) - len(changed)}, cambiate {len(changed)}, "
            f"uscite {len(gone)}; nuove {len(u) - (len(old) - len(gone))}")
        bad = [r for r in gone + changed if r["cik"] not in allowed]
        for r in bad[:10]:
            log("   non ammessa:", r["year_use"], r["cik"], r["name"], r["symbol"])
        if bad:
            sys.exit(f"STOP: {len(bad)} righe esistenti cambierebbero (CIK non elencati in --removed)")
    files["meta/universe.csv"] = csv_bytes(u)
    for k, v in files.items():
        log(f"   {'(prova) ' if args.dry_run else ''}{k}  {len(v) / 1e6:.1f} MB")
    if args.dry_run:
        log("--dry-run: niente caricato")
        return
    store.put(files, f"universo: {len(u)} righe, {u.cik.nunique()} CIK")
    log("meta/universe.csv caricato")


# ---------------------------------------------------------------- list (fase 1)

FIELDS = ("accessionNumber", "filingDate", "form", "items", "primaryDocument", "size")


def rows_of(block):
    n = len(block.get("accessionNumber") or [])
    cols = {k: block.get(k) or [None] * n for k in FIELDS}
    for i in range(n):
        yield {k: cols[k][i] for k in FIELDS}


def filings_of(cik, load):
    """Tutti i depositi di un CIK dal 2018 (pagina 'recent' + pagine aggiuntive). None se il CIK non c'e'."""
    j = load(f"CIK{cik:010d}.json")
    if j is None:
        return None
    out = list(rows_of(j["filings"]["recent"]))
    for f in j["filings"].get("files", []):
        if (f.get("filingTo") or "9999") >= START:
            x = load(f["name"])
            if x:
                out += list(rows_of(x))
    return out


def loader(args, tmp):
    if args.via_api:
        def load(name):
            try:
                return sec_get(API_URL.format(name=name)).json()
            except NotFound:
                return None
        return load
    zpath = Path(args.submissions_zip) if args.submissions_zip else Path(tmp) / "submissions.zip"
    if not zpath.exists():
        log(f"scarico {ZIP_URL}")
        t = time.time()
        throttle()
        with requests.get(ZIP_URL, headers=ua(), stream=True, timeout=600) as r:
            r.raise_for_status()
            with open(zpath, "wb") as fh:
                for ch in r.iter_content(1 << 20):
                    fh.write(ch)
        log(f"submissions.zip: {zpath.stat().st_size / 1e9:.2f} GB in {(time.time() - t) / 60:.1f} min")
    zf = zipfile.ZipFile(zpath)
    names = set(zf.namelist())
    log(f"archivio: {len(names):,} file JSON")
    return lambda name: json.loads(zf.read(name)) if name in names else None


def order_key(acc):
    return hashlib.sha1(acc.encode()).hexdigest()[:12]


def cmd_list(args, store):
    store.ensure_private()
    u = pd.read_csv(args.universe_csv, dtype=str, keep_default_na=False) if args.universe_csv \
        else store.read_csv("meta/universe.csv")
    if u is None:
        sys.exit("manca meta/universe.csv: lancia prima 'prepare' in locale")
    uni = {}
    for r in u.to_dict("records"):
        uni.setdefault(int(r["cik"]), {})[int(r["year_use"])] = r
    if "gruppo" not in u:
        u["gruppo"] = "base"
    grp = dict(zip(u.cik.astype(int), u.gruppo))
    wanted = set(args.gruppi.split(","))  # gruppi i cui documenti entrano nell'elenco; gli altri si contano soltanto
    old = None if args.rebuild else store.read_csv("meta/docs.csv")
    if old is not None:
        for c, v in (("gruppo", "base"), ("aggiunto", "")):
            if c not in old:
                old[c] = v
        old = old[DOC_COLS]
    old_acc = set(old.accession) if old is not None else set()
    ciks = sorted(uni)
    if args.ciks:
        ciks = [int(x) for x in args.ciks.split(",")]
    if args.limit_ciks:
        ciks = sorted(random.Random(args.seed).sample(ciks, args.limit_ciks))
    log(f"universo: {len(u)} righe anno-azienda, {len(uni)} CIK; in questo elenco {len(ciks)} CIK")

    docs, missing, n_filings = [], [], 0
    other = {}  # gruppi non voluti: CIK -> conteggi (per sapere se depositano 8-K/10-K)
    with tempfile.TemporaryDirectory() as tmp:
        load = loader(args, tmp)
        for i, cik in enumerate(ciks, 1):
            fl = filings_of(cik, load)
            if fl is None:
                missing.append(cik)
                continue
            n_filings += len(fl)
            for f in fl:
                d, form = f["filingDate"] or "", f["form"] or ""
                if d < START or not f["primaryDocument"]:
                    continue
                if form in FORMS_10K:
                    fonte = "10K"
                elif form == "8-K" and "1.01" in (f["items"] or "").split(","):
                    fonte = "8K"
                else:
                    continue
                ur = uni[cik].get(int(d[:4]))
                if ur is None:  # l'azienda non era nell'universo l'anno del deposito
                    continue
                if grp[cik] not in wanted:
                    o = other.setdefault(cik, {"gruppo": grp[cik], "nome": ur["name"], "10K": 0, "8K": 0})
                    o[fonte] += 1
                    continue
                acc = f["accessionNumber"]
                docs.append({"chunk_id": f"{fonte}-{acc}", "fonte": fonte, "form": form, "cik": cik,
                             "nome": ur["name_then"] or ur["name"], "data_nota": d, "accession": acc,
                             "url": DOC_URL.format(cik=cik, acc=acc.replace("-", ""), doc=f["primaryDocument"]),
                             "items": f["items"] or "", "year_use": ur["year_use"], "rev_ttm": ur["rev_ttm"],
                             "sic": ur["sic"], "symbol": ur["symbol"], "size": f["size"], "ordine": order_key(acc),
                             "gruppo": grp[cik], "aggiunto": time.strftime("%Y-%m-%d") if old is not None else ""})
            if i % 500 == 0:
                log(f"  {i}/{len(ciks)} CIK, {len(docs)} documenti")
    df = pd.DataFrame(docs, columns=DOC_COLS)
    n_found = len(df)
    df = df[~df.accession.isin(old_acc)].copy()  # gia' in elenco: resta com'era, con l'azienda di allora
    n_known = n_found - len(df)
    # stesso deposito per piu' CIK dell'universo (co-registranti, es. holding + controllata): uno solo. Prima le aziende
    # del gruppo base, poi ricavi maggiori (ricavi mancanti in fondo), poi CIK: un'azienda nuova non toglie documenti.
    df["_g"] = (df.gruppo != "base").astype(int)
    df["_rev"] = pd.to_numeric(df.rev_ttm, errors="coerce").fillna(-1)
    n0 = len(df)
    dup = df[df.duplicated("accession", keep=False)].sort_values("accession")
    df = df.sort_values(["_g", "_rev", "cik"], ascending=[True, False, True]).drop_duplicates("accession")
    df = df.drop(columns=["_g", "_rev"]).sort_values("ordine").reset_index(drop=True)
    added = df
    if old is not None:
        df = pd.concat([old, added.astype(str)], ignore_index=True)
        assert df.chunk_id.is_unique and df.head(len(old)).equals(old.reset_index(drop=True))

    rep = io.StringIO()
    p = lambda *a: print(*a, file=rep)  # noqa: E731
    p(f"elenco documenti, creato {time.strftime('%Y-%m-%d %H:%M')} UTC; sorgente "
      f"{'API per CIK' if args.via_api else 'submissions.zip'}")
    p(f"CIK letti {len(ciks) - len(missing)} / {len(ciks)} (assenti dalle submissions: {len(missing)}); "
      f"depositi esaminati {n_filings:,}")
    p(f"documenti {len(df):,}: gia' in elenco {len(df) - len(added):,} (invariati), aggiunti {len(added):,} "
      f"(tolti {n0 - len(added)} doppioni dello stesso deposito su piu' CIK)")
    p(f"trovati adesso {n_found:,}, di cui gia' in elenco {n_known:,}")
    if old is not None and len(added):
        p("\naggiunti per gruppo e fonte:")
        p(pd.crosstab(added.gruppo, added.fonte, margins=True).to_string())
        p("\naggiunti per anno e fonte:")
        p(pd.crosstab(added.data_nota.str[:4], added.fonte, margins=True).to_string())
        p(f"aggiunti senza ricavi: {(added.rev_ttm == '').sum():,}")
        p("doppioni fra CIK nei documenti nuovi:")
        for acc, g in list(dup.groupby("accession"))[:15]:
            win = added.loc[added.accession == acc, "cik"].iloc[0]
            p(f"  {acc} {g.form.iloc[0]}: " + " / ".join(
                f"{r.cik} {r.nome} [{r.gruppo}]{' <- tenuto' if r.cik == win else ''}" for r in g.itertuples()))
    if other:
        o = pd.DataFrame(other.values())
        p("\ngruppi non inclusi (solo contati, negli anni in cui sono nell'universo):")
        for g_, x in o.groupby("gruppo"):
            p(f"  {g_}: CIK con almeno un 10-K o 8-K Item 1.01: {len(x)}; con 8-K {(x['8K'] > 0).sum()}; "
              f"con 10-K {(x['10K'] > 0).sum()}; documenti 8K {x['8K'].sum()}, 10K {x['10K'].sum()}")
            for r in x.sort_values("8K", ascending=False).head(12).to_dict("records"):
                p(f"     {r['nome']}: 8K {r['8K']}, 10K {r['10K']}")
    p("\nper anno e fonte:")
    p(pd.crosstab(df.data_nota.str[:4], df.fonte, margins=True).to_string())
    p("\nforme: " + ", ".join(f"{k} {v}" for k, v in df.form.value_counts().items()))
    # copertura 10-K: coppie CIK-anno dell'universo senza 10-K depositato in quell'anno
    has10 = set(zip(df[df.fonte == "10K"].cik.astype(int), df[df.fonte == "10K"].data_nota.str[:4].astype(int)))
    cy = [(c, y) for c in ciks if grp[c] in wanted for y in uni[c] if y >= 2018]
    no10 = [(c, y) for c, y in cy if (c, y) not in has10]
    p(f"\ncoppie CIK-anno dell'universo (dal 2018): {len(cy):,}; senza 10-K depositato nell'anno: {len(no10):,} "
      f"({len(no10) / max(len(cy), 1):.1%}) -> estere (20-F/40-F), uscite a inizio anno, esercizi a cavallo...")
    rev = pd.to_numeric(df.rev_ttm, errors="coerce")
    p("\ndocumenti per classe di ricavi TTM: " + ", ".join(
        f"{k} {v}" for k, v in pd.cut(rev, [-1e18, 2.5e8, 1e9, 1e10, 1e18],
                                       labels=["<250M", "250M-1B", "1-10B", ">10B"]).value_counts(sort=False).items())
      + f", senza ricavi {rev.isna().sum()}")
    sz = pd.to_numeric(df["size"], errors="coerce")
    for fo in ("10K", "8K"):
        s = sz[df.fonte == fo]
        if len(s):
            p(f"dimensione del deposito {fo} (tutti i file, dalla SEC): mediana {s.median() / 1e6:.1f} MB, "
              f"totale {s.sum() / 1e9:.1f} GB")
    report = rep.getvalue()
    print(report, flush=True)
    if args.dry_run:
        log("--dry-run: niente salvato")
        return
    files = {"meta/docs.csv": csv_bytes(df), "meta/docs_report.txt": report.encode()}
    if old is not None:
        files[f"meta/backup/docs_{time.strftime('%Y%m%d_%H%M%S')}.csv"] = csv_bytes(old)
    store.put(files, f"elenco: {len(df)} documenti ({(df.fonte == '10K').sum()} 10-K, {(df.fonte == '8K').sum()} 8-K)")
    log("meta/docs.csv e meta/docs_report.txt caricati")


# ---------------------------------------------------------------- fetch (fase 7)

def cut_doc(rec, raw, keep_html):
    """Gira in un processo separato: HTML -> paragrafi -> finestre (cut_v3), piu' l'HTML compresso."""
    from cut_v3 import cut_8k, cut_10k, decode, html_to_paragraphs
    pars = html_to_paragraphs(decode(raw))
    out = {"chunk_id": rec["chunk_id"], "cik": int(rec["cik"]), "nome": rec["nome"], "data_nota": rec["data_nota"],
           "url": rec["url"], "fonte": rec["fonte"], "form": rec["form"], "accession": rec["accession"],
           "items": rec["items"], "year_use": int(rec["year_use"]), "rev_ttm": rec["rev_ttm"],
           "gruppo": rec.get("gruppo") or "base", "n_par_doc": len(pars)}
    if rec["fonte"] == "10K":
        out["windows"] = cut_10k(pars)
    else:
        out |= cut_8k(pars, rec["nome"])
    return out, gzip.compress(raw, 6) if keep_html else None


def process(rec, deadline, procs, keep_html):
    if time.time() > deadline:
        raise TimeoutError
    try:
        raw = sec_get(rec["url"]).content
    except NotFound:
        return rec, None, None, "manca (404)", 0
    except FetchError as e:
        return rec, None, None, f"errore download: {e}", 0
    try:
        out, gz = procs.submit(cut_doc, rec, raw, keep_html).result()
    except Exception as e:  # noqa: BLE001
        return rec, None, None, f"errore ritaglio: {e!s:.100}", len(raw)
    return rec, out, gz, ("ok" if out["windows"] else "vuoto"), len(raw)


def load_state(store):
    docs = store.read_csv("meta/docs.csv")
    if docs is None:
        sys.exit("manca meta/docs.csv: lancia prima 'list'")
    done = store.read_csv("state/done.csv")
    if done is None:
        done = pd.DataFrame(columns=DONE_COLS)
    final = done[~done.status.str.startswith("errore")]
    todo = docs[~docs.chunk_id.isin(set(final.chunk_id))].sort_values("ordine").reset_index(drop=True)
    return docs, done, todo


def cmd_fetch(args, store):
    RATE[0] = args.rate
    t0 = time.time()
    deadline = t0 + args.max_minutes * 60
    store.ensure_private()
    docs, done, todo = load_state(store)
    n_left = len(todo)
    if args.fonte:
        todo = todo[todo.fonte == args.fonte]
    if args.limit:
        todo = todo.head(args.limit)
    keep_html = not args.no_html
    log(f"documenti {len(docs)}, gia' finiti {len(docs) - n_left}, in questo blocco {len(todo)}; "
        f"{args.workers} thread, {args.procs} processi, {args.rate} richieste/s, limite {args.max_minutes} min, "
        f"HTML {'salvato' if keep_html else 'NON salvato'}")
    if os.environ.get("SEC_USER_AGENT") is None:
        log("ATTENZIONE: SEC_USER_AGENT non impostato, uso uno User-Agent generico")
    if todo.empty:
        log("niente da fare: tutti i documenti sono finiti")
        return

    done = done[~done.chunk_id.isin(set(todo.chunk_id))]  # gli errori vecchi si riprovano: via la riga vecchia
    run_id = time.strftime("%Y%m%d-%H%M%S", time.gmtime(t0))
    tmp = Path(tempfile.mkdtemp(prefix="edgar_"))
    state = {"k": 0, "rows": [], "recs": [], "tar": None, "tar_path": None, "tar_bytes": 0, "last": time.time()}
    tot = {"ok": 0, "vuoto": 0, "altro": 0, "bytes": 0, "win": 0}

    def open_tar():
        state["tar_path"] = tmp / f"{run_id}-{state['k']:03d}.tar"
        state["tar"] = tarfile.open(state["tar_path"], "w") if keep_html else None
        state["tar_bytes"] = 0

    def flush(final=False):
        nonlocal done
        if not state["rows"]:
            return
        blocco = f"{run_id}-{state['k']:03d}"
        for r in state["rows"]:
            r["blocco"] = blocco
        done = pd.concat([done, pd.DataFrame(state["rows"])], ignore_index=True)[DONE_COLS]
        files = {"state/done.csv": csv_bytes(done)}
        if state["recs"]:
            buf = io.BytesIO()
            with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
                for r in state["recs"]:
                    gz.write((json.dumps(r, ensure_ascii=False) + "\n").encode())
            files[f"cuts/{blocco}.jsonl.gz"] = buf.getvalue()
        if state["tar"] is not None:
            state["tar"].close()
            if state["tar_bytes"]:
                files[f"html/{blocco}.tar"] = state["tar_path"]
        mb = sum(len(b) if isinstance(b, bytes) else Path(b).stat().st_size for b in files.values()) / 1e6
        store.put(files, f"blocco {blocco}: {len(state['rows'])} documenti ({len(done)} in totale)")
        log(f"salvato il blocco {blocco}: {len(state['rows'])} documenti, {mb:.0f} MB{' (finale)' if final else ''}")
        if state["tar_path"] and state["tar_path"].exists():
            state["tar_path"].unlink()
        state.update(k=state["k"] + 1, rows=[], recs=[], last=time.time())
        open_tar()

    open_tar()
    stop = False
    it = iter(todo.to_dict("records"))
    with ProcessPoolExecutor(args.procs) as procs, ThreadPoolExecutor(args.workers) as ex:
        running = set()
        while True:
            while not stop and len(running) < args.workers * 2:
                rec = next(it, None)
                if rec is None:
                    break
                running.add(ex.submit(process, rec, deadline - 180, procs, keep_html))
            if not running:
                break
            fin, running = wait(running, return_when=FIRST_COMPLETED)
            for f in fin:
                try:
                    rec, out, gz, status, nbytes = f.result()
                except TimeoutError:
                    stop = True  # tempo finito: il documento resta da fare
                    continue
                nw = len(out["windows"]) if out else 0
                state["rows"].append({"chunk_id": rec["chunk_id"], "status": status, "n_windows": nw,
                                      "n_par_doc": out["n_par_doc"] if out else "", "bytes": nbytes,
                                      "finished_at": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())})
                if out:
                    state["recs"].append(out)
                if gz is not None and state["tar"] is not None:
                    ti = tarfile.TarInfo(f"{rec['chunk_id']}.htm.gz")
                    ti.size, ti.mtime = len(gz), int(time.time())
                    state["tar"].addfile(ti, io.BytesIO(gz))
                    state["tar_bytes"] += len(gz)
                tot["ok" if status == "ok" else "vuoto" if status == "vuoto" else "altro"] += 1
                tot["bytes"] += nbytes
                tot["win"] += nw
                n = tot["ok"] + tot["vuoto"] + tot["altro"]
                if status not in ("ok", "vuoto") or n % args.log_every == 0:
                    el = (time.time() - t0) / 60
                    log(f"{n}/{len(todo)} documenti ({n / max(el, 1e-9):.0f}/min), ok {tot['ok']}, vuoti "
                        f"{tot['vuoto']}, altri {tot['altro']}, finestre {tot['win']}, {tot['bytes'] / 1e9:.1f} GB"
                        + ("" if status in ("ok", "vuoto") else f" | {rec['chunk_id']}: {status}"))
            if time.time() > deadline - 180:
                stop = True
            if time.time() - state["last"] > args.commit_minutes * 60 or state["tar_bytes"] > args.shard_mb * 1e6:
                flush()
    flush(final=True)
    if state["tar"] is not None:
        state["tar"].close()
    if os.environ.get("GITHUB_OUTPUT"):  # il workflow si rilancia solo se ci si e' fermati per il tempo
        with open(os.environ["GITHUB_OUTPUT"], "a") as fh:
            fh.write(f"more={'true' if stop else 'false'}\n")
    el = (time.time() - t0) / 60
    log(f"fine blocco in {el:.1f} min: ok {tot['ok']}, vuoti {tot['vuoto']}, altri {tot['altro']}, "
        f"finestre {tot['win']}, {tot['bytes'] / 1e9:.2f} GB scaricati")


# ---------------------------------------------------------------- status

def cmd_status(args, store):
    docs, done, todo = load_state(store)
    log(f"documenti {len(docs)}, finiti {len(docs) - len(todo)}, da fare {len(todo)}")
    if "gruppo" in docs:
        x = docs.assign(stato=docs.chunk_id.isin(set(todo.chunk_id)).map({True: "da fare", False: "finiti"}))
        print(pd.crosstab([x.gruppo, x.fonte], x.stato, margins=True).to_string())
    if len(done):
        d = done.merge(docs[["chunk_id", "fonte"]], on="chunk_id", how="left")
        d["esito"] = d.status.str.split(":").str[0]
        print(pd.crosstab(d.esito, d.fonte, margins=True).to_string())
        nw = pd.to_numeric(d.n_windows, errors="coerce")
        print(f"finestre: {nw.sum():,.0f} (10-K {nw[d.fonte == '10K'].sum():,.0f}, 8-K {nw[d.fonte == '8K'].sum():,.0f})")
        b = pd.to_numeric(d.bytes, errors="coerce")
        print(f"HTML scaricato: {b.sum() / 1e9:.1f} GB")


# ---------------------------------------------------------------- sample (fase 2)

def cmd_sample(args, store):
    recs = []
    for f in store.cut_files():
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            recs += [json.loads(l) for l in fh if l.strip()]
    recs = [r for r in recs if r["windows"]]
    u = store.read_csv("meta/universe.csv")
    if u is not None:  # aziende uscite dall'universo dopo lo scarico (abbinamenti sbagliati): i documenti restano, ma fuori
        keep = set(zip(u.cik.astype(int), u.year_use.astype(int)))
        n = len(recs)
        recs = [r for r in recs if (int(r["cik"]), int(r["year_use"])) in keep]
        log(f"ritagli di aziende non piu' nell'universo: {n - len(recs)} scartati")
    exclude = set()
    if args.exclude_ciks:
        exclude = {int(x) for x in Path(args.exclude_ciks).read_text().split()}
    log(f"ritagli con almeno una finestra: {len(recs)} (10-K {sum(r['fonte'] == '10K' for r in recs)}, "
        f"8-K {sum(r['fonte'] == '8K' for r in recs)}); CIK esclusi {len(exclude)}")
    rng = random.Random(args.seed)
    used, out = set(exclude), []
    for fonte, n in (("10K", args.n10), ("8K", args.n8)):
        cand = [r for r in recs if r["fonte"] == fonte]
        rev = pd.to_numeric(pd.Series([r["rev_ttm"] for r in cand]), errors="coerce")
        q = rev.quantile([1 / 3, 2 / 3]).tolist() if len(cand) else [0, 0]
        # ricavi mancanti: classe a parte (3), che pesa quanto pesa fra i candidati; i terzili valgono fra chi ha i ricavi
        part = {False: {}, True: {}}
        for r, v in zip(cand, rev):
            cls = 3 if pd.isna(v) else 0 if v <= q[0] else 1 if v <= q[1] else 2
            part[cls == 3].setdefault((r["data_nota"][:4], cls), []).append(r)
        n_miss = round(n * rev.isna().mean()) if len(cand) else 0
        for miss, cells in part.items():
            goal = n_miss if miss else n - n_miss
            for c in cells.values():
                rng.shuffle(c)
            keys = sorted(cells)
            taken = 0
            while taken < goal and any(cells[k] for k in keys):  # a giro sulle celle anno x classe di ricavi
                rng.shuffle(keys)  # ordine nuovo a ogni giro: l'ultimo giro parziale non favorisce i primi anni
                for k in keys:
                    while cells[k] and taken < goal:
                        r = cells[k].pop()
                        if r["cik"] in used:  # un documento per azienda
                            continue
                        used.add(r["cik"])
                        out.append(r)
                        taken += 1
                        break
            if goal or cells:
                log(f"{fonte} {'senza ricavi' if miss else 'con ricavi'}: scelti {taken} su {goal} richiesti "
                    f"({sum(pd.isna(v) == miss for v in rev)} candidati, {len(keys)} celle anno x ricavi)")
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as fh:
        for r in out:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")
    df = pd.DataFrame([{"fonte": r["fonte"], "anno": r["data_nota"][:4], "fin": len(r["windows"])} for r in out])
    if len(df):
        print(pd.crosstab(df.anno, df.fonte, margins=True).to_string())
        print("finestre per documento (mediana):", df.groupby("fonte").fin.median().to_dict())
    log(f"campione scritto in {args.out}: {len(out)} documenti")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("cmd", choices=["prepare", "list", "fetch", "status", "sample"])
    ap.add_argument("--repo", help="dataset HF privato, es. utente/edgar-universe-docs")
    ap.add_argument("--local", help="cartella locale al posto di HF (prove)")
    ap.add_argument("--universe", type=Path, default=UNIVERSE, help="prepare: tabella dell'universo")
    ap.add_argument("--removed", type=Path, help="prepare: CSV con colonna cik delle aziende che possono cambiare o uscire")
    ap.add_argument("--dry-run", action="store_true", help="prepare/list: mostra soltanto, non salva")
    ap.add_argument("--gruppi", default="base,usa_nuove", help="list: gruppi i cui documenti entrano nell'elenco")
    ap.add_argument("--rebuild", action="store_true", help="list: ignora l'elenco esistente e rifallo da zero")
    ap.add_argument("--ciks", help="list: solo questi CIK, separati da virgola (prove)")
    ap.add_argument("--universe-csv", help="list: usa questo file invece di meta/universe.csv")
    ap.add_argument("--via-api", action="store_true", help="list: API per CIK invece di submissions.zip")
    ap.add_argument("--submissions-zip", help="list: submissions.zip gia' scaricato")
    ap.add_argument("--limit-ciks", type=int, default=0, help="list: solo N CIK a caso (prove)")
    ap.add_argument("--limit", type=int, default=0, help="fetch: massimo documenti in questo blocco")
    ap.add_argument("--fonte", choices=["10K", "8K"], help="fetch: solo questa fonte")
    ap.add_argument("--workers", type=int, default=8, help="fetch: thread di download")
    ap.add_argument("--procs", type=int, default=max(1, (os.cpu_count() or 2)), help="fetch: processi di ritaglio")
    ap.add_argument("--rate", type=float, default=8.0, help="richieste SEC al secondo (limite SEC 10)")
    ap.add_argument("--max-minutes", type=float, default=320)
    ap.add_argument("--commit-minutes", type=float, default=15)
    ap.add_argument("--shard-mb", type=float, default=1500, help="fetch: salva quando l'HTML compresso supera N MB")
    ap.add_argument("--no-html", action="store_true", help="fetch: non salvare l'HTML grezzo")
    ap.add_argument("--log-every", type=int, default=200)
    ap.add_argument("--n10", type=int, default=1000)
    ap.add_argument("--n8", type=int, default=1500)
    ap.add_argument("--exclude-ciks", help="sample: file con CIK da escludere (uno per riga)")
    ap.add_argument("--out", default=str(ROOT / "data/v6/sample_cuts.jsonl"))
    ap.add_argument("--seed", type=int, default=2026)
    args = ap.parse_args()
    if bool(args.repo) == bool(args.local):
        ap.error("serve esattamente uno fra --repo e --local")
    store = Store(args.repo, args.local)
    {"prepare": cmd_prepare, "list": cmd_list, "fetch": cmd_fetch, "status": cmd_status,
     "sample": cmd_sample}[args.cmd](args, store)


if __name__ == "__main__":
    main()
