"""Ritaglio v3: per PARAGRAFI dell'HTML (non piu' per frasi).

  html_to_paragraphs : l'HTML SEC diventa una lista di paragrafi (fine di <p>, <div>, <li>, <tr>, <br>, titoli).
                       Le tabelle diventano un paragrafo ciascuna ("cella | cella ; riga successiva").
                       Righe spezzate a meta' frase (frequenti negli HTML SEC) vengono riunite.
  cut_10k            : stessa selezione di prima (parola cliente/fornitore + percentuale), ma per paragrafo intero.
  cut_8k             : corpo del documento da Item 1.01 a Item 9.01/firme (senza copertina), in una finestra
                       principale di al massimo W caratteri chiusa a fine paragrafo; se il corpo sfora, i paragrafi
                       restanti che citano un'azienda esterna (nome legale o suo alias definito) vanno in finestre
                       aggiuntive, ognuna preceduta dalle definizioni degli alias ("Investor" = Roche Holdings, Inc.).

Uso: python scripts/cut_v3.py   -> scarica (o rilegge da data/raw_html/) i 98 documenti di test e scrive
     data/v3/test_cuts.jsonl + statistiche a video.
"""
import json
import re
import sys
from html import unescape
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

RAW = ROOT / "data" / "raw_html"
OUT = ROOT / "data" / "v3"
W_8K = 6000  # caratteri della finestra 8-K (~1500 token): con prompt e risposta sta in 2048 token

# ------------------------------------------------------------------ HTML -> paragrafi
BLOCK_END = re.compile(r"(?i)</(?:p|div|li|h[1-6]|center|blockquote|table)\s*>|<br\s*/?>|<hr[^>]*>")
SENT_END = re.compile(r"[.:;!?\"”')\]]\s*$")
PAGE_JUNK = re.compile(r"(?i)^(?:-?\s*\d{1,3}\s*-?|page \d+|table of contents|\d+ of \d+)$")


INLINE = re.compile(r"(?is)</?(?:span|font|b|strong|i|em|u|a|sup|sub|small|big|ix:[\w]+)\b[^>]*>")


def _clean(s: str) -> str:
    # i tag di formattazione si tolgono SENZA spazio ("ac</span><span>counts" -> "accounts"); gli altri tag
    # (celle, blocchi) valgono come spazio
    s = INLINE.sub("", s)
    s = re.sub(r"\s+", " ", unescape(re.sub(r"(?s)<[^>]+>", " ", s))).strip()
    # rari casi in cui due frasi erano separate solo da un tag: "revenues.Although", "17.Transactions"
    return re.sub(r"(?<=[a-z)”][.;:])(?=[A-Z][a-z])|(?<=\b\d\.)(?=[A-Z][a-z])|(?<=\b\d\d\.)(?=[A-Z][a-z])", " ", s)


def _table(m: re.Match) -> str:
    rows = []
    for tr in re.findall(r"(?is)<tr[^>]*>(.*?)</tr>", m.group(0)):
        cells = [c for c in (_clean(x) for x in re.findall(r"(?is)<t[dh][^>]*>(.*?)</t[dh]>", tr)) if c and c != "$"]
        if cells:
            rows.append(" | ".join(cells))
    return "\n\n" + " ; ".join(rows) + "\n\n" if rows else "\n\n"


def decode(raw: bytes) -> str:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode("cp1252", errors="replace")  # pagine EDGAR vecchie


def html_to_paragraphs(html: str) -> list[str]:
    html = re.sub(r"(?is)<(script|style|ix:header)\b.*?</\1>", " ", html)
    html = re.sub(r"(?is)<div[^>]*display:\s*none[^>]*>.*?</div>", " ", html)
    html = re.sub(r"(?is)<table\b.*?</table>", _table, html)
    parts = [_clean(p) for p in BLOCK_END.sub("\n\n", html).split("\n\n")]
    parts = [p for p in parts if p and not PAGE_JUNK.match(p)]
    out: list[str] = []
    for p in parts:  # riunisce le righe spezzate a meta' frase ("...entered into an" + "agreement with ...")
        if out and not SENT_END.search(out[-1]) and p[:1].islower():
            out[-1] += " " + p
        else:
            out.append(p)
    return out


# ------------------------------------------------------------------ frasi (solo per paragrafi troppo lunghi)
ABBREV = re.compile(r"(?i)\b(inc|ltd|co|corp|no|n\.a|s\.a|l\.p|u\.s|llc|plc|mr|ms|dr|jr|sr|st|nos|approx|vs)\.$")


def sentences(p: str) -> list[str]:
    raw = [s for s in re.split(r"(?<=[.;])\s+(?=[A-Z(\"“])", p) if s]
    out: list[str] = []
    for s in raw:  # non spezzare dopo "Inc.", "Co.", "N.A." ...
        if out and ABBREV.search(out[-1]):
            out[-1] += " " + s
        else:
            out.append(s)
    return out


# ------------------------------------------------------------------ 10-K
KW_10K = re.compile(r"(?i)customer|client|distributor|supplier|sole source|single source")
PCT = re.compile(r"(?i)\d{1,3}(?:\.\d+)?\s?(?:%|percent)")
STRONG = re.compile(r"(?i)accounted for|represented|comprised|sole source|single source")
LARGEST = re.compile(r"(?i)(largest|major|significant|key|principal) (customers?|clients?|suppliers?)")
W_WIN = 1800  # caratteri di testo per finestra (~450 token): con prompt e risposta sta in 1024 token


def split_long(p: str, w: int = W_WIN) -> list[str]:
    """Paragrafo piu' lungo di w: pezzi di frasi intere (split che non spezza dopo 'Inc.'), ognuno <= w."""
    if len(p) <= w:
        return [p]
    out, acc = [], ""
    for s in sentences(p):
        while len(s) > w:  # frase gigante (elenchi separati da ';', tabelle appiattite): taglio all'ultimo ';', se no
            cut = s.rfind("; ", 0, w)  # all'ultima virgola, se no all'ultimo spazio
            cut = cut + 1 if cut > w // 3 else s.rfind(", ", 0, w) + 1
            cut = cut if cut > w // 3 else s.rfind(" ", 0, w)
            cut = cut if cut > 0 else w
            if acc:
                out.append(acc)
                acc = ""
            out.append(s[:cut])
            s = s[cut:].strip()
        if acc and len(acc) + len(s) + 1 > w:
            out.append(acc)
            acc = s
        else:
            acc = (acc + " " + s).strip()
    if acc:
        out.append(acc)
    return out


HEADING = re.compile(r"(?i)^\W{0,3}item\s*\d\s*\.\s*\d{2}\b")


def is_heading(p: str) -> bool:
    """Titolo: corto e senza punto finale ('Concentrations of Major Customers', 'Item 1.02 | Termination of ...')."""
    p = p.strip()
    return len(p) < 130 and (bool(HEADING.match(p)) or not re.search(r"[.;:!?)\"”]$", p)) and not p.startswith("•")


def pack(units: list[tuple[int, str]], w: int = W_WIN) -> list[list[str]]:
    """Unisce in una finestra solo paragrafi CONSECUTIVI nel documento (indice i, i+1...) fino a w caratteri.
    Una finestra non finisce mai con un titolo: il titolo passa alla finestra dopo, insieme al suo testo."""
    wins, cur, used, last = [], [], 0, None
    for i, p in units:
        if cur and (i != last + 1 or used + len(p) + 2 > w):
            carry = [cur.pop()] if len(cur) > 1 and i == last + 1 and is_heading(cur[-1][1]) else []
            wins.append([x for _, x in cur])
            cur, used = carry, sum(len(x) + 2 for _, x in carry)
        cur.append((i, p))
        used += len(p) + 2
        last = i
    if cur:
        wins.append([x for _, x in cur])
    # titoli rimasti in fondo senza testo dopo (o finestre fatte solo di un titolo): via
    out = []
    for win in wins:
        while len(win) > 1 and is_heading(win[-1]):
            win = win[:-1]
        if not (len(win) == 1 and is_heading(win[0])):
            out.append(win)
    return out


BOILER = re.compile(r"(?i)forward-looking statements|could (?:cause actual results to )?(?:materially )?differ materially|"
                    r"important information|where to find it|qualified in (?:its|their) entirety|"
                    r"participants in the solicitation|not deemed to be .filed")


def strip_boiler(p: str) -> str:
    """Toglie dal paragrafo le FRASI di testo standard ('...is qualified in its entirety by reference to...',
    forward-looking) e tiene le altre: la frase di rito spesso chiude un paragrafo utile."""
    if not BOILER.search(p):
        return p
    return " ".join(s for s in sentences(p) if not BOILER.search(s)).strip()


def _hit10(p: str) -> bool:
    """Parola cliente/fornitore e percentuale nella STESSA frase del paragrafo; frasi di testo standard escluse."""
    return any(KW_10K.search(s) and PCT.search(s) and not BOILER.search(s) for s in sentences(p))


def cut_10k(pars: list[str], w: int = W_WIN) -> list[list[str]]:
    """Paragrafi con parola cliente/fornitore + percentuale nella stessa frase, interi, col titolo di sezione che li
    precede; '...the following:' si porta dietro il paragrafo dopo (tabella/elenco). Paragrafi lunghi: solo i pezzi
    di frasi intere che contengono il segnale.
    Niente limite totale: un 10-K diventa piu' finestre corte. Paragrafi identici ripetuti (stessa frase in Business,
    MD&A e note) tenuti una volta sola."""
    units, seen = [], set()
    for i, p in enumerate(pars):
        if not _hit10(p):
            continue
        idx = [(i - 1, pars[i - 1])] if i > 0 and is_heading(pars[i - 1]) else []  # titolo della sezione
        idx.append((i, p))
        if p.rstrip().endswith(":") and i + 1 < len(pars):
            idx.append((i + 1, pars[i + 1]))
        for j, q in idx:
            for k, piece in enumerate(split_long(q, w)):
                if len(q) > w and j == i and not _hit10(piece):
                    continue
                key = re.sub(r"\W+", " ", piece.lower()).strip()
                if key in seen:
                    continue
                seen.add(key)
                units.append((j + k / 100, piece))  # pezzi dello stesso paragrafo restano "consecutivi"
    units.sort(key=lambda x: x[0])
    # per pack i pezzi j+k/100 contano come consecutivi al paragrafo j: normalizzo gli indici
    norm, prev, n = [], None, 0
    for x, piece in units:
        n = n + 1 if prev is not None and (int(x) == int(prev) or int(x) == int(prev) + 1) else n + 2
        norm.append((n, piece))
        prev = x
    return pack(norm, w)


# ------------------------------------------------------------------ 8-K
ITEM = re.compile(r"(?i)^\W{0,3}item\s*(\d)\s*\.\s*(\d{2})")
SUF = (r"(?:Inc|Corp|Corporation|Co|Company|Ltd|Limited|LLC|L\.L\.C|L\.P|LP|LLP|plc|PLC|AG|SA|S\.A|N\.V|NV|GmbH|S\.p\.A|"
       r"B\.V|BV|K\.K|SARL|S\.A\.S|AB|ASA|Pty|Pte|Holdings|Group|Partners)\b\.?")
# parole del nome: iniziale maiuscola, oppure minuscola+maiuscola ("iRobot", "eBay")
LEGAL = re.compile(r"\b(?:(?:(?:[A-Z]|[a-z][A-Z])[\w&'.\-]*|\([A-Z][\w .&]{1,25}\)),?\s+(?:&\s+|of\s+|de\s+|and\s+)?){1,7}"
                   + SUF + r"(?:,?\s+(?:Ltd|Limited|LLC|Inc|AG|SA|S\.A|plc)\b\.?)?")
# '(Viet Nam)' dentro al nome e suffisso doppio: 'Everwin Precision (Viet Nam) Technology Co., Ltd.'
ALIAS = re.compile(r"\((?:[^()“\"]{0,60}?)[“\"]([A-Z][^”\"]{1,40})[”\"]\)")
GENERIC = {"company", "registrant", "parties", "party", "agreement", "board", "closing", "exchange act", "securities act",
           "sec", "commission"}


def _norm(s: str) -> str:
    s = re.sub(r"(?i)\b(inc|corp|corporation|co|company|ltd|limited|llc|l\.p|lp|plc|ag|sa|s\.a|n\.v|gmbh|the)\b\.?", " ", s)
    return re.sub(r"[^a-z0-9]+", " ", s.lower()).strip()


def body_8k(pars: list[str]) -> list[str]:
    """Da 'Item 1.01' (o dalla nota esplicativa di un 8-K/A) fino a Item 9.01 / firme. Senza copertina."""
    start = next((i for i, p in enumerate(pars) if ITEM.match(p) and ITEM.match(p).groups() == ("1", "01")), None)
    if start is None:
        start = next((i for i, p in enumerate(pars) if re.search(r"(?i)item\s*1\.01", p)), None)
    if start is None:
        return []
    note = next((i for i, p in enumerate(pars[:start]) if re.match(r"(?i)\W{0,3}explanatory note", p)), None)
    end = next((j for j in range(start + 1, len(pars))
                if (ITEM.match(pars[j]) and ITEM.match(pars[j]).groups() == ("9", "01"))
                or re.match(r"(?i)\W{0,3}signatures?\b", pars[j])), len(pars))
    return (pars[note:start] if note is not None else []) + pars[start:end]


def _fill(pars: list[str], w: int) -> tuple[list[str], list[str]]:
    """Riempie una finestra con paragrafi interi fino a w caratteri; se il primo da solo sfora, lo chiude
    all'ultima fine-frase prima di w. Restituisce (finestra, resto)."""
    win, used = [], 0
    for k, p in enumerate(pars):
        if used + len(p) + 2 <= w:
            win.append(p)
            used += len(p) + 2
            continue
        if not win:  # paragrafo gigante: taglio a fine frase
            acc = ""
            for s in sentences(p):
                if len(acc) + len(s) + 1 > w:
                    break
                acc = (acc + " " + s).strip()
            win.append(acc or p[:w])
            rest_p = p[len(acc):].strip() if acc else p[w:]
            return win, ([rest_p] if rest_p else []) + pars[k + 1:]
        return win, pars[k:]
    return win, []


AFTER_NAME = re.compile(r"\s*,?\s*(?:an?\s+[^()]{0,90}?(?:corporation|company|partnership|entity|subsidiary|"
                        r"limited liability company|organized[^()]{0,60}?|incorporated[^()]{0,60}?)\s*)?,?\s*\(")
LEAD = re.compile(r"^(?:(?:the|The|Company|Registrant|and|between|by|with|Inc|Ltd)\b[,.]?\s+)+")


NAME_SPLIT = re.compile(r"(\b(?:Inc|Corp|LLC|Ltd|Co|SA|AG|plc|PLC|LP|N\.V|NV|GmbH|Limited|Corporation|Company|L\.P|"
                        r"B\.V|S\.A|S\.p\.A|SARL|AB|LLP)\.?),?\s+(?:and\s+)?"
                        r"(?!(?:LLC|L\.L\.C|Inc|Ltd|Corp|L\.P|LP|LLP|plc|PLC|AG|SA|S\.A|N\.V|GmbH|Limited)\b)"  # 'Co. LLC'
                        r"(?=(?:[A-Z]|[a-z][A-Z]))")


def legal_names(p: str) -> list[str]:
    """Nomi legali nel paragrafo, senza parole di testa generiche ('Company and Roche Holdings, Inc.' -> 'Roche
    Holdings, Inc.')."""
    out = []
    for m in LEGAL.finditer(p):
        # un elenco "A Inc., B LLC and C Corp." viene letto come un solo match: lo divido dopo ogni suffisso
        pieces = []
        for n in NAME_SPLIT.sub(lambda x: x.group(1) + "\x00", m.group(0)).split("\x00"):
            if pieces and not complete_name(pieces[-1]):  # 'AG' + 'Asset Strategies LLC': era l'inizio del nome
                pieces[-1] += " " + n
            else:
                pieces.append(n)
        for n in pieces:
            n = n.strip(" ,")
            if " and " in n:  # 'X Inc. and Y LLC' -> Y; ma 'Aptevo Research and Development LLC' resta intero
                left = n.rsplit(" and ", 1)[0]
                if LEGAL.search(left + " ") or re.match(r"(?i)(?:the )?company\b", left):
                    n = n.rsplit(" and ", 1)[1]
            n = LEAD.sub("", n).strip(" ,")
            if _norm(n) and _norm(n) not in GENERIC and LEGAL.search(n + " "):
                out.append(n)
    return out


SUF_WORDS = {"inc", "corp", "corporation", "co", "company", "ltd", "limited", "llc", "l", "p", "lp", "llp", "plc", "ag",
             "sa", "s", "a", "n", "v", "nv", "gmbh", "b", "bv", "k", "sarl", "ab", "asa", "pty", "pte", "holdings", "group",
             "partners", "the", "and", "of", "de", "us", "u", "international"}
GROUP_WORD = re.compile(r"(?i)\b(?:parties|managers|agents|lenders|borrowers|investors|purchasers|sellers|guarantors|"
                        r"underwriters|holders|stockholders|shareholders|banks|arrangers|members|sponsors|affiliates|"
                        r"entities|subsidiaries|companies|licensors|licensees|suppliers|customers|counterparties)$")
NOT_PARTY = re.compile(r"(?i)\b(?:products?|services?|transactions?|loans?|notes?|shares|prospectus|offering|"
                       r"securities|assets|properties|capital raise|payments?|territory|field|program)$")
LIST_START = re.compile(r"(?i).*(?:\bwith\b|\bamong\b|\bbetween\b|\bby\b|\band each of\b|\bOn [A-Z][a-z]+ \d{1,2}, \d{4},)")


def complete_name(n: str) -> bool:
    """Nome legale completo: almeno una parola propria oltre al suffisso ('Holdings LLC' no, 'iRobot Holdings LLC' si')."""
    words = [w for w in re.split(r"[^a-z0-9]+", n.lower()) if w]
    return any(w not in SUF_WORDS for w in words)


def _sentence_at(p: str, i: int) -> str:
    """La frase del paragrafo che contiene la posizione i (al massimo ~400 caratteri, centrati sull'alias)."""
    start = 0
    for s in sentences(p):
        j = p.find(s, start)
        if j <= i < j + len(s) + 1:
            return s if len(s) <= 400 else "…" + p[max(j, i - 330):i + 70].strip() + "…"
        start = j + len(s)
    return p[max(0, i - 330):i + 70]


def aliases(body: list[str]) -> dict[str, dict]:
    """Alias definiti nel testo -> {"nomi": [...], "frase": None | frase originale, "gruppo": bool}.
    Singolo: 'Roche Holdings, Inc., a Delaware corporation (... the “Investor”)' -> nomi ['Roche Holdings, Inc.'].
    Gruppo ('collectively', 'together with', 'each a', o parola plurale tipo Managers/Parties): tutti i nomi legali
      dell'elenco che precede la parentesi, piu' gli alias gia' noti citati ('together with Roche Basel'); se non
      riesco a ricostruire almeno due nomi, tengo la frase originale (la mostra cosi' com'e')."""
    out: dict[str, dict] = {}
    for p in body:
        for q in ALIAS.finditer(p):
            alias = q.group(1).strip()
            if alias.lower() in GENERIC or "agreement" in alias.lower() or alias in out:
                continue
            inside = q.group(0)
            # "together with its affiliates" = una societa' con le sue affiliate: NON e' un gruppo di nomi
            inside_g = re.sub(r"(?i)together with (?:its|their) (?:affiliates|subsidiaries)", "", inside)
            group = bool(re.search(r"(?i)collectively|together with|each (?:a|an|of)\b|jointly", inside_g)) or \
                bool(GROUP_WORD.search(alias))
            before = p[:q.start()]
            if not group:
                m = None
                for m in LEGAL.finditer(before[-260:]):
                    pass
                if m is None:
                    continue
                tail = before[-260:][m.end():]
                # tra nome e parentesi solo una descrizione ('a Delaware corporation'), non un verbo o un accordo
                if re.search(r"(?i)\b(?:entered|into|agreement|pursuant|filed|dated|which|that)\b", tail):
                    continue
                a = AFTER_NAME.match(tail + "(")
                if not a or a.end() != len(tail) + 1:
                    continue
                names = legal_names(m.group(0))
                if names and complete_name(names[-1]):
                    out[alias] = {"nomi": [names[-1]], "frase": None, "gruppo": False}
                continue
            seg = before[-600:]
            ls = LIST_START.match(seg)
            seg = seg[ls.end():] if ls else seg
            seg = seg[seg.rfind(")") + 1:]  # un alias definito prima chiude l'entita' precedente ('(“Merrimack”)')
            names = [n for n in legal_names(seg) if complete_name(n)]
            last = None
            for last in LEGAL.finditer(seg):
                pass
            gap = seg[last.end():] if last else seg
            if re.search(r"(?i)\b(?:agreement|amendment|contract|plan|support|facility|offering|notes?)\b", gap):
                continue  # l'alias e' il nome di un accordo/strumento ("...entered into a restructuring support agreement (the “RSA”)")
            descr = bool(re.search(r"(?i)\b(?:certain|other|existing|various|its|their|such)\b", gap)) or len(gap.split()) > 5
            if descr:
                names = []  # l'alias si riferisce a una descrizione ("certain existing stockholders"), non all'elenco
            else:
                for a2, v in out.items():  # 'together with Roche Basel, “Roche”'
                    if re.search(r"\b" + re.escape(a2) + r"\b", inside + seg[-80:]):
                        names += [n for n in v["nomi"] if n not in names]
            self_ref = bool(re.search(r"(?i)\bthe company\b|\bwe\b", inside + seg))
            names = list(dict.fromkeys(names))
            if not names and not GROUP_WORD.search(alias):
                continue  # 'Products', 'Loans', 'Prospectus': termini definiti che non sono parti
            if NOT_PARTY.search(alias):
                continue
            if len(names) >= 2 or (names and self_ref):
                out[alias] = {"nomi": names, "frase": None, "gruppo": True, "con_dichiarante": self_ref}
            else:
                out[alias] = {"nomi": names, "frase": _sentence_at(p, q.start()), "gruppo": True,
                              "con_dichiarante": self_ref}
    return out


AGR = re.compile(r"((?:[A-Z][\w,&’'\-]*\s+(?:and\s+|of\s+|for\s+|to\s+|the\s+)?){0,8}"
                 r"(?:Agreement|Term Sheet|Amendment|Contract|License|Arrangement))\s*,?\s*\(\s*(?:the\s+|collectively,?\s+the\s+)?"
                 r"[“\"]\s*([^”\"]{2,60}?)\s*[”\"]")


def agreement_aliases(body: list[str]) -> dict[str, str]:
    """'an Option, Collaboration and License Agreement (the “Collaboration Agreement”)' ->
    {'Collaboration Agreement': 'Option, Collaboration and License Agreement'}: dice il TIPO di accordo anche nelle
    finestre che usano solo il nome breve."""
    out = {}
    for p in body:
        for m in AGR.finditer(p):
            full = LEAD.sub("", m.group(1).strip(" ,"))
            full = re.sub(r"^(?:an?|An?|into)\s+", "", full)
            alias = m.group(2).strip()
            # solo alias che sono nomi di accordi ('Closing', 'IVD Kits' sono altri termini definiti) e nome completo
            # informativo (almeno due parole, diverso dall'alias)
            if (re.search(r"(?i)agreement|term sheet|amendment|contract|license|arrangement", alias)
                    and len(full.split()) >= 2 and alias.lower() != full.lower()):
                out.setdefault(alias, full)
    return out


def _defs(win: list[str], party: dict, own: dict, agr: dict) -> str:
    """Riga di definizioni per la finestra: solo gli alias che la finestra usa.
    accordi: “Collaboration Agreement” = Option, Collaboration and License Agreement
    esterni: “Investor” = Roche Holdings, Inc. | gruppi: “Managers” = A, B, C e D | non ricostruibili: la frase originale
    lato dichiarante: “Purchaser” = Net Power, LLC (società del dichiarante)"""
    txt = " ".join(win)
    has = lambda a: re.search(r"\b" + re.escape(a) + r"\b", txt)

    def fmt(a, v, own_side):
        if v["frase"]:
            return f"“{a}”: «{v['frase']}»"
        nomi = v["nomi"]
        s = nomi[0] if len(nomi) == 1 else ", ".join(nomi[:-1]) + " e " + nomi[-1]
        if v.get("con_dichiarante"):
            s = "il dichiarante e " + s if not own_side else s + " (insieme al dichiarante)"
        return f"“{a}” = {s}" + (" (società del dichiarante)" if own_side else "")
    used = [f"“{a}” = {n}" for a, n in agr.items() if a in txt] + \
           [fmt(a, v, True) for a, v in own.items() if has(a)] + \
           [fmt(a, v, False) for a, v in party.items() if has(a)]
    return ("Definizioni: " + "; ".join(used)) if used else ""


def _is_own(name: str, fk: str) -> bool:
    """Il nome e' il dichiarante o una sua societa' ('Net Power, LLC' per NET Power Inc., 'BeiGene Suzhou Co.')."""
    n = _norm(name)
    first = fk.split(" ")[0] if fk else ""
    return bool(n) and (fk in n or n in fk or (len(first) >= 4 and n.split(" ")[0] == first))


def cut_8k(pars: list[str], filer: str, span: int = W_8K, w: int = W_WIN) -> dict:
    """Corpo dell'8-K. Item 1.01 (con l'eventuale nota esplicativa): i primi `span` caratteri tutti, chiusi a fine
    paragrafo; il resto dell'Item 1.01 e gli altri Item (2.03, 3.02, 5.02, 8.01...) solo nei paragrafi che citano
    un'azienda esterna (nome legale o alias). Testo standard (forward-looking, 'qualified in its entirety'...) mai.
    Poi finestre corte da w caratteri (paragrafi consecutivi), ognuna con in testa le definizioni che usa: alias delle
    aziende esterne, alias del dichiarante e delle sue societa' (segnati 'dichiarante'), nomi brevi degli accordi."""
    body = body_8k(pars)
    k = next((j for j in range(1, len(body)) if ITEM.match(body[j]) and ITEM.match(body[j]).groups() != ("1", "01")),
             len(body))
    main, rest = _fill(body[:k], span)
    rest = rest + body[k:]
    party = aliases(body)
    fk = _norm(filer)
    # lato dichiarante: tutti i nomi sono il dichiarante o sue societa' (gruppi misti col dichiarante: esterni)
    own = {a: v for a, v in party.items() if v["nomi"] and all(_is_own(n, fk) for n in v["nomi"])}
    ext = {a: v for a, v in party.items() if a not in own}
    agr = agreement_aliases(body)

    def external(p):
        return any(not _is_own(n, fk) for n in legal_names(p)) or \
            any(re.search(r"\b" + re.escape(a) + r"\b", p) for a, v in ext.items()
                if not v["nomi"] or any(not _is_own(n, fk) for n in v["nomi"]))
    main = [strip_boiler(p) for p in main]
    rest = [strip_boiler(p) for p in rest]
    units, n = [], 0
    for p in main:
        if not p:
            n += 1
            continue
        for piece in split_long(p, w):
            units.append((n, piece))
            n += 1
    sel_chars = 0
    for j, p in enumerate(rest):
        n += 1
        keep = bool(p) and (external(p) or (is_heading(p) and j + 1 < len(rest) and external(rest[j + 1])))
        if keep:
            for piece in split_long(p, w):
                units.append((n, piece))
                n += 1
            sel_chars += len(p)
        else:
            n += 1  # paragrafo scartato: interrompe la consecutivita'
    wins = []
    for win in pack(units, w):
        head = _defs(win, ext, own, agr)
        wins.append(([head] if head else []) + win)
    return {"body_chars": sum(len(p) for p in body), "span_chars": sum(len(p) for p in main),
            "rest_chars": sum(len(p) for p in rest), "rest_selected_chars": sel_chars,
            "aliases": party, "accordi": agr, "windows": wins}


# ------------------------------------------------------------------ main: i 98 documenti di test
def raw_html(cid: str, url: str) -> str:
    from sec import get
    RAW.mkdir(parents=True, exist_ok=True)
    p = RAW / f"{cid}.htm"
    if not p.exists():
        p.write_bytes(get(url).content)
    return decode(p.read_bytes())


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    docs = []
    for p in sorted((ROOT / "data" / "staging" / "chunks").glob("*.jsonl")):
        docs += [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines()]
    for f in ("10K", "8K"):
        docs += [json.loads(l) for l in (ROOT / "data/staging/chunks_test2" / f"{f}.jsonl").read_text(encoding="utf-8").splitlines()]
    rows = []
    for d in docs:
        fonte = "10K" if d["chunk_id"].startswith("10K") else "8K"
        pars = html_to_paragraphs(raw_html(d["chunk_id"], d["url"]))
        r = {k: d[k] for k in ("chunk_id", "cik", "nome", "data_nota", "url")} | {"fonte": fonte, "old_text": d["text"],
                                                                                    "n_par_doc": len(pars)}
        if fonte == "10K":
            r["windows"] = cut_10k(pars)
        else:
            r |= cut_8k(pars, d["nome"])
        rows.append(r)
        print(d["chunk_id"], fonte, len(pars), "paragrafi nel documento", flush=True)
    (OUT / "test_cuts.jsonl").write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
