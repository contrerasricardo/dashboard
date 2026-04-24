"""
SIGMA TERMINAL — Argentina Quant Dashboard
Stack: SQLite + APScheduler + HTTP

SETUP:    pip install yfinance requests apscheduler pandas
CORRER:   python quant_dashboard.py → http://localhost:8050
BACKGROUND: nohup python quant_dashboard.py > dashboard.log 2>&1 &
            kill $(cat dashboard.pid)
"""

import os, time, logging, requests, warnings, threading, json
import psycopg2, psycopg2.extras
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

import pandas as pd
import numpy as np
import yfinance as yf
from apscheduler.schedulers.background import BackgroundScheduler

warnings.filterwarnings("ignore")

# ─── CASHFLOWS SOBERANOS ─────────────────────────────────────────────────────
import json as _json
import glob as _glob

_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
_CF_JSON    = os.path.join(_SCRIPT_DIR, "bonds_cf.json")

def _parse_excel_cf(xlsx_path):
    import pandas as _pd
    from datetime import datetime as _dt
    _today = _dt.now()
    _xl = _pd.ExcelFile(xlsx_path)
    _out = {}
    for _sheet in _xl.sheet_names:
        _df = _pd.read_excel(xlsx_path, sheet_name=_sheet, header=None)
        _rows = _df.iloc[3:].copy()
        _rows.columns = ["fecha","vr","renta","amort","obs","total"]
        _rows["fecha"] = _pd.to_datetime(_rows["fecha"], errors="coerce")
        _rows = _rows.dropna(subset=["fecha"])
        _rows["total"] = _pd.to_numeric(_rows["total"], errors="coerce").fillna(0)
        _fut = _rows[_rows["fecha"] > _today]
        result = []
        for _, r in _fut.iterrows():
            dias = (r["fecha"] - _today).days
            if dias > 0 and float(r["total"]) > 0:
                result.append({"fecha": str(r["fecha"].date()), "total": float(r["total"]),
                                "dias": dias, "years": round(dias / 365.25, 4)})
        _out[_sheet] = result
    return _out

if os.path.exists(_CF_JSON):
    try:
        with open(_CF_JSON) as _f:
            BONDS_CF = _json.load(_f)
        print(f"[CF] bonds_cf.json cargado: {len(BONDS_CF)} bonos")
    except Exception as _e:
        BONDS_CF = {}
        print(f"[CF] Error leyendo JSON: {_e}")
else:
    _xlsx_candidates = (
        _glob.glob(os.path.join(_SCRIPT_DIR, "*CF*GOV*.xlsx")) +
        _glob.glob(os.path.join(_SCRIPT_DIR, "*GOV*BOND*.xlsx")) +
        _glob.glob(os.path.join(_SCRIPT_DIR, "*CF*.xlsx")) +
        _glob.glob(os.path.join(_SCRIPT_DIR, "*.xlsx"))
    )
    _xlsx_path = _xlsx_candidates[0] if _xlsx_candidates else None
    if _xlsx_path:
        try:
            print(f"[CF] Procesando Excel: {os.path.basename(_xlsx_path)}")
            BONDS_CF = _parse_excel_cf(_xlsx_path)
            with open(_CF_JSON, "w") as _f:
                _json.dump(BONDS_CF, _f, indent=2)
            print(f"[CF] {len(BONDS_CF)} bonos procesados y guardados en bonds_cf.json")
        except Exception as _e:
            BONDS_CF = {}
            print(f"[CF] Error procesando Excel: {_e}")
    else:
        BONDS_CF = {}
        print("[CF] No se encontro bonds_cf.json ni Excel. Soberanos sin TIR.")

# ─── CONFIG ───────────────────────────────────────────────────────────────────
CONFIG = {
    "TZ":      ZoneInfo("America/Argentina/Buenos_Aires"),
    "PORT":    int(os.environ.get("PORT", 8050)),

    "ADR_TICKERS": {
        "PAM":   {"ratio_cedear": 25, "sector": "Energía",     "nombre": "Pampa Energía"},
        "VIST":  {"ratio_cedear": 1,  "sector": "Energía",     "nombre": "Vista Energy"},
        "YPF":   {"ratio_cedear": 1,  "sector": "Energía",     "nombre": "YPF"},
        "BBAR":  {"ratio_cedear": 3,  "sector": "Financiero",  "nombre": "BBVA Argentina"},
        "BMA":   {"ratio_cedear": 10, "sector": "Financiero",  "nombre": "Banco Macro"},
        "GGAL":  {"ratio_cedear": 10, "sector": "Financiero",  "nombre": "Galicia"},
        "SUPV":  {"ratio_cedear": 5,  "sector": "Financiero",  "nombre": "Supervielle"},
        "CRESY": {"ratio_cedear": 10, "sector": "Agro",        "nombre": "Cresud"},
        "IRS":   {"ratio_cedear": 10, "sector": "Real Estate", "nombre": "IRSA"},
        "CEPU":  {"ratio_cedear": 10, "sector": "Energía",     "nombre": "Central Puerto"},
        "EDN":   {"ratio_cedear": 20, "sector": "Utilities",   "nombre": "Edenor"},
        "TGS":   {"ratio_cedear": 5,  "sector": "Energía",     "nombre": "Transportadora Gas"},
        "LOMA":  {"ratio_cedear": 5,  "sector": "Materiales",  "nombre": "Loma Negra"},
        "TX":    {"ratio_cedear": 1,  "sector": "Materiales",  "nombre": "Ternium"},
        "TEO":   {"ratio_cedear": 5,  "sector": "Telecom",     "nombre": "Telecom Argentina"},
        "MELI":  {"ratio_cedear": 1,  "sector": "Tech",        "nombre": "MercadoLibre"},
        "GLOB":  {"ratio_cedear": 1,  "sector": "Tech",        "nombre": "Globant"},
    },
    "CEDEAR_TICKERS": [
        "AAPL","AMZN","AMD","ADBE","AMAT","ARM","ASML","AVGO","BABA","BBD",
        "BITF","BRK-B","COIN","CVX","DIS","GE","GEV","GOOGL","GPRK",
        "HUT","IBM","INTC","JNJ","JPM","KO","LLY","MCD","MELI",
        "META","MSTR","MU","NFLX","NIO","NKE","NU","NVDA","PBR",
        "PEP","PFE","PLTR","QCOM","TSLA","TSM","UBER","UNH","V","VALE",
        "VIST","WMT","XOM",
    ],
    "CEDEAR_NAMES": {
        "AAPL":"Apple","AMZN":"Amazon","AMD":"AMD","ADBE":"Adobe",
        "AMAT":"Applied Materials","ARM":"Arm Holdings","ASML":"ASML",
        "AVGO":"Broadcom","BABA":"Alibaba","BBD":"Bradesco",
        "BITF":"Bitfarms","BRK-B":"Berkshire B","COIN":"Coinbase",
        "CVX":"Chevron","DIS":"Disney","GE":"GE Aerospace","GEV":"GE Vernova",
        "GOOGL":"Alphabet","GPRK":"GeoPark","HUT":"Hut 8","IBM":"IBM",
        "INTC":"Intel","JNJ":"J&J","JPM":"JPMorgan","KO":"Coca-Cola",
        "LLY":"Eli Lilly","MCD":"McDonald's","MELI":"MercadoLibre",
        "META":"Meta","MSTR":"MicroStrategy","MU":"Micron","NFLX":"Netflix",
        "NIO":"NIO","NKE":"Nike","NU":"Nu Holdings","NVDA":"Nvidia",
        "PBR":"Petrobras","PEP":"PepsiCo","PFE":"Pfizer","PLTR":"Palantir",
        "QCOM":"Qualcomm","TSLA":"Tesla","TSM":"TSMC","UBER":"Uber",
        "UNH":"UnitedHealth","V":"Visa","VALE":"Vale","VIST":"Vista O&G",
        "WMT":"Walmart","XOM":"ExxonMobil",
    },
    "MACRO_TICKERS": ["SPY","TLT","UUP","EMB","GLD","IEUR","FXI","ILF","EWZ","EWW","ECH","EPU","COLO","ARGT"],
    "MACRO_NAMES": {
        "SPY":"S&P 500","TLT":"US 20Y","UUP":"DXY","EMB":"EM Bonds",
        "GLD":"Gold","IEUR":"Europa","FXI":"China","ILF":"Latam 40",
        "EWZ":"Brasil","EWW":"México","ECH":"Chile","EPU":"Perú",
        "COLO":"Colombia","ARGT":"Argentina",
    },
    "MERV_TICKER": "^MERV",
    "CCL_PAIRS": [
        {"local": "YPFD.BA", "adr": "YPF",  "ratio": 1},
        {"local": "GGAL.BA", "adr": "GGAL", "ratio": 10},
    ],
    "SOBERANOS_D": ["AL29D","AL30D","AL35D","AL41D","GD29D","GD30D","GD35D","GD38D","GD41D","AE38D","AN29D","AO27D","AO28D"],
    "SOBERANOS_C": ["AL29C","AL30C","AL35C","AL41C","GD29C","GD30C","GD35C","GD38C","GD41C","AE38C","AN29C","AO27C","AO28C"],
    "MOM_WINDOW": 20, "REVERSAL_WINDOW": 60, "REVERSAL_Z_THRESH": 2.0,
    "VOL_WINDOW": 20, "FETCH_INTERVAL_MIN": 30,
}

ART = CONFIG["TZ"]
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler("dashboard.log"), logging.StreamHandler()])
log = logging.getLogger(__name__)

# ─── DB ───────────────────────────────────────────────────────────────────────
def get_conn():
    url = os.environ["DATABASE_URL"]
    if url.startswith("postgres://"):
        url = url.replace("postgres://", "postgresql://", 1)
    return psycopg2.connect(url)

def init_db():
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("""CREATE TABLE IF NOT EXISTS prices (
        id SERIAL PRIMARY KEY, ticker TEXT NOT NULL, date TEXT NOT NULL,
        close REAL, volume REAL, source TEXT DEFAULT 'yfinance', UNIQUE(ticker, date))""")
    cur.execute("""CREATE TABLE IF NOT EXISTS macro (
        id SERIAL PRIMARY KEY, variable TEXT NOT NULL, date TEXT NOT NULL,
        value REAL, source TEXT, UNIQUE(variable, date))""")
    cur.execute("""CREATE TABLE IF NOT EXISTS signals (
        id SERIAL PRIMARY KEY, ticker TEXT NOT NULL, date TEXT NOT NULL,
        signal TEXT, value REAL, direction TEXT, UNIQUE(ticker, date, signal))""")
    cur.execute("""CREATE TABLE IF NOT EXISTS bonds_live (
        id SERIAL PRIMARY KEY, ticker TEXT NOT NULL, fetched_at TEXT NOT NULL,
        precio REAL, var_pct REAL, ley TEXT, moneda TEXT, tipo TEXT, emisor TEXT,
        UNIQUE(ticker, fetched_at))""")
    conn.commit(); cur.close(); conn.close()

def db_upsert(table, rows):
    if not rows: return
    conn = get_conn()
    cur = conn.cursor()
    cols = list(rows[0].keys())
    sql = f"INSERT INTO {table} ({','.join(cols)}) VALUES ({','.join(['%s']*len(cols))}) ON CONFLICT DO NOTHING"
    cur.executemany(sql, [tuple(r[c] for c in cols) for r in rows])
    conn.commit(); cur.close(); conn.close()

def db_query(sql, params=()):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(sql, params if params else None)
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    cur.close(); conn.close()
    return pd.DataFrame(rows, columns=cols) if rows else pd.DataFrame(columns=cols)

# ─── COLLECTORS ───────────────────────────────────────────────────────────────
def fetch_yfinance():
    ba = [p["local"] for p in CONFIG["CCL_PAIRS"]]
    tickers = list(CONFIG["ADR_TICKERS"]) + CONFIG["CEDEAR_TICKERS"] + CONFIG["MACRO_TICKERS"] + [CONFIG["MERV_TICKER"]] + ba
    try:
        raw = yf.download(tickers, period="1y", auto_adjust=True, progress=False, threads=True)["Close"]
        if isinstance(raw.columns, pd.MultiIndex): raw.columns = raw.columns.get_level_values(0)
        rows = [{"ticker": t, "date": d.strftime("%Y-%m-%d"), "close": round(float(c), 4), "volume": None}
                for t in raw.columns for d, c in raw[t].dropna().items()]
        db_upsert("prices", rows)
        log.info("yfinance: %d rows, %d tickers", len(rows), len(raw.columns))
    except Exception as e: log.error("fetch_yfinance: %s", e)

def fetch_bcra():
    import urllib3; urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    variables = {
        1:"reservas_musd", 4:"tc_mayorista", 5:"tc_minorista",
        7:"badlar_privados_tna", 8:"badlar_total_tna",
        9:"tm20_privados_tna", 11:"tamar_tna", 14:"call_baibar_tna",
        15:"base_monetaria", 16:"circulacion_monetaria", 17:"billetes_publico",
        18:"billetes_entidades", 19:"cta_cte_bcra", 25:"tasa_pase_activo_tna",
        31:"uva_index", 32:"icl_index",
        27:"inflacion_mensual", 28:"inflacion_interanual",
        29:"inflacion_esperada_12m", 30:"cer", 34:"tasa_pf_30d",
        1232:"m1", 1233:"m2", 1234:"m3", 1239:"m2_privado",
    }
    rows = []; today = datetime.now(ART).strftime("%Y-%m-%d")
    session = requests.Session(); session.verify = False
    session.headers.update({"User-Agent": "Mozilla/5.0"})
    for var_id, var_name in variables.items():
        url = f"https://api.bcra.gob.ar/estadisticas/v4.0/monetarias/{var_id}?desde=2022-01-01&hasta={today}&limit=1000"
        for attempt in range(3):
            try:
                r = session.get(url, timeout=15); r.raise_for_status()
                results = r.json().get("results") or []
                if not results: break
                for item in results[0].get("detalle", []):
                    try: rows.append({"variable":var_name,"date":str(item["fecha"])[:10],"value":float(item["valor"]),"source":"bcra"})
                    except: continue
                log.info("BCRA %s: %d", var_name, len(results[0].get("detalle",[]))); break
            except: time.sleep(2**attempt)
        time.sleep(0.3)
    db_upsert("macro", rows); log.info("BCRA total: %d", len(rows))

def fetch_fx():
    rows = []; today = datetime.now(ART).strftime("%Y-%m-%d")
    try:
        mapping = {"oficial":"dolar_oficial_venta","blue":"dolar_blue_venta","bolsa":"dolar_mep_venta","contadoconliqui":"dolar_ccl_venta"}
        for item in requests.get("https://dolarapi.com/v1/dolares", timeout=8).json():
            key = mapping.get(item.get("casa","").lower())
            if key and item.get("venta"): rows.append({"variable":key,"date":today,"value":float(item["venta"]),"source":"dolarapi"})
    except Exception as e: log.warning("DolarAPI: %s", e)
    try:
        for item in requests.get("https://api.argentinadatos.com/v1/finanzas/indices/riesgo-pais",timeout=8).json():
            rows.append({"variable":"riesgo_pais","date":item["fecha"][:10],"value":float(item["valor"]),"source":"argentinadatos"})
    except Exception as e: log.warning("ArgentinaDatos: %s", e)
    db_upsert("macro", rows); log.info("FX+RP: %d", len(rows))

def fetch_bonds():
    now_str = datetime.now(ART).strftime("%Y-%m-%d %H:%M"); rows = []
    try:
        data = requests.get("https://data912.com/live/arg_bonds", timeout=15).json()
        todos = set(CONFIG["SOBERANOS_D"] + CONFIG["SOBERANOS_C"])
        for b in data:
            ticker = str(b.get("symbol") or b.get("s","")).upper()
            if ticker not in todos: continue
            suf = ticker[-1]; moneda = "USD-MEP" if suf=="D" else "USD-Cable"
            ley = "NY" if ticker[:2] == "GD" else "ARG"
            try:
                rows.append({"ticker":ticker,"fetched_at":now_str,
                    "precio":float(b.get("c") or b.get("px_bid") or 0),
                    "var_pct":float(b.get("pct_change") or 0),
                    "ley":ley,"moneda":moneda,"tipo":"SOBERANO","emisor":"Rep. Argentina"})
            except: continue
        log.info("Soberanos: %d", len(rows))
    except Exception as e: log.warning("bonds: %s", e)
    if rows: db_upsert("bonds_live", rows)

def fetch_all():
    log.info("=== FETCH START ===")
    threads = [threading.Thread(target=f, daemon=True) for f in (fetch_yfinance, fetch_bcra, fetch_fx, fetch_bonds)]
    for t in threads: t.start()
    for t in threads: t.join(timeout=90)
    log.info("=== FETCH END ==="); compute_signals()

# ─── SIGNALS ──────────────────────────────────────────────────────────────────
def get_price_series(ticker, days=252):
    cutoff = (datetime.now(ART) - timedelta(days=days)).strftime("%Y-%m-%d")
    df = db_query("SELECT date, close FROM prices WHERE ticker=%s AND date>=%s ORDER BY date", (ticker, cutoff))
    if df.empty: return pd.Series(dtype=float)
    df["date"] = pd.to_datetime(df["date"])
    return df.set_index("date")["close"]

def get_macro_series(var, days=365):
    cutoff = (datetime.now(ART) - timedelta(days=days)).strftime("%Y-%m-%d")
    df = db_query("SELECT date, value FROM macro WHERE variable=%s AND date>=%s ORDER BY date", (var, cutoff))
    if df.empty: return pd.Series(dtype=float)
    df["date"] = pd.to_datetime(df["date"])
    return df.set_index("date")["value"]

def compute_signals():
    today = datetime.now(ART).strftime("%Y-%m-%d"); rows = []
    ba = [p["local"] for p in CONFIG["CCL_PAIRS"]]
    all_t = list(CONFIG["ADR_TICKERS"]) + CONFIG["CEDEAR_TICKERS"] + CONFIG["MACRO_TICKERS"] + [CONFIG["MERV_TICKER"]] + ba
    for ticker in all_t:
        s = get_price_series(ticker)
        if s.empty: continue
        w = CONFIG["MOM_WINDOW"]
        if len(s) >= w+1:
            mom = float(s.iloc[-1]/s.iloc[-w]-1)
            rows.append({"ticker":ticker,"date":today,"signal":"momentum_20d","value":round(mom,4),"direction":"LONG" if mom>0 else "SHORT"})
        rw = CONFIG["REVERSAL_WINDOW"]
        if len(s) >= rw:
            recent = s.iloc[-rw:]; z = float((s.iloc[-1]-recent.mean())/(recent.std()+1e-9))
            zt = CONFIG["REVERSAL_Z_THRESH"]
            rows.append({"ticker":ticker,"date":today,"signal":"zscore_60d","value":round(z,4),
                "direction":"SHORT" if z>zt else "LONG" if z<-zt else "NEUTRAL"})
        vw = CONFIG["VOL_WINDOW"]
        if len(s) >= vw+1:
            vol = float(np.log(s/s.shift(1)).dropna().iloc[-vw:].std()*np.sqrt(252))
            rows.append({"ticker":ticker,"date":today,"signal":"vol_realizada_20d","value":round(vol,4),"direction":"HIGH" if vol>0.40 else "NORMAL"})
    db_upsert("signals", rows); log.info("Signals: %d", len(rows))

# ─── HELPERS ──────────────────────────────────────────────────────────────────
def get_macro(var):
    df = db_query("SELECT value FROM macro WHERE variable=%s ORDER BY date DESC LIMIT 1", (var,))
    return float(df["value"].iloc[0]) if not df.empty else None

def get_signal(ticker, signal):
    df = db_query("SELECT value, direction FROM signals WHERE ticker=%s AND signal=%s ORDER BY date DESC LIMIT 1", (ticker, signal))
    if df.empty: return None, "NEUTRAL"
    return float(df["value"].iloc[0]), df["direction"].iloc[0]

def cer_var():
    df = db_query("SELECT value FROM macro WHERE variable='cer' ORDER BY date DESC LIMIT 2")
    if len(df) < 2: return None
    return float((df["value"].iloc[0]/df["value"].iloc[1]-1)*100)

def ccl_impl():
    vals = []
    for par in CONFIG["CCL_PAIRS"]:
        s_ba = get_price_series(par["local"], days=5); s_adr = get_price_series(par["adr"], days=5)
        if s_ba.empty or s_adr.empty: continue
        idx = s_ba.index.intersection(s_adr.index)
        if idx.empty: continue
        vals.append(float(s_ba[idx[-1]])/(float(s_adr[idx[-1]])*par["ratio"]))
    return round(sum(vals)/len(vals), 2) if vals else None

# ─── MOTOR TIR / DURATION ────────────────────────────────────────────────────
def ytm_newton(flows_years, flows_total, price, tol=1e-8, max_iter=200):
    """TIR por Newton-Raphson. price = precio sucio por c/100 VN."""
    if not flows_total or price <= 0: return None
    r = 0.08
    for _ in range(max_iter):
        pv  = sum(c / (1+r)**t for c, t in zip(flows_total, flows_years) if t > 0)
        dpv = sum(-t * c / (1+r)**(t+1) for c, t in zip(flows_total, flows_years) if t > 0)
        if abs(dpv) < 1e-12: break
        r_new = r - (pv - price) / dpv
        if abs(r_new - r) < tol: return r_new
        r = max(r_new, -0.99)
    return r

def mod_duration(flows_years, flows_total, ytm):
    """Modified Duration en años."""
    if ytm is None or ytm <= -1: return None
    pv_flows = [c / (1+ytm)**t for c, t in zip(flows_total, flows_years) if t > 0]
    total_pv = sum(pv_flows)
    if total_pv <= 0: return None
    t_pos = [t for t in flows_years if t > 0]
    mac = sum(t * pv / total_pv for t, pv in zip(t_pos, pv_flows))
    return mac / (1 + ytm)

def calc_bond_metrics(bond_base, price_usd):
    """Calcula TIR y DM dado precio en USD para un bono base (sin sufijo)."""
    cf = BONDS_CF.get(bond_base)
    if not cf or price_usd is None or price_usd <= 0:
        return None, None
    from datetime import datetime
    today = datetime.now()
    years = []
    totals = []
    for row in cf:
        fecha = datetime.strptime(row['fecha'], "%Y-%m-%d")
        t = (fecha - today).days / 365.25
        c = float(row['total'])
        if t > 0 and c > 0:
            years.append(t)
            totals.append(c)
    if not years: return None, None
    ytm = ytm_newton(years, totals, price_usd)
    md  = mod_duration(years, totals, ytm)
    return ytm, md

def series_to_chartjs(series, limit=180):
    s = series.dropna().tail(limit)
    labels = [str(d.date()) for d in s.index]
    data = [round(float(v), 4) for v in s.values]
    return json.dumps(labels), json.dumps(data)

def get_bonds_latest(tipo):
    df = db_query("""SELECT ticker,precio,var_pct,ley,moneda,fetched_at FROM bonds_live
        WHERE tipo=%s AND fetched_at=(SELECT MAX(fetched_at) FROM bonds_live WHERE tipo=%s) ORDER BY ticker""", (tipo,tipo))
    return df

# ─── HTML ─────────────────────────────────────────────────────────────────────
CSS = """
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600&family=JetBrains+Mono:wght@300;400;500&display=swap');

:root {
  --bg:        #f4f5f7;
  --bg2:       #ffffff;
  --bg3:       #f0f1f3;
  --border:    #e2e4e8;
  --border2:   #c8ccd4;
  --text:      #1a2332;
  --text2:     #44546a;
  --text3:     #8497b0;
  --accent:    #2e6eb5;
  --accent2:   #1e4f8a;
  --ny:        #c55a11;
  --arg:       #8497b0;
  --green:     #2d7a4f;
  --red:       #b83232;
  --yellow:    #a07010;
  --font-mono: 'JetBrains Mono', monospace;
  --font-sans: 'Inter', sans-serif;
}

* { box-sizing:border-box; margin:0; padding:0; }
html { scroll-behavior:smooth; }
body { background:var(--bg); color:var(--text); font-family:var(--font-sans); font-size:12px; overflow-x:hidden; }

/* Header */
.terminal-header {
  background:#ffffff;
  border-bottom:1px solid var(--border2);
  padding:12px 24px;
  display:flex; align-items:center; justify-content:space-between;
  position:sticky; top:0; z-index:100;
  box-shadow:0 1px 4px rgba(0,0,0,.06);
}
.terminal-logo { display:flex; align-items:center; gap:10px; }
.logo-mark {
  width:30px; height:30px; border:1.5px solid var(--accent);
  display:flex; align-items:center; justify-content:center;
  font-size:13px; font-weight:600; color:var(--accent);
  clip-path:polygon(50% 0%,100% 25%,100% 75%,50% 100%,0% 75%,0% 25%);
  background:rgba(46,110,181,.07);
}
.logo-text { font-family:var(--font-sans); font-size:15px; font-weight:600; color:var(--text); letter-spacing:1.5px; }
.logo-sub { font-size:9px; color:var(--text3); letter-spacing:2.5px; text-transform:uppercase; margin-top:1px; }
.header-time { font-size:11px; color:var(--text2); font-family:var(--font-mono); text-align:right; }
.header-time .date { color:var(--text3); font-size:10px; }
.live-dot { display:inline-block; width:6px; height:6px; background:var(--green); border-radius:50%;
  margin-right:6px; animation:pulse 2s infinite; }
@keyframes pulse { 0%,100%{opacity:1;} 50%{opacity:.25;} }

/* Tabs */
.tabs { display:flex; gap:0; background:#ffffff; border-bottom:1px solid var(--border); padding:0 24px; }
.tab {
  padding:9px 16px; cursor:pointer; color:var(--text3); font-size:11px;
  letter-spacing:1px; text-transform:uppercase; border-bottom:2px solid transparent;
  transition:all .15s; font-family:var(--font-sans); font-weight:500;
  display:flex; align-items:center; gap:5px;
}
.tab:hover { color:var(--text2); }
.tab.active { color:var(--accent); border-bottom:2px solid var(--accent); }

/* Layout */
.content { padding:16px 24px; }
.grid-3 { display:grid; grid-template-columns:1fr 1fr 2.2fr; gap:12px; margin-bottom:12px; }
.grid-2 { display:grid; grid-template-columns:1fr 1fr; gap:12px; margin-bottom:12px; }
.grid-4 { display:grid; grid-template-columns:repeat(4,1fr); gap:12px; margin-bottom:12px; }
.full { grid-column:1/-1; }

/* Cards */
.card {
  background:#ffffff; border:1px solid var(--border); border-radius:5px;
  padding:14px; position:relative;
  transition:border-color .15s, box-shadow .15s;
}
.card:hover { border-color:var(--border2); box-shadow:0 2px 8px rgba(0,0,0,.05); }
.card-title {
  font-size:9px; color:var(--text3); letter-spacing:1.5px; text-transform:uppercase;
  font-family:var(--font-sans); font-weight:600; margin-bottom:12px;
  display:flex; align-items:center; gap:6px;
}
.card-title::before { content:''; width:2px; height:9px; background:var(--accent); border-radius:1px; flex-shrink:0; }

/* KPI blocks */
.kpi-grid { display:grid; grid-template-columns:1fr 1fr; gap:8px; }
.kpi { padding:8px 10px; background:var(--bg3); border:1px solid var(--border); border-radius:4px; }
.kpi-label { font-size:9px; color:var(--text3); letter-spacing:1px; text-transform:uppercase; margin-bottom:3px; }
.kpi-value { font-size:15px; font-weight:600; color:var(--text); font-family:var(--font-mono); }
.kpi-value.accent { color:var(--accent); }
.kpi-value.gold   { color:var(--yellow); }
.kpi-value.green  { color:var(--green); }
.kpi-value.red    { color:var(--red); }
.kpi-value.yellow { color:var(--yellow); }

/* FX rows */
.fx-row { display:flex; justify-content:space-between; align-items:center;
  padding:5px 0; border-bottom:1px solid var(--border); }
.fx-row:last-child { border-bottom:none; }
.fx-label { color:var(--text2); font-size:11px; }
.fx-val { font-size:13px; font-weight:500; color:var(--text); font-family:var(--font-mono); }
.fx-sep { width:1px; height:20px; background:var(--border); margin:4px 0; }

/* Tables */
table { width:100%; border-collapse:collapse; }
thead tr { border-bottom:1px solid var(--border2); }
thead td { color:var(--text3); font-size:9px; letter-spacing:1px; text-transform:uppercase;
  padding:4px 6px 8px; font-family:var(--font-sans); font-weight:600; }
tbody tr { border-bottom:1px solid var(--border); transition:background .12s; }
tbody tr:hover { background:rgba(46,110,181,.04); }
td { padding:5px 6px; }
.tk { font-weight:600; color:var(--text); font-size:11.5px; font-family:var(--font-mono); }
.nm { color:var(--text2); font-size:10px; }
.sc { font-size:10px; color:var(--text3); }
.right { text-align:right; }
.pos { color:var(--green); } .neg { color:var(--red); } .neu { color:var(--text3); }
.sig-long { color:var(--green); font-weight:600; font-size:11px; }
.sig-short { color:var(--red); font-weight:600; font-size:11px; }
.sig-flat { color:var(--text3); font-size:11px; }

/* Badges */
.badge { font-size:9px; padding:2px 6px; border-radius:2px; letter-spacing:.5px; font-weight:600; }
.badge-ny  { background:rgba(197,90,17,.08); color:var(--ny); border:1px solid rgba(197,90,17,.2); }
.badge-arg { background:rgba(132,151,176,.10); color:var(--accent2); border:1px solid rgba(132,151,176,.3); }

/* Chart containers */
.chart-wrap { position:relative; height:140px; }
.chart-wrap-lg { position:relative; height:200px; }

/* Sparklines */
.sparkline-row { display:flex; align-items:center; gap:8px; padding:4px 0; border-bottom:1px solid var(--border); }
.sparkline-row:last-child { border-bottom:none; }
.sparkline-label { width:60px; color:var(--text2); font-size:10px; flex-shrink:0; }
.sparkline-val { width:70px; text-align:right; font-size:11px; font-weight:500; flex-shrink:0; font-family:var(--font-mono); }
.sparkline-chg { width:60px; text-align:right; font-size:10px; flex-shrink:0; }

/* Footer */
.footer { text-align:center; padding:12px; color:var(--text3); font-size:10px;
  border-top:1px solid var(--border); margin-top:16px; }

/* Soberanos table */
.sov-header { display:grid; grid-template-columns:90px 50px 70px 70px 70px 70px 80px;
  gap:4px; padding:4px 0 8px; border-bottom:1px solid var(--border2); margin-bottom:4px; }
.sov-row { display:grid; grid-template-columns:90px 50px 70px 70px 70px 70px 80px;
  gap:4px; padding:5px 0; border-bottom:1px solid var(--border); transition:background .12s; }
.sov-row:hover { background:rgba(46,110,181,.04); }
.sov-col { font-size:11px; display:flex; align-items:center; }
.sov-col.right { justify-content:flex-end; }
.col-header { font-size:9px; color:var(--text3); letter-spacing:1px; text-transform:uppercase;
  font-family:var(--font-sans); font-weight:600; display:flex; align-items:center; }
.col-header.right { justify-content:flex-end; }

@media(max-width:900px){
  .grid-3,.grid-4{ grid-template-columns:1fr; }
  .grid-2{ grid-template-columns:1fr; }
  .content{ padding:10px 12px; }
  .sov-header,.sov-row{ grid-template-columns:80px 45px 60px 60px 60px 60px 70px; }
}
"""

CHARTJS = '<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.1/chart.umd.min.js"></script><script src="https://cdn.jsdelivr.net/npm/chartjs-plugin-datalabels@2.2.0/dist/chartjs-plugin-datalabels.min.js"></script>'

def make_chart(chart_id, labels_json, data_json, label="", color="rgba(0,212,255,1)", fill_color="rgba(0,212,255,0.08)", height="140px", y_format=""):
    return f"""
<div style="position:relative;height:{height}">
<canvas id="{chart_id}"></canvas>
</div>
<script>
(function(){{
  var ctx = document.getElementById('{chart_id}').getContext('2d');
  var grad = ctx.createLinearGradient(0,0,0,parseInt('{height}'));
  grad.addColorStop(0, '{fill_color.replace("0.08","0.25")}');
  grad.addColorStop(1, '{fill_color.replace("0.08","0.0")}');
  new Chart(ctx, {{
    type:'line',
    data:{{ labels:{labels_json}, datasets:[{{
      label:'{label}', data:{data_json},
      borderColor:'{color}', backgroundColor:grad,
      borderWidth:1.5, pointRadius:0, pointHoverRadius:3,
      tension:0.3, fill:true
    }}]}},
    options:{{
      responsive:true, maintainAspectRatio:false, animation:false,
      plugins:{{ legend:{{display:false}}, tooltip:{{
        mode:'index', intersect:false,
        backgroundColor:'rgba(240,248,255,.97)', borderColor:'rgba(160,184,208,.8)', borderWidth:1,
        titleColor:'#2a5278', bodyColor:'#0d2137', titleFont:{{size:10}}, bodyFont:{{size:11,family:'JetBrains Mono'}}
      }}}},
      scales:{{
        x:{{ grid:{{color:'rgba(0,0,0,.06)',drawBorder:false}}, ticks:{{color:'#6a90b0',font:{{size:9}},maxTicksLimit:6,maxRotation:0}} }},
        y:{{ grid:{{color:'rgba(0,0,0,.06)',drawBorder:false}}, ticks:{{color:'#6a90b0',font:{{size:9,family:"JetBrains Mono"}},maxTicksLimit:5,
          callback:function(v){{ {y_format if y_format else "return v.toLocaleString();"} }} }} }}
      }}
    }}
  }});
}})();
</script>"""

def make_multi_chart(chart_id, datasets_json, height="180px"):
    """datasets_json: JSON string of Chart.js datasets array"""
    return f"""
<div style="position:relative;height:{height}">
<canvas id="{chart_id}"></canvas>
</div>
<script>
(function(){{
  new Chart(document.getElementById('{chart_id}').getContext('2d'), {{
    type:'line', data:{{ datasets:{datasets_json} }},
    options:{{
      responsive:true, maintainAspectRatio:false, animation:false,
      plugins:{{ legend:{{ display:true, labels:{{ color:'#6b8099', font:{{size:10}}, boxWidth:12 }} }},
        tooltip:{{ mode:'index',intersect:false,backgroundColor:'rgba(8,12,16,.95)',borderColor:'rgba(30,45,61,.8)',borderWidth:1,
          titleColor:'#6b8099',bodyColor:'#c9d8e8',titleFont:{{size:10}},bodyFont:{{size:11,family:'JetBrains Mono'}} }} }},
      scales:{{
        x:{{ type:'category', grid:{{color:'rgba(255,255,255,.03)'}}, ticks:{{color:'#3d5166',font:{{size:9}},maxTicksLimit:6,maxRotation:0}} }},
        y:{{ grid:{{color:'rgba(255,255,255,.04)'}}, ticks:{{color:'#3d5166',font:{{size:9,family:"JetBrains Mono"}},maxTicksLimit:5}} }}
      }}
    }}
  }});
}})();
</script>"""

# ─── PAGE BUILDERS ────────────────────────────────────────────────────────────
def page_mercados(now):
    ccl_eod = ccl_impl()
    oficial = get_macro("dolar_oficial_venta") or 0
    mep     = get_macro("dolar_mep_venta")     or 0
    ccl     = get_macro("dolar_ccl_venta")     or 0
    canje   = (ccl-mep)/mep if mep>0 else 0
    spread_mep_of = (mep-oficial)/oficial if oficial>0 else 0

    res  = get_macro("reservas_musd") or 0
    bad  = get_macro("badlar_privados_tna") or get_macro("badlar_tna") or 0
    pf   = get_macro("tasa_pf_30d")
    im   = get_macro("inflacion_mensual")   or 0
    ie   = get_macro("inflacion_esperada_12m") or 0
    cer_d = cer_var()
    rp   = get_macro("riesgo_pais")

    s_merv = get_price_series(CONFIG["MERV_TICKER"], days=5)
    merv_usd = f"{float(s_merv.iloc[-1])/ccl_eod:,.0f}" if not s_merv.empty and ccl_eod else "N/A"

    def pct(v, threshold_warn=0.10, threshold_bad=0.20, invert=False):
        if v is None: return '<span class="neu">—</span>'
        cls = "neu"
        if not invert:
            cls = "green" if abs(v)<threshold_warn else "yellow" if abs(v)<threshold_bad else "red"
        else:
            cls = "red" if abs(v)<threshold_warn else "yellow" if abs(v)<threshold_bad else "green"
        return f'<span class="{cls}">{v:+.2%}</span>'

    def val_color(v, good_below=None, bad_above=None):
        if v is None: return "neu"
        if bad_above and v > bad_above: return "red"
        if good_below and v < good_below: return "green"
        return "yellow"

    # Gráficos históricos de macro
    s_rp = get_macro_series("riesgo_pais", days=365)
    s_mep = get_macro_series("dolar_mep_venta", days=365)
    s_res = get_macro_series("reservas_musd", days=365)
    s_inf = get_macro_series("inflacion_mensual", days=730)
    s_badlar = get_macro_series("badlar_privados_tna", days=365)
    if s_badlar.empty: s_badlar = get_macro_series("badlar_tna", days=365)
    s_cer = get_macro_series("cer", days=365)

    rp_labels, rp_data = series_to_chartjs(s_rp)
    mep_labels, mep_data = series_to_chartjs(s_mep)
    res_labels, res_data = series_to_chartjs(s_res)
    inf_labels, inf_data = series_to_chartjs(s_inf)
    badlar_labels, badlar_data = series_to_chartjs(s_badlar)

    def _var1d(s):
        if len(s) >= 2:
            v = float(s.iloc[-1] / s.iloc[-2] - 1)
            c = "pos" if v > 0 else "neg" if v < 0 else "neu"
            return f"<span class='{c}'>{v:+.2%}</span>"
        return "<span class='neu'>—</span>"

    # ADR rows
    adr_rows = ""
    for t, meta in CONFIG["ADR_TICKERS"].items():
        s = get_price_series(t, days=5)
        px = f"${float(s.iloc[-1]):.2f}" if not s.empty else "—"
        mv,_ = get_signal(t,"momentum_20d"); zv,zd = get_signal(t,"zscore_60d"); vv,_ = get_signal(t,"vol_realizada_20d")
        sig_cls = "sig-long" if zd=="LONG" else "sig-short" if zd=="SHORT" else "sig-flat"
        sig_txt = "▲ LONG" if zd=="LONG" else "▼ SHORT" if zd=="SHORT" else "─"
        mc = "pos" if mv and mv>0 else "neg" if mv and mv<0 else "neu"
        zc = "pos" if zd=="LONG" else "neg" if zd=="SHORT" else "neu"
        adr_rows += f"""<tr>
          <td class="tk">{t}</td><td class="nm">{meta['nombre']}</td>
          <td class="sc">{meta['sector']}</td><td class="right">{px}</td>
          <td class="right">{_var1d(s)}</td>
          <td class="right {mc}">{f"{mv:+.1%}" if mv else "—"}</td>
          <td class="right {zc}">{f"{zv:+.2f}" if zv else "—"}</td>
          <td class="right neu">{f"{vv:.0%}" if vv else "—"}</td>
          <td class="{sig_cls}">{sig_txt}</td></tr>"""

    # CEDEAR rows
    ced_rows = ""
    for t in CONFIG["CEDEAR_TICKERS"]:
        s = get_price_series(t, days=5)
        px = f"${float(s.iloc[-1]):.2f}" if not s.empty else "—"
        mv,_ = get_signal(t,"momentum_20d"); zv,zd = get_signal(t,"zscore_60d")
        sig_cls = "sig-long" if zd=="LONG" else "sig-short" if zd=="SHORT" else "sig-flat"
        sig_txt = "▲ LONG" if zd=="LONG" else "▼ SHORT" if zd=="SHORT" else "─"
        mc = "pos" if mv and mv>0 else "neg" if mv and mv<0 else "neu"
        zc = "pos" if zd=="LONG" else "neg" if zd=="SHORT" else "neu"
        ced_rows += f"""<tr>
          <td class="tk">{t}</td><td class="nm">{CONFIG['CEDEAR_NAMES'].get(t,t)}</td>
          <td class="right">{px}</td>
          <td class="right">{_var1d(s)}</td>
          <td class="right {mc}">{f"{mv:+.1%}" if mv else "—"}</td>
          <td class="right {zc}">{f"{zv:+.2f}" if zv else "—"}</td>
          <td class="{sig_cls}">{sig_txt}</td></tr>"""

    # GLOBAL rows
    glob_rows = ""
    for t in CONFIG["MACRO_TICKERS"]:
        s = get_price_series(t, days=5)
        px = f"${float(s.iloc[-1]):.2f}" if not s.empty else "—"
        mv,_ = get_signal(t,"momentum_20d"); zv,zd = get_signal(t,"zscore_60d")
        mc = "pos" if mv and mv>0 else "neg" if mv and mv<0 else "neu"
        zc = "pos" if zd=="LONG" else "neg" if zd=="SHORT" else "neu"
        arr = "▲" if zd=="LONG" else "▼" if zd=="SHORT" else "─"
        arr_c = "sig-long" if zd=="LONG" else "sig-short" if zd=="SHORT" else "sig-flat"
        glob_rows += f"""<tr>
          <td class="tk">{t}</td><td class="nm">{CONFIG['MACRO_NAMES'].get(t,t)}</td>
          <td class="right">{px}</td>
          <td class="right">{_var1d(s)}</td>
          <td class="right {mc}">{f"{mv:+.1%}" if mv else "—"}</td>
          <td class="right {zc}">{f"{zv:+.2f}" if zv else "—"}</td>
          <td class="{arr_c}">{arr}</td></tr>"""

    rp_color = "var(--red)" if rp and rp>1000 else "var(--yellow)" if rp and rp>600 else "var(--green)"
    mep_spread_color = "var(--red)" if spread_mep_of>0.20 else "var(--yellow)" if spread_mep_of>0.10 else "var(--green)"
    canje_color = "var(--red)" if canje>0.03 else "var(--yellow)" if canje>0.01 else "var(--green)"

    chart_rp = make_chart("ch_rp", rp_labels, rp_data, "Riesgo País", "rgba(255,100,100,1)", "rgba(255,100,100,0.1)", "140px")
    chart_mep = make_chart("ch_mep", mep_labels, mep_data, "MEP", "rgba(0,212,255,1)", "rgba(0,212,255,0.08)", "140px", "return '$'+v.toLocaleString();")
    chart_res = make_chart("ch_res", res_labels, res_data, "Reservas", "rgba(0,230,118,1)", "rgba(0,230,118,0.08)", "140px", "return '$'+v.toLocaleString()+'M';")
    chart_inf = make_chart("ch_inf", inf_labels, inf_data, "Inflación %", "rgba(255,179,0,1)", "rgba(255,179,0,0.08)", "140px", "return v+'%';")

    return f"""
<div class="grid-3">

  <!-- FX CARD -->
  <div class="card">
    <div class="card-title">💵 Tipos de Cambio</div>
    <div class="fx-row"><span class="fx-label">Oficial</span><span class="fx-val">${oficial:,.0f}</span></div>
    <div class="fx-row"><span class="fx-label">MEP</span><span class="fx-val">${mep:,.0f}</span></div>
    <div class="fx-row"><span class="fx-label">CCL Live</span><span class="fx-val">${ccl:,.0f}</span></div>
    <div class="fx-row"><span class="fx-label">CCL EOD Impl.</span><span class="fx-val" style="color:var(--accent)">{f"${ccl_eod:,.0f}" if ccl_eod else "—"}</span></div>
    <div class="fx-sep"></div>
    <div class="fx-row">
      <span class="fx-label">Spread MEP/Of.</span>
      <span class="fx-val" style="color:{mep_spread_color}">{spread_mep_of:+.2%}</span>
    </div>
    <div class="fx-row">
      <span class="fx-label">Canje MEP/CCL</span>
      <span class="fx-val" style="color:{canje_color}">{canje:+.2%}</span>
    </div>
    <div style="margin-top:12px">
      <div style="font-size:9px;color:var(--text3);letter-spacing:1px;margin-bottom:6px">MEP — 12 MESES</div>
      {chart_mep}
    </div>
  </div>

  <!-- BCRA CARD -->
  <div class="card">
    <div class="card-title">🏦 BCRA / Macro</div>
    <div class="fx-row"><span class="fx-label">Reservas</span><span class="fx-val" style="color:var(--green)">{f"USD {res:,.0f}M" if res else "—"}</span></div>
    <div class="fx-row"><span class="fx-label">BADLAR TNA</span><span class="fx-val">{f"{bad:.1f}%" if bad else "—"}</span></div>
    <div class="fx-row"><span class="fx-label">PF 30d TNA</span><span class="fx-val">{f"{pf:.1f}%" if pf else "—"}</span></div>
    <div class="fx-row"><span class="fx-label">Inf. Mensual</span><span class="fx-val" style="color:var(--yellow)">{f"{im:.1f}%" if im else "—"}</span></div>
    <div class="fx-row"><span class="fx-label">Inf. Esp. 12m</span><span class="fx-val">{f"{ie:.1f}%" if ie else "—"}</span></div>
    <div class="fx-row"><span class="fx-label">CER Diario</span><span class="fx-val">{f"{cer_d:.4f}%" if cer_d else "—"}</span></div>
    <div class="fx-row">
      <span class="fx-label">Riesgo País</span>
      <span class="fx-val" style="color:{rp_color}">{f"{rp:,.0f} bps" if rp else "—"}</span>
    </div>
    <div style="margin-top:12px">
      <div style="font-size:9px;color:var(--text3);letter-spacing:1px;margin-bottom:6px">RIESGO PAÍS — 12 MESES</div>
      {chart_rp}
    </div>
  </div>

  <!-- GLOBAL CARD -->
  <div class="card">
    <div class="card-title">🌎 Global + Merval USD</div>
    <table>
      <thead><tr><td>TICKER</td><td>NOMBRE</td><td class="right">PRECIO</td>
      <td class="right">VAR 1D</td><td class="right">MOM</td><td class="right">Z</td><td>DIR</td></tr></thead>
      <tbody>{glob_rows}</tbody>
      <tr style="border-top:1px solid var(--border2)">
        <td class="tk">^MERV</td><td class="nm">Merval USD</td>
        <td class="right" style="color:var(--gold);font-weight:600">${merv_usd}</td>
        <td colspan="3"></td>
      </tr>
    </table>
  </div>
</div>

<!-- CHARTS ROW -->
<div class="grid-2" style="margin-bottom:12px">
  <div class="card">
    <div class="card-title">📊 Reservas BCRA — 12 Meses</div>
    {chart_res}
  </div>
  <div class="card">
    <div class="card-title">📊 Inflación Mensual — 24 Meses</div>
    {chart_inf}
  </div>
</div>

<!-- ADRs -->
<div class="card full" style="margin-bottom:12px">
  <div class="card-title">🇦🇷 ADRs Argentinos</div>
  <table>
    <thead><tr><td>TICKER</td><td>NOMBRE</td><td>SECTOR</td><td class="right">USD</td>
    <td class="right">VAR 1D</td><td class="right">MOM 20D</td><td class="right">Z-SCORE</td>
    <td class="right">VOL ANN</td><td>SEÑAL</td></tr></thead>
    <tbody>{adr_rows}</tbody>
  </table>
</div>

<!-- CEDEARs -->
<div class="card full">
  <div class="card-title">🌐 CEDEARs — Top Tenencia Clientes</div>
  <table>
    <thead><tr><td>TICKER</td><td>NOMBRE</td><td class="right">USD</td>
    <td class="right">VAR 1D</td><td class="right">MOM 20D</td><td class="right">Z-SCORE</td><td>SEÑAL</td></tr></thead>
    <tbody>{ced_rows}</tbody>
  </table>
</div>"""

def page_monetario():
    now = datetime.now(ART)
    CH = "190px"  # chart height, consistent with PDF

    # ── helpers ──────────────────────────────────────────────────────────────
    def _v(x, d=2, sfx=""): return f"{x:,.{d}f}{sfx}" if x is not None else "—"

    def _align(*series_list, limit=365):
        """Align multiple pd.Series to a common date index (union), ffill gaps."""
        idx = series_list[0].index
        for s in series_list[1:]:
            idx = idx.union(s.index)
        idx = idx.sort_values()
        aligned = [s.reindex(idx).ffill().dropna() for s in series_list]
        # Intersect to dates present in all
        common = aligned[0].index
        for a in aligned[1:]:
            common = common.intersection(a.index)
        common = common[-limit:]
        labels = [d.strftime("%Y-%m-%d") for d in common]
        data = [[round(float(a[d]),4) if d in a.index else None for d in common]
                for a in aligned]
        return labels, data

    def _yoy_roll30(s, days_back=730):
        """YoY % change (365-business days approx) then 30-day rolling mean, last 365 days."""
        cutoff = (now - timedelta(days=days_back)).strftime("%Y-%m-%d")
        df2 = db_query("SELECT date, value FROM macro WHERE variable=%s AND date>=%s ORDER BY date",
                       (s.name if hasattr(s,'name') and s.name else "_", cutoff))
        return pd.Series(dtype=float)  # placeholder — computed below

    def _yoy_from_series(s_long, window=30):
        """Given a long series (2yr), compute YoY pct change then rolling mean."""
        if len(s_long) < 50: return pd.Series(dtype=float)
        yoy = s_long.pct_change(periods=min(252, len(s_long)//2)) * 100
        return yoy.rolling(window, min_periods=1).mean().dropna()

    def _multi_line_chart(cid, labels, datasets_cfg, height=CH, y_sfx=""):
        """
        datasets_cfg: list of (label, data_list, color)
        """
        ds = []
        for lbl, dat, col in datasets_cfg:
            ds.append({"label": lbl, "data": dat,
                       "borderColor": col, "backgroundColor": "transparent",
                       "borderWidth": 1.8, "pointRadius": 0, "pointHoverRadius": 3,
                       "tension": 0.3, "fill": False})
        ds_json = json.dumps(ds)
        lbl_json = json.dumps(labels)
        ytick_cb = f"return v.toLocaleString()+'{y_sfx}';" if y_sfx else "return v.toLocaleString();"
        return f"""<div style="position:relative;height:{height}"><canvas id="{cid}"></canvas></div>
<script>(function(){{
  new Chart(document.getElementById('{cid}').getContext('2d'),{{
    type:'line',
    data:{{labels:{lbl_json},datasets:{ds_json}}},
    options:{{
      responsive:true,maintainAspectRatio:false,animation:false,
      interaction:{{mode:'index',intersect:false}},
      plugins:{{
        legend:{{display:true,position:'top',labels:{{color:'#44546a',font:{{size:9,family:'JetBrains Mono'}},boxWidth:10,padding:8}}}},
        tooltip:{{backgroundColor:'rgba(255,255,255,.97)',borderColor:'rgba(160,184,208,.8)',borderWidth:1,
                  titleColor:'#2a5278',bodyColor:'#0d2137',titleFont:{{size:10}},bodyFont:{{size:11,family:'JetBrains Mono'}}}}
      }},
      scales:{{
        x:{{grid:{{color:'rgba(0,0,0,.05)'}},ticks:{{color:'#8497b0',font:{{size:9}},maxTicksLimit:6,maxRotation:0}}}},
        y:{{grid:{{color:'rgba(0,0,0,.05)'}},ticks:{{color:'#8497b0',font:{{size:9,family:'JetBrains Mono'}},maxTicksLimit:5,
             callback:function(v){{ {ytick_cb} }}}}}}
      }}
    }}
  }});
}})();</script>"""

    def _stacked_area_chart(cid, labels, datasets_cfg, height=CH, y_sfx=""):
        """datasets_cfg: list of (label, data, color)"""
        ds = []
        for i, (lbl, dat, col) in enumerate(datasets_cfg):
            ds.append({"label": lbl, "data": dat, "borderColor": col,
                       "backgroundColor": col.replace("1)", "0.18)").replace("1,1)", "0.18)"),
                       "borderWidth": 1.5, "pointRadius": 0, "fill": True, "tension": 0.3,
                       "stack": "s0"})
        ds_json = json.dumps(ds)
        lbl_json = json.dumps(labels)
        ytick_cb = f"return v.toLocaleString()+'{y_sfx}';" if y_sfx else "return v.toLocaleString();"
        return f"""<div style="position:relative;height:{height}"><canvas id="{cid}"></canvas></div>
<script>(function(){{
  new Chart(document.getElementById('{cid}').getContext('2d'),{{
    type:'line',
    data:{{labels:{lbl_json},datasets:{ds_json}}},
    options:{{
      responsive:true,maintainAspectRatio:false,animation:false,
      interaction:{{mode:'index',intersect:false}},
      plugins:{{
        legend:{{display:true,position:'top',labels:{{color:'#44546a',font:{{size:9,family:'JetBrains Mono'}},boxWidth:10,padding:8}}}},
        tooltip:{{backgroundColor:'rgba(255,255,255,.97)',borderColor:'rgba(160,184,208,.8)',borderWidth:1,
                  titleColor:'#2a5278',bodyColor:'#0d2137',titleFont:{{size:10}},bodyFont:{{size:11,family:'JetBrains Mono'}}}}
      }},
      scales:{{
        x:{{grid:{{color:'rgba(0,0,0,.05)'}},ticks:{{color:'#8497b0',font:{{size:9}},maxTicksLimit:6,maxRotation:0}}}},
        y:{{stacked:false,grid:{{color:'rgba(0,0,0,.05)'}},ticks:{{color:'#8497b0',font:{{size:9,family:'JetBrains Mono'}},maxTicksLimit:5,
             callback:function(v){{ {ytick_cb} }}}}}}
      }}
    }}
  }});
}})();</script>"""

    def _dual_axis_chart(cid, labels, ds_left, ds_right, height=CH, y_sfx_l="", y_sfx_r=""):
        """ds_left / ds_right: list of (label, data, color) for each axis."""
        datasets = []
        for lbl, dat, col in ds_left:
            datasets.append({"label": lbl, "data": dat, "borderColor": col,
                             "backgroundColor": "transparent", "yAxisID": "yL",
                             "borderWidth": 1.8, "pointRadius": 0, "tension": 0.3})
        for lbl, dat, col in ds_right:
            datasets.append({"label": lbl, "data": dat, "borderColor": col,
                             "backgroundColor": "transparent", "yAxisID": "yR",
                             "borderWidth": 1.8, "pointRadius": 0, "tension": 0.3,
                             "borderDash": [4, 3]})
        ds_json = json.dumps(datasets)
        lbl_json = json.dumps(labels)
        yl_cb = f"return v.toLocaleString()+'{y_sfx_l}';" if y_sfx_l else "return v.toLocaleString();"
        yr_cb = f"return v.toLocaleString()+'{y_sfx_r}';" if y_sfx_r else "return v.toLocaleString();"
        return f"""<div style="position:relative;height:{height}"><canvas id="{cid}"></canvas></div>
<script>(function(){{
  new Chart(document.getElementById('{cid}').getContext('2d'),{{
    type:'line',
    data:{{labels:{lbl_json},datasets:{ds_json}}},
    options:{{
      responsive:true,maintainAspectRatio:false,animation:false,
      interaction:{{mode:'index',intersect:false}},
      plugins:{{
        legend:{{display:true,position:'top',labels:{{color:'#44546a',font:{{size:9,family:'JetBrains Mono'}},boxWidth:10,padding:8}}}},
        tooltip:{{backgroundColor:'rgba(255,255,255,.97)',borderColor:'rgba(160,184,208,.8)',borderWidth:1,
                  titleColor:'#2a5278',bodyColor:'#0d2137',titleFont:{{size:10}},bodyFont:{{size:11,family:'JetBrains Mono'}}}}
      }},
      scales:{{
        x:{{grid:{{color:'rgba(0,0,0,.05)'}},ticks:{{color:'#8497b0',font:{{size:9}},maxTicksLimit:6,maxRotation:0}}}},
        yL:{{position:'left',grid:{{color:'rgba(0,0,0,.05)'}},ticks:{{color:'#8497b0',font:{{size:9,family:'JetBrains Mono'}},maxTicksLimit:5,
             callback:function(v){{ {yl_cb} }}}}}},
        yR:{{position:'right',grid:{{drawOnChartArea:false}},ticks:{{color:'#8497b0',font:{{size:9,family:'JetBrains Mono'}},maxTicksLimit:5,
             callback:function(v){{ {yr_cb} }}}}}}
      }}
    }}
  }});
}})();</script>"""

    # ── Scalar values for summary table ──────────────────────────────────────
    call_b   = get_macro("call_baibar_tna")
    tamar    = get_macro("tamar_tna")
    tm20     = get_macro("tm20_privados_tna")
    badlar_p = get_macro("badlar_privados_tna") or get_macro("badlar_tna")
    badlar_t = get_macro("badlar_total_tna")
    tpf30    = get_macro("tasa_pf_30d")
    inf_m    = get_macro("inflacion_mensual")
    inf_ia   = get_macro("inflacion_interanual")
    inf_esp  = get_macro("inflacion_esperada_12m")
    bm       = get_macro("base_monetaria")
    m1_v     = get_macro("m1")
    m2_v     = get_macro("m2")
    m3_v     = get_macro("m3")
    m2p_v    = get_macro("m2_privado")
    circ_v   = get_macro("circulacion_monetaria")
    cta_v    = get_macro("cta_cte_bcra")
    bill_pub = get_macro("billetes_publico")
    res_v    = get_macro("reservas_musd")
    tc_may   = get_macro("tc_mayorista")
    tc_min   = get_macro("tc_minorista")
    uva_v    = get_macro("uva_index")
    icl_v    = get_macro("icl_index")
    cer_v    = get_macro("cer")

    def _prev(var, days=30):
        cutoff = (now - timedelta(days=days+5)).strftime("%Y-%m-%d")
        lim = (now - timedelta(days=days-5)).strftime("%Y-%m-%d")
        df2 = db_query("SELECT value FROM macro WHERE variable=%s AND date>=%s AND date<=%s ORDER BY ABS(date::date - %s::date) LIMIT 1",
                       (var, cutoff, lim, (now - timedelta(days=days)).strftime("%Y-%m-%d")))
        return float(df2["value"].iloc[0]) if not df2.empty else None

    # ── Fetch long series (2yr for YoY) ──────────────────────────────────────
    def gs(v, d=730): return get_macro_series(v, days=d)

    s_call   = gs("call_baibar_tna")
    s_tamar  = gs("tamar_tna")
    s_tm20   = gs("tm20_privados_tna")
    s_badl   = gs("badlar_privados_tna"); s_badl = s_badl if not s_badl.empty else gs("badlar_tna")
    s_badlt  = gs("badlar_total_tna")
    s_pf30   = gs("tasa_pf_30d")
    s_tc     = gs("tc_mayorista")
    s_res    = gs("reservas_musd")
    s_bm     = gs("base_monetaria")
    s_circ   = gs("circulacion_monetaria")
    s_cta    = gs("cta_cte_bcra")
    s_m1     = gs("m1")
    s_m2     = gs("m2")
    s_m3     = gs("m3")
    s_m2p    = gs("m2_privado")
    s_uva    = gs("uva_index")
    s_icl    = gs("icl_index")

    # ── Chart 1: Tasas interbancarias + spread (BAIBAR − TAMAR) ─────────────
    if not s_call.empty and not s_badl.empty:
        lbs1, dts1 = _align(s_call, s_badl)
        spread1 = [round(a - b, 4) if a is not None and b is not None else None
                   for a, b in zip(dts1[0], dts1[1])]
        ch1 = _dual_axis_chart(
            "ch_mon1", lbs1,
            [("Call BAIBAR", dts1[0], "rgba(197,90,17,1)"),
             ("BADLAR Priv.", dts1[1], "rgba(0,180,120,1)")],
            [("Spread (BAIBAR−BADLAR)", spread1, "rgba(100,120,200,1)")],
            y_sfx_l="%", y_sfx_r="%"
        )
    elif not s_call.empty:
        lbs1, dts1 = _align(s_call)
        ch1 = _multi_line_chart("ch_mon1", lbs1, [("Call BAIBAR", dts1[0], "rgba(197,90,17,1)")], y_sfx="%")
    else:
        ch1 = "<p style='color:var(--text3);font-size:10px;padding:20px 0'>Sin datos</p>"

    # ── Chart 2: Tipo de cambio ref + Reservas (dual axis) ───────────────────
    if not s_tc.empty or not s_res.empty:
        series_for_align = [s for s in [s_tc, s_res] if not s.empty]
        if len(series_for_align) == 2:
            lbs2, dts2 = _align(s_tc, s_res)
            ch2 = _dual_axis_chart("ch_mon2", lbs2,
                                   [("TC Ref. $/USD", dts2[0], "rgba(0,140,210,1)")],
                                   [("Reservas USD mill", dts2[1], "rgba(255,160,0,1)")],
                                   y_sfx_l="", y_sfx_r="M")
        elif not s_tc.empty:
            lbs2, dts2 = _align(s_tc)
            ch2 = _multi_line_chart("ch_mon2", lbs2, [("TC Ref. $/USD", dts2[0], "rgba(0,140,210,1)")])
        else:
            lbs2, dts2 = _align(s_res)
            ch2 = _multi_line_chart("ch_mon2", lbs2, [("Reservas USD mill", dts2[0], "rgba(255,160,0,1)")])
    else:
        ch2 = "<p style='color:var(--text3);font-size:10px;padding:20px 0'>Sin datos</p>"

    # ── Chart 3: Tasas por depósitos (BADLAR priv + TM20 + TAMAR + PF30) ─────
    dep_series = [(n,s,c) for n,s,c in [
        ("BADLAR Priv.", s_badl,  "rgba(197,90,17,1)"),
        ("TM20 Priv.",   s_tm20,  "rgba(46,110,181,1)"),
        ("TAMAR",        s_tamar, "rgba(0,180,120,1)"),
        ("PF Personas",  s_pf30,  "rgba(160,100,200,1)"),
    ] if not s.empty]
    if dep_series:
        lbs3, dts3 = _align(*[s for _,s,_ in dep_series])
        ch3 = _multi_line_chart("ch_mon3", lbs3,
                                [(n, dts3[i], c) for i,(n,_,c) in enumerate(dep_series)],
                                y_sfx="%")
    else:
        ch3 = "<p style='color:var(--text3);font-size:10px;padding:20px 0'>Sin datos</p>"

    # ── Chart 4: M1 / M2 / M3 (billones $) ──────────────────────────────────
    def _b(s): return s / 1e6 if not s.empty else s
    mx_series = [(n,s,c) for n,s,c in [
        ("M1",         _b(s_m1),  "rgba(197,90,17,1)"),
        ("M2",         _b(s_m2),  "rgba(0,212,255,1)"),
        ("M3",         _b(s_m3),  "rgba(0,180,120,1)"),
        ("M2 Privado", _b(s_m2p), "rgba(132,151,176,1)"),
    ] if not s.empty]
    if mx_series:
        lbs4, dts4 = _align(*[s for _,s,_ in mx_series])
        ch4 = _multi_line_chart("ch_mon4", lbs4,
                                [(n, dts4[i], c) for i,(n,_,c) in enumerate(mx_series)],
                                y_sfx="B$")
    else:
        ch4 = "<p style='color:var(--text3);font-size:10px;padding:20px 0'>Sin datos</p>"

    # ── Chart 5: Componentes de la Base Monetaria (stacked area) ─────────────
    comp_series = [(n,s,c) for n,s,c in [
        ("Circulación Monetaria", s_circ / 1e6 if not s_circ.empty else s_circ, "rgba(0,212,255,1)"),
        ("Cta. Cte. BCRA",        s_cta  / 1e6 if not s_cta.empty  else s_cta,  "rgba(46,110,181,1)"),
    ] if not s.empty]
    if comp_series:
        lbs5, dts5 = _align(*[s for _,s,_ in comp_series])
        ch5 = _stacked_area_chart("ch_mon5", lbs5,
                                  [(n, dts5[i], c) for i,(n,_,c) in enumerate(comp_series)],
                                  y_sfx="B$")
    else:
        ch5 = "<p style='color:var(--text3);font-size:10px;padding:20px 0'>Sin datos</p>"

    # ── Chart 6: Agregados monetarios var. i.a. prom. 30d (%) ────────────────
    yoy_bm  = _yoy_from_series(s_bm)
    yoy_m2  = _yoy_from_series(s_m2)
    yoy_m3  = _yoy_from_series(s_m3)
    yoy_series = [(n,s,c) for n,s,c in [
        ("Base Monetaria", yoy_bm,  "rgba(197,90,17,1)"),
        ("M2",             yoy_m2,  "rgba(0,212,255,1)"),
        ("M3",             yoy_m3,  "rgba(0,180,120,1)"),
    ] if not s.empty]
    if yoy_series:
        lbs6, dts6 = _align(*[s.tail(365) for _,s,_ in yoy_series])
        ch6 = _multi_line_chart("ch_mon6", lbs6,
                                [(n, dts6[i], c) for i,(n,_,c) in enumerate(yoy_series)],
                                y_sfx="%")
    else:
        ch6 = "<p style='color:var(--text3);font-size:10px;padding:20px 0'>Sin datos</p>"

    # ── Chart 7: UVA + ICL ───────────────────────────────────────────────────
    uva_icl_series = [(n, s.tail(365), c) for n, s, c in [
        ("UVA", s_uva, "rgba(132,151,176,1)"),
        ("ICL", s_icl, "rgba(197,90,17,1)"),
    ] if not s.empty]
    if uva_icl_series:
        lbs7, dts7 = _align(*[s for _, s, _ in uva_icl_series])
        ch7 = _multi_line_chart("ch_mon7", lbs7,
                                [(n, dts7[i], c) for i, (n, _, c) in enumerate(uva_icl_series)])
    else:
        ch7 = "<p style='color:var(--text3);font-size:10px;padding:20px 0'>Sin datos</p>"

    # ── Summary table (Cuadro 1 style) ───────────────────────────────────────
    def _tr(lbl, val, prev_var=None, prev_days=30, is_pct=True):
        fv = (_v(val, 2, "%") if is_pct else _v(val, 2)) if val is not None else "—"
        pv = _prev(prev_var, prev_days) if prev_var else None
        fp = (_v(pv, 2, "%") if is_pct else _v(pv, 2)) if pv is not None else "—"
        return f"<tr><td>{lbl}</td><td class='right' style='color:var(--accent);font-weight:600'>{fv}</td><td class='right' style='color:var(--text3);font-size:10px'>{fp}</td></tr>"

    tbl_tasas = f"""<table style="width:100%;border-collapse:collapse">
<thead><tr style="border-bottom:1px solid var(--border2)">
  <td style="padding:3px 6px;color:var(--text3);font-size:9px;letter-spacing:1px">VARIABLE</td>
  <td class="right" style="padding:3px 6px;color:var(--text3);font-size:9px;letter-spacing:1px">ÚLTIMO</td>
  <td class="right" style="padding:3px 6px;color:var(--text3);font-size:9px;letter-spacing:1px">30d ANT.</td>
</tr></thead>
<tbody style="font-family:var(--font-mono)">
  <tr><td colspan="3" style="padding:4px 6px 2px;color:var(--text3);font-size:9px;letter-spacing:1px;font-family:var(--font-sans)">TASAS INTERB.</td></tr>
  {_tr("Call BAIBAR h/15d", call_b, "call_baibar_tna")}
  {_tr("TAMAR", tamar, "tamar_tna")}
  {_tr("TM20 Priv.", tm20, "tm20_privados_tna")}
  {_tr("BADLAR Priv.", badlar_p, "badlar_privados_tna")}
  {_tr("BADLAR Total", badlar_t, "badlar_total_tna")}
  <tr><td colspan="3" style="padding:4px 6px 2px;color:var(--text3);font-size:9px;letter-spacing:1px;font-family:var(--font-sans)">PLAZO FIJO / INFLACIÓN</td></tr>
  {_tr("PF 30d Pesos", tpf30, "tasa_pf_30d")}
  {_tr("Inflación Mensual", inf_m, "inflacion_mensual")}
  {_tr("Inflación Interanual", inf_ia, "inflacion_interanual")}
  {_tr("REM Esp. 12m", inf_esp, "inflacion_esperada_12m")}
</tbody></table>"""

    tbl_otros = f"""<table style="width:100%;border-collapse:collapse">
<thead><tr style="border-bottom:1px solid var(--border2)">
  <td style="padding:3px 6px;color:var(--text3);font-size:9px;letter-spacing:1px">INDICADOR</td>
  <td class="right" style="padding:3px 6px;color:var(--text3);font-size:9px;letter-spacing:1px">ÚLTIMO</td>
  <td class="right" style="padding:3px 6px;color:var(--text3);font-size:9px;letter-spacing:1px">30d ANT.</td>
</tr></thead>
<tbody style="font-family:var(--font-mono)">
  <tr><td colspan="3" style="padding:4px 6px 2px;color:var(--text3);font-size:9px;letter-spacing:1px;font-family:var(--font-sans)">TIPOS DE CAMBIO / ÍNDICES</td></tr>
  {_tr("TC Ref. $/USD (Com. A 3500)", tc_may, "tc_mayorista", is_pct=False)}
  {_tr("TC Minorista $/USD (Com. B)", tc_min, "tc_minorista", is_pct=False)}
  {_tr("UVA (base 31/03/2016=14.05)", uva_v, "uva_index", is_pct=False)}
  {_tr("ICL (base 30/06/2020=1)", icl_v, "icl_index", is_pct=False)}
  {_tr("CER (base 02/02/2002=1)", cer_v, "cer", is_pct=False)}
  <tr><td colspan="3" style="padding:4px 6px 2px;color:var(--text3);font-size:9px;letter-spacing:1px;font-family:var(--font-sans)">AGREGADOS MONETARIOS</td></tr>
  {_tr("M1 (mill $)", m1_v, "m1", is_pct=False)}
  {_tr("M2 (mill $)", m2_v, "m2", is_pct=False)}
  {_tr("M3 (mill $)", m3_v, "m3", is_pct=False)}
  {_tr("M2 Privado (mill $)", m2p_v, "m2_privado", is_pct=False)}
  {_tr("Base Monetaria (mill $)", bm, "base_monetaria", is_pct=False)}
  {_tr("Circulación Monetaria (mill $)", circ_v, "circulacion_monetaria", is_pct=False)}
  {_tr("Billetes en poder del público (mill $)", bill_pub, "billetes_publico", is_pct=False)}
  {_tr("Cta. Cte. en BCRA (mill $)", cta_v, "cta_cte_bcra", is_pct=False)}
  {_tr("Reservas BCRA (USD mill)", res_v, "reservas_musd", is_pct=False)}
</tbody></table>"""

    fecha_str = now.strftime("%d/%m/%Y %H:%M") + " ART"

    return f"""
<p style="font-size:9px;color:var(--text3);margin-bottom:10px;letter-spacing:1px">
  INFORME MONETARIO DIARIO — BCRA API · {fecha_str}
</p>

<!-- ── CUADRO RESUMEN ── -->
<div class="grid-2" style="margin-bottom:12px">
  <div class="card">
    <div class="card-title">📈 Tasas de Interés (% TNA)</div>
    {tbl_tasas}
  </div>
  <div class="card">
    <div class="card-title">🏦 Otros Indicadores</div>
    {tbl_otros}
  </div>
</div>

<!-- ── FILA 1: Tasas interbancarias + TC/Reservas ── -->
<div class="grid-2" style="margin-bottom:12px">
  <div class="card">
    <div class="card-title">Tasas del mercado de préstamos interbancarios en pesos</div>
    <p style="font-size:9px;color:var(--text3);margin-bottom:8px">% en TNA</p>
    {ch1}
  </div>
  <div class="card">
    <div class="card-title">Tipo de cambio de referencia — Reservas internacionales</div>
    <p style="font-size:9px;color:var(--text3);margin-bottom:8px">$/USD (eje izq.) · USD mill (eje der.)</p>
    {ch2}
  </div>
</div>

<!-- ── FILA 2: Tasas depósitos + Agregados monetarios ── -->
<div class="grid-2" style="margin-bottom:12px">
  <div class="card">
    <div class="card-title">Tasas de Interés por Depósitos en Pesos</div>
    <p style="font-size:9px;color:var(--text3);margin-bottom:8px">% en TNA</p>
    {ch3}
  </div>
  <div class="card">
    <div class="card-title">Agregados Monetarios M1 / M2 / M3</div>
    <p style="font-size:9px;color:var(--text3);margin-bottom:8px">billones de $</p>
    {ch4}
  </div>
</div>

<!-- ── FILA 3: Componentes BM + Agregados YoY ── -->
<div class="grid-2" style="margin-bottom:12px">
  <div class="card">
    <div class="card-title">Componentes de la Base Monetaria</div>
    <p style="font-size:9px;color:var(--text3);margin-bottom:8px">billones de $</p>
    {ch5}
  </div>
  <div class="card">
    <div class="card-title">Agregados Monetarios en Pesos</div>
    <p style="font-size:9px;color:var(--text3);margin-bottom:8px">var. i.a. Prom. 30 días — %</p>
    {ch6}
  </div>
</div>

<!-- ── FILA 4: UVA ── -->
<div class="grid-2" style="margin-bottom:12px">
  <div class="card">
    <div class="card-title">UVA / ICL — Índices de Ajuste</div>
    <p style="font-size:9px;color:var(--text3);margin-bottom:8px">UVA base 31/03/2016=14.05 · ICL base 30/06/2020=1</p>
    {ch7}
  </div>
  <div class="card" style="display:flex;align-items:center;justify-content:center">
    <p style="color:var(--text3);font-size:10px;text-align:center">
      Datos adicionales (liquidez entidades, préstamos/depósitos por categoría)<br>
      disponibles próximamente vía BCRA API extended.
    </p>
  </div>
</div>"""

def page_soberanos():
    df = get_bonds_latest("SOBERANO")

    # Calcular métricas para todos los bonos con cashflows disponibles
    # Usamos precios C (Cable) como pidió Rich — todos terminan en C
    bond_metrics = {}
    for bond_base, flows in BONDS_CF.items():
        # Buscar precio C en data912
        px_c = None
        if not df.empty:
            rc = df[df["ticker"]==bond_base+"C"]
            if not rc.empty:
                px_c = float(rc['precio'].iloc[0])
                var_c = float(rc['var_pct'].iloc[0]) if not rc.empty else None
            else:
                var_c = None
        else:
            var_c = None

        ytm, md = calc_bond_metrics(bond_base, px_c)
        bond_metrics[bond_base] = {
            "precio_c": px_c,
            "var_c":    var_c,
            "ytm":      ytm,
            "md":       md,
            "ley":      "NY" if bond_base.startswith("GD") else "ARG",
        }

    hora = str(df['fetched_at'].iloc[0])[11:16] if not df.empty else "—"
    has_prices = any(v["precio_c"] for v in bond_metrics.values())

    # ── Curva de Rendimientos REAL (TIR vs DM) ──
    import math as _math

    def _power_trendline(points, n_steps=80):
        valid = [(p["x"], p["y"]) for p in points if p["x"] > 0 and p["y"] > 0]
        if len(valid) < 2: return []
        lx = [_math.log(x) for x,_ in valid]
        ly = [_math.log(y) for _,y in valid]
        n = len(valid)
        slx=sum(lx); sly=sum(ly); slx2=sum(v**2 for v in lx); slxy=sum(lx[i]*ly[i] for i in range(n))
        d = n*slx2 - slx**2
        if abs(d) < 1e-12: return []
        b = (n*slxy - slx*sly) / d
        a = _math.exp((sly - b*slx) / n)
        x0 = min(p["x"] for p in points)
        x1 = max(p["x"] for p in points)
        step = (x1 - x0) / n_steps
        return [{"x": round(x0+i*step, 3), "y": round(a*(x0+i*step)**b, 3)}
                for i in range(n_steps+1) if (x0+i*step) > 0]

    pts_ny  = []
    pts_arg = []
    for base, m in bond_metrics.items():
        if m["ytm"] is None or m["md"] is None: continue
        point = {"x": round(m["md"],3), "y": round(m["ytm"]*100,3), "label": base+"C"}
        if m["ley"] == "NY":
            pts_ny.append(point)
        else:
            pts_arg.append(point)

    pts_ny.sort(key=lambda p: p["x"])
    pts_arg.sort(key=lambda p: p["x"])
    trend_ny  = _power_trendline(pts_ny)
    trend_arg = _power_trendline(pts_arg)

    all_pts = pts_ny + pts_arg
    y_min = round(min(p["y"] for p in all_pts) - 1, 1) if all_pts else 5
    y_max = round(max(p["y"] for p in all_pts) + 1, 1) if all_pts else 20

    curve_datasets = json.dumps([
        {"label":"Ley NY  (GD / AE / AN)","data":pts_ny,"type":"scatter",
         "backgroundColor":"rgba(197,90,17,0.8)","borderColor":"rgba(197,90,17,1)",
         "pointRadius":5,"pointHoverRadius":8,"pointStyle":"circle","showLine":False},
        {"label":"Ley ARG  (AL / AO)","data":pts_arg,"type":"scatter",
         "backgroundColor":"rgba(132,151,176,0.8)","borderColor":"rgba(132,151,176,1)",
         "pointRadius":5,"pointHoverRadius":8,"pointStyle":"circle","showLine":False},
        {"label":"_trend_ny","data":trend_ny,"type":"line",
         "borderColor":"rgba(197,90,17,0.35)","backgroundColor":"transparent",
         "borderWidth":1.5,"borderDash":[5,4],"pointRadius":0,"fill":False,"tension":0},
        {"label":"_trend_arg","data":trend_arg,"type":"line",
         "borderColor":"rgba(132,151,176,0.45)","backgroundColor":"transparent",
         "borderWidth":1.5,"borderDash":[5,4],"pointRadius":0,"fill":False,"tension":0},
    ])

    yield_curve_chart = f"""
<div style="position:relative;height:300px"><canvas id="ch_yield_curve"></canvas></div>
<script>
(function(){{
  new Chart(document.getElementById('ch_yield_curve').getContext('2d'), {{
    type:'scatter',
    data:{{ datasets:{curve_datasets} }},
    options:{{
      responsive:true, maintainAspectRatio:false,
      animation:{{duration:600,easing:'easeOutQuart'}},
      plugins:{{
        legend:{{
          display:true, position:'top', align:'end',
          labels:{{
            color:'#44546a', font:{{size:10,family:'Inter,sans-serif'}},
            boxWidth:10, boxHeight:10, padding:18,
            usePointStyle:true, pointStyle:'circle',
            filter:function(item){{ return !item.text.startsWith('_'); }}
          }}
        }},
        datalabels:{{
          display:function(ctx){{ return ctx.dataset.type==='scatter' && !!ctx.dataset.data[ctx.dataIndex].label; }},
          formatter:function(v){{ return v.label+';  '+v.y.toFixed(2)+'%'; }},
          color:function(ctx){{ return ctx.datasetIndex===0 ? 'rgba(197,90,17,0.85)' : 'rgba(90,112,140,0.85)'; }},
          font:{{size:8.5, family:'Inter,sans-serif', weight:'500'}},
          anchor:'end', align:'top', offset:3,
          clip:false
        }},
        tooltip:{{
          backgroundColor:'rgba(255,255,255,0.97)',
          borderColor:'rgba(180,190,204,0.6)',
          borderWidth:1,
          titleColor:'#1a2332',
          bodyColor:'#44546a',
          padding:10,
          cornerRadius:4,
          callbacks:{{
            title:function(items){{ return items[0].raw.label || ''; }},
            label:function(ctx){{
              if(!ctx.raw.label) return null;
              return [' TIR: '+ctx.raw.y.toFixed(2)+'%','  DM: '+ctx.raw.x.toFixed(2)+' años'];
            }}
          }}
        }}
      }},
      scales:{{
        x:{{
          type:'linear',
          title:{{display:true,text:'Duration Modificada (años)',color:'#8497b0',font:{{size:10,family:'Inter,sans-serif'}}}},
          grid:{{color:'rgba(0,0,0,.06)',drawBorder:false}},
          ticks:{{color:'#8497b0',font:{{size:9,family:'JetBrains Mono,monospace'}},callback:function(v){{return v+'y';}}}}
        }},
        y:{{
          title:{{display:true,text:'TIR (%)',color:'#8497b0',font:{{size:10,family:'Inter,sans-serif'}}}},
          grid:{{color:'rgba(0,0,0,.05)',drawBorder:false}},
          min:{y_min},max:{y_max},
          ticks:{{color:'#8497b0',font:{{size:9,family:'JetBrains Mono,monospace'}},callback:function(v){{return v.toFixed(1)+'%';}}}}
        }}
      }}
    }}
  }});
}})();
</script>"""

    # ── Tabla de bonos con TIR, DM, Precio ──
    # Ordenar por DM
    sorted_bonds = sorted(bond_metrics.items(), key=lambda x: x[1]["md"] or 99)

    table_rows = ""
    for base, m in sorted_bonds:
        ley_b = f"<span class='badge badge-ny'>NY</span>" if m["ley"]=="NY" else f"<span class='badge badge-arg'>ARG</span>"
        px    = f"${m['precio_c']:.2f}" if m["precio_c"] else "<span class='neu'>—</span>"
        ytm_s = f"{m['ytm']*100:.2f}%" if m["ytm"] else "<span class='neu'>—</span>"
        md_s  = f"{m['md']:.2f}y" if m["md"] else "<span class='neu'>—</span>"
        var_c = m["var_c"] if m["var_c"] is not None else None
        vc_cl = "pos" if var_c and var_c>0 else "neg" if var_c and var_c<0 else "neu"
        var_s = f"<span class='{vc_cl}'>{var_c:+.2f}%</span>" if var_c is not None else "<span class='neu'>—</span>"

        # Color TIR por nivel
        tir_color = ""
        if m["ytm"]:
            tir_color = "style='color:var(--green)'" if m["ytm"]<0.09 else "style='color:var(--yellow)'" if m["ytm"]<0.12 else "style='color:var(--red)'"

        table_rows += f"""<tr>
          <td class="tk">{base}C</td>
          <td>{ley_b}</td>
          <td class="right">{px}</td>
          <td class="right">{var_s}</td>
          <td class="right" {tir_color}><b>{ytm_s}</b></td>
          <td class="right" style="color:var(--accent)">{md_s}</td>
        </tr>"""

    no_price_note = "" if has_prices else "<p style='font-size:10px;color:var(--yellow);padding:8px 0'>⚠ Sin precios de data912 — TIR calculada con precio=0. Esperá el próximo fetch.</p>"

    return f"""
<div class="card full" style="margin-bottom:12px">
  <div class="card-title">📈 Curva de Rendimientos Soberana — TIR Real vs Duration Modificada</div>
  <p style="font-size:10px;color:var(--text3);margin-bottom:12px">
    TIR calculada por Newton-Raphson con cashflows reales · Precios C (Cable, USD) vía data912 · {hora} ART
  </p>
  {no_price_note}
  {yield_curve_chart}
</div>

<div class="card full">
  <div class="card-title">🏛 Bonos Soberanos — Cable (C) con TIR y Duration Real</div>
  <table>
    <thead><tr>
      <td>TICKER</td><td>LEY</td>
      <td class="right">PRECIO C</td><td class="right">VAR 1D</td>
      <td class="right">TIR</td><td class="right">DM</td>
    </tr></thead>
    <tbody>{table_rows}</tbody>
  </table>
  <p style="font-size:9px;color:var(--text3);margin-top:10px">
    TIR = Tasa Interna de Retorno anual · DM = Duration Modificada en años · Precios en USD por c/100 VN
  </p>
</div>"""

def build_html(path="/", query={}):
    now = datetime.now(ART).strftime("%Y-%m-%d %H:%M:%S")
    if "/soberanos" in path:
        active = "soberanos"
    elif "/monetario" in path:
        active = "monetario"
    else:
        active = "mercados"
    refresh = 60 if active == "mercados" else 120

    if active == "mercados":
        content = page_mercados(now)
    elif active == "soberanos":
        content = page_soberanos()
    else:
        content = page_monetario()

    t_m = "active" if active=="mercados" else ""
    t_s = "active" if active=="soberanos" else ""
    t_mon = "active" if active=="monetario" else ""

    return f"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<meta http-equiv="refresh" content="{refresh}">
<title>SIGMA TERMINAL</title>
{CHARTJS}
<style>{CSS}</style>
</head>
<body>
<header class="terminal-header">
  <div class="terminal-logo">
    <div class="logo-mark">Σ</div>
    <div>
      <div class="logo-text">SIGMA TERMINAL</div>
      <div class="logo-sub">Argentina Quant Dashboard</div>
    </div>
  </div>
  <div class="header-time">
    <div><span class="live-dot"></span>LIVE</div>
    <div>{now} ART</div>
    <div class="date">Refresh {refresh}s · Fetch {CONFIG['FETCH_INTERVAL_MIN']}min</div>
  </div>
</header>

<div class="tabs">
  <div class="tab {t_m}" onclick="location.href='/'">📊 MERCADOS</div>
  <div class="tab {t_s}" onclick="location.href='/soberanos'">🏛 SOBERANOS</div>
  <div class="tab {t_mon}" onclick="location.href='/monetario'">🏦 MONETARIO</div>
</div>

<div class="content">
{content}
</div>

<div class="footer">
  SIGMA TERMINAL &nbsp;·&nbsp; yfinance · BCRA API · DolarAPI · data912 · ArgentinaDatos
  &nbsp;·&nbsp; DB: PostgreSQL
</div>
</body>
</html>"""

# ─── HTTP SERVER ──────────────────────────────────────────────────────────────
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urlparse(self.path); query = parse_qs(parsed.query)
        html = build_html(parsed.path, query).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(html)))
        self.end_headers(); self.wfile.write(html)
    def log_message(self, format, *args): pass

# ─── MAIN ─────────────────────────────────────────────────────────────────────
def main():
    with open("dashboard.pid","w") as f: f.write(str(os.getpid()))
    log.info("SIGMA TERMINAL iniciando...")
    init_db()
    log.info("Fetch inicial...")
    fetch_all()
    scheduler = BackgroundScheduler(timezone=str(ART))
    scheduler.add_job(fetch_all,"interval",minutes=CONFIG["FETCH_INTERVAL_MIN"],id="fetch_all",max_instances=1,coalesce=True)
    scheduler.start()
    server = HTTPServer(("0.0.0.0", CONFIG["PORT"]), Handler)
    log.info("SIGMA TERMINAL → http://localhost:%d", CONFIG["PORT"])
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Detenido."); scheduler.shutdown(); server.server_close()

if __name__ == "__main__":
    main()