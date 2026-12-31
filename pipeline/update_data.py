#!/usr/bin/env python3
"""
MKU & MKS Dashboard — Data Pipeline (Multi-Day, Multi-Month)
Processes ALL unprocessed dates found in uploads/ in one run.
"""

import json, re, sys
from datetime import datetime, timedelta
from pathlib import Path

try:
    import pandas as pd
except ImportError:
    print("ERROR: pandas not installed. Run: pip install pandas openpyxl")
    sys.exit(1)

REPO_ROOT     = Path(__file__).parent.parent
UPLOADS_DIR   = REPO_ROOT / "uploads"
ARCHIVE_DIR   = UPLOADS_DIR / "archive"
DATA_JS       = REPO_ROOT / "docs" / "data.js"
DATA_SALES_JS = REPO_ROOT / "docs" / "data_sales.js"
CUSTOMERS_JS  = REPO_ROOT / "docs" / "customers.js"
ORDERS_JS     = REPO_ROOT / "docs" / "orders.js"

# Add dates here that are off days (no delivery, no data expected)
OFF_DAYS = [
    "2026-06-16",
]

MONTH_SHEET = {
    1:"JAN",2:"FEB",3:"MAR",4:"APR",5:"MEI",
    6:"JUN",7:"JUL",8:"AGU",9:"SEP",10:"OKT",11:"NOV",12:"DES",
}

SALES_MAP = {
    "I MADE LUIH":"I Made Luih","I MADE LUIH (SANUR)":"I Made Luih","I Made Luih (Sanur)":"I Made Luih",
    "LANI":"Lani","LANI P":"Lani","Lani P":"Lani",
    "NI KETUT SRIASIH (GT)":"Sriasih (GT)","Ni Ketut Sriasih (GT)":"Sriasih (GT)",
    "NI KETUT SRIASIH (MT)":"Sriasih (MT)","Ni Ketut Sriasih (MT)":"Sriasih (MT)","SRIASIH":"Sriasih (MT)",
    "PICROM STALYON":"Picrom","Picrom Stalyon":"Picrom","PICROM":"Picrom",
    "SALES RETAIL":"Sales Retail","JUNI":"Juni","MONICA":"Monica","SUJANA":"Sujana",
    "EKA":"Eka","TAUFIK":"Taufik","DEWI KRISTIANI":"Dewi Kristiani","WIRA":"Wira",
    "RIDWAN":"Ridwan","REDI":"Widi","WIDI":"Widi","GEK MAS":"Gek Mas",
    "NP1":"Ridwan","NP 1":"Ridwan","NP2":"Widi","NP 2":"Widi",
    "NP3":"Gek Mas","NP 3":"Gek Mas","NP4":"Gek Mas",
    "VACANT":"Ronald","Vacant":"Ronald",
    "RIJAL":"Rijal","Rijal":"Rijal",
    "KA":"KA","Management Bali":"Management Bali","MANAGEMENT BALI":"Management Bali",
}

AREA_NAME_MAP = {
    "UBUD":"UBUD","DENPASAR - SANUR":"DENPASAR - SANUR",
    "KUTA SELATAN - ULUWATU":"KUTA SEL - ULUWATU","KUTA - INDUSTRI":"KUTA - INDUSTRI",
    "KUTA - HOTEL":"KUTA - HOTEL","KUTA SELATAN - NUSA DUA":"KUTA SEL - NUSA DUA",
    "SEMINYAK":"SEMINYAK","KUTA - LEGIAN":"KUTA - LEGIAN","CANGGU 1":"CANGGU 1",
    "CANGGU 2":"CANGGU 2","GT + FOODY":"GT + FOODY",
    "MODERN TRADE + GENERAL TRADE":"MODERN + GENERAL TRADE",
    "MODERN TRADE + GENERAL":"MODERN + GENERAL TRADE",
    "MT":"MT","GT 1":"GT 1","GT 2":"GT 2",
}

SALES_NORM_MAP = {
    "PICROM":"Picrom","I MADE LUIH":"I Made Luih","NN MADE LUIH":"I Made Luih",
    "JUNI":"Juni","LANI":"Lani","MONICA":"Monica","SUJANA":"Sujana","NN SUJANA":"Sujana",
    "EKA":"Eka","TAUFIK":"Taufik","DEWI KRISTIANI":"Dewi Kristiani","WIRA":"Wira","SRIASIH":"Sriasih","VACANT":"Ronald",
    "RIJAL":"Rijal","Rijal":"Rijal",
}

MONTHS_ID = {
    "jan":"01","januari":"01","january":"01",
    "feb":"02","februari":"02","february":"02",
    "mar":"03","maret":"03","march":"03",
    "apr":"04","april":"04",
    "mei":"05","may":"05",
    "jun":"06","juni":"06","june":"06",
    "jul":"07","juli":"07","july":"07",
    "agu":"08","agus":"08","agust":"08","agustus":"08","aug":"08","august":"08",
    "sep":"09","sept":"09","september":"09",
    "okt":"10","oktober":"10","oct":"10","october":"10",
    "nov":"11","november":"11",
    "des":"12","desember":"12","dec":"12","december":"12",
}

# ── Helpers ────────────────────────────────────────────────────────

def norm_sales(raw):
    if not raw or str(raw).strip().lower() in ("","nan","none"): return "Unknown"
    s = str(raw).strip()
    return SALES_MAP.get(s, s)

def fval(v):
    try:
        f = float(v)
        return 0.0 if f != f else f
    except: return 0.0

def rint(v): return int(round(fval(v)))

def norm_name(f): return f.lower().replace(" ","_")

def extract_date_from_name(name):
    """Extract YYYY-MM-DD from filename. Handles:
       '21 Mei 2026', '2026-05-21', '2026_05_21', '21_05_2026', '02 JUN 26'
    """
    # Pattern: YYYY-MM-DD or YYYY_MM_DD
    m = re.search(r"(\d{4})[-_](\d{2})[-_](\d{2})", name)
    if m: return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    # Pattern: DD Mon YYYY or DD Mon YY  e.g. "21 Mei 2026", "02 JUN 26", "3 Juni 2026"
    m = re.search(r"(\d{1,2})[\s_-]+([a-z]{3,9})[\s_-]+(\d{2,4})", name.lower())
    if m:
        mon = MONTHS_ID.get(m.group(2))
        yr = m.group(3)
        if len(yr) == 2: yr = "20" + yr
        if mon: return f"{yr}-{mon}-{int(m.group(1)):02d}"
    # Pattern: just a day number with month context (e.g. "MKU 21.xlsx")
    # handled separately in grouping
    return None

def extract_day_only(name):
    """For files like 'MKU 21.xlsx' or 'MKU 21.xls' — extract just the day number."""
    m = re.search(r"(?<!\d)(\d{1,2})\.xlsx?", name.lower())
    if m: return int(m.group(1))
    return None

# ── Compressors ───────────────────────────────────────────────────

def compress_so(so_list):
    rep_rev={};prod_rev={};cust_rev={};mku_rev=0;mks_rev=0
    lost_rev=0; mku_lost=0; mks_lost=0
    # Delivery success tracking
    full_so=0; del_so=0; mku_full_so=0; mku_del_so=0; mks_full_so=0; mks_del_so=0
    
    # group by no_so for fulfillment
    orders = {}
    
    for r in so_list:
        s=r["sales"];p=r["product"];c=r["customer"]
        rev=r.get("revenue",0)
        so_p=r.get("so_pcs",0); fj_p=r.get("fj_pcs",0)
        lr = 0
        if fj_p > 0 and so_p > fj_p:
            lr = (rev / fj_p) * (so_p - fj_p)
            
        no_so = r.get("no_so","")
        if no_so:
            if no_so not in orders: orders[no_so] = {"so":0, "fj":0, "div": r["division"]}
            orders[no_so]["so"] += so_p
            orders[no_so]["fj"] += fj_p
            
        rep_rev[s]=rep_rev.get(s,0)+rev
        prod_rev[p]=prod_rev.get(p,0)+rev
        if c not in cust_rev: cust_rev[c]={"rev":0,"so":0,"sales":s,"div":r["division"]}
        cust_rev[c]["rev"]+=rev;cust_rev[c]["so"]+=1
        if r["division"]=="MKU Bali": 
            mku_rev+=rev; mku_lost+=lr
        else: 
            mks_rev+=rev; mks_lost+=lr
        lost_rev+=lr
        
    for k, v in orders.items():
        del_so += 1
        if v["fj"] >= v["so"]: full_so += 1
        if v["div"] == "MKU Bali":
            mku_del_so += 1
            if v["fj"] >= v["so"]: mku_full_so += 1
        else:
            mks_del_so += 1
            if v["fj"] >= v["so"]: mks_full_so += 1

    return {"rev":sum(r.get("revenue",0) for r in so_list),"cnt":len(so_list),
        "cust_cnt":len(set(r["customer"] for r in so_list)),
        "mku_rev":mku_rev,"mks_rev":mks_rev,"rep_rev":rep_rev,
        "lost_rev":lost_rev, "mku_lost":mku_lost, "mks_lost":mks_lost,
        "del_so":del_so, "full_so":full_so, 
        "mku_del_so":mku_del_so, "mku_full_so":mku_full_so,
        "mks_del_so":mks_del_so, "mks_full_so":mks_full_so,
        "prod_rev":dict(sorted(prod_rev.items(),key=lambda x:-x[1])[:10]),
        "cust":dict(sorted(cust_rev.items(),key=lambda x:-x[1]["rev"])[:20])}

def _unsold_out(s):
    """Zero stock and no sales in 3 months: catalogue leftover, not worth storing per day."""
    return s["st"]=="out" and not (s.get("avg3m", s.get("avg3", 0)) or 0) > 0

def compress_stock(mku_full, mks_full):
    return {"MKU":[s for s in mku_full if s["st"]!="ok" and not _unsold_out(s)],
        "MKS":[s for s in mks_full if s["st"]!="ok" and not _unsold_out(s)],
        "summary":{"mku_total":len(mku_full),"mks_total":len(mks_full),
            "mku_out":sum(1 for s in mku_full if s["st"]=="out"),
            "mks_out":sum(1 for s in mks_full if s["st"]=="out"),
            "mku_crit":sum(1 for s in mku_full if s["st"]=="critical"),
            "mks_crit":sum(1 for s in mks_full if s["st"]=="critical"),
            "mku_low":sum(1 for s in mku_full if s["st"]=="low"),
            "mks_low":sum(1 for s in mks_full if s["st"]=="low")}}

def compress_del(mku_list, mks_list):
    all_del=mku_list+mks_list;by_area={}
    for r in all_del:
        a=(r.get("area") or "").strip() or "All Areas"
        if a not in by_area: by_area[a]={"t":0,"ok":0}
        by_area[a]["t"]+=1
        if r.get("ket")=="FULFILLED": by_area[a]["ok"]+=1
    issues=[r for r in all_del if r.get("ket")=="UNFULFILLED"]
    ok=lambda l:sum(1 for r in l if r.get("ket")=="FULFILLED")
    return {"tot":len(all_del),"ful":ok(all_del),
        "mku_tot":len(mku_list),"mku_ok":ok(mku_list),"mks_tot":len(mks_list),"mks_ok":ok(mks_list),
        "by_area":by_area,"issues":issues,
        "lost_rev":int(sum(r.get("revenue",0) for r in issues))}

# ── Parsers ───────────────────────────────────────────────────────

def parse_so(path, date_str):
    # Read header to detect column layout
    df_hdr = pd.read_excel(path, sheet_name="Sheet", header=None, nrows=1)
    hdr = [str(v).strip().upper() if not pd.isna(v) else "" for v in df_hdr.iloc[0]]

    # Detect format by looking for key columns
    # New format (2026): Tgl Kirim, Tgl SO, No SO, Nama Divisi, Nama Customer, Syarat Bayar, Nama Sales, Kode Brg, Nama Brg, SO(Pcs), Satuan, FJ(Pcs), Sub T.Jual, BS-SO, Tipe, Status, Ket
    # Old format: Tgl Kirim, No SO, Nama Divisi, Nama Customer, JT, Nama Sales, Nama Barang, SO(Pcs), Satuan, FJ(Pcs), sub T.Jual, BS-SO, Tipe, Status, Ket

    # Find No SO column
    no_so_col = None
    for i, h in enumerate(hdr):
        if "NO" in h and "SO" in h: no_so_col = i; break

    # Find key columns by name
    col_map = {}
    for i, h in enumerate(hdr):
        if h in ("NO SO","NO. SO","NOMOR SO","NO SO ") or h=="NO SO": col_map["no_so"]=i
        elif "NO" in h and "SO" in h and "TGL" not in h and "no_so" not in col_map: col_map["no_so"]=i
        elif "DIVISI" in h or "DIVISION" in h: col_map["division"]=i
        elif "CUSTOMER" in h or "NAMA CUST" in h: col_map["customer"]=i
        elif "SYARAT" in h or h=="JT": col_map["jt"]=i
        elif "SALES" in h and "NO" not in h: col_map["sales"]=i
        elif "KODE" in h: col_map["product"]=i
        elif "NAMA BRG" in h or "NAMA BARANG" in h: col_map["product_name"]=i
        elif ("SO" in h and "PCS" in h) and "BS" not in h and "FJ" not in h: col_map["so_pcs"]=i
        elif "SATUAN" in h or h=="UNIT": col_map["unit"]=i
        elif "FJ" in h and "PCS" in h: col_map["fj_pcs"]=i
        elif "T.JUAL" in h or "TJUAL" in h or "SUB T" in h: col_map["revenue"]=i
        elif "BS-SO" in h or "BS SO" in h: col_map["bs_so"]=i
        elif "TIPE" in h or "TYPE" in h: col_map["type"]=i
        elif "STATUS" in h: col_map["status"]=i
        elif "KET" in h or "NOTE" in h: col_map["notes"]=i

    print(f"    SO col_map: {col_map}")

    df = pd.read_excel(path, sheet_name="Sheet", header=None, skiprows=1)
    rows = []
    for _, row in df.iterrows():
        r = list(row)
        no_so_i = col_map.get("no_so", 2)
        if len(r) <= no_so_i: continue
        no_so_val = str(r[no_so_i]).strip() if not pd.isna(r[no_so_i]) else ""
        if not no_so_val or no_so_val.upper() in ("NO. SO","NO SO","NOMOR SO","NAN","NO SO"): continue
        if not no_so_val.startswith("SO-"): continue

        def gc(key, default=""): 
            i=col_map.get(key)
            if i is None or i>=len(r) or pd.isna(r[i]): return default
            return str(r[i]).strip()
        def gv(key):
            i=col_map.get(key)
            if i is None or i>=len(r): return 0.0
            return fval(r[i])

        revenue = gv("revenue")
        so_pcs = gv("so_pcs")
        prod_code = gc("product")
        prod_name = gc("product_name") or prod_code
        rows.append({"date":date_str,
            "no_so":no_so_val,
            "division":gc("division"),
            "customer":gc("customer"),
            "jt":gc("jt"),
            "sales":norm_sales(gc("sales")),
            "product":prod_name,
            "product_code":prod_code,
            "product_name":prod_name,
            "so_pcs":so_pcs,
            "unit":gc("unit"),
            "fj_pcs":gv("fj_pcs"),
            "revenue":revenue,
            "bs_so":gv("bs_so") or revenue,
            "type":gc("type"),
            "status":gc("status"),
            "notes":gc("notes")})

    # Deduplicate rows: identical line items in the same SO (e.g. from duplicate spreadsheet rows/exports)
    seen = set()
    deduped = []
    for r in rows:
        key = (r["date"], r["no_so"], r["product"], r["so_pcs"], r["unit"], r["revenue"], r["customer"], r["sales"])
        if key in seen:
            continue
        seen.add(key)
        deduped.append(r)

    if len(deduped) < 10:
        raise ValueError(f"SO file has only {len(deduped)} rows — wrong sheet?")
    return deduped

def parse_stock(path):
    xl = pd.ExcelFile(path)

    if "all product" in xl.sheet_names:
        # Legacy flat layout (no header row).
        df = pd.read_excel(xl, sheet_name="all product", header=None, skiprows=1)
        ncols = df.shape[1]
        # 8-col compact format: [code,name,unit,saldo,avg3m,buf3m,sales_period,buf_period]
        # 11-col full format:   [code,name,unit,saldo,m1,m2,m3,avg3m,buf3m,sales_period,buf_period]
        avg3m_col = 4 if ncols <= 8 else 7
        buf_col   = 7 if ncols <= 8 else 10
        items = []
        for _, row in df.iterrows():
            r = list(row); code = r[0]
            if pd.isna(code) or str(code).strip().lower() in ("","nan"): continue
            saldo=fval(r[3]); buf=fval(r[buf_col])
            st="out" if saldo<=0 else "critical" if buf<3 else "low" if buf<7 else "ok"
            items.append({"code":str(code).strip(),
                "name":str(r[1]).strip() if not pd.isna(r[1]) else "",
                "unit":str(r[2]).strip() if not pd.isna(r[2]) else "",
                "saldo":saldo,"avg3m":fval(r[avg3m_col]),"buf":buf,"st":st})
        return items

    # Current layout: "Data" sheet with named headers (Kode_Brg, Nama_Brg, ...).
    # The period-buffer column's header text includes a rolling date range
    # (e.g. "Buffer Day (Tgl 1 sd 07 Jul 2026)"), so match by keyword, not position.
    sheet = "Data" if "Data" in xl.sheet_names else xl.sheet_names[0]
    df = pd.read_excel(xl, sheet_name=sheet, header=0)
    hdr = [str(c).strip().upper() for c in df.columns]
    col_map = {}
    for i, h in enumerate(hdr):
        if "KODE" in h and "BRG" in h: col_map["code"] = i
        elif "NAMA" in h and "BRG" in h: col_map["name"] = i
        elif "unit" not in col_map and ("KODE_SAT" in h or "SATUAN" in h): col_map["unit"] = i
        elif "SALDO" in h: col_map["saldo"] = i
        elif "RATA" in h and "3 BULAN" in h: col_map["avg3m"] = i
        elif "BUFFER DAY" in h and "TGL" in h: col_map["buf"] = i

    # "Rata-rata per hari" (average per day, from the 3-month ratio) is
    # confirmed to always sit in column J of this sheet — fall back to that
    # fixed position when the header text doesn't match the keyword rule
    # above (blank/merged header cell, wording drift, etc.), instead of
    # silently dropping the whole day's stock parse on a KeyError.
    if "avg3m" not in col_map and df.shape[1] > 9:
        col_map["avg3m"] = 9

    items = []
    for _, row in df.iterrows():
        r = list(row); code = r[col_map["code"]]
        if pd.isna(code) or str(code).strip().lower() in ("","nan"): continue
        saldo=fval(r[col_map["saldo"]]); buf=fval(r[col_map["buf"]])
        st="out" if saldo<=0 else "critical" if buf<3 else "low" if buf<7 else "ok"
        items.append({"code":str(code).strip(),
            "name":str(r[col_map["name"]]).strip() if not pd.isna(r[col_map["name"]]) else "",
            "unit":str(r[col_map["unit"]]).strip() if not pd.isna(r[col_map["unit"]]) else "",
            "saldo":saldo,"avg3m":fval(r[col_map["avg3m"]]),"buf":buf,"st":st})
    return items

def merge_balian(mks_stock, path):
    """Balian has its own stock file (same columns). Its figures replace the
    zero rows the MKS export carries for the same codes."""
    rows = {s["code"]: s for s in parse_stock(path)}
    return [rows.pop(s["code"], s) for s in mks_stock] + list(rows.values())

def parse_delivery(path):
    xl = pd.ExcelFile(path)
    sheet = "Sheet" if "Sheet" in xl.sheet_names else xl.sheet_names[0]
    # Detect format: legacy .xls has 12 cols with a 4-row header;
    # standard .xlsx has 13+ cols with a 1-row header.
    probe = pd.read_excel(xl, sheet_name=sheet, header=None, nrows=1)
    is_legacy = probe.shape[1] <= 12
    skip = 4 if is_legacy else 1
    df = pd.read_excel(xl, sheet_name=sheet, header=None, skiprows=skip)
    s_ = lambda v: "" if pd.isna(v) else str(v).strip()
    rows = []
    last = None  # previous SO's header fields; blank-"No. SO" rows are extra product lines of it
    for _, row in df.iterrows():
        r = list(row); no_so_s = s_(r[2])
        code = s_(r[5 if is_legacy else 6])
        if no_so_s.lower() in ("", "nan", "no. so"):
            if not last or not code: continue
            no_so_s, area, cust, sales = last
        else:
            if not no_so_s.startswith("SO-"): continue
            if is_legacy: area, cust, sales = "", s_(r[3]), norm_sales(r[4])
            else: area, cust, sales = s_(r[3]), s_(r[4]), norm_sales(r[5])
            last = (no_so_s, area, cust, sales)
        if is_legacy:
            # 5=prod_code, 6=prod_name, 8=qty SO, 9=unit, 10=qty BS, 11=keterangan
            name, qso, unit, qbs, ket = s_(r[6]), r[8], s_(r[9]), r[10], s_(r[11]) if len(r) > 11 else ""
        else:
            # 6=code, 7=name, 9=qty SO, 10=unit (Satuan), 11=qty BS (shipped), 12=KET
            name, qso, unit, qbs, ket = s_(r[7]), r[9], s_(r[10]), r[11], s_(r[12]) if len(r) > 12 else ""
        rows.append({"no_so":no_so_s,"area":area,"customer":cust,"sales":sales,
            "product":name or code,"code":code,"unit":unit,
            "qty_so":fval(qso),"qty_bs":fval(qbs),
            "ket":"UNFULFILLED" if ket.upper().startswith("UN") else "FULFILLED"})
    return rows

# ── Lost sales (one formula everywhere) ───────────────────────────
# lost qty = ordered - shipped on every delivery line (all of it when UNFULFILLED);
# lost Rp  = lost qty x last known unit price; reason comes from that day's stock.

def _num(x):
    try: return float(x)
    except (TypeError, ValueError): return None

def update_prices(prices, so_rows):
    for r in so_rows:
        fj = r.get("fj_pcs") or 0
        if fj > 0 and r.get("revenue", 0) > 0:
            for k in (r.get("product_code"), r.get("product_name"), r.get("product")):
                if k: prices[k] = r["revenue"] / fj

def stock_index(items):
    ix = {}
    for s in items:
        ix[s["code"]] = ix[s["name"].lower()] = (s["saldo"], s["st"])
    return ix

def make_lost(rows, co, stock_ix, prices, names, complete_stock):
    out = []
    for r in rows:
        qs, qb = r.get("qty_so"), r.get("qty_bs") or 0
        if qs is None: short = None
        elif r["ket"] == "UNFULFILLED" and qb == 0: short = qs
        else: short = max(qs - qb, 0)
        if short is not None and short <= 1e-9: continue
        code, name = r.get("code", ""), r["product"]
        if not code and name in names: code = name  # old rows hold the code in `product`
        name = names.get(code) or names.get(name) or name
        price = prices.get(code) or prices.get(r["product"]) or prices.get(name) or 0
        hit = stock_ix.get(code) or stock_ix.get(name.lower())
        if hit: saldo, st = hit; reason = "out" if saldo <= 0 else ("short" if short and saldo < qs else "avail")
        else: reason = "unknown" if complete_stock else "avail"  # compressed days omit OK items
        out.append({"no_so":r["no_so"],"co":co,"area":(r.get("area") or "").strip(),
            "customer":r["customer"],"sales":r["sales"],"product":name,"code":code,
            "unit":r.get("unit",""),"qty_so":qs,"qty_bs":qb,"short":short,
            "price":round(price,2),"lost":round(price*short) if short else 0,
            "reason":reason,"full":r["ket"]=="UNFULFILLED"})
    return out

def get_cumulative_so_rev(months_data, date_str):
    """Get cumulative SO revenue per sales rep up to and including date_str."""
    mk = date_str[:7]
    mo = months_data.get(mk, {})
    ss = mo.get("so_summary", {})
    dates_in_month = sorted(d for d in ss if d <= date_str)
    rep_rev = {}
    for d in dates_in_month:
        for rep, rev in (ss[d].get("rep_rev", {})).items():
            rep_rev[rep] = rep_rev.get(rep, 0) + rev
    return rep_rev

def get_cumulative_so_rev(months_data, date_str):
    """Get cumulative SO revenue per sales rep up to and including date_str."""
    mk = date_str[:7]
    mo = months_data.get(mk, {})
    ss = mo.get("so_summary", {})
    dates_in_month = sorted(d for d in ss if d <= date_str)
    rep_rev = {}
    for d in dates_in_month:
        for rep, rev in (ss[d].get("rep_rev", {})).items():
            rep_rev[rep] = rep_rev.get(rep, 0) + rev
    return rep_rev

def parse_targets(path, date_str):
    dt = datetime.strptime(date_str, "%Y-%m-%d")
    sheet_name = MONTH_SHEET[dt.month]
    month_idx = dt.month
    print(f"    Targets: reading sheet '{sheet_name}'...")
    df = pd.read_excel(path, sheet_name=sheet_name, header=None)
    rows = list(df.values)

    def cell(r, c):
        v = r[c] if c < len(r) else None
        return "" if v is None or str(v).strip().lower() == "nan" else str(v).strip()

    def find_row(keyword, col=1, start=0):
        for i in range(start, len(rows)):
            if keyword.lower() in cell(rows[i], col).lower(): return i
        return None

    # MKS input section — column order has shifted before (Bakery inserted
    # between Beverage and Balian in Aug 2026), so map columns by header
    # text instead of trusting fixed positions.
    input_start = find_row("Nama_Kry", col=1)
    input_end = find_row("INPUT: DATA NESTLE", col=1)
    mks_input = {}
    if input_start is not None and input_end is not None:
        input_hdr = rows[input_start]
        mks_col = {}
        for c in range(2, len(input_hdr)):
            h = cell(input_hdr, c).upper()
            if "BAKERY" in h: mks_col["bakery"] = c
            elif "FOOD" in h: mks_col["food"] = c
            elif "BEVERAGE" in h: mks_col["bev"] = c
            elif "BALIAN" in h: mks_col["balian"] = c
        for i in range(input_start+1, input_end):
            name = cell(rows[i], 1)
            if not name: continue
            r = rows[i]
            mks_input[name] = {k: (fval(r[c]) if c < len(r) else 0.0) for k, c in mks_col.items()}

    # Nestlé input section
    nestle_start = find_row("INPUT: DATA NESTLE", col=1)
    nestle_raw = {}
    if nestle_start is not None:
        for i in range(nestle_start+2, nestle_start+12):
            if i >= len(rows): break
            name = cell(rows[i], 1); val = fval(rows[i][2])
            nu = name.upper().replace(" ","").replace("-","")
            if not name: nestle_raw["_blank"] = val
            elif "NP1" in nu: nestle_raw["NP1"] = val
            elif "NP2" in nu: nestle_raw["NP2"] = val
            elif "NP3" in nu: nestle_raw["NP3"] = val
            elif "NP4" in nu: nestle_raw["NP4"] = val
            elif "NP5" in nu: nestle_raw["NP5"] = val

    ka_val = mks_input.get("KA",{}).get("food",0.0)
    np5_calc = nestle_raw.get("_blank",0.0)+ka_val+nestle_raw.get("NP5",0.0)
    np3_final = nestle_raw.get("NP3",0.0)+nestle_raw.get("NP4",0.0)+np5_calc
    np1_ach = nestle_raw.get("NP1",0.0)
    np2_ach = nestle_raw.get("NP2",0.0)

    # Global category totals — capture every named category present (not just
    # a fixed FOOD/BEVERAGE/NESTLE trio), so a new one (e.g. BAKERY, split out
    # of FOOD in Aug 2026) doesn't get silently skipped and disappear from
    # revenue totals.
    global_start = find_row("KATAGORI", col=1)
    KNOWN_CATS = ("FOOD","BEVERAGE","BAKERY","NESTLE")
    cat_totals = {}
    if global_start is not None:
        for i in range(global_start+1, global_start+6):
            if i >= len(rows): break
            cat = cell(rows[i], 1).upper()
            if cat in KNOWN_CATS:
                cat_totals[cat] = {"target":rint(rows[i][3]), "achievement":rint(rows[i][4])}
    food_total_t=cat_totals.get("FOOD",{}).get("target",0); food_total_a=cat_totals.get("FOOD",{}).get("achievement",0)
    bev_total_t=cat_totals.get("BEVERAGE",{}).get("target",0); bev_total_a=cat_totals.get("BEVERAGE",{}).get("achievement",0)
    bakery_total_t=cat_totals.get("BAKERY",{}).get("target",0); bakery_total_a=cat_totals.get("BAKERY",{}).get("achievement",0)
    nes_total_t=cat_totals.get("NESTLE",{}).get("target",0); nes_total_a=cat_totals.get("NESTLE",{}).get("achievement",0)

    # Area targets — the TARGET/ACHIEVEMENT column groups can widen (Bakery
    # was inserted as a new sub-category in Aug 2026), so read the two header
    # rows to map columns by name instead of trusting fixed positions.
    fb_start = None
    for i, r in enumerate(rows):
        up = cell(r,1).upper()
        if up.startswith("FOOD") and "BEVERAGE" in up: fb_start=i; break
    area_targets = []
    if fb_start is not None and fb_start+2 < len(rows):
        grp_hdr, sub_hdr = rows[fb_start+1], rows[fb_start+2]
        tgt_start = next((c for c in range(len(grp_hdr)) if "TARGET" in cell(grp_hdr,c).upper()), None)
        ach_start = next((c for c in range(len(grp_hdr)) if "ACHIEVEMENT" in cell(grp_hdr,c).upper()), None)
        tgt_col, ach_col = {}, {}
        if tgt_start is not None and ach_start is not None:
            width = ach_start - tgt_start
            for c in range(tgt_start, ach_start):
                name = cell(sub_hdr,c).upper()
                if name: tgt_col[name] = c
            for c in range(ach_start, ach_start+width):
                name = cell(sub_hdr,c).upper()
                if name: ach_col[name] = c

        def gv(r, colmap, key):
            c = colmap.get(key)
            return fval(r[c]) if c is not None and c < len(r) else 0.0

        i = fb_start+3
        while i < len(rows):
            r=rows[i]; area_raw=cell(r,1); sales_raw=cell(r,2); area_up=area_raw.upper()
            if not area_raw: i+=1; continue
            if area_up in ("GRAND TOTAL","NESTLE","BALIAN","CHANNEL / AREA","AREA"): break
            food_t=rint(gv(r,tgt_col,"FOOD")); bev_t=rint(gv(r,tgt_col,"BEVERAGE")); bakery_t=rint(gv(r,tgt_col,"BAKERY"))
            food_ach=rint(gv(r,ach_col,"FOOD")); bev_ach=rint(gv(r,ach_col,"BEVERAGE")); bakery_ach=rint(gv(r,ach_col,"BAKERY"))
            total_t=food_t+bev_t+bakery_t; total_a=food_ach+bev_ach+bakery_ach
            sales_n = SALES_NORM_MAP.get(sales_raw.upper(), sales_raw)
            if "NAUGHTY NURIS" in area_up:
                an = "NAUGHTY NURIS (SANUR)" if "MADE LUIH" in sales_raw.upper() or "NN MADE" in sales_raw.upper() else "NAUGHTY NURIS (SEMINYAK)"
                sales_n = "I Made Luih" if "SANUR" in an else "Sujana"
                pct_v = round(total_a/total_t*100) if total_t>0 else 0
                area_targets.append({"area":an,"sales":sales_n,"food_target":food_t,"bev_target":bev_t,"bakery_target":bakery_t,
                    "food_ach":food_ach,"bev_ach":bev_ach,"bakery_ach":bakery_ach,"pct":pct_v})
                i+=1; continue
            matched = next((v for k,v in AREA_NAME_MAP.items() if k in area_up), None)
            if not matched: i+=1; continue
            pct_v = round(total_a/total_t*100) if total_t>0 else 0
            area_targets.append({"area":matched,"sales":sales_n,"food_target":food_t,"bev_target":bev_t,"bakery_target":bakery_t,
                "food_ach":food_ach,"bev_ach":bev_ach,"bakery_ach":bakery_ach,"pct":pct_v})
            i+=1

    # Balian
    balian_start = find_row("BALIAN", col=1)
    balian_rows = []
    if balian_start is not None:
        for i in range(balian_start+2, balian_start+25):
            if i >= len(rows): break
            r=rows[i]; area_raw=cell(r,1); sales_raw=cell(r,2)
            if not area_raw or area_raw.upper() in ("GRAND TOTAL","AREA","","NESTLE","CHANNEL / AREA"):
                if area_raw.upper() in ("NESTLE","CHANNEL / AREA"): break
                continue
            ach = fval(r[3]); sales_n = SALES_NORM_MAP.get(sales_raw.upper(), sales_raw)
            matched = next((v for k,v in AREA_NAME_MAP.items() if k in area_raw.upper()), None)
            if "NAUGHTY NURIS" in area_raw.upper():
                matched = "NAUGHTY NURIS (SANUR)" if "MADE LUIH" in sales_raw.upper() or "NN MADE" in sales_raw.upper() else "NAUGHTY NURIS (SEMINYAK)"
                sales_n = "I Made Luih" if "SANUR" in matched else "Sujana"
            if not matched: matched = area_raw.strip()
            balian_rows.append({"area":matched,"sales":sales_n,"ach":rint(ach)})

    # Nestlé targets from TARGETS sheet
    tdf = pd.read_excel(path, sheet_name="TARGETS", header=None)
    trows = list(tdf.values)
    def get_nestle_target(keyword):
        col = 3+(month_idx-1)
        for r in trows:
            c1 = str(r[1]).strip() if r[1] is not None else ""
            if keyword.lower() in c1.lower():
                return fval(r[col]) if col < len(r) else 0.0
        return 0.0

    np1_t=get_nestle_target("NP - 1"); np2_t=get_nestle_target("NP - 2"); np3_t=get_nestle_target("NP - 3")
    np1_pct=round(np1_ach/np1_t*100) if np1_t>0 else 0
    np2_pct=round(np2_ach/np2_t*100) if np2_t>0 else 0
    np3_pct=round(np3_final/np3_t*100) if np3_t>0 else 0

    return {"targets":{"FOOD":{"target":food_total_t,"achievement":food_total_a},
        "BEVERAGE":{"target":bev_total_t,"achievement":bev_total_a},
        "BAKERY":{"target":bakery_total_t,"achievement":bakery_total_a},
        "NESTLE":{"target":nes_total_t,"achievement":nes_total_a}},
        "nestle_areas":[
            {"area":"NP-1","sales":"Ridwan","target":rint(np1_t),"achievement":rint(np1_ach),"pct":np1_pct},
            {"area":"NP-2","sales":"Widi","target":rint(np2_t),"achievement":rint(np2_ach),"pct":np2_pct},
            {"area":"NP-3","sales":"Gek Mas","target":rint(np3_t),"achievement":rint(np3_final),"pct":np3_pct}],
        "area_targets":area_targets,"balian":balian_rows}

def stock_categories():
    """Product code -> category, from the global sales exports, newer years
    winning. Best-effort: a missing or odd file must never block the daily update."""
    def order(p):
        m = re.search(r"20\d\d", p.name)
        return (int(m.group()) if m else 0, p.stat().st_mtime)
    cats = {}
    for f in sorted(UPLOADS_DIR.glob("data*penjualan*global*.xlsx"), key=order):
        try:
            df = pd.read_excel(f, usecols=["Kode_Brg","Kategori Barang"]).dropna()
            for code, cat in df.itertuples(index=False):
                cat = " ".join(str(cat).split()).title().replace("Sea Food","Seafood")
                if cat != "0": cats[str(code).strip()] = cat
        except Exception as e:
            print(f"  WARNING: stock categories skipped for {f.name} ({e})")
    return cats

# ── File grouping ─────────────────────────────────────────────────

def group_files_by_date():
    """
    Group all xlsx files in uploads/ by date.
    Handles:
      - Files with full date in name: "Report SO MKU MKS 21 Mei 2026.xlsx"
      - Files with day only: "MKU 21.xlsx", "MKS 21.xlsx"
      - Single pencapaian file: "DATA_PENCAPAIAN_2026.xlsx"
    Returns: dict of {date_str: {so, stk_mku, stk_mks, del_mku, del_mks}}
             and pencapaian path
    """
    files = list(UPLOADS_DIR.glob("*.xlsx")) + list(UPLOADS_DIR.glob("*.xls"))
    # Global sales exports belong to update_history.py, never daily files
    files = [f for f in files if not ("penjualan" in f.name.lower() and "global" in f.name.lower())]
    if not files:
        print(f"ERROR: No .xlsx files in {UPLOADS_DIR}"); sys.exit(1)

    pencapaian = None
    pencapaian_candidates = []
    # date_files: date_str -> {role -> path}
    date_files = {}

    # First pass: find pencapaian and files with full dates
    for f in files:
        n = norm_name(f.name)
        if "data_pencapaian" in n:
            pencapaian_candidates.append(f)
            continue

        date_str = extract_date_from_name(f.name)

        if date_str:
            if date_str not in date_files:
                date_files[date_str] = {}
            assign_role(f, n, date_files[date_str])

    if not pencapaian_candidates:
        print("ERROR: DATA_PENCAPAIAN file not found in uploads/"); sys.exit(1)
    # Use pencapaian file with latest date in filename, fallback to newest modified
    def pencapaian_date(f):
        import re
        m=re.search(r'(\d{1,2})\s+(\w+)',f.name.lower())
        MONTHS={'jan':1,'feb':2,'mar':3,'apr':4,'mei':5,'may':5,'jun':6,'jul':7,'agu':8,'sep':9,'okt':10,'nov':11,'des':12}
        if m: return MONTHS.get(m.group(2),0)*100+int(m.group(1))
        return 0
    pencapaian = max(pencapaian_candidates, key=lambda f: f.stat().st_mtime)
    if len(pencapaian_candidates) > 1:
        print(f"WARNING: Multiple DATA_PENCAPAIAN files found — using newest: {pencapaian.name}")
        for c in pencapaian_candidates:
            print(f"  {'→ SELECTED' if c == pencapaian else '  ignored '}: {c.name}")
        for c in pencapaian_candidates:
            if c != pencapaian:
                try:
                    c.unlink()
                    print(f"  Deleted superseded pencapaian file: {c.name}")
                except OSError as e:
                    print(f"  WARNING: could not delete {c.name}: {e}")

    # Second pass: files with day-only names (MKU 21.xlsx, MKS 21.xlsx)
    # We need to know the year+month — infer from other files or use today.
    # Floored at today's month: stale/incomplete leftover full-date files from
    # a past month (which linger forever since they never complete) must never
    # be able to pull a fresh day-only upload backward into that old month.
    known_dates = sorted(date_files.keys())
    today_ym = datetime.today().strftime("%Y-%m")
    ref_ym = max([today_ym] + [d[:7] for d in known_dates])

    for f in files:
        n = norm_name(f.name)
        if "data_pencapaian" in n: continue
        if extract_date_from_name(f.name): continue  # already handled

        day = extract_day_only(f.name)
        if day is None: continue
        date_str = f"{ref_ym}-{day:02d}"
        if date_str > datetime.today().strftime("%Y-%m-%d"):
            prev = datetime.strptime(ref_ym + "-01", "%Y-%m-%d") - timedelta(days=1)
            date_str = f"{prev:%Y-%m}-{day:02d}"
        if date_str not in date_files:
            date_files[date_str] = {}
        assign_role(f, n, date_files[date_str])

    return date_files, pencapaian

def assign_role(f, n, d):
    """Assign file to correct role in a date's file dict."""
    if "report_so" in n or "report so" in f.name.lower():
        d["so"] = f
    elif "stok" in n and "balian" in n:
        d["stk_balian"] = f
    elif re.search(r"stok.?mku", n) or ("stok" in n and "mku" in n):
        d["stk_mku"] = f
    elif re.search(r"stok.?mks", n) or ("stok" in n and "mks" in n):
        d["stk_mks"] = f
    elif n.startswith("mku") and "stok" not in n:
        d["del_mku"] = f
    elif n.startswith("mks") and "stok" not in n:
        d["del_mks"] = f

def load_existing():
    if not DATA_JS.exists():
        print("WARNING: No existing data.js — starting fresh.")
        return None
    content = DATA_JS.read_text(encoding="utf-8").strip()
    if content.startswith("const RAW ="): content = content[len("const RAW ="):].strip()
    if content.endswith(";"): content = content[:-1]
    try:
        raw = json.loads(content)
        if "months" not in raw:
            print("Migrating to multi-month structure...")
            month_key = raw["latest"][:7]
            dt = datetime.strptime(raw["latest"], "%Y-%m-%d")
            raw = {"latest":raw["latest"],"so":raw.get("so",[]),
                "months":{month_key:{"label":dt.strftime("%B %Y"),"dates":raw.get("dates",[]),
                    "so_summary":raw.get("so_summary",{}),"stock_by_date":raw.get("stock_by_date",{}),
                    "delivery_by_date":raw.get("delivery_by_date",{}),"targets_by_date":raw.get("targets_by_date",{})}}}
        return raw
    except json.JSONDecodeError as e:
        print(f"ERROR parsing data.js: {e}"); sys.exit(1)

# ── Main ──────────────────────────────────────────────────────────

def archive(fp):
    """Delivery files move to uploads/archive/ (the sales app reads them there)."""
    try:
        target = ARCHIVE_DIR / re.sub(r'\s+', ' ', fp.name)
        ARCHIVE_DIR.mkdir(exist_ok=True)
        fp.replace(target)
        print(f"  Archived {target.name}")
    except OSError as e:
        print(f"  WARNING: could not archive {fp.name}: {e}")

def add_late_files(raw, date_str, files):
    """Delivery or Balian files uploaded after the latest day was processed."""
    mo = raw["months"].get(date_str[:7], {})
    stk = mo.get("stock_by_date", {}).get(date_str, {})
    dl = mo.get("delivery_by_date", {}).get(date_str, {})
    if "MKS_full" not in stk or "mks_full" not in dl: return False
    added = []
    fp = files.get("stk_balian")
    if fp:
        stk["MKS_full"] = merge_balian(stk["MKS_full"], fp)
        stk.update(compress_stock(stk["MKU_full"], stk["MKS_full"]))
        fp.unlink(); added.append(fp.name)
    late = [r for r in ("del_mku", "del_mks") if r in files]
    if late:
        mku = parse_delivery(files["del_mku"]) if "del_mku" in late else dl["mku_full"]
        mks = parse_delivery(files["del_mks"]) if "del_mks" in late else dl["mks_full"]
        new = compress_del(mku, mks)
        new["lost"] = day_lost(raw, raw["so"], mku, mks, stk["MKU_full"], stk["MKS_full"])
        new["mku_full"], new["mks_full"] = mku, mks
        mo["delivery_by_date"][date_str] = new
        for r in late: added.append(files[r].name); archive(files[r])
    if added: print(f"\n✓ Added {', '.join(added)} to {date_str}")
    return bool(added)

def day_lost(raw, so_rows, mku_del, mks_del, mku_stock, mks_stock):
    prices = raw.setdefault("prices", {})
    update_prices(prices, so_rows)
    names = {x["code"]: x["name"] for x in mku_stock + mks_stock}
    return (make_lost(mku_del, "MKU", stock_index(mku_stock), prices, names, True)
          + make_lost(mks_del, "MKS", stock_index(mks_stock), prices, names, True))

def slim_stock():
    """One-off: drop unsold out-of-stock items from every stored day's compressed list (counts live in `summary`)."""
    raw = load_existing()
    for mo in raw["months"].values():
        for sd in mo["stock_by_date"].values():
            for co in ("MKU", "MKS"): sd[co] = [s for s in sd.get(co, []) if not _unsold_out(s)]
    DATA_JS.write_text("const RAW = " + json.dumps(raw, ensure_ascii=False, separators=(",", ":")) + ";", encoding="utf-8")
    print(f"data.js {DATA_JS.stat().st_size/1e6:.1f} MB")

def backfill_lost():
    """One-off: add `lost` to days that lack it, from stored issues / full rows.
    Prices bootstrap from customers.js. Older days only hold full misses (partial
    shipments were never stored), so they are flagged complete=False."""
    raw = load_existing()
    cj = json.loads(CUSTOMERS_JS.read_text(encoding="utf-8").split("=", 1)[1].strip().rstrip(";"))
    prices = raw.setdefault("prices", {}); names = {}
    order = {m: i for i, m in enumerate(cj["months"])}
    best = {}
    for rep in cj["by_rep"].values():
        for c in rep["customers"].values():
            for p in c["products"]:
                if p["qty"] > 0 and p["value"] > 0:
                    k = p["code"]; i = order.get(p["month"], -1)
                    names[k] = p["name"]
                    if k not in best or i >= best[k][0]: best[k] = (i, p["value"] / p["qty"], p["name"])
    for k, (_, pr, nm) in best.items(): prices.setdefault(k, pr); prices.setdefault(nm, pr)
    update_prices(prices, raw.get("so", []))
    n = 0
    for mo in raw["months"].values():
        for d, dl in mo["delivery_by_date"].items():
            if "lost" in dl: continue
            stk = mo["stock_by_date"].get(d, {})
            full = "mku_full" in dl
            rows = {"MKU": dl.get("mku_full") if full else [r for r in dl["issues"] if r["no_so"].startswith("SO-KU")],
                    "MKS": dl.get("mks_full") if full else [r for r in dl["issues"] if not r["no_so"].startswith("SO-KU")]}
            lost = []
            for co in ("MKU", "MKS"):
                rs = []
                for r in rows[co]:
                    r = dict(r)
                    if "qty_so" not in r: r["qty_so"] = _num(r.get("unit")); r["unit"] = ""  # old parser put Qty SO in `unit`
                    rs.append(r)
                items = stk.get(co + "_full") or stk.get(co, [])
                lost += make_lost(rs, co, stock_index(items), prices, names, bool(stk.get(co + "_full")))
            dl["lost"] = lost; dl["lost_complete"] = full; n += 1
    DATA_JS.write_text("const RAW = " + json.dumps(raw, ensure_ascii=False, separators=(",", ":")) + ";", encoding="utf-8")
    print(f"backfilled {n} days")

# ── Daily customer / product order store (docs/orders.js) ─────────
# One compact record per day: customers -> [revenue, credit revenue, rep, U|S], products -> [name, qty, revenue].
# Feeds: customer order rhythm (slipping customers), credit exposure, price changes. Loaded lazily by the dashboard.

def is_credit(jt):
    j = str(jt or "").strip().upper()
    return bool(j) and not j.startswith(("CASH", "TUNAI", "COD", "CBD", "NAN"))

def orders_day(rows):
    c, p = {}, {}
    for r in rows:
        rev = r.get("revenue", 0) or 0
        e = c.setdefault(r["customer"], [0, 0, r["sales"], "U" if r["division"] == "MKU Bali" else "S"])
        e[0] += rev
        if is_credit(r.get("jt")): e[1] += rev
        fj = r.get("fj_pcs", 0) or 0
        if fj > 0 and rev > 0:
            q = p.setdefault(r.get("product_code") or r["product"], [r["product_name"], 0, 0])
            q[1] += fj; q[2] += rev
    for e in c.values(): e[0] = round(e[0]); e[1] = round(e[1])
    for q in p.values(): q[1] = round(q[1], 2); q[2] = round(q[2])
    return {"c": c, "p": p}

def load_orders():
    if not ORDERS_JS.exists(): return {"days": {}}
    t = ORDERS_JS.read_text(encoding="utf-8").strip()
    return json.loads(t[len("const ORDERS ="):].strip().rstrip(";"))

def save_orders(o):
    o["days"] = dict(sorted(o["days"].items()))
    ORDERS_JS.write_text("const ORDERS = " + json.dumps(o, ensure_ascii=False, separators=(",", ":")) + ";", encoding="utf-8")

def update_orders(date_str, so_rows):
    o = load_orders(); o["days"][date_str] = orders_day(so_rows); save_orders(o)

def backfill_orders():
    """One-off: rebuild every past day from the daily 'Report SO' files kept in git history."""
    import subprocess, tempfile
    log = subprocess.run(["git", "log", "--diff-filter=AM", "--name-only", "--format=@%H", "--", "uploads"],
                         cwd=REPO_ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    newest, commit = {}, None                        # git log is newest first: keep the first (= latest) version per file
    for ln in log:
        if ln.startswith("@"): commit = ln[1:]
        elif "report so" in ln.lower() and ln not in newest: newest[ln] = commit
    o = load_orders(); ok = bad = 0; jts = {}
    for path, c in sorted(newest.items()):
        d = extract_date_from_name(Path(path).name)
        if not d: bad += 1; continue
        blob = subprocess.run(["git", "show", f"{c}:{path}"], cwd=REPO_ROOT, capture_output=True).stdout
        with tempfile.NamedTemporaryFile(suffix=".xlsx") as f:
            f.write(blob); f.flush()
            try: rows = parse_so(Path(f.name), d)
            except Exception as e: print(f"  skip {path}: {e}"); bad += 1; continue
        for r in rows: jts[r["jt"]] = jts.get(r["jt"], 0) + 1
        o["days"][d] = orders_day(rows); ok += 1
    save_orders(o)
    print(f"orders.js: {ok} days, {bad} skipped, {ORDERS_JS.stat().st_size/1e6:.1f} MB; payment terms seen: {jts}")

def main():
    print("="*60)
    print("MKU & MKS Dashboard Pipeline (Multi-Day)")
    print("="*60)

    date_files, pencapaian = group_files_by_date()
    print(f"\nDATA_PENCAPAIAN: {pencapaian.name}")
    print(f"Dates found: {sorted(date_files.keys())}")

    raw = load_existing()
    if raw is None:
        raw = {"latest": None, "so": [], "months": {}}

    already_processed = set()
    for mk, mo in raw.get("months", {}).items():
        for d in mo.get("dates", []):
            already_processed.add(d)

    dates_to_process = sorted(date_files.keys())
    new_dates = [d for d in dates_to_process if d not in already_processed]
    reprocess = [d for d in dates_to_process if d in already_processed]

    if reprocess:
        print(f"\nAlready processed (will re-process latest only): {reprocess}")
    if not new_dates and not dates_to_process:
        if pencapaian and raw.get("latest"):
            latest = raw["latest"]
            month_key = latest[:7]
            print(f"\nNo new daily files found, but DATA_PENCAPAIAN is present: {pencapaian.name}")
            print(f"Updating targets for latest date: {latest}...")
            try:
                targets_entry = parse_targets(pencapaian, latest)
                if month_key in raw.get("months", {}):
                    raw["months"][month_key]["targets_by_date"][latest] = targets_entry
                    t = targets_entry["targets"]
                    print(f"  FOOD: {t['FOOD']['achievement']:,.0f}/{t['FOOD']['target']:,.0f} | BEV: {t['BEVERAGE']['achievement']:,.0f}/{t['BEVERAGE']['target']:,.0f} | BAKERY: {t['BAKERY']['achievement']:,.0f}/{t['BAKERY']['target']:,.0f} | NES: {t['NESTLE']['achievement']:,.0f}/{t['NESTLE']['target']:,.0f}")
            except Exception as e:
                print(f"  ERROR updating targets from pencapaian: {e}")
                return
        else:
            print("Nothing to process."); return

    # Process all dates in chronological order
    # All dates get compressed (so_summary only, no full rows) except the LAST one
    all_dates = dates_to_process  # process all found, re-process included
    complete = [d for d in all_dates if all(r in date_files[d] for r in ["so","stk_mku","stk_mks"])]
    latest_date = max(complete) if complete else (max(all_dates) if all_dates else raw.get("latest"))

    for date_str in sorted(all_dates):
        dt = datetime.strptime(date_str, "%Y-%m-%d")
        month_key = date_str[:7]
        month_label = dt.strftime("%B %Y")
        files = date_files[date_str]

        # Check required files
        # Delivery files are optional: they can follow later (see add_late_files).
        missing = [r for r in ["so","stk_mku","stk_mks"] if r not in files]
        if missing:
            if date_str == raw.get("latest") and add_late_files(raw, date_str, files):
                continue
            print(f"\n⚠ SKIP {date_str} — missing: {missing}")
            print(f"  Found roles: {list(files.keys())}")
            print(f"  Found files: {[f.name for f in files.values()]}")
            continue

        is_latest = (date_str == latest_date)
        print(f"\n{'★ ' if is_latest else '  '}Processing {date_str} ({'latest — keeping full data' if is_latest else 'compressing'})...")

        # Ensure month exists
        if month_key not in raw["months"]:
            print(f"  New month: {month_label}")
            raw["months"][month_key] = {"label":month_label,"dates":[],
                "so_summary":{},"stock_by_date":{},"delivery_by_date":{},"targets_by_date":{}}
        m = raw["months"][month_key]

        # Parse
        try:
            so_rows = parse_so(files["so"], date_str)
            print(f"  SO: {len(so_rows)} rows")
        except Exception as e:
            print(f"  ERROR parsing SO: {e}"); continue

        try:
            mku_stock = parse_stock(files["stk_mku"])
            mks_stock = parse_stock(files["stk_mks"])
            if "stk_balian" in files:
                mks_stock = merge_balian(mks_stock, files["stk_balian"])
            print(f"  Stock MKU: {len(mku_stock)}, MKS: {len(mks_stock)}")
        except Exception as e:
            print(f"  ERROR parsing stock: {e}"); continue

        try:
            del_mku_rows = parse_delivery(files["del_mku"]) if "del_mku" in files else []
            del_mks_rows = parse_delivery(files["del_mks"]) if "del_mks" in files else []
            print(f"  Delivery MKU: {len(del_mku_rows)}, MKS: {len(del_mks_rows)}")
        except Exception as e:
            print(f"  ERROR parsing delivery: {e}"); continue

        try:
            targets_entry = parse_targets(pencapaian, date_str)
            t = targets_entry["targets"]
            print(f"  FOOD: {t['FOOD']['achievement']:,.0f}/{t['FOOD']['target']:,.0f} | BEV: {t['BEVERAGE']['achievement']:,.0f}/{t['BEVERAGE']['target']:,.0f} | BAKERY: {t['BAKERY']['achievement']:,.0f}/{t['BAKERY']['target']:,.0f} | NES: {t['NESTLE']['achievement']:,.0f}/{t['NESTLE']['target']:,.0f}")
        except Exception as e:
            print(f"  WARNING: targets skipped ({e})")
            targets_entry = {"targets":{"FOOD":{"target":0,"achievement":0},"BEVERAGE":{"target":0,"achievement":0},"BAKERY":{"target":0,"achievement":0},"NESTLE":{"target":0,"achievement":0}},"nestle_areas":[],"area_targets":[],"balian":[]}

        # Store so_summary for every date (compressed)
        m["so_summary"][date_str] = compress_so(so_rows)
        update_orders(date_str, so_rows)

        # Always overwrite targets so re-uploads of pencapaian take effect
        m["targets_by_date"][date_str] = targets_entry

        if is_latest:
            # Latest date: keep full data for live dashboard
            stk = compress_stock(mku_stock, mks_stock)
            stk["MKU_full"] = mku_stock
            stk["MKS_full"] = mks_stock
            m["stock_by_date"][date_str] = stk

            dl = compress_del(del_mku_rows, del_mks_rows)
            dl["lost"] = day_lost(raw, so_rows, del_mku_rows, del_mks_rows, mku_stock, mks_stock)
            dl["mku_full"] = del_mku_rows
            dl["mks_full"] = del_mks_rows
            m["delivery_by_date"][date_str] = dl

            # Update top-level latest SO rows
            raw["latest"] = date_str
            raw["so"] = so_rows
        else:
            # Historical date: compress only
            m["stock_by_date"][date_str] = compress_stock(mku_stock, mks_stock)
            dl = compress_del(del_mku_rows, del_mks_rows)
            dl["lost"] = day_lost(raw, so_rows, del_mku_rows, del_mks_rows, mku_stock, mks_stock)
            m["delivery_by_date"][date_str] = dl

        if date_str not in m["dates"]:
            m["dates"] = sorted(m["dates"] + [date_str])

        # Date fully processed — remove its source files so stale leftovers
        # can't get misattributed to the wrong month on a future run. The
        # sales app (mku-sales-app-v2) reads del_mku/del_mks straight from
        # uploads/ on demand, so instead of deleting those two we move them
        # into uploads/archive/ — out of this function's own glob (still
        # can't be misattributed on a future run) but still reachable by
        # the sales app's proxy.
        ARCHIVE_DIR.mkdir(exist_ok=True)
        for role in ("so", "stk_mku", "stk_mks", "stk_balian"):
            fp = files.get(role)
            if fp and fp.exists():
                try:
                    fp.unlink()
                    print(f"  Deleted {fp.name}")
                except OSError as e:
                    print(f"  WARNING: could not delete {fp.name}: {e}")
        for role in ("del_mku", "del_mks"):
            if role in files: archive(files[role])

    # Daily single-day runs each mark their own day "latest" when processed and
    # embed its full stock/delivery snapshot (~500KB/day). Once a newer day
    # supersedes it nothing goes back to trim the old one, so data.js grows
    # unboundedly. Strip full snapshots from every date except the true latest.
    true_latest = raw["latest"]
    for mo in raw["months"].values():
        for ds, entry in mo.get("stock_by_date", {}).items():
            if ds != true_latest:
                entry.pop("MKU_full", None)
                entry.pop("MKS_full", None)
        for ds, entry in mo.get("delivery_by_date", {}).items():
            if ds != true_latest:
                entry.pop("mku_full", None)
                entry.pop("mks_full", None)

    # Write data.js
    raw["off_days"] = sorted(OFF_DAYS)
    DATA_JS.parent.mkdir(parents=True, exist_ok=True)
    output = "const RAW = " + json.dumps(raw, ensure_ascii=False, separators=(",",":")) + ";"
    DATA_JS.write_text(output, encoding="utf-8")
    print(f"\n✓ data.js written ({DATA_JS.stat().st_size/1024:.1f} KB)")
    print(f"  Months: {list(raw['months'].keys())}")
    for mk, mo in raw["months"].items():
        print(f"  {mk}: {mo['dates']}")

    # Write data_sales.js (latest day only)
    latest = raw["latest"]
    lm = raw["months"][latest[:7]]
    latest_tgt = lm["targets_by_date"].get(latest, {})
    latest_stk = lm["stock_by_date"].get(latest, {})
    cats = stock_categories()
    for item in latest_stk.get("MKU_full", []) + latest_stk.get("MKS_full", []):
        if item["code"] in cats: item["cat"] = cats[item["code"]]
    sales_raw = {"latest":latest,"month":lm["label"],
        "targets_by_date":{latest: latest_tgt},
        "stock_by_date":{latest:{"MKU_full":latest_stk.get("MKU_full",[]),
            "MKS_full":latest_stk.get("MKS_full",[]),"summary":latest_stk.get("summary",{})}},
        "so":raw["so"]}
    DATA_SALES_JS.write_text("const RAW = "+json.dumps(sales_raw,ensure_ascii=False,separators=(",",":"))+";",encoding="utf-8")
    print(f"✓ data_sales.js written ({DATA_SALES_JS.stat().st_size/1024:.1f} KB)")
    print(f"\nPipeline complete. Latest: {raw['latest']} ✓")

if __name__ == "__main__":
    backfill_orders() if "--backfill-orders" in sys.argv else slim_stock() if "--slim-stock" in sys.argv else backfill_lost() if "--backfill-lost" in sys.argv else main()
