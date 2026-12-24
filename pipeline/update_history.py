#!/usr/bin/env python3
"""
MKU & MKS — History Pipeline
Reads data_penjualan_global_[year].xlsx from uploads/
Generates docs/customers.js (newest year) and docs/customers-<year>.js (older years)
"""

import json
import re
import sys
from datetime import datetime
from pathlib import Path

try:
    import pandas as pd
except ImportError:
    print("ERROR: pandas not installed.")
    sys.exit(1)

REPO_ROOT     = Path(__file__).parent.parent
UPLOADS_DIR   = REPO_ROOT / "uploads"
CUSTOMERS_JS  = REPO_ROOT / "docs" / "customers.js"

MONTH_ORDER = ["January","February","March","April","May","June",
               "July","August","September","October","November","December"]

SALES_MAP = {
    "I MADE LUIH":"I Made Luih","I MADE LUIH (SANUR)":"I Made Luih",
    "I Made Luih (Sanur)":"I Made Luih","NN MADE LUIH":"I Made Luih",
    "NN Made Luih":"I Made Luih",
    "LANI":"Lani","LANI P":"Lani","Lani P":"Lani",
    "NI KETUT SRIASIH (GT)":"Sriasih (GT)","Ni Ketut Sriasih (GT)":"Sriasih (GT)",
    "NI KETUT SRIASIH (MT)":"Sriasih (MT)","Ni Ketut Sriasih (MT)":"Sriasih (MT)",
    "SRIASIH":"Sriasih (MT)",
    "PICROM STALYON":"Picrom","Picrom Stalyon":"Picrom","PICROM":"Picrom",
    "SALES RETAIL":"Sales Retail","JUNI":"Juni","MONICA":"Monica",
    "SUJANA":"Sujana","NN SUJANA":"Sujana","NN Sujana":"Sujana",
    "EKA":"Eka","TAUFIK":"Taufik","DEWI KRISTIANI":"Dewi Kristiani",
    "WIRA":"Wira","RIDWAN":"Ridwan","REDI":"Widi","WIDI":"Widi","GEK MAS":"Gek Mas",
    "NP1":"Ridwan","NP 1":"Ridwan","NP2":"Widi","NP 2":"Widi",
    "NP3":"Gek Mas","NP 3":"Gek Mas","NP4":"Gek Mas","NP5":"Gek Mas",
    "VACANT":"Ronald","Vacant":"Ronald",
    "KA":"KA","Management Bali":"Management Bali","MANAGEMENT BALI":"Management Bali",
}

def norm_sales(s):
    if not s or str(s).strip().lower() in ("","nan"): return "Unknown"
    return SALES_MAP.get(str(s).strip(), str(s).strip())

def fval(v):
    try: f=float(v); return 0.0 if f!=f else f
    except: return 0.0

MONTH_ABBR = {
    "jan":1,"feb":2,"mar":3,"apr":4,"mei":5,"may":5,"jun":6,"jui":7,"jul":7,
    "agu":8,"aug":8,"sep":9,"okt":10,"oct":10,"nov":11,"des":12,"dec":12,
}

def _end_month(f):
    # Filenames often encode their coverage as "<start>-<end>", e.g. "jan-jul 2026".
    # Only a tie-break after content (mtimes are unreliable: git checkout stamps
    # all uploads with the same timestamp).
    m = re.search(r"([a-zA-Z]{3})\s*-\s*([a-zA-Z]{3})", f.stem)
    if m:
        end = MONTH_ABBR.get(m.group(2).lower())
        if end:
            return end
    return None

def find_global_files():
    """{year: path}. Year comes from the filename; superseded files are only
    deleted among files of the same year."""
    files = (list(UPLOADS_DIR.glob("data_penjualan_global*.xlsx")) +
             list(UPLOADS_DIR.glob("data penjualan global*.xlsx")))
    if not files:
        print("ERROR: No 'data penjualan global*.xlsx' found in uploads/")
        sys.exit(1)
    by_year, rank = {}, {}
    # Validate every file before anything is written or deleted
    for cand in files:
        m = re.search(r"20\d\d", cand.name)
        if not m:
            print(f"ERROR: No year (20xx) in filename: {cand.name}")
            sys.exit(1)
        year = int(m.group())
        df = pd.read_excel(cand, header=0)
        df.columns = [c.strip() for c in df.columns]
        if "tahun" in df.columns:
            wrong = {str(v) for v in df["tahun"].dropna() if fval(v) != year}
            if wrong:
                print(f"ERROR: {cand.name} is named {year} but its 'tahun' column has {sorted(wrong)}")
                sys.exit(1)
        # Rank by content, not filename: latest month with rows, then row count
        last = max((MONTH_ORDER.index(x) + 1 for x in df["nama bulan"].astype(str).str.strip() if x in MONTH_ORDER), default=0)
        rank[cand] = (last, len(df), _end_month(cand) or 0, cand.stat().st_mtime)
        print(f"  Candidate: {cand.name} (year: {year}, latest month: {last}, rows: {len(df)})")
        by_year.setdefault(year, []).append(cand)

    found = {}
    for year, cands in by_year.items():
        f = max(cands, key=rank.get)
        print(f"Found {year}: {f.name}")
        # Delete superseded duplicates so a future stale mtime can't win again
        for other in cands:
            if other != f:
                other.unlink()
                print(f"  Deleted superseded {other.name}")
        found[year] = f
    return found

def build(path, year):
    print(f"Reading {path.name}...")
    df = pd.read_excel(path, header=0)
    df.columns = [c.strip() for c in df.columns]
    print(f"  {len(df)} rows loaded")

    # Normalize
    df["sales_norm"] = df["Sales"].apply(norm_sales)
    df["revenue"] = df["Grand Total"].apply(fval)
    df["qty"] = df["Qty"].apply(fval)
    df["month"] = df["nama bulan"].apply(lambda x: str(x).strip() if pd.notna(x) else "")
    df["cust_code"] = df["Kode_Cust"].apply(lambda x: str(x).strip() if pd.notna(x) else "")
    df["cust_name"] = df["Nama Cust"].apply(lambda x: str(x).strip() if pd.notna(x) else "")
    df["cust_group"] = df["Grup Cust"].apply(lambda x: str(x).strip() if pd.notna(x) else "")
    df["area"] = df["Nama_Wil"].apply(lambda x: str(x).strip() if pd.notna(x) else "")
    df["area_code"] = df["Kode_Wil"].apply(lambda x: str(x).strip() if pd.notna(x) else "")
    df["prod_code"] = df["Kode_Brg"].apply(lambda x: str(x).strip() if pd.notna(x) else "")
    df["prod_name"] = df["Nama Brg"].apply(lambda x: str(x).strip() if pd.notna(x) else "")
    df["category"] = df["Kategori Barang"].apply(lambda x: str(x).strip() if pd.notna(x) else "")
    df["division"] = df["Nama_Div"].apply(lambda x: str(x).strip() if pd.notna(x) else "")
    # Balian water actually sold: invoices only, no Deposit/Embalase bottles or crates.
    order_type = df["Tipe_Order"].apply(lambda x: str(x).strip().lower())
    df["is_balian"] = ((df["category"].str.upper() == "BALIAN") & (order_type == "invoice")
                       & ~df["prod_name"].str.contains("deposit|embalase", case=False))

    months_present = sorted([m for m in df["month"].unique() if m],
                            key=lambda x: MONTH_ORDER.index(x) if x in MONTH_ORDER else 99)

    # ── Feature 1 & 2: Customer profiles per rep ─────────────────────────────
    print("Building customer profiles...")
    by_rep = {}
    for rep, rep_df in df.groupby("sales_norm"):
        customers = {}
        for ccode, c_df in rep_df.groupby("cust_code"):
            if not ccode or ccode == "nan": continue
            monthly = {}
            for mon, m_df in c_df.groupby("month"):
                monthly[mon] = int(m_df["revenue"].sum())

            # Top products for this customer
            prod_agg = c_df.groupby(["prod_code","prod_name","month"]).agg(
                qty=("qty","sum"), value=("revenue","sum")
            ).reset_index()
            products = []
            for _, pr in prod_agg.iterrows():
                # Bottle/crate deposits and packaging are not products.
                if pr["value"] > 0 and not any(w in pr["prod_name"].lower() for w in ("deposit", "embalase")):
                    products.append({
                        "code": pr["prod_code"],
                        "name": pr["prod_name"],
                        "month": pr["month"],
                        "qty": round(pr["qty"],2),
                        "value": int(pr["value"])
                    })
            products.sort(key=lambda x: -x["value"])

            last_month = max((m for m in monthly if monthly[m]>0),
                           key=lambda x: MONTH_ORDER.index(x) if x in MONTH_ORDER else 0,
                           default="")

            # Uncapped (unlike "products"), so no Balian buyer drops out of the V2 Balian report.
            balian = c_df[c_df["is_balian"]].groupby(["prod_code","prod_name","month"]).agg(
                qty=("qty","sum"), value=("revenue","sum")
            ).reset_index()

            customers[ccode] = {
                "name": c_df["cust_name"].iloc[0],
                "group": c_df["cust_group"].iloc[0],
                "area": c_df["area"].iloc[0],
                "area_code": c_df["area_code"].iloc[0],
                "division": c_df["division"].iloc[0],
                "total": int(c_df["revenue"].sum()),
                "last_month": last_month,
                "monthly": monthly,
                "products": products[:50],  # top 50 products
                "balian": [
                    {"code": r["prod_code"], "name": r["prod_name"], "month": r["month"],
                     "qty": round(r["qty"],2), "value": int(r["value"])}
                    for _, r in balian.iterrows() if r["value"] > 0
                ],
            }

        # Sort customers by total spend
        sorted_custs = dict(sorted(customers.items(), key=lambda x: -x[1]["total"]))
        by_rep[rep] = {"customers": sorted_custs}

    # ── Feature 3: Area performance ───────────────────────────────────────────
    print("Building area performance...")
    areas = {}
    for (acode, aname), a_df in df.groupby(["area_code","area"]):
        monthly = {}
        for mon, m_df in a_df.groupby("month"):
            monthly[mon] = int(m_df["revenue"].sum())
        areas[acode] = {
            "name": aname,
            "total": int(a_df["revenue"].sum()),
            "monthly": monthly,
            "division": a_df["division"].iloc[0] if len(a_df) else "",
        }

    # ── Feature 4: Product performance ───────────────────────────────────────
    print("Building product performance...")
    prod_agg = df.groupby(["prod_code","prod_name","category"]).agg(
        total_qty=("qty","sum"),
        total_value=("revenue","sum")
    ).reset_index()
    prod_monthly = df.groupby(["prod_code","month"])["revenue"].sum().reset_index()
    pm_dict = {}
    for _, r in prod_monthly.iterrows():
        pm_dict.setdefault(r["prod_code"], {})[r["month"]] = int(r["revenue"])

    products = []
    for _, r in prod_agg.iterrows():
        if r["total_value"] > 0:
            products.append({
                "code": r["prod_code"],
                "name": r["prod_name"],
                "category": r["category"],
                "total_qty": round(r["total_qty"],2),
                "total_value": int(r["total_value"]),
                "monthly": pm_dict.get(r["prod_code"],{}),
            })
    products.sort(key=lambda x: -x["total_value"])

    # ── Feature 5: Customer segment breakdown ─────────────────────────────────
    print("Building segment breakdown...")
    segments = {}
    for seg, s_df in df.groupby("cust_group"):
        monthly = {}
        for mon, m_df in s_df.groupby("month"):
            monthly[mon] = int(m_df["revenue"].sum())
        # Top customers in segment
        top_custs = s_df.groupby(["cust_code","cust_name"])["revenue"].sum().reset_index()
        top_custs = top_custs.sort_values("revenue", ascending=False).head(10)
        segments[seg] = {
            "total": int(s_df["revenue"].sum()),
            "cust_count": s_df["cust_code"].nunique(),
            "monthly": monthly,
            "top_customers": [
                {"code":r["cust_code"],"name":r["cust_name"],"value":int(r["revenue"])}
                for _,r in top_custs.iterrows()
            ]
        }

    # ── Feature 6: Month-on-month overall ────────────────────────────────────
    print("Building monthly trends...")
    monthly_total = {}
    for mon, m_df in df.groupby("month"):
        monthly_total[mon] = {
            "total": int(m_df["revenue"].sum()),
            "orders": int(m_df["cust_code"].count()),
            "customers": int(m_df["cust_code"].nunique()),
            "by_division": {
                div: int(d_df["revenue"].sum())
                for div, d_df in m_df.groupby("division")
            }
        }

    # Monthly by rep
    monthly_by_rep = {}
    for rep, rep_df in df.groupby("sales_norm"):
        monthly_by_rep[rep] = {}
        for mon, m_df in rep_df.groupby("month"):
            monthly_by_rep[rep][mon] = int(m_df["revenue"].sum())

    # ── Assemble ──────────────────────────────────────────────────────────────
    output = {
        "generated": datetime.today().strftime("%Y-%m-%d"),
        "year": year,
        "months": months_present,
        "by_rep": by_rep,
        "areas": areas,
        "products": products[:200],  # top 200 products
        "segments": segments,
        "monthly_total": monthly_total,
        "monthly_by_rep": monthly_by_rep,
    }
    return output

def main():
    print("="*60)
    print("MKU & MKS — History Pipeline")
    print("="*60)

    files = find_global_files()
    years = sorted(files, reverse=True)
    CUSTOMERS_JS.parent.mkdir(parents=True, exist_ok=True)
    for year in years:
        output = build(files[year], year)
        out_path = CUSTOMERS_JS
        if year == years[0]:
            output["years"] = years
        else:
            out_path = CUSTOMERS_JS.with_name(f"customers-{year}.js")
        out_str = "var CUSTOMERS = " + json.dumps(output, ensure_ascii=False, separators=(",",":")) + ";"
        out_path.write_text(out_str, encoding="utf-8")
        size_kb = out_path.stat().st_size / 1024
        print(f"\n✓ {out_path.name} written ({size_kb:.1f} KB)")
        print(f"  Reps: {len(output['by_rep'])}")
        print(f"  Areas: {len(output['areas'])}")
        print(f"  Products: {len(output['products'])}")
        print(f"  Segments: {len(output['segments'])}")
        print(f"  Months: {output['months']}")
    print("\nHistory pipeline complete. ✓")

if __name__ == "__main__":
    main()
