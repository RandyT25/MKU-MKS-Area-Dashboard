#!/usr/bin/env python3
"""Jan-Dec target vs actual (before tax) -> RAW["monthly"] in docs/data.js."""
import json, re
from pathlib import Path
import openpyxl

CATS = ("FOOD", "BEVERAGE", "BAKERY", "NESTLE")

def _num(v):
    return v if isinstance(v, (int, float)) else 0

def _rows(path, sheet=None, **kw):
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    yield from (wb[sheet] if sheet else wb.worksheets[0]).iter_rows(values_only=True, **kw)
    wb.close()

def monthly(pencapaian_path, uploads_dir):
    year = re.search(r"20\d\d", Path(pencapaian_path).name).group()
    out = {f"{year}-{m:02d}": {c: {"target": 0, "achievement": 0} for c in CATS} for m in range(1, 13)}

    # Targets. The cap matters: an uncapped read of this sheet hangs.
    section, prev = None, None
    for r in _rows(pencapaian_path, "TARGETS", max_row=60, max_col=45):
        head, name = str(r[1] or "").strip().upper(), str(r[2] or "").strip()
        if head in ("AREA", "CHANNEL"):
            section, prev = head, None
        elif section == "AREA" and head and name:
            triples = [[_num(v) for v in r[3+3*m:6+3*m]] for m in range(12)]
            for m, t in enumerate(triples):
                # MT/RIJAL is a copy of the SRIASIH row for some months: count once
                if any(t) and prev and t == prev[m]:
                    continue
                for cat, v in zip(("FOOD", "BEVERAGE", "BAKERY"), t):
                    out[f"{year}-{m+1:02d}"][cat]["target"] += v
            prev = triples
        elif section == "CHANNEL" and head.startswith("NP"):
            for m in range(12):
                out[f"{year}-{m+1:02d}"]["NESTLE"]["target"] += _num(r[3+m])

    # Actuals from the yearly global sales export (the one with most rows)
    files = [f for f in Path(uploads_dir).glob("data*penjualan*global*.xlsx") if year in f.name]
    best = []
    for f in files:
        it = _rows(f)
        col = {str(h).strip(): i for i, h in enumerate(next(it))}
        rows, blank = [], 0
        for r in it:
            if not any(r):
                blank += 1
                if blank >= 50: break
                continue
            blank = 0
            rows.append([r[col[k]] for k in ("bulan", "Kategori Barang", "Sales", "DPP")])
        if len(rows) > len(best): best = rows
    if not best:
        raise ValueError(f"no global sales rows for {year}")
    for bulan, kat, sales, dpp in best:
        kat = str(kat or "").strip().upper()
        if kat == "BALIAN" or str(sales or "").strip().lower() in ("management bali", "sales retail") or not bulan:
            continue
        out[f"{year}-{int(bulan):02d}"][kat if kat in CATS else "FOOD"]["achievement"] += _num(dpp)

    for mo in out.values():
        for v in mo.values():
            v["target"], v["achievement"] = round(v["target"]), round(v["achievement"])
    return out

if __name__ == "__main__":
    root = Path(__file__).parent.parent
    data_js = root / "docs" / "data.js"
    text = data_js.read_text(encoding="utf-8")
    raw = json.loads(text[len("const RAW = "):text.rindex(";")])
    res = monthly(next((root / "uploads").glob("DATA*PENCAPAIAN*.xlsx")), root / "uploads")
    total = lambda mo, key: sum(v[key] for v in mo.values())
    bad = []
    for k, mo in res.items():
        t, a = total(mo, "target"), total(mo, "achievement")
        line = f"{k}  target {t:>15,}  actual {a:>15,}  {a/t*100 if t else 0:5.1f}%"
        if k in raw["months"]:
            tbd = raw["months"][k]["targets_by_date"]
            ref = tbd[max(tbd)]["targets"]
            rt, ra = total(ref, "target"), total(ref, "achievement")
            line += f"  | dt {t-rt:+,}  da {(a/ra-1)*100:+.2f}%"
            if abs(t - rt) > 10 or abs(a - ra) > 0.05 * ra: bad.append(k)
        print(line)
    assert not bad, f"mismatch vs targets_by_date: {bad}"
    raw["monthly"] = res
    data_js.write_text("const RAW = " + json.dumps(raw, ensure_ascii=False, separators=(",", ":")) + ";", encoding="utf-8")
    print("data.js written")
