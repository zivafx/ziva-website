#!/usr/bin/env python3
"""Fortnightly Sessions-warehouse updater (GitHub Actions, every 2 weeks).

What it does:
  1. Reads the current *_IDX.js files from the warehouse Worker and finds,
     per symbol, how far the data goes (the earliest `to` across its 5 TFs).
  2. Downloads the missing Dukascopy TICK data with dukascopy-downloader
     (same package that built the original tick store; gentle settings:
     2 workers, 2 requests/second — a fortnightly run is never in a hurry,
     and Dukascopy must not be hammered).
  3. Builds new OHLC bars with the VERIFIED warehouse convention:
     BID-side ticks only, open=first bid, high=max, low=min, close=last,
     rounded to the symbol's decimals. Verified exact against the shipped
     warehouse on 2026-10-26 (XAUUSD M1/M5/M15/H1/D1) and 2026-11-23
     (GBPUSD overlap) — see verify-aggregation.py.
  4. Merges the new bars into the affected months only (the last partial
     month is re-split and re-uploaded; complete old months are untouched;
     D1 lives in a single "ALL" month). Rewrites *_IDX.js (v =
     "<last-bar-ts>:<byte-len>", b = byte length) and manifest.json.
  5. Uploads ONLY changed/new files to the Worker (PUT, authenticated).
     NEVER deletes anything — old data always stays.

Usage (local test):
  python3 fetch-new.py --dry-run
    Downloads nothing, uploads nothing; prints what WOULD change.
  python3 fetch-new.py [--from 2026-11-23] [--to 2026-12-05]
    Date overrides (UTC). Default: from = earliest IDX `to`, to = yesterday.

Env (Actions sets these from repo secrets):
  ZIVA_WAREHOUSE_URL           e.g. https://ziva-warehouse.syedmujtaba3000.workers.dev
  ZIVA_WAREHOUSE_SECRET_FILE   file holding the Worker upload secret
  ZIVA_TICK_DIR                working dir for the tick store (default: ./tick-data)
"""
import hashlib
import json
import os
import re
import sys
import time
import urllib.request
import urllib.error
from datetime import datetime, timedelta, timezone

SYMBOLS = ["AUDJPY", "AUDNZD", "AUDUSD", "CADJPY", "CHFJPY", "EURAUD",
           "EURCAD", "EURCHF", "EURGBP", "EURJPY", "EURNZD", "EURUSD",
           "GBPAUD", "GBPCAD", "GBPCHF", "GBPJPY", "GBPNZD", "GBPUSD",
           "NZDJPY", "NZDUSD", "USDCAD", "USDCHF", "USDJPY", "XAGUSD", "XAUUSD"]
TFS = {"M1": "1min", "M5": "5min", "M15": "15min", "H1": "1h", "D1": "1D"}
MAX_PART_BARS = 4900
BASE = os.environ.get("ZIVA_WAREHOUSE_URL", "").rstrip("/")
SECRET_FILE = os.environ.get("ZIVA_WAREHOUSE_SECRET_FILE", "")
TICK_DIR = os.environ.get("ZIVA_TICK_DIR", "./tick-data")
DRY_RUN = "--dry-run" in sys.argv


def log(*a):
    print(*a, flush=True)


def http_get(path):
    # Retry transient connection resets (same edge behaviour as upload.py).
    last_err = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(
                BASE + "/" + path, method="GET",
                headers={"User-Agent": "ziva-warehouse-fetcher/1.0"})
            with urllib.request.urlopen(req, timeout=120) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001 - retry, raise if it persists
            last_err = e
            if attempt < 2:
                time.sleep(2 * (attempt + 1))
    raise last_err


def http_put(path, data, ctype):
    secret = open(SECRET_FILE, "r", encoding="utf-8").read().strip()
    req = urllib.request.Request(
        BASE + "/" + path, data=data, method="PUT",
        headers={"Authorization": "Bearer " + secret,
                 "User-Agent": "ziva-warehouse-fetcher/1.0",
                 "Content-Type": ctype})
    # Retry transient connection resets; HTTP errors are not retried.
    last_err = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=300) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError:
            raise
        except Exception as e:  # noqa: BLE001 - retry, raise if it persists
            last_err = e
            if attempt < 2:
                time.sleep(2 * (attempt + 1))
    raise last_err


def parse_idx(text):
    return json.loads(re.search(r"=\s*(\{.*\});", text).group(1))


def parse_chunk(text):
    return json.loads(re.search(r"=\s*(\[\[.*\]\]);", text).group(1))


def chunk_js(key, bars):
    return ('window.BTCHUNK=window.BTCHUNK||{};window.BTCHUNK["' + key + '"]=' +
            json.dumps(bars, separators=(",", ":")) + ";").encode("utf-8")


def idx_js(key, idx):
    return ('window.BTIDX=window.BTIDX||{};window.BTIDX["' + key + '"]=' +
            json.dumps(idx, separators=(",", ":")) + ";").encode("utf-8")


def decimals_of(bars):
    """Decimals used by a symbol, from its existing bars (max 5)."""
    dec = 0
    for b in bars[:200]:
        for v in b[1:]:
            s = repr(float(v))
            if "." in s:
                dec = max(dec, min(5, len(s.split(".")[1].rstrip("0"))))
    return dec or 5


def aggregate_ticks(df, rule, dec):
    """BID ticks -> OHLC bars. df has UTC datetime 'time' + float 'bid'."""
    import pandas as pd
    s = df.set_index("time")["bid"]
    g = s.resample(rule)
    out = pd.DataFrame({"open": g.first(), "high": g.max(),
                        "low": g.min(), "close": g.last()}).dropna()
    out["ts"] = (out.index - pd.Timestamp("1970-01-01", tz="UTC")
                 ).total_seconds().astype("int64")
    return [[int(r.ts), round(float(r.open), dec), round(float(r.high), dec),
             round(float(r.low), dec), round(float(r.close), dec)]
            for r in out.itertuples()]


def split_parts(bars, prefix):
    """Split one month's bars into parts of <= MAX_PART_BARS."""
    parts = []
    for i in range(0, len(bars), MAX_PART_BARS):
        chunk = bars[i:i + MAX_PART_BARS]
        key = f"{prefix}_P{len(parts)}"
        parts.append((key, chunk))
    return parts


def rebuild_symbol(sym, df, idxs, from_month, put_later):
    """Merge new tick-derived bars into one symbol's 5 TF indexes.
    Returns {key: new_idx} for the TFs that changed. Only affected months
    are rebuilt; complete old months are left byte-identical."""
    changed = {}
    # decimals from the symbol's existing M1 bars (first month, first part)
    p0 = []
    try:
        first_idx = idxs[(sym, "M1")]
        first_part = first_idx["months"][0]["parts"][0]["f"]
        p0 = parse_chunk(http_get(first_part).decode("utf-8"))
    except Exception:  # noqa: BLE001
        p0 = [[0, 1.0, 1.0, 1.0, 1.0]]
    dec = decimals_of(p0)
    for tf, rule in TFS.items():
        key = f"{sym}_{tf}"
        idx = idxs.get((sym, tf))
        if idx is None:
            log(f"WARN: no IDX for {key}, skipping")
            continue
        new_bars = aggregate_ticks(df, rule, dec)
        if not new_bars:
            continue
        old_by_month = {mo["m"]: mo for mo in idx["months"]}
        # load existing bars of affected months
        merged = {}  # month -> {ts: bar}
        for m, mo in old_by_month.items():
            if tf == "D1" or m >= from_month:
                bars = []
                for p in mo["parts"]:
                    try:
                        bars.extend(parse_chunk(http_get(p["f"]).decode("utf-8")))
                    except Exception as e:  # noqa: BLE001
                        log(f"WARN: cannot read {p['f']}: {e}")
                merged[m] = {b[0]: b for b in bars}
        # merge new bars (only newer than the TF's recorded latest bar)
        have_max = idx["to"]
        for b in new_bars:
            if b[0] <= have_max:
                continue
            m = "ALL" if tf == "D1" else \
                datetime.fromtimestamp(b[0], tz=timezone.utc).strftime("%Y%m")
            merged.setdefault(m, {})[b[0]] = b
        # rebuild affected months
        all_months = []
        for mo in idx["months"]:
            m = mo["m"]
            if m not in merged:
                all_months.append(mo)  # untouched old month
                continue
            bars = sorted(merged[m].values())
            if not bars:
                continue
            prefix = f"{sym}_{tf}_{m}"
            parts = []
            for pkey, chunk in split_parts(bars, prefix):
                data = chunk_js(pkey, chunk)
                fname = pkey + ".js"
                parts.append({"f": fname, "n": len(chunk), "b": len(data),
                              "v": f"{chunk[-1][0]}:{len(data)}"})
                put_later(fname, data)
            all_months.append({"m": m, "from": bars[0][0], "to": bars[-1][0],
                               "n": len(bars), "parts": parts})
        # brand-new months (not in the old IDX at all)
        for m in sorted(set(merged) - set(old_by_month)):
            bars = sorted(merged[m].values())
            prefix = f"{sym}_{tf}_{m}"
            parts = []
            for pkey, chunk in split_parts(bars, prefix):
                data = chunk_js(pkey, chunk)
                fname = pkey + ".js"
                parts.append({"f": fname, "n": len(chunk), "b": len(data),
                              "v": f"{chunk[-1][0]}:{len(data)}"})
                put_later(fname, data)
            all_months.append({"m": m, "from": bars[0][0], "to": bars[-1][0],
                               "n": len(bars), "parts": parts})
        all_months.sort(key=lambda mo: mo["m"])
        all_bars = sum(mo["n"] for mo in all_months)
        new_idx = {"symbol": sym, "tf": tf,
                   "from": all_months[0]["from"], "to": all_months[-1]["to"],
                   "bars": all_bars, "months": all_months}
        put_later(key + "_IDX.js", idx_js(key, new_idx))
        changed[key] = new_idx
    return changed


def main():
    from_date = None
    to_date = None
    for a in sys.argv[1:]:
        if a.startswith("--from="):
            from_date = a.split("=", 1)[1]
        if a.startswith("--to="):
            to_date = a.split("=", 1)[1]
    if not BASE.startswith("https://"):
        sys.exit("set ZIVA_WAREHOUSE_URL")
    if not DRY_RUN and (not SECRET_FILE or not os.path.isfile(SECRET_FILE)):
        sys.exit("set ZIVA_WAREHOUSE_SECRET_FILE")

    yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    end_day = to_date or yesterday

    # --- 1. current state from the Worker -----------------------------------
    idxs = {}   # (sym, tf) -> idx dict
    for sym in SYMBOLS:
        for tf in TFS:
            try:
                idxs[(sym, tf)] = parse_idx(http_get(f"{sym}_{tf}_IDX.js").decode("utf-8"))
            except Exception as e:  # noqa: BLE001 - one bad index must not kill the run
                log(f"WARN: cannot read {sym}_{tf}_IDX.js: {e}")
    if not idxs:
        sys.exit("no IDX files readable from the Worker — aborting")
    log(f"read {len(idxs)} IDX files from {BASE}")

    # --- 2. tick range -------------------------------------------------------
    # Per symbol: from the earliest `to` across its TFs (covers the TF that
    # lags most, usually D1 whose last bar is the last complete day).
    ranges = {}
    for sym in SYMBOLS:
        tos = [idxs[(sym, tf)]["to"] for tf in TFS if (sym, tf) in idxs]
        if not tos:
            continue
        frm = datetime.fromtimestamp(min(tos), tz=timezone.utc).strftime("%Y-%m-%d")
        if from_date:
            frm = from_date
        if frm < end_day:
            ranges[sym] = (frm, end_day)
    if not ranges:
        log("nothing to fetch — all symbols already current")
        return
    log("fetch range:", {s: r for s, r in list(ranges.items())[:3]},
        f"... ({len(ranges)} symbols)")

    # --- 3. download ticks ---------------------------------------------------
    from dukascopy_downloader import Downloader
    dl = Downloader(TICK_DIR, workers=2, rate_limit=2.0, progress=False)
    up = {}
    for sym, (frm, to) in ranges.items():
        results = dl.download([sym], tf="tick", start=frm, end=to)
        for r in results:
            if r.errors:
                log(f"WARN {sym}: {r.errors[:3]}")
        import pandas as pd
        df = dl.load(sym, tf="tick", start=frm, end=to, side="BID")
        if df.empty:
            log(f"WARN {sym}: no ticks {frm}..{to}")
            continue
        df = df.sort_values("time").reset_index(drop=True)
        up[sym] = df[["time", "bid"]]
        log(f"{sym}: {len(df)} ticks {frm}..{to}")
    dl.close()
    if not up:
        sys.exit("no tick data downloaded — aborting")

    # --- 4. build + merge + upload ------------------------------------------
    uploads = {}   # filename -> bytes (only changed/new)
    changed_idx = {}

    def put_later(name, data):
        old = None
        try:
            old = http_get(name)
        except Exception:  # noqa: BLE001 - missing file = new file
            pass
        if old != data:
            uploads[name] = data

    for sym, df in up.items():
        from_month = ranges[sym][0][:7].replace("-", "")
        changed_idx.update(rebuild_symbol(sym, df, idxs, from_month, put_later))

    # manifest.json (same shape as the shipped one)
    if changed_idx:
        try:
            manifest = json.loads(http_get("manifest.json").decode("utf-8"))
        except Exception:  # noqa: BLE001
            manifest = {"generated": "", "symbols": {}}
        manifest["generated"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for key, ni in changed_idx.items():
            manifest.setdefault("symbols", {}).setdefault(ni["symbol"], {})[ni["tf"]] = ni
        put_later("manifest.json",
                  json.dumps(manifest, separators=(",", ":")).encode("utf-8"))

    log(f"files to upload: {len(uploads)} "
        f"({sum(len(d) for d in uploads.values())} bytes)")
    if DRY_RUN:
        for n in sorted(uploads)[:20]:
            log("  would upload:", n)
        if len(uploads) > 20:
            log(f"  ... and {len(uploads) - 20} more")
        return
    failed = []
    for name, data in sorted(uploads.items()):
        ctype = "application/json" if name == "manifest.json" else "application/javascript"
        try:
            res = http_put(name, data, ctype)
            if not res.get("ok"):
                failed.append((name, str(res)))
        except Exception as e:  # noqa: BLE001
            failed.append((name, f"{type(e).__name__}: {e}"))
    log(f"uploaded OK: {len(uploads) - len(failed)}  FAILED: {len(failed)}")
    for n, why in failed[:20]:
        log("  FAILED:", n, why)
    if failed:
        sys.exit(1)
    log("DONE — old files untouched, new data added alongside")


if __name__ == "__main__":
    main()
