#!/usr/bin/env python3
"""
BUIDL ownership concentration, read straight from Ethereum.

Question: Is ownership of tokenised cash funds becoming more widespread,
or is it still just as concentrated?
Scope:    BlackRock USD Institutional Digital Liquidity Fund (BUIDL),
          original share class only, Ethereum mainnet only.
Metric:   Share of total supply held by the 10 largest addresses, per month.
          Number of addresses with a positive balance is shown for context.

Data source: an Ethereum JSON-RPC node (eth_getLogs, eth_getBlockByNumber,
eth_call, eth_getCode). Nothing is taken from a website table.

Usage:
    pip install -r requirements.txt
    export ETH_RPC_URL=https://your-node   # optional; a public node is the default
    python fetch_and_compute.py            # fetch (resumable) + compute + chart
    python fetch_and_compute.py --no-fetch # recompute from the cached logs only
"""
import argparse
import csv
import json
import os
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone

import requests

# --------------------------------------------------------------------------
# Constants (each one has a source; see README)
# --------------------------------------------------------------------------
# Default: Cloudflare's public Ethereum node. Tested 27 Dec 2026: serves full log
# history without a key, but caps eth_getLogs at 800 blocks per request. Several
# other public nodes refuse old logs (pruned history / archive needs a key).
RPC_URL = os.environ.get("ETH_RPC_URL", "https://cloudflare-eth.com")
MAX_RANGE = int(os.environ.get("MAX_RANGE", "800"))   # blocks per eth_getLogs call
WORKERS = int(os.environ.get("WORKERS", "2"))         # parallel requests (public nodes rate-limit)

# BUIDL, original class, Ethereum. Source: BlackRock multi-chain announcement
# (Ethereum token address) and CoinDesk asset page (6 decimals).
TOKEN = "0x7712c34205737192402172409a8f7ccef8aa2aec"
DECIMALS = 6

# keccak256("Transfer(address,address,uint256)"), the standard ERC-20 event.
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
ZERO = "0x0000000000000000000000000000000000000000"

# Where the log scan starts: the token's creation block. Source: Etherscan
# (creator "Securitize: Deployer", tx 0xe97ab240...ff27), checked on-chain with
# eth_getTransactionReceipt: that tx in block 19,343,293 emits the token's first
# events through a factory contract. Override with START_BLOCK=<n>.
CREATION_BLOCK = 19_343_293

TOP_N = 10
DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
DOCS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "docs")
CONTENT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "content")  # hand-written text
TRANSFERS_CSV = os.path.join(DATA_DIR, "transfers.csv")
STATE_JSON = os.path.join(DATA_DIR, "fetch_state.json")
MONTHLY_CSV = os.path.join(DATA_DIR, "monthly.csv")
TOP_CSV = os.path.join(DATA_DIR, "top10_latest.csv")
CHECKS_JSON = os.path.join(DATA_DIR, "checks.json")


# --------------------------------------------------------------------------
# JSON-RPC helpers
# --------------------------------------------------------------------------
_session = requests.Session()
_req_id = 0


class RpcError(Exception):
    pass


FATAL_HINTS = ("archive", "pruned", "api key", "apikey", "unauthorized", "personal token")


def is_fatal(err):
    """Errors that a smaller block range will not fix: the node lacks history or needs a key."""
    return any(h in str(err).lower() for h in FATAL_HINTS)


def rpc(method, params, retries=15):
    """One JSON-RPC call with retry and backoff on network errors / rate limits."""
    global _req_id
    for attempt in range(retries):
        _req_id += 1
        try:
            r = _session.post(
                RPC_URL,
                json={"jsonrpc": "2.0", "id": _req_id, "method": method, "params": params},
                timeout=60,
            )
            if r.status_code == 429 or r.status_code >= 500:
                raise requests.HTTPError(f"HTTP {r.status_code}")
            body = r.json()
        except (requests.RequestException, ValueError) as e:
            wait = 2 ** attempt
            print(f"  network/rate-limit error ({e}); retrying in {wait}s", file=sys.stderr)
            time.sleep(wait)
            continue
        if "error" in body:
            # Node-side errors (e.g. "too many results") are passed up so the
            # caller can shrink the block range instead of retrying blindly.
            raise RpcError(body["error"])
        return body["result"]
    raise RuntimeError(f"{method} failed after {retries} attempts")


def block_number():
    return int(rpc("eth_blockNumber", []), 16)


_ts_cache = {}


def block_timestamp(n):
    if n not in _ts_cache:
        blk = rpc("eth_getBlockByNumber", [hex(n), False])
        _ts_cache[n] = int(blk["timestamp"], 16)
    return _ts_cache[n]


def last_block_before(ts, lo, hi):
    """Largest block number in [lo, hi] whose timestamp is < ts (binary search)."""
    if block_timestamp(lo) >= ts:
        return lo - 1
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if block_timestamp(mid) < ts:
            lo = mid
        else:
            hi = mid - 1
    return lo


def total_supply(block):
    # totalSupply() selector = 0x18160ddd
    res = rpc("eth_call", [{"to": TOKEN, "data": "0x18160ddd"}, hex(block)])
    return int(res, 16)


def is_contract(addr):
    code = rpc("eth_getCode", [addr, "latest"])
    return code not in ("0x", "0x0", None)


# --------------------------------------------------------------------------
# Step 1: fetch Transfer logs (chunked, resumable, cached to CSV)
# --------------------------------------------------------------------------
def load_state():
    if os.path.exists(STATE_JSON) and os.path.getsize(STATE_JSON) > 0:
        with open(STATE_JSON) as f:
            return json.load(f)
    return None


def save_state(state):
    with open(STATE_JSON, "w") as f:
        json.dump(state, f, indent=2)


def fetch_logs():
    os.makedirs(DATA_DIR, exist_ok=True)
    state = load_state()

    if state is None:
        head = block_number()
        start = int(os.environ.get("START_BLOCK", CREATION_BLOCK))
        # Fix the end block now and read totalSupply there immediately: many
        # public nodes keep recent state only, so we read it before the long scan.
        end = head - 12  # a few blocks back, away from possible reorgs
        state = {
            "start_block": start,
            "end_block": end,
            "end_block_timestamp": block_timestamp(end),
            "total_supply_raw_at_end": str(total_supply(end)),
            "next_block": start,
            "rpc_url": RPC_URL,
        }
        save_state(state)
        with open(TRANSFERS_CSV, "w", newline="") as f:
            csv.writer(f).writerow(["block", "log_index", "tx_hash", "from", "to", "value_raw"])
        print(f"New scan: blocks {start:,} to {end:,}")
    else:
        print(f"Resuming scan at block {state['next_block']:,} (end {state['end_block']:,})")

    end = state["end_block"]
    from concurrent.futures import ThreadPoolExecutor

    def get_range(frm, to):
        """Logs for [frm, to]; splits the range in two if the node refuses it."""
        try:
            return rpc("eth_getLogs", [{
                "address": TOKEN,
                "topics": [TRANSFER_TOPIC],
                "fromBlock": hex(frm),
                "toBlock": hex(to),
            }])
        except RpcError as e:
            if is_fatal(e) or frm == to:
                raise SystemExit(f"\nThe node cannot serve these logs: {e}\n"
                                 "Set ETH_RPC_URL to a node with full history (see README).")
            mid = (frm + to) // 2
            return get_range(frm, mid) + get_range(mid + 1, to)

    frm = state["next_block"]
    batch = MAX_RANGE * WORKERS * 10          # blocks handled per checkpoint
    with open(TRANSFERS_CSV, "a", newline="") as f, ThreadPoolExecutor(WORKERS) as pool:
        w = csv.writer(f)
        while frm <= end:
            hi = min(frm + batch - 1, end)
            windows = [(a, min(a + MAX_RANGE - 1, hi)) for a in range(frm, hi + 1, MAX_RANGE)]
            n = 0
            for logs in pool.map(lambda r: get_range(*r), windows):   # results come back in order
                for lg in logs:
                    if lg.get("removed"):
                        continue
                    w.writerow([
                        int(lg["blockNumber"], 16),
                        int(lg["logIndex"], 16),
                        lg["transactionHash"],
                        "0x" + lg["topics"][1][-40:],
                        "0x" + lg["topics"][2][-40:],
                        int(lg["data"], 16),
                    ])
                    n += 1
            f.flush()
            frm = hi + 1
            state["next_block"] = frm
            save_state(state)
            pct = 100 * (frm - state["start_block"]) / max(1, end - state["start_block"] + 1)
            print(f"  up to block {hi:,} ({pct:5.1f}%), {n} logs in this batch", flush=True)
    print("Fetch complete.")
    return state


# --------------------------------------------------------------------------
# Step 2: rebuild balances month by month
# --------------------------------------------------------------------------
def read_transfers():
    rows = []
    with open(TRANSFERS_CSV, newline="") as f:
        for r in csv.DictReader(f):
            rows.append((int(r["block"]), int(r["log_index"]), r["from"], r["to"], int(r["value_raw"])))
    rows.sort(key=lambda x: (x[0], x[1]))
    # Drop exact duplicates (possible if a chunk was written twice on resume).
    dedup, seen = [], set()
    for r in rows:
        key = (r[0], r[1])
        if key not in seen:
            seen.add(key)
            dedup.append(r)
    return dedup


def month_ends(first_ts, last_ts):
    """First instant of each month after first_ts, up to last_ts."""
    d = datetime.fromtimestamp(first_ts, tz=timezone.utc)
    y, m = d.year, d.month
    out = []
    while True:
        m += 1
        if m == 13:
            y, m = y + 1, 1
        boundary = datetime(y, m, 1, tzinfo=timezone.utc)
        if boundary.timestamp() > last_ts:
            break
        out.append(boundary)
    return out


def snapshot(balances):
    pos = sorted((b for b in balances.values() if b > 0), reverse=True)
    total = sum(pos)
    top = sum(pos[:TOP_N])
    return {
        "holders": len(pos),
        "supply": total / 10**DECIMALS,
        "top10_share": (top / total) if total else None,
    }


def compute(state):
    transfers = read_transfers()
    if not transfers:
        sys.exit("No transfers cached. Run without --no-fetch first.")
    first_block = transfers[0][0]
    end_block = state["end_block"]
    first_ts = block_timestamp(first_block)
    end_ts = state["end_block_timestamp"]
    print(f"{len(transfers):,} transfers; first at block {first_block:,} "
          f"({datetime.fromtimestamp(first_ts, tz=timezone.utc):%Y-%m-%d})")

    # Snapshot points: the last block before each month boundary, plus the end block.
    points = []
    lo = first_block
    for boundary in month_ends(first_ts, end_ts):
        blk = last_block_before(int(boundary.timestamp()), lo, end_block)
        # label = the month that just ended
        prev = datetime(boundary.year - (boundary.month == 1), (boundary.month - 2) % 12 + 1, 1)
        points.append((prev.strftime("%Y-%m"), blk))
        lo = blk
    points.append((datetime.fromtimestamp(end_ts, tz=timezone.utc).strftime("%Y-%m-%d") + " (latest)", end_block))

    balances = defaultdict(int)
    i = 0
    monthly = []
    for label, blk in points:
        while i < len(transfers) and transfers[i][0] <= blk:
            _, _, frm, to, val = transfers[i]
            if frm != ZERO:
                balances[frm] -= val
            if to != ZERO:
                balances[to] += val
            i += 1
        s = snapshot(balances)
        s.update({"period": label, "block": blk})
        monthly.append(s)
        share = f"{s['top10_share']:.1%}" if s["top10_share"] is not None else "n/a"
        print(f"  {label:>22}  block {blk:>11,}  holders {s['holders']:>5}  top-10 {share}")

    # ---- Checks -------------------------------------------------------------
    negatives = {a: b for a, b in balances.items() if b < 0}
    rebuilt = sum(b for b in balances.values() if b > 0)
    onchain = int(state["total_supply_raw_at_end"])
    checks = {
        "end_block": end_block,
        "rebuilt_supply": rebuilt / 10**DECIMALS,
        "onchain_totalSupply": onchain / 10**DECIMALS,
        "difference": (rebuilt - onchain) / 10**DECIMALS,
        "supply_check_passed": rebuilt == onchain,
        "negative_balances": len(negatives),
        "transfers_used": len(transfers),
    }
    print("\nCHECK totalSupply():", "PASS" if checks["supply_check_passed"] else "FAIL",
          f"(rebuilt {checks['rebuilt_supply']:,.2f} vs on-chain {checks['onchain_totalSupply']:,.2f})")
    if negatives:
        print(f"CHECK negative balances: FAIL ({len(negatives)} addresses) - logs are missing "
              "or the token moved balances without a Transfer event")

    # ---- Top 10 at the end block, labelled contract vs wallet ---------------
    top = sorted(((a, b) for a, b in balances.items() if b > 0), key=lambda x: -x[1])[:TOP_N]
    top_rows = []
    for rank, (addr, bal) in enumerate(top, 1):
        top_rows.append({
            "rank": rank,
            "address": addr,
            "balance": bal / 10**DECIMALS,
            "share": bal / rebuilt,
            "type": "contract" if is_contract(addr) else "wallet (EOA)",
            "label": "-",  # none of the top 10 had an Etherscan label on 2026-12-27 (Gerard's check)
        })
    return monthly, top_rows, checks


# --------------------------------------------------------------------------
# Step 3: write CSVs and the HTML dashboard
# --------------------------------------------------------------------------
def write_outputs(monthly, top_rows, checks):
    import pandas as pd
    import plotly.graph_objects as go
    from plotly.subplots import make_subplots

    os.makedirs(DOCS_DIR, exist_ok=True)
    mdf = pd.DataFrame(monthly)[["period", "block", "holders", "supply", "top10_share"]]
    mdf.to_csv(MONTHLY_CSV, index=False)
    tdf = pd.DataFrame(top_rows)
    tdf.to_csv(TOP_CSV, index=False)
    with open(CHECKS_JSON, "w") as f:
        json.dump(checks, f, indent=2)

    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_trace(go.Scatter(x=mdf["period"], y=mdf["top10_share"] * 100, mode="lines+markers",
                             name="Top-10 share of supply (%)"), secondary_y=False)
    fig.add_trace(go.Scatter(x=mdf["period"], y=mdf["holders"], mode="lines+markers",
                             name="Addresses holding BUIDL", line=dict(dash="dot")), secondary_y=True)
    fig.update_yaxes(title_text="Top-10 share (%)", range=[0, 100], secondary_y=False)
    fig.update_yaxes(title_text="Addresses with a balance", rangemode="tozero", secondary_y=True)
    fig.update_layout(title="BUIDL (original class, Ethereum): top-10 share and holder count, month-end",
                      hovermode="x unified", legend=dict(orientation="h", y=-0.2),
                      margin=dict(l=60, r=60, t=60, b=80))
    chart = fig.to_html(include_plotlyjs="cdn", full_html=False)

    top_html = tdf.assign(
        balance=tdf["balance"].map(lambda x: f"{x:,.0f}"),
        share=tdf["share"].map(lambda x: f"{x:.1%}"),
        address=tdf["address"].map(lambda a: f'<a href="https://etherscan.io/address/{a}">{a}</a>'),
    ).to_html(index=False, escape=False)

    # Hand-written text lives in content/ so that re-running the script does not erase it.
    def hand_written(name, fallback):
        path = os.path.join(CONTENT_DIR, name)
        if not os.path.exists(path):
            return fallback
        with open(path, encoding="utf-8") as f:
            return "".join(l for l in f if not l.startswith("<!--")).strip()

    conclusion = hand_written("conclusion.html",
                              "<p><i>TODO (Gerard): write the conclusion from the chart.</i></p>")
    labels_note = hand_written("labels_note.html", "")
    crosscheck = hand_written("crosscheck.html",
                              "<li>Cross-check: compare the top holders above by hand with Etherscan's "
                              "Holders tab. <i>TODO (Gerard): record the result.</i></li>")

    status = "passed" if checks["supply_check_passed"] else "FAILED"
    html = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Is BUIDL ownership spreading or still concentrated?</title>
<style>
body{{font-family:-apple-system,Segoe UI,Helvetica,Arial,sans-serif;max-width:980px;margin:2rem auto;padding:0 1rem;color:#222;line-height:1.5}}
table{{border-collapse:collapse;font-size:.9rem}} td,th{{border:1px solid #ddd;padding:.3rem .6rem;text-align:left}}
code{{background:#f3f3f3;padding:0 .25rem}} .note{{color:#555;font-size:.9rem}}
</style></head><body>
<h1>Is ownership of tokenised cash funds becoming more widespread, or is it still just as concentrated?</h1>
<p><b>Case:</b> BlackRock's BUIDL, original share class, on Ethereum
(<code>{TOKEN}</code>). <b>Metric:</b> share of total supply held by the 10 largest addresses at each month-end.</p>

{chart}

<h2>Conclusion</h2>
{conclusion}

<h2>Largest 10 addresses at block {checks['end_block']:,}</h2>
{top_html}
{labels_note}

<h2>Where the numbers come from and how they were checked</h2>
<ul>
<li>Every ERC-20 <code>Transfer</code> event of the token, read with <code>eth_getLogs</code> from an Ethereum node
({checks['transfers_used']:,} events). Balances are rebuilt by replaying them; mints come from and burns go to the zero address.</li>
<li>Month-end = the last block before 00:00 UTC on the 1st, found by binary search on block timestamps.</li>
<li><b>Supply check {status}:</b> rebuilt supply {checks['rebuilt_supply']:,.2f} vs on-chain <code>totalSupply()</code>
{checks['onchain_totalSupply']:,.2f} at block {checks['end_block']:,}. Negative balances found: {checks['negative_balances']}.</li>
{crosscheck}
</ul>
<p class="note">Caveats: addresses are not investors; Ethereum is only one of the chains BUIDL is issued on; the BUIDL-I class is excluded.
Generated {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC by <code>fetch_and_compute.py</code>.</p>
</body></html>"""
    with open(os.path.join(DOCS_DIR, "index.html"), "w", encoding="utf-8") as f:
        f.write(html)
    print(f"\nWrote {MONTHLY_CSV}, {TOP_CSV}, {CHECKS_JSON} and docs/index.html")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--no-fetch", action="store_true", help="recompute from cached logs only")
    args = ap.parse_args()
    print(f"RPC: {RPC_URL.rsplit('/', 1)[0]}/…")
    state = load_state() if args.no_fetch else fetch_logs()
    if state is None:
        sys.exit("No cached data. Run without --no-fetch first.")
    monthly, top_rows, checks = compute(state)
    write_outputs(monthly, top_rows, checks)


if __name__ == "__main__":
    main()
