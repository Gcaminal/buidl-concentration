# Is BUIDL ownership spreading, or still concentrated?

**Question.** Is ownership of tokenised cash funds becoming more widespread, or is it still just as concentrated?

**Case.** BlackRock USD Institutional Digital Liquidity Fund (BUIDL), **original share class only**, **Ethereum only**.
Token contract: `0x7712c34205737192402172409a8F7ccef8aA2AEc` (6 decimals).

**Metric.** Share of total supply held by the 10 largest addresses at each month-end. The number of addresses holding a balance is shown for context.

**Dashboard.** https://gcaminal.github.io/buidl-concentration/ (GitHub Pages, built from `docs/index.html`)

## Where every number comes from

| Item | Source | How it was checked |
|---|---|---|
| Contract address | BlackRock's multi-chain announcement (Ethereum token address); CoinDesk asset page | Both sources agree; Etherscan labels it "BlackRock: BUIDL Token" |
| Decimals (6) | CoinDesk asset page | Matches the rebuilt supply against `totalSupply()` |
| Start block 19,343,293 | Etherscan creation tx `0xe97ab240…ff27` (creator "Securitize: Deployer") | `eth_getTransactionReceipt`: that tx emits the token's first events |
| Transfers | `eth_getLogs`, ERC-20 `Transfer` event, from an Ethereum node | Replayed balances must equal on-chain `totalSupply()` at the end block; no negative balances |
| Month-end blocks | `eth_getBlockByNumber` timestamps, binary search | Last block before 00:00 UTC on the 1st |
| Contract vs wallet | `eth_getCode` | — |
| Top holders | Rebuilt balances | Etherscan's Holders tab, 27 Dec 2026: 56 holders and the same top 10, in the same order and to the same percentages (cross-check only) |

Nothing is taken from a website table. Websites are used only to find the address and to cross-check.

## How to run

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
export ETH_RPC_URL=https://...    # an Ethereum node that serves full log history (see below)
python fetch_and_compute.py       # fetch (resumable) + compute + write docs/index.html
python fetch_and_compute.py --no-fetch   # recompute from data/transfers.csv only
```

`--no-fetch` skips downloading transfers, but it still asks the node for block timestamps (to find month-end blocks) and for contract code (contract vs wallet). `ETH_RPC_URL` must therefore be set for every run.

Settings (environment variables): `ETH_RPC_URL`, `MAX_RANGE` (blocks per `eth_getLogs`, default 800), `WORKERS` (parallel requests, default 2), `START_BLOCK`.

**Which node.** Many free public nodes no longer serve old logs ("pruned history", or "archive requests need a token"). The default, `https://cloudflare-eth.com`, served full history in testing on 27 Dec 2026 but caps requests at 800 blocks and rate-limits heavily, so a complete run (~9,200 requests) is slow. A free-tier key from a node provider is faster; raise `MAX_RANGE` to whatever that provider allows. The fetch is resumable: rerun the same command after an interruption.

## Outputs

- `data/transfers.csv`: every Transfer event (block, log index, tx, from, to, raw value)
- `data/monthly.csv`: month-end block, holder count, supply, top-10 share
- `data/top10_latest.csv`: the 10 largest addresses at the end block, contract or wallet
- `data/checks.json`: supply check and negative-balance check
- `docs/index.html`: the dashboard (generated; do not edit by hand)

Hand-written text is kept in `content/` and inserted into the dashboard each time the script runs: `conclusion.html`, `labels_note.html` (Etherscan labels) and `crosscheck.html` (the Etherscan cross-check). Edit those files, then run `python fetch_and_compute.py --no-fetch` (with `ETH_RPC_URL` set) to rebuild the page.

## Caveats

- Addresses are not investors. Large addresses may be protocols, other funds or custody wallets.
- Ethereum is one of several chains BUIDL is issued on; the BUIDL-I class is excluded.
- Dividends are paid as new tokens each month (mints). Their effect on the top-10 share was not measured separately.
- With only a few dozen holders, a top-10 share is high almost by construction; the trend matters more than the level.

## Conclusion

On the dashboard; the text is in `content/conclusion.html`.

Built with AI assistance (Claude); see the AI log submitted with the exercise.
