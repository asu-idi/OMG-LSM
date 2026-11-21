"""ServeGen m-large client shares (alibaba/ServeGen data/language/m-large, chunk-i = client i,
14-day mean req/s per client; data/servegen_mlarge_shares.csv, made by scripts/shares_table.py).
The shares are FIXED tenant weights for the whole run (the evaluation studies migration, not serving; the time series
is dropped as a simplification)."""
import csv


class Client:
    __slots__ = ("rank", "client_id", "mean_rate", "share")

    def __init__(self, rank, client_id, mean_rate, share):
        self.rank = rank
        self.client_id = client_id
        self.mean_rate = mean_rate
        self.share = share          # fraction of all requests, sums to 1 over the pool


def load_shares(path, top=None):
    rows = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            rows.append(Client(int(r["rank"]), int(r["client_id"]), float(r["mean_req_per_s"]),
                               float(r["share_pct"]) / 100.0))
    rows.sort(key=lambda c: c.rank)
    if top is not None:
        rows = rows[:top]
    tot = sum(c.share for c in rows)
    for c in rows:               # renormalize (the CSV is rounded to 3 decimals; a --top cut too)
        c.share = c.share / tot
    return rows
