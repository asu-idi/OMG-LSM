import sys, os, glob
root = sys.argv[1]; wl = sys.argv[2]
rates = {}
for f in glob.glob(os.path.join(root, f'{wl}__chunk-*-trace.csv')):
    cid = int(f.split('chunk-')[1].split('-')[0]); r = []
    for line in open(f):
        p = line.strip().split(',')
        if len(p) >= 2 and p[0]: r.append(float(p[1] or 0))
    rates[cid] = sum(r) / len(r)
tot = sum(rates.values()); order = sorted(rates, key=rates.get, reverse=True)
acc = 0
print('rank,client_id,mean_req_per_s,share_pct,cum_pct')
for i, c in enumerate(order, 1):
    acc += rates[c]; print(f'{i},{c},{rates[c]:.4f},{rates[c]/tot*100:.3f},{acc/tot*100:.2f}')
