"""Skaner: spadek >20% w 10 sesji + wolumen >=2x srednia 50 dni (interwal dzienny, 2 lata).
Lokalnie:  pip install yfinance pandas lxml requests   ->   python scanner.py
Tryb ponowienia (tylko spolki, ktore sie nie powiodly):  RETRY=1 python scanner.py
"""
import io, os, json, time, datetime as dt
import pandas as pd, yfinance as yf

DROP, WINDOW, VOL_MULT, MIN_REV = -0.20, 10, 2.0, 2_000_000_000
REV_BUDGET = int(os.environ.get('REV_BUDGET', 2400))  # sek. na sprawdzanie przychodow w jednym przebiegu

def universe():
    """S&P 500/400/600 (Wikipedia) + filtr przychodu > 2 mld USD. Zwraca (df, nieznane)."""
    import requests
    from concurrent.futures import ThreadPoolExecutor
    hdr = {'User-Agent': 'Mozilla/5.0'}
    rows = []
    for n in (500, 400, 600):
        r = requests.get(f'https://en.wikipedia.org/wiki/List_of_S%26P_{n}_companies', headers=hdr)
        r.raise_for_status()
        t = pd.read_html(io.StringIO(r.text))[0]
        rows.append(pd.DataFrame({'ticker': t.iloc[:, 0].astype(str),
                                  'description': t.iloc[:, 1].astype(str)}))
    df = pd.concat(rows).drop_duplicates('ticker')
    cache = json.load(open('revenue_cache.json')) if os.path.exists('revenue_cache.json') else {}
    t0 = time.time()
    def rev(t):
        if t in cache or time.time() - t0 > REV_BUDGET: return
        for k in range(3):
            try:
                info = yf.Ticker(t.replace('.', '-')).info
                if info: cache[t] = info.get('totalRevenue') or 0; return
            except Exception:
                pass
            time.sleep(3 * (k + 1))
    with ThreadPoolExecutor(3) as ex: list(ex.map(rev, df['ticker']))
    json.dump(cache, open('revenue_cache.json', 'w'))
    unknown = [t for t in df['ticker'] if t not in cache]
    return df[df['ticker'].map(cache).fillna(0) > MIN_REV], unknown

def scan(tickers, names):
    out, failed = [], []
    def run(batch):
        bad = []
        try:
            data = yf.download([t.replace('.', '-') for t in batch], period='2y',
                               interval='1d', group_by='ticker', auto_adjust=False,
                               progress=False, threads=False)
        except Exception:
            return list(batch)
        for t in batch:
            try:
                d = data[t.replace('.', '-')].dropna(subset=['Close', 'Volume'])
            except KeyError:
                bad.append(t); continue
            if d.empty: bad.append(t); continue
            if len(d) < 80: continue
            c, v = d['Close'], d['Volume']
            drop = c / c.shift(WINDOW) - 1
            ratio = v / v.rolling(50).mean().shift(1)
            last = None
            for day in d[(drop <= DROP) & (ratio >= VOL_MULT)].index:
                if last is not None and (day - last).days < 14: continue
                last = day
                p = d.index.get_loc(day)
                s = d.iloc[max(0, p-60):p+31]
                out.append(dict(
                    ticker=t, name=names.get(t, ''), date=str(day.date()),
                    drop_pct=round(float(drop[day])*100, 1),
                    vol_ratio=round(float(ratio[day]), 2),
                    close=round(float(c[day]), 2),
                    event_index=p - max(0, p-60),
                    dates=[str(x.date()) for x in s.index],
                    close_series=[round(float(x), 2) for x in s['Close']],
                    volume_series=[int(x) for x in s['Volume']]))
        return bad
    for i in range(0, len(tickers), 25):
        bad = run(tickers[i:i+25])
        if bad:                      # jedno ponowienie po przerwie (limity Yahoo)
            time.sleep(10); bad = run(bad)
        failed += bad
        print(f'{min(i+25, len(tickers))}/{len(tickers)}', flush=True)
        time.sleep(2)
    return out, failed

if __name__ == '__main__':
    u, unknown = universe()
    names = dict(zip(u['ticker'], u['description']))
    total = len(u) + len(unknown)
    events, todo = {}, u['ticker'].tolist()
    if os.environ.get('RETRY') == '1' and os.path.exists('results.json'):
        prev = json.load(open('results.json'))
        events = {(e['ticker'], e['date']): e for e in prev['events']}
        pf = set(prev.get('failed', []))
        todo = [t for t in todo if t in pf]
    print(f'Spolek: {total}, do przetworzenia: {len(todo)}')
    ev, failed = scan(todo, names)
    for e in ev: events[(e['ticker'], e['date'])] = e
    failed += unknown
    res = sorted(events.values(), key=lambda r: r['date'], reverse=True)
    pct = round(100 * (total - len(failed)) / total, 1) if total else 0
    json.dump(dict(generated=dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds'), count=len(res), total=total,
                   coverage_pct=pct, failed=failed, events=res),
              open('results.json', 'w'), ensure_ascii=False)
    print(f'Realizacja: {pct}% | zdarzen: {len(res)} | bledow: {len(failed)}')
