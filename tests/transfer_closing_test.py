# «Передать закрытие»: kasa gerçekten devredilir (owner 2026-12-26: «Hasan'a bırakıp gitmek istiyorum, çıkmıyor»).
# Çalıştırma: rm -f /tmp/tc.db; PYTHONPATH=. DB_PATH=/tmp/tc.db BOT_TOKEN=123:abc python tests/transfer_closing_test.py
import json, asyncio, bot
from datetime import datetime, timedelta
from urllib.parse import unquote
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
class FB:
    async def send_message(self, *a, **k): return None
    def __getattr__(self, n):
        async def f(*a, **k): return None
        return f
def act(uid, p):
    ctx = bot._ShimContext(FB(), {}, uid=uid)
    asyncio.run(bot.handle_webapp_data(bot._ShimUpdate(FB(), uid, f'U{uid}', None, json.dumps(p)), ctx))
    return getattr(ctx, 'result', None) or {}
db = bot.get_db()
for i, n, b in ((1, 'C5', None), (2, 'Magic', None), (3, 'GC', 'global')):
    db.execute("INSERT OR REPLACE INTO branches (id,name,active,brand) VALUES (?,?,1,?)", (i, n, b))
for u, n, r in ((1, 'Owner', 'owner'), (9, 'Hasan', 'barista'), (10, 'Akmal', 'barista'), (11, 'Karina', 'barista'), (12, 'Moxir', 'barista')):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,branch_id,approved,authorized) VALUES (?,?,?,1,1,1)", (u, n, r))
db.commit()
now = datetime.now(bot.TZ).replace(tzinfo=None)
def op(uid, h, bid=1, role='barista'):
    st = now - timedelta(hours=h)
    i = db.execute("INSERT INTO shifts (user_id,hours,total,date,period,created_at,start_time,branch_id,shift_role) VALUES (?,0,0,?,?,?,?,?,?)",
                   (uid, st.strftime('%Y-%m-%d'), st.strftime('%Y-%m'), st.isoformat(), st.isoformat(), bid, role)).lastrowid
    db.commit(); return i
row = lambda i: db.execute("SELECT * FROM shifts WHERE id=?", (i,)).fetchone()
def pay(uid):
    P = {}
    for part in bot.build_hash_payload(db, uid, 'x').split('&'):
        k, _, v = part.partition('=')
        if k in ('close_peers', 'close_to', 'par_mate'): P[k] = json.loads(unquote(v))
    return P
drinks = {'ml300': 20, 'ml400': 10}
full = bot.calc_bonus(drinks, bot.get_prices(db))
so = op(1, 7); sh = op(9, 2); s10 = op(10, 2, 2); s12 = op(12, 3, 1, 'assistant')
P = pay(1)
check([x['n'] for x in P['close_peers']] == ['Hasan'], f"yalnız aynı şubede vardiyadaki barista ({P['close_peers']})")
check(P['par_mate'] == [] and P['close_to'] is None, 'devirden önce kasa bende')
for t, why in ((10, 'başka şube'), (11, 'vardiyada değil'), (12, 'asistan')):
    check(act(1, {'action': 'transfer_closing', 'target': t}).get('ok') is False, f'devredilemez: {why}')
check(act(1, {'action': 'transfer_closing', 'target': 9}).get('ok'), 'Hasan\'a devredildi')
P = pay(1)
check(P['par_mate'] == ['Hasan'] and P['close_to']['id'] == 9, 'ekranım artık yalnız saat')
check(pay(9)['par_mate'] == [], 'Hasan\'ın ekranı tam kapanış')
check(act(9, {'action': 'transfer_closing', 'target': 1}).get('ok') is False, 'devralan geri devredemez (iki taraf da boş kalmasın)')
act(1, {'action': 'transfer_closing', 'target': 0})
check(pay(1)['par_mate'] == [] and pay(1)['close_to'] is None, 'geri alındı')
act(1, {'action': 'transfer_closing', 'target': 9})
act(1, {'action': 'shift_end', 'drinks': {}, 'light': 1})
r = row(so)
check(r['end_time'] and r['par_light'] == 1 and r['hourly_pay'] > 0 and r['hours'] > 0, 'yalnız saatle kapandı, saatlik ücret tam')
check(row(sh)['end_time'] is None, 'Hasan\'ın vardiyası sürüyor')
check(act(9, {'action': 'transfer_closing', 'target': 1}).get('ok') is False, 'kasa artık Hasan\'da kalır')
act(9, {'action': 'shift_end', 'drinks': drinks})
h, o = row(sh), row(so)
check(h['end_time'] and h['bonus'] + (o['bonus'] or 0) in (full, full - 1) and h['bonus'] > 0, f"bardak bonusu toplamı aynı ({h['bonus']}+{o['bonus']}={full})")
# devralan önce kapatırsa: devreden normal (tam) kapanışa döner
a = op(10, 5); b = op(11, 1)
act(10, {'action': 'transfer_closing', 'target': 11})
act(11, {'action': 'shift_end', 'drinks': drinks})
check(row(b)['end_time'] and pay(10)['par_mate'] == [], 'devralan önce çıktıysa kapanış geri döner')
db.execute("UPDATE shifts SET end_time=start_time WHERE end_time IS NULL"); db.commit()
op(10, 5, 3); op(11, 5, 3)
check(pay(10)['close_peers'] == [], 'Global: kapanış zaten yalnız saat')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
