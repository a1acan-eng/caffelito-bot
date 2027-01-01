# «История»dan silme: ceza, elle düzeltme, geçen aydan devreden borç (owner 2027-01-02, Moxir −336.000).
# Çalıştırma: rm -f /tmp/df.db; PYTHONPATH=. DB_PATH=/tmp/df.db BOT_TOKEN=123:abc python tests/debt_forgive_test.py
import json, asyncio, bot
from datetime import datetime, timedelta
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
db.execute("INSERT OR REPLACE INTO branches (id,name,active) VALUES (1,'C5',1)")
cur = bot.current_period(); y, m = int(cur[:4]), int(cur[5:]); prev = f'{y-1}-12' if m == 1 else f'{y}-{m-1:02d}'
for u, n, r in ((1, 'Owner', 'owner'), (12, 'Moxir', 'barista'), (13, 'Karina', 'barista')):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,branch_id,approved,authorized) VALUES (?,?,?,1,1,1)", (u, n, r))
def fine(u, a, per):
    i = db.execute("INSERT INTO fines (user_id,amount,reason,type,period,added_by,added_by_name,created_at) VALUES (?,?,'x','m',?,1,'O',?)", (u, a, per, per + '-28T10:00:00')).lastrowid
    db.commit(); return i
net = lambda u, p: int(bot.calc_summary(db, u, p)['net'])
hist = lambda u, p=cur: act(1, {'action': 'staff_history', 'target': u, 'period': p})['items']
fine(12, 336000, prev); bot.carry_debt(db, 12, cur)
check(net(12, cur) == -336000 and net(12, prev) == 0, 'geçen ayın borcu bu aya devretti')
it = [x for x in hist(12) if x['k'] == 'adj'][0]
check(it['dk'] == 'adjustment' and it['t'] == 'Долг с прошлого месяца' and 'perenos' not in it['s'], f"silinebilir ve anlaşılır ({it})")
check(act(12, {'action': 'delete_record', 'kind': 'adjustment', 'id': it['id']}).get('ok') is False and net(12, cur) == -336000, 'çalışan silemez')
check(act(1, {'action': 'delete_record', 'kind': 'adjustment', 'id': it['id']}).get('ok') and net(12, cur) == 0, 'owner sildi → borç 0')
bot.carry_debt(db, 12, cur)
check(net(12, cur) == 0 and net(12, prev) == 0, 'borç yeniden yazılmıyor')
pos = db.execute("SELECT id FROM adjustments WHERE user_id=12 AND amount>0").fetchone()['id']
check(act(1, {'action': 'delete_record', 'kind': 'adjustment', 'id': pos}).get('ok') is False, 'eski aydaki eşi silinemez')
check(all(not x['dk'] for x in hist(12, prev) if x['k'] == 'adj'), 'eşinde çöp kutusu yok')
# geçen ayın cezası silinince devreden borç da azalır
a = fine(13, 100000, prev); b = fine(13, 50000, prev); bot.carry_debt(db, 13, cur)
check(net(13, cur) == -150000, 'iki ceza devretti')
act(1, {'action': 'delete_record', 'kind': 'fine', 'id': a})
check(net(13, cur) == -50000 and net(13, prev) == 0, 'biri silindi → borç o kadar azaldı')
act(1, {'action': 'delete_record', 'kind': 'fine', 'id': b})
check(net(13, cur) == 0 and net(13, prev) == 0, 'ikisi de silindi → borç yok')
# önce borç affedildi, sonra o borcun cezası iptal edildi → para iki kez verilmez
e = fine(1, 1, cur); db.execute("DELETE FROM fines WHERE id=?", (e,))
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,branch_id,approved,authorized) VALUES (14,'Akmal','barista',1,1,1)")
e = fine(14, 80000, prev); bot.carry_debt(db, 14, cur)
n = db.execute("SELECT id FROM adjustments WHERE user_id=14 AND amount<0").fetchone()['id']
act(1, {'action': 'delete_record', 'kind': 'adjustment', 'id': n}); act(1, {'action': 'delete_record', 'kind': 'fine', 'id': e})
check(net(14, cur) == 0 and net(14, prev) == 0, f'af + ceza iptali: çift ödeme yok ({net(14, prev)})')
# bu ayın cezası ve kilitli ceza
c = fine(13, 20000, cur); d = fine(13, 30000, cur); db.execute("UPDATE fines SET settled=1 WHERE id=?", (d,)); db.commit()
H = {x['id']: x for x in hist(13) if x['k'] == 'fine'}
check(H[c]['dk'] == 'fine' and not H[d]['dk'], 'ceza silinebilir, alınmış ceza silinemez')
check(act(1, {'action': 'delete_record', 'kind': 'fine', 'id': d}).get('ok') is False and act(1, {'action': 'delete_record', 'kind': 'fine', 'id': c}).get('ok'), 'sunucu da aynı')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
