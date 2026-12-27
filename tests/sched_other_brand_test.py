# Büyük tablonun ikinci sayfası: diğer franchise'ın haftalık planı, yalnız owner'a (owner 2026-12-27).
# Çalıştırma: rm -f /tmp/sx.db; PYTHONPATH=. DB_PATH=/tmp/sx.db BOT_TOKEN=123:abc python tests/sched_other_brand_test.py
import json, bot
from urllib.parse import unquote
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
db = bot.get_db()
for i, n, b in ((1, 'C5', None), (2, 'Magic', None), (3, 'GC', 'global')):
    db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,brand) VALUES (?,?,1,?,?)", (i, n, f'-10{i}', b))
for u, n, r, b, d in ((1, 'Owner', 'owner', 1, 0), (8, 'Ubay', 'barista', 1, 0), (9, 'Hasan', 'barista', 1, 1), (12, 'Gulya', 'barista', 3, 0)):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id,dual_brand) VALUES (?,?,?,1,1,?,?)", (u, n, r, b, d))
for c, b in (('cA', 1), ('gA', 3)):
    db.execute("INSERT OR REPLACE INTO shift_templates (code,branch_id,start_t,end_t,active) VALUES (?,?,'08:00','16:00',1)", (c, b))
wk = bot.grid_week_key(0)
db.execute("INSERT OR REPLACE INTO shift_grid (week_key,day,user_id,code) VALUES (?,2,12,'gA')", (wk,))
db.commit()
def pay(uid):
    P = {}
    for part in bot.build_hash_payload(db, uid, 'x').split('&'):
        k, _, v = part.partition('=')
        try: P[k] = json.loads(unquote(v))
        except Exception: P[k] = unquote(v)
    return P
P = pay(1); X = P['sched_x']
check(X['brand'] == 'global' and [b['id'] for b in X['branches']] == [3], 'Caffelito ekranında ikinci sayfa Global')
ids = {int(x['id']): x for x in X['roster']}
check(12 in ids and 8 not in ids and ids[9].get('dual') == 1, f'Global çalışanları + iki franchise çalışanı ({sorted(ids)})')
check([b['id'] for b in P['branches']] == [1, 2] and all(int(x['id']) != 12 for x in P['roster']), 'birinci sayfa aynen Caffelito')
check(P['shift_tpl']['gA'].get('x') == 1 and not P['shift_tpl']['cA'].get('x') and '12-2' in P['shift_grid'], 'Global şablonu ve planı geldi')
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('brand_view_1','global')"); db.commit()
check([b['id'] for b in pay(1)['sched_x']['branches']] == [1, 2], 'Global ekranında ikinci sayfa Caffelito')
P = pay(8)
check('sched_x' not in P and 'gA' not in P['shift_tpl'] and '12-2' not in P['shift_grid'], 'çalışan diğer franchise\'ı görmez')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
