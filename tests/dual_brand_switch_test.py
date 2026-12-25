# İki franchise çalışanı şubeyi KENDİSİ seçer; iki tabloda da görünür (owner 2026-12-25, Hasan).
# Çalıştırma: rm -f /tmp/ds.db; PYTHONPATH=. DB_PATH=/tmp/ds.db BOT_TOKEN=123:abc python tests/dual_brand_switch_test.py
import json, asyncio, bot
from datetime import datetime, timedelta
from urllib.parse import unquote
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
class FB:
    async def send_message(self, *a, **k):
        class M: message_id = 1
        return M()
    def __getattr__(self, n):
        async def f(*a, **k): return None
        return f
def act(uid, p):
    ctx = bot._ShimContext(FB(), {}, uid=uid)
    asyncio.run(bot.handle_webapp_data(bot._ShimUpdate(FB(), uid, f'U{uid}', None, json.dumps(p)), ctx))
    return getattr(ctx, 'result', None)
def pay(uid):
    P = {}
    for part in bot.build_hash_payload(db, uid, f'U{uid}').split('&'):
        k, _, v = part.partition('=')
        try: P[k] = json.loads(unquote(v))
        except Exception: P[k] = unquote(v)
    return P
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since','2020-01-01T03:00:00')")
for i, n, b in ((1, 'C5', None), (2, 'Magic', None), (3, 'Черняевка', 'global')):
    db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order,brand) VALUES (?,?,1,?,?,?)", (i, n, f'-10{i}', i, b))
for u, n, r, b in ((1, 'Owner', 'owner', 1), (9, 'Hasan', 'barista', 3), (8, 'Ubay', 'barista', 1)):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (?,?,?,1,1,?)", (u, n, r, b))
db.execute("INSERT OR REPLACE INTO shift_templates (code,branch_id,start_t,end_t,active) VALUES ('gA',3,'08:00','16:00',1)")
db.execute("INSERT OR REPLACE INTO shift_templates (code,branch_id,start_t,end_t,active) VALUES ('gB',3,'16:00','23:00',1)")
wk = bot.grid_week_key(0)
db.execute("INSERT OR REPLACE INTO shift_grid (week_key,day,user_id,code) VALUES (?,2,9,'gA')", (wk,))
db.commit()
r = act(9, {'action': 'set_my_branch', 'branch_id': 1})
check(r and r.get('ok') is False and bot.acting_branch_id(db, 9) == 3, 'izin yokken öbür franchise şubesini seçemez')
P = pay(8)
check(all(int(x['id']) != 9 for x in P['roster']) and 'gA' not in P['shift_tpl'], 'izin yokken Caffelito tablosunda yok')
act(1, {'action': 'dual_brand_set', 'target': 9, 'on': 1})
r = act(9, {'action': 'brand_switch', 'brand': 'caffelito'})
check(r.get('ok') and bot.acting_branch_id(db, 9) == 1 and pay(9)['acting_branch'] == 1, f"ESKİ HATA: Caffelito'ya geçince şube de Caffelito ({bot.acting_branch_id(db, 9)})")
r = act(9, {'action': 'set_my_branch', 'branch_id': 2})
P = pay(9)
check(r.get('ok') and P['brand'] == 'caffelito' and P['acting_branch'] == 2, 'Magic\'i seçti')
r = act(9, {'action': 'set_my_branch', 'branch_id': 3})
check(pay(9)['brand'] == 'global' and pay(9)['acting_branch'] == 3, 'şube seçerek Global\'a döndü')
r = act(9, {'action': 'set_my_branch', 'branch_id': 1})
act(9, {'action': 'shift_start', 'branch_id': 1})
a = bot.get_active_shift(db, 9)
check(a is not None and a['branch_id'] == 1, 'C5\'te vardiya açtı')
r = act(9, {'action': 'set_my_branch', 'branch_id': 3})
check(r.get('ok') is False and bot.view_brand(db, 9) == 'caffelito', 'vardiya açıkken franchise değişmez')
act(9, {'action': 'move_shift_branch', 'branch_id': 3})
check(bot.get_active_shift(db, 9)['branch_id'] == 1, 'açık vardiya öbür franchise\'a taşınmaz')
act(9, {'action': 'move_shift_branch', 'branch_id': 2})
check(bot.get_active_shift(db, 9)['branch_id'] == 2, 'aynı franchise içinde taşınır')
# tablo
P = pay(8)
h = next((x for x in P['roster'] if int(x['id']) == 9), None)
check(h and h.get('dual') == 1, 'Caffelito tablosunda Hasan var')
check(P['shift_tpl'].get('gA', {}).get('x') == 1 and P['shift_tpl']['gA']['b'] == 'Черняевка' and 'gB' not in P['shift_tpl'], 'Global\'daki planı «nerede» diye görünür, kullanılmayan şablon gelmez')
check(h['act'] and h['act'][-1]['bid'] == 2 and h['act'][-1]['e'] == '', f"şu an nerede çalıştığı ({h['act']})")
check([b['id'] for b in P['branches']] == [1, 2], 'diğer çalışan Global şubesini görmez')
act(1, {'action': 'brand_switch', 'brand': 'global'})
P = pay(1)
h = next(x for x in P['roster'] if int(x['id']) == 9)
check(not h.get('dual') and h['act'][-1]['b'] == 'Magic', 'Global tablosunda da görünür: şimdi Magic\'te')
db.execute("UPDATE shifts SET end_time=? WHERE user_id=9 AND end_time IS NULL", (datetime.now(bot.TZ).replace(tzinfo=None).isoformat(),)); db.commit()
check(bot.get_active_shift(db, 9) is None and bot.view_brand(db, 9) == 'caffelito' and bot.acting_branch_id(db, 9) == 2, 'vardiya bitince aynı yerde kalır')
act(1, {'action': 'assign_branch', 'target': 9, 'branch_id': 3})
check(bot.acting_branch_id(db, 9) == 3 and bot.view_brand(db, 9) == 'global', 'owner şubesini değiştirince oraya geçer')
n = datetime(2026, 12, 21, 2, 0)   # pazartesi 02:00 = geçen haftanın pazarı
db.execute("INSERT INTO shifts (user_id,start_time,branch_id) VALUES (8,'2026-12-20T18:00:00',1)")
check([x['d'] for x in bot.dual_week_fact(db, 8, n)] == [6], 'gece 06:00\'ya kadar önceki gün')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
