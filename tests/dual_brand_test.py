# «İki franchise» çalışanı (owner 2026-12-19, Hasan): Caffelito ↔ Global kendi geçer.
import json, asyncio, bot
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
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order,brand) VALUES (3,'GC',1,'-103',3,'global')")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (9,'Hasan','barista',1,1,1)")
db.commit()
r = act(9, {'action': 'shift_start', 'branch_id': 3})
check(bot.get_active_shift(db, 9) is None, 'kapalıyken Global şubesinde vardiya açamaz')
r = act(9, {'action': 'brand_switch', 'brand': 'global'})
check(r and r.get('ok') is False, 'kapalıyken franchise değiştiremez')
r = act(9, {'action': 'dual_brand_set', 'target': 9, 'on': 1})
check(r and r.get('ok') is False, 'çalışan kendi anahtarını açamaz')
r = act(1, {'action': 'dual_brand_set', 'target': 9, 'on': 1})
check(r and r.get('ok') and bot.user_dual(db, 9), 'owner açtı')
check(9 in bot.brand_user_ids(db, 'global') and 9 in bot.brand_user_ids(db, 'caffelito'), 'iki listede de görünür')
check(pay(9).get('my_dual') == 1 and pay(9).get('brand') == 'caffelito', 'payload: my_dual, ekran Caffelito')
r = act(9, {'action': 'brand_switch', 'brand': 'global'})
check(r and r.get('ok') and bot.view_brand(db, 9) == 'global', 'Global\'a geçti')
P = pay(9)
check(P.get('brand') == 'global' and [b['id'] for b in P['branches']] == [3], f"ekranda Global şubeleri ({[b['id'] for b in P['branches']]})")
act(9, {'action': 'shift_start', 'branch_id': 3})
a = bot.get_active_shift(db, 9)
check(a is not None and int(a['branch_id']) == 3, 'Global şubesinde vardiya açtı')
r = act(9, {'action': 'brand_switch', 'brand': 'caffelito'})
check(r and r.get('ok') is False, 'açık vardiyayla diğer franchise\'a geçemez')
act(9, {'action': 'shift_end', 'drinks': {}, 'light': 1})
r = act(9, {'action': 'brand_switch', 'brand': 'caffelito'})
check(r and r.get('ok') and bot.view_brand(db, 9) == 'caffelito', 'vardiya kapanınca Caffelito\'ya döndü')
act(1, {'action': 'dual_brand_set', 'target': 9, 'on': 0})
check(not bot.user_dual(db, 9) and bot.view_brand(db, 9) == 'caffelito', 'kapatınca yalnız kendi franchise\'ı')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
