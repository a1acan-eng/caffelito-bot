# Ceza gruba gider — CEZAYI YİYEN kişinin şube grubuna (owner 2026-12-14).
import json, asyncio, bot
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
SENT = []
class FB:
    async def send_message(self, chat_id=None, text=None, *a, **k):
        if chat_id is None and a: chat_id = a[0]
        SENT.append((str(chat_id), text or k.get('text') or ''))
        class M: message_id = 1
        return M()
    def __getattr__(self, n):
        async def f(*a, **k): return None
        return f
def act(uid, p):
    ctx = bot._ShimContext(FB(), {}, uid=uid)
    asyncio.run(bot.handle_webapp_data(bot._ShimUpdate(FB(), uid, f'U{uid}', None, json.dumps(p)), ctx))
    return getattr(ctx, 'result', None)
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (2,'Magic',1,'-102',2)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (5,'Akmal','barista',1,1,2)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (6,'Karina','barista',1,1,1)")
db.commit()
act(1, {'action': 'fine', 'targets': [5], 'amount': 20000, 'reason': 'опоздание'})
g = [(c, t) for c, t in SENT if 'ШТРАФ' in t]
check(len(g) == 1 and g[0][0] == '-102' and 'Akmal' in g[0][1] and '20.000' in g[0][1] and 'опоздание' in g[0][1],
      f'Magic çalışanının cezası Magic grubuna gitti ({g})')
SENT.clear()
act(1, {'action': 'fine', 'targets': [5, 6], 'amount': 10000, 'reason': 'грязно'})
g = sorted((c, t) for c, t in SENT if 'ШТРАФ' in t)
check([c for c, _ in g] == ['-101', '-102'] and 'Karina' in g[0][1] and 'Akmal' in g[1][1],
      f'iki şubeden kişiler → her biri kendi grubuna ({[c for c, _ in g]})')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
