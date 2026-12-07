# Raporu olmayan vardiyanın bilinenleri gruba (owner 2026-12-08): bardaklar + vardiya borçları, kasa zinciri değişmez.
import json, asyncio, bot
from datetime import datetime, timedelta
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
SENT = []
class FB:
    async def send_message(self, chat_id=None, text='', **k):
        SENT.append((chat_id, text))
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
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since','2020-01-01T03:00:00')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (9,'Xuseyin','barista',1,1,1)")
db.commit()
now = datetime.now(bot.TZ).replace(tzinfo=None)
bot.start_shift(db, 9, custom_start=(now - timedelta(hours=9)).isoformat(), branch_id=1)
sh = bot.end_shift(db, 9, {'ml400': 140, 'ml300': 3})
db.execute("INSERT INTO guests (name,branch_id) VALUES ('Мираглам',1)")
db.execute("INSERT INTO guest_tx (guest_id,branch_id,kind,amount,shift_id,at) VALUES (1,1,'debt',55000,?,?)", (sh['id'], now.isoformat()))
db.commit()
r = act(9, {'action': 'shift_group_post', 'shift_id': sh['id'], 'cups': [{'n': 'Стакан 400', 'q': 140}]})
check(r and not r.get('ok'), 'yalnız owner gönderebilir')
r = act(1, {'action': 'shift_group_post', 'shift_id': sh['id'], 'cups': [{'n': 'Стакан 400', 'q': 140}, {'n': 'Купол 300', 'q': 3}]})
txt = next((t for c, t in SENT if c == -101), '')
check(r and r.get('ok'), 'gönderildi')
check('ИТОГО ПРОДАНО:  143' in txt and 'Мираглам' in txt and '55.000' in txt and 'Касса через Nero не сдана' in txt, 'metin: bardaklar + borç + kasa notu')
check(db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0] == 0, 'kasa zincirine rapor yazılmadı')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
