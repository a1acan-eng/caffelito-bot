# «Было» = şubenin GERÇEKTEN son raporunun «Осталось»u; saat biçimi karışık olsa da (owner 2026-12-04).
import json, asyncio, bot
from datetime import datetime, timedelta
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
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since','2020-01-01T03:00:00')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (2,'Magic',1,'-102',2)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (6,'Karina','barista',1,1,2)")
db.commit()
ins = "INSERT INTO cashreports (user_id,created_at,end_time,ostalos,branch_id) VALUES (?,?,?,?,1)"
# Eski: yerel saatle 16:00 (biçim yerel) · Yeni: 17:18 yerel = 12:18 UTC («Z»)
db.execute(ins, (1, '2026-12-04T16:00:00', '2026-12-04T16:00:00', json.dumps({'Стакан 400': 10})))
db.execute(ins, (6, '2026-12-04T17:18:30', '2026-12-04T12:18:00.000Z', json.dumps({'Стакан 400': 25})))
db.commit()
r = bot.branch_last_report(db, 1)
check(json.loads(r['ostalos']) == {'Стакан 400': 25}, 'UTC «Z» rapor yerel 16:00 raporundan SONRA sayılır')
# Rapor, istemci başka şube gönderse de vardiyanın şubesine yazılır
now = datetime.now(bot.TZ).replace(tzinfo=None)
bot.start_shift(db, 6, custom_start=(now - timedelta(hours=8)).isoformat(), branch_id=1)
bot.end_shift(db, 6, {'ml400': 5})
act(6, {'action': 'cash_report', 'branch': 2, 'branch_id': 2,
        'cups': [{'n': 'Стакан 400', 'b': 25, 'r': 0, 'o': 20, 's': 5}], 'vyshlo': 0, 'daily_pay': 0,
        'expenses': [], 'note': '', 'end_time': now.isoformat()})
cr = db.execute("SELECT * FROM cashreports ORDER BY id DESC LIMIT 1").fetchone()
check(cr['user_id'] == 6 and int(cr['branch_id']) == 1, f"rapor vardiyanın şubesine (C5) yazıldı: {cr['branch_id']}")
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
