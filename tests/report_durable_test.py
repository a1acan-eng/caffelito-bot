# Kasa raporu güvencesi (owner 2026-12-08: «sabitle»): yazılamayan rapor kaybolmaz, yeniden denenir.
import json, asyncio, bot, types
from datetime import datetime, timedelta
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
SENT = []
class FB:
    async def send_message(self, chat_id=None, text='', *a, **k):
        SENT.append((chat_id, text))
        class M: message_id = 1
        return M()
    def __getattr__(self, n):
        async def f(*a, **k): return None
        return f
APP = types.SimpleNamespace(bot=FB(), bot_data={})
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since','2020-01-01T03:00:00')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (9,'Xuseyin','barista',1,1,1)")
db.commit()
now = datetime.now(bot.TZ).replace(tzinfo=None)
bot.start_shift(db, 9, custom_start=(now - timedelta(hours=9)).isoformat(), branch_id=1)
bot.end_shift(db, 9, {'ml400': 143})
REP = {'cups': [{'n': 'Стакан 400', 'b': 300, 'r': 0, 'o': 157, 's': 143}], 'branch': 1, 'branch_id': 1,
       'vyshlo': 2265000, 'daily_pay': 0, 'expenses': [], 'note': ''}
# 1) handler patlıyor → kayıt yok, bekleyen kalır, günlüğe yazılır
real = bot.handle_webapp_data
async def boom(*a, **k): raise RuntimeError("test patlaması")
bot.handle_webapp_data = boom
r = asyncio.run(bot.cash_report_durable(APP, 9, 'Xuseyin', REP))
bot.handle_webapp_data = real
pr = db.execute("SELECT * FROM pending_reports ORDER BY id DESC LIMIT 1").fetchone()
check(r == 'fail' and pr['done'] == 0 and 'test patlaması' in (pr['err'] or ''), 'hata → rapor bekleyende saklandı')
check(db.execute("SELECT 1 FROM logs WHERE action='cash_report_fail'").fetchone() is not None, 'hata «Журнал действий»ne yazıldı')
# 2) döngü yeniden dener → kayıt oluşur
asyncio.run(bot.pending_reports_tick(APP))
pr = db.execute("SELECT * FROM pending_reports WHERE id=?", (pr['id'],)).fetchone()
cr = db.execute("SELECT * FROM cashreports WHERE user_id=9").fetchone()
check(pr['done'] == 1 and pr['outcome'] == 'saved' and cr and cr['cups_total'] == 143, 'tekrar denemede rapor yazıldı (143)')
check(any('СМЕННЫЙ ОТЧЁТ' in (t or '') for _c, t in SENT), 'gruba gitti')
# 3) ikinci kez gelen aynı rapor → meşru red (çift değil), tekrar denenmez
r = asyncio.run(bot.cash_report_durable(APP, 9, 'Xuseyin', REP))
check(r == 'skip' and db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0] == 1, 'aynı rapor ikinci kez → «уже сдана», çift yok')
# 4) 5 denemede de olmazsa owner'a sayılarla haber
db.execute("INSERT INTO pending_reports (actor, uid, payload, created_at, tries, err) VALUES (9,9,?,?,5,'x')",
           (json.dumps(REP, ensure_ascii=False), datetime.now(bot.TZ).isoformat())); db.commit()
SENT.clear()
asyncio.run(bot.pending_reports_tick(APP))
check(any(c == 1 and 'продано 143' in (t or '') for c, t in SENT), 'owner\'a sayılarla haber verildi')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
