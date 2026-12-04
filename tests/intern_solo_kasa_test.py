# Stajyer şubede TEK BAŞINAYSA kasayı/bardakları o kapatır (owner 2026-11-30, Karina).
# Çalıştırma: rm -f /tmp/is.db; PYTHONPATH=. DB_PATH=/tmp/is.db BOT_TOKEN=123:abc python tests/intern_solo_kasa_test.py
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
    return getattr(ctx, 'result', None)
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT INTO salary_categories (name,hourly_rate,active,slot_role,does_kasa,use_kpi) VALUES ('Стажёр T',20000,1,'assistant',0,1)")
cid = db.execute("SELECT MAX(id) FROM salary_categories").fetchone()[0]
db.execute("INSERT INTO salary_categories (name,hourly_rate,active,slot_role) VALUES ('Бариста T',22000,1,'barista')")
bcid = db.execute("SELECT MAX(id) FROM salary_categories").fetchone()[0]
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id,salary_cat_id) VALUES (1,'Owner','owner',1,1,1,NULL)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id,salary_cat_id) VALUES (6,'Karina','barista',1,1,1,?)", (cid,))
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id,salary_cat_id) VALUES (7,'Ubay','barista',1,1,1,?)", (bcid,))
db.commit()
now = datetime.now(bot.TZ).replace(tzinfo=None)
def start(uid, h):
    sh = bot.start_shift(db, uid, custom_start=(now - timedelta(hours=h)).isoformat(), branch_id=1)
    return sh
REP = {'action': 'cash_report', 'branch_id': 1, 'cups': [{'n': 'Стакан 300', 'b': 100, 'r': 0, 'o': 60, 's': 40}],
       'vyshlo': 500000, 'na_sdachi': 0, 'itogo': 0, 'click': 0, 'payme': 0, 'karta': 0, 'terminal': 0,
       'daily_pay': 40000, 'expenses': [], 'note': ''}
# 1) Karina tek başına
k = start(6, 10)
check(k['shift_role'] == 'assistant' and int(k['rate']) == 20000, 'Karina stajyer olarak 20.000 ile başladı')
bot.end_shift(db, 6, {'ml300': 40})
n0 = db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0]
act(6, REP)
cr = db.execute("SELECT * FROM cashreports ORDER BY id DESC LIMIT 1").fetchone()
check(db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0] == n0 + 1 and cr['user_id'] == 6 and cr['cups_total'] == 40,
      'tek başına: kasa raporu kabul edildi, bardaklar yazıldı')
check(int(cr['daily_pay'] or 0) == 0 and cr['kassa'] == 500000, f"stajyer bardak bonusu almaz (daily_pay={cr['daily_pay']}, kassa={cr['kassa']})")
row = db.execute("SELECT rate, shift_role FROM shifts WHERE user_id=6 ORDER BY id DESC LIMIT 1").fetchone()
check(int(row['rate']) == 20000 and row['shift_role'] == 'assistant', 'ставка stajyer ücreti olarak kaldı (20.000)')
# 2) Yanında barista açıkken stajyer kasa vermez (eski kural)
start(7, 3)
start(6, 5)
bot.end_shift(db, 6, {})
n1 = db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0]
act(6, REP)
check(db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0] == n1, 'barista açıkken stajyer kasa raporu vermez')
# 3) Devir için AZ ÖNCE gelen сменщик напарник sayılmaz (owner 2026-12-04, Karina 17:18 / Xuseyin)
db.execute("UPDATE shifts SET end_time=? WHERE end_time IS NULL", (now.isoformat(),)); db.commit()
start(6, 10)
start(7, 0.1)
check(bot.asst_kasa_closer(db, 6, 1) is True, 'сменщик 6 dk önce geldi → stajyer yine tek başına sayılır')
n2 = db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0]
act(6, {'action': 'shift_end', 'drinks': {'ml300': 40}, 'light': 0, 'note': '', 'end_time': now.isoformat()})
act(6, REP)
check(db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0] == n2 + 1, 'сменщик varken de stajyerin kasa raporu yazıldı')
# 4) «Бонус за стаканы» açık stajyer → bonus kasadan alınır (vardiya bonusu kadar)
db.execute("UPDATE shifts SET end_time=? WHERE end_time IS NULL", (now.isoformat(),))
db.execute("UPDATE salary_categories SET use_kpi=0 WHERE id=?", (cid,))
db.execute("DELETE FROM cashreports"); db.execute("DELETE FROM shifts"); db.commit()
start(6, 10)
act(6, {'action': 'shift_end', 'drinks': {'ml300': 40}, 'light': 0, 'note': '', 'end_time': now.isoformat()})
shb = db.execute("SELECT bonus FROM shifts WHERE user_id=6 ORDER BY id DESC LIMIT 1").fetchone()['bonus']
act(6, REP)
cr = db.execute("SELECT * FROM cashreports ORDER BY id DESC LIMIT 1").fetchone()
check(int(shb or 0) > 0 and int(cr['daily_pay'] or 0) == min(40000, int(shb)),
      f"bonus açık: vardiya bonusu {shb}, kasadan {cr['daily_pay']}")
# 5) «Сдаёт кассу» açık asistan kategorisi → barista yanındayken de kasayı kapatır
db.execute("UPDATE salary_categories SET does_kasa=1 WHERE id=?", (cid,))
db.execute("DELETE FROM shifts"); db.commit()
start(7, 5)
start(6, 4)
check(bot.asst_kasa_closer(db, 6, 1) is True, '«Сдаёт кассу» açık → her zaman kasayı kapatır')
db.execute("UPDATE salary_categories SET does_kasa=0 WHERE id=?", (cid,)); db.commit()
check(bot.asst_kasa_closer(db, 6, 1) is False, '«Сдаёт кассу» kapalı + barista 5 saattir açık → kapatmaz')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
