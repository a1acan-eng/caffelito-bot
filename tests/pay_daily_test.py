# Her kapanışta maaşını kasadan alır (owner 2026-11-29): kişi başına aç/kapa.
# Çalıştırma: rm -f /tmp/pd.db; PYTHONPATH=. DB_PATH=/tmp/pd.db BOT_TOKEN=123:abc python tests/pay_daily_test.py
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
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since', '2020-01-01T03:00:00')")  # bu test defter başlangıcıyla ilgilenmez
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order,brand,unpaid_win) VALUES (3,'Черняевка',1,'-103',3,'global',0)")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
for u, n, b in ((7, 'Xasanbey', 1), (8, 'Suhrob', 1), (9, 'Abdulatif', 3)):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (?,?,'barista',1,1,?)", (u, n, b))
db.commit()
r = act(7, {'action': 'pay_daily_set', 'target': 8, 'on': 1})
check(r and not r.get('ok'), 'barista açamaz')
check(act(1, {'action': 'pay_daily_set', 'target': 7, 'on': 1}).get('ok'), 'owner Xasanbey için açtı')
check(bot.user_pay_daily(db, 7) and not bot.user_pay_daily(db, 8), 'yalnız Xasanbey açık')
now = datetime.now(bot.TZ).replace(tzinfo=None)
def open_shift(uid, hours_ago, bid=1):
    st = now - timedelta(hours=hours_ago)
    db.execute("INSERT INTO shifts (user_id,hours,drinks,date,period,created_at,start_time,branch_id,shift_role,rate) "
               "VALUES (?,0,'{}',?,?,?,?,?,'barista',25000)", (uid, st.strftime('%Y-%m-%d'), st.strftime('%Y-%m'), st.isoformat(), st.isoformat(), bid))
    db.commit()
open_shift(7, 8)
sh = bot.end_shift(db, 7, {})
pay = db.execute("SELECT * FROM payments WHERE shift_id=?", (sh['id'],)).fetchone()
exp = int(sh['hourly_pay'] or 0) + int(sh['overtime'] or 0)
check(pay is not None and pay['amount'] == exp and exp > 0 and pay['kind'] == 'shift_cash' and pay['brand'] == 'caffelito',
      f"kapanışta maaş «kasadan ödendi» yazıldı ({pay and pay['amount']} = {exp})")
check(bot.calc_summary(db, 7, None, brand='caffelito')['net'] == 0, 'alacağı 0 kaldı (maaşı aldı)')
# ikinci kez çağrılsa çift yazılmaz
bot.shift_cash_pay(db, sh['id'])
check(db.execute("SELECT COUNT(*) FROM payments WHERE shift_id=?", (sh['id'],)).fetchone()[0] == 1, 'çift yazılmaz')
# Suhrob kapalı: kayıt yok
open_shift(8, 8)
sh8 = bot.end_shift(db, 8, {})
check(db.execute("SELECT COUNT(*) FROM payments WHERE shift_id=?", (sh8['id'],)).fetchone()[0] == 0, 'kapalı kişide kayıt yok, maaş birikir')
check(bot.calc_summary(db, 8, None, brand='caffelito')['net'] > 0, 'Suhrob\'un alacağı duruyor')
# Global Coffee'de SABİT: düğme kapalı olsa da her kapanışta maaş alınır
open_shift(9, 8, 3)
sh9 = bot.end_shift(db, 9, {})
p9 = db.execute("SELECT amount, brand FROM payments WHERE shift_id=?", (sh9['id'],)).fetchone()
check(not bot.user_pay_daily(db, 9) and p9 is not None and p9['brand'] == 'global' and p9['amount'] > 0,
      f"Global: düğmesiz de kapanışta maaş alındı ({p9 and tuple(p9)})")
check(bot.calc_summary(db, 9, None, brand='global')['paid'] == p9['amount'], 'Global kartı: alınan = vardiya maaşı')
# Kasa raporu: şubenin kasadan çıkan maaşı kasadan düşer
act(7, {'action': 'cash_report', 'branch_id': 1, 'cups': [], 'vyshlo': 1000000, 'na_sdachi': 0, 'itogo': 0,
        'click': 0, 'payme': 0, 'karta': 0, 'terminal': 0, 'daily_pay': 0, 'expenses': [], 'note': '',
        'start_time': sh['start_time'], 'end_time': sh['end_time'], 'hours': sh['hours']})
cr = db.execute("SELECT * FROM cashreports ORDER BY id DESC LIMIT 1").fetchone()
check(cr is not None and cr['salary_out'] == exp and cr['kassa'] == 1000000 - exp,
      f"kasa raporu: kasadan maaş {cr and cr['salary_out']}, kasa {cr and cr['kassa']}")
check(db.execute("SELECT cr_id FROM payments WHERE id=?", (pay['id'],)).fetchone()['cr_id'] == cr['id'], 'maaş kaydı bu rapora bağlandı (bir daha düşülmez)')
check(bot.shift_cash_for_report(db, 1) == [], 'sıradaki raporda tekrar düşülmez')
# Vardiya saati düzelirse tutar güncellenir; vardiya silinirse kayıt gider
db.execute("UPDATE shifts SET hourly_pay=100000, overtime=0 WHERE id=?", (sh['id'],)); db.commit()
bot.shift_cash_pay(db, sh['id'])
check(db.execute("SELECT amount FROM payments WHERE shift_id=?", (sh['id'],)).fetchone()['amount'] == 100000, 'düzeltilen vardiyaya göre güncellendi')
bot._drop_shift_daily_pay(db, sh['id']); db.commit()
check(db.execute("SELECT COUNT(*) FROM payments WHERE shift_id=?", (sh['id'],)).fetchone()[0] == 0, 'vardiya silinince kayıt da silinir')
check(act(1, {'action': 'pay_daily_set', 'target': 7, 'on': 0}).get('ok') and not bot.user_pay_daily(db, 7), 'kapatıldı')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
