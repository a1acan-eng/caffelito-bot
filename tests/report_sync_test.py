# Rapor düzeltmesi grupta görünür + vardiya eşleşmesi saat biçiminden bağımsız (owner 2026-12-05).
import json, asyncio, bot, itertools, re
from datetime import datetime, timedelta
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
EDITS, SENDS = [], []; MID = itertools.count(100); BROKEN = {'edit': False}
class Msg:
    def __init__(s, cid, text):   # Telegram düz metin döner
        s.chat_id = cid; s.message_id = next(MID); s.text = re.sub(r'<[^>]+>', '', text)
        s.reply_markup = None; s.entities = []
class FB:
    async def send_message(self, chat_id=None, text='', **k):
        m = Msg(int(chat_id), text); SENDS.append(text); bot.sent_msg_record(bot.get_db(), m); return m
    async def edit_message_text(self, chat_id=None, message_id=None, text='', **k):
        if BROKEN['edit']: raise Exception("Bad Request: message can't be edited")
        EDITS.append((message_id, text)); return Msg(int(chat_id), text)
    def __getattr__(self, n):
        async def f(*a, **k): return None
        return f
REPLIES = []
def act(uid, p):
    fb = FB(); upd = bot._ShimUpdate(fb, uid, f'U{uid}', None, json.dumps(p))
    async def rt(t, *a, **k): REPLIES.append(t)
    upd.message.reply_text = rt
    asyncio.run(bot.handle_webapp_data(upd, bot._ShimContext(fb, {}, uid=uid)))
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since','2020-01-01T03:00:00')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (6,'Karina','barista',1,1,1)")
db.commit()
now = datetime.now(bot.TZ).replace(tzinfo=None); st = now - timedelta(hours=10)
z = lambda d: (d - timedelta(hours=5)).strftime('%Y-%m-%dT%H:%M:%S.000Z')
bot.start_shift(db, 6, custom_start=st.isoformat(), branch_id=1)
cups = [{'n': 'Стакан 100', 'b': 70, 'r': 0, 'o': 0, 's': 70}, {'n': 'Стакан 400', 'b': 100, 'r': 0, 'o': 35, 's': 65}]
act(6, {'action': 'shift_end', 'drinks': {'ml100': 70, 'ml400': 65}, 'light': 0, 'note': '', 'end_time': z(now)})
act(6, {'action': 'cash_report', 'cups': cups, 'branch': 1, 'branch_id': 1, 'vyshlo': 0, 'daily_pay': 0,
        'expenses': [], 'note': '', 'start_time': z(st), 'end_time': z(now)})
rep = db.execute("SELECT * FROM cashreports ORDER BY id DESC LIMIT 1").fetchone()
sh = db.execute("SELECT * FROM shifts WHERE user_id=6 ORDER BY id DESC LIMIT 1").fetchone()
check(rep['start_time'].endswith('Z') and bot.report_shift(db, rep)['id'] == sh['id'], 'UTC «Z» rapor kendi vardiyasını buluyor')
# Düzeltme: Стакан 100 осталось 60 → продано 10
act(1, {'action': 'cash_report_edit', 'id': rep['id'], 'cups': [{'n': 'Стакан 100', 'b': 70, 'r': 0, 'o': 60}, {'n': 'Стакан 400', 'b': 100, 'r': 0, 'o': 35}],
        'drinks': {'ml100': 10, 'ml400': 65}, 'expenses': [], 'gdebts': [], 'daily_pay': 0, 'note': ''})
sh2 = db.execute("SELECT drinks FROM shifts WHERE id=?", (sh['id'],)).fetchone()
check(sum(json.loads(sh2['drinks']).values()) == 75, 'vardiyanın bardakları da düzeldi (75)')
check(any('ИТОГО ПРОДАНО:  75' in t for _m, t in EDITS), 'grup raporu düzenlendi')
check(any('Напитки: 75 шт' in t for _m, t in EDITS), '«закрыл(а) смену» mesajındaki bardak sayısı düzeldi')
# Mesaj düzenlenemezse: düzeltilmiş rapor yeni mesaj olarak gider
BROKEN['edit'] = True; n0 = len(SENDS)
act(1, {'action': 'cash_report_edit', 'id': rep['id'], 'expenses': [{'n': 'Пакеты', 'a': 10000}]})
check(len(SENDS) == n0 + 1 and SENDS[-1].startswith('✏️ <b>ИСПРАВЛЕНО</b>'), 'düzenlenemeyen mesaj → yeni «ИСПРАВЛЕНО» mesajı')
check('новым сообщением' in REPLIES[-2] or any('новым сообщением' in r for r in REPLIES[-3:]), 'owner\'a bildirildi')
# Aynı vardiyaya ikinci rapor girilemez (biçim farklı olsa da)
n1 = db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0]
act(1, {'action': 'cash_report_add', 'shift_id': sh['id'], 'cups': [], 'drinks': {}, 'expenses': [], 'daily_pay': 0, 'note': ''})
check(db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0] == n1, 'ikinci rapor reddedildi')
# Eski hatadan kalan İKİNCİ rapor (sonradan girilmiş) asıl raporla birleşir
dup = db.execute("INSERT INTO cashreports (user_id,user_name,created_at,start_time,end_time,bylo,restock,ostalos,sold,cups_total,expenses,expenses_total,note,branch_id) "
                 "VALUES (6,'Karina',?,?,?,?,?,?,?,130,?,146000,'',1)",
                 (now.isoformat(), sh['start_time'], sh['end_time'], json.dumps({'Стакан 400': 100}), json.dumps({}), json.dumps({'Стакан 400': 0}),
                  json.dumps({'Стакан 400': 130}), json.dumps([{'n': 'Узкабель', 'a': 136000}, {'n': 'В долг · Азиз', 'a': 10000}]))).lastrowid
db.execute("INSERT INTO guests (name,branch_id) VALUES ('Азиз',1)")
db.execute("INSERT INTO guest_tx (guest_id,branch_id,kind,amount,report_id,at) VALUES (1,1,'debt',10000,?,?)", (dup, now.isoformat()))
bot.log_action(db, 'cash_report_add', 1, 'Owner', 6, 'Karina', {'shift_id': sh['id']})
BROKEN['edit'] = False; EDITS.clear()
res = bot.dup_report_merge(db)
o = db.execute("SELECT * FROM cashreports WHERE id=?", (rep['id'],)).fetchone()
check(res and res[0][0] == rep['id'] and o['cups_total'] == 130 and o['expenses_total'] == 146000, 'asıl rapor owner\'ın girdiği değerleri aldı')
check(db.execute("SELECT COUNT(*) FROM cashreports WHERE id=?", (dup,)).fetchone()[0] == 0, 'ikinci rapor silindi')
check(db.execute("SELECT report_id FROM guest_tx").fetchone()[0] == rep['id'], 'borç kaydı asıl rapora bağlandı')
asyncio.run(bot.gmsg_sync_cash_report(FB(), db, rep['id']))
check(any('ИТОГО ПРОДАНО:  130' in t and 'Азиз' in t for _m, t in EDITS), 'grup mesajı 130 + borçla yeniden yazıldı')
check(bot.dup_report_merge(db) == [], 'ikinci çalıştırmada bir şey yapmaz')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
