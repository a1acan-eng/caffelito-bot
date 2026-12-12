# Rapor düzeltme / sonradan girişte «Долги гостей» (owner 2026-12-05).
import json, asyncio, bot
from datetime import datetime, timedelta
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
SENT_T = []
class FB:
    async def send_message(self, *a, **k):
        SENT_T.append(k.get('text'))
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
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (6,'Karina','barista',1,1,1)")
db.commit()
now = datetime.now(bot.TZ).replace(tzinfo=None)
bot.start_shift(db, 6, custom_start=(now - timedelta(hours=8)).isoformat(), branch_id=1)
sh = bot.end_shift(db, 6, {})
# 1) Sonradan giriş + borç
act(1, {'action': 'cash_report_add', 'shift_id': sh['id'], 'cups': [{'n': 'Стакан 400', 'b': 50, 'r': 0, 'o': 20}],
        'drinks': {'ml400': 30}, 'expenses': [{'n': 'Узкабель', 'a': 136000}], 'daily_pay': 0, 'note': '',
        'gdebts': [{'k': 'debt', 'n': 'Азиз', 'a': 25000}]})
cr = db.execute("SELECT * FROM cashreports ORDER BY id DESC LIMIT 1").fetchone()
tx = db.execute("SELECT t.*, g.name FROM guest_tx t JOIN guests g ON g.id=t.guest_id WHERE t.report_id=?", (cr['id'],)).fetchall()
check(len(tx) == 1 and tx[0]['kind'] == 'debt' and tx[0]['amount'] == 25000 and tx[0]['name'] == 'Азиз', 'внесение: долг записан на отчёт')
ex = json.loads(cr['expenses'])
check({'n': 'В долг · Азиз', 'a': 25000} in ex and cr['expenses_total'] == 161000, f'внесение: «В долг» в расходах ({cr["expenses_total"]})')
# 2) Düzeltme + ödeme (aynı misafir) + depozit
act(1, {'action': 'cash_report_edit', 'id': cr['id'], 'expenses': ex,
        'gdebts': [{'k': 'pay', 'n': 'азиз', 'a': 10000}, {'k': 'dep', 'n': 'Лола', 'a': 50000}]})
tx = db.execute("SELECT t.kind, t.amount, g.name FROM guest_tx t JOIN guests g ON g.id=t.guest_id WHERE t.report_id=? ORDER BY t.id", (cr['id'],)).fetchall()
check([(r['kind'], r['amount']) for r in tx] == [('debt', 25000), ('pay', 10000), ('dep', 50000)], 'исправление: оплата и депозит добавлены')
check(db.execute("SELECT COUNT(*) FROM guests WHERE name='Азиз'").fetchone()[0] == 1, 'тот же гость (без учёта регистра)')
cr2 = db.execute("SELECT * FROM cashreports WHERE id=?", (cr['id'],)).fetchone()
check(cr2['expenses_total'] == 161000 and 'gdebts' in cr2['edits'], 'оплата/депозит не идут в расходы; история сохранена')
txt = bot.cash_report_group_text(db, cr2)
check('Долги гостей' in txt and 'Лола' in txt and 'Вернул(а) долг' in txt, 'текст группы содержит долги гостей')
# 3) «Внести отчёт»ta дневной бонус elle girilmezse bardaklardan otomatik (owner 2026-12-08)
db.execute("UPDATE shifts SET end_time=? WHERE end_time IS NULL", (now.isoformat(),)); db.commit()
bot.start_shift(db, 6, custom_start=(now - timedelta(hours=7)).isoformat(), branch_id=1)
sh2 = bot.end_shift(db, 6, {})
act(1, {'action': 'cash_report_add', 'shift_id': sh2['id'], 'cups': [{'n': 'Стакан 400', 'b': 50, 'r': 0, 'o': 10}],
        'drinks': {'ml400': 40}, 'expenses': [], 'daily_pay': None, 'daily_auto': 1, 'note': ''})
cr3 = db.execute("SELECT * FROM cashreports ORDER BY id DESC LIMIT 1").fetchone()
b3 = db.execute("SELECT bonus FROM shifts WHERE id=?", (sh2['id'],)).fetchone()['bonus']
check(int(b3 or 0) > 0 and int(cr3['daily_pay'] or 0) == int(b3), f"дневной бонус otomatik = vardiya bonusu ({cr3['daily_pay']} / {b3})")
check(any('СМЕННЫЙ ОТЧЁТ' in (x or '') for x in SENT_T), 'внесённый отчёт ушёл в группу')
# 4) Karina «bonusu bölmez»: TEK BAŞINA kapanışta bonusu normal; birlikte çalışıp bonusu
#    напарникa gitmiş vardiyada (cbo=1) «Внести отчёт» ve düzeltme bonusu geri getirmez.
db.execute("UPDATE users SET cup_bonus_off=1 WHERE user_id=6"); db.commit()
bot.start_shift(db, 6, custom_start=(now - timedelta(hours=6)).isoformat(), branch_id=1)
sh4 = bot.end_shift(db, 6, {})
check(not db.execute("SELECT cbo FROM shifts WHERE id=?", (sh4['id'],)).fetchone()[0], 'tek başına: bonus kesilmedi')
db.execute("UPDATE shifts SET cbo=1 WHERE id=?", (sh4['id'],)); db.commit()   # birlikte çalışmış gibi
act(1, {'action': 'cash_report_add', 'shift_id': sh4['id'], 'cups': [{'n': 'Стакан 400', 'b': 50, 'r': 0, 'o': 10}],
        'drinks': {'ml400': 40}, 'expenses': [], 'daily_pay': None, 'daily_auto': 1, 'note': ''})
cr4 = db.execute("SELECT * FROM cashreports ORDER BY id DESC LIMIT 1").fetchone()
b4 = db.execute("SELECT bonus FROM shifts WHERE id=?", (sh4['id'],)).fetchone()['bonus']
check(int(b4 or 0) == 0 and int(cr4['daily_pay'] or 0) == 0, f"внесение: bonus напарникa gitmiş → 0 ({b4} / {cr4['daily_pay']})")
act(1, {'action': 'cash_report_edit', 'id': cr4['id'], 'drinks': {'ml400': 60}, 'daily_auto': 1})
b4e = db.execute("SELECT bonus FROM shifts WHERE id=?", (sh4['id'],)).fetchone()['bonus']
check(int(b4e or 0) == 0, f'düzeltme: 0 kaldı ({b4e})')
# Eski vardiya (anahtar kapanmadan önce kapanmış): düzeltmede bonusu korunur
act(1, {'action': 'cash_report_edit', 'id': cr3['id'], 'drinks': {'ml400': 41}, 'daily_auto': 1})
b3e = db.execute("SELECT bonus FROM shifts WHERE id=?", (sh2['id'],)).fetchone()['bonus']
check(int(b3e or 0) > 0, f'eski vardiyanın bonusu sonradan kapatılan anahtardan etkilenmedi ({b3e})')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
