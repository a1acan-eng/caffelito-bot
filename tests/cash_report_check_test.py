# Kapanış raporunun otomatik kontrolü → yalnız owner'a özel mesaj (owner 2026-12-25).
# Çalıştırma: rm -f /tmp/cc.db; PYTHONPATH=. DB_PATH=/tmp/cc.db BOT_TOKEN=123:abc python tests/cash_report_check_test.py
import asyncio, json, bot
from datetime import datetime, timedelta
FAIL, sent = [], []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
class FB:
    async def send_message(self, chat_id=None, text=None, *a, **k): sent.append((int(chat_id), text or '', k))
    def __getattr__(self, n):
        async def f(*a, **k): return None
        return f
db = bot.get_db()
db.execute("UPDATE branches SET name='C5', group_chat_id='-1001' WHERE id=1")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized) VALUES (1,'Owner','owner',1,1)")
for u, n in ((10, 'Убай'), (11, 'Вали')):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,branch_id,approved,authorized) VALUES (?,?,'barista',1,1,1)", (u, n))
now = datetime.now(bot.TZ).replace(tzinfo=None, microsecond=0)
J = lambda x: json.dumps(x, ensure_ascii=False)
def add(end, uid=11, b=594, r=0, o=574, s=None, exps=(('Лёд', 30000),), hours=8, note='', cup='Стакан 300'):
    s = b + r - o if s is None else s
    st = end - timedelta(hours=hours)
    i = db.execute("INSERT INTO cashreports (user_id,user_name,date,created_at,bylo,restock,ostalos,sold,cups_total,expenses,note,hours,start_time,end_time,branch_id) "
                   "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,1)",
                   (uid, 'x', end.strftime('%Y-%m-%d'), end.isoformat(), J({cup: b}), J({cup: r}), J({cup: o}), J({cup: s}), s,
                    J([{'n': n, 'a': a} for n, a in exps]), note, hours, st.isoformat(), end.isoformat())).lastrowid
    db.commit()
    return i
def res(**k):
    i = add(now, 10, **k)
    out = bot.cash_report_check(db, i)[1]
    db.execute("DELETE FROM cashreports WHERE id=?", (i,)); db.commit()
    return out
def has(x, *w): return len(x) == 1 and all(q in x[0] for q in w)
check(res() == [], f'geçmiş yokken uydurma uyarı yok')
for d in range(8, 0, -1):
    add(now - timedelta(days=d), b=594 + 20 * (d - 1), o=594 + 20 * (d - 2) if d > 1 else 594)
db.execute("UPDATE cashreports SET ostalos=?, sold=?, cups_total=20, bylo=? WHERE id=(SELECT MAX(id) FROM cashreports)",
           (J({'Стакан 300': 594}), J({'Стакан 300': 20}), J({'Стакан 300': 614}))); db.commit()
r = res(); check(r == [], f'temiz rapor ({r})')
r = res(b=584, o=564); check(has(r, 'Вали', '594', '584', 'не хватает 10'), f'başlangıç ≠ önceki kalan ({r})')
r = res(o=574, s=30); check(has(r, 'продано записано 30'), f'bardak hesabı ({r})')
r = res(r=6, o=580); check(has(r, 'пачки'), f'6 paket yerine 6 adet ({r})')
r = res(r=100, o=674); check(r == [], f'normal завоз ({r})')
r = res(o=494); check(has(r, 'намного больше', 'около 20'), f'çok satış ({r})')
r = res(o=590); check(has(r, 'намного меньше'), f'az satış ({r})')
r = res(o=594); check(has(r, 'Продано 0'), f'sıfır satış ({r})')
r = res(exps=(('Лёд', 30000), ('лёд', 30000))); check(has(r, '2 раза'), f'aynı gider iki kez ({r})')
r = res(exps=(('Лёд', 300000),)); check(has(r, 'обычно около 30.000') or has(r, 'обычно около'), f'yüksek gider ({r})')
r = res(exps=(('Ремонт', 450000),)); check(has(r, 'Крупный'), f'yeni büyük gider ({r})')
r = res(exps=(('Прочее', 90000),)); check(has(r, 'без названия'), f'adsız gider ({r})')
r = res(exps=(('В долг · Али', 900000),)); check(r == [], f'misafir borcu gider sayılmaz ({r})')
db.execute("UPDATE cashreports SET expenses=? WHERE id=(SELECT MAX(id) FROM cashreports)", (J([{'n': 'Сантехник', 'a': 150000}]),)); db.commit()
r = res(exps=(('Сантехник', 150000),)); check(has(r, 'в прошлом отчёте'), f'önceki raporda da var ({r})')
# Canlı akış: kapanış → grup raporu aynı, sonuç yalnız owner'a
def close(uid, b, o):
    sent.clear()
    db.execute("INSERT INTO shifts (user_id,start_time,branch_id) VALUES (?,?,1)", (uid, (datetime.now(bot.TZ).replace(tzinfo=None) - timedelta(hours=8)).isoformat())); db.commit()
    p = {'action': 'cash_report', 'branch_id': 1, 'cups': [{'n': 'Стакан 300', 'b': b, 'r': 0, 'o': o, 's': b - o}],
         'expenses': [], 'note': 'n<1', 'hours': 8, 'start_time': (now - timedelta(hours=8)).isoformat(), 'end_time': now.isoformat()}
    asyncio.run(bot.handle_webapp_data(bot._ShimUpdate(FB(), uid, f'U{uid}', None, json.dumps(p)), bot._ShimContext(FB(), {}, uid=uid)))
    return [x for x in sent if 'проверьте отчёт' in x[1] or 'отчёт в порядке' in x[1]]
m = close(10, 584, 564)
check(len(m) == 1 and m[0][0] == 1 and m[0][1].startswith('⚠️') and 'не хватает 10' in m[0][1] and 'n&lt;1' in m[0][1]
      and not m[0][2].get('disable_notification'), f'uyarı yalnız owner\'a ({m})')
check(any(c == -1001 and 'СМЕННЫЙ ОТЧЁТ' in t for c, t, k in sent), 'grup raporu yerinde')
m = close(11, 564, 544)
check(len(m) == 1 and m[0][0] == 1 and m[0][1].startswith('✅') and m[0][2].get('disable_notification'), f'temizse sessiz ✅ ({m})')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
