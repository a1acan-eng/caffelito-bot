# «Передать смену» (owner 2026-12-26): benimki kapanır, seçilenin vardiyası AYNI ANDA açılır.
# Çalıştırma: rm -f /tmp/hs.db; PYTHONPATH=. DB_PATH=/tmp/hs.db BOT_TOKEN=123:abc python tests/shift_handover_test.py
import json, asyncio, bot
from datetime import datetime, timedelta
FAIL, SENT = [], []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
class FB:
    async def send_message(self, chat_id=None, text=None, *a, **k): SENT.append((int(chat_id or 0), text or '')); return None
    def __getattr__(self, n):
        async def f(*a, **k): return None
        return f
def act(uid, p):
    ctx = bot._ShimContext(FB(), {}, uid=uid)
    asyncio.run(bot.handle_webapp_data(bot._ShimUpdate(FB(), uid, f'U{uid}', None, json.dumps(p)), ctx))
    return getattr(ctx, 'result', None) or {}
db = bot.get_db()
for i, n, b in ((1, 'C5', None), (2, 'Magic', None), (3, 'GC', 'global')):
    db.execute("INSERT OR REPLACE INTO branches (id,name,active,brand,group_chat_id) VALUES (?,?,1,?,?)", (i, n, b, f'-10{i}'))
cid = db.execute("INSERT INTO salary_categories (name,hourly_rate,active) VALUES ('Бариста',20000,1)").lastrowid
for u, n, r, b, d in ((1, 'Owner', 'owner', 1, 0), (9, 'Hasan', 'barista', 3, 1), (10, 'Akmal', 'barista', 1, 0), (11, 'Karina', 'barista', 1, 0), (12, 'GlobalOnly', 'barista', 3, 0)):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,branch_id,approved,authorized,dual_brand,salary_cat_id) VALUES (?,?,?,?,1,1,?,?)", (u, n, r, b, d, cid))
now = datetime.now(bot.TZ).replace(tzinfo=None)
bot.op_cfg_save(db, {'on': 1, 'auto': 0, 'windows': {'1': [{'s': (now - timedelta(hours=3)).strftime('%H:%M'), 'e': (now + timedelta(hours=6)).strftime('%H:%M')}]}}) if hasattr(bot, 'op_cfg_save') else None
def op(uid, h, bid=1):
    st = now - timedelta(hours=h)
    i = db.execute("INSERT INTO shifts (user_id,hours,total,date,period,created_at,start_time,branch_id,shift_role,rate) VALUES (?,0,0,?,?,?,?,?,'barista',26000)",
                   (uid, st.strftime('%Y-%m-%d'), st.strftime('%Y-%m'), st.isoformat(), st.isoformat(), bid)).lastrowid
    db.commit(); return i
row = lambda i: db.execute("SELECT * FROM shifts WHERE id=?", (i,)).fetchone()
so = op(1, 2.5); s11 = op(11, 1, 2)
g = db.execute("INSERT INTO guests (name,branch_id) VALUES ('Али',1)").lastrowid
db.execute("INSERT INTO guest_tx (guest_id,kind,amount,branch_id,by_id,by_name,at,shift_id) VALUES (?,'debt',30000,1,1,'Owner',?,?)", (g, now.isoformat(), so)); db.commit()
P = {x['n']: x for x in bot.handover_peers(db, 1)}
check(set(P) == {'Hasan', 'Akmal', 'Karina'} and P['Karina']['el'] == 'Magic' and not P['Hasan']['on'], f'liste: vardiyada OLMAYANLAR da var ({P})')
check(act(10, {'action': 'shift_handover', 'target': 9}).get('ok') is False, 'yalnız owner')
check(act(1, {'action': 'shift_handover', 'target': 11}).get('ok') is False and row(so)['end_time'] is None, 'başka şubede açık vardiyası olana devredilmez')
check(act(1, {'action': 'shift_handover', 'target': 12}).get('ok') is False, 'başka franchise çalışanına devredilmez')
SENT.clear()
r = act(1, {'action': 'shift_handover', 'target': 9})
o, h = row(so), bot.get_active_shift(db, 9)
check(r.get('ok') and o['end_time'] and h is not None, f'tek dokunuş: benimki kapandı, Hasan\'ınki açıldı ({r})')
check(h['start_time'] == o['end_time'] and h['branch_id'] == 1 and h['rate'] == 20000, 'aynı an, aynı şube, Hasan\'ın kendi ставкаsı')
check(o['par_light'] == 1 and o['hours'] > 0 and o['hourly_pay'] > 0 and not o['bonus'], 'bana yalnız saatlerim')
check(bot.get_active_shift(db, 1) is None and bot.acting_branch_id(db, 9) == 1 and bot.view_brand(db, 9) == 'caffelito', 'Hasan\'ın ekranı bu şubeye geçti')
check(any(c == 9 and 'открыта' in t for c, t in SENT) and sum(c == -101 for c, t in SENT) == 1, 'Hasan\'a ve gruba birer mesaj')
check(db.execute("SELECT COUNT(*) FROM opening_delays WHERE user_id=9").fetchone()[0] == 0, 'Hasan\'a geç kalma cezası yok')
check(len(bot.gdebt_shift_rows(db, 9, h['id'])) == 1, 'misafir borcu Hasan\'ın kapanışına geçti')
drinks = {'ml300': 20, 'ml400': 10}; full = bot.calc_bonus(drinks, bot.get_prices(db))
n0 = db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0]
act(9, {'action': 'shift_end', 'drinks': drinks})
act(9, {'action': 'cash_report', 'branch_id': 1, 'cups': [{'n': 'Стакан 300', 'b': 100, 'r': 0, 'o': 80, 's': 20}], 'expenses': [], 'daily_pay': full})
h = row(h['id'])
check(h['end_time'] and h['bonus'] == full and not row(so)['bonus'], f'bardakları Hasan kapattı, bonusun tamamı onun ({h["bonus"]}/{full})')
check(db.execute("SELECT COUNT(*) FROM cashreports").fetchone()[0] == n0 + 1, 'kasa raporu Hasan\'dan')
# Hasan vardiyasını ÖNCEDEN açmışsa da tek dokunuşta her şey ona geçer
s3 = op(1, 4); h3 = op(9, 1); st3 = row(h3)['start_time']
db.execute("INSERT INTO guest_tx (guest_id,kind,amount,branch_id,by_id,by_name,at,shift_id) VALUES (?,'debt',5000,1,1,'Owner',?,?)", (g, now.isoformat(), s3)); db.commit()
check([x['on'] for x in bot.handover_peers(db, 1) if x['id'] == 9] == [1], 'listede «vardiyada» diye çıkar')
r = act(1, {'action': 'shift_handover', 'target': 9})
check(r.get('ok') and row(s3)['end_time'] and row(s3)['par_light'] == 1 and row(s3)['hourly_pay'] > 0, 'önceden açmış: benimki kapandı')
check(bot.get_active_shift(db, 9)['id'] == h3 and row(h3)['start_time'] == st3, 'Hasan\'ın kendi vardiyası aynen sürüyor, ikinci vardiya açılmadı')
check(len(bot.gdebt_shift_rows(db, 9, h3)) == 1, 'misafir borcu ona geçti')
act(9, {'action': 'shift_end', 'drinks': drinks})
check(row(h3)['end_time'] and row(h3)['bonus'] == full and not row(s3)['bonus'], 'bardaklar ve bonus tamamen onun')
# erken geldiği için başlangıcı plana (ileri saate) çekilmişse: devir anından işler
s4 = op(1, 4); h4 = op(9, -3)
r = act(1, {'action': 'shift_handover', 'target': 9})
check(r.get('ok') and row(h4)['start_time'] == row(s4)['end_time'], 'plana çekilmiş başlangıç devir anına alındı')
db.execute("UPDATE shifts SET end_time=start_time WHERE end_time IS NULL"); db.commit()
# açılamazsa benimki açık kalır
s2 = op(1, 1); keep = dict(row(s2)); real = bot.start_shift
def boom(*a, **k): raise RuntimeError('x')
bot.start_shift = boom
r = act(1, {'action': 'shift_handover', 'target': 10}); bot.start_shift = real
check(r.get('ok') is False and dict(row(s2)) == keep and bot.get_active_shift(db, 10) is None, 'hata olursa vardiyam olduğu gibi açık kalır')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
