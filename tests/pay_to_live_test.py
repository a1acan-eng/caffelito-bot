# Açık vardiyada ödeme sменщик gelince durur — canlı sayaç da (owner 2026-12-09).
import json, bot
from datetime import datetime, timedelta
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since','2020-01-01T03:00:00')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,unpaid_win) VALUES (1,'C5',1,0)")
for u, n in ((10, 'Ubay'), (11, 'Karina')):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (?,?,'barista',1,1,1)", (u, n))
now = datetime.now(bot.TZ).replace(tzinfo=None).replace(second=0, microsecond=0)
st = now - timedelta(hours=10)
pe = now - timedelta(hours=1)
db.execute("INSERT INTO shift_templates (code,branch_id,start_t,end_t,active,sort_order) VALUES ('D',1,?,?,1,1)",
           (st.strftime('%H:%M'), pe.strftime('%H:%M')))
d = st.date(); wk = (d - timedelta(days=d.weekday())).isoformat()
db.execute("INSERT INTO shift_grid (week_key,day,user_id,code) VALUES (?,?,10,'D')", (wk, d.weekday()))
db.commit()
s1 = bot.start_shift(db, 10, custom_start=st.isoformat(), branch_id=1)
check(bot.shift_pay_to_live(db, bot.get_active_shift(db, 10)) is None, 'sменщик yokken ödeme durmaz (×1,5 bekliyor)')
arr = now - timedelta(minutes=30)
bot.start_shift(db, 11, custom_start=arr.isoformat(), branch_id=1)
pt = bot.shift_pay_to_live(db, bot.get_active_shift(db, 10))
check(pt and pt['at'][:16] == arr.isoformat()[:16] and pt['by'] == 'Karina', f'sменщик geldi → ödeme gelişte durdu ({pt})')
s = bot.calc_summary(db, 10)
act = s['active']
check(act and act.get('pay_to') and act['pay_to']['at'][:16] == arr.isoformat()[:16], 'payload «active.pay_to» istemciye gidiyor')
sh = bot.end_shift(db, 10, {})
check(sh['pay_end'] and sh['pay_end'][:16] == arr.isoformat()[:16], f"kapanış da aynı saatte kesti ({sh['pay_end']})")
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
