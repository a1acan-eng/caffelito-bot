# «Мой профиль» verisi (owner 2026-12-07): bu ay, programım, başarılar.
import json, bot
from datetime import datetime, timedelta
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since','2020-01-01T03:00:00')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,sort_order) VALUES (1,'C5',1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id,created_at) VALUES (6,'Karina','barista',1,1,1,'2026-09-01T10:00:00')")
db.execute("INSERT INTO shift_templates (code,branch_id,start_t,end_t,active,sort_order) VALUES ('C5D',1,'07:00','17:30',1,1)")
db.commit()
now = datetime.now(bot.TZ).replace(tzinfo=None)
bot.start_shift(db, 6, custom_start=(now - timedelta(hours=9)).isoformat(), branch_id=1)
bot.end_shift(db, 6, {'ml400': 60})
d = now.date() + timedelta(days=1); wk = (d - timedelta(days=d.weekday())).isoformat()
db.execute("INSERT INTO shift_grid (week_key,day,user_id,code) VALUES (?,?,?,?)", (wk, d.weekday(), 6, 'C5D'))
db.commit()
P = bot.my_profile(db, 6)
check(P['since'] == '2026-09-01', f"с нами с: {P['since']}")
check(P['m']['n'] == 1 and P['m']['cups'] == 60 and P['m']['late'] == 0, f"bu ay: {P['m']}")
check(P['next'] and P['next'][0]['d'] == d.isoformat() and '07:00–17:30' in P['next'][0]['t'], f"programım: {P['next']}")
check(any('Рекорд: 60' in a['t'] for a in P['ach']) and any('мес. в команде' in a['t'] for a in P['ach']), f"başarılar: {[a['t'] for a in P['ach']]}")
check(P['branch'] == 'C5', 'şube')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
