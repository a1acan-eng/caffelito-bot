# «Дневной бонус» raporda: ay ay toplam + tüm zamanlar (owner 2026-12-09).
import json, bot
from urllib.parse import unquote
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO branches (id,name,active,brand) VALUES (1,'C5',1,'caffelito')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,brand) VALUES (7,'G1',1,'global')")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Boss','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (10,'Ubay','barista',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (20,'Gio','barista',1,1,7)")
for uid, per, at, dp, bid in ((10, '2026-11', '2026-11-20T23:00:00', 40000, 1),
                              (10, '2026-11', '2026-11-21T23:00:00', 50000, 1),
                              (10, '2026-12', '2026-12-08T23:00:00', 57300, 1),
                              (10, '2026-12', '2026-12-08T23:30:00', 0, 1),
                              (20, '2026-12', '2026-12-08T23:00:00', 99000, 7)):
    db.execute("INSERT INTO cashreports (user_id,user_name,date,period,created_at,daily_pay,branch_id) VALUES (?,?,?,?,?,?,?)",
               (uid, 'x', at[:10], per, at, dp, bid))
db.commit()
r = bot.daily_bonus_report(db, 'caffelito')
check(r['dbon_total'] == 147300, f"Caffelito toplam 147.300 ({r['dbon_total']})")
mo = {m['m']: (m['sum'], m['n']) for m in r['dbon_mo']}
check(mo == {'2026-11': (90000, 2), '2026-12': (57300, 1)}, f'ay ay toplam {mo}')
check(r['dbon_mo'][0]['m'] == '2026-12', 'en yeni ay üstte')
check(all(x['amount'] > 0 for x in r['dbon']) and len(r['dbon']) == 3, 'sıfır bonus listede yok, Global yok')
g = bot.daily_bonus_report(db, 'global')
check(g['dbon_total'] == 99000, f"Global ayrı ({g['dbon_total']})")
pl = bot.build_hash_payload(db, 1, 'Boss')
rep = json.loads(unquote([p for p in pl.split('&') if p.startswith('rep=')][0][4:]))
check(rep.get('dbon_total') == 147300 and len(rep.get('dbon_mo') or []) == 2, f"payload rep.dbon ({rep.get('dbon_total')})")
pl2 = bot.build_hash_payload(db, 10, 'Ubay')
rep2 = json.loads(unquote([p for p in pl2.split('&') if p.startswith('rep=')][0][4:]))
check('dbon' not in rep2, 'barista payloadında yok')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
