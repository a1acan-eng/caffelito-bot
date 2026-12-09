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
# ESKİ format: kasa raporu silinmiş, bonus payments'ta kalmış (vardiya bonusu = tutar, kapanışa yakın)
db.execute("INSERT INTO shifts (user_id,start_time,end_time,hours,bonus,period,branch_id) VALUES (10,'2026-09-10T08:00:00','2026-09-10T20:00:00',12,30000,'2026-09',1)")
db.execute("INSERT INTO payments (user_id,amount,paid_at,paid_by,period,kind) VALUES (10,30000,'2026-09-10T20:05:00',10,'2026-09','pay')")
# Kasa raporu DURAN eski ödeme (aynı an + tutar) — çift sayılmamalı
db.execute("INSERT INTO payments (user_id,amount,paid_at,paid_by,period,kind) VALUES (10,40000,'2026-11-20T23:00:00',10,'2026-11','pay')")
# Owner'ın elle maaş ödemesi — bonus DEĞİL
db.execute("INSERT INTO payments (user_id,amount,paid_at,paid_by,period,kind) VALUES (10,500000,'2026-11-25T12:00:00',1,'2026-11','pay')")
db.commit()
r = bot.daily_bonus_report(db, 'caffelito')
check(r['dbon_total'] == 177300, f"Caffelito toplam 177.300 — eski kayıt dahil, çift yok ({r['dbon_total']})")
mo = {m['m']: (m['sum'], m['n']) for m in r['dbon_mo']}
check(mo == {'2026-09': (30000, 1), '2026-11': (90000, 2), '2026-12': (57300, 1)}, f'ay ay toplam {mo}')
check(r['dbon_mo'][0]['m'] == '2026-12', 'en yeni ay üstte')
check(all(x['amount'] > 0 for x in r['dbon']) and len(r['dbon']) == 4, 'sıfır bonus listede yok, Global yok')
r1 = bot.daily_bonus_report(db, 'caffelito', recent_months=1)
check(r1['dbon_loaded'] == ['2026-12'] and len(r1['dbon']) == 1 and len(r1['dbon_mo']) == 3, 'payload yalnız son ayların satırları, toplamlar hepsi')
old = bot.daily_bonus_month(db, 'caffelito', '2026-09')
check(len(old) == 1 and old[0]['src'] == 'pay' and old[0]['amount'] == 30000, f'eski ay isteğe göre geliyor {old}')
# Paralel: 08.12 kasasından çıkan 57.300 iki kişiye bölündü → satırda kimin aldığı görünür
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (30,'Karina','barista',1,1,1)")
_a = db.execute("INSERT INTO shifts (user_id,start_time,end_time,hours,bonus,period,branch_id) VALUES (10,'2026-12-08T12:00:00','2026-12-08T22:55:00',11,28650,'2026-12',1)").lastrowid
db.execute("INSERT INTO shifts (user_id,start_time,end_time,hours,bonus,period,branch_id,par_by,par_light) VALUES (30,'2026-12-08T12:00:00','2026-12-08T20:00:00',8,28650,'2026-12',1,?,1)", (_a,))
db.commit()
_x = [x for x in bot.daily_bonus_report(db, 'caffelito')['dbon'] if x['amount'] == 57300][0]
check(_x.get('split') == [['Ubay', 28650], ['Karina', 28650]], f"bölüşüm satırda: {_x.get('split')}")
g = bot.daily_bonus_report(db, 'global')
check(g['dbon_total'] == 99000, f"Global ayrı ({g['dbon_total']})")
pl = bot.build_hash_payload(db, 1, 'Boss')
rep = json.loads(unquote([p for p in pl.split('&') if p.startswith('rep=')][0][4:]))
check(rep.get('dbon_total') == 177300 and len(rep.get('dbon_mo') or []) == 3, f"payload rep.dbon ({rep.get('dbon_total')})")
pl2 = bot.build_hash_payload(db, 10, 'Ubay')
rep2 = json.loads(unquote([p for p in pl2.split('&') if p.startswith('rep=')][0][4:]))
check('dbon' not in rep2, 'barista payloadında yok')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
