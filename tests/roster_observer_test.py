# Takip edenler (наблюдатель) График satırlarında yok (owner 2026-11-30).
# Çalıştırma: rm -f /tmp/ro.db; PYTHONPATH=. DB_PATH=/tmp/ro.db BOT_TOKEN=123:abc python tests/roster_observer_test.py
import json, bot
from urllib.parse import unquote
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT INTO salary_categories (name,hourly_rate,active,slot_role) VALUES ('Шеф',0,1,'observer')")
oc = db.execute("SELECT MAX(id) FROM salary_categories").fetchone()[0]
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (5,'Ubay','barista',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id,salary_cat_id) VALUES (8,'Caffelito C5','barista',1,1,1,?)", (oc,))
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (9,'Obs','observer',1,1,1)")
db.commit()
P = {}
for part in bot.build_hash_payload(db, 1, 'Owner').split('&'):
    k, _, v = part.partition('=')
    try: P[k] = json.loads(unquote(v))
    except Exception: P[k] = unquote(v)
ids = {r['id'] for r in P['roster']}
check(5 in ids and 1 in ids, 'barista ve owner listede')
check(8 not in ids and 9 not in ids, f'takip edenler (şef kategorisi / observer rolü) listede yok ({sorted(ids)})')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
