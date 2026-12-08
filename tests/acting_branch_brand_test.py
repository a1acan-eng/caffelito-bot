# Oturum şubesi kendi franchise'ından değilse yok sayılır (owner 2026-12-09, Элегант / Karina).
import json, bot
from datetime import datetime, timedelta
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since','2020-01-01T03:00:00')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,brand) VALUES (1,'C5',1,'caffelito')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,brand) VALUES (5,'Global Coffee',1,'global')")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (6,'Karina','barista',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (20,'Элегант','barista',1,1,5)")
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('cur_branch_20','1')")
db.commit()
now = datetime.now(bot.TZ).replace(tzinfo=None)
bot.start_shift(db, 6, custom_start=(now - timedelta(hours=2)).isoformat(), branch_id=1)
check(bot.acting_branch_id(db, 20) == 5, f"Global çalışanı eski C5 oturumuyla bile Global'da ({bot.acting_branch_id(db, 20)})")
check(not any(r['nm'] == 'Karina' for r in bot.on_now_rows(db, 20)), "Сейчас на смене: Caffelito'dan Karina görünmez")
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('cur_branch_1','5')"); db.commit()
check(bot.acting_branch_id(db, 1) == 5, 'owner franchise seçebilir (Global şubesi)')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
