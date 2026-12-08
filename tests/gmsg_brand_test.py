# «Сообщения в группах» franchise'a göre ayrı (owner 2026-12-09).
import bot
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO branches (id,name,active,brand,group_chat_id) VALUES (1,'C5',1,'caffelito','-101')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,brand,group_chat_id) VALUES (2,'Magic',1,'caffelito','-102')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,brand,group_chat_id) VALUES (5,'Global Coffee',1,'global','-105')")
for cid, tx in ((-101, 'C5 отчёт'), (-102, 'Magic отчёт'), (-105, 'Global отчёт')):
    db.execute("INSERT INTO sent_msgs (chat_id,message_id,text,created_at) VALUES (?,1,?,'2026-12-08T10:00:00')", (cid, tx))
db.commit()
g = [x[4] for x in bot.gmsg_list(db, brand='global')]
c = [x[4] for x in bot.gmsg_list(db, brand='caffelito')]
check(g == ['Global отчёт'], f'Global: yalnız kendi grubu {g}')
check(sorted(c) == ['C5 отчёт', 'Magic отчёт'], f'Caffelito: iki şube {c}')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
