# Franchise modülleri (owner 2026-11-30): avans/CPS/ceza/bahşiş her franchise'ta aç-kapa.
# Çalıştırma: rm -f /tmp/md.db; PYTHONPATH=. DB_PATH=/tmp/md.db BOT_TOKEN=123:abc python tests/modules_test.py
import json, asyncio, bot
from urllib.parse import unquote
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
class FB:
    async def send_message(self, *a, **k): return None
    def __getattr__(self, n):
        async def f(*a, **k): return None
        return f
def act(uid, p):
    ctx = bot._ShimContext(FB(), {}, uid=uid)
    asyncio.run(bot.handle_webapp_data(bot._ShimUpdate(FB(), uid, f'U{uid}', None, json.dumps(p)), ctx))
    return getattr(ctx, 'result', None)
def pay(uid):
    P = {}
    for part in bot.build_hash_payload(db, uid, f'U{uid}').split('&'):
        k, _, v = part.partition('=')
        try: P[k] = json.loads(unquote(v))
        except Exception: P[k] = unquote(v)
    return P
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order,brand) VALUES (3,'Черняевка',1,'-103',3,'global')")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (5,'Ubay','barista',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (7,'Xasanbey','barista',1,1,3)")
db.commit()
check(bot.brand_mods(db, 'caffelito') == {'adv': 1, 'cps': 1, 'fines': 1, 'tips': 1}, 'Caffelito: hepsi açık')
check(bot.brand_mods(db, 'global') == {'adv': 0, 'cps': 0, 'fines': 1, 'tips': 1}, 'Global: avans ve CPS kapalı')
check(pay(7)['mods']['adv'] == 0 and pay(5)['mods']['adv'] == 1, 'payload: çalışan kendi franchise modüllerini alır')
# Global çalışanı avans isteyemez
r = act(7, {'action': 'adv_request', 'amount': 300000})
check(r and r.get('mod_off') == 'adv', f"Global: avans isteği reddedildi ({r})")
check(db.execute("SELECT COUNT(*) FROM advances WHERE user_id=7").fetchone()[0] == 0, 'avans kaydı açılmadı')
# Caffelito çalışanında modül kapısı açık (işlem kendi kurallarına geçer)
r = act(5, {'action': 'adv_request', 'amount': 300000})
check(not (r and r.get('mod_off')), 'Caffelito: avans kapısı açık')
# Owner Global ekranında ceza yazar (açık), sonra kapatır → reddedilir
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('brand_view_1','global')"); db.commit()
n0 = db.execute("SELECT COUNT(*) FROM fines").fetchone()[0]
act(1, {'action': 'fine', 'targets': [7], 'amount': 10000, 'reason': 'тест'})
check(db.execute("SELECT COUNT(*) FROM fines").fetchone()[0] == n0 + 1, 'Global: ceza açıkken yazıldı')
r = act(5, {'action': 'mods_set', 'brand': 'global', 'key': 'fines', 'on': 0})
check(r and r.get('ok') is False, 'barista modül değiştiremez')
r = act(1, {'action': 'mods_set', 'brand': 'global', 'key': 'fines', 'on': 0})
check(r.get('ok') and r['mods']['fines'] == 0, 'owner Global cezalarını kapattı')
r = act(1, {'action': 'fine', 'targets': [7], 'amount': 10000, 'reason': 'тест'})
check(r and r.get('mod_off') == 'fines' and db.execute("SELECT COUNT(*) FROM fines").fetchone()[0] == n0 + 1, 'kapalıyken ceza reddedildi')
# Caffelito ekranında aynı işlem çalışır
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('brand_view_1','caffelito')"); db.commit()
act(1, {'action': 'fine', 'targets': [5], 'amount': 10000, 'reason': 'тест'})
check(db.execute("SELECT COUNT(*) FROM fines").fetchone()[0] == n0 + 2, 'Caffelito cezaları etkilenmedi')
# Otomatik açılış cezası: Caffelito'da ceza modülü kapalıysa yazılmaz
act(1, {'action': 'mods_set', 'brand': 'caffelito', 'key': 'fines', 'on': 0})
why = []
from datetime import datetime
sh = db.execute("INSERT INTO shifts (user_id,hours,drinks,date,period,created_at,start_time,branch_id,shift_role) VALUES (5,0,'{}','2026-11-30','2026-11',?,?,1,'barista')",
                (datetime.now().isoformat(), datetime.now().replace(hour=12).isoformat())).lastrowid
db.commit()
r = bot.op_register(db, db.execute("SELECT * FROM shifts WHERE id=?", (sh,)).fetchone(), why)
check(r is None and any('Штрафы' in w for w in why) or any('выключен' in w for w in why), f"açılış cezası yazılmadı ({why})")
act(1, {'action': 'mods_set', 'brand': 'caffelito', 'key': 'fines', 'on': 1})
check(bot.mod_on(db, 'caffelito', 'fines'), 'tekrar açıldı')
# Veri silinmez: Global cezası yerinde
check(db.execute("SELECT COUNT(*) FROM fines WHERE user_id=7").fetchone()[0] == 1, 'kapatmak eski kayıtları silmez')
# «Авансы» kapalı (owner 2026-12-13): çalışan istek atamaz, owner avansı KENDİSİ verir
act(1, {'action': 'mods_set', 'brand': 'caffelito', 'key': 'adv', 'on': 0})
r = act(5, {'action': 'adv_request', 'amount': 200000})
check(r and r.get('mod_off') == 'adv', f'avans kapalı: çalışan isteği reddedildi ({r})')
_n0 = db.execute("SELECT COUNT(*) FROM advances WHERE user_id=5").fetchone()[0]
act(1, {'action': 'adv_manual', 'target': 5, 'amount': 500000, 'n': 1, 'step': 10, 'note': 'Хасан'})
check(db.execute("SELECT COUNT(*) FROM advances WHERE user_id=5").fetchone()[0] == _n0 + 1, 'avans kapalı: owner özel avansı gerçekten verdi')
for _a in ('adv_instant', 'adv_grant', 'loan_grant'):
    r = act(1, {'action': _a, 'target': 5, 'amount': 100000, 'n': 1, 'step': 10})
    check(not (r and r.get('mod_off')), f'avans kapalı: owner «{_a}» kapıdan geçti ({r})')
r = act(5, {'action': 'adv_manual', 'target': 5, 'amount': 100000, 'n': 1, 'step': 10})
check(r and r.get('mod_off') == 'adv', 'avans kapalı: çalışan owner işlemini de yapamaz')
check(pay(5)['mods']['adv'] == 0, 'çalışanın ekranında avans kapalı')
act(1, {'action': 'mods_set', 'brand': 'caffelito', 'key': 'adv', 'on': 1})
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
