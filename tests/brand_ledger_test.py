# Franchise başına ayrı maaş defteri (owner 2026-11-29): Global'a geçen kişinin Caffelito'daki
# alacağı Caffelito'da kalır, Global sıfırdan başlar; ödemeler ekrandaki franchise'a yazılır.
# Çalıştırma: rm -f /tmp/bl.db; PYTHONPATH=. DB_PATH=/tmp/bl.db BOT_TOKEN=123:abc python tests/brand_ledger_test.py
import json, asyncio, bot
from urllib.parse import unquote
from datetime import datetime, timedelta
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
def card(uid, who):
    return {b['id']: b for b in pay(uid)['baristas']}.get(who)
def view(b):
    db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('brand_view_1', ?)", (b,)); db.commit()
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since', '2020-01-01T03:00:00')")  # bu test defter başlangıcıyla ilgilenmez
for i, n in ((1, 'C5'), (3, 'Черняевка')):
    db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (?,?,1,?,?)", (i, n, f'-10{i}', i))
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (7,'Xasanbey','barista',1,1,1)")
now = datetime.now(bot.TZ).replace(tzinfo=None)
per = now.strftime('%Y-%m')
def shift(uid, bid, hp, when):
    db.execute("INSERT INTO shifts (user_id,hours,hourly_pay,total,date,period,created_at,start_time,end_time,branch_id,shift_role,rate) "
               "VALUES (?,8,?,?,?,?,?,?,?,?,'barista',10000)",
               (uid, hp, hp, when.strftime('%Y-%m-%d'), per, when.isoformat(), when.isoformat(), (when + timedelta(hours=8)).isoformat(), bid))
    db.commit()
# Ay içinde Caffelito'da çalıştı, kısmen ödendi, bir cezası var
early = now - timedelta(hours=30)
shift(7, 1, 1000000, early)
db.execute("INSERT INTO payments (user_id,amount,period,paid_by,paid_by_name,paid_at) VALUES (7,300000,?,1,'O',?)", (per, (early + timedelta(hours=9)).isoformat()))
db.execute("INSERT INTO fines (user_id,amount,reason,period,added_by,created_at) VALUES (7,50000,'опоздание',?,1,?)", (per, (early + timedelta(hours=1)).isoformat()))
db.commit()
check(card(1, 7)['net'] == 650000, f"geçişten önce: Caffelito alacağı 650.000 ({card(1, 7)['net']})")
# Şube Global'a taşınır, kişi de oraya atanır
act(1, {'action': 'branch_brand_set', 'branch_id': 3, 'brand': 'global'})
act(1, {'action': 'assign_branch', 'target': 7, 'branch_id': 3})
check(bot.user_home_brand(db, 7) == 'global', 'Xasanbey Global\'da')
check(db.execute("SELECT COUNT(*) FROM brand_moves WHERE user_id=7").fetchone()[0] == 1, 'geçiş anı kaydedildi')
c = card(1, 7)
check(c and c['net'] == 650000 and c['h'] == 8 and c['paid'] == 300000 and c['f'] == 50000,
      f"Caffelito ekranı: eski alacak, ödeme ve ceza Caffelito'da kaldı ({c and (c['net'], c['h'], c['paid'], c['f'])})")
view('global')
g = card(1, 7)
check(g and g['net'] == 0 and g['h'] == 0 and g['paid'] == 0 and g['f'] == 0 and not g['pays'] and not g['recent'],
      f"Global ekranı sıfırdan başlar ({g and (g['net'], g['h'], g['paid'], g['f'])})")
# Global'da bir vardiya
shift(7, 3, 250000, now - timedelta(hours=9))
g = card(1, 7)
check(g['net'] == 250000 and g['h'] == 8 and g['sc'] == 1, f"Global vardiyası yalnız Global'da ({g['net']}, {g['h']})")
# Owner Caffelito ekranından eski alacağı öder → Caffelito'ya yazılır
view('caffelito')
# İki yüzlü kart: alacağı varken Caffelito listesinde görünür, ön yüz kendi franchise'ı (Global)
c = card(1, 7)
check(c and c.get('hb') == 'global' and isinstance(c.get('hx'), dict) and c['hx']['sc'] == 1 and c['hx']['h'] == 8,
      f"Caffelito listesinde Xasanbey: ön yüz Global (hb={c and c.get('hb')}, hx={c and c.get('hx')})")
act(1, {'action': 'pay', 'target': 7, 'period': per})
row = db.execute("SELECT amount, brand FROM payments WHERE user_id=7 ORDER BY id DESC LIMIT 1").fetchone()
check(row['amount'] == 650000 and row['brand'] == 'caffelito', f"Caffelito'dan ödeme: tam Caffelito alacağı, damga caffelito ({tuple(row)})")
check(card(1, 7) is None, "Caffelito alacağı kapandı → Caffelito listesinden düştü (owner 2026-12-11)")
check(bot.calc_summary(db, 7, per, brand='caffelito')['net'] == 0, 'Caffelito defteri 0')
view('global')
check(card(1, 7)['net'] == 250000, 'Global alacağı etkilenmedi')
# Global ekranından ceza → Global'a yazılır
act(1, {'action': 'fine', 'targets': [7], 'amount': 20000, 'reason': 'тест'})
fr = db.execute("SELECT amount, brand FROM fines WHERE user_id=7 ORDER BY id DESC LIMIT 1").fetchone()
check(fr and fr['brand'] == 'global', f"Global ekranından ceza Global damgalı ({fr and tuple(fr)})")
check(card(1, 7)['net'] == 230000, f"Global alacağı cezayı düşer ({card(1, 7)['net']})")
act(1, {'action': 'pay', 'target': 7, 'period': per})
row = db.execute("SELECT amount, brand FROM payments WHERE user_id=7 ORDER BY id DESC LIMIT 1").fetchone()
check(row['amount'] == 230000 and row['brand'] == 'global', f"Global'dan ödeme yalnız Global alacağı ({tuple(row)})")
view('caffelito')
check(card(1, 7) is None and bot.calc_summary(db, 7, per, brand='caffelito')['net'] == 0, 'Caffelito tarafı yine 0, listede yok')
# Süzgeçsiz (bot komutları, eski hesaplar) toplam: tüm kayıtlar
s = bot.calc_summary(db, 7, per, brand='*')
check(s['net'] == 0 and s['hours'] == 16, f"toplam defter tutarlı ({s['net']}, {s['hours']})")
# Barista kendi ekranında yalnız Global'ı görür
P = pay(7)
sm = P.get('summary') or {}
check(isinstance(sm, dict) and sm.get('hours') == 8, f"barista: kendi özeti yalnız Global ({sm.get('hours') if isinstance(sm, dict) else sm})")
view('global')
check(card(1, 7).get('hb') is None, 'Global listesinde kendi franchise\'ı — tek yüz')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
