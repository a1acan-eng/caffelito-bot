# Franchise: Caffelito ve Global Coffee ayrı (owner 2026-11-29).
# Çalıştırma: rm -f /tmp/br.db; PYTHONPATH=. DB_PATH=/tmp/br.db BOT_TOKEN=123:abc python tests/brand_test.py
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
bot.get_db()
db = bot.get_db()
for i, n, g in ((1, 'C5', '-101'), (2, 'Magic', '-102'), (3, 'Global Coffee', '-103')):
    db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (?,?,1,?,?)", (i, n, g, i))
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
for u, n, b in ((5, 'Akmal', 1), (6, 'Karina', 1), (11, 'Gulnora', 3), (12, 'Sardor', 3)):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (?,?,'barista',1,1,?)", (u, n, b))
now = datetime.now(bot.TZ).replace(tzinfo=None)
for u, b in ((6, 1), (12, 3)):
    # Bu ay içinde kalsın (ayın 1'inde «dün» geçen aya düşüp testi bozuyordu).
    st = now - timedelta(hours=10)
    if st.month != now.month:
        st = now.replace(day=1, hour=0, minute=1, second=0, microsecond=0)
    db.execute("INSERT INTO shifts (user_id,hours,total,date,period,created_at,start_time,end_time,branch_id,shift_role,rate) VALUES (?,8,96000,?,?,?,?,?,?,'barista',12000)",
               (u, st.strftime('%Y-%m-%d'), st.strftime('%Y-%m'), st.isoformat(), st.isoformat(), (st + timedelta(hours=8)).isoformat(), b))
db.commit()
# önce: franchise ayarlanmamış → hepsi caffelito
P = pay(1)
check(P['brand'] == 'caffelito' and len(P['branches']) == 3, 'varsayılan: her şey Caffelito')
r = act(5, {'action': 'branch_brand_set', 'branch_id': 3, 'brand': 'global'})
check(r and not r.get('ok'), 'barista franchise değiştiremez')
check(act(1, {'action': 'branch_brand_set', 'branch_id': 3, 'brand': 'global'}).get('ok'), 'Global Coffee → global')
# Global'a geçtikten SONRA yazılan ceza Global'ındır (öncekiler Caffelito'da kalır).
db.execute("INSERT INTO fines (user_id,amount,reason,period,added_by,created_at) VALUES (12,50000,'G',?,1,?)",
           (now.strftime('%Y-%m'), (now + timedelta(minutes=1)).isoformat()))
db.commit()
P = pay(1)
check([b['name'] for b in P['branches']] == ['C5', 'Magic'], f"owner Caffelito'da: Global şubesi yok ({[b['name'] for b in P['branches']]})")
check({b['id'] for b in P['baristas']} == {1, 5, 6}, f"çalışanlar: Global'dakiler yok ({[b['n'] for b in P['baristas']]})")
check({s['uid'] for s in P['rep']['shifts']} == {6} and {f['uid'] for f in P['rep']['fines']} == set(), 'rapor: Global vardiya/ceza yok')
check(len(P['branches_x']) == 3, 'Между филиалами için tüm şubeler ayrıca var')
check({b['id']: b['brand'] for b in P['branches_x']} == {1: 'caffelito', 2: 'caffelito', 3: 'global'},
      f"branches_x franchise işaretini taşır ({[(b['id'], b['brand']) for b in P['branches_x']]})")
# Barista Caffelito ekranından Global şubesine geçirilir → Caffelito listesinden çıkar
act(1, {'action': 'assign_branch', 'target': 6, 'branch_id': 3})
_kb = {b['id']: b for b in pay(1)['baristas']}
check(bot.user_home_brand(db, 6) == 'global' and 6 in _kb and _kb[6]['h'] == 8,
      'Karina Global\'a geçti; Caffelito\'daki 8 saatlik alacağı Caffelito listesinde kaldı')
check(bot.calc_summary(db, 6, None, brand='global')['hours'] == 0 and bot.calc_summary(db, 6, None, brand='caffelito')['hours'] == 8,
      'Global defteri sıfırdan başlar, Caffelito defteri eski vardiyayı tutar')
check(bot.calc_summary(db, 6, None, brand='*')['hours'] == 8, 'süzgeçsiz toplam değişmedi')
act(1, {'action': 'assign_branch', 'target': 6, 'branch_id': 1})
check(6 in {b['id'] for b in pay(1)['baristas']}, 'geri alındı')
# Global'a geçiş: PIN yok → reddedilir
r = act(1, {'action': 'brand_switch', 'brand': 'global', 'pin': '1234'})
check(r and not r.get('ok') and r.get('need_pin'), 'PIN yokken geçiş: önce PIN')
check(act(1, {'action': 'brand_pin_set', 'pin': '12'}).get('ok') is False, 'kısa PIN reddedilir')
check(act(1, {'action': 'brand_pin_set', 'pin': '4321'}).get('ok'), 'PIN kuruldu')
check(act(1, {'action': 'brand_pin_set', 'pin': '9999', 'old': '0000'}).get('ok') is False, 'eski PIN yanlışsa değiştirilemez')
check(act(1, {'action': 'brand_switch', 'brand': 'global', 'pin': '1111'}).get('ok') is False, 'yanlış PIN')
check(act(1, {'action': 'brand_switch', 'brand': 'global', 'pin': '4321'}).get('ok'), 'doğru PIN → Global')
P = pay(1)
check(P['brand'] == 'global' and [b['name'] for b in P['branches']] == ['Global Coffee'], 'owner Global görünümü: yalnız Global şubesi')
check({b['id'] for b in P['baristas']} == {1, 11, 12}, f"Global çalışanları ({[b['n'] for b in P['baristas']]})")
check({s['uid'] for s in P['rep']['shifts']} == {12} and {f['uid'] for f in P['rep']['fines']} == {12}, 'Global raporu')
check(bot.acting_branch_id(db, 1) == 3, 'owner çalıştığı şube Global oldu')
check(act(1, {'action': 'brand_switch', 'brand': 'caffelito'}).get('ok') and pay(1)['brand'] == 'caffelito', 'Caffelito\'ya dönüş PIN\'siz')
# çalışanlar: kendi franchise'ı
P = pay(12)
check(P['brand'] == 'global' and [b['name'] for b in P['branches']] == ['Global Coffee'], 'Global çalışanı yalnız Global görür')
P = pay(5)
check(P['brand'] == 'caffelito' and 'Global Coffee' not in [b['name'] for b in P['branches']], 'Caffelito çalışanı Global görmez')
r = act(5, {'action': 'brand_switch', 'brand': 'global', 'pin': '4321'})
check(r and not r.get('ok'), 'çalışan geçiş yapamaz')
# Global'da açılan şube Global olur
act(1, {'action': 'brand_switch', 'brand': 'global', 'pin': '4321'})
act(1, {'action': 'create_branch', 'name': 'Global 2'})
check(bot.branch_brand(db, db.execute("SELECT id FROM branches WHERE name='Global 2'").fetchone()[0]) == 'global', 'Global görünümünde açılan şube Global')
# Global: saatlik ücret, bardak bonusu yok, 7/24 (owner 2026-11-29)
check(int(db.execute("SELECT unpaid_win FROM branches WHERE id=3").fetchone()[0]) == 0, 'Global şubesi 7/24: gece kesintisi yok')
st = now - timedelta(hours=10)
db.execute("INSERT INTO shifts (user_id,hours,total,date,period,created_at,start_time,branch_id,shift_role,rate) VALUES (11,0,0,?,?,?,?,3,'barista',12000)",
           (st.strftime('%Y-%m-%d'), st.strftime('%Y-%m'), st.isoformat(), st.isoformat()))
db.commit()
r = bot.end_shift(db, 11, {'ml300': 40, 'ml400': 20})
check(r and int(r['bonus']) == 0 and abs(float(r['hours']) - 10) < 0.05, f"Global kapanış: bonus 0, 10 saat tam ({r and r['bonus']}, {r and r['hours']})")
row = db.execute("SELECT drinks FROM shifts WHERE user_id=11 ORDER BY id DESC").fetchone()
check('ml300' in (row[0] or ''), 'bardaklar yine kaydedildi')
# Sipariş listesi franchise başına ayrı (owner 2026-11-29): Global'a Caffelito'nun ürünleri gitmez.
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('order_catalog', ?)", (json.dumps([{"id": "c1", "n": "Кофе", "items": [{"id": "i1", "n": "Зерно"}]}]),))
db.commit()
check(act(1, {'action': 'brand_switch', 'brand': 'caffelito'}).get('ok') and pay(1)['order_catalog'][0]['n'] == 'Кофе',
      'Caffelito ekranı kendi listesini görür')
check(act(1, {'action': 'brand_switch', 'brand': 'global', 'pin': '4321'}).get('ok'), 'Global\'a geçildi')
check(pay(1)['order_catalog'] == [], 'Global sipariş listesi boş (Caffelito kopyalanmadı)')
act(1, {'action': 'order_catalog_save', 'catalog': [{"id": "g1", "n": "Global", "items": [{"id": "x", "n": "Сироп"}]}]})
_cf = json.loads(db.execute("SELECT val FROM meta WHERE k='order_catalog'").fetchone()['val'])
_gl = json.loads(db.execute("SELECT val FROM meta WHERE k='order_catalog_global'").fetchone()['val'])
check(_cf[0]['n'] == 'Кофе' and _gl[0]['n'] == 'Global', 'Global ekranında kaydedilen liste ayrı anahtara gitti, Caffelito\'nunki değişmedi')
check(pay(1)['order_catalog'][0]['n'] == 'Global', 'Global ekranı kendi listesini görür')
# Maaş kategorileri franchise'a ayrılır (owner 2026-11-29): Global'da yalnız Global + şef.
for nm, sr in (('Бариста Категория 1', 'barista'), ('GLOBAL COFFEE', 'barista'), ('Шеф', 'observer')):
    db.execute("INSERT INTO salary_categories (name,hourly_rate,active,slot_role) VALUES (?,10000,1,?)", (nm, sr))
db.commit()
bot.salcat_brand_mig(db)
check(sorted(c['name'] for c in pay(1)['sal_cats']) == ['GLOBAL COFFEE', 'Шеф'], f"Global kategorileri: {[c['name'] for c in pay(1)['sal_cats']]}")
act(1, {'action': 'salcat_save', 'name': 'Global Ночь', 'rate': 30000, 'slot_role': 'barista'})
check('Global Ночь' in [c['name'] for c in pay(1)['sal_cats']], 'Global ekranında açılan kategori Global\'da')
act(1, {'action': 'brand_switch', 'brand': 'caffelito'})
_cn = [c['name'] for c in pay(1)['sal_cats']]
check('Бариста Категория 1' in _cn and 'Шеф' in _cn and 'GLOBAL COFFEE' not in _cn and 'Global Ночь' not in _cn, f"Caffelito kategorileri: {_cn}")
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
