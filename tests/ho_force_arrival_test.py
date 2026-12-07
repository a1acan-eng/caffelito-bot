# Owner'ın başlattığı sменщик da «geldi» sayılır: 1. baristanın ×1,5'i durur, devir yapılabilir (owner 2026-12-07).
import json, asyncio, bot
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
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since','2020-01-01T03:00:00')")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized) VALUES (1,'Owner','owner',1,1)")
for u, n in ((10, 'Дамир'), (11, 'Hasan'), (12, 'Ali'), (13, 'Veli')):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,branch_id,approved,authorized) VALUES (?,?,'barista',1,1,1)", (u, n))
db.execute("INSERT OR REPLACE INTO branches (id, name, active) VALUES (1,'C5',1)")
db.commit()
now = datetime.now(bot.TZ).replace(tzinfo=None)
hm = lambda d: d.strftime('%H:%M')
st = now - timedelta(hours=8)
bot.op_cfg_save(db, {"handover_flow": 1, "extra_k": 1.5, "windows": {"1": [
    {"s": hm(st), "e": hm(now - timedelta(minutes=30))},
    {"s": hm(now - timedelta(minutes=60)), "e": hm(now + timedelta(hours=9))}]}})
db.commit()
cfg = bot.op_cfg(db)
# 1) Owner sменщикı başlatır
s1 = bot.start_shift(db, 10, custom_start=st.isoformat(), branch_id=1)
bot.ho_get_or_create(db, cfg, s1)
row = bot.ho_row_for_shift(db, s1['id'])
check(row is not None, 'devir satırı açıldı')
bot.ho_tick(db, now - timedelta(minutes=10), cfg)
check(bool(bot.ho_row_for_shift(db, s1['id'])['extra_from']), 'plan bitti, sменщик yok → ×1,5 başladı')
act(1, {'action': 'force_start_shift', 'target': 11, 'branch_id': 1})
row = bot.ho_row_for_shift(db, s1['id'])
check(row['b2_arrived_at'] and row['extra_to'], f"owner başlattı → geliş kaydedildi, ×1,5 durdu ({row['extra_min']} dk)")
check(0 < int(row['extra_min'] or 0) <= 35, 'fazla mesai yalnız plan bitişinden gelişe kadar')
# 2) Eski kayıt: geliş kaydedilmemiş → tik onarır
db.execute("DELETE FROM shifts"); db.execute("DELETE FROM handover"); db.commit()
s2 = bot.start_shift(db, 12, custom_start=st.isoformat(), branch_id=1)
bot.ho_get_or_create(db, cfg, s2)
bot.ho_tick(db, now - timedelta(minutes=10), cfg)
bot.start_shift(db, 13, custom_start=(now - timedelta(minutes=5)).isoformat(), branch_id=1)   # kancasız
check(not bot.ho_row_for_shift(db, s2['id'])['b2_arrived_at'], 'kancasız başlangıç: geliş yok (eski hata)')
bot.ho_tick(db, now, cfg)
row = bot.ho_row_for_shift(db, s2['id'])
check(row['b2_arrived_at'] and row['extra_to'], 'tik gelişi onardı → ×1,5 durdu')
# 3) Owner kendi vardiyasını plan bitmeden kapatabilir
db.execute("DELETE FROM shifts"); db.execute("DELETE FROM handover"); db.commit()
bot.op_cfg_save(db, {"handover_flow": 1, "windows": {"1": [
    {"s": hm(now - timedelta(minutes=30)), "e": hm(now + timedelta(hours=3))},
    {"s": hm(now + timedelta(hours=2)), "e": hm(now + timedelta(hours=9))}]}})
db.commit()
act(1, {'action': 'shift_start', 'branch_id': 1})
check(bot.get_active_shift(db, 1) is not None, 'owner vardiya açtı')
act(1, {'action': 'shift_end', 'drinks': {}, 'light': 0, 'note': ''})
check(bot.get_active_shift(db, 1) is None, 'owner kendi vardiyasını plan bitmeden kapattı (kilit yok)')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
