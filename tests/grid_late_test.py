# Geç kalma kişinin График saatine göre (owner 2027-01-02: «Ubay'ı 20:00'ye koydum, 20:00'de açtı, ceza kesildi»).
# Çalıştırma: rm -f /tmp/gl.db; PYTHONPATH=. DB_PATH=/tmp/gl.db BOT_TOKEN=123:abc python tests/grid_late_test.py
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
    return getattr(ctx, 'result', None) or {}
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO branches (id,name,active) VALUES (1,'C5',1)")
db.execute("INSERT OR REPLACE INTO branches (id,name,active) VALUES (2,'Magic',1)")
W = [{"s": "07:00", "e": "17:15"}, {"s": "16:45", "e": "03:00"}]
def cfg(**k):
    c = {"on": 1, "grace": 10, "per_hour": 60000, "auto": 0, "branches": [], "windows": {"1": W, "2": W}}; c.update(k)
    db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('opening_penalty', ?)", (json.dumps(c),))
    db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('op_grace_migrated','1')"); db.commit()
cfg()
for u, n, r in ((1, 'Owner', 'owner'), (10, 'Ubay', 'barista'), (11, 'Xuseyin', 'barista'), (12, 'Moxir', 'barista'), (13, 'Karina', 'barista')):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,branch_id,approved,authorized) VALUES (?,?,?,1,1,1)", (u, n, r))
for c, b, s, e in (('n20', 1, '20:00', '03:00'), ('d13', 1, '13:00', '20:00'), ('day', 1, '07:00', '17:15'), ('m7', 2, '07:00', '16:15')):
    db.execute("INSERT OR REPLACE INTO shift_templates (code,branch_id,start_t,end_t,active) VALUES (?,?,?,?,1)", (c, b, s, e))
D = (datetime.now(bot.TZ) - timedelta(days=3)).replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
def grid(u, code, d=D):
    mon = (d - timedelta(days=d.weekday())).date().isoformat()
    db.execute("INSERT OR REPLACE INTO shift_grid (week_key,day,user_id,code) VALUES (?,?,?,?)", (mon, d.weekday(), u, code)); db.commit()
def sh(u, hh, mm=0, bid=1, note='', day=0, par=None):
    if not par: db.execute("DELETE FROM shifts")   # önceki deneme «açık vardiya» muafiyeti vermesin
    st = D + timedelta(days=day, hours=hh, minutes=mm)
    i = db.execute("INSERT INTO shifts (user_id,hours,date,period,created_at,start_time,end_time,branch_id,shift_role,note,par_of) VALUES (?,0,?,?,?,?,?,?,'barista',?,?)",
                   (u, st.strftime('%Y-%m-%d'), st.strftime('%Y-%m'), st.isoformat(), st.isoformat(), (st + timedelta(hours=7)).isoformat(), bid, note, par)).lastrowid
    db.commit(); return db.execute("SELECT * FROM shifts WHERE id=?", (i,)).fetchone()
def late(s):
    r = bot.op_register(db, s); return r and (r['delay_min'], r['scheduled'][11:16])
check(late(sh(10, 20)) == (195, '16:45'), 'eski kural: График boşsa şube penceresi (hatanın kendisi)')
grid(10, 'n20')
check(late(sh(10, 20)) is None, 'График 20:00, 20:00\'de geldi → ceza yok')
check(late(sh(10, 19, 40)) is None and late(sh(10, 20, 9)) is None, 'erken ya da 9 dk → ceza yok')
check(late(sh(10, 20, 30)) == (30, '20:00'), '20:30 → 20:00\'den 30 dk')
check(late(sh(10, 24, 30)) == (270, '20:00'), 'gece 00:30 → dünkü 20:00 hücresine göre')
check(late(sh(10, 20, 30, note='параллельная смена')) == (30, '20:00'), 'paralel vardiyada da kendi saati')
root = sh(13, 7)
check(late(sh(10, 20, 0, par=root['id'])) is None, 'paralel grup köküne değil kendi saatine göre')
grid(10, 'm7')
check(late(sh(10, 20)) == (195, '16:45'), 'plan başka şubedeyse bu şubenin penceresi')
# devir akışı
cfg(handover_flow=1); c = bot.op_cfg(db)
grid(11, 'd13'); grid(10, 'n20')
x = bot.ho_plan(db, c, 11, 1, D + timedelta(hours=13))
check([t.strftime('%H:%M') for t in x] == ['13:00', '20:00', '20:00'], f'13:00–20:00 yazılan kişinin devri 20:00\'de ({x})')
grid(13, 'day')
x = bot.ho_plan(db, c, 13, 1, D + timedelta(hours=7))
check([t.strftime('%H:%M') for t in x] == ['07:00', '17:15', '16:45'], 'normal vardiyada devir eskisi gibi')
db.execute("INSERT INTO handover (shift_id,user_id,user_name,branch_id,date,period,sched_start,sched_end,b2_start,created_at) VALUES (9999,13,'K',1,?,?,?,?,?,?)",
           (D.strftime('%Y-%m-%d'), D.strftime('%Y-%m'), (D + timedelta(hours=7)).isoformat(), (D + timedelta(hours=17, minutes=15)).isoformat(), (D + timedelta(hours=16, minutes=45)).isoformat(), D.isoformat())); db.commit()
check(late(sh(10, 20)) is None and late(sh(10, 21)) == (60, '20:00'), 'devir satırı açıkken de kişisel saat; gerçek gecikme yine yazılır')
db.execute("DELETE FROM handover"); db.execute("DELETE FROM opening_delays"); db.execute("DELETE FROM shift_grid"); db.commit(); cfg()
# toplu kontrol
def fined(u, *a):
    r = bot.op_register(db, sh(u, *a)); bot.op_approve(db, r['id'], 1, 'Owner'); return db.execute("SELECT * FROM opening_delays WHERE id=?", (r['id'],)).fetchone()
f1, f2, f3, f4 = fined(10, 20), fined(11, 13, 30), fined(13, 9), fined(12, 20)
grid(10, 'n20'); grid(11, 'd13'); grid(13, 'day'); grid(12, 'n20')
db.execute("UPDATE fines SET settled=1 WHERE id=?", (f4['fine_id'],)); db.commit()
amt = lambda f: (db.execute("SELECT amount FROM fines WHERE id=?", (f['fine_id'],)).fetchone() or [None])[0]
was = [amt(f) for f in (f1, f2, f3, f4)]
check(act(10, {'action': 'op_recheck', 'apply': 1}).get('ok') is False, 'çalışan çalıştıramaz')
R = act(1, {'action': 'op_recheck'})['rows']
check({(x['nm'], x['new'], x['lock']) for x in R} == {('Ubay', 0, 0), ('Xuseyin', 30000, 0), ('Moxir', 0, 1)} and [amt(f) for f in (f1, f2, f3, f4)] == was, f'önce yalnız liste ({R})')
act(1, {'action': 'op_recheck', 'apply': 1})
check([amt(f) for f in (f1, f2, f3, f4)] == [None, 30000, was[2], was[3]], 'yanlış iptal, fazlası azaldı, haklı ve alınmış ceza yerinde')
check([x for x in act(1, {'action': 'op_recheck'})['rows'] if not x['lock']] == [], 'ikinci kez bir şey yapmaz')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
