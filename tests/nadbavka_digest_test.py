# Ceza → owner maaşı maaş günü otomatik, PDF'te «Надбавка»; sabah özeti alıcıları (owner 2026-11-30).
# Çalıştırma: rm -f /tmp/nd.db; PYTHONPATH=. DB_PATH=/tmp/nd.db BOT_TOKEN=123:abc python tests/nadbavka_digest_test.py
import json, asyncio, bot
from datetime import datetime, timedelta
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
SENT = []
class FB:
    async def send_message(self, chat_id=None, text=None, *a, **k):
        SENT.append(('msg', int(chat_id), text)); return None
    async def send_document(self, chat_id=None, document=None, filename=None, caption=None, **k):
        SENT.append(('doc', int(chat_id), document.getvalue() if hasattr(document, 'getvalue') else document)); return None
    def __getattr__(self, n):
        async def f(*a, **k): return None
        return f
def act(uid, p):
    ctx = bot._ShimContext(FB(), {}, uid=uid)
    asyncio.run(bot.handle_webapp_data(bot._ShimUpdate(FB(), uid, f'U{uid}', None, json.dumps(p)), ctx))
    return getattr(ctx, 'result', None)
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (5,'Ubay','barista',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (9,'Shef','barista',1,1,1)")
now = datetime.now(bot.TZ).replace(tzinfo=None)
per = now.strftime('%Y-%m')
for a in (300000, 246000):
    db.execute("INSERT INTO fines (user_id,amount,reason,type,period,added_by,created_at) VALUES (5,?,'опоздание','manual',?,1,?)",
               (a, per, now.isoformat()))
db.commit()
check(bot.f2s_pool(db, 1)[2] == 546000, 'owner ceza havuzu 546.000')
# Maaş günü: payday_run havuzu maaşa geçirir, PDF'i yollar
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('payday_auto', ?)", (json.dumps({'on': 1, 'at': '00:00'}),))
db.commit()
import calendar
last = calendar.monthrange(now.year, now.month)[1]
# Bugünün 10'lu dönemi (ayın başında da çalışsın): 1–10 → 10'u, 11–20 → 20'si, sonrası → 30'u.
_k = 1 if now.day <= 10 else (2 if now.day <= 20 else 3)
pd = now.replace(day={1: 10, 2: 20, 3: min(30, last)}[_k], hour=12, minute=5)
tag = asyncio.run(bot.payday_run(FB(), db, pd))
check(tag is not None, f'maaş günü PDF gönderildi ({tag})')
check(bot.f2s_pool(db, 1)[2] == 0, 'havuz kapandı (maaşa geçti)')
s1 = bot.calc_summary(db, 1, per)
check(s1['adjustments'] == 546000 and bot.nadbavka_of(s1['adjustments_list']) == 546000, 'owner maaşına +546.000 (Надбавка kalemi)')
ds = bot.decade_statement(db, 1, per, _k)
check(ds['dec']['nad'] == 546000 and ds['dec']['adj'] == 0 and ds['due'] >= 546000, f"10'lu döküm: nad={ds['dec']['nad']} adj={ds['dec']['adj']}")
docs = [x for x in SENT if x[0] == 'doc']
check(docs and docs[0][1] == 1, 'PDF owner\'a gitti')
try:
    import io, pypdf
    def txt(b): return '\n'.join(p.extract_text() or '' for p in pypdf.PdfReader(io.BytesIO(b)).pages)
    T = txt(docs[0][2])
    check('Надбавка' in T and 'штрафов в зарплату' not in T, 'PDF: «Надбавка» var, «из штрафов» yok')
    T2 = txt(bot.build_payroll_pdf(db, 1, per))
    check('Надбавка' in T2 and 'штрафов' not in T2.lower().replace('штрафы', ''), 'kişisel PDF: «Надбавка», ceza sözü yok')
    T3 = txt(bot.build_payroll_all_pdf(db, per))
    check('надбавка' in T3.lower() and 'из штрафов' not in T3.lower(), 'herkes PDF: «надбавка»')
except ImportError:
    print('  (pypdf yok — PDF metin kontrolü atlandı)')
# Sabah özeti alıcıları
r = act(5, {'action': 'digest_sub_set', 'target': 9, 'on': 1})
check(r and r.get('ok') is False, 'barista değiştiremez')
check(act(1, {'action': 'digest_sub_set', 'target': 9, 'on': 1}).get('ok'), 'owner şef için açtı')
SENT.clear()
db.execute("DELETE FROM meta WHERE k='digest_sent'"); db.commit()
asyncio.run(bot.digest_run(FB(), db, now.replace(hour=23, minute=0)))
got = sorted({x[1] for x in SENT if x[0] == 'msg'})
check(got == [1, 9], f'sabah özeti: owner + şef ({got})')
act(1, {'action': 'digest_sub_set', 'target': 9, 'on': 0})
SENT.clear(); db.execute("DELETE FROM meta WHERE k='digest_sent'"); db.commit()
asyncio.run(bot.digest_run(FB(), db, now.replace(hour=23, minute=0)))
check(sorted({x[1] for x in SENT if x[0] == 'msg'}) == [1], 'kapatınca yalnız owner')
# Elle alınan PDF de havuzu aktarır
db.execute("INSERT INTO fines (user_id,amount,reason,type,period,added_by,created_at) VALUES (5,70000,'x','manual',?,1,?)", (per, now.isoformat()))
db.commit()
check(bot.f2s_pool(db, 1)[2] == 70000, 'yeni ceza havuzda')
act(1, {'action': 'payroll_pdf_all', 'period': per, 'decade': _k})
check(bot.f2s_pool(db, 1)[2] == 0 and bot.nadbavka_of(bot.calc_summary(db, 1, per)['adjustments_list']) == 616000,
      'elle PDF: havuz maaşa geçti (546.000 + 70.000)')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
