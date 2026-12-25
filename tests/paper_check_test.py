# Kâğıt rapor ↔ Nero (owner 2026-12-25): AI yalnız okur, karşılaştırma kodda, sonuç owner'a özelden.
import os, json, asyncio, types, copy
os.environ["ANTHROPIC_API_KEY"] = "test-dummy"
import bot
from datetime import datetime, timedelta
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
NS = types.SimpleNamespace
CUPS = [("Стакан 500",322,317,5),("Стакан 400",628,598,30),("Стакан 300",594,574,20),("Стакан 200",276,263,13),
        ("Стакан 100",30,29,1),("Купол 400",30,30,0),("Купол 300",245,245,0)]
PAPER = {"is_report": True, "barista": "Убай", "cups": [dict(name=n, bylo=b, ostalos=o, prodano=s) for n,b,o,s in CUPS],
         "cups_total": 69, "expenses": [{"name": "Карзинка", "amount": 125}, {"name": "обед", "amount": 40}],
         "terminal": 891000, "qr": None, "vyshlo": 1350000, "zarplata": 30000, "kassa": 1320000, "unclear": []}
class Cl:
    def __init__(self, is_rep=True, paper=PAPER, stop="end_turn"):
        self.calls = []; self.messages = self; self.a, self.p, self.stop = is_rep, paper, stop
    async def create(self, **k):
        self.calls.append(k)
        small = len(self.calls) == 1
        return NS(stop_reason="end_turn" if small else self.stop, usage=NS(input_tokens=2000, output_tokens=500),
                  content=[NS(type="text", text=json.dumps({"is_report": self.a} if small else self.p, ensure_ascii=False))])
class FB:
    def __init__(self): self.msgs, self.photos = [], []
    async def get_file(self, fid):
        async def d(): return bytearray(b"img")
        return NS(download_as_bytearray=d)
    async def send_message(self, uid, text, **k): self.msgs.append((uid, text))
    async def send_photo(self, uid, fid, **k): self.photos.append((uid, fid))
db = bot.get_db()
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id) VALUES (1,'C5',1,'-101')")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id) VALUES (2,'Magic',1,'-102')")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (10,'Ubay','barista',1,1,1)")
now = datetime.now(bot.TZ)
J = lambda i: json.dumps({c[0]: c[i] for c in CUPS}, ensure_ascii=False)
def report(mins, bid=1, **kw):
    v = dict(vyshlo=1350000, kassa=1320000, terminal=891000, daily_pay=30000, cups_total=69,
             expenses=json.dumps([{"n": "Korzinka", "a": 125000}, {"n": "Обед", "a": 40000}]), ostalos=J(2)); v.update(kw)
    i = db.execute("INSERT INTO cashreports (user_id,user_name,created_at,branch_id,bylo,restock,sold,ostalos,cups_total,vyshlo,kassa,terminal,daily_pay,expenses) "
                   "VALUES (10,'Ubay',?,?,?,'{}',?,?,?,?,?,?,?,?)", ((now - timedelta(minutes=mins)).isoformat(), bid, J(1), J(3), v["ostalos"],
                   v["cups_total"], v["vyshlo"], v["kassa"], v["terminal"], v["daily_pay"], v["expenses"])).lastrowid
    db.commit(); return i
at = now.replace(tzinfo=None)
run = lambda fb, cl, bid=1: asyncio.run(bot.paper_check_group(fb, db, bid, 10, at, "F1", "image/jpeg", client=cl, wait=False))
# rapor yok → AI çağrılmaz
cl, fb = Cl(), FB(); report(300)
check(run(fb, cl) is None and not cl.calls, 'yakında kapanış yoksa fotoğraf AI\'ya gitmez')
# tam eşleşme
rid = report(1); cl, fb = Cl(), FB(); tx = run(fb, cl)
check(tx and 'Всё сошлось' in tx and 'Расхождения' not in tx, 'hepsi tutuyor (125 = 125.000)')
check([u for u, _ in fb.msgs] == [1] and fb.photos == [(1, "F1")], 'yalnız owner\'a özelden: fotoğraf + sonuç')
check(cl.calls[0]["model"] == "claude-haiku-5-5" and cl.calls[1]["model"] == "claude-opus-5-6", 'önce ucuz model, sonra okuma modeli')
check('1320000' not in json.dumps(cl.calls[1]["messages"]) and 'Ubay' not in json.dumps(cl.calls[1]["messages"]), 'modele Nero rakamları verilmiyor')
cl = Cl(); check(run(FB(), cl) is None and not cl.calls, 'aynı rapor ikinci kez okunmaz')
check(0.018 <= bot.nero_ai_usage(db)["usd"] <= 0.02, 'harcama sayacı')
# farklar
rep = db.execute("SELECT * FROM cashreports WHERE id=?", (rid,)).fetchone()
p = copy.deepcopy(PAPER); p["cups"][1]["ostalos"] = 590; p["kassa"] = 1300000; p["expenses"][1]["amount"] = 50
d, own = bot.paper_compare(rep, p)
check(any('Стакан 400, осталось: на бумаге 590, в Nero 598' in x for x in d), 'bardak farkı')
check(any(x.startswith('Касса') for x in d), 'kasa farkı')
check(any('обед' in x and 'в Nero нет' in x for x in d) and any('Обед' in x and 'на бумаге нет' in x for x in d), 'gider farkı iki yönlü')
check(len(own) == 1 and '628 − 590 = 38' in own[0], f'kâğıdın kendi hesabı: {own}')
# rapor kâğıdı değil / okunamadı
db.execute("DELETE FROM meta WHERE k=?", (f"paper_ok_{rid}",)); db.commit()
fb, cl = FB(), Cl(is_rep=False)
check(run(fb, cl) is False and len(cl.calls) == 1 and not fb.msgs, 'temizlik fotoğrafı: tek ucuz çağrı, mesaj yok')
fb = FB(); check(run(fb, Cl(stop="schema_enforcement_failed")) is None and not fb.msgs, 'bozuk cevap kullanılmaz')
check(not db.execute("SELECT 1 FROM meta WHERE k=?", (f"paper_ok_{rid}",)).fetchone(), 'okunamayan rapor «kontrol edildi» sayılmaz')
# başka şubenin raporuna bakmaz; özelden eşleştirme
cl = Cl(); check(run(FB(), cl, 2) is None and not cl.calls, 'Magic grubu C5 raporuna bakmaz')
report(30, 2, ostalos=json.dumps({c[0]: 1 for c in CUPS}, ensure_ascii=False))
check(bot.paper_match_report(db, PAPER)["branch_id"] == 1, 'özelden: bardakları tutan rapor bulunur')
# şube şube aç/kapa: varsayılan kapalı, yalnız owner açar
SEEN = []
async def fake(b_, d_, bid, *a, **k): SEEN.append(bid)
_real, bot.paper_check_group = bot.paper_check_group, fake
def photo(chat):
    u = NS(effective_message=NS(photo=[NS(file_id="F")], document=None), effective_chat=NS(id=chat, type="supergroup"), effective_user=NS(id=10))
    async def go():
        await bot.paper_photo(u, NS(bot=FB())); await asyncio.sleep(0.01)
    asyncio.run(go())
class B2:
    def __getattr__(self, n):
        async def f(*a, **k): return None
        return f
def act(uid, p):
    ctx = bot._ShimContext(B2(), {}, uid=uid)
    asyncio.run(bot.handle_webapp_data(bot._ShimUpdate(B2(), uid, f'U{uid}', None, json.dumps(p)), ctx))
    return getattr(ctx, 'result', None)
photo(-101); check(SEEN == [], 'varsayılan: kapalı')
r = act(10, {'action': 'paper_set', 'branch_id': 1, 'on': 1}); check(r and r['ok'] is False and not bot.paper_on(db, 1), 'barista açamaz')
r = act(1, {'action': 'paper_set', 'branch_id': 1, 'on': 1}); check(r and r['ok'] and r['key'] == 1, 'owner C5\'te açtı')
photo(-101); photo(-102); check(SEEN == [1], f'yalnız C5 kontrol edilir, Magic hayır ({SEEN})')
act(1, {'action': 'paper_set', 'branch_id': 1, 'on': 0}); photo(-101); check(SEEN == [1], 'kapatınca durur')
bot.paper_check_group = _real
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
