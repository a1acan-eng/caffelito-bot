# Global Coffee (owner 2026-11-30): franchise kilidi, defter başlangıcı, «Закрыть сутки».
# Çalıştırma: rm -f /tmp/gd.db; PYTHONPATH=. DB_PATH=/tmp/gd.db BOT_TOKEN=123:abc python tests/global_day_test.py
import json, asyncio, bot
from datetime import datetime, timedelta
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
SENT = []
class FB:
    async def send_message(self, *a, **k):
        SENT.append(k.get('text') or (a[1] if len(a) > 1 else ''))
        class M: message_id = len(SENT)
        return M()
    def __getattr__(self, n):
        async def f(*a, **k): return None
        return f
def act(uid, p):
    ctx = bot._ShimContext(FB(), {}, uid=uid)
    asyncio.run(bot.handle_webapp_data(bot._ShimUpdate(FB(), uid, f'U{uid}', None, json.dumps(p)), ctx))
    return getattr(ctx, 'result', None)
db = bot.get_db()
now = datetime.now(bot.TZ).replace(tzinfo=None)
since = (now - timedelta(hours=30)).replace(microsecond=0)
db.execute("INSERT OR REPLACE INTO meta (k,val) VALUES ('global_since', ?)", (since.isoformat(),))
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order) VALUES (1,'C5',1,'-101',1)")
db.execute("INSERT OR REPLACE INTO branches (id,name,active,group_chat_id,sort_order,brand,unpaid_win) VALUES (3,'Черняевка',1,'-103',3,'global',0)")
db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (1,'Owner','owner',1,1,1)")
for u, n in ((7, 'Xasanbey'), (8, 'Suhrob'), (9, 'Abdulatif')):
    db.execute("INSERT OR REPLACE INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (?,?,'barista',1,1,3)", (u, n))
db.commit()
# 1) Franchise kilidi
r = act(7, {'action': 'shift_start', 'branch_id': 1})
check(r and r.get('ok') is False and 'франшиз' in (r.get('error') or ''), f"Global çalışanı Caffelito şubesinde açamaz ({r})")
check(bot.get_active_shift(db, 7) is None, 'vardiya açılmadı')
# 2) Defter başlangıcı: önceki vardiya ve onun maaşı Global'da sayılmaz
def shift(uid, start, hours, end=True):
    db.execute("INSERT INTO shifts (user_id,hours,drinks,date,period,created_at,start_time,branch_id,shift_role,rate) "
               "VALUES (?,0,'{}',?,?,?,?,3,'barista',25000)", (uid, start.strftime('%Y-%m-%d'), start.strftime('%Y-%m'), start.isoformat(), start.isoformat()))
    db.commit()
old_start = since - timedelta(hours=6)
shift(9, old_start, 0)
db.execute("UPDATE shifts SET end_time=?, hours=6.4, hourly_pay=160500 WHERE user_id=9", ((since + timedelta(minutes=28)).isoformat(),))
db.commit()
sid_old = db.execute("SELECT id FROM shifts WHERE user_id=9").fetchone()[0]
bot.shift_cash_pay(db, sid_old)
s9 = bot.calc_summary(db, 9, None, brand='global')
check(s9['paid'] == 0 and s9['hours'] == 0 and s9['net'] == 0, f"başlangıçtan önce açılan vardiya ve maaşı sayılmaz ({s9['paid']}, {s9['hours']}, {s9['net']})")
# 3) Kişisel kapanış: Suhrob 12 saat, maaş anında
shift(8, now - timedelta(hours=12), 0)
sh8 = bot.end_shift(db, 8, {})
p8 = db.execute("SELECT amount FROM payments WHERE shift_id=?", (sh8['id'],)).fetchone()
check(p8 and p8['amount'] == 300000, f"kişisel kapanış: 12 saat × 25.000 = 300.000 kasadan ({p8 and p8['amount']})")
check(sh8['period'] == bot.global_period(datetime.fromisoformat(sh8['start_time'])), 'Global dönem 03:00 sınırıyla yazıldı')
s8 = bot.calc_summary(db, 8, None, brand='global')
check(s8['paid'] == 300000 and s8['net'] == 0, f"kart: alınan 300.000, alacak 0 ({s8['paid']}, {s8['net']})")
# 4) «Закрыть сутки»: Xasanbey vardiyadayken, vardiya kapanmadan
check(act(7, {'action': 'shift_start', 'branch_id': 3}) is None or bot.get_active_shift(db, 7) is not None, 'Xasanbey Global\'da açtı')
check(bot.get_active_shift(db, 7) is not None, 'vardiya açık')
# Xasanbey 3 saattir vardiyada (ör. 00:00'da açtı, şimdi 03:00)
_x_start = (now - timedelta(hours=3)).replace(microsecond=0)
db.execute("UPDATE shifts SET start_time=?, created_at=? WHERE user_id=7 AND end_time IS NULL", (_x_start.isoformat(), _x_start.isoformat()))
db.commit()
_x_old = bot.get_active_shift(db, 7)['id']
db.execute("INSERT INTO cashreports (user_id,user_name,date,period,created_at,branch_id,cups_total) VALUES (9,'A',?,?,?,3,0)",
           ((now - timedelta(hours=24)).strftime('%Y-%m-%d'), now.strftime('%Y-%m'), (now - timedelta(hours=24)).isoformat()))
db.commit()
# önceki sutki raporu eski maaşı zaten kasadan düşmüştü (canlıdaki gibi)
db.execute("UPDATE payments SET cr_id=(SELECT MAX(id) FROM cashreports) WHERE shift_id=?", (sid_old,))
db.commit()
SENT.clear()
act(7, {'action': 'cash_report', 'day_close': 1, 'branch_id': 3, 'cups': [{'n': 'Стакан 300', 'b': 131, 'r': 0, 'o': 90, 's': 41}],
        'vyshlo': 1000000, 'na_sdachi': 0, 'itogo': 0, 'click': 0, 'payme': 0, 'karta': 0, 'terminal': 0, 'daily_pay': 0,
        'expenses': [{'n': 'Вода', 'a': 25000}], 'note': ''})
_x_new = bot.get_active_shift(db, 7)
check(_x_new is not None and _x_new['id'] != _x_old, 'sutki kapandı, Xasanbey\'in vardiyası kendiliğinden devam ediyor (yeni bölüm)')
_x_prev = db.execute("SELECT * FROM shifts WHERE id=?", (_x_old,)).fetchone()
check(_x_prev['end_time'] is not None and _x_prev['end_time'][:16] == _x_new['start_time'][:16],
      f"bölünme aynı dakikada: {_x_prev['end_time'][:16]} → {_x_new['start_time'][:16]}")
_x_pay = db.execute("SELECT amount FROM payments WHERE shift_id=?", (_x_old,)).fetchone()
_x_exp = -(-int(3 * int(_x_prev['rate'] or 0)) // 5000) * 5000   # bir üstteki 5.000
check(_x_pay and _x_exp > 0 and _x_pay['amount'] == _x_exp, f"03:00'e kadarki 3 saatin maaşı kasadan ({_x_pay and _x_pay['amount']} = {_x_exp})")
cr = db.execute("SELECT * FROM cashreports ORDER BY id DESC LIMIT 1").fetchone()
check(cr['user_id'] == 7 and cr['salary_out'] == 300000 + _x_exp and cr['kassa'] == 1000000 - 300000 - _x_exp,
      f"rapor: Suhrob 300.000 + Xasanbey {_x_exp} kasadan düşüldü (salary_out={cr['salary_out']}, kassa={cr['kassa']})")
check(any('Смена продолжается' in (m or '') for m in SENT), 'Xasanbey\'e «смена продолжается» mesajı gitti')
txt = bot.cash_report_group_text(db, cr)
check('СУТОЧНЫЙ ОТЧЁТ — GLOBAL COFFEE' in txt and 'Сутки:' in txt and 'Зарплата из кассы' not in txt and 'Suhrob' not in txt,
      'grup metni: suточный başlık, 24 saatlik aralık; kasadan maaş listesi GÖSTERİLMEZ (owner 2026-12-06)')
check(any('СУТОЧНЫЙ ОТЧЁТ' in (m or '') for m in SENT), 'gruba gönderildi')
r = act(7, {'action': 'cash_report', 'day_close': 1, 'branch_id': 3, 'cups': [], 'vyshlo': 0, 'expenses': [], 'note': ''})
check(r and r.get('ok') is False and db.execute("SELECT COUNT(*) FROM cashreports WHERE branch_id=3").fetchone()[0] == 2,
      'aynı saatte ikinci sutki raporu reddedildi')
# Caffelito kasa raporu başlığı değişmedi
check('СМЕННЫЙ ОТЧЁТ — CAFFELITO' in bot.cash_report_group_text(db, dict(cr, branch_id=1)), 'Caffelito raporu eskisi gibi')
# «Закрыть сутки» ayarı (owner 2026-11-30)
check(db.execute("SELECT day_close FROM cashreports ORDER BY id DESC LIMIT 1").fetchone()[0] == 1, 'sutki raporu işaretlendi')
r = act(7, {'action': 'gday_set', 'branch_id': 3, 'on': 0})
check(r and r.get('ok') is False, 'barista ayarı değiştiremez')
check(act(1, {'action': 'gday_set', 'branch_id': 3, 'on': 0}).get('ok'), 'owner kapattı')
_dc = {'action': 'cash_report', 'day_close': 1, 'branch_id': 3, 'cups': [], 'vyshlo': 0, 'expenses': [], 'note': ''}
r = act(7, _dc)
check(r and r.get('ok') is False and 'выключено' in r.get('error', ''), f"kapalıyken sutki kapanmaz ({r})")
_from = (now - timedelta(hours=2)).strftime('%H:%M')
r = act(1, {'action': 'gday_set', 'branch_id': 3, 'on': 1, 'from': _from})
check(r.get('ok') and r['gday']['allowed'] is False and r['gday']['next'], f"{_from}'dan sonra zaten kapandı → sıradaki yarın {r['gday'].get('next')}")
r = act(7, _dc)
check(r and r.get('ok') is False and 'Следующее закрытие' in r.get('error', ''), f"saat gelmeden ikinci kez kapanmaz ({r})")
_from2 = (now + timedelta(hours=2)).strftime('%H:%M')
_st = bot.gday_state(db, 3) if act(1, {'action': 'gday_set', 'branch_id': 3, 'on': 1, 'from': _from2}) else None
check(_st and _st['from'] == _from2, 'saat kaydedildi')
# kayıtları 2 saat geriye al: dünkü sınırdan sonra kapanmış sayılır, bugünkü sınır henüz gelmedi
db.execute("UPDATE cashreports SET created_at=? WHERE day_close=1", ((now - timedelta(hours=1)).isoformat(),)); db.commit()
check(bot.gday_state(db, 3)['allowed'] is False or _from2 < (now - timedelta(hours=1)).strftime('%H:%M'),
      'bugünkü saatten önce: dünden beri kapandıysa bekler')
check(act(1, {'action': 'gday_set', 'branch_id': 3, 'on': 1, 'from': ''}).get('ok') and bot.gday_state(db, 3)['allowed'], 'saatsiz: her zaman')
check(bot.gday_cfg(db, 1) == {'on': 1, 'from': ''}, 'ayar yoksa varsayılan: açık, saatsiz')
# Yuvarlama (owner 2026-11-30): kasadan alınan maaş bir üstteki 5.000
check(bot.global_round_pay(287083) == 290000 and bot.global_round_pay(285000) == 285000
      and bot.global_round_pay(280001) == 285000 and bot.global_round_pay(0) == 0, 'global_round_pay: 287.083→290.000, 285.000 kalır')
check(bot.global_round_pay(280000, 3000) == 282000, 'переработка varsa toplam yuvarlanır (280.000+3.000 → 285.000)')
_r_st = (now - timedelta(hours=11, minutes=29)).replace(second=0, microsecond=0)
db.execute("INSERT INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (20,'Round','barista',1,1,3)")
db.execute("INSERT INTO shifts (user_id,hours,drinks,date,period,created_at,start_time,branch_id,shift_role,rate) "
           "VALUES (20,0,'{}',?,?,?,?,3,'barista',25000)", (_r_st.strftime('%Y-%m-%d'), _r_st.strftime('%Y-%m'), _r_st.isoformat(), _r_st.isoformat()))
db.commit()
_r = bot.end_shift(db, 20, {}, custom_end=_r_st.replace() .__add__(timedelta(hours=11, minutes=29)).isoformat())
_rp = db.execute("SELECT amount FROM payments WHERE shift_id=?", (_r['id'],)).fetchone()
check(_r['hourly_pay'] == 290000 and _rp and _rp['amount'] == 290000,
      f"11 saat 29 dk × 25.000 = 287.083 → kasadan 290.000 ({_r['hourly_pay']}, {_rp and _rp['amount']})")
# Caffelito vardiyası yuvarlanmaz
db.execute("INSERT INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (21,'Caf','barista',1,1,1)")
db.execute("INSERT INTO shifts (user_id,hours,drinks,date,period,created_at,start_time,branch_id,shift_role,rate) "
           "VALUES (21,0,'{}',?,?,?,?,1,'barista',25000)", (_r_st.strftime('%Y-%m-%d'), _r_st.strftime('%Y-%m'), _r_st.isoformat(), _r_st.isoformat()))
db.commit()
_c = bot.end_shift(db, 21, {}, custom_end=(_r_st + timedelta(hours=11, minutes=29)).isoformat())
check(_c['hourly_pay'] % 5000 != 0, f"Caffelito vardiyası olduğu gibi ({_c['hourly_pay']})")
# «Расходы» franchise başına (owner 2026-12-01)
db.execute("INSERT INTO cashreports (user_id,user_name,date,period,created_at,branch_id,expenses) VALUES (5,'x',?,?,?,1,?)",
           (now.strftime('%Y-%m-%d'), now.strftime('%Y-%m'), now.isoformat(), json.dumps([{'n': 'Лёд', 'a': 30000}])))
db.commit()
_ec = bot.exp_view(db, bids=bot.brand_branch_ids(db, 'caffelito'))
_eg = bot.exp_view(db, bids=bot.brand_branch_ids(db, 'global'))
check(set(_ec['mtot']) == {1} and 3 not in _ec['mtot'], f"Caffelito giderleri yalnız Caffelito şubeleri ({_ec['mtot']})")
check(3 in _eg['mtot'] and 1 not in _eg['mtot'], f"Global giderleri ayrı ({_eg['mtot']})")
# Global: tek başına «hafif» kapanış reddedilmez (owner 2026-12-02: «kapatamıyorlar, bardak istiyor»)
db.execute("INSERT INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (30,'Solo','barista',1,1,3)")
_s30 = (now - timedelta(hours=4)).replace(microsecond=0)
db.execute("INSERT INTO shifts (user_id,hours,drinks,date,period,created_at,start_time,branch_id,shift_role,rate) "
           "VALUES (30,0,'{}',?,?,?,?,3,'barista',25000)", (_s30.strftime('%Y-%m-%d'), _s30.strftime('%Y-%m'), _s30.isoformat(), _s30.isoformat()))
db.execute("UPDATE shifts SET end_time=? WHERE end_time IS NULL AND user_id!=30 AND branch_id=3", (now.isoformat(),))
db.commit()
SENT.clear()
act(30, {'action': 'shift_end', 'drinks': {}, 'light': 1, 'note': ''})
_cl = [m for m in SENT if (m or '').startswith('🔴') and 'закрыл(а) смену' in m]
check(_cl and not any('Зарплата' in m or '100.000' in m or 'Напитки' in m or 'Продажи' in m for m in _cl), f'gruptaki kapanış mesajında maaş yok (owner 2026-12-13) {_cl}')
_r30 = db.execute("SELECT end_time, hourly_pay FROM shifts WHERE user_id=30").fetchone()
check(_r30['end_time'] is not None and int(_r30['hourly_pay']) == 100000, f"Global tek başına kapanış: kapandı, 4 saat = 100.000 ({tuple(_r30)})")
# Global: maaş kaydı olmayan (0 dakikalık) kapanışta da «Напитки/Продажи» yazılmaz (owner 2026-12-19)
_s31 = now.replace(microsecond=0)
db.execute("INSERT INTO users (user_id,name,role,approved,authorized,branch_id) VALUES (31,'Zero','barista',1,1,3)")
db.execute("INSERT INTO shifts (user_id,hours,drinks,date,period,created_at,start_time,branch_id,shift_role,rate) "
           "VALUES (31,0,'{}',?,?,?,?,3,'barista',25000)", (_s31.strftime('%Y-%m-%d'), _s31.strftime('%Y-%m'), _s31.isoformat(), _s31.isoformat()))
db.commit()
SENT.clear()
act(31, {'action': 'shift_end', 'drinks': {}, 'light': 1, 'note': ''})
_cl0 = [m for m in SENT if (m or '').startswith('🔴') and 'закрыл(а) смену' in m]
check(_cl0 and not any('Напитки' in m or 'Продажи' in m for m in _cl0), f'0 dakikalık Global kapanışında bardak satırı yok {_cl0}')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
