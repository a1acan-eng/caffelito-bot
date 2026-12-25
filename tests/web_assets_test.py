# Uygulamanın yazı tipi/görsel dosyaları: sayfanın istediği her dosya sunulur ve kalıcı önbelleklenir.
# Çalıştırma: rm -f /tmp/wa.db; PYTHONPATH=. DB_PATH=/tmp/wa.db BOT_TOKEN=123:abc python tests/web_assets_test.py
import asyncio, re, types, bot
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
def get(fn): return asyncio.run(bot.web_asset(types.SimpleNamespace(match_info={'fname': fn})))
page = open('nero/index.html', encoding='utf-8').read()
refs = sorted(set(re.findall(r'/assets/([0-9A-Za-z._-]+)', page)))
check(len(refs) == 6, f'sayfada 6 dosya ({refs})')
for f in refs:
    r = get(f)
    check(r.status == 200 and 'immutable' in r.headers['Cache-Control'], f'{f} sunuluyor')
for f in ('../bot.py', 'bot.py', '..%2fbot.py', '0000000000000000.woff2', ''):
    check(get(f).status == 404, f'{f!r} → 404')
check(len(page) < 2_300_000, f'sayfa şişmedi ({len(page)})')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
