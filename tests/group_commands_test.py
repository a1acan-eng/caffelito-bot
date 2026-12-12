# Grupta kişisel komutlar cevaplanmaz, «/» menüsü yalnız özelde (owner 2026-12-12).
import asyncio, types, bot
from telegram.ext import ApplicationHandlerStop
FAIL = []
def check(c, m):
    print(('  ok  ' if c else '  FAIL ') + m)
    if not c: FAIL.append(m)
SENT, DEL = [], []
class Bot:
    async def send_message(self, chat_id, text, **k): SENT.append((chat_id, text))
class Msg:
    def __init__(self, text): self.text = text
    async def delete(self): DEL.append(self.text)
def run(text, ctype):
    upd = types.SimpleNamespace(effective_message=Msg(text), effective_chat=types.SimpleNamespace(type=ctype),
                                effective_user=types.SimpleNamespace(id=42))
    try:
        asyncio.run(bot.group_command_guard(upd, types.SimpleNamespace(bot=Bot())))
        return 'pass'
    except ApplicationHandlerStop:
        return 'stop'
check(run('/zarplata@CaffelitoMrBot', 'supergroup') == 'stop', 'grupta /zarplata durduruldu')
check(DEL == ['/zarplata@CaffelitoMrBot'], 'komut mesajı silindi')
check(SENT and SENT[0][0] == 42 and 'личном' in SENT[0][1], 'kişiye özelden not gitti')
check(run('/whoami', 'group') == 'stop' and run('/start', 'group') == 'stop', '/whoami ve /start da grupta yok')
check(run('/setgroup', 'group') == 'pass' and run('/chatid@CaffelitoMrBot', 'supergroup') == 'pass', 'grup kurulum komutları çalışıyor')
check(run('/zarplata', 'private') == 'pass', 'özel sohbette /zarplata normal')
check(all(c.command in ('start', 'zarplata', 'whoami') for c in bot.BARISTA_COMMANDS), 'barista menüsü minimal')
print('ALL OK' if not FAIL else 'FAILED: %s' % FAIL)
raise SystemExit(1 if FAIL else 0)
