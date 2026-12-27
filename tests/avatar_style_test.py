# Avatarlar yeniden çizimde bozulmasın (owner 2026-12-27: siyah / kesik resimler): değişen «background:»
# kısayolu background-size/position/image'ı sıfırlar → fotoğraf büyük boyda, sol üst köşesiyle görünür.
# Çalıştırma: PYTHONPATH=. python tests/avatar_style_test.py
import json, re
t = json.loads(open('nero/index.html', encoding='utf-8').read().split('\n')[383])
m = t[:t.find('data-dc-script')]
bad = [s[:160] for s in re.findall(r'style="([^"]*)"', m)
       if re.search(r'(?:^|;)\s*background:[^;]*\{\{', s) and re.search(r'background-(?:image|size|position)\s*:', s)]
print('  ok  ' if not bad else '  FAIL ', 'değişken background kısayolu + background-image/size yok', bad)
print('ALL OK' if not bad else 'FAILED')
raise SystemExit(1 if bad else 0)
