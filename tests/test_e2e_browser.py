import asyncio
import hashlib
import math
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
try:
  from playwright.async_api import async_playwright
except ImportError:
  async_playwright = None
from test_integration import N, Cluster

CW, CH = 1280, 800
BROWSER = os.environ.get('WB_BROWSER', 'chromium')


@unittest.skipIf(async_playwright is None, 'Playwright não instalado')
class BrowserTest(Cluster):
  BASE = 24000 + {'chromium': 0, 'firefox': 500, 'webkit': 700}.get(BROWSER, 900)

  def run_async(self, coro):
    return asyncio.run(asyncio.wait_for(coro, 120))

  async def open_pages(self, pw):
    self.browser = await getattr(pw, BROWSER).launch()
    pages, self.errors = [], []
    for p in self.peers:
      pg = await self.browser.new_page(viewport={'width': 1000, 'height': 720})
      pg.on('pageerror', lambda e: self.errors.append(str(e)))
      await pg.goto('http://127.0.0.1:%d/' % p['http_port'])
      pages.append(pg)
    await asyncio.sleep(0.5)
    return pages

  async def to_page(self, pg, x, y):
    b = await pg.locator('canvas').bounding_box()
    return b['x'] + x * b['width'] / CW, b['y'] + y * b['height'] / CH

  async def click(self, pg, x, y):
    await pg.mouse.click(*(await self.to_page(pg, x, y)))

  async def stroke(self, pg, pts, color=1, delay=0.012):
    await self.click(pg, 24 + color * 80 + 32, 48)
    await pg.mouse.move(*(await self.to_page(pg, *pts[0])))
    await pg.mouse.down()
    for x, y in pts[1:]:
      await pg.mouse.move(*(await self.to_page(pg, x, y)))
      await asyncio.sleep(delay)
    await pg.mouse.up()

  async def board_pixels(self, pg):
    data = await pg.evaluate("""() => { const c = document.getElementById('board');
      return Array.from(c.getContext('2d').getImageData(0, 96, 1280, 600).data.filter((_, i) => i % 7 === 0)).join(','); }""")
    return hashlib.md5(data.encode()).hexdigest()

  async def text(self, pg, sel):
    return await pg.locator(sel).inner_text()

  async def settle(self, pages, timeout=15):
    end = time.time() + timeout
    while time.time() < end:
      mine = [await self.text(p, '#mine') for p in pages]
      deliv = [await self.text(p, '#delivered') for p in pages]
      if set(mine) == {'0'} and len(set(deliv)) == 1:
        await asyncio.sleep(0.3)
        return
      await asyncio.sleep(0.2)
    self.fail('interfaces não convergiram: mine=%s delivered=%s' % (mine, deliv))

  async def assert_same_board(self, pages):
    hashes = [await self.text(p, '#hash') for p in pages]
    pix = [await self.board_pixels(p) for p in pages]
    self.assertEqual(len(set(hashes)), 1, hashes)
    self.assertEqual(len(set(pix)), 1, 'quadros diferentes entre navegadores')
    return pix[0]

  def end_session(self):
    for i in range(N):
      self.ctrl(i, 'stop')
    return self.assertConsistent(self.collect())

  @staticmethod
  def wave(y0, amp, ph):
    return [(x, y0 + amp * math.sin(x / 90 + ph)) for x in range(150, 1130, 16)]

  def test_0_drawing_blocked_without_session(self):
    async def go():
      async with async_playwright() as pw:
        pages = await self.open_pages(pw)
        posts = []
        pages[0].on('request', lambda r: posts.append(r.url) if r.url.endswith('/op') else None)
        await self.stroke(pages[0], self.wave(400, 100, 0))
        await asyncio.sleep(0.5)
        self.assertEqual(posts, [], 'não deve enviar nada fora de sessão')
        self.assertEqual(await self.text(pages[0], '#state'), 'aguardando')
        await self.browser.close()
    self.run_async(go())

  def test_1_concurrent_drawing_and_reload(self):
    async def go():
      async with async_playwright() as pw:
        pages = await self.open_pages(pw)
        self.start({'ordering': 'lamport', 'mode': 'interactive', 'jitter_ms': 60})
        await asyncio.sleep(0.8)
        await asyncio.gather(self.stroke(pages[0], self.wave(300, 120, 0), 1),
                             self.stroke(pages[1], self.wave(350, 140, 2), 2),
                             self.stroke(pages[2], self.wave(400, 90, 4), 3))
        t = asyncio.gather(self.stroke(pages[0], self.wave(450, 60, 1), 4),
                           self.stroke(pages[1], self.wave(250, 80, 3), 5))
        await asyncio.sleep(0.4)
        await pages[3].reload()
        await t
        await self.settle(pages)
        await self.assert_same_board(pages)
        self.assertEqual(self.errors, [])
        await self.browser.close()
      self.end_session()
    self.run_async(go())

  def test_2_clear_while_someone_is_drawing(self):
    async def go():
      async with async_playwright() as pw:
        pages = await self.open_pages(pw)
        self.start({'ordering': 'lamport', 'mode': 'interactive', 'jitter_ms': 60})
        await asyncio.sleep(0.8)
        await self.stroke(pages[2], self.wave(500, 50, 0), 6)
        long_stroke = asyncio.ensure_future(self.stroke(pages[0], self.wave(300, 120, 0), 1, delay=0.04))
        await asyncio.sleep(1.0)
        await self.click(pages[1], 1175, 48)
        await self.click(pages[1], 1175, 48)
        await long_stroke
        await self.settle(pages)
        board = await self.assert_same_board(pages)
        await pages[3].reload()
        await asyncio.sleep(1.0)
        self.assertEqual(await self.board_pixels(pages[3]), board, 'tela mudou ao recarregar: interface ≠ réplica')
        await self.browser.close()
    self.run_async(go())
    for i in range(N):
      self.ctrl(i, 'stop')
    logs = self.collect()
    self.assertConsistent(logs)
    self.assertTrue(any(op['id'].startswith('p0-') for op in logs[0]['ops']), 'o traço deveria continuar depois da limpeza')

  def test_3_clear_needs_confirmation(self):
    async def go():
      async with async_playwright() as pw:
        pages = await self.open_pages(pw)
        self.start({'ordering': 'lamport', 'mode': 'interactive'})
        await asyncio.sleep(0.8)
        await self.stroke(pages[0], self.wave(300, 100, 0), 2)
        await self.settle(pages)
        before = await self.text(pages[1], '#delivered')
        await self.click(pages[1], 1175, 48)
        await asyncio.sleep(3.0)
        await self.click(pages[1], 1175, 48)
        await asyncio.sleep(0.5)
        self.assertEqual(await self.text(pages[1], '#delivered'), before)
        await self.browser.close()
      seq = self.end_session()
      self.assertNotIn('c#1', seq)
    self.run_async(go())


  def test_4_phone_touch_and_layout(self):
    if BROWSER != 'chromium':
      self.skipTest('toque real via CDP só no Chromium')

    async def go():
      async with async_playwright() as pw:
        self.browser = await pw.chromium.launch()
        ctx = await self.browser.new_context(viewport={'width': 390, 'height': 844}, has_touch=True, is_mobile=True,
                                             device_scale_factor=3)
        pg = await ctx.new_page()
        errors = []
        pg.on('pageerror', lambda e: errors.append(str(e)))
        await pg.goto('http://127.0.0.1:%d/' % self.peers[0]['http_port'])
        self.start({'ordering': 'lamport', 'mode': 'interactive'})
        await asyncio.sleep(0.8)
        self.assertLessEqual(await pg.evaluate('document.documentElement.scrollWidth'), 390, 'rolagem horizontal')
        cdp = await ctx.new_cdp_session(pg)
        pts = [await self.to_page(pg, x, 400 + 150 * math.sin(x / 120)) for x in range(150, 1130, 40)]
        await cdp.send('Input.dispatchTouchEvent', {'type': 'touchStart', 'touchPoints': [{'x': pts[0][0], 'y': pts[0][1]}]})
        for x, y in pts[1:]:
          await cdp.send('Input.dispatchTouchEvent', {'type': 'touchMove', 'touchPoints': [{'x': x, 'y': y}]})
          await asyncio.sleep(0.02)
        await cdp.send('Input.dispatchTouchEvent', {'type': 'touchEnd', 'touchPoints': []})
        await asyncio.sleep(1.0)
        self.assertGreater(int(await self.text(pg, '#delivered')), 0, 'o traço feito com o dedo não foi entregue')
        self.assertEqual(await self.text(pg, '#mine'), '0')
        self.assertEqual(await pg.evaluate('window.scrollY'), 0, 'o arraste não pode rolar a página')
        self.assertEqual(errors, [])
        await pg.screenshot(path=os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'logs', 'phone.png'))
        await self.browser.close()
      seq = self.end_session()
      self.assertTrue(any(k.startswith('p0-') for k in seq))
    self.run_async(go())


if __name__ == '__main__':
  unittest.main()
