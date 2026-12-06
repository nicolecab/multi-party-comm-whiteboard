import json
import mimetypes
import os
import queue
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

STATIC = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'static')


class WebUI:
  def __init__(self, peer, port):
    self.peer = peer
    self.clients = set()
    self.lock = threading.Lock()
    ui = self

    class Handler(BaseHTTPRequestHandler):
      protocol_version = 'HTTP/1.1'

      def log_message(self, *a):
        pass

      def _send(self, code, body, ctype='application/json; charset=utf-8'):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(data)

      def do_GET(self):
        path = self.path.split('?', 1)[0]
        if path == '/events':
          return ui._sse(self)
        if path == '/':
          path = '/static/index.html'
        if path.startswith('/static/'):
          name = os.path.normpath(path[len('/static/'):])
          full = os.path.join(STATIC, name)
          if not name.startswith('..') and os.path.isfile(full):
            with open(full, 'rb') as f:
              ctype = mimetypes.guess_type(full)[0] or 'application/octet-stream'
              if ctype.startswith('text/') or ctype.endswith('javascript'):
                ctype += '; charset=utf-8'
              return self._send(200, f.read(), ctype)
        self._send(404, {'error': 'not found'})

      def do_POST(self):
        if self.path != '/op':
          return self._send(404, {'error': 'not found'})
        try:
          n = int(self.headers.get('Content-Length', 0))
          if n > 1_000_000:
            raise ValueError('corpo grande demais')
          data = json.loads(self.rfile.read(n) or b'null')
        except ValueError as e:
          return self._send(400, {'ok': False, 'error': str(e)})
        ops = data if isinstance(data, list) else [data]
        ok, err = True, None
        for op in ops[:64]:
          ok, err = ui.peer.local_op(op)
          if not ok:
            break
        self._send(200 if ok else 409, {'ok': ok, 'error': err})

    self.httpd = ThreadingHTTPServer(('0.0.0.0', port), Handler)
    self.httpd.daemon_threads = True
    threading.Thread(target=self.httpd.serve_forever, daemon=True, name='http').start()

  def _sse(self, h):
    q = queue.Queue(maxsize=100000)
    with self.peer.ui_lock:
      hello = self.peer.snapshot()
      with self.lock:
        self.clients.add(q)
    try:
      h.send_response(200)
      h.send_header('Content-Type', 'text/event-stream; charset=utf-8')
      h.send_header('Cache-Control', 'no-store')
      h.send_header('Connection', 'keep-alive')
      h.end_headers()
      h.close_connection = True
      self._write(h, 'hello', hello)
      while True:
        try:
          ev, data = q.get(timeout=15)
        except queue.Empty:
          h.wfile.write(b': ping\n\n')
          h.wfile.flush()
          continue
        if ev == '__close__':
          return
        self._write(h, ev, data)
    except OSError:
      pass
    finally:
      with self.lock:
        self.clients.discard(q)

  @staticmethod
  def _write(h, ev, data):
    h.wfile.write(('event: %s\ndata: %s\n\n' % (ev, json.dumps(data, separators=(',', ':')))).encode())
    h.wfile.flush()

  def push(self, ev, data):
    with self.lock:
      for q in list(self.clients):
        try:
          q.put_nowait((ev, data))
        except queue.Full:
          self.clients.discard(q)
          with q.mutex:
            q.queue.clear()
          q.put_nowait(('__close__', None))
