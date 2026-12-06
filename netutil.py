import json
import socket
import struct
import urllib.request

_HDR = struct.Struct('!I')
MAX_TCP_MSG = 64 * 1024 * 1024


def dumps(obj):
  return json.dumps(obj, separators=(',', ':')).encode('utf-8')


def loads(data):
  return json.loads(data.decode('utf-8'))


def send_msg(sock, obj):
  data = dumps(obj)
  sock.sendall(_HDR.pack(len(data)) + data)


def _recv_exact(sock, n):
  buf = bytearray()
  while len(buf) < n:
    chunk = sock.recv(min(65536, n - len(buf)))
    if not chunk:
      raise ConnectionError('conexão fechada no meio da mensagem')
    buf += chunk
  return bytes(buf)


def recv_msg(sock):
  (n,) = _HDR.unpack(_recv_exact(sock, _HDR.size))
  if n > MAX_TCP_MSG:
    raise ValueError('mensagem grande demais: %d bytes' % n)
  return loads(_recv_exact(sock, n))


def request(addr, obj, timeout=10.0, expect_reply=True):
  with socket.create_connection(addr, timeout=timeout) as s:
    send_msg(s, obj)
    return recv_msg(s) if expect_reply else None


def listen_tcp(port, backlog=16):
  s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
  s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
  s.bind(('0.0.0.0', port))
  s.listen(backlog)
  return s


def get_public_ip():
  with urllib.request.urlopen('https://api.ipify.org', timeout=10) as r:
    return r.read().decode('utf8').strip()


def local_ip_towards(host, port):
  s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
  try:
    s.connect((socket.gethostbyname(host), port))
    return s.getsockname()[0]
  finally:
    s.close()
