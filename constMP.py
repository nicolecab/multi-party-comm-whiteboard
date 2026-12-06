import os


def _env(name, default):
  v = os.environ.get('MPC_' + name)
  if v is None:
    return default
  return type(default)(v)


PEER_UDP_PORT = _env('PEER_UDP_PORT', 6789)
PEER_TCP_PORT = _env('PEER_TCP_PORT', 5679)
PEER_HTTP_PORT = _env('PEER_HTTP_PORT', 8000)

N = _env('N', 3)

SERVER_PORT = _env('SERVER_PORT', 5678)
GROUPMNGR_ADDR = _env('GROUPMNGR_ADDR', '127.0.0.1')
GROUPMNGR_TCP_PORT = _env('GROUPMNGR_TCP_PORT', 5680)

RTO_MIN = 0.25
MAX_UDP_PAYLOAD = 60000
