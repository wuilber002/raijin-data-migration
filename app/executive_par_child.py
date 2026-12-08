"""One bounded HTTP operation. Never import main, DB settings, SDKs or secrets."""
import base64
import ctypes
import http.client
import ipaddress
import json
import os
import re
import signal
import socket
import ssl
import sys
from urllib.parse import urlsplit

from app.executive_par import MAX_BODY, normalize_url


class PublicHTTPS(http.client.HTTPSConnection):
    def connect(self):
        addresses = socket.getaddrinfo(self.host, 443, type=socket.SOCK_STREAM)
        if not addresses or any(not ipaddress.ip_address(item[4][0]).is_global for item in addresses):
            raise ValueError('Non-public endpoint')
        # Pin validated numeric addresses while preserving original TLS SNI.
        last = None
        for _family,_kind,_proto,_name,address in addresses[:8]:
            sock = None
            try:
                sock = socket.create_connection((address[0],443), timeout=5)
                self.sock = self._context.wrap_socket(sock, server_hostname=self.host)
                return
            except OSError as error:
                last = error
                if sock is not None:
                    sock.close()
        raise last or OSError('Connection unavailable')


def execute(payload):
    url = payload['url']; base = url[:url.index('/o/')+3]
    normalize_url(base)
    parts = urlsplit(url)
    body = base64.b64decode(payload.get('body',''), validate=True)
    if len(body) > MAX_BODY or payload['method'] not in ('HEAD','PUT'):
        raise ValueError()
    allowed = {'If-Match','If-None-Match','Content-MD5','opc-meta-raijin-sequence','opc-meta-raijin-sha256','opc-meta-raijin-data-as-of'}
    headers = payload.get('headers',{})
    if not set(headers) <= allowed or any(not isinstance(v,str) or len(v)>256 or '\n' in v or '\r' in v for v in headers.values()):
        raise ValueError()
    headers.update({'Content-Type':'text/csv; charset=utf-8','Cache-Control':'no-store',
        'Content-Length':str(len(body)),'User-Agent':'raijin-executive-csv/1'})
    connection = PublicHTTPS(parts.hostname, timeout=5, context=ssl.create_default_context())
    try:
        connection.request(payload['method'], parts.path, body=body if payload['method']=='PUT' else None, headers=headers)
        response = connection.getresponse()
        result = {'status':response.status}
        for name,key,pattern in (('etag','etag',r'[\x21-\x7e]{1,200}'),
            ('opc-request-id','request_id',r'[A-Za-z0-9:/_.-]{1,200}'),
            ('opc-meta-raijin-sequence','sequence',r'[0-9]{1,19}'),
            ('opc-meta-raijin-sha256','sha256',r'[a-f0-9]{64}')):
            value = response.getheader(name,'')
            if re.fullmatch(pattern,value):
                result[key] = value
        # No redirects, response-body reads or provider-error text.
        return result
    finally:
        connection.close()


def main():
    try:
        expected = int(sys.argv[1])
        if ctypes.CDLL(None).prctl(1,signal.SIGKILL) != 0 or os.getppid() != expected:
            return 1
        raw = sys.stdin.buffer.read(12*1024**2+1)
        if len(raw)>12*1024**2:
            return 1
        result = execute(json.loads(raw))
    except BaseException:
        result = {'status':0,'code':'PAR_TRANSPORT_FAILED'}
    sys.stdout.write(json.dumps(result,separators=(',',':')))
    return 0


if __name__=='__main__':
    sys.exit(main())
