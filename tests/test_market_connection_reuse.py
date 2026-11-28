import http.client
from unittest.mock import Mock
import pytest
from starwealth.transport import Transport,OPERATIONS


class Connection:
    def __init__(self,host):
        self.host=host;self.closed=False;self.failure=None;self.will_close=False
        self.calls=[]
    def request(self,method,path,**kwargs):
        self.calls.append((method,path))
        if self.failure:raise self.failure
    def getresponse(self):
        return type("Response",(),{"status":200,"will_close":self.will_close,
                                   "read":lambda s,n:b"{}","isclosed":lambda s:True,
                                   "getheader":lambda s,*a:"application/json"})()
    def close(self):self.closed=True


def test_only_market_reads_reuse_tls_and_trade_writes_get_fresh_sockets(monkeypatch):
    connections=[]
    def make(host,**kwargs):
        c=Connection(host);connections.append(c);return c
    monkeypatch.setattr(http.client,"HTTPSConnection",make)
    transport=Transport({})
    for name in ("market_status","quote","create","create","holdings"):
        host,path,_=OPERATIONS[name];transport.post(host,path,{},None)
    assert len(connections)==4
    assert len(connections[0].calls)==2 and not connections[0].closed
    assert all(c.closed for c in connections[1:])


def test_stale_market_read_reconnects_once_and_writes_never_retry(monkeypatch):
    pool=[]
    def make(host,**kwargs):
        c=Connection(host);pool.append(c)
        if host==OPERATIONS['create'][0]:c.failure=http.client.RemoteDisconnected()
        return c
    monkeypatch.setattr(http.client,"HTTPSConnection",make)
    t=Transport({})
    h,p,_=OPERATIONS["market_status"];t.post(h,p,{},None)
    pool[0].failure=ConnectionResetError()
    t.post(h,p,{},None)
    assert len(pool)==2 and pool[0].closed
    h,p,_=OPERATIONS["create"]
    with pytest.raises(http.client.RemoteDisconnected):
        t.post(h,p,{},b"test")
    assert len(pool)==3 and pool[-1].closed
