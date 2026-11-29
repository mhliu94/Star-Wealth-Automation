"""Prepare verified TLS connections alongside an order's independent preflight reads."""
from concurrent.futures import ThreadPoolExecutor
import http.client
import ssl
import threading
import time


class PreparedHTTPS:
    """Each connected socket carries a single HTTP exchange. Priming sends no HTTP data."""

    def __init__(self, timeout, context=None):
        self.timeout = timeout
        self.context = context or ssl.create_default_context()
        self.lock = threading.Lock()
        self.pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="broker-tls")
        self.pending = {}
        self.closed = False

    def _new(self, host, timeout):
        return http.client.HTTPSConnection(host, timeout=timeout, context=self.context)

    def _connect(self, host):
        connection = self._new(host, self.timeout)
        try:
            connection.connect()
            return time.monotonic(), connection
        except BaseException:
            connection.close()
            raise

    def _discard_expired(self, slots):
        for future in tuple(slots):
            if not future.done():
                continue
            if future.cancelled() or future.exception() is not None:
                slots.remove(future)
            elif time.monotonic() - future.result()[0] > 3:
                slots.remove(future)
                future.result()[1].close()

    def prime(self, host, count=1):
        with self.lock:
            if self.closed:
                return
            slots = self.pending.setdefault(host, [])
            self._discard_expired(slots)
            for _ in range(min(2, count) - len(slots)):
                slots.append(self.pool.submit(self._connect, host))

    def take(self, host, timeout):
        with self.lock:
            slots = self.pending.get(host, [])
            self._discard_expired(slots)
            for future in slots:
                if future.done():
                    slots.remove(future)
                    connection = future.result()[1]
                    connection.timeout = timeout
                    connection.sock.settimeout(timeout)
                    return connection
        return self._new(host, timeout)

    def close(self):
        with self.lock:
            self.closed = True
            pending = self.pending
            self.pending = {}
        self.pool.shutdown(wait=True, cancel_futures=True)
        for slots in pending.values():
            for future in slots:
                if not future.cancelled() and future.exception() is None:
                    future.result()[1].close()
