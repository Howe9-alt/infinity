import infinity
import pytest
from infinity.common import ConflictType
from infinity.connection_pool import ConnectionPool
from infinity.errors import ErrorCode
from infinity.infinity_http import infinity_http

from common import common_values


@pytest.mark.usefixtures("http")
@pytest.mark.usefixtures("suffix")
class TestInfinity:
    @pytest.fixture(autouse=True)
    def setup(self, http):
        if http:
            self.uri = common_values.TEST_LOCAL_HOST
            self.infinity_obj = infinity_http()
        else:
            self.uri = common_values.TEST_LOCAL_HOST
            self.infinity_obj = infinity.connect(self.uri)
        assert self.infinity_obj

    def teardown(self):
        res = self.infinity_obj.disconnect()
        assert res.error_code == ErrorCode.OK

    # @pytest.mark.skip(reason = "cluster fail")
    @pytest.mark.usefixtures("skip_if_local_infinity")
    def test_connection_pool(self, suffix):
        connection_pool = ConnectionPool(uri=self.uri, max_size=8)
        assert len(connection_pool.free_pool_) == 8

        infinity_obj = connection_pool.get_conn()
        _ = connection_pool.get_conn()  # It's safe for user to not releasing (due to exception or some other reasons) a connection created by ConnectionPool
        _ = connection_pool.get_conn()  # It's safe for user to not releasing (due to exception or some other reasons) a connection created by ConnectionPool
        assert infinity_obj
        assert len(connection_pool.free_pool_) == 5

        infinity_obj.drop_database(
            "my_database" + suffix, conflict_type=ConflictType.Ignore
        )
        db = infinity_obj.create_database("my_database" + suffix)
        assert db

        res = infinity_obj.list_databases()
        print(res.db_names)
        assert res is not None

        res.db_names.sort()

        assert "default_db" in res.db_names
        assert "my_database" + suffix in res.db_names

        infinity_obj.drop_database(
            "my_database" + suffix, conflict_type=ConflictType.Error
        )

        connection_pool.release_conn(infinity_obj)
        assert len(connection_pool.free_pool_) == 6

        external_infinity_obj = infinity.connect(self.uri)
        connection_pool.release_conn(external_infinity_obj)
        assert (
            len(connection_pool.free_pool_) == 7
        )  # It's safe for user to release a connection not created by ConnectionPool

        try:
            connection_pool.release_conn(infinity_obj)
        except Exception as e:
            print(e)
        else:
            assert "no exception when double release" == 0
        connection_pool.destroy()


def test_release_conn_not_blocked_by_slow_create_conn(monkeypatch):
    import threading

    connect_entered = threading.Event()
    allow_connect_finish = threading.Event()
    created = []

    class DummyConn:
        def disconnect(self):
            pass

    def fake_connect(uri, **kwargs):
        if len(created) >= 1:
            connect_entered.set()
            assert allow_connect_finish.wait(timeout=5.0)
        conn = DummyConn()
        created.append((conn, kwargs))
        return conn

    monkeypatch.setattr(infinity, "connect", fake_connect)
    pool = ConnectionPool(uri=common_values.TEST_LOCAL_HOST, max_size=1)
    borrowed = pool.get_conn()

    result = []

    def worker():
        result.append(pool.get_conn())

    t = threading.Thread(target=worker)
    t.start()
    assert connect_entered.wait(timeout=2.0)

    # release_conn() must complete promptly even while worker is blocked in infinity.connect().
    released = threading.Event()

    def releaser():
        pool.release_conn(borrowed)
        released.set()

    rt = threading.Thread(target=releaser)
    rt.start()
    assert released.wait(timeout=1.0), (
        "release_conn deadlocked behind slow get_conn/_create_conn"
    )
    rt.join(timeout=1.0)

    allow_connect_finish.set()
    t.join(timeout=2.0)
    assert len(result) == 1
    pool.destroy()


@pytest.mark.parametrize(
    "bad_timeout",
    [0, -1, -0.5, True, False, "1", float("nan"), float("inf"), float("-inf")],
)
def test_connection_pool_rejects_invalid_timeout(monkeypatch, bad_timeout):
    monkeypatch.setattr(infinity, "connect", lambda uri, **kwargs: None)
    host = common_values.TEST_LOCAL_HOST
    with pytest.raises(ValueError):
        ConnectionPool(uri=host, max_size=1, timeout=bad_timeout)


def test_connection_pool_forwards_timeout_and_destroy_locks(monkeypatch):
    import threading

    seen = []
    disconnected = []
    lock_state_during_disconnect = []

    class DummyConn:
        def __init__(self, idx):
            self.idx = idx

        def disconnect(self):
            lock_state_during_disconnect.append(pool.lock_.locked())
            disconnected.append(self.idx)

    def fake_connect(uri, **kwargs):
        seen.append(kwargs)
        return DummyConn(len(seen))

    monkeypatch.setattr(infinity, "connect", fake_connect)
    pool = ConnectionPool(uri=common_values.TEST_LOCAL_HOST, max_size=2, timeout=2.5)
    assert seen == [{"timeout": 2.5}, {"timeout": 2.5}]

    # Verify destroy() acquires self.lock_ to snapshot/clear free_pool_, and
    # releases self.lock_ before calling conn.disconnect().
    destroy_done = threading.Event()

    def run_destroy():
        pool.destroy()
        destroy_done.set()

    with pool.lock_:
        t = threading.Thread(target=run_destroy)
        t.start()
        assert not destroy_done.wait(timeout=0.1), (
            "destroy() must wait for self.lock_ before clearing free_pool_"
        )
        assert len(pool.free_pool_) == 2

    assert destroy_done.wait(timeout=2.0)
    t.join(timeout=2.0)
    assert pool.free_pool_ == []
    assert sorted(disconnected) == [1, 2]
    assert lock_state_during_disconnect == [False, False]


@pytest.mark.parametrize(
    "bad_timeout",
    [0, -1, True, False, "1", float("nan"), float("inf"), float("-inf")],
)
def test_thrift_client_rejects_invalid_timeout(bad_timeout):
    from infinity.remote_thrift import client as sdk_client

    host = common_values.TEST_LOCAL_HOST
    with pytest.raises(ValueError):
        sdk_client.ThriftInfinityClient(host, timeout=bad_timeout)


def test_thrift_client_timeout_ordering_reconnect_and_cleanup(monkeypatch):
    from types import SimpleNamespace

    from infinity.common import InfinityException
    from infinity.remote_thrift import client as sdk_client
    from thrift.Thrift import TApplicationException
    from thrift.transport.TTransport import TTransportException

    host = common_values.TEST_LOCAL_HOST
    events = []
    fail_mode = {"mode": "ok"}

    class FakeTSocket:
        def __init__(self, ip, port):
            events.append(("socket", ip, port))
            self.timeout = None

        def setTimeout(self, ms):
            events.append(("setTimeout", ms))
            self.timeout = ms

    class FakeTransport:
        def __init__(self, sock):
            self.sock = sock

        def open(self):
            events.append(("open", self.sock.timeout))
            if fail_mode["mode"] == "open":
                raise OSError("open failed")

        def close(self):
            events.append(("close",))

    class FakeProtocol:
        def __init__(self, transport):
            self.transport = transport

    class FakeServiceClient:
        def __init__(self, protocol):
            self.protocol = protocol

        def Connect(self, req):
            events.append(("Connect",))
            if fail_mode["mode"] == "tapp":
                raise TApplicationException(
                    TApplicationException.PROTOCOL_ERROR, "proto fail"
                )
            if fail_mode["mode"] == "errcode":
                return SimpleNamespace(error_code=1234, error_msg="no", session_id=0)
            return SimpleNamespace(error_code=0, error_msg="", session_id=77)

        def ListDatabase(self, req):
            events.append(("ListDatabase",))
            if fail_mode["mode"] == "rpc_timeout_once":
                fail_mode["mode"] = "ok"
                raise TTransportException(TTransportException.TIMED_OUT, "timed out")
            if fail_mode["mode"] == "rpc_tapp":
                raise TApplicationException(
                    TApplicationException.UNKNOWN_METHOD, "unknown"
                )
            return SimpleNamespace(error_code=0, error_msg="", db_names=["db"])

    monkeypatch.setattr(sdk_client.TSocket, "TSocket", FakeTSocket)
    monkeypatch.setattr(sdk_client.TTransport, "TBufferedTransport", FakeTransport)
    monkeypatch.setattr(sdk_client.TBinaryProtocol, "TBinaryProtocol", FakeProtocol)
    monkeypatch.setattr(sdk_client.InfinityService, "Client", FakeServiceClient)

    # 1. setTimeout is called in ms BEFORE open() and Connect().
    client = sdk_client.ThriftInfinityClient(host, try_times=2, timeout=3.5)
    assert events[:4] == [
        ("socket", host.ip, host.port),
        ("setTimeout", 3500.0),
        ("open", 3500.0),
        ("Connect",),
    ]
    assert client.session_id == 77

    # 2. Timed-out RPC triggers retry_wrapper reconnect with the same timeout_ms.
    events.clear()
    fail_mode["mode"] = "rpc_timeout_once"
    res = client.list_databases()
    assert res.error_code == 0
    assert ("setTimeout", 3500.0) in events
    assert events.count(("ListDatabase",)) == 2

    # 3. TApplicationException still maps to PROTOCOL_ERROR without retry.
    events.clear()
    fail_mode["mode"] = "rpc_tapp"
    with pytest.raises(InfinityException) as exc_info:
        client.list_databases()
    assert exc_info.value.error_code == ErrorCode.PROTOCOL_ERROR
    assert events.count(("ListDatabase",)) == 1

    # 4. open() / TApplicationException / nonzero error_code in _reconnect close transport.
    for mode, expected_exc in [
        ("open", OSError),
        ("tapp", InfinityException),
        ("errcode", InfinityException),
    ]:
        events.clear()
        fail_mode["mode"] = mode
        with pytest.raises(expected_exc):
            sdk_client.ThriftInfinityClient(host, timeout=1.0)
        assert ("close",) in events
