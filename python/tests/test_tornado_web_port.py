from hgraph.adaptors.tornado._tornado_web import TornadoWeb


def test_ephemeral_web_instances_are_unshared_and_report_the_bound_port():
    # Port 0 has no name to share a server by, so each request gets its own
    # server; the port the kernel chose is visible only while it listens.
    first = TornadoWeb.instance(0)
    second = TornadoWeb.instance(0)
    assert first is not second
    assert first.port == 0
    assert second.port == 0

    first.start()
    try:
        assert first.port != 0
        assert second.port == 0
    finally:
        first.stop()
    assert first.port == 0
