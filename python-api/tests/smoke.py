"""Exercise the installed nextmini_py wheel without a controller or a TUN device."""

import inspect

import nextmini_py

builder = nextmini_py.PacketBuilder()
assert builder.write(b"nextmini") == 8
packet = builder.freeze()
assert len(builder) == 0
assert packet.read() == b"nextmini"
assert packet.slice(4).read() == b"mini"
assert memoryview(packet).readonly

# A wheel must expose the same opt-in TBP controls on file and buffer transfers.
for method in ("send_data", "send_data_from_file", "receive_data", "receive_data_async", "receive_data_to_file"):
    parameters = inspect.signature(getattr(nextmini_py.Dataplane, method)).parameters
    assert parameters["use_tbp"].default is None
    assert parameters["epoch"].default == 0
    if method.startswith("send_data"):
        assert {"trees", "directed_edges", "ready_grace_ms"} <= parameters.keys()
assert callable(nextmini_py.Dataplane.tbp_enabled)
assert callable(nextmini_py.Dataplane.abort_session)
