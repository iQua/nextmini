"""Exercise the installed nextmini_py wheel without a controller or a TUN device."""

import inspect
import sys

import nextmini_py

dp = nextmini_py.Dataplane
ports = {"src_port", "dst_port"}
for method in (
    dp.send_data,
    dp.send_data_from_file,
    dp.receive_data,
    dp.receive_data_to_file,
    dp.receive_data_async,
):
    parameters = inspect.signature(method).parameters
    assert ports.isdisjoint(parameters), method.__name__
    # File and buffer transfers take the same options.
    assert parameters["epoch"].default == 0, method.__name__
    assert parameters["use_tbp"].default is None, method.__name__
for method in (dp.send_data, dp.send_data_from_file):
    options = {"trees", "directed_edges", "ready_grace_ms"}
    assert options <= inspect.signature(method).parameters.keys(), method.__name__
for method in (
    dp.send_to_node,
    dp.register_receiver_from_node,
    dp.register_receiver_for_group,
):
    assert ports <= inspect.signature(method).parameters.keys(), method.__name__

builder = nextmini_py.PacketBuilder()
assert builder.write(b"nextmini") == 8
packet = builder.freeze()
assert len(builder) == 0
assert packet.read() == b"nextmini"
assert packet.slice(4).read() == b"mini"
refs = sys.getrefcount(packet)
for _ in range(5):
    with memoryview(packet) as view:
        assert view.readonly and view.format == "B"
        assert view.shape == (8,) and view.strides == (1,)
        assert view.tobytes() == b"nextmini"
        assert sys.getrefcount(packet) == refs + 1
    assert sys.getrefcount(packet) == refs

with memoryview(packet.slice(4)) as tail:
    assert tail.tobytes() == b"mini"
