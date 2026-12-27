"""Exercise the installed nextmini_py wheel without a controller or a TUN device."""

import sys

import nextmini_py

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
