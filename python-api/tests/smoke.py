"""Exercise the installed nextmini_py wheel without a controller or a TUN device."""

import nextmini_py

builder = nextmini_py.PacketBuilder()
assert builder.write(b"nextmini") == 8
packet = builder.freeze()
assert len(builder) == 0
assert packet.read() == b"nextmini"
assert packet.slice(4).read() == b"mini"
assert memoryview(packet).readonly
