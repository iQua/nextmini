# The image sets RUST_LOG for the node. uv would log every step with it.
unset RUST_LOG
# Gloo takes the network of the host name by default, which bypasses Nextmini.
mpirun --allow-run-as-root \
  -np 4 \
  -H 10.0.0.1:1,10.0.0.2:1,10.0.0.3:1,10.0.0.4:1 \
  -x MASTER_ADDR=10.0.0.1 \
  -x MASTER_PORT=1234 \
  -x GLOO_SOCKET_IFNAME=utun \
  -x PATH \
  -bind-to none \
  -map-by :OVERSUBSCRIBE \
  sh -c 'export RANK=$OMPI_COMM_WORLD_RANK; export WORLD_SIZE=$OMPI_COMM_WORLD_SIZE; uv run lenet5.py'
