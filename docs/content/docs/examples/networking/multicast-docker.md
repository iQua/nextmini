---
title: "Multicast in Docker"
description: "Runs a source and two receivers with lossless multicast, artifact capture, and checksum-based verification."
---

Node 1 sends a tensor of 1 GB over two trees to nodes 4 and 5. The first tree branches at node 2, the second at node 3. Then you compare the checksums of the two copies.

## What you need

The [steps before you start](/docs/examples#before-you-start) and [`uv`](https://docs.astral.sh/uv/getting-started/installation/). The tensor and its two copies take 3 GB. Compiling the Python module took 4 minutes on our machine, on each run. The whole page takes 5 minutes.

## Run it

1. In terminal 1, build the images.

   ```bash
   cd ~/nextmini/examples/multicast-docker
   docker compose build
   ```

2. Start everything and leave it running.

   ```bash
   docker compose up
   ```

   The five node containers first compile the Python module. Then the source writes a random tensor, creates the group `demo-multicast` and waits for the receivers. Wait until the log shows `Wrote payload to /artifacts/receiver-4.bin`. Wait until it also shows `Wrote payload to /artifacts/receiver-5.bin`.

3. In terminal 2, check that both files arrived.

   ```bash
   cd ~/nextmini/examples/multicast-docker
   ls -lh artifacts
   test -s artifacts/receiver-4.bin && test -s artifacts/receiver-5.bin && echo "Both files are there."
   ```

4. Compare their checksums.

   ```bash
   uv run scripts/verify_received_files.py
   ```

5. Look at the group and at the size of the tensor.

   ```bash
   cat artifacts/group-info.json; echo
   cat artifacts/tensor-metadata.json; echo
   ```

## Check the result

The script finds two files with one checksum:

```text
Total files: 2
Unique checksums: 1

VERIFICATION PASSED: All receivers got identical data
```

The tensor has 1073743450 bytes. The tensor comes from a fixed random seed, so repeating the run with the same image gives the same checksum. Another PyTorch version or processor may give another one.

## Repeat it or change it

Clean up first. To send a file of your own or to use other nodes, change the `command` lines in `docker-compose.yml`. The two trees are in `controller-config.toml`. For the messages behind this example, see the [multicast flow lifecycle](/docs/examples/networking/multicast-flow) and the [integration guide](/docs/devel/multicast).

## Clean up

1. Press `Ctrl+C` in terminal 1.
2. In terminal 2, remove the containers, the network, the database and the compiled module. Then remove the 3 GB of results.

   ```bash
   docker compose down --volumes
   docker compose ps --all
   rm -f artifacts/*.pt artifacts/*.bin artifacts/*.json
   git status --short .
   ```

   `ps` prints only the header line, and `git status` prints nothing.
