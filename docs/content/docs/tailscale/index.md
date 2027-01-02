---
title: "6. Connect Tailscale apps"
description: "A private network for your own machines, with Nextmini's controller as the control server and the ordinary Tailscale app."
---

Your laptop, your desktop computer at home and the nodes of an experiment should reach each other as if they stood in one room, and nobody else should get in. Can the ordinary Tailscale app do this without the company behind it?

Yes. The controller can be the control server for these apps, beside its work for the experiment. Afterwards you can run a private network of your own, decide who may reach what in it, and look into an experiment from your laptop.

1. [What a private network consists of](/docs/tailscale/what-you-get): an app, a control server and a relay, and what works with them.
2. [Your first private network](/docs/tailscale/first-network): three machines in containers on one computer, every step by hand.
3. [Let machines join](/docs/tailscale/join): keys, and links that you approve.
4. [Let machines leave](/docs/tailscale/leave): the list, a lost laptop, and keys that end.
5. [Names and relays](/docs/tailscale/names): who knows the names, and which way the packets take.
6. [Who may reach whom](/docs/tailscale/access-rules): open one port for one person.
7. [Reach the nodes of your experiment](/docs/tailscale/reach-nodes): the five nodes of this book, from the laptop.
8. [Rules for nodes](/docs/tailscale/node-rules): two people use one experiment.
9. [Use the Internet through your network](/docs/tailscale/internet) and see which address a website gets.
10. [Choose the exit by destination](/docs/tailscale/choose-exit) and change it while the network runs.
11. [Choose the exit by name](/docs/tailscale/choose-exit-by-name) and see who asks for each address.
12. [Split the way to a website](/docs/tailscale/split-website) and compare two downloads of the same file.
13. [A program between machines: Rex](/docs/tailscale/rex) connects terminals on different machines.
14. [On your own machines](/docs/tailscale/own-machines) uses a name and a certificate.
15. [When something restarts](/docs/tailscale/restarts) explains what your machines notice and how many fit.

If you are in a hurry, read pages 1 and 2, then page 14. Pages 3 to 9, 13 and 15 each begin with the network of page 2, which one command builds again. Pages 9 to 12 use the same example. Keep the containers running and the same shell open as you go from one to the next.
