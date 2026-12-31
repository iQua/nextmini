# Nextmini documentation

This folder contains the documentation for Nextmini. The pages are under `content/docs`.

Install the locked dependencies first, then start the development server:

```bash
bun install --frozen-lockfile
bun dev
```

To check the types and build:

```bash
bun run types:check
bun run build
```

From the root of the repository, check that all links, headings, images and menus lead somewhere:

```bash
python3 utils/docs_links.py
```

A page that you move or rename needs a line in `src/lib/moved.ts`, so that old links still work. The order of the menu is in the `meta.json` of each folder.

## How to write a page

The documentation is a book for people who study networks and have never seen Nextmini. Chapters 1 to 8 are read, chapter 9 is for people who change the code, and chapter 10 is for looking things up.

1. **Begin with a question or a situation**, not with a definition, a setting or a file name. Answer it on the page.
2. **One idea per section.** Explain a new word where it first appears, and only there.
3. **Use the five nodes**: source 1, relays 2 and 3, receivers 4 and 5, with the links of `examples/five-nodes`. Change one thing at a time.
4. **Calculate with small numbers**, then show what was measured. Say what kind of machine it was if the number depends on it, but never its name.
5. **Draw what moves, waits or is divided.** The caption tells the reader what to look at.
6. **Short sentences and plain words.** No praise. Nothing that isn't on `main`.
7. **Every command and every output comes from a run.** If you change a command, run the page again from its first line.
8. **Name a setting and link to chapter 10.** Don't list all its values.
9. **End a page of chapters 1 to 8 with "What to remember"**, three lines at most. Example pages end with the cleanup instead.
10. **A chapter opens with a short page**: its question, what the reader can do afterwards, and the pages in order.

Two examples. The first shows a beginning, the second a small calculation.

> Instead of: "The scheduler maintains a bounded FIFO queue of `queue_capacity` packets per next hop."
>
> Write: "A program on node 1 sends 20 MB per second to node 4. The link from node 1 to node 2 is fast, but the one from node 2 to node 4 takes only 10 MB per second. Half of the data has no place on it. Where does it go?"

> Instead of: "Large queues may introduce considerable additional latency."
>
> Write: "1,000 packets × 1,400 bytes = 1.4 MB. At 10 MB per second, that takes 140 milliseconds." Then the `ping` that shows 140 ms.

## How to draw

`excalidraw/five_nodes.py` draws all pictures of the five nodes. Add a function with `@drawing("name")`, run the script and look at both versions, light and dark, in the page and at the width of a phone. Never edit its results by hand.

- Nodes are green. The path or tree over node 2 is blue, the one over node 3 orange. Queues are purple. Waiting and loss are orange too.
- A drawing is at most 800 wide, and its text is at least 16 high. Then nothing gets too small on the page.

Put it into a page that ends in `.mdx`, with the size that the script prints:

```mdx
<Figure
  name="queue-full"
  width={808}
  height={328}
  alt="What a reader who can't see the drawing needs to know."
>
  What to look at.
</Figure>
```
