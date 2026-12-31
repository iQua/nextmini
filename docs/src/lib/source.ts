import { docs } from "fumadocs-mdx:collections/server";
import { loader } from "fumadocs-core/source";
import { lucideIconsPlugin } from "fumadocs-core/source/lucide-icons";

// The menu and the order of the pages are in the `meta.json` files of content/docs.
export const source = loader({
	source: docs.toFumadocsSource(),
	baseUrl: "/docs",
	plugins: [lucideIconsPlugin()],
});
