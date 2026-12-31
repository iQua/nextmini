/** Old addresses of pages below /docs/, and the page that has their text now. The server answers with 301. */
export const movedPages = new Map([
	['devel', 'extend/build-and-test'],
	['devel/testbed', 'extend/testbed'],
	['devel/multicast', 'extend/test-multicast'],
	['devel/probe', 'run/measure-a-link'],
	['design/architecture', 'extend/architecture'],
	['design/dataplane', 'extend/node'],
	['design/multicast-groups', 'extend/multicast-groups'],
	['design/python-api-design', 'extend/python-module'],
	['design/routes_example', 'network/custom-routes'],
	['design/walkthrough', 'extend/code-tour'],
	['config', 'reference'],
	['config/controller', 'reference/controller'],
	['config/tailnet', 'tailscale/setup'],
	['config/dataplane', 'reference/node'],
	['config/lossless', 'reference/lossless'],
	['config/transport', 'links/transport'],
	['config/enums', 'reference/values'],
	['config/environment', 'reference/environment'],
	['config/examples', 'reference/example-configurations'],
	['examples/local/simple', 'first-run'],
	['examples/local/simple-flow', 'traffic/flows'],
	['examples/local/simple-max', 'links/max-mode'],
	['examples/local/smoltcp-test', 'traffic/weighted-flows'],
	['examples/local/splice-test', 'links/splice'],
	['examples/local/curl', 'traffic/curl'],
	['examples/local/routes', 'network/topology-and-routes'],
	['examples/local/multi-nodes', 'run/many-containers'],
	['examples/networking/namespace', 'run/namespace-ring'],
	['examples/networking/ns-flow', 'run/namespace-flows'],
	['examples/networking/ns-lossless', 'run/namespace-lossless'],
	['examples/networking/multicast-flow', 'traffic/multicast-group'],
	['examples/networking/multicast-docker', 'traffic/multicast-file'],
	['examples/networking/spring', 'studies/spring'],
	['examples/networking/public-network', 'run/several-machines'],
	['examples/workloads/pytorch', 'traffic/pytorch'],
	['examples/workloads/lp', 'studies/tree-program'],
	['namespace-mode', 'run/namespace-mode'],
	['python-api', 'reference/python-api'],
]);

/**
 * Headings that are now on another page. A browser keeps the part after `#` when it follows a redirect, so a heading
 * needs a line here only if it is no longer on the page that its old address leads to.
 */
export const movedHeadings = new Map([
	['/docs#birds-eye-architecture', '/docs/extend/architecture'],
	['/docs/examples#before-you-start', '/docs/install#before-you-start'],
	['/docs/examples#when-a-run-doesnt-start', '/docs/install#when-a-run-doesnt-start'],
	['/docs/examples#remove-everything', '/docs/install#remove-everything'],
]);
