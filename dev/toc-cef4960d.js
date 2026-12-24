// Populate the sidebar
//
// This is a script, and not included directly in the page, to control the total size of the book.
// The TOC contains an entry for each page, so if each page includes a copy of the TOC,
// the total size of the page becomes O(n**2).
class MDBookSidebarScrollbox extends HTMLElement {
    constructor() {
        super();
    }
    connectedCallback() {
        this.innerHTML = '<ol class="chapter"><li class="chapter-item "><li class="part-title">Getting Started</li></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="getting-started/overview.html"><strong aria-hidden="true">1.</strong> Overview</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="getting-started/quickstart.html"><strong aria-hidden="true">2.</strong> Quick Start</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="getting-started/on-demand-loading.html"><strong aria-hidden="true">3.</strong> On-Demand Loading</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="getting-started/aenv-cli/index.html"><strong aria-hidden="true">4.</strong> aenv CLI Reference</a><a class="chapter-fold-toggle"><div>❱</div></a></span><ol class="section"><li class="chapter-item "><span class="chapter-link-wrapper"><a href="getting-started/aenv-cli/authentication.html"><strong aria-hidden="true">4.1.</strong> Authentication</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="getting-started/aenv-cli/sandboxes.html"><strong aria-hidden="true">4.2.</strong> Sandboxes</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="getting-started/aenv-cli/templates.html"><strong aria-hidden="true">4.3.</strong> Templates</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="getting-started/aenv-cli/snapshots.html"><strong aria-hidden="true">4.4.</strong> Snapshots</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="getting-started/aenv-cli/volumes.html"><strong aria-hidden="true">4.5.</strong> Volumes</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="getting-started/aenv-cli/shell-completion.html"><strong aria-hidden="true">4.6.</strong> Shell Completion</a></span></li></ol><li class="chapter-item "><li class="part-title">Deployment</li></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="deployment/docker.html"><strong aria-hidden="true">5.</strong> Docker (Single Node)</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="deployment/docker-compose.html"><strong aria-hidden="true">6.</strong> Docker Compose (Multi-Node Simulation)</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="deployment/static-multi-node.html"><strong aria-hidden="true">7.</strong> Static Multi-Node (Without Kubernetes)</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="deployment/kubernetes.html"><strong aria-hidden="true">8.</strong> Kubernetes (Multi-Node)</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="deployment/snapshot-metadata.html"><strong aria-hidden="true">9.</strong> Snapshot Metadata &amp; Multi-Node Storage</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="deployment/manual-compile.html"><strong aria-hidden="true">10.</strong> Manual Compile (Single Node)</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="deployment/pvm.html"><strong aria-hidden="true">11.</strong> PVM Deployment (When KVM Is Unavailable)</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="deployment/qpl.html"><strong aria-hidden="true">12.</strong> Intel IAA Compression (QPL)</a></span></li><li class="chapter-item "><li class="part-title">Use Cases</li></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="use-cases/python.html"><strong aria-hidden="true">13.</strong> Run Python Code</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="use-cases/codex.html"><strong aria-hidden="true">14.</strong> Run Codex in AgentENV</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="use-cases/miles.html"><strong aria-hidden="true">15.</strong> Train Terminal-Bench-2 with Miles</a></span></li><li class="chapter-item "><li class="part-title">Core Concepts</li></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/overview.html"><strong aria-hidden="true">16.</strong> How AgentENV Works</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/authentication/index.html"><strong aria-hidden="true">17.</strong> Authentication</a><a class="chapter-fold-toggle"><div>❱</div></a></span><ol class="section"><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/authentication/api-authentication.html"><strong aria-hidden="true">17.1.</strong> API Authentication</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/authentication/application-ingress.html"><strong aria-hidden="true">17.2.</strong> Application Ingress Authentication</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/authentication/secure-sandbox.html"><strong aria-hidden="true">17.3.</strong> Secure Sandbox Authentication</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/authentication/access-token-seed.html"><strong aria-hidden="true">17.4.</strong> Sandbox Access-Token Seed</a></span></li></ol><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/teams.html"><strong aria-hidden="true">18.</strong> Teams</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/sandboxes/index.html"><strong aria-hidden="true">19.</strong> Sandboxes</a><a class="chapter-fold-toggle"><div>❱</div></a></span><ol class="section"><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/sandboxes/starting.html"><strong aria-hidden="true">19.1.</strong> Starting a Sandbox</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/sandboxes/working.html"><strong aria-hidden="true">19.2.</strong> Working with Sandboxes</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/sandboxes/auto-eviction.html"><strong aria-hidden="true">19.3.</strong> Auto-Eviction</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/sandboxes/networking.html"><strong aria-hidden="true">19.4.</strong> Networking</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/sandboxes/proxy.html"><strong aria-hidden="true">19.5.</strong> Proxy</a></span></li></ol><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/templates/index.html"><strong aria-hidden="true">20.</strong> Templates</a><a class="chapter-fold-toggle"><div>❱</div></a></span><ol class="section"><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/templates/creating.html"><strong aria-hidden="true">20.1.</strong> Create Your Template</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/templates/managing.html"><strong aria-hidden="true">20.2.</strong> Manage Templates</a></span></li></ol><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/snapshots/index.html"><strong aria-hidden="true">21.</strong> Snapshots</a><a class="chapter-fold-toggle"><div>❱</div></a></span><ol class="section"><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/snapshots/create.html"><strong aria-hidden="true">21.1.</strong> Create a Snapshot</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/snapshots/manage.html"><strong aria-hidden="true">21.2.</strong> Manage Snapshots</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/snapshots/use.html"><strong aria-hidden="true">21.3.</strong> Rootfs as an OCI Image</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/snapshots/p2p.html"><strong aria-hidden="true">21.4.</strong> Optional P2P Visibility</a></span></li></ol><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/volumes/index.html"><strong aria-hidden="true">22.</strong> Volumes</a><a class="chapter-fold-toggle"><div>❱</div></a></span><ol class="section"><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/volumes/create-and-mount.html"><strong aria-hidden="true">22.1.</strong> Create and Mount Volumes</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/volumes/manage.html"><strong aria-hidden="true">22.2.</strong> Manage Volumes</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/volumes/sandbox-forks-and-snapshots.html"><strong aria-hidden="true">22.3.</strong> Sandbox Forks and Snapshots</a></span></li></ol><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/custom-extension/index.html"><strong aria-hidden="true">23.</strong> Custom Extension</a><a class="chapter-fold-toggle"><div>❱</div></a></span><ol class="section"><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/custom-extension/lifecycle-hooks.html"><strong aria-hidden="true">23.1.</strong> Lifecycle Hooks</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="concepts/custom-extension/connect-and-use.html"><strong aria-hidden="true">23.2.</strong> Use the Extension</a></span></li></ol><li class="chapter-item "><li class="part-title">API Reference</li></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="api/index.html"><strong aria-hidden="true">24.</strong> API Reference</a></span></li><li class="chapter-item "><li class="part-title">Integration</li></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="integration/e2b.html"><strong aria-hidden="true">25.</strong> E2B</a></span></li><li class="chapter-item "><li class="part-title">Troubleshooting</li></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="troubleshooting/common-issues.html"><strong aria-hidden="true">26.</strong> Common Issues</a></span></li><li class="chapter-item "><li class="part-title">Configuration</li></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="configuration/control-plane-config.html"><strong aria-hidden="true">27.</strong> Gateway and Scheduler Configuration</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="configuration/reference.html"><strong aria-hidden="true">28.</strong> Runtime Node Configuration</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="configuration/env-vars.html"><strong aria-hidden="true">29.</strong> Environment Variables</a></span></li><li class="chapter-item "><li class="spacer"></li></li><li class="chapter-item "><li class="part-title">Developer Internals</li></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="internals/architecture.html"><strong aria-hidden="true">30.</strong> System Architecture</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="internals/qcow2-layers.html"><strong aria-hidden="true">31.</strong> Read-only QCOW2 Layers</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="internals/networking.html"><strong aria-hidden="true">32.</strong> Sandbox Network Architecture</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="internals/sandbox-testing.html"><strong aria-hidden="true">33.</strong> Sandbox Internals and Testing</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="internals/template-builder-testing.html"><strong aria-hidden="true">34.</strong> Template Builder and Testing</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="internals/buildkit-template-builds.html"><strong aria-hidden="true">35.</strong> BuildKit Template Builds</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="internals/persistence-artifact-inventory.html"><strong aria-hidden="true">36.</strong> Persistence Artifact Inventory</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="internals/proxy-design.html"><strong aria-hidden="true">37.</strong> Proxy Design</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="internals/services.html"><strong aria-hidden="true">38.</strong> Distributed Control Plane</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="internals/p2p-design.html"><strong aria-hidden="true">39.</strong> P2P Artifact Transport</a></span></li><li class="chapter-item "><span class="chapter-link-wrapper"><a href="internals/zfile-benchmark.html"><strong aria-hidden="true">40.</strong> zfile Codec Benchmark</a></span></li></ol>';
        // Set the current, active page, and reveal it if it's hidden
        let current_page = document.location.href.toString().split('#')[0].split('?')[0];
        if (current_page.endsWith('/')) {
            current_page += 'index.html';
        }
        const links = Array.prototype.slice.call(this.querySelectorAll('a'));
        const l = links.length;
        for (let i = 0; i < l; ++i) {
            const link = links[i];
            const href = link.getAttribute('href');
            if (href && !href.startsWith('#') && !/^(?:[a-z+]+:)?\/\//.test(href)) {
                link.href = path_to_root + href;
            }
            // The 'index' page is supposed to alias the first chapter in the book.
            // Check both with and without the '.html' suffix to be robust against pretty URLs
            if (link.href.replace(/\.html$/, '') === current_page.replace(/\.html$/, '')
                || i === 0
                && path_to_root === ''
                && current_page.endsWith('/index.html')) {
                link.classList.add('active');
                let parent = link.parentElement;
                while (parent) {
                    if (parent.tagName === 'LI' && parent.classList.contains('chapter-item')) {
                        parent.classList.add('expanded');
                    }
                    parent = parent.parentElement;
                }
            }
        }
        // Track and set sidebar scroll position
        this.addEventListener('click', e => {
            if (e.target.tagName === 'A') {
                const clientRect = e.target.getBoundingClientRect();
                const sidebarRect = this.getBoundingClientRect();
                sessionStorage.setItem('sidebar-scroll-offset', clientRect.top - sidebarRect.top);
            }
        }, { passive: true });
        const sidebarScrollOffset = sessionStorage.getItem('sidebar-scroll-offset');
        sessionStorage.removeItem('sidebar-scroll-offset');
        if (sidebarScrollOffset !== null) {
            // preserve sidebar scroll position when navigating via links within sidebar
            const activeSection = this.querySelector('.active');
            if (activeSection) {
                const clientRect = activeSection.getBoundingClientRect();
                const sidebarRect = this.getBoundingClientRect();
                const currentOffset = clientRect.top - sidebarRect.top;
                this.scrollTop += currentOffset - parseFloat(sidebarScrollOffset);
            }
        } else {
            // scroll sidebar to current active section when navigating via
            // 'next/previous chapter' buttons
            const activeSection = document.querySelector('#mdbook-sidebar .active');
            if (activeSection) {
                activeSection.scrollIntoView({ block: 'center' });
            }
        }
        // Toggle buttons
        const sidebarAnchorToggles = document.querySelectorAll('.chapter-fold-toggle');
        function toggleSection(ev) {
            ev.currentTarget.parentElement.parentElement.classList.toggle('expanded');
        }
        Array.from(sidebarAnchorToggles).forEach(el => {
            el.addEventListener('click', toggleSection);
        });
    }
}
window.customElements.define('mdbook-sidebar-scrollbox', MDBookSidebarScrollbox);


// ---------------------------------------------------------------------------
// Support for dynamically adding headers to the sidebar.

(function() {
    // This is used to detect which direction the page has scrolled since the
    // last scroll event.
    let lastKnownScrollPosition = 0;
    // This is the threshold in px from the top of the screen where it will
    // consider a header the "current" header when scrolling down.
    const defaultDownThreshold = 150;
    // Same as defaultDownThreshold, except when scrolling up.
    const defaultUpThreshold = 300;
    // The threshold is a virtual horizontal line on the screen where it
    // considers the "current" header to be above the line. The threshold is
    // modified dynamically to handle headers that are near the bottom of the
    // screen, and to slightly offset the behavior when scrolling up vs down.
    let threshold = defaultDownThreshold;
    // This is used to disable updates while scrolling. This is needed when
    // clicking the header in the sidebar, which triggers a scroll event. It
    // is somewhat finicky to detect when the scroll has finished, so this
    // uses a relatively dumb system of disabling scroll updates for a short
    // time after the click.
    let disableScroll = false;
    // Array of header elements on the page.
    let headers;
    // Array of li elements that are initially collapsed headers in the sidebar.
    // I'm not sure why eslint seems to have a false positive here.
    // eslint-disable-next-line prefer-const
    let headerToggles = [];
    // This is a debugging tool for the threshold which you can enable in the console.
    let thresholdDebug = false;

    // Updates the threshold based on the scroll position.
    function updateThreshold() {
        const scrollTop = window.pageYOffset || document.documentElement.scrollTop;
        const windowHeight = window.innerHeight;
        const documentHeight = document.documentElement.scrollHeight;

        // The number of pixels below the viewport, at most documentHeight.
        // This is used to push the threshold down to the bottom of the page
        // as the user scrolls towards the bottom.
        const pixelsBelow = Math.max(0, documentHeight - (scrollTop + windowHeight));
        // The number of pixels above the viewport, at least defaultDownThreshold.
        // Similar to pixelsBelow, this is used to push the threshold back towards
        // the top when reaching the top of the page.
        const pixelsAbove = Math.max(0, defaultDownThreshold - scrollTop);
        // How much the threshold should be offset once it gets close to the
        // bottom of the page.
        const bottomAdd = Math.max(0, windowHeight - pixelsBelow - defaultDownThreshold);
        let adjustedBottomAdd = bottomAdd;

        // Adjusts bottomAdd for a small document. The calculation above
        // assumes the document is at least twice the windowheight in size. If
        // it is less than that, then bottomAdd needs to be shrunk
        // proportional to the difference in size.
        if (documentHeight < windowHeight * 2) {
            const maxPixelsBelow = documentHeight - windowHeight;
            const t = 1 - pixelsBelow / Math.max(1, maxPixelsBelow);
            const clamp = Math.max(0, Math.min(1, t));
            adjustedBottomAdd *= clamp;
        }

        let scrollingDown = true;
        if (scrollTop < lastKnownScrollPosition) {
            scrollingDown = false;
        }

        if (scrollingDown) {
            // When scrolling down, move the threshold up towards the default
            // downwards threshold position. If near the bottom of the page,
            // adjustedBottomAdd will offset the threshold towards the bottom
            // of the page.
            const amountScrolledDown = scrollTop - lastKnownScrollPosition;
            const adjustedDefault = defaultDownThreshold + adjustedBottomAdd;
            threshold = Math.max(adjustedDefault, threshold - amountScrolledDown);
        } else {
            // When scrolling up, move the threshold down towards the default
            // upwards threshold position. If near the bottom of the page,
            // quickly transition the threshold back up where it normally
            // belongs.
            const amountScrolledUp = lastKnownScrollPosition - scrollTop;
            const adjustedDefault = defaultUpThreshold - pixelsAbove
                + Math.max(0, adjustedBottomAdd - defaultDownThreshold);
            threshold = Math.min(adjustedDefault, threshold + amountScrolledUp);
        }

        if (documentHeight <= windowHeight) {
            threshold = 0;
        }

        if (thresholdDebug) {
            const id = 'mdbook-threshold-debug-data';
            let data = document.getElementById(id);
            if (data === null) {
                data = document.createElement('div');
                data.id = id;
                data.style.cssText = `
                    position: fixed;
                    top: 50px;
                    right: 10px;
                    background-color: 0xeeeeee;
                    z-index: 9999;
                    pointer-events: none;
                `;
                document.body.appendChild(data);
            }
            data.innerHTML = `
                <table>
                  <tr><td>documentHeight</td><td>${documentHeight.toFixed(1)}</td></tr>
                  <tr><td>windowHeight</td><td>${windowHeight.toFixed(1)}</td></tr>
                  <tr><td>scrollTop</td><td>${scrollTop.toFixed(1)}</td></tr>
                  <tr><td>pixelsAbove</td><td>${pixelsAbove.toFixed(1)}</td></tr>
                  <tr><td>pixelsBelow</td><td>${pixelsBelow.toFixed(1)}</td></tr>
                  <tr><td>bottomAdd</td><td>${bottomAdd.toFixed(1)}</td></tr>
                  <tr><td>adjustedBottomAdd</td><td>${adjustedBottomAdd.toFixed(1)}</td></tr>
                  <tr><td>scrollingDown</td><td>${scrollingDown}</td></tr>
                  <tr><td>threshold</td><td>${threshold.toFixed(1)}</td></tr>
                </table>
            `;
            drawDebugLine();
        }

        lastKnownScrollPosition = scrollTop;
    }

    function drawDebugLine() {
        if (!document.body) {
            return;
        }
        const id = 'mdbook-threshold-debug-line';
        const existingLine = document.getElementById(id);
        if (existingLine) {
            existingLine.remove();
        }
        const line = document.createElement('div');
        line.id = id;
        line.style.cssText = `
            position: fixed;
            top: ${threshold}px;
            left: 0;
            width: 100vw;
            height: 2px;
            background-color: red;
            z-index: 9999;
            pointer-events: none;
        `;
        document.body.appendChild(line);
    }

    function mdbookEnableThresholdDebug() {
        thresholdDebug = true;
        updateThreshold();
        drawDebugLine();
    }

    window.mdbookEnableThresholdDebug = mdbookEnableThresholdDebug;

    // Updates which headers in the sidebar should be expanded. If the current
    // header is inside a collapsed group, then it, and all its parents should
    // be expanded.
    function updateHeaderExpanded(currentA) {
        // Add expanded to all header-item li ancestors.
        let current = currentA.parentElement;
        while (current) {
            if (current.tagName === 'LI' && current.classList.contains('header-item')) {
                current.classList.add('expanded');
            }
            current = current.parentElement;
        }
    }

    // Updates which header is marked as the "current" header in the sidebar.
    // This is done with a virtual Y threshold, where headers at or below
    // that line will be considered the current one.
    function updateCurrentHeader() {
        if (!headers || !headers.length) {
            return;
        }

        // Reset the classes, which will be rebuilt below.
        const els = document.getElementsByClassName('current-header');
        for (const el of els) {
            el.classList.remove('current-header');
        }
        for (const toggle of headerToggles) {
            toggle.classList.remove('expanded');
        }

        // Find the last header that is above the threshold.
        let lastHeader = null;
        for (const header of headers) {
            const rect = header.getBoundingClientRect();
            if (rect.top <= threshold) {
                lastHeader = header;
            } else {
                break;
            }
        }
        if (lastHeader === null) {
            lastHeader = headers[0];
            const rect = lastHeader.getBoundingClientRect();
            const windowHeight = window.innerHeight;
            if (rect.top >= windowHeight) {
                return;
            }
        }

        // Get the anchor in the summary.
        const href = '#' + lastHeader.id;
        const a = [...document.querySelectorAll('.header-in-summary')]
            .find(element => element.getAttribute('href') === href);
        if (!a) {
            return;
        }

        a.classList.add('current-header');

        updateHeaderExpanded(a);
    }

    // Updates which header is "current" based on the threshold line.
    function reloadCurrentHeader() {
        if (disableScroll) {
            return;
        }
        updateThreshold();
        updateCurrentHeader();
    }


    // When clicking on a header in the sidebar, this adjusts the threshold so
    // that it is located next to the header. This is so that header becomes
    // "current".
    function headerThresholdClick(event) {
        // See disableScroll description why this is done.
        disableScroll = true;
        setTimeout(() => {
            disableScroll = false;
        }, 100);
        // requestAnimationFrame is used to delay the update of the "current"
        // header until after the scroll is done, and the header is in the new
        // position.
        requestAnimationFrame(() => {
            requestAnimationFrame(() => {
                // Closest is needed because if it has child elements like <code>.
                const a = event.target.closest('a');
                const href = a.getAttribute('href');
                const targetId = href.substring(1);
                const targetElement = document.getElementById(targetId);
                if (targetElement) {
                    threshold = targetElement.getBoundingClientRect().bottom;
                    updateCurrentHeader();
                }
            });
        });
    }

    // Takes the nodes from the given head and copies them over to the
    // destination, along with some filtering.
    function filterHeader(source, dest) {
        const clone = source.cloneNode(true);
        clone.querySelectorAll('mark').forEach(mark => {
            mark.replaceWith(...mark.childNodes);
        });
        dest.append(...clone.childNodes);
    }

    // Scans page for headers and adds them to the sidebar.
    document.addEventListener('DOMContentLoaded', function() {
        const activeSection = document.querySelector('#mdbook-sidebar .active');
        if (activeSection === null) {
            return;
        }

        const main = document.getElementsByTagName('main')[0];
        headers = Array.from(main.querySelectorAll('h2, h3, h4, h5, h6'))
            .filter(h => h.id !== '' && h.children.length && h.children[0].tagName === 'A');

        if (headers.length === 0) {
            return;
        }

        // Build a tree of headers in the sidebar.

        const stack = [];

        const firstLevel = parseInt(headers[0].tagName.charAt(1));
        for (let i = 1; i < firstLevel; i++) {
            const ol = document.createElement('ol');
            ol.classList.add('section');
            if (stack.length > 0) {
                stack[stack.length - 1].ol.appendChild(ol);
            }
            stack.push({level: i + 1, ol: ol});
        }

        // The level where it will start folding deeply nested headers.
        const foldLevel = 3;

        for (let i = 0; i < headers.length; i++) {
            const header = headers[i];
            const level = parseInt(header.tagName.charAt(1));

            const currentLevel = stack[stack.length - 1].level;
            if (level > currentLevel) {
                // Begin nesting to this level.
                for (let nextLevel = currentLevel + 1; nextLevel <= level; nextLevel++) {
                    const ol = document.createElement('ol');
                    ol.classList.add('section');
                    const last = stack[stack.length - 1];
                    const lastChild = last.ol.lastChild;
                    // Handle the case where jumping more than one nesting
                    // level, which doesn't have a list item to place this new
                    // list inside of.
                    if (lastChild) {
                        lastChild.appendChild(ol);
                    } else {
                        last.ol.appendChild(ol);
                    }
                    stack.push({level: nextLevel, ol: ol});
                }
            } else if (level < currentLevel) {
                while (stack.length > 1 && stack[stack.length - 1].level > level) {
                    stack.pop();
                }
            }

            const li = document.createElement('li');
            li.classList.add('header-item');
            li.classList.add('expanded');
            if (level < foldLevel) {
                li.classList.add('expanded');
            }
            const span = document.createElement('span');
            span.classList.add('chapter-link-wrapper');
            const a = document.createElement('a');
            span.appendChild(a);
            a.href = '#' + header.id;
            a.classList.add('header-in-summary');
            filterHeader(header.children[0], a);
            a.addEventListener('click', headerThresholdClick);
            const nextHeader = headers[i + 1];
            if (nextHeader !== undefined) {
                const nextLevel = parseInt(nextHeader.tagName.charAt(1));
                if (nextLevel > level && level >= foldLevel) {
                    const toggle = document.createElement('a');
                    toggle.classList.add('chapter-fold-toggle');
                    toggle.classList.add('header-toggle');
                    toggle.addEventListener('click', () => {
                        li.classList.toggle('expanded');
                    });
                    const toggleDiv = document.createElement('div');
                    toggleDiv.textContent = '❱';
                    toggle.appendChild(toggleDiv);
                    span.appendChild(toggle);
                    headerToggles.push(li);
                }
            }
            li.appendChild(span);

            const currentParent = stack[stack.length - 1];
            currentParent.ol.appendChild(li);
        }

        const onThisPage = document.createElement('div');
        onThisPage.classList.add('on-this-page');
        onThisPage.append(stack[0].ol);
        const activeItemSpan = activeSection.parentElement;
        activeItemSpan.after(onThisPage);
    });

    document.addEventListener('DOMContentLoaded', reloadCurrentHeader);
    document.addEventListener('scroll', reloadCurrentHeader, { passive: true });
})();

