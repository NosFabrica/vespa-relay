// Imported first by a suite that waits out a page's own deadline: any wait of a second or more
// runs a hundred times faster, and the short waits a suite orders its events with are left alone.
const real = globalThis.setTimeout;
globalThis.setTimeout = (fn, ms, ...args) => real(fn, ms >= 1000 ? ms / 100 : ms, ...args);
