// Network RTT statistics use monotonic clocks, never wall-clock offsets.
const { performance } = require('node:perf_hooks');
class Metrics {
  constructor() {
    this.samples = [];
    this.pending = new Map();
    this.sent = 0;
    this.lost = 0;
    this.tx = 0;
    this.rx = 0;
    this.start = performance.now();
  }
  send(id, bytes) {
    this.sent++;
    this.tx += bytes;
    this.pending.set(id, performance.now());
  }
  receive(id, bytes) {
    this.rx += bytes;
    if (!this.pending.has(id)) return;
    this.samples.push(performance.now() - this.pending.get(id));
    this.pending.delete(id);
  }
  expire(maxMs = 5000) {
    const now = performance.now();
    for (const [id, at] of this.pending) {
      if (now - at >= maxMs) {
        this.pending.delete(id);
        this.lost++;
      }
    }
  }
  summary() {
    const sorted = [...this.samples].sort((a,b) => a-b);
    const percentile = p => sorted.length ? sorted[Math.max(0, Math.ceil(p*sorted.length)-1)] : null;
    const mean = values => values.length ? values.reduce((a,b)=>a+b,0)/values.length : null;
    const round = x => x == null ? null : Math.round(x*100)/100;
    const seconds = Math.max(.001, (performance.now()-this.start)/1000);
    const jitter = this.samples.slice(1).map((x,i)=>Math.abs(x-this.samples[i]));
    return {
      sent: this.sent, received: this.samples.length, timedOut: this.lost,
      pending: this.pending.size,
      lossPct: round(this.sent ? this.lost/this.sent*100 : 0),
      meanMs: round(mean(this.samples)), medianMs: round(percentile(.5)),
      p95Ms: round(percentile(.95)), maxMs: round(sorted.at(-1)),
      meanAbsoluteRttChangeMs: round(mean(jitter)),
      txBytesPerSecond: round(this.tx/seconds), rxBytesPerSecond: round(this.rx/seconds)
    };
  }
}
module.exports = { Metrics };
