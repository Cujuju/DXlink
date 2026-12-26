import http from 'node:http';
import { WebSocketServer } from 'ws';

const STEP_TIMEOUT_MS = 5000;

export function matchesPartial(actual, expected) {
  if (expected === null || typeof expected !== 'object') {
    return Object.is(actual, expected);
  }
  if (actual === null || typeof actual !== 'object') {
    return false;
  }
  if (Array.isArray(expected)) {
    if (!Array.isArray(actual) || actual.length !== expected.length) return false;
    return expected.every((item, i) => matchesPartial(actual[i], item));
  }
  for (const [k, v] of Object.entries(expected)) {
    if (!matchesPartial(actual[k], v)) return false;
  }
  return true;
}

export class ScriptedServer {
  constructor(scenarioName, options = {}) {
    this.scenarioName = scenarioName;
    this.keepalive = Boolean(options.keepalive);
    this.refuseRemaining = options.refuseConnections ?? 0;
    this.frames = [];
    this.connections = [];
    this.currentEntry = null;
    this.connWaiters = [];
    this.frameWaiters = [];
    this.closeWaiters = [];
    this.idleListeners = [];
    this.server = http.createServer();
    this.wss = new WebSocketServer({ noServer: true });
    this._setupHandlers();
  }

  _setupHandlers() {
    this.server.on('upgrade', (req, socket, head) => {
      if (this.refuseRemaining > 0) {
        this.refuseRemaining--;
        socket.destroy();
        return;
      }
      this.wss.handleUpgrade(req, socket, head, (ws) => {
        this.wss.emit('connection', ws, req);
      });
    });

    this.wss.on('connection', (ws) => {
      const connFrames = [];
      this.frames.push(connFrames);
      const entry = { ws, closed: false, frames: connFrames, unconsumed: [] };
      this.connections.push(entry);

      ws.on('message', (data) => {
        const text = typeof data === 'string' ? data : data.toString('utf8');
        let frame;
        try {
          frame = JSON.parse(text);
        } catch {
          frame = { _raw: text };
        }
        if (this.keepalive || frame.type !== 'KEEPALIVE') {
          connFrames.push(frame);
        }
        if (this.currentEntry === entry) {
          for (const fn of this.idleListeners) fn(frame);
        }
        entry.unconsumed.push(frame);
        if (this.currentEntry === entry) {
          this._flushFrameWaiters();
        }
      });

      ws.on('close', () => {
        entry.closed = true;
        if (this.currentEntry === entry) {
          this._flushCloseWaiters();
        }
      });

      if (this.connWaiters.length > 0) {
        const waiter = this.connWaiters.shift();
        this._activateConnection(entry);
        waiter.resolve(ws);
      }
    });
  }

  _activateConnection(entry) {
    this.currentEntry = entry;
    this._flushFrameWaiters();
    if (entry.closed) this._flushCloseWaiters();
  }

  _flushFrameWaiters() {
    if (!this.currentEntry) return;
    const queue = this.currentEntry.unconsumed;
    while (this.frameWaiters.length > 0) {
      const waiter = this.frameWaiters[0];
      const idx = queue.findIndex(
        (f) => waiter.wantKeepalive || f.type !== 'KEEPALIVE',
      );
      if (idx === -1) return;
      const frame = queue.splice(0, idx + 1).at(-1);
      this.frameWaiters.shift();
      waiter.resolve(frame);
    }
  }

  _flushCloseWaiters() {
    while (this.closeWaiters.length > 0) {
      const waiter = this.closeWaiters.shift();
      waiter.resolve();
    }
  }

  async listen() {
    await new Promise((resolve, reject) => {
      this.server.once('error', reject);
      this.server.listen(0, '127.0.0.1', () => {
        this.server.off('error', reject);
        resolve();
      });
    });
    const { port } = this.server.address();
    this.url = `ws://127.0.0.1:${port}`;
    this._nextConnIdx = 0;
    return this.url;
  }

  _withTimeout(stepIndex, label, promise) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(
          new Error(
            `[${this.scenarioName}] step ${stepIndex} (${label}) timed out after ${STEP_TIMEOUT_MS}ms.\nFrames seen: ${JSON.stringify(this.frames)}`,
          ),
        );
      }, STEP_TIMEOUT_MS);
      promise.then(
        (v) => { clearTimeout(timer); resolve(v); },
        (e) => { clearTimeout(timer); reject(e); },
      );
    });
  }

  async expectConnection(stepIndex) {
    if (this._nextConnIdx < this.connections.length) {
      const entry = this.connections[this._nextConnIdx++];
      this._activateConnection(entry);
      return;
    }
    this._nextConnIdx++;
    await this._withTimeout(
      stepIndex,
      'expectConnection',
      new Promise((resolve) => this.connWaiters.push({ resolve })),
    );
  }

  async expectFrame(partial, stepIndex) {
    const wantKeepalive = partial.type === 'KEEPALIVE';
    const frame = await this._withTimeout(
      stepIndex,
      `expect ${JSON.stringify(partial)}`,
      new Promise((resolve) => {
        this.frameWaiters.push({ wantKeepalive, resolve });
        this._flushFrameWaiters();
      }),
    );
    if (!matchesPartial(frame, partial)) {
      throw new Error(
        `[${this.scenarioName}] step ${stepIndex}: expected frame matching ${JSON.stringify(partial)}, got ${JSON.stringify(frame)}.\nFrames seen: ${JSON.stringify(this.frames)}`,
      );
    }
    return frame;
  }

  send(frame, stepIndex) {
    this.sendRaw(JSON.stringify(frame), stepIndex);
  }

  sendRaw(text, stepIndex) {
    const ws = this.currentEntry?.ws;
    if (!ws || ws.readyState !== 1) {
      throw new Error(
        `[${this.scenarioName}] step ${stepIndex}: cannot send, no open WebSocket connection`,
      );
    }
    ws.send(text);
  }

  close({ code, reason } = {}) {
    const ws = this.currentEntry?.ws;
    if (ws && ws.readyState <= 1) {
      if (code !== undefined) {
        ws.close(code, reason ?? '');
      } else {
        ws.close();
      }
    }
  }

  terminate() {
    if (this.currentEntry?.ws) {
      this.currentEntry.ws.terminate();
    }
  }

  async expectClosed(stepIndex) {
    if (this.currentEntry?.closed) return;
    await this._withTimeout(
      stepIndex,
      'expectClosed',
      new Promise((resolve) => this.closeWaiters.push({ resolve })),
    );
  }

  async idle(ms, stepIndex) {
    const queue = this.currentEntry?.unconsumed ?? [];
    const existing = queue.find((f) => this.keepalive || f.type !== 'KEEPALIVE');
    if (existing) {
      throw new Error(
        `[${this.scenarioName}] step ${stepIndex} (idle ${ms}ms): unexpected buffered frame ${JSON.stringify(existing)}.\nFrames seen: ${JSON.stringify(this.frames)}`,
      );
    }
    await new Promise((resolve, reject) => {
      let settled = false;
      const onFrame = (frame) => {
        if (!this.keepalive && frame.type === 'KEEPALIVE') return;
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        cleanup();
        reject(
          new Error(
            `[${this.scenarioName}] step ${stepIndex} (idle ${ms}ms): unexpected frame ${JSON.stringify(frame)}.\nFrames seen: ${JSON.stringify(this.frames)}`,
          ),
        );
      };
      const cleanup = () => {
        const i = this.idleListeners.indexOf(onFrame);
        if (i !== -1) this.idleListeners.splice(i, 1);
      };
      this.idleListeners.push(onFrame);
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve();
      }, ms);
    });
  }

  async destroy() {
    for (const entry of this.connections) {
      try { entry.ws.terminate(); } catch {}
    }
    await new Promise((resolve) => this.wss.close(() => resolve()));
    await new Promise((resolve) => this.server.close(() => resolve()));
  }
}
