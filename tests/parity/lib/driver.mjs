import {
  DXLinkDepthOfMarket,
  DXLinkFeed,
  DXLinkIndiChart,
  DXLinkLogLevel,
  DXLinkWebSocketClient,
  DxLinkRpcService,
} from '@dxfeed/dxlink-api';
import { Subject } from 'rxjs';
import { decodeProtobufPayload, startProtobufCall } from './protobuf.mjs';

function serializeError(err) {
  if (err && typeof err === 'object') {
    if ('type' in err && 'message' in err) {
      const out = { type: err.type, message: err.message };
      if (err.closeCode !== undefined) out.closeCode = err.closeCode;
      if (err.final !== undefined) out.final = err.final;
      return out;
    }
    if (err instanceof Error) {
      return { message: err.message };
    }
  }
  return { message: String(err) };
}

function expandSubscriptions(op) {
  if (op.generate) {
    const { type, prefix, count } = op.generate;
    const list = [];
    for (let i = 0; i < count; i++) {
      list.push({ type, symbol: `${prefix}${i}` });
    }
    return list;
  }
  return op.subscriptions;
}

export class ClientDriver {
  constructor(config = {}, defaultUrl = '') {
    this.defaultUrl = defaultUrl;
    this.events = [];
    this.refs = new Map();
    this.rpcServices = new Map();

    const clientConfig = {
      logLevel: DXLinkLogLevel.ERROR,
      ...config,
    };
    this.client = new DXLinkWebSocketClient(clientConfig);
    this.client.addConnectionStateChangeListener((state, prev) => {
      this.events.push({ event: 'connectionState', state, prev });
    });
    this.client.addAuthStateChangeListener((state, prev) => {
      this.events.push({ event: 'authState', state, prev });
    });
    this.client.addErrorListener((error) => {
      this.events.push({ event: 'clientError', error: serializeError(error) });
    });
  }

  _requireRef(ref, op) {
    const entry = this.refs.get(ref);
    if (!entry) throw new Error(`Unknown ref "${ref}" for op "${op}"`);
    return entry;
  }

  _getRpcService(serviceName) {
    let svc = this.rpcServices.get(serviceName);
    if (!svc) {
      svc = new DxLinkRpcService(this.client, serviceName, {
        logLevel: DXLinkLogLevel.ERROR,
      });
      this.rpcServices.set(serviceName, svc);
    }
    return svc;
  }

  execute(op) {
    try {
      this._dispatch(op);
    } catch (err) {
      this.events.push({
        event: 'opError',
        op: op.op,
        ref: op.ref,
        error: serializeError(err),
      });
    }
  }

  _attachChannel(ref, target, channel) {
    target.addStateChangeListener((state, prev) => {
      this.events.push({ event: 'channelState', ref, state, prev });
    });
    channel.addErrorListener((error) => {
      this.events.push({ event: 'channelError', ref, error: serializeError(error) });
    });
  }

  _dispatch(op) {
    const refObj = () => this._requireRef(op.ref, op.op);
    switch (op.op) {
      case 'setAuthToken': return this.client.setAuthToken(op.token);
      case 'connect': return this.client.connect(op.url ?? this.defaultUrl);
      case 'reconnect': return this.client.reconnect();
      case 'disconnect': return this.client.disconnect();
      case 'state': {
        const channels = {};
        for (const [ref, entry] of this.refs.entries()) {
          if (entry.kind === 'channel') channels[ref] = entry.channel.getState();
          else if (entry.service) channels[ref] = entry.service.getState();
        }
        this.events.push({
          event: 'state',
          connectionState: this.client.getConnectionState(),
          authState: this.client.getAuthState(),
          connectionDetails: this.client.getConnectionDetails(),
          channels,
        });
        return;
      }

      case 'openChannel': {
        const ch = this.client.openChannel(op.service, op.parameters ?? {}, op.options);
        this.refs.set(op.ref, { kind: 'channel', channel: ch });
        this._attachChannel(op.ref, ch, ch);
        ch.addMessageListener((message) => {
          this.events.push({ event: 'channelMessage', ref: op.ref, message });
        });
        return;
      }
      case 'channelSend': return refObj().channel.send(op.message);
      case 'channelError': return refObj().channel.error({ type: op.error, message: op.message });
      case 'channelClose': return refObj().channel.close();

      case 'openFeed': {
        const options = { logLevel: DXLinkLogLevel.ERROR, ...(op.options ?? {}) };
        const feed = new DXLinkFeed(this.client, op.contract ?? 'AUTO', options);
        this.refs.set(op.ref, { kind: 'feed', service: feed });
        this._attachChannel(op.ref, feed, feed.getChannel());
        feed.addConfigChangeListener((config) => this.events.push({ event: 'feedConfig', ref: op.ref, config }));
        feed.addEventListener((events) => this.events.push({ event: 'feedEvents', ref: op.ref, events }));
        return;
      }
      case 'feedConfigure': return refObj().service.configure(op.config);
      case 'feedAdd': return refObj().service.addSubscriptions(expandSubscriptions(op));
      case 'feedRemove': return refObj().service.removeSubscriptions(expandSubscriptions(op));
      case 'feedClear': return refObj().service.clearSubscriptions();
      case 'feedClose': return refObj().service.close();
      case 'feedSubscriptions':
        this.events.push({
          event: 'feedSubscriptions',
          ref: op.ref,
          subscriptions: refObj().service.getSubscriptions(),
        });
        return;

      case 'openDom': {
        const options = { logLevel: DXLinkLogLevel.ERROR, ...(op.options ?? {}) };
        const dom = new DXLinkDepthOfMarket(this.client, op.parameters, options);
        this.refs.set(op.ref, { kind: 'dom', service: dom });
        this._attachChannel(op.ref, dom, dom.getChannel());
        dom.addConfigChangeListener((config) => this.events.push({ event: 'domConfig', ref: op.ref, config }));
        dom.addSnapshotListener((time, bids, asks) => this.events.push({ event: 'domSnapshot', ref: op.ref, time, bids, asks }));
        return;
      }
      case 'domConfigure': return refObj().service.configure(op.config);
      case 'domClose': return refObj().service.close();

      case 'openChart': {
        const chart = new DXLinkIndiChart(this.client, op.indicators ?? {});
        this.refs.set(op.ref, { kind: 'chart', service: chart });
        this._attachChannel(op.ref, chart, chart.getChannel());
        chart.addIndicatorsStateChangeListener((indicators) => this.events.push({ event: 'chartIndicators', ref: op.ref, indicators }));
        chart.addUpdateListener((candles, indicators, pending) => this.events.push({ event: 'chartUpdate', ref: op.ref, candles, indicators, pending }));
        chart.addCandleSnapshotListener((candles, reset, pending) => this.events.push({ event: 'chartCandleSnapshot', ref: op.ref, candles, reset, pending }));
        chart.addIndicatorsSnapshotListener((indicators, pending) => this.events.push({ event: 'chartIndicatorsSnapshot', ref: op.ref, indicators, pending }));
        return;
      }
      case 'chartSetup': return refObj().service.setup(op.setup);
      case 'chartSubscribe': return refObj().service.setSubscription(op.subscription, op.indicatorsParameters ?? {});
      case 'chartUpdateParameters': return refObj().service.updateIndicatorsParameters(op.indicatorsParameters);
      case 'chartRemoveIndicators': return refObj().service.removeIndicators(op.indicators);
      case 'chartClose': return refObj().service.close();

      case 'rpcCall': {
        const svc = this._getRpcService(op.service ?? 'RPC');
        const opts = op.retry !== undefined ? { retry: op.retry } : undefined;
        let obs;
        let input = null;
        if (op.style === 'unary') obs = svc.requestResponse(op.method, op.request, opts);
        else if (op.style === 'serverStream') obs = svc.requestStream(op.method, op.request, opts);
        else if (op.style === 'bidi') { input = new Subject(); obs = svc.streamStream(op.method, input); }
        else throw new Error(`Unknown rpc style "${op.style}"`);
        const entry = { kind: 'rpc', input, subscription: null };
        this.refs.set(op.ref, entry);
        entry.subscription = obs.subscribe({
          next: (value) => this.events.push({ event: 'rpcItem', ref: op.ref, value }),
          error: (error) => this.events.push({ event: 'rpcError', ref: op.ref, error: serializeError(error) }),
          complete: () => this.events.push({ event: 'rpcEnd', ref: op.ref }),
        });
        return;
      }
      case 'protobufCall': {
        const entry = startProtobufCall(this.client, op, this.events);
        if (entry) this.refs.set(op.ref, entry);
        return;
      }
      case 'rpcInput': {
        const entry = refObj();
        const payload =
          entry.kind === 'protobuf' ? decodeProtobufPayload(entry.inputDesc, op.payload) : op.payload;
        return entry.input.next(payload);
      }
      case 'rpcInputEnd': return refObj().input.complete();
      case 'rpcInputError': return refObj().input.error(new Error(op.message ?? 'input error'));
      case 'rpcCancel': return refObj().subscription.unsubscribe();

      default:
        throw new Error(`Unknown client op "${op.op}"`);
    }
  }

  destroy() {
    try {
      this.client.disconnect();
    } catch {}
  }
}
