import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  createFileRegistry,
  createRegistry,
  fromJson,
  toJson,
} from '@bufbuild/protobuf';
import { FileDescriptorSetSchema } from '@bufbuild/protobuf/wkt';
import {
  DXLinkLogLevel,
  DXLinkUnsupportedMethodKindError,
  createDXLinkDynamicService,
} from '@dxfeed/dxlink-api';
import { Subject } from 'rxjs';

const DIR = path.dirname(fileURLToPath(import.meta.url));
const DESCRIPTORS_PATH = path.join(DIR, '..', 'protobuf', 'descriptors.json');
const CODEC_ERROR_RE = /^Failed to (decode|encode) (\S+) (?:response|request) of ([^/]+)\/(.+)$/;

const rawDescriptors = JSON.parse(fs.readFileSync(DESCRIPTORS_PATH, 'utf8'));
const FULL_REGISTRY = createFileRegistry(fromJson(FileDescriptorSetSchema, rawDescriptors));

function buildServiceOptions(opts = {}) {
  const out = { logLevel: DXLinkLogLevel.ERROR };
  if (opts.skipUnsupportedMethods !== undefined) {
    out.skipUnsupportedMethods = opts.skipUnsupportedMethods;
  }
  const readOpts = {};
  if (opts.ignoreUnknown !== undefined) readOpts.ignoreUnknownFields = opts.ignoreUnknown;
  if (opts.keepUnresolvedAny !== undefined) readOpts.keepUnresolvedAny = opts.keepUnresolvedAny;
  if (Array.isArray(opts.registry)) {
    const types = opts.registry.map((name) => {
      const desc = FULL_REGISTRY.getMessage(name);
      if (!desc) throw new Error(`Unknown registry message "${name}"`);
      return desc;
    });
    readOpts.registry = createRegistry(...types);
  }
  if (Object.keys(readOpts).length > 0) out.jsonReadOptions = readOpts;
  return out;
}

function collectUnresolvedAnyNames(value, out) {
  if (!value || typeof value !== 'object') return;
  if (Array.isArray(value)) {
    for (const item of value) collectUnresolvedAnyNames(item, out);
    return;
  }
  if (
    value.$typeName === 'google.protobuf.Any' &&
    typeof value.typeUrl === 'string' &&
    value.value instanceof Uint8Array &&
    value.value.length === 0
  ) {
    const slash = value.typeUrl.lastIndexOf('/');
    const name = slash >= 0 ? value.typeUrl.slice(slash + 1) : '';
    if (name && !FULL_REGISTRY.getMessage(name)) out.add(name);
    return;
  }
  for (const child of Object.values(value)) collectUnresolvedAnyNames(child, out);
}

function encodeItemForTrace(outputDesc, message) {
  const missing = new Set();
  collectUnresolvedAnyNames(message, missing);
  let registry = FULL_REGISTRY;
  if (missing.size > 0) {
    const files = [...missing].map((fullName) => {
      const dot = fullName.lastIndexOf('.');
      return {
        name: `__trace_unresolved_any/${fullName}.proto`,
        package: dot >= 0 ? fullName.slice(0, dot) : '',
        syntax: 'proto3',
        messageType: [{ name: dot >= 0 ? fullName.slice(dot + 1) : fullName }],
      };
    });
    registry = createRegistry(
      FULL_REGISTRY,
      createFileRegistry(fromJson(FileDescriptorSetSchema, { file: files })),
    );
  }
  return toJson(outputDesc, message, { alwaysEmitImplicit: true, registry });
}

export function serializeProtobufError(err) {
  if (err instanceof DXLinkUnsupportedMethodKindError) {
    return {
      kind: 'unsupportedMethodKind',
      service: err.service,
      method: err.method,
      methodKind: err.methodKind,
    };
  }
  if (err && typeof err === 'object' && 'type' in err && 'message' in err) {
    const out = { kind: 'channel', errorType: err.type };
    if (err.closeCode !== undefined) out.closeCode = err.closeCode;
    if (err.final !== undefined) out.final = err.final;
    return out;
  }
  if (err instanceof Error) {
    const match = CODEC_ERROR_RE.exec(err.message);
    if (match) {
      return { kind: match[1], service: match[3], method: match[4], messageType: match[2] };
    }
  }
  return { kind: 'other' };
}

export function decodeProtobufPayload(inputDesc, payload) {
  return fromJson(inputDesc, payload ?? {}, { registry: FULL_REGISTRY });
}

export function startProtobufCall(client, op, events) {
  const svcDesc = FULL_REGISTRY.getService(op.service);
  if (!svcDesc) throw new Error(`Unknown protobuf service "${op.service}"`);
  const methodDesc = svcDesc.methods.find((m) => m.name === op.method);
  if (!methodDesc) throw new Error(`Unknown protobuf method "${op.service}/${op.method}"`);

  let svc;
  try {
    svc = createDXLinkDynamicService(client, svcDesc, buildServiceOptions(op.options));
  } catch (err) {
    events.push({ event: 'protobufSetupError', ref: op.ref, error: serializeProtobufError(err) });
    return null;
  }

  const fn = svc[methodDesc.localName];
  if (typeof fn !== 'function') {
    events.push({
      event: 'protobufSetupError',
      ref: op.ref,
      error: { kind: 'unknownMethod', service: op.service, method: op.method },
    });
    return null;
  }

  let obs;
  let input = null;
  try {
    if (op.style === 'bidi') {
      input = new Subject();
      obs = fn(input);
    } else if (op.style === 'unary' || op.style === 'serverStream') {
      const req = decodeProtobufPayload(methodDesc.input, op.request);
      const callOpts = op.retry !== undefined ? { retry: op.retry } : undefined;
      obs = fn(req, callOpts);
    } else {
      throw new Error(`Unknown protobuf style "${op.style}"`);
    }
  } catch (err) {
    events.push({ event: 'protobufSetupError', ref: op.ref, error: serializeProtobufError(err) });
    return null;
  }

  const entry = { kind: 'protobuf', input, inputDesc: methodDesc.input, subscription: null };
  entry.subscription = obs.subscribe({
    next: (value) =>
      events.push({
        event: 'protobufItem',
        ref: op.ref,
        value: encodeItemForTrace(methodDesc.output, value),
      }),
    error: (error) =>
      events.push({
        event: 'protobufError',
        ref: op.ref,
        error: serializeProtobufError(error),
      }),
    complete: () => events.push({ event: 'protobufEnd', ref: op.ref }),
  });
  return entry;
}
