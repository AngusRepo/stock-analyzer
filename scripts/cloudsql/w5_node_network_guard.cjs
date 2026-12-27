'use strict';
/**
 * Card #991 (W5, CR Minor #2): Fail-closed outbound network kill-switch for Node child processes.
 *
 * Preloaded via `node --require scripts/cloudsql/w5_node_network_guard.cjs`.
 * Blocks ALL non-loopback TCP (`net.Socket.prototype.connect`), TLS (`tls.connect`),
 * UDP (`dgram.Socket.prototype.send`), HTTP/HTTPS (`http.request`, `https.request`),
 * non-loopback DNS (`dns.lookup`), and `globalThis.fetch` calls.
 *
 * Only loopback (`127.0.0.1`, `::1`, `localhost`) TCP connections (optionally restricted to
 * `process.env.W5_ALLOWED_LOOPBACK_PORT`) are permitted so the Node child can talk solely
 * to W5's local authenticated D1/PG/KV/frozen-fetch loopback bridge.
 */

const net = require('node:net');
const tls = require('node:tls');
const http = require('node:http');
const https = require('node:https');
const dgram = require('node:dgram');
const dns = require('node:dns');

const LOOPBACK_HOSTS = new Set(['127.0.0.1', '::1', 'localhost', '::ffff:127.0.0.1']);
const allowedPortRaw = (process.env.W5_ALLOWED_LOOPBACK_PORT || '').trim();
const ALLOWED_LOOPBACK_PORT = allowedPortRaw ? Number(allowedPortRaw) : null;

function isAllowedLoopback(host, port) {
  const normHost = String(host || '').trim().toLowerCase().replace(/^\[|\]$/g, '');
  if (!LOOPBACK_HOSTS.has(normHost)) return false;
  if (ALLOWED_LOOPBACK_PORT !== null && Number.isFinite(ALLOWED_LOOPBACK_PORT)) {
    const p = Number(port);
    if (!Number.isFinite(p) || p !== ALLOWED_LOOPBACK_PORT) return false;
  }
  return true;
}

function blockedError(channel, target) {
  const err = new Error(`w5_outbound_network_blocked:node:${channel}:${String(target || 'unknown')}`);
  err.code = 'w5_outbound_network_blocked';
  return err;
}

// 1) TCP: net.Socket.prototype.connect
const origSocketConnect = net.Socket.prototype.connect;
net.Socket.prototype.connect = function guardedConnect(...args) {
  let host = '';
  let port = null;
  const first = args[0];
  if (Array.isArray(first)) {
    // normalizedArgs form from net.connect
    const opts = first[0];
    if (opts && typeof opts === 'object') {
      if (opts.path) return origSocketConnect.apply(this, args);
      host = opts.host || 'localhost';
      port = opts.port;
    }
  } else if (first && typeof first === 'object') {
    if (first.path) return origSocketConnect.apply(this, args);
    host = first.host || 'localhost';
    port = first.port;
  } else if (typeof first === 'number' || (typeof first === 'string' && /^\d+$/.test(first))) {
    port = Number(first);
    host = typeof args[1] === 'string' ? args[1] : 'localhost';
  } else if (typeof first === 'string') {
    // Unix domain socket path
    return origSocketConnect.apply(this, args);
  }
  if (!isAllowedLoopback(host, port)) {
    throw blockedError('tcp', `${host}:${port}`);
  }
  return origSocketConnect.apply(this, args);
};

// 2) TLS: always blocked unless targeting allowed loopback (TLS not used on local bridge)
const origTlsConnect = tls.connect;
tls.connect = function guardedTlsConnect(...args) {
  const first = args[0];
  let host = '';
  let port = null;
  if (first && typeof first === 'object') {
    host = first.host || first.servername || '';
    port = first.port;
  } else if (typeof first === 'number') {
    port = first;
    host = typeof args[1] === 'string' ? args[1] : '';
  }
  if (!isAllowedLoopback(host, port)) {
    throw blockedError('tls', `${host}:${port}`);
  }
  return origTlsConnect.apply(this, args);
};

// 3) UDP: dgram.Socket.prototype.send — ALL non-loopback UDP blocked (and all UDP blocked when port locked)
const origDgramSend = dgram.Socket.prototype.send;
dgram.Socket.prototype.send = function guardedDgramSend(...args) {
  let host = '';
  let port = null;
  for (let i = 1; i < args.length; i += 1) {
    if (typeof args[i] === 'number' && port === null) {
      // send(msg, port, address) vs send(msg, offset, length, port, address)
      if (typeof args[i + 1] === 'string') {
        port = args[i];
        host = args[i + 1];
        break;
      }
      if (typeof args[i + 1] === 'number' && typeof args[i + 2] === 'number' && typeof args[i + 3] === 'string') {
        port = args[i + 2];
        host = args[i + 3];
        break;
      }
    }
  }
  if (!isAllowedLoopback(host, port)) {
    throw blockedError('udp', `${host}:${port}`);
  }
  return origDgramSend.apply(this, args);
};

// 4) HTTP / HTTPS request
function guardHttpModule(mod, proto) {
  const origRequest = mod.request;
  const origGet = mod.get;
  function extractHostPort(input, maybeOpts) {
    if (typeof input === 'string' || input instanceof URL) {
      const u = new URL(String(input));
      return { host: u.hostname, port: u.port ? Number(u.port) : (u.protocol === 'https:' ? 443 : 80) };
    }
    const opts = input || maybeOpts || {};
    return {
      host: opts.hostname || opts.host || 'localhost',
      port: opts.port ? Number(opts.port) : (proto === 'https' ? 443 : 80),
    };
  }
  mod.request = function guardedRequest(input, opts, cb) {
    const { host, port } = extractHostPort(input, opts);
    if (!isAllowedLoopback(host, port)) {
      throw blockedError(proto, `${host}:${port}`);
    }
    return origRequest.apply(this, arguments);
  };
  mod.get = function guardedGet(input, opts, cb) {
    const { host, port } = extractHostPort(input, opts);
    if (!isAllowedLoopback(host, port)) {
      throw blockedError(proto, `${host}:${port}`);
    }
    return origGet.apply(this, arguments);
  };
}
guardHttpModule(http, 'http');
guardHttpModule(https, 'https');

// 5) DNS lookup: block resolving external hostnames
const origDnsLookup = dns.lookup;
dns.lookup = function guardedDnsLookup(hostname, options, callback) {
  const cb = typeof options === 'function' ? options : callback;
  const norm = String(hostname || '').trim().toLowerCase();
  if (!LOOPBACK_HOSTS.has(norm)) {
    const err = blockedError('dns', norm);
    if (typeof cb === 'function') {
      process.nextTick(() => cb(err));
      return;
    }
    throw err;
  }
  return origDnsLookup.apply(this, arguments);
};

// 6) globalThis.fetch: allow ONLY loopback bridge requests (production frozen fetch handler overrides
//    fetch separately when routing external URLs to cassette fixtures, and raw unintercepted external
//    fetch fails closed here).
const origFetch = globalThis.fetch;
if (typeof origFetch === 'function') {
  globalThis.fetch = async function guardedFetch(input, init) {
    const rawUrl = typeof input === 'string' ? input : (input instanceof URL ? input.toString() : input.url);
    const u = new URL(rawUrl);
    const port = u.port ? Number(u.port) : (u.protocol === 'https:' ? 443 : 80);
    if (!isAllowedLoopback(u.hostname, port)) {
      throw blockedError('fetch', `${u.hostname}:${port}`);
    }
    return origFetch.call(this, input, init);
  };
}
