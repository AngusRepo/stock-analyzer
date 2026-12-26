/**
 * Ephemeral Cloudflare Worker probe for Card #978 (`scripts/cloudsql/worker_path.py`).
 *
 * Adapted from Card #678 proven `hd-probe` (`pg@8.23.1`, `nodejs_compat`, `workers_dev=true`).
 * - Requires Bearer `PROBE_AUTH_TOKEN` (constant-time compare).
 * - Executes `SELECT 1 AS ok` through the bound Hyperdrive config.
 * - NEVER returns raw host, IP, password, or connection string in error output;
 *   returns only sanitized SQLSTATE + structured error classification.
 */
import { Client } from "pg";

const SQLSTATE_RE = /^[0-9A-Z]{5}$/;

function constantTimeEqual(a, b) {
  const enc = new TextEncoder();
  const aBytes = enc.encode(a);
  const bBytes = enc.encode(b);
  const maxLen = Math.max(aBytes.length, bBytes.length, 1);
  let diff = aBytes.length ^ bBytes.length;
  for (let i = 0; i < maxLen; i += 1) {
    const ab = i < aBytes.length ? aBytes[i] : 0;
    const bb = i < bBytes.length ? bBytes[i] : 0;
    diff |= ab ^ bb;
  }
  return diff === 0 && aBytes.length > 0;
}

function isAuthorized(request, expectedToken) {
  if (typeof expectedToken !== "string" || expectedToken.length === 0) {
    return false;
  }
  const auth = request.headers.get("authorization");
  if (!auth || !auth.startsWith("Bearer ")) {
    return false;
  }
  return constantTimeEqual(auth.slice("Bearer ".length), expectedToken);
}

function classifySafeError(err) {
  const rawMsg = err && typeof err === "object" && typeof err.message === "string" ? err.message : String(err || "");
  const code = err && typeof err === "object" && typeof err.code === "string" ? err.code.toUpperCase() : "";
  const sqlstate = SQLSTATE_RE.test(code) ? code : null;

  if (/connection\s+requires\s+a\s+valid\s+client\s+certificate/i.test(rawMsg)) {
    return { error_class: "client_cert_required", sqlstate, reason: "connection requires a valid client certificate" };
  }
  if (/tlsv13?\s+alert\s+certificate\s+required|ssl\s+alert\s+number\s+116|alert\s+certificate\s+required/i.test(rawMsg)) {
    return { error_class: "client_cert_required", sqlstate, reason: "tlsv13 alert certificate required" };
  }
  if (sqlstate === "28P01" || /password\s+authentication\s+failed/i.test(rawMsg)) {
    return { error_class: "auth_failed", sqlstate: sqlstate || "28P01", reason: "password authentication failed" };
  }
  if (/certificate\s+verify\s+failed|self[- ]signed|unable\s+to\s+verify/i.test(rawMsg)) {
    return { error_class: "server_cert_verify_failed", sqlstate, reason: "certificate verify failed" };
  }
  if (/no\s+pg_hba\.conf\s+entry/i.test(rawMsg)) {
    return { error_class: "pg_hba_rejected", sqlstate, reason: "no pg_hba.conf entry" };
  }
  if (/connector\s+enforcement|authorized\s+network|econnrefused|connection\s+refused/i.test(rawMsg)) {
    return { error_class: "connection_refused", sqlstate, reason: "connection refused" };
  }
  if (/timeout|timed\s+out|etimedout/i.test(rawMsg)) {
    return { error_class: "timeout", sqlstate, reason: "connection timed out" };
  }
  return {
    error_class: sqlstate ? `SQLSTATE_${sqlstate}` : "pg_probe_error",
    sqlstate,
    reason: "origin_query_error",
  };
}

function jsonResponse(body, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json; charset=utf-8" },
  });
}

export default {
  async fetch(request, env, ctx) {
    if (!isAuthorized(request, env.PROBE_AUTH_TOKEN)) {
      return jsonResponse({ ok: false, error_class: "unauthorized" }, 401);
    }
    const client = new Client({ connectionString: env.HYPERDRIVE.connectionString });
    try {
      await client.connect();
      const res = await client.query("SELECT 1 AS ok");
      const val = res && Array.isArray(res.rows) && res.rows[0] ? Number(res.rows[0].ok) : 0;
      return jsonResponse({ ok: val === 1, result: val }, val === 1 ? 200 : 500);
    } catch (err) {
      const info = classifySafeError(err);
      return jsonResponse({ ok: false, ...info }, 502);
    } finally {
      if (ctx && typeof ctx.waitUntil === "function") {
        ctx.waitUntil(client.end().catch(() => {}));
      } else {
        await client.end().catch(() => {});
      }
    }
  },
};
