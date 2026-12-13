// Local CDP screenshot + network/console recorder for scripts/verify_ui/verify_ui.py (#642 D12).
import { spawn } from 'node:child_process'
import fs from 'node:fs'
import path from 'node:path'

function parseArgs(argv) {
  const out = { waitMs: 6000, full: false }
  for (let i = 0; i < argv.length; i += 1) {
    const k = argv[i]
    if (k === '--full') { out.full = true; continue }
    const v = argv[i + 1]
    if (k === '--url') { out.url = v; i += 1 }
    else if (k === '--page') { out.page = v; i += 1 }
    else if (k === '--width') { out.width = Number(v); i += 1 }
    else if (k === '--height') { out.height = Number(v); i += 1 }
    else if (k === '--wait-ms') { out.waitMs = Number(v); i += 1 }
    else if (k === '--out-png') { out.outPng = v; i += 1 }
    else if (k === '--out-json') { out.outJson = v; i += 1 }
    else if (k === '--cdp-profile') { out.cdpProfile = v; i += 1 }
  }
  return out
}

const opts = parseArgs(process.argv.slice(2))
if (!opts.url || !opts.outPng || !opts.outJson || !opts.cdpProfile) {
  console.error('missing required arguments (--url, --out-png, --out-json, --cdp-profile)')
  process.exit(2)
}

const width = opts.width || 1440
const height = opts.height || 900
const mobile = width < 768
const debugPort = 9300 + Math.floor(Math.random() * 500)
const profileDir = path.join(opts.cdpProfile, `p${debugPort}`)
fs.mkdirSync(profileDir, { recursive: true })
fs.mkdirSync(path.dirname(opts.outPng), { recursive: true })
fs.mkdirSync(path.dirname(opts.outJson), { recursive: true })

const chrome = spawn('/Applications/Google Chrome.app/Contents/MacOS/Google Chrome', [
  '--headless=new',
  '--disable-gpu',
  '--no-first-run',
  '--no-default-browser-check',
  '--use-mock-keychain',
  '--password-store=basic',
  '--no-proxy-server',
  '--hide-scrollbars',
  `--remote-debugging-port=${debugPort}`,
  `--user-data-dir=${profileDir}`,
  'about:blank',
], { stdio: 'ignore' })

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const cleanup = () => { try { chrome.kill('SIGKILL') } catch {} }
process.on('exit', cleanup)
process.on('uncaughtException', (err) => { console.error(err); cleanup(); process.exit(1) })

let targets = null
for (let i = 0; i < 60 && !targets; i += 1) {
  await sleep(200)
  targets = await fetch(`http://127.0.0.1:${debugPort}/json`).then((r) => r.json()).catch(() => null)
}
const pageTarget = Array.isArray(targets) ? targets.find((t) => t.type === 'page') : null
if (!pageTarget?.webSocketDebuggerUrl) {
  cleanup()
  console.error('chrome CDP page target unavailable')
  process.exit(1)
}

const ws = new WebSocket(pageTarget.webSocketDebuggerUrl)
await new Promise((resolve, reject) => {
  ws.addEventListener('open', resolve, { once: true })
  ws.addEventListener('error', reject, { once: true })
})

let nextId = 0
const pending = new Map()
const requests = []
const apiResponses = []
const exceptions = []
const consoleErrors = []
const consoleWarnings = []

ws.addEventListener('message', (event) => {
  const msg = JSON.parse(event.data)
  if (msg.id && pending.has(msg.id)) {
    pending.get(msg.id)(msg)
    pending.delete(msg.id)
    return
  }
  if (msg.method === 'Network.requestWillBeSent') {
    const reqUrl = String(msg.params?.request?.url ?? '')
    if (reqUrl.startsWith('http://') || reqUrl.startsWith('https://')) {
      try {
        const parsed = new URL(reqUrl)
        requests.push({
          method: String(msg.params?.request?.method ?? 'GET'),
          host: parsed.hostname,
          path: parsed.pathname,
        })
      } catch {}
    }
  } else if (msg.method === 'Network.responseReceived') {
    const respUrl = String(msg.params?.response?.url ?? '')
    try {
      const parsed = new URL(respUrl)
      if (parsed.pathname.startsWith('/api')) {
        apiResponses.push({ path: parsed.pathname, status: Number(msg.params?.response?.status ?? 0) })
      }
    } catch {}
  } else if (msg.method === 'Runtime.exceptionThrown') {
    const detail = msg.params?.exceptionDetails
    exceptions.push(String(detail?.exception?.description ?? detail?.text ?? 'uncaught_exception'))
  } else if (msg.method === 'Runtime.consoleAPICalled') {
    const type = String(msg.params?.type ?? '')
    const text = (msg.params?.args ?? []).map((a) => String(a.value ?? a.description ?? '')).join(' ')
    if (type === 'error') consoleErrors.push(text)
    else if (type === 'warning') consoleWarnings.push(text)
  }
})

const send = (method, params = {}, timeoutMs = 20000) => new Promise((resolve, reject) => {
  const id = ++nextId
  const timer = setTimeout(() => {
    pending.delete(id)
    reject(new Error(`CDP timeout on ${method} after ${timeoutMs}ms`))
  }, timeoutMs)
  pending.set(id, (msg) => {
    clearTimeout(timer)
    resolve(msg)
  })
  ws.send(JSON.stringify({ id, method, params }))
})

await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: mobile ? 2 : 1, mobile })
await send('Page.enable')
await send('Network.enable')
await send('Runtime.enable')
await send('Page.navigate', { url: opts.url })
await sleep(opts.waitMs)

const domEval = await send('Runtime.evaluate', {
  expression: `JSON.stringify((() => {
    const text = (document.body?.innerText || '').trim();
    const hasNav = Boolean(document.querySelector('nav, aside, [data-testid="app-shell"], header'));
    const isUnauth = /unauthorized|存取遭拒|未獲授權|申請審核中|申請未通過|無權限|請先登入|401/i.test(text);
    return {
      sh: document.documentElement.scrollHeight,
      sw: document.documentElement.scrollWidth,
      cw: document.documentElement.clientWidth,
      hasAppShell: hasNav && text.length > 0,
      isUnauthorized: isUnauth,
      textLength: text.length,
    };
  })())`,
  returnByValue: true,
})

const dom = JSON.parse(domEval?.result?.result?.value || '{}')
const shot = await send('Page.captureScreenshot', {
  format: 'png',
  captureBeyondViewport: Boolean(opts.full),
  clip: { x: 0, y: 0, width, height: opts.full ? (dom.sh || height) : height, scale: 1 },
})
if (!shot?.result?.data) {
  ws.close()
  cleanup()
  console.error('screenshot failed:', JSON.stringify(shot?.error ?? {}))
  process.exit(1)
}

fs.writeFileSync(opts.outPng, Buffer.from(shot.result.data, 'base64'))
const record = {
  page: opts.page || new URL(opts.url).pathname,
  viewport: `${width}x${height}`,
  screenshot: opts.outPng,
  requests,
  apiResponses,
  exceptions,
  consoleErrors,
  consoleWarnings,
  hasAppShell: Boolean(dom.hasAppShell),
  isUnauthorized: Boolean(dom.isUnauthorized),
  metrics: { sh: dom.sh, sw: dom.sw, cw: dom.cw, textLength: dom.textLength },
}
fs.writeFileSync(opts.outJson, `${JSON.stringify(record, null, 2)}\n`, 'utf8')
console.log(JSON.stringify({ screenshot: opts.outPng, page: record.page, viewport: record.viewport }))
try { ws.close() } catch {}
cleanup()
process.exit(0)
