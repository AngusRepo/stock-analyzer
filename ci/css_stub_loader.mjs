// node --import <this file>: Vite resolves stylesheet and asset imports at build time, but node
// has no loader for them (ERR_UNKNOWN_FILE_EXTENSION), so component tests could not import a
// component with a .css import. Stylesheets load as empty modules; other assets as their file
// URL, the string Vite's default export stands for. Kept in ci/ beside the reporters: CI runs
// the PR's ci/ on the base checkout too, which has no frontend copy of this file.
import { registerHooks } from 'node:module'

const STYLE = /\.(css|scss|sass|less)(\?.*)?$/
const ASSET = /\.(svg|png|jpe?g|gif|webp|avif|ico|woff2?|ttf)(\?.*)?$/

registerHooks({
  load(url, context, nextLoad) {
    if (STYLE.test(url)) return { format: 'module', source: 'export default {}', shortCircuit: true }
    if (ASSET.test(url)) return { format: 'module', source: `export default ${JSON.stringify(url)}`, shortCircuit: true }
    return nextLoad(url, context)
  },
})
