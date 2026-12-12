import path from 'node:path'
import { mergeConfig, type UserConfig } from 'vite'
import baseConfig from '../../vite.config.ts'

const workerPort = Number(process.env.VERIFY_WORKER_PORT || '8797')
const vitePort = Number(process.env.VERIFY_VITE_PORT || '5197')
const stateDir = process.env.VERIFY_STATE_DIR
if (!stateDir) {
  throw new Error('VERIFY_STATE_DIR is required for vite.verify.config.mts')
}

export default mergeConfig(baseConfig as UserConfig, {
  envDir: path.join(stateDir, 'envdir'),
  cacheDir: path.join(stateDir, 'vite-cache'),
  define: {
    'import.meta.env.VITE_API_URL': '""',
  },
  server: {
    host: '127.0.0.1',
    port: vitePort,
    strictPort: true,
    open: false,
    proxy: {
      '/api': {
        target: `http://127.0.0.1:${workerPort}`,
        changeOrigin: true,
      },
    },
  },
})
