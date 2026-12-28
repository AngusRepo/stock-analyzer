import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import {
  isMaintenanceWriteFreezeActive,
  setMaintenanceWriteFreezeActive,
  syncWriteFreezeFromResponse,
  WRITE_FREEZE_EVENT,
} from './writeFreezeState'

test('writeFreezeState tracks X-Write-Freeze response header and AppShell renders maintenance banner', () => {
  setMaintenanceWriteFreezeActive(false)
  assert.equal(isMaintenanceWriteFreezeActive(), false)

  syncWriteFreezeFromResponse(new Response('{}', { status: 200, headers: { 'X-Write-Freeze': '1' } }))
  assert.equal(isMaintenanceWriteFreezeActive(), true)

  syncWriteFreezeFromResponse(new Response('{}', { status: 200 }))
  assert.equal(isMaintenanceWriteFreezeActive(), false)

  const apiClient = readFileSync(new URL('./apiClient.ts', import.meta.url), 'utf8')
  assert.ok(apiClient.includes('syncWriteFreezeFromResponse(response)'))

  const appShell = readFileSync(new URL('../components/AppShell.tsx', import.meta.url), 'utf8')
  assert.equal(WRITE_FREEZE_EVENT, 'stockvision:write-freeze')
  assert.ok(appShell.includes('WRITE_FREEZE_EVENT'))
  assert.ok(appShell.includes('維護中：系統目前為唯讀狀態'))
})
