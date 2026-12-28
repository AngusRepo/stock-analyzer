export const WRITE_FREEZE_EVENT = 'stockvision:write-freeze'

let maintenanceWriteFreeze = false

export function isMaintenanceWriteFreezeActive(): boolean {
  return maintenanceWriteFreeze
}

export function setMaintenanceWriteFreezeActive(active: boolean): void {
  if (maintenanceWriteFreeze === active) return
  maintenanceWriteFreeze = active
  if (typeof window !== 'undefined' && typeof CustomEvent !== 'undefined') {
    window.dispatchEvent(new CustomEvent(WRITE_FREEZE_EVENT, { detail: { active } }))
  }
}

export function syncWriteFreezeFromResponse(response: Pick<Response, 'headers'>): void {
  const frozenHeader = response.headers?.get?.('X-Write-Freeze')
  if (frozenHeader === '1') {
    setMaintenanceWriteFreezeActive(true)
  } else if (frozenHeader === '0' || (frozenHeader === null && maintenanceWriteFreeze)) {
    setMaintenanceWriteFreezeActive(false)
  }
}
