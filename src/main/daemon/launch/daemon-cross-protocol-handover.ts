import { dirname } from 'node:path'
import type { ExportHandoverStateResult } from '../protocol/daemon-handover-protocol'
import { RUST_PTY_HANDOVER_PROTOCOL_VERSION } from '../protocol/daemon-protocol-version'
import { DaemonClient } from '../transport/client/daemon-client'
import {
  classifyHandoverFailureDetail,
  describeHandoverDeclineReason,
  liveHandoverDeclineReason,
  logKeepingRunningDaemon
} from './daemon-live-handover-gate'
import {
  abortExportedHandover,
  canHandOverWindowsSource,
  checkCanImportHandover,
  reportHandoverSucceeded,
  requestHandoverImport,
  retireLegacyHandoverSource,
  trackHandover
} from './daemon-live-handover-rebind'

const HANDOVER_CONNECT_TIMEOUT_MS = 5_000
const HANDOVER_RPC_TIMEOUT_MS = 15_000

/**
 * Transfers all live Rust-backed PTY sessions from an older-protocol daemon (`>= v69`) directly
 * into the already-running current-protocol daemon and retires the legacy daemon cleanly.
 */
export async function tryCrossProtocolDaemonHandover(params: {
  legacy: { protocolVersion: number; socketPath: string; tokenPath: string; pidPath: string }
  current: { protocolVersion: number; socketPath: string; tokenPath: string }
}): Promise<boolean> {
  const declineReason = await liveHandoverDeclineReason('cross-protocol', {
    runtimeDir: dirname(params.legacy.tokenPath),
    daemonPidPath: params.legacy.pidPath
  })
  if (declineReason) {
    logKeepingRunningDaemon(declineReason)
    return false
  }
  if (
    Math.min(params.legacy.protocolVersion, params.current.protocolVersion) <
    RUST_PTY_HANDOVER_PROTOCOL_VERSION
  ) {
    return false
  }
  const legacyClient = new DaemonClient(params.legacy)
  const currentClient = new DaemonClient(params.current)
  let exportedBundlePath: string | null = null
  let keepExportedBundle = false
  let stage: 'connect' | 'export' | 'import' = 'connect'
  try {
    await Promise.all([
      legacyClient.ensureConnectedWithin(HANDOVER_CONNECT_TIMEOUT_MS),
      currentClient.ensureConnectedWithin(HANDOVER_CONNECT_TIMEOUT_MS)
    ])
    if (!canHandOverWindowsSource(legacyClient)) {
      logKeepingRunningDaemon(describeHandoverDeclineReason('windows_host_job_unreleasable'))
      return false
    }
    stage = 'export'
    const canImport = await checkCanImportHandover(currentClient)
    if (!canImport?.ok) {
      logKeepingRunningDaemon(describeHandoverDeclineReason(canImport?.reason))
      return false
    }
    const exported = await legacyClient.request<ExportHandoverStateResult>(
      'exportHandoverState',
      undefined,
      HANDOVER_RPC_TIMEOUT_MS
    )
    if (!exported?.ok) {
      logKeepingRunningDaemon(describeHandoverDeclineReason(exported?.reason))
      if (exported?.reason === 'session_export_incomplete') {
        trackHandover('fallback_node', 'export_incomplete')
      }
      return false
    }
    exportedBundlePath = exported.bundlePath
    stage = 'import'
    const importOutcome = await requestHandoverImport(currentClient, exported, {
      connectTimeoutMs: HANDOVER_CONNECT_TIMEOUT_MS,
      rpcTimeoutMs: HANDOVER_RPC_TIMEOUT_MS
    })
    if (importOutcome.status !== 'imported') {
      keepExportedBundle = importOutcome.status === 'ambiguous'
      throw importOutcome.error
    }
    exportedBundlePath = null
    await retireLegacyHandoverSource(legacyClient, params.legacy)
    reportHandoverSucceeded(importOutcome, {
      fromVersion: params.legacy.protocolVersion,
      toVersion: params.current.protocolVersion
    })
    return true
  } catch (error) {
    await abortExportedHandover(legacyClient, exportedBundlePath, keepExportedBundle)
    const detail = classifyHandoverFailureDetail(error, stage)
    // Pre-claim private_host_active from older targets lacking canImportHandover (or a TOCTOU race) is an expected decline.
    if (stage === 'import' && !keepExportedBundle && detail === 'private_host_active') {
      logKeepingRunningDaemon(describeHandoverDeclineReason('private_host_active'))
      return false
    }
    trackHandover('fallback_node', detail)
    console.warn(
      `[daemon] Cross-protocol live handover v${params.legacy.protocolVersion} -> v${params.current.protocolVersion} skipped:`,
      error
    )
    return false
  } finally {
    legacyClient.disconnect()
    currentClient.disconnect()
  }
}
