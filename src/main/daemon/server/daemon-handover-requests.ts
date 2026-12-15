import { dirname } from 'node:path'
import {
  detachSharedRustPtyHostClient,
  getActiveRustPtyHostClient,
  isDetachedRustPtyHostOwnedByAnotherDaemon
} from '../../pty/rust-pty-host/pty-backend'
import type { RustPtyHostClient } from '../../pty/rust-pty-host/rust-pty-host-client'
import type { CompleteHandoverRetirementResult } from '../protocol/daemon-handover-protocol'
import type { DaemonRequest } from '../protocol/daemon-rpc-contract'
import {
  abortTerminalHostHandover,
  detachTerminalHostSessionsForHandover,
  exportTerminalHostHandover,
  removeExportedBundle
} from '../terminal-host/terminal-host-handover'
import { releaseHostProcessKillOnCloseJob } from '../../windows/windows-pty-job'
import {
  HandoverImportReceiptCache,
  type DaemonHandoverContext
} from './daemon-handover-receipt-cache'
import { isSoleConnectedDaemonClient } from './daemon-shutdown-requests'

export type { DaemonHandoverContext }

const EXPORT_ABANDON_TIMEOUT_MS = 30_000
const MAX_POST_EVICTION_ABORT_RETRIES = 10

export class DaemonHandoverController {
  private state: 'idle' | 'exporting' | 'draining-relays' | 'retired' = 'idle'
  private exportAllowActiveRelays = false
  private retirement: Promise<CompleteHandoverRetirementResult> | null = null
  private preparingExport = false
  private postEvictionAbortRetries = 0
  private exportedRustClient: RustPtyHostClient | null = null
  private lease: {
    clientId: string
    ctx: DaemonHandoverContext
    bundlePath?: string
    cleanup?: Promise<void>
  } | null = null
  private exportAbandonTimer: ReturnType<typeof setTimeout> | null = null
  private readonly importReceipts = new HandoverImportReceiptCache()

  constructor(private readonly protocolVersion: number) {}

  get acceptsNewWork(): boolean {
    return this.state === 'idle' && !this.isExporting
  }
  get isDrainingForRelays(): boolean {
    return this.state === 'draining-relays'
  }
  get isExporting(): boolean {
    return this.lease !== null || this.preparingExport
  }
  get isRetired(): boolean {
    return this.state === 'retired'
  }
  get busy(): boolean {
    return this.isExporting || this.importReceipts.busy
  }

  answer(
    request: DaemonRequest,
    clientId: string,
    ctx: DaemonHandoverContext
  ): Promise<unknown> | null {
    if (request.type === 'canImportHandover') {
      return Promise.resolve(this.importReceipts.canImport(ctx, this.acceptsNewWork))
    }
    if (request.type === 'exportHandoverState') {
      return this.exportState(clientId, ctx, request.payload?.targetProtocolVersion)
    }
    if (request.type === 'abortHandoverState') {
      return this.abortState(ctx)
    }
    if (request.type === 'importHandoverState') {
      return (
        this.importReceipts.get(request.payload.bundlePath) ??
        (this.acceptsNewWork
          ? this.importReceipts.importState(request.payload, ctx)
          : Promise.reject(new Error('Handover export or retirement in progress')))
      )
    }
    if (request.type === 'completeHandoverRetirement') {
      return this.completeRetirement(clientId, request.id, ctx)
    }
    if (request.type === 'rebindEndpoint') {
      return this.rebind(request.payload, ctx)
    }
    return request.type === 'shutdownIfIdle' && this.busy
      ? Promise.resolve({ retiring: false })
      : null
  }

  onClientDisconnected(clientId: string): void {
    if (this.lease?.clientId === clientId && this.state === 'exporting') {
      void this.abortAbandonedExport('client_disconnected')
    }
  }

  private clearExportLease(): void {
    clearTimeout(this.exportAbandonTimer ?? undefined)
    this.exportAbandonTimer = null
    this.exportAllowActiveRelays = false
    this.lease = null
    this.postEvictionAbortRetries = 0
  }

  private resetExportState(): void {
    this.state = 'idle'
    this.exportedRustClient = null
    this.clearExportLease()
  }

  private armExportLease(timeoutMs = EXPORT_ABANDON_TIMEOUT_MS): void {
    clearTimeout(this.exportAbandonTimer ?? undefined)
    this.exportAbandonTimer = setTimeout(
      () => void this.abortAbandonedExport('lease_timeout'),
      timeoutMs
    )
    this.exportAbandonTimer.unref?.()
  }

  private async abortAbandonedExport(reason: string): Promise<void> {
    if (this.state !== 'exporting' || !this.lease) {
      return
    }
    const { ctx } = this.lease
    try {
      await this.abortState(ctx, reason)
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error)
      ctx.log().log('handover-abort-failed', { reason, error: msg })
    }
  }

  private async exportState(
    clientId: string,
    ctx: DaemonHandoverContext,
    target = 0
  ): Promise<unknown> {
    const allowActiveRelays = Number.isSafeInteger(target) && target > this.protocolVersion
    const decline =
      this.isRetired || this.isDrainingForRelays
        ? 'handover_already_retired'
        : this.importReceipts.busy
          ? 'handover_import_in_progress'
          : this.isExporting
            ? 'handover_already_in_progress'
            : ctx.admission().inFlight > 0
              ? 'spawns_in_flight'
              : !allowActiveRelays && !ctx.relays().idle()
                ? 'provider_relays_active'
                : !isSoleConnectedDaemonClient(ctx.connections(), clientId)
                  ? 'other_clients_connected'
                  : null
    if (decline) {
      return { ok: false, reason: decline }
    }
    const lease = { clientId, ctx }
    this.state = 'exporting'
    this.exportAllowActiveRelays = allowActiveRelays
    this.preparingExport = true
    this.lease = lease
    this.exportedRustClient = getActiveRustPtyHostClient()
    try {
      const result = await exportTerminalHostHandover(
        ctx.hostHandover(),
        dirname(ctx.tokenPath()),
        !ctx.relays().idle()
      )
      if (this.lease !== lease) {
        if (result.ok) {
          await removeExportedBundle(result.bundlePath)
        }
        return { ok: false, reason: 'handover_aborted' }
      }
      if (!result.ok) {
        this.resetExportState()
        return result
      }
      this.lease.bundlePath = result.bundlePath
      this.armExportLease()
      ctx.log().log('handover-exported', { count: result.exportedCount })
      return result
    } catch (error) {
      if (this.lease === lease) {
        await this.abortAbandonedExport('export_failed')
      }
      throw error
    } finally {
      this.preparingExport = false
      ctx.lifecycle().reevaluateIdleShutdown()
    }
  }

  private async abortState(
    ctx: DaemonHandoverContext,
    abandonedReason?: string
  ): Promise<{ ok: true }> {
    const lease = this.lease
    if (!lease || this.state !== 'exporting') {
      return { ok: true }
    }
    const client = this.exportedRustClient
    if (client?.isClosed || client !== getActiveRustPtyHostClient()) {
      const claimed = await isDetachedRustPtyHostOwnedByAnotherDaemon().catch(() => false)
      if (this.lease !== lease) {
        return { ok: true }
      }
      // Ownership publication can lag eviction, but an evicted controller can never resume.
      if (!claimed && this.postEvictionAbortRetries++ < MAX_POST_EVICTION_ABORT_RETRIES) {
        this.armExportLease(2_000)
        return { ok: true }
      }
      await this.finishCommit('abort-after-commit', ctx, (c) =>
        ctx.lifecycle().finishRpcShutdownWithoutReply(c)
      )
      ctx.log().log('handover-retired-after-commit', { abandonedReason, claimed })
      return { ok: true }
    }
    let rolledBack: boolean
    try {
      rolledBack = await abortTerminalHostHandover(client)
    } catch (error) {
      if (this.lease === lease) {
        this.armExportLease()
      }
      throw error
    }
    if (this.lease === lease && rolledBack && lease.bundlePath) {
      await (lease.cleanup ??= removeExportedBundle(lease.bundlePath))
    }
    if (this.lease === lease) {
      this.resetExportState()
      ctx.lifecycle().reevaluateIdleShutdown()
      ctx.log().log('handover-aborted', abandonedReason ? { abandonedReason } : undefined)
    }
    return { ok: true }
  }

  private completeRetirement(
    clientId: string,
    requestId: string,
    ctx: DaemonHandoverContext
  ): Promise<CompleteHandoverRetirementResult> {
    const sock = ctx.connections().get(clientId)?.controlSocket
    return this.finishCommit('complete-retirement', ctx, (close) =>
      sock
        ? ctx.lifecycle().deferRpcShutdownUntilReply(clientId, requestId, sock, close)
        : ctx.lifecycle().finishRpcShutdownWithoutReply(close)
    )
  }

  private finishCommit(
    phase: 'complete-retirement' | 'abort-after-commit',
    ctx: DaemonHandoverContext,
    finishExit: (serverClose: Promise<void>) => void
  ): Promise<CompleteHandoverRetirementResult> {
    if (this.retirement) {
      return this.retirement
    }
    if (this.state === 'idle') {
      return Promise.reject(new Error('No handover in progress'))
    }
    const exportedClient = this.exportedRustClient
    const retain =
      (this.exportAllowActiveRelays || this.isDrainingForRelays) && !ctx.relays().idle()
    const firstCommit = this.state === 'exporting'
    this.exportedRustClient = null
    this.clearExportLease()
    this.state = retain ? 'draining-relays' : 'retired'
    // Release Windows KILL_ON_JOB_CLOSE before arming shutdown deadline or awaiting detach so a stall/throw never kills adopted PTYs.
    if (firstCommit && !releaseHostProcessKillOnCloseJob()) {
      ctx.lifecycle().protectAdoptedHost(exportedClient?.hostPid ?? null)
      ctx.log().log('handover-windows-job-release-failed', { phase })
    }
    const fence = () => {
      this.state = 'retired'
      const close = ctx.lifecycle().beginOrdinaryShutdownFence()
      // Unlink owned PID/token immediately so staged rebind does not hit EEXIST on Attempt 1.
      ctx.lifecycle().unlinkOwnedArtifacts()
      return close
    }
    const serverClose = retain ? null : fence()
    this.retirement = Promise.resolve().then(
      async (): Promise<CompleteHandoverRetirementResult> => {
        if (firstCommit) {
          ctx.stopHostTerminals()
          detachTerminalHostSessionsForHandover(ctx.hostHandover())
          if (exportedClient && getActiveRustPtyHostClient() === exportedClient) {
            await detachSharedRustPtyHostClient().catch(() => {})
          }
          ctx.notifyRetainedForChats?.()
        }
        if (!serverClose && !ctx.relays().idle()) {
          ctx.lifecycle().requestDrainRetirement()
          this.retirement = null
          return { retiring: false, retainedForChats: true }
        }
        finishExit(serverClose ?? fence())
        return { retiring: true }
      }
    )
    return this.retirement
  }

  private rebind(
    payload: { socketPath: string; tokenPath: string; pidPath?: string },
    ctx: DaemonHandoverContext
  ): Promise<{ rebound: true }> {
    return this.importReceipts.busy
      ? Promise.reject(new Error('Handover import still in progress'))
      : ctx.rebindEndpoint(payload).then(() => {
          ctx.log().log('handover-endpoint-rebound', { socketPath: payload.socketPath })
          return { rebound: true as const }
        })
  }
}
