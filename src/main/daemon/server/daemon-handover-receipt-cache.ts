import { dirname } from 'node:path'
import {
  canImportTerminalHostHandover,
  importTerminalHostHandover
} from '../terminal-host/terminal-host-handover'
import type { DaemonFileLog } from '../observability/daemon-file-log'
import type {
  ImportHandoverStateRequest,
  ImportHandoverStateResult
} from '../protocol/daemon-handover-protocol'
import type { ProviderRelayHost } from '../provider-relay/provider-relay-host'
import type { TerminalHostHandoverAccess } from '../terminal-host/terminal-host-handover'
import type { DaemonClientConnections } from './daemon-client-connections'
import type { DaemonServerLifecycle } from './daemon-server-lifecycle'
import type { DaemonTerminalAdmission } from './daemon-terminal-admission'

export type DaemonHandoverContext = {
  hostHandover: () => TerminalHostHandoverAccess
  stopHostTerminals: () => void
  connections: () => DaemonClientConnections
  admission: () => DaemonTerminalAdmission
  relays: () => ProviderRelayHost
  lifecycle: () => DaemonServerLifecycle
  log: () => DaemonFileLog
  tokenPath: () => string
  notifyRetainedForChats?: () => void
  rebindEndpoint: (params: {
    socketPath: string
    tokenPath: string
    pidPath?: string
  }) => Promise<void>
}

const MAX_IMPORT_RECEIPTS = 8

export type ImportHandoverReply = ImportHandoverStateResult & { failedCount: number }

/** Bounded receipt cache: in-flight imports join on bundlePath; failed attempts never evict settled receipts. */
export class HandoverImportReceiptCache {
  private inFlight: { bundlePath: string; promise: Promise<ImportHandoverReply> } | null = null
  private readonly receipts = new Map<string, ImportHandoverReply>()

  get busy(): boolean {
    return this.inFlight !== null
  }

  canImport(ctx: DaemonHandoverContext, acceptsNewWork: boolean) {
    if (!acceptsNewWork) {
      return { ok: false, reason: 'handover_export_in_progress' } as const
    }
    if (this.busy) {
      return { ok: false, reason: 'handover_import_in_progress' } as const
    }
    return ctx.admission().inFlight > 0
      ? ({ ok: false, reason: 'spawns_in_flight' } as const)
      : canImportTerminalHostHandover(ctx.hostHandover())
  }

  importState(
    payload: ImportHandoverStateRequest['payload'],
    ctx: DaemonHandoverContext
  ): Promise<ImportHandoverReply> {
    if (this.busy) {
      return Promise.reject(new Error('Handover import already in progress'))
    }
    return this.track(payload.bundlePath, async () => {
      const result = await importTerminalHostHandover(ctx.hostHandover(), {
        bundlePath: payload.bundlePath,
        rustHostEndpoint: payload.rustHostEndpoint,
        expectedBundleDir: dirname(ctx.tokenPath())
      })
      ctx.log().log('handover-imported', {
        count: result.importedCount,
        ...(result.failedCount > 0 ? { failedCount: result.failedCount } : {})
      })
      return { ok: true, ...result }
    }).finally(() => ctx.lifecycle().reevaluateIdleShutdown())
  }

  get(bundlePath: string): Promise<ImportHandoverReply> | undefined {
    if (this.inFlight?.bundlePath === bundlePath) {
      return this.inFlight.promise
    }
    const settled = this.receipts.get(bundlePath)
    return settled ? Promise.resolve(settled) : undefined
  }

  track(bundlePath: string, run: () => Promise<ImportHandoverReply>): Promise<ImportHandoverReply> {
    const promise = Promise.resolve()
      .then(run)
      .then((result) => {
        if (this.receipts.size >= MAX_IMPORT_RECEIPTS && !this.receipts.has(bundlePath)) {
          const oldest = this.receipts.keys().next().value
          if (oldest !== undefined) {
            this.receipts.delete(oldest)
          }
        }
        this.receipts.set(bundlePath, result)
        return result
      })
      .finally(() => {
        if (this.inFlight?.promise === promise) {
          this.inFlight = null
        }
      })
    this.inFlight = { bundlePath, promise }
    return promise
  }
}
