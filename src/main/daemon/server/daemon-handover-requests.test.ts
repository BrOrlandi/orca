import { execFileSync } from 'node:child_process'
import { access, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { afterEach, describe, expect, it, vi } from 'vitest'
import * as backend from '../../pty/rust-pty-host/pty-backend'
import { RustPtyHostClient } from '../../pty/rust-pty-host/rust-pty-host-client'
import { resolveRustPtyHostBinary } from '../../pty/rust-pty-host/rust-pty-binary-path'
import * as jobs from '../../windows/windows-pty-job'
import { providerRelayInstanceClient } from '../../provider-relay/provider-relay-instance-signals'
import { HostTerminalLedger } from '../admission/host-terminal-ledger'
import { HostTerminalPolicy } from '../admission/host-terminal-policy'
import {
  tryCrossProtocolDaemonHandover,
  trySameProtocolDaemonHandover
} from '../launch/daemon-live-handover'
import * as daemonLiveHandoverGate from '../launch/daemon-live-handover-gate'
import { retireLegacyHandoverSource } from '../launch/daemon-live-handover-rebind'
import { createNoopDaemonFileLog } from '../observability/daemon-file-log'
import { DaemonConnectionLostError, DaemonRequestTimeoutError } from '../protocol/daemon-errors'
import { DaemonPtyAdapter } from '../providers/adapter/daemon-pty-adapter'
import {
  disconnectDaemon,
  getProviderRelayHostClients,
  installDaemonProvider
} from '../providers/lifecycle/daemon-provider-state'
import {
  adoptRetainedRelay,
  connectRetainedRelays,
  createLegacyDaemonAdapters
} from '../providers/routing/daemon-legacy-adapters'
import * as legacyExitProof from '../providers/routing/daemon-legacy-exit-proof'
import { DaemonPtyRouter } from '../providers/routing/daemon-pty-router'
import { createPtySubprocess } from '../pty-subprocess/pty-subprocess'
import * as terminal from '../terminal-host/terminal-host-handover'
import { DaemonClient } from '../transport/client/daemon-client'
import { DaemonHandoverController, type DaemonHandoverContext } from './daemon-handover-requests'
import { DaemonServer } from './daemon-server'
import { DaemonServerLifecycle } from './daemon-server-lifecycle'

afterEach(() => {
  vi.useRealTimers()
  vi.restoreAllMocks()
})

function handoverFixture<T>(value: unknown): T {
  // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: only the handover methods and host identity fields used by this controller are exercised here.
  return value as T
}

async function exporting(importFirst = false) {
  const controller = new DaemonHandoverController(73)
  const client = { hostPid: 123, isClosed: false }
  vi.spyOn(backend, 'getActiveRustPtyHostClient').mockReturnValue(
    handoverFixture<RustPtyHostClient>(client)
  )
  const detach = vi.spyOn(backend, 'detachSharedRustPtyHostClient').mockResolvedValue()
  const rustHostEndpoint = { socketPath: 's', tokenPath: 't', pidPath: 'p' }
  vi.spyOn(terminal, 'exportTerminalHostHandover').mockResolvedValue({
    ok: true,
    exportedCount: 1,
    bundlePath: 'bundle',
    rustHostEndpoint
  })
  const sessions = new Map([['s', { detachForHandover: () => {} }]])
  let [idle, deadline, exited] = [false, false, false]
  const onExit = () => void (exited = true)
  const lifecycle = new DaemonServerLifecycle({
    protocolVersion: 73,
    initialAdoptionTimeoutMs: 1000,
    clock: { now: Date.now, setTimeout, clearTimeout: () => {} },
    endpoint: handoverFixture({ unlinkOwnedArtifacts: () => {} }),
    log: createNoopDaemonFileLog(),
    isIdle: () => idle,
    isDraining: () => controller.isDrainingForRelays,
    disposeResources: async () => {},
    onIdleShutdown: onExit,
    onRpcShutdown: onExit,
    onShutdownRequested: () => void (deadline = true),
    onParkWithoutExit: () => void (deadline = false)
  })
  const ctx = handoverFixture<DaemonHandoverContext>({
    tokenPath: () => 'token',
    log: createNoopDaemonFileLog,
    hostHandover: () => ({ sessions }),
    stopHostTerminals: () => {},
    relays: () => ({ idle: () => idle }),
    lifecycle: () => lifecycle,
    admission: () => ({ inFlight: 0 }),
    connections: () => ({ size: 1, get: () => ({}), hasOnlyTransportsFor: () => true })
  })
  const importBundle = (bundlePath: string) =>
    controller.answer(
      { type: 'importHandoverState', id: 'import', payload: { bundlePath, rustHostEndpoint } },
      'caller',
      ctx
    )
  if (importFirst) {
    vi.spyOn(terminal, 'importTerminalHostHandover').mockResolvedValueOnce({
      importedCount: 2,
      failedCount: 1
    })
    await importBundle('prior')
  }
  const exportState = () =>
    controller.answer(
      { type: 'exportHandoverState', id: 'export', payload: { targetProtocolVersion: 74 } },
      'caller',
      ctx
    )
  await exportState()
  const complete = () =>
    controller.answer({ type: 'completeHandoverRetirement', id: 'finish' }, 'caller', ctx)
  const f = { importBundle, controller, client, lifecycle, complete, detach, sessions }
  return { ...f, drain: () => void (idle = true), deadline: () => deadline, exited: () => exited }
}

it('replays a committed import through export, chat drain and retirement while refusing new bundles', async () => {
  const f = await exporting(true)
  const replay = async () => {
    expect(await f.importBundle('prior')).toEqual({ ok: true, importedCount: 2, failedCount: 1 })
    await expect(f.importBundle('new')).rejects.toThrow('Handover export or retirement in progress')
  }
  await replay()
  await f.complete()
  await replay()
  f.drain()
  await f.complete()
  await replay()
})

it('joins concurrent completions and notices the last chat draining during detach without another event', async () => {
  const f = await exporting()
  const pending = Promise.withResolvers<void>()
  f.detach.mockReturnValue(pending.promise)
  const first = f.complete()
  await Promise.resolve()
  expect(f.sessions.size).toBe(0)
  const second = f.complete()
  f.drain()
  pending.resolve()
  expect(await first).toEqual({ retiring: true })
  expect(await second).toEqual({ retiring: true })
  expect(await f.complete()).toEqual({ retiring: true })
  expect(f.controller.isRetired).toBe(true)
})

it('keeps a concurrent completion when the lease expires during an ownership check', async () => {
  vi.useFakeTimers()
  const f = await exporting()
  f.client.isClosed = true
  vi.spyOn(backend, 'getActiveRustPtyHostClient').mockReturnValue(
    handoverFixture<RustPtyHostClient>({ hostPid: 456 })
  )
  const ownership = Promise.withResolvers<boolean>()
  vi.spyOn(backend, 'isDetachedRustPtyHostOwnedByAnotherDaemon').mockReturnValue(ownership.promise)
  await vi.advanceTimersByTimeAsync(30_000)
  expect(f.controller.isExporting).toBe(true)
  expect(await f.complete()).toEqual({ retiring: false, retainedForChats: true })
  ownership.resolve(true)
  await vi.advanceTimersByTimeAsync(30_000)
  expect(f.controller.isDrainingForRelays).toBe(true)
  expect(f.exited()).toBe(false)
  expect(f.detach).not.toHaveBeenCalled()
})

it('retains chats after the closed controller ownership check exhausts its lease retries', async () => {
  vi.useFakeTimers()
  const f = await exporting()
  f.client.isClosed = true
  vi.spyOn(backend, 'isDetachedRustPtyHostOwnedByAnotherDaemon').mockResolvedValue(false)
  f.controller.onClientDisconnected('caller')
  await vi.advanceTimersByTimeAsync(25_000)
  expect(f.controller.isDrainingForRelays).toBe(true)
  expect(f.sessions.size).toBe(0)
  expect(f.exited()).toBe(false)
  f.drain()
  expect(await f.complete()).toEqual({ retiring: true })
})

it('releases a transiently stuck Windows job before the last chat drains', async () => {
  vi.useFakeTimers()
  const f = await exporting()
  const release = vi
    .spyOn(jobs, 'releaseHostProcessKillOnCloseJob')
    .mockReturnValueOnce(false)
    .mockReturnValue(true)
  expect(await f.complete()).toEqual({ retiring: false, retainedForChats: true })
  await vi.advanceTimersByTimeAsync(5000)
  expect(f.exited()).toBe(false)
  f.drain()
  f.lifecycle.reevaluateIdleShutdown()
  await vi.advanceTimersByTimeAsync(0)
  expect(f.deadline()).toBe(true)
  expect(f.exited()).toBe(true)
  release.mockRestore()
  const stuck = await exporting()
  const stuckRelease = vi.spyOn(jobs, 'releaseHostProcessKillOnCloseJob').mockReturnValue(false)
  expect(await stuck.complete()).toEqual({ retiring: false, retainedForChats: true })
  stuck.lifecycle.onAuthenticatedPair()
  stuck.drain()
  stuck.lifecycle.reevaluateIdleShutdown()
  await vi.advanceTimersByTimeAsync(10_000)
  expect(stuck.deadline()).toBe(false)
  expect(stuck.exited()).toBe(false)
  stuckRelease.mockReturnValue(true)
  await vi.advanceTimersByTimeAsync(5000)
  expect(stuck.exited()).toBe(true)
})

describe.skipIf(process.platform === 'win32')(
  'active-chat terminal handover and delayed-commit reclassification',
  () => {
    const tempDirs: string[] = []
    afterEach(async () => {
      await backend.shutdownSharedRustPtyHostClient({ forceKill: true })
      backend.configureDetachedRustPtyHost(null)
      for (const dir of tempDirs.splice(0)) {
        await rm(dir, { recursive: true, force: true }).catch(() => {})
      }
    })

    it.each([
      'connected',
      'disconnected',
      'lost reply',
      'post-claim disconnect',
      'pre-claim disconnect',
      'lost prepare and failed abort',
      'delayed commit before router hello',
      'delayed commit after router connect'
    ])(
      'preserves detached chats and a counting shell on upgrade (%s)',
      async (scenario) => {
        if (!(await resolveRustPtyHostBinary())) {
          return
        }
        const dir = await mkdtemp(join(tmpdir(), 'orca-chat-ho-'))
        tempDirs.push(dir)
        const interrupted = scenario === 'post-claim disconnect'
        const delayed = scenario.startsWith('delayed commit')
        const aborted = scenario === 'pre-claim disconnect'
        let [claimed, retired] = [false, false]
        backend.configureDetachedRustPtyHost(dir, { isOwnedByAnotherDaemon: async () => claimed })
        const ep = (v: number) => ({
          protocolVersion: v,
          socketPath: join(dir, `daemon-v${v}.sock`),
          tokenPath: join(dir, `daemon-v${v}.token`),
          pidPath: join(dir, `daemon-v${v}.pid`)
        })
        const [plainEp, legacy, current] = [ep(72), ep(73), ep(74)]
        const ledgerDir = join(dir, 'terminals')
        const policy = () => new HostTerminalPolicy(null, { ORCA_DAEMON_MAX_HOST_TERMINALS: '2' })
        const writePid = (p: string, launchNonce: string) =>
          writeFile(p, JSON.stringify({ pid: process.pid, launchNonce }))
        await writePid(legacy.pidPath, 'source')
        const makeServer = (
          opts: Omit<ConstructorParameters<typeof DaemonServer>[0], 'spawnSubprocess'>
        ) => new DaemonServer({ spawnSubprocess: createPtySubprocess, ...opts })
        const source = makeServer({
          ...legacy,
          launchNonce: 'source',
          hostTerminalLedgerDir: ledgerDir,
          terminalLimitPolicy: policy(),
          onIdleShutdown: () => void (retired = true)
        })
        const target = makeServer({ ...current, terminalLimitPolicy: policy() })
        // Both test servers share one Node process. Give the second ledger a distinct live PID.
        Object.assign(target.automaticWork.gate['host'], {
          ledger: new HostTerminalLedger({
            dir: ledgerDir,
            pid: process.ppid,
            maxTerminals: 2,
            log: () => {}
          })
        })
        const plain = delayed ? makeServer({ ...plainEp, launchNonce: 'plain' }) : null
        if (plain) {
          await writePid(plainEp.pidPath, 'plain')
        }
        const [old, next, plainClient] = [
          new DaemonClient(legacy),
          new DaemonClient(current),
          delayed ? new DaemonClient(plainEp) : null
        ]
        const ownerExecutable = join(dir, 'orca-provider-exec')
        const srcC = resolve(__dirname, '../../../../native/provider-exec/provider-exec.c')
        execFileSync(process.platform === 'darwin' ? 'clang' : 'cc', [
          '-std=c11',
          '-O2',
          srcC,
          '-o',
          ownerExecutable
        ])
        const eventually = (fn: () => unknown) => vi.waitFor(fn, { timeout: 5000 })
        const req = (c: DaemonClient, t: string, p?: unknown) => c.request(t, p)
        const spec = {
          command: process.execPath,
          args: ['-e', `process.stdin.on('data', d=>require('fs').appendFileSync('turn',d))`],
          cwd: dir,
          ownerExecutable,
          env: {}
        }
        const spawn = (chatKey: string) =>
          old.request<{ relayId: string; pid: number }>('relaySpawn', { chatKey, spec })
        const attach = (relayId: string) => req(old, 'relayAttach', { relayId, fromSeq: 0 })
        const closeRelay = (c: DaemonClient, relayId: string) => req(c, 'relayClose', { relayId })
        const session = { sessionId: 'count', cols: 80, rows: 24 }
        await Promise.all([source.start(), target.start(), plain?.start()])
        try {
          await Promise.all([
            old.ensureConnectedWithin(3000),
            plainClient?.ensureConnectedWithin(3000)
          ])
          const shell = await old.request<{ pid: number; incarnationId: string }>(
            'createOrAttach',
            {
              ...session,
              env: { PATH: '/usr/bin:/bin', TERM: 'xterm-256color' }
            }
          )
          let output = ''
          old.onEvent((event) => void (output += JSON.stringify(event)))
          await req(old, 'write', {
            sessionId: 'count',
            data: 'i=0; while true; do i=$((i+1)); echo count-$i; sleep 0.1; done\n'
          })
          await eventually(() => expect(output).toContain('count-2'))
          const [idle, active] = [await spawn('idle'), await spawn('active')]
          await attach(active.relayId)
          const write = (data: string) => req(old, 'relayWrite', { relayId: active.relayId, data })
          await write('before')
          const turn = async () => (await readFile(join(dir, 'turn'), 'utf8')).trim()
          await eventually(async () => expect(await turn()).toBe('before'))
          old.disconnect()
          await old.ensureConnectedWithin(3000)
          const oldExport = (payload?: unknown) => req(old, 'exportHandoverState', payload)
          const declined = (reason: string) => ({ ok: false, reason })
          for (const p of [
            undefined,
            { targetProtocolVersion: 73 },
            { targetProtocolVersion: 74.5 }
          ]) {
            expect(await oldExport(p)).toEqual(declined('provider_relays_active'))
          }
          if (scenario === 'lost prepare and failed abort') {
            const prepare = RustPtyHostClient.prototype.prepareHandover
            vi.spyOn(RustPtyHostClient.prototype, 'prepareHandover').mockImplementationOnce(
              async function (this: RustPtyHostClient, id) {
                await prepare.call(this, id)
                throw new Error('prepare timed out')
              }
            )
            vi.spyOn(RustPtyHostClient.prototype, 'abortHandover').mockRejectedValueOnce(
              new Error('abort timed out')
            )
            await expect(oldExport({ targetProtocolVersion: 74 })).rejects.toThrow(
              'prepare timed out'
            )
            expect(await oldExport({ targetProtocolVersion: 74 })).toEqual(
              declined('handover_already_in_progress')
            )
            old.disconnect()
            await old.ensureConnectedWithin(3000)
            await eventually(async () =>
              expect(await req(old, 'canImportHandover')).toEqual({ ok: true })
            )
            await req(old, 'createOrAttach', { ...session, attachOnly: true })
            output = ''
            await eventually(() => expect(output).toMatch(/count-\d+/))
            return
          }
          old.disconnect()
          vi.spyOn(daemonLiveHandoverGate, 'liveHandoverDeclineReason').mockResolvedValue(null)
          if (scenario === 'connected') {
            const requests = vi.spyOn(DaemonClient.prototype, 'request')
            let stagedStarted = false
            const staged = await trySameProtocolDaemonHandover({
              ...legacy,
              runtimeDir: dir,
              launchStaged: async (socketPath, tokenPath) => {
                const srv = makeServer({ socketPath, tokenPath, protocolVersion: 73 })
                await srv.start()
                stagedStarted = true
                return { socketPath, tokenPath, shutdown: srv.shutdown, isAlive: () => true }
              }
            })
            expect(stagedStarted).toBe(true)
            const index = requests.mock.calls.findIndex(([type]) => type === 'exportHandoverState')
            expect(await requests.mock.results[index]?.value).toEqual(
              declined('provider_relays_active')
            )
            requests.mockRestore()
            expect(staged).toBeNull()
            expect(source.host.listSessions()).toHaveLength(1)
          }
          const original = DaemonClient.prototype.request
          let completions = 0
          const spy = vi
            .spyOn(DaemonClient.prototype, 'request')
            .mockImplementation(async function (this: DaemonClient, type, payload, timeout, sig) {
              if (type === 'completeHandoverRetirement') {
                completions++
                if (delayed) {
                  throw new DaemonRequestTimeoutError('commit delayed past probe')
                }
                if (interrupted && completions === 1) {
                  this.disconnect()
                  throw new Error('updater stopped')
                }
                claimed = true
              }
              const reply = await original.call(this, type, payload, timeout, sig)
              if (type === 'exportHandoverState' && aborted) {
                this.disconnect()
                throw new DaemonConnectionLostError('interrupted')
              }
              if (
                type === 'completeHandoverRetirement' &&
                (scenario === 'lost reply' || interrupted)
              ) {
                throw new DaemonRequestTimeoutError('lost')
              }
              return reply
            })
          const retained = new Set<DaemonClient>()
          const checkRetainedRelay = async (instance: string, word: string, expected: string) => {
            await connectRetainedRelays(dir, retained)
            const relay = await providerRelayInstanceClient(
              async () => getProviderRelayHostClients(),
              instance,
              3000
            )
            expect(relay?.getDaemonIdentity()?.retainedForChats).toBe(true)
            await req(relay!, 'relayAttach', { relayId: active.relayId, fromSeq: 0 })
            await req(relay!, 'relayWrite', { relayId: active.relayId, data: word })
            await eventually(async () => expect(await turn()).toBe(expected))
            return relay!
          }
          if (delayed) {
            vi.spyOn(legacyExitProof, 'supportsLegacyDaemonExitProof').mockReturnValue(false)
            const legacyAdapters = await createLegacyDaemonAdapters(dir, dir, current, retained)
            spy.mockRestore()
            const versions = (list: readonly DaemonPtyAdapter[]) =>
              list.map((a) => a.protocolVersion).sort()
            expect(retained.size).toBe(0)
            expect(versions(legacyAdapters)).toEqual([72, 73])
            const router = new DaemonPtyRouter({
              current: new DaemonPtyAdapter({ ...current, historyPath: dir, runtimeDir: dir }),
              legacy: legacyAdapters,
              onLegacyRetainedForChats: (adapter) => adoptRetainedRelay(dir, retained, adapter)
            })
            installDaemonProvider(null, router, retained)
            try {
              if (scenario === 'delayed commit before router hello') {
                claimed = true
                await eventually(() => expect(source['handover'].isDrainingForRelays).toBe(true))
                await router.discoverLegacySessions()
              } else {
                await router.discoverLegacySessions()
                expect(versions(router.getLegacyAdapters())).toEqual([72, 73])
                claimed = true
              }
              await eventually(() => {
                expect(versions(router.getLegacyAdapters())).toEqual([72])
                expect(retained.size).toBe(1)
              })
              const relay = await checkRetainedRelay('source', 'after', 'before\nafter')
              await closeRelay(relay, idle.relayId)
              expect(await closeRelay(relay, active.relayId)).toEqual({ closed: true })
              await eventually(() => expect(retired && retained.size === 0).toBe(true))
              expect((await router.listProcesses()).map((p) => p.id)).toEqual(['count'])
              plainClient!.disconnect()
              await plain!.shutdown()
              await expect(router.listProcesses()).rejects.toThrow()
            } finally {
              await disconnectDaemon()
            }
            return
          }
          if (aborted) {
            expect(await tryCrossProtocolDaemonHandover({ legacy, current })).toBe('skipped')
          } else {
            expect(await createLegacyDaemonAdapters(dir, dir, current, retained)).toEqual([])
            expect(retained.size).toBe(1)
            expect(completions).toBe(interrupted ? 2 : 1)
          }
          spy.mockRestore()
          if (scenario === 'lost reply') {
            expect(await retireLegacyHandoverSource(old, legacy, 'different-start')).toBe('unknown')
          }
          await eventually(() => expect(source.host.listSessions()).toHaveLength(aborted ? 1 : 0))
          await old.ensureConnectedWithin(3000)
          await access(legacy.pidPath)
          await Promise.all([attach(idle.relayId), attach(active.relayId)])
          await write('after')
          await eventually(async () => expect(await turn()).toBe('before\nafter'))
          expect(() => process.kill(idle.pid, 0)).not.toThrow()
          if (!aborted) {
            await expect(
              req(old, 'createOrAttach', { ...session, sessionId: 'new' })
            ).rejects.toThrow(/temporarily unavailable/)
            expect(await spawn('new')).toEqual({ refused: 'unavailable' })
            expect(await oldExport({ targetProtocolVersion: 74 })).toEqual(
              declined('handover_already_retired')
            )
            expect(await req(old, 'shutdownIfIdle')).toEqual({ retiring: false })
            await next.ensureConnectedWithin(3000)
            if (interrupted) {
              await connectRetainedRelays(dir, retained)
              expect([...retained][0]?.getDaemonIdentity()?.retainedForChats).toBe(true)
            }
            if (scenario === 'connected') {
              vi.mocked(daemonLiveHandoverGate.liveHandoverDeclineReason).mockResolvedValueOnce(
                'host already gone'
              )
              expect(await createLegacyDaemonAdapters(dir, dir, current)).toEqual([])
              const instance = old.getDaemonIdentity()!.launchNonce
              old.disconnect()
              installDaemonProvider(
                null,
                new DaemonPtyAdapter({ ...current, historyPath: dir, runtimeDir: dir }),
                retained
              )
              try {
                await checkRetainedRelay(instance, 'inventory', 'before\nafter\ninventory')
              } finally {
                await disconnectDaemon()
              }
              await old.ensureConnectedWithin(3000)
              expect(
                await req(next, 'createOrAttach', { ...session, sessionId: 'second' })
              ).toMatchObject({
                isNew: true,
                hostTerminalUsage: { terminalsInUse: 2, maxTerminals: 2 }
              })
              await req(next, 'kill', { sessionId: 'second' })
            }
          }
          const owner = aborted ? old : next
          expect(
            await req(owner, 'createOrAttach', { ...session, attachOnly: true })
          ).toMatchObject({ isNew: false, pid: shell.pid, incarnationId: shell.incarnationId })
          output = ''
          owner.onEvent((event) => void (output += JSON.stringify(event)))
          await eventually(() => expect(output).toMatch(/count-\d+/))
          await req(owner, 'kill', { sessionId: 'count' })
          await closeRelay(old, idle.relayId)
          expect(retired).toBe(false)
          if (scenario === 'disconnected') {
            old.disconnect()
            await eventually(() => expect(source['connections'].size).toBe(0))
            await source['relays'].close(active.relayId, undefined)
          } else {
            expect(await closeRelay(old, active.relayId)).toEqual({ closed: true })
          }
          if (!aborted) {
            await eventually(() => expect(retired).toBe(true))
            await expect(access(legacy.tokenPath)).rejects.toThrow()
            if (interrupted) {
              await eventually(() => expect(retained.size).toBe(0))
            }
          }
        } finally {
          vi.restoreAllMocks()
          old.disconnect()
          next.disconnect()
          plainClient?.disconnect()
          await Promise.all([plain?.shutdown(), target.shutdown(), source.shutdown()])
        }
      },
      30000
    )
  }
)
