import { useAppStore } from '../../../store/index'
import type { ChatAccountAction } from './ProviderAccountChatButton'
import {
  getClaudeAccountSettings,
  getClaudeAccountRosterSyncKey,
  getClaudeAccountSyncKey
} from './provider-account-sync-key'
import { useHostPausedAccounts } from './use-host-paused-accounts'

export function useClaudeSwitcherState(
  chatAction: ChatAccountAction | undefined,
  activeRuntimeEnvironmentId: string | null,
  readPaused = false
) {
  const hasActiveRuntimeEnvironment = activeRuntimeEnvironmentId !== null
  const settings = useAppStore((s) => (chatAction ? null : s.settings))
  const ownHostName = useAppStore(
    (s) =>
      s.runtimeEnvironments.find((environment) => environment.id === activeRuntimeEnvironmentId)
        ?.name
  )
  const accountSettings = useAppStore((s) =>
    hasActiveRuntimeEnvironment ? null : getClaudeAccountSettings(s.settings)
  )
  const claudeAccountSyncKey = useAppStore((s) =>
    chatAction
      ? hasActiveRuntimeEnvironment
        ? ''
        : getClaudeAccountRosterSyncKey(s.settings)
      : getClaudeAccountSyncKey(s.settings)
  )
  const pausedAccounts = useHostPausedAccounts(activeRuntimeEnvironmentId, readPaused)
  return {
    settings,
    ownHostName,
    accountSettings,
    claudeAccountSyncKey,
    pausedAccounts
  }
}
