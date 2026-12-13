import type { Context } from '@deepseek-ai/cordis'
export interface Config {
  /** Trusted control-plane origin; defaults to CORTEX_API_URL or local port 18184. */
  apiUrl?: string
  /** Ask once for a visible answer when a turn would end empty. */
  enableTurnCritic?: boolean
  pluginsDir?: string
  pluginPolicy?: string
  controllerId?: string
  accessTier?: 'public' | 'semi_public' | 'private'
  dreamConfig?: string
  autoUpdate?: boolean
  autoUpdateIntervalHours?: number
  autoUpdateScope?: 'stable' | 'minor' | 'patch'
  autoUpdateProfile?: string
  npmRegistryUrl?: string
  /** Enable the private local Surface integration (default false). */
  attachSurface?: boolean
  /** Automatically attach each DSH session, or attach with cortex_attach. */
  attachMode?: 'auto' | 'manual'
  surfaceName?: string
  surfaceTokenFile?: string
  /** Include Core's fresh turn context (default true). */
  injectContext?: boolean
}
export declare const inject: readonly string[]
export declare function apply(ctx: Context, config?: Config): void
