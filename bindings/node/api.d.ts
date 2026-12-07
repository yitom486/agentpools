export interface AcpTimeouts {
  handshakeMs?: number
  promptMs?: number
  closeMs?: number
}

export interface AcpAgentOptions {
  program: string
  args?: string[]
  env?: Record<string, string>
  cwd: string
  mcpServers?: unknown[]
  authMethod?: string | null
  model?: string | null
  effort?: string | null
  configOptions?: Record<string, string>
  timeouts?: AcpTimeouts
  inheritStderr?: boolean
  /** Answer permission requests without a user (opt-in). Default false (deny). */
  autoApprovePermissions?: boolean
  ephemeral?: boolean
}

export interface AcpPoolOptions {
  apiVersion: 1
  agents: AcpAgentOptions[]
  maxQueued?: number
}

export type AgentPromptContentBlock =
  | { type: 'text'; text: string }
  | { type: 'image'; data: string; mimeType: string; uri?: string }
  | { type: 'audio'; data: string; mimeType: string }
  | {
      type: 'resource_link'
      uri: string
      name: string
      mimeType?: string
      title?: string
      description?: string
      size?: number
    }
  | {
      type: 'resource'
      resource: { uri: string; mimeType?: string; text?: string; blob?: string }
    }
  | { type: string; [key: string]: unknown }

export interface AgentPrompt {
  content: AgentPromptContentBlock[]
}

export interface AcpPrompt extends AgentPrompt {}

export interface AgentResponse {
  text: string
  stopReason: string
  usage?: Record<string, unknown>
}

export interface AcpResponse extends AgentResponse {}

export interface PoolStatus {
  queued: number
  active: number
  closed: boolean
}

export interface ShutdownReport {
  closed: true
  closeErrors: string[]
  panickedWorkers: number
}

export interface ActivityEvent {
  kind: 'turn_started' | 'activity' | 'turn_ended' | 'cancelled'
  turnId: string | null
  detail?: string
  atMs: number
}

export interface StreamEvent {
  kind:
    | 'turn_started'
    | 'text_delta'
    | 'thought_delta'
    | 'tool_call'
    | 'tool_call_update'
    | 'usage'
    | 'activity'
    | 'turn_ended'
    | 'cancelled'
  turnId: string | null
  text?: string
  detail?: string
  data?: Record<string, unknown>
  atMs: number
}

export class SessionLease {
  readonly agentIndex: number
  ask(prompt: string | AgentPrompt): Promise<AgentResponse>
  stream(prompt: string | AgentPrompt): AsyncGenerator<StreamEvent, AgentResponse, void>
  /** Cooperative cancel for the active ask; safe when idle. */
  cancel(): void
  /** Drain turn-activity markers recorded since the last call; never blocks. */
  drainEvents(): ActivityEvent[]
  /** Close this worker's cached session so the next ask opens a fresh one. */
  reset(): Promise<void>
  finish(options?: { reset?: boolean }): Promise<void>
}

export class AgentPool {
  constructor(options: AcpPoolOptions | MultiRuntimePoolOptions)
  acquire(agentIndex?: number): Promise<SessionLease>
  status(): PoolStatus
  close(options?: { drain?: boolean; force?: boolean }): Promise<ShutdownReport>
}

export interface NativeTimeouts {
  handshakeMs?: number
  promptMs?: number
}

export interface CodexAppServerAgentOptions {
  runtime: 'codexAppServer'
  program: string
  args?: string[]
  env?: Record<string, string>
  cwd: string
  model?: string | null
  /** Reasoning effort forwarded to every Codex turn/start. Absent means server default. */
  effort?: string | null
  /** MCP servers injected via thread/start config.mcp_servers (stdio or http entries). */
  mcpServers?: Array<{
    name: string
    type?: string
    url?: string
    command?: string
    args?: string[]
    env?: Record<string, string> | Array<{ name: string; value: string }>
    headers?: Record<string, string> | Array<{ name: string; value: string }>
    /** Default tool approval behavior for this server (official values: auto | prompt | writes | approve). */
    default_tools_approval_mode?: string
    /** Per-tool approval overrides: tools.<name>.approval_mode. */
    tools?: Record<string, { approval_mode?: string }>
  }>
  /** Thread approval policy. Absent means the native `"never"` default (anything needing approval is denied). */
  approvalPolicy?: string | null
  /** Sandbox for model-executed shell commands (official SandboxMode). Absent = server default. */
  sandbox?: string | null
  timeouts?: NativeTimeouts
  inheritStderr?: boolean
  ephemeral?: boolean
}

export interface PiRpcAgentOptions {
  runtime: 'piRpc'
  program: string
  args?: string[]
  env?: Record<string, string>
  cwd: string
  timeouts?: NativeTimeouts
  inheritStderr?: boolean
}

export type RuntimeAgentOptions =
  | ({ runtime: 'acp' } & AcpAgentOptions)
  | CodexAppServerAgentOptions
  | PiRpcAgentOptions

export interface MultiRuntimePoolOptions {
  apiVersion: 2
  agents: RuntimeAgentOptions[]
  maxQueued?: number
  sharedProcess?: boolean
}
