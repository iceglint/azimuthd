// Cortex owns this text value, not any {{...}} examples inside its instructions.
// DSH interpolates templates once; variable values are never rescanned.
export const name = 'cortex-system-instructions';
export const inject = ['systemPrompt'];
export function apply(ctx) {
  ctx.systemPrompt.variable('cortex_system_instructions',
    () => process.env.DSH_SYSTEM_PROMPT ?? '');
  if ((process.env.AZIMUTH_DSH_STRUCTURED_NO_TOOLS ?? process.env.CORTEX_DSH_STRUCTURED_NO_TOOLS) === '1') {
    // The registry uses this agent-scoped mask during both prompt assembly
    // and tool lookup. Apply before the first request, not on an ACP update.
    ctx.on('agent/created', ({ agent }) => {
      agent.ctx.tools.restrict({ allow: [] });
    });
  }
}
