import { spawn as nodeSpawn } from 'node:child_process'

export function spawnMcp(
  binary,
  extraArgs = [],
  { spawn = nodeSpawn, stdio = 'inherit', env = process.env, cwd = process.cwd() } = {},
) {
  if (typeof binary !== 'string' || binary === '') {
    throw new TypeError('spawnMcp: `binary` must be a non-empty string')
  }
  return spawn(binary, redMcpArgs(extraArgs, env), { stdio, env, cwd })
}

export function redMcpArgs(extraArgs = [], env = process.env) {
  if (hasFlag(extraArgs, 'uri')) {
    return ['mcp', ...extraArgs]
  }

  const uri = env.REDDB_MCP_URI
  if (typeof uri === 'string' && uri !== '') {
    return ['mcp', '--uri', uri, ...extraArgs]
  }

  return ['mcp', ...extraArgs]
}

function hasFlag(args, name) {
  const long = `--${name}`
  return args.some((arg) => arg === long || arg.startsWith(`${long}=`))
}
