#!/usr/bin/env node
import fs from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import process from "node:process"

const DEFAULT_RUNTIME_URL = "http://127.0.0.1:8000"

const RESOURCE_PATHS = Object.freeze({
  agent: "/api/agents",
  mcp: "/api/mcp-config/",
  "llm-model": "/api/llm-registry/models",
  "llm-provider": "/api/llm-registry/providers",
  "llm-policy": "/api/llm-registry/execution-policies",
  "llm-metadata": "/api/llm-registry/metadata",
  "image-model": "/api/image-generation/llm-registry/models",
  "image-provider": "/api/image-generation/llm-registry/providers",
  "image-policy": "/api/image-generation/llm-registry/execution-policies",
  "image-settings": "/api/image-generation/settings",
  "image-responses-models": "/api/image-generation/responses-model-options",
  "web-tools": "/api/web-tools/settings",
  "object-storage": "/api/file-resources/object-storage-settings",
  "lacp-settings": "/api/lacp/settings",
  "lacp-status": "/api/lacp/status",
  "system-settings": "/api/system-settings",
  prompt: "/api/prompt-snippets/",
  skill: "/api/skills",
  "skill-settings": "/api/skills/settings",
  "skill-group": "/api/skills",
  tool: "/api/tools/",
})

const RESOURCES = new Set([...Object.keys(RESOURCE_PATHS), "auth", "env", "secret"])
const REGISTRY_SAVE_RESOURCES = new Set(["llm-model", "llm-provider", "llm-policy", "image-model", "image-provider", "image-policy"])
const RESOLVABLE_POLICY_RESOURCES = new Set(["llm-policy", "image-policy"])
const READONLY_SINGLETON_RESOURCES = new Set(["llm-metadata", "image-responses-models", "lacp-status", "system-settings"])
const UPDATABLE_SINGLETON_RESOURCES = new Set(["skill-settings", "web-tools", "object-storage", "lacp-settings"])
const ENV_INSPECT_ENDPOINTS = Object.freeze([
  ["llm_policies", "/api/llm-registry/execution-policies?summary=true"],
  ["llm_providers", "/api/llm-registry/providers?summary=true"],
  ["llm_models", "/api/llm-registry/models?summary=true"],
  ["image_settings", "/api/image-generation/settings"],
  ["image_responses_models", "/api/image-generation/responses-model-options"],
  ["web_tools", "/api/web-tools/settings"],
  ["object_storage", "/api/file-resources/object-storage-settings"],
  ["skill_settings", "/api/skills/settings"],
  ["skills", "/api/skills?summary=true"],
  ["mcp_services", "/api/mcp-config/?summary=true"],
  ["lacp_settings", "/api/lacp/settings"],
  ["lacp_status", "/api/lacp/status"],
  ["agents", "/api/agents?summary=true"],
  ["prompts", "/api/prompt-snippets/?summary=true"],
])
const ACTIONS = new Set([
  "list",
  "get",
  "create",
  "update",
  "patch",
  "delete",
  "enable",
  "disable",
  "resolved",
  "reorder",
  "edit-content",
  "edit",
  "refresh",
  "connect",
  "test",
  "inspect",
  "tools",
  "login",
  "logout",
  "init",
  "verify",
  "clean",
])

const SECRET_TEMPLATES = Object.freeze({
  login: {
    defaultFileName: "spread-ai-login.properties",
    keys: ["username", "password"],
    lines: [
      "# Spread AI 本地登录凭据（填写后保存，不要发在聊天消息里）",
      "username=<请填写安装Spread AI时设置的用户名>",
      "password=<请填写安装Spread AI时设置的密码>",
    ],
  },
  "provider-key": {
    defaultFileName: "provider-secret.properties",
    keys: ["api_key"],
    lines: [
      "# 服务商 API Key（填写后保存，不要发在聊天消息里）",
      "api_key=<请填写服务商API_Key>",
      "# 如有第二个备用 Key，可取消下面这行注释并填写：",
      "# api_key_2=<可选备用Key>",
    ],
  },
  oss: {
    defaultFileName: "oss-secret.properties",
    keys: ["access_key_id", "access_key_secret"],
    lines: [
      "# 阿里云 OSS 访问凭据（填写后保存，不要发在聊天消息里）",
      "access_key_id=<请填写阿里云OSS_AccessKey_ID>",
      "access_key_secret=<请填写阿里云OSS_AccessKey_Secret>",
    ],
  },
  lacp: {
    defaultFileName: "lacp-secret.properties",
    keys: ["api_key"],
    lines: [
      "# LACP 协作服务 API Key（填写后保存，不要发在聊天消息里）",
      "api_key=<请填写LACP_API_Key>",
    ],
  },
  generic: {
    defaultFileName: "secrets.properties",
    keys: ["secret_value"],
    lines: [
      "# 敏感配置凭据（填写后保存，不要发在聊天消息里）",
      "secret_value=<请替换为实际密钥>",
    ],
  },
})

const SECRET_PLACEHOLDER_PATTERN = /\{\{secret:([A-Za-z0-9_.-]+)\}\}/g

class ConfigClientError extends Error {
  constructor(message, { status = null, exitCode = 1, code = null } = {}) {
    super(message)
    this.name = "ConfigClientError"
    this.status = status
    this.exitCode = exitCode
    this.code = code
  }
}

async function main(argv) {
  try {
    ensureSupportedNodeVersion()
    const args = parseArgs(argv)
    const result = await execute(args)
    writeJson(result, process.stdout)
    return 0
  } catch (error) {
    if (error instanceof ConfigClientError) {
      const payload = { error: error.message }
      if (error.code !== null) {
        payload.code = error.code
      }
      if (error.status !== null) {
        payload.status = error.status
      }
      writeJson(payload, process.stderr)
      return error.exitCode
    }
    writeJson({ error: error instanceof Error ? error.message : String(error) }, process.stderr)
    return 1
  }
}

function parseArgs(argv) {
  const positional = []
  const options = {
    id: null,
    subPath: null,
    file: null,
    template: null,
    keys: null,
    secretsFile: null,
    deleteSecretsFile: false,
    deleteFile: false,
    runtimeUrl: process.env.SPREAD_AI_RUNTIME_URL || null,
    sessionFile: null,
    deleteLoginFile: false,
    tokenFile: null,
    tokenStdin: false,
    authFile: null,
    loginFile: firstNonBlankEnv("SPREAD_AI_RUNTIME_LOGIN_FILE", "SPREAD_AI_MANAGEMENT_LOGIN_FILE"),
  }

  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index]
    if (!arg.startsWith("--")) {
      positional.push(arg)
      continue
    }
    switch (arg) {
      case "--id":
        options.id = requireValue(argv, ++index, arg)
        break
      case "--sub-path":
        options.subPath = requireValue(argv, ++index, arg)
        break
      case "--file":
        options.file = requireValue(argv, ++index, arg)
        break
      case "--template":
        options.template = requireValue(argv, ++index, arg)
        break
      case "--keys":
        options.keys = requireValue(argv, ++index, arg)
        break
      case "--secrets-file":
        options.secretsFile = requireValue(argv, ++index, arg)
        break
      case "--delete-secrets-file":
        options.deleteSecretsFile = true
        break
      case "--delete-file":
        options.deleteFile = true
        break
      case "--runtime-url":
        options.runtimeUrl = requireValue(argv, ++index, arg)
        break
      case "--session-file":
        options.sessionFile = requireValue(argv, ++index, arg)
        break
      case "--delete-login-file":
        options.deleteLoginFile = true
        break
      case "--token-file":
        options.tokenFile = requireValue(argv, ++index, arg)
        break
      case "--token-stdin":
        options.tokenStdin = true
        break
      case "--auth-file":
        options.authFile = requireValue(argv, ++index, arg)
        break
      case "--login-file":
        options.loginFile = requireValue(argv, ++index, arg)
        break
      case "--help":
      case "-h":
        throw new ConfigClientError(helpText(), { exitCode: 0 })
      default:
        throw new ConfigClientError(`Unknown option: ${arg}`)
    }
  }

  if (positional.length !== 2) {
    throw new ConfigClientError(helpText())
  }
  const [resource, action] = positional
  if (!RESOURCES.has(resource)) {
    throw new ConfigClientError(`Unsupported resource: ${resource}`)
  }
  if (!ACTIONS.has(action)) {
    throw new ConfigClientError(`Unsupported action: ${action}`)
  }
  if (options.tokenStdin && options.file === "-") {
    throw new ConfigClientError("--token-stdin and --file - both consume stdin; use a token file/env or a payload file.")
  }
  return { resource, action, ...options }
}

function requireValue(argv, index, optionName) {
  const value = argv[index]
  if (!value || value.startsWith("--")) {
    throw new ConfigClientError(`${optionName} requires a value.`)
  }
  return value
}

function ensureSupportedNodeVersion() {
  const [majorText] = process.versions.node.split(".")
  const major = Number.parseInt(majorText, 10)
  if (!Number.isFinite(major) || major < 18 || typeof fetch !== "function") {
    throw new ConfigClientError(`Node.js 18+ with the standard fetch API is required. Current Node: ${process.versions.node}`)
  }
}

function helpText() {
  return [
    "Usage: node scripts/manage-config.mjs <resource> <action> [options]",
    "Resources: auth, env, secret, agent, mcp, llm-model, llm-provider, llm-policy, llm-metadata, image-model, image-provider, image-policy, image-settings, image-responses-models, web-tools, object-storage, lacp-settings, lacp-status, system-settings, prompt, skill, skill-settings, skill-group, tool",
    "Actions: list, get, create, update, patch, delete, enable, disable, resolved, reorder, edit-content (or edit), refresh, connect, test, inspect, tools, login, logout, init, verify, clean",
    "Session & inspect: auth login --login-file <path> [--session-file <path>] [--delete-login-file]; auth logout [--session-file <path>]; env inspect --session-file <path>",
    "Secret templates: secret init --template <login|provider-key|oss|lacp|generic> [--file <path>]; secret verify --file <path> [--keys k1,k2]; secret clean --file <path>",
    "Read-only metadata: env inspect, skill list/get (plus skill refresh), tool list/get, llm-metadata, image-responses-models, lacp-status, system-settings. Tool execution is not exposed.",
    "Options: --id <id> --sub-path <path> --file <path|-> --template <type> --keys <k1,k2> --secrets-file <path> --delete-secrets-file --delete-file --runtime-url <url> --session-file <path> --login-file <path> --delete-login-file --token-file <path> --token-stdin --auth-file <path>",
    "Auth priority: explicit session/token sources first, then login properties file, then token/session environment fallbacks. Never pass passwords or tokens as command-line values.",
  ].join("\n")
}

async function execute(args) {
  const built = await buildRequest(args)
  if (built.composite === "secret-init") {
    return await executeSecretInit(args)
  }
  if (built.composite === "secret-verify") {
    return await executeSecretVerify(args)
  }
  if (built.composite === "secret-clean") {
    return await executeSecretClean(args)
  }
  if (built.composite === "auth-login") {
    return await executeAuthLogin(args)
  }
  if (built.composite === "auth-logout") {
    return await executeAuthLogout(args)
  }
  const secretValues = built.secretValues || []
  const { runtimeUrl, auth } = await resolveAuthAndUrl(args)

  try {
    if (built.composite === "env-inspect") {
      return await executeEnvInspect(runtimeUrl, auth.token)
    }
    if (built.composite === "object-storage-test") {
      return await executeObjectStorageTest(runtimeUrl, auth.token)
    }
    const { method, relativePath: relPath, body, basePath } = built
    const url = joinEndpoint(runtimeUrl, basePath || RESOURCE_PATHS[args.resource], relPath)
    const headers = { Accept: "application/json", Authorization: `Bearer ${auth.token}` }
    const init = { method, headers }
    if (body !== null) {
      headers["Content-Type"] = "application/json; charset=utf-8"
      init.body = body
    }

    let response
    try {
      response = await fetch(url, init)
    } catch (error) {
      const msg = error instanceof Error ? error.message : String(error)
      throw new ConfigClientError(redactSecrets(msg, secretValues))
    }
    const text = await response.text()
    if (!response.ok) {
      const err = configErrorFromResponse(text, response.statusText, response.status)
      throw new ConfigClientError(redactSecrets(err.message, secretValues), { status: err.status, code: err.code })
    }
    if (args.deleteSecretsFile && args.secretsFile) {
      await unlinkIfExists(args.secretsFile)
    }
    if (args.deleteFile && args.file && args.file !== "-") {
      await unlinkIfExists(args.file)
    }
    if (!text.trim()) {
      if (method === "DELETE") {
        return { status: "success", resource: args.resource, id: args.id }
      }
      return {}
    }
    return parseJsonOrText(text)
  } finally {
    if (auth.logoutAfterUse) {
      await logoutToken(runtimeUrl, auth.token)
    }
  }
}

async function executeObjectStorageTest(runtimeUrl, token) {
  const probePngBase64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII="
  const createResp = await fetch(`${runtimeUrl}/api/file-resources`, {
    method: "POST",
    headers: {
      Accept: "application/json",
      "Content-Type": "application/json; charset=utf-8",
      Authorization: `Bearer ${token}`,
    },
    body: JSON.stringify({
      resources: [
        {
          name: "oss-connectivity-probe.png",
          mime_type: "image/png",
          base64_content: probePngBase64,
        },
      ],
    }),
  })
  const createText = await createResp.text()
  if (!createResp.ok) {
    throw configErrorFromResponse(createText, createResp.statusText, createResp.status)
  }
  const created = parseJsonOrText(createText)
  const item = Array.isArray(created?.resources) ? created.resources[0] : null
  const resourceId = item?.resource_id || null
  let cleaned = false
  if (resourceId) {
    try {
      const delResp = await fetch(`${runtimeUrl}/api/file-resources/${encodeURIComponent(resourceId)}`, {
        method: "DELETE",
        headers: { Accept: "application/json", Authorization: `Bearer ${token}` },
      })
      cleaned = delResp.ok
    } catch {
      cleaned = false
    }
  }
  const status = item?.object_storage_status || "unknown"
  const success = status === "succeeded" && Boolean(item?.object_storage_url)
  return {
    success,
    object_storage_status: status,
    degraded_reason: item?.degraded_reason ?? null,
    object_storage_url: item?.object_storage_url ?? "",
    resource_id: resourceId,
    cleaned,
  }
}

async function executeEnvInspect(runtimeUrl, token) {
  const sections = {}
  for (const [key, endpointPath] of ENV_INSPECT_ENDPOINTS) {
    try {
      const response = await fetch(`${runtimeUrl}${endpointPath}`, {
        method: "GET",
        headers: { Accept: "application/json", Authorization: `Bearer ${token}` },
      })
      const text = await response.text()
      if (!response.ok) {
        const err = configErrorFromResponse(text, response.statusText, response.status)
        sections[key] = { ok: false, status: response.status, error: err.message }
      } else {
        sections[key] = { ok: true, data: text.trim() ? parseJsonOrText(text) : {} }
      }
    } catch (error) {
      sections[key] = {
        ok: false,
        status: null,
        error: error instanceof Error ? error.message : String(error),
      }
    }
  }
  return { runtime_url: runtimeUrl, sections }
}

async function unlinkIfExists(filePath) {
  try {
    await fs.unlink(path.resolve(filePath))
    return true
  } catch (error) {
    if (!error || error.code === "ENOENT") {
      return false
    }
    throw error
  }
}

function defaultOnboardingTempDir() {
  return path.join(os.tmpdir(), "spread-ai-onboarding")
}

function stripOptionalOuterQuotes(value) {
  const trimmed = String(value ?? "").trim()
  if (trimmed.length >= 2) {
    const first = trimmed[0]
    const last = trimmed[trimmed.length - 1]
    if ((first === "\"" && last === "\"") || (first === "'" && last === "'")) {
      return trimmed.slice(1, -1).trim()
    }
  }
  return trimmed
}

function isPlaceholderValue(raw) {
  const value = stripOptionalOuterQuotes(raw)
  if (!value) {
    return true
  }
  if (/^<[^>]+>$/.test(value)) {
    return true
  }
  if (/^(请填写|替换为)/.test(value)) {
    return true
  }
  if (/^(YOUR_|REPLACE_)/i.test(value)) {
    return true
  }
  return false
}

function redactSecrets(text, secretValues) {
  let output = String(text ?? "")
  if (!Array.isArray(secretValues) || secretValues.length === 0) {
    return output
  }
  for (const secret of secretValues) {
    if (typeof secret === "string" && secret.length > 0) {
      output = output.split(secret).join("***")
    }
  }
  return output
}

async function executeSecretInit(args) {
  const templateName = args.template || "generic"
  const spec = SECRET_TEMPLATES[templateName]
  if (!spec) {
    throw new ConfigClientError(
      `Unsupported secret template '${templateName}'. Supported templates: ${Object.keys(SECRET_TEMPLATES).join(", ")}.`,
    )
  }
  const targetFile = path.resolve(args.file || path.join(defaultOnboardingTempDir(), spec.defaultFileName))
  await fs.mkdir(path.dirname(targetFile), { recursive: true })
  await fs.writeFile(targetFile, `${spec.lines.join("\n")}\n`, { encoding: "utf8", mode: 0o600 })
  return {
    status: "created",
    template: templateName,
    file: targetFile,
    keys: spec.keys,
  }
}

async function executeSecretVerify(args) {
  if (!args.file) {
    throw new ConfigClientError("secret verify requires --file <path>.")
  }
  const targetFile = path.resolve(args.file)
  const rawText = stripUtf8Bom(await readUtf8File(targetFile, "Secrets file not found"))
  const parsed = parseProperties(rawText, "secrets file", { allowExportPrefix: true, stripQuotes: true })
  const requestedKeys = args.keys
    ? args.keys.split(",").map(item => item.trim()).filter(Boolean)
    : Object.keys(parsed)
  const keyStates = {}
  for (const key of requestedKeys) {
    if (!(key in parsed)) {
      keyStates[key] = "missing"
      continue
    }
    const val = String(parsed[key] ?? "").trim()
    if (!val) {
      keyStates[key] = "empty"
    } else if (isPlaceholderValue(val)) {
      keyStates[key] = "placeholder"
    } else {
      keyStates[key] = "filled"
    }
  }
  const ready = requestedKeys.length > 0 && requestedKeys.every(key => keyStates[key] === "filled")
  return {
    file: targetFile,
    ready,
    keys: keyStates,
  }
}

async function executeSecretClean(args) {
  if (!args.file) {
    throw new ConfigClientError("secret clean requires --file <path>.")
  }
  const targetFile = path.resolve(args.file)
  const deleted = await unlinkIfExists(targetFile)
  return {
    status: "cleaned",
    file: targetFile,
    deleted,
  }
}

function defaultSessionFilePath() {
  return path.join(os.tmpdir(), "spread-ai-session.json")
}

async function executeAuthLogin(args) {
  if (!args.loginFile) {
    throw missingAuthError("auth login requires --login-file or SPREAD_AI_RUNTIME_LOGIN_FILE.")
  }
  const loginProperties = await readLoginProperties(args.loginFile)
  const runtimeUrl = await resolveRuntimeUrl(args, loginProperties, null)
  const token = await loginForToken(runtimeUrl, loginProperties)
  const sessionFile = path.resolve(args.sessionFile || defaultSessionFilePath())
  await fs.mkdir(path.dirname(sessionFile), { recursive: true })
  await fs.writeFile(
    sessionFile,
    `${JSON.stringify({ access_token: token, runtime_url: runtimeUrl, created_at: new Date().toISOString() }, null, 2)}\n`,
    { encoding: "utf8", mode: 0o600 },
  )
  let loginFileDeleted = false
  if (args.deleteLoginFile) {
    try {
      await fs.unlink(args.loginFile)
      loginFileDeleted = true
    } catch (error) {
      if (!error || error.code !== "ENOENT") {
        throw error
      }
    }
  }
  return {
    status: "logged_in",
    session_file: sessionFile,
    runtime_url: runtimeUrl,
    login_file_deleted: loginFileDeleted,
  }
}

async function executeAuthLogout(args) {
  const targetFile = path.resolve(args.sessionFile || args.tokenFile || args.authFile || defaultSessionFilePath())
  let rawText = null
  try {
    rawText = await fs.readFile(targetFile, "utf8")
  } catch (error) {
    if (error && error.code === "ENOENT") {
      return {
        status: "logged_out",
        session_file: targetFile,
        session_file_deleted: false,
        remote_logout_attempted: false,
      }
    }
    throw error
  }

  let tokenMeta = null
  try {
    tokenMeta = parseTokenContent(rawText, "Session file")
  } catch {
    tokenMeta = null
  }

  let remoteLogoutAttempted = false
  if (tokenMeta?.token) {
    const runtimeUrl = await resolveRuntimeUrl(args, null, tokenMeta)
    await logoutToken(runtimeUrl, tokenMeta.token)
    remoteLogoutAttempted = true
  }

  let sessionFileDeleted = false
  try {
    await fs.unlink(targetFile)
    sessionFileDeleted = true
  } catch (error) {
    if (!error || error.code !== "ENOENT") {
      throw error
    }
  }
  return {
    status: "logged_out",
    session_file: targetFile,
    session_file_deleted: sessionFileDeleted,
    remote_logout_attempted: remoteLogoutAttempted,
  }
}

async function buildRequest(args) {
  const { resource, action, id, subPath } = args
  if (resource === "secret") {
    return buildSecretRequest(args)
  }
  if (resource === "auth") {
    return buildAuthRequest(args)
  }
  if (resource === "env") {
    return buildEnvRequest(args)
  }
  if (resource === "image-settings") {
    return await buildImageSettingsRequest(args)
  }
  if (READONLY_SINGLETON_RESOURCES.has(resource)) {
    return buildReadonlySingletonRequest(args)
  }
  if (UPDATABLE_SINGLETON_RESOURCES.has(resource)) {
    return await buildUpdatableSingletonRequest(args)
  }
  if (resource === "skill-group") {
    return await buildSkillGroupRequest(args)
  }
  if (resource === "tool") {
    return buildToolReadRequest(args)
  }
  if (resource === "skill" && action === "refresh") {
    if (id || subPath) {
      throw new ConfigClientError("skill refresh does not accept --id or --sub-path.")
    }
    return { method: "POST", relativePath: "refresh", body: null, secretValues: [] }
  }
  switch (action) {
    case "list":
      return {
        method: "GET",
        relativePath: id ? relativePath(id, subPath) : (resource.startsWith("image-") ? "" : "?summary=true"),
        body: null,
        secretValues: [],
      }
    case "get":
      requireId(id, "get")
      return { method: "GET", relativePath: relativePath(id, subPath), body: null, secretValues: [] }
    case "create": {
      rejectSkillWrite(resource)
      let method = "POST"
      if (REGISTRY_SAVE_RESOURCES.has(resource) && !subPath) {
        requireId(id, "Registry create/save")
        method = "PUT"
      }
      const payloadData = await readPayload(args.file, args.secretsFile)
      return { method, relativePath: relativePath(id, subPath), body: payloadData?.body ?? null, secretValues: payloadData?.secretValues ?? [] }
    }
    case "update": {
      rejectSkillWrite(resource)
      requireId(id, "update")
      const payloadData = await readPayload(args.file, args.secretsFile)
      return { method: resource === "mcp" ? "PATCH" : "PUT", relativePath: relativePath(id, subPath), body: payloadData?.body ?? null, secretValues: payloadData?.secretValues ?? [] }
    }
    case "patch": {
      rejectSkillWrite(resource)
      requireId(id, "patch")
      const payloadData = await readPayload(args.file, args.secretsFile)
      return { method: "PATCH", relativePath: relativePath(id, subPath), body: payloadData?.body ?? null, secretValues: payloadData?.secretValues ?? [] }
    }
    case "delete":
      rejectSkillWrite(resource)
      requireId(id, "delete")
      return { method: "DELETE", relativePath: relativePath(id, subPath), body: null, secretValues: [] }
    case "enable":
      if (!["agent", "mcp"].includes(resource)) {
        throw new ConfigClientError("enable is only supported for agent and mcp.")
      }
      requireId(id, "enable")
      return { method: "POST", relativePath: relativePath(id, "enable"), body: null, secretValues: [] }
    case "disable":
      if (!["agent", "mcp"].includes(resource)) {
        throw new ConfigClientError("disable is only supported for agent and mcp.")
      }
      requireId(id, "disable")
      return { method: "POST", relativePath: relativePath(id, "disable"), body: null, secretValues: [] }
    case "connect":
      if (resource !== "mcp") {
        throw new ConfigClientError("connect is only supported for mcp.")
      }
      requireId(id, "connect")
      return { method: "POST", relativePath: relativePath(id, "connect"), body: null, secretValues: [] }
    case "test":
      if (resource === "mcp") {
        requireId(id, "test")
        return { method: "POST", basePath: "/api/mcp/", relativePath: relativePath(id, "test"), body: null, secretValues: [] }
      }
      if (resource === "llm-policy") {
        requireId(id, "test")
        return { method: "POST", relativePath: relativePath(id, "test"), body: null, secretValues: [] }
      }
      throw new ConfigClientError(`${resource} does not support test.`)
    case "inspect":
      if (resource !== "mcp") {
        throw new ConfigClientError("inspect is only supported for mcp.")
      }
      requireId(id, "inspect")
      return { method: "GET", basePath: "/api/mcp/", relativePath: relativePath(id, "inspect"), body: null, secretValues: [] }
    case "tools":
      if (resource !== "mcp") {
        throw new ConfigClientError("tools is only supported for mcp.")
      }
      requireId(id, "tools")
      return { method: "GET", basePath: "/api/mcp/", relativePath: relativePath(id, "tools"), body: null, secretValues: [] }
    case "resolved":
      if (!RESOLVABLE_POLICY_RESOURCES.has(resource)) {
        throw new ConfigClientError("resolved is only supported for llm-policy and image-policy.")
      }
      requireId(id, "resolved")
      return { method: "GET", relativePath: relativePath(id, "resolved"), body: null, secretValues: [] }
    case "reorder": {
      rejectSkillWrite(resource)
      requireId(id, "reorder")
      if (!subPath) {
        throw new ConfigClientError("reorder requires --sub-path.")
      }
      const payloadData = await readPayload(args.file, args.secretsFile)
      return { method: "POST", relativePath: relativePath(id, `${subPath.replace(/[\\/]+$/, "")}/reorder`), body: payloadData?.body ?? null, secretValues: payloadData?.secretValues ?? [] }
    }
    case "edit-content":
    case "edit": {
      if (resource !== "prompt") {
        throw new ConfigClientError(`${action} is only supported for prompt.`)
      }
      requireId(id, action)
      if (!args.file) {
        throw new ConfigClientError(`${action} requires --file.`)
      }
      if (subPath) {
        throw new ConfigClientError(`${action} does not support --sub-path.`)
      }
      const payloadData = await readPayload(args.file, args.secretsFile)
      return { method: "POST", relativePath: relativePath(id, "content/edits"), body: payloadData?.body ?? null, secretValues: payloadData?.secretValues ?? [] }
    }
    default:
      throw new ConfigClientError(`Unsupported action: ${action}`)
  }
}

async function buildImageSettingsRequest(args) {
  const { action, id, subPath } = args
  if (id || subPath) {
    throw new ConfigClientError("image-settings is a singleton and does not accept --id or --sub-path.")
  }
  switch (action) {
    case "list":
    case "get":
      return { method: "GET", relativePath: "", body: null, secretValues: [] }
    case "update": {
      const payloadData = await readPayload(args.file, args.secretsFile)
      return { method: "PUT", relativePath: "", body: payloadData?.body ?? null, secretValues: payloadData?.secretValues ?? [] }
    }
    case "test":
      return { method: "POST", basePath: "/api/image-generation/", relativePath: "test", body: null, secretValues: [] }
    default:
      throw new ConfigClientError("image-settings supports only list, get, update, and test.")
  }
}

function buildReadonlySingletonRequest(args) {
  const { resource, action, id, subPath } = args
  if (id || subPath) {
    throw new ConfigClientError(`${resource} is a singleton and does not accept --id or --sub-path.`)
  }
  if (action === "list" || action === "get") {
    return { method: "GET", relativePath: "", body: null, secretValues: [] }
  }
  throw new ConfigClientError(`${resource} is read-only and supports only list and get.`)
}

async function buildUpdatableSingletonRequest(args) {
  const { resource, action, id, subPath } = args
  if (id || subPath) {
    throw new ConfigClientError(`${resource} is a singleton and does not accept --id or --sub-path.`)
  }
  switch (action) {
    case "list":
    case "get":
      return { method: "GET", relativePath: "", body: null, secretValues: [] }
    case "update": {
      if (!args.file) {
        throw new ConfigClientError(`${resource} update requires --file.`)
      }
      const payloadData = await readPayload(args.file, args.secretsFile)
      return { method: "PUT", relativePath: "", body: payloadData?.body ?? null, secretValues: payloadData?.secretValues ?? [] }
    }
    case "test":
      if (resource === "web-tools") {
        return { method: "POST", basePath: "/api/web-tools/", relativePath: "test", body: null, secretValues: [] }
      }
      if (resource === "object-storage") {
        return { composite: "object-storage-test" }
      }
      throw new ConfigClientError(`${resource} does not support test.`)
    default:
      throw new ConfigClientError(`${resource} supports only list, get, and update${resource === "web-tools" || resource === "object-storage" ? ", plus test" : ""}.`)
  }
}

async function buildSkillGroupRequest(args) {
  const { action, id, subPath } = args
  if (subPath) {
    throw new ConfigClientError("skill-group does not accept --sub-path.")
  }
  if (action !== "update" && action !== "patch") {
    throw new ConfigClientError("skill-group supports only update or patch with --id <skill_id> --file <payload>.")
  }
  requireId(id, action)
  if (!args.file) {
    throw new ConfigClientError(`skill-group ${action} requires --file.`)
  }
  const payloadData = await readPayload(args.file, args.secretsFile)
  return { method: "PATCH", relativePath: relativePath(id, "group"), body: payloadData?.body ?? null, secretValues: payloadData?.secretValues ?? [] }
}

function buildSecretRequest(args) {
  if (args.id || args.subPath) {
    throw new ConfigClientError("secret does not accept --id or --sub-path.")
  }
  if (args.action === "init") {
    return { composite: "secret-init" }
  }
  if (args.action === "verify") {
    return { composite: "secret-verify" }
  }
  if (args.action === "clean") {
    return { composite: "secret-clean" }
  }
  throw new ConfigClientError("secret supports only init, verify, and clean.")
}

function buildAuthRequest(args) {
  if (args.id || args.subPath || args.file) {
    throw new ConfigClientError("auth does not accept --id, --sub-path, or --file.")
  }
  if (args.action === "login") {
    return { composite: "auth-login" }
  }
  if (args.action === "logout") {
    return { composite: "auth-logout" }
  }
  throw new ConfigClientError("auth supports only login and logout.")
}

function buildEnvRequest(args) {
  if (args.id || args.subPath || args.file) {
    throw new ConfigClientError("env does not accept --id, --sub-path, or --file.")
  }
  if (args.action === "inspect") {
    return { composite: "env-inspect" }
  }
  throw new ConfigClientError("env supports only inspect.")
}

function buildToolReadRequest(args) {
  const { action, id, subPath } = args
  if (subPath) {
    throw new ConfigClientError("Tool metadata only supports top-level list/get; --sub-path is not supported.")
  }
  switch (action) {
    case "list":
      if (id) {
        throw new ConfigClientError("tool list does not accept --id; use tool get --id <tool_name> for detail.")
      }
      return { method: "GET", relativePath: "", body: null }
    case "get":
      requireId(id, "tool get")
      return { method: "GET", relativePath: relativePath(id), body: null }
    default:
      throw new ConfigClientError(`${action} is not supported for read-only tool metadata. Use tool list or tool get --id <tool_name>.`)
  }
}

function rejectSkillWrite(resource) {
  if (resource === "skill") {
    throw new ConfigClientError("Skill metadata is read-only.")
  }
}

function requireId(id, action) {
  if (!id) {
    throw new ConfigClientError(`${action} requires --id.`)
  }
}

function relativePath(primaryId, childPath = null) {
  const segments = []
  if (primaryId) {
    segments.push(escapeSegment(primaryId))
  }
  if (childPath) {
    for (const segment of childPath.replaceAll("\\", "/").split("/")) {
      if (segment) {
        segments.push(escapeSegment(segment))
      }
    }
  }
  return segments.join("/")
}

function escapeSegment(value) {
  return encodeURIComponent(value)
}

function joinEndpoint(runtimeUrl, basePath, relative) {
  const normalizedBasePath = basePath.replace(/\/+$/, "")
  if (!relative) {
    return `${runtimeUrl}${basePath}`
  }
  if (relative.startsWith("?")) {
    return `${runtimeUrl}${basePath}${relative}`
  }
  return `${runtimeUrl}${normalizedBasePath}/${relative.replace(/^\/+/, "")}`
}

async function resolveAuthAndUrl(args) {
  const explicit = await readExplicitTokenMetadata(args)
  if (explicit) {
    const runtimeUrl = await resolveRuntimeUrl(args, null, explicit)
    return { runtimeUrl, auth: { token: explicit.token, logoutAfterUse: false } }
  }

  if (args.loginFile) {
    const loginProperties = await readLoginProperties(args.loginFile)
    const runtimeUrl = await resolveRuntimeUrl(args, loginProperties, null)
    return {
      runtimeUrl,
      auth: { token: await loginForToken(runtimeUrl, loginProperties), logoutAfterUse: true },
    }
  }

  const fallback = await readFallbackEnvTokenMetadata()
  if (fallback) {
    const runtimeUrl = await resolveRuntimeUrl(args, null, fallback)
    return { runtimeUrl, auth: { token: fallback.token, logoutAfterUse: false } }
  }

  throw missingAuthError("No Runtime authentication source was provided.")
}

async function readExplicitTokenMetadata(args) {
  if (args.sessionFile) {
    return await readTokenFile(args.sessionFile, "Session file not found", "Session file")
  }
  if (args.tokenFile) {
    return await readTokenFile(args.tokenFile, "Token file not found", "Token file")
  }
  if (args.tokenStdin) {
    return parseTokenContent(await readStdin(), "Token stdin")
  }
  if (args.authFile) {
    return await readTokenFromAuthFile(args.authFile, "Auth file")
  }
  return null
}

async function readFallbackEnvTokenMetadata() {
  const fallbackSessionFile = firstNonBlankEnv("SPREAD_AI_MANAGEMENT_SESSION_FILE", "SPREAD_AI_RUNTIME_SESSION_FILE")
  if (fallbackSessionFile) {
    return await readTokenFile(fallbackSessionFile, "Session file not found", "Session file")
  }

  const fallbackTokenFile = firstNonBlankEnv("SPREAD_AI_MANAGEMENT_TOKEN_FILE", "SPREAD_AI_RUNTIME_TOKEN_FILE")
  if (fallbackTokenFile) {
    return await readTokenFile(fallbackTokenFile, "Token file not found", "Token file")
  }

  const fallbackEnvToken = firstNonBlankEnv("SPREAD_AI_MANAGEMENT_TOKEN", "SPREAD_AI_RUNTIME_TOKEN")
  if (fallbackEnvToken) {
    return parseTokenContent(fallbackEnvToken, "Environment token")
  }

  const fallbackAuthFile = firstNonBlankEnv("SPREAD_AI_MANAGEMENT_AUTH_FILE", "SPREAD_AI_RUNTIME_AUTH_FILE")
  if (fallbackAuthFile) {
    return await readTokenFromAuthFile(fallbackAuthFile, "Auth file")
  }

  return null
}

async function resolveRuntimeUrl(args, loginProperties, sessionMetadata) {
  const candidates = [
    args.runtimeUrl,
    sessionMetadata?.runtime_url,
    loginProperties?.runtime_url,
  ]
  for (const candidate of candidates) {
    if (typeof candidate === "string" && candidate.trim()) {
      return candidate.trim().replace(/\/+$/, "")
    }
  }
  const discovered = await discoverPackagedBackendUrl()
  if (discovered) {
    return discovered
  }
  return DEFAULT_RUNTIME_URL
}

async function discoverPackagedBackendUrl() {
  const candidateFiles = []
  if (typeof process.env.SPREAD_AI_BACKEND_RUNTIME_DIR === "string" && process.env.SPREAD_AI_BACKEND_RUNTIME_DIR.trim()) {
    candidateFiles.push(path.join(process.env.SPREAD_AI_BACKEND_RUNTIME_DIR.trim(), "backend-state.json"))
  }
  if (typeof process.env.APPDATA === "string" && process.env.APPDATA.trim()) {
    candidateFiles.push(path.join(process.env.APPDATA.trim(), "spread-ai-web", "backend-runtime", "backend-state.json"))
  }
  if (process.platform === "darwin") {
    candidateFiles.push(path.join(os.homedir(), "Library", "Application Support", "spread-ai-web", "backend-runtime", "backend-state.json"))
  }
  const xdgConfigHome = (process.env.XDG_CONFIG_HOME || "").trim() || path.join(os.homedir(), ".config")
  candidateFiles.push(path.join(xdgConfigHome, "spread-ai-web", "backend-runtime", "backend-state.json"))

  for (const stateFile of candidateFiles) {
    try {
      const raw = await fs.readFile(stateFile, "utf8")
      const parsed = JSON.parse(stripUtf8Bom(raw))
      const baseUrl = typeof parsed?.baseUrl === "string" ? parsed.baseUrl.trim() : ""
      if (baseUrl && /^https?:\/\//i.test(baseUrl)) {
        return baseUrl.replace(/\/+$/, "")
      }
    } catch {
      // Missing or malformed state file should never block URL fallback.
    }
  }
  return null
}

function firstNonBlankEnv(...names) {
  for (const name of names) {
    const value = process.env[name]
    if (typeof value === "string" && value.trim()) {
      return value.trim()
    }
  }
  return null
}

async function readTokenFile(filePath, missingPrefix, label = "Token file") {
  return parseTokenContent(await readUtf8File(filePath, missingPrefix), label)
}

async function readTokenFromAuthFile(authFile, label = "Auth file") {
  const text = await readUtf8File(authFile, `${label} not found`)
  return parseTokenContent(text, label)
}

function parseTokenContent(rawText, label = "Token") {
  const trimmed = stripUtf8Bom(rawText).trim()
  if (!trimmed) {
    throw missingAuthError(`${label} is empty.`)
  }
  if (trimmed.startsWith("{")) {
    const parsed = parseJsonObject(trimmed, `Invalid ${label.toLowerCase()}`)
    const token = parsed.access_token || parsed.token
    if (typeof token === "string" && token.trim()) {
      const runtimeUrl = typeof parsed.runtime_url === "string" && parsed.runtime_url.trim()
        ? parsed.runtime_url.trim()
        : null
      return { token: token.trim(), runtime_url: runtimeUrl }
    }
    throw missingAuthError(`${label} must contain access_token or token.`)
  }
  return { token: trimmed, runtime_url: null }
}

function missingAuthError(detail) {
  return new ConfigClientError(
    `${detail} Provide a UTF-8 login properties file with username and password via --login-file or SPREAD_AI_RUNTIME_LOGIN_FILE (recommended: run 'auth login' once and pass --session-file). Explicit token sources (--session-file, --token-file, --token-stdin, --auth-file) and token environment variables are also supported. Never pass passwords or tokens as command-line values.`,
    { status: 401, code: "auth_required" },
  )
}

async function readLoginProperties(filePath) {
  const text = stripUtf8Bom(await readUtf8File(filePath, "Login file not found"))
  const properties = parseProperties(text, "login file")
  const username = stringProperty(properties, "username")
  const password = stringProperty(properties, "password")
  if (!username || !password) {
    throw new ConfigClientError("Login file must contain non-empty username and password fields.", { code: "auth_required", status: 401 })
  }
  if (isPlaceholderValue(username) || isPlaceholderValue(password)) {
    throw new ConfigClientError(
      "Login file still contains unreplaced placeholder values. Ask the user to edit and save the file before logging in.",
      { code: "placeholder_not_replaced", status: 400 },
    )
  }
  return {
    username,
    password,
    runtime_url: stringProperty(properties, "runtime_url"),
    device_id: stringProperty(properties, "device_id") || "spread-ai-config-management",
    client_kind: stringProperty(properties, "client_kind") || "builtin-management-skill",
  }
}

function parseProperties(text, label, { allowExportPrefix = false, stripQuotes = false } = {}) {
  const result = {}
  const lines = text.split(/\r?\n/)
  for (let index = 0; index < lines.length; index += 1) {
    const raw = lines[index]
    const trimmed = raw.trim()
    if (!trimmed || trimmed.startsWith("#") || trimmed.startsWith(";")) {
      continue
    }
    const effective = allowExportPrefix && trimmed.startsWith("export ")
      ? trimmed.slice("export ".length).trimStart()
      : raw
    const separatorIndex = effective.indexOf("=")
    if (separatorIndex <= 0) {
      throw new ConfigClientError(`Invalid ${label}: line ${index + 1} must use key=value syntax.`)
    }
    const key = effective.slice(0, separatorIndex).trim()
    if (!key) {
      throw new ConfigClientError(`Invalid ${label}: line ${index + 1} has an empty key.`)
    }
    const rawVal = effective.slice(separatorIndex + 1).trim()
    result[key] = stripQuotes ? stripOptionalOuterQuotes(rawVal) : rawVal
  }
  return result
}

function stringProperty(properties, key) {
  const value = properties[key]
  return typeof value === "string" && value.trim() ? value.trim() : null
}

async function loginForToken(runtimeUrl, loginProperties) {
  const loginUrl = `${runtimeUrl}/api/auth/login`
  const response = await fetchJson(
    loginUrl,
    {
      method: "POST",
      headers: { Accept: "application/json", "Content-Type": "application/json; charset=utf-8" },
      body: JSON.stringify({
        username: loginProperties.username,
        password: loginProperties.password,
        device_id: loginProperties.device_id,
        client_kind: loginProperties.client_kind,
      }),
    },
    "Runtime login request failed",
  )
  const parsed = parseJsonObject(response.text, "Invalid Runtime login response")
  const token = parsed.access_token
  if (typeof token === "string" && token.trim()) {
    return token.trim()
  }
  throw new ConfigClientError("Runtime login response did not contain access_token.", { status: response.status, code: "auth_required" })
}

async function logoutToken(runtimeUrl, token) {
  try {
    await fetchJson(
      `${runtimeUrl}/api/auth/logout`,
      {
        method: "POST",
        headers: { Accept: "application/json", Authorization: `Bearer ${token}` },
      },
      "Runtime logout request failed",
      { ignoreHttpError: true },
    )
  } catch {
    // Logout is best-effort cleanup for this script-owned login session. Do not surface it because
    // doing so would hide the management operation result and must never reveal token material.
  }
}

async function fetchJson(url, init, networkErrorPrefix, { ignoreHttpError = false } = {}) {
  let response
  try {
    response = await fetch(url, init)
  } catch (error) {
    throw new ConfigClientError(`${networkErrorPrefix}: ${error instanceof Error ? error.message : String(error)}`)
  }
  const text = await response.text()
  if (!response.ok && !ignoreHttpError) {
    const error = configErrorFromResponse(text, response.statusText, response.status)
    const loginCode = response.status === 429 ? "login_rate_limited" : "login_failed"
    throw new ConfigClientError(`Runtime login failed: ${error.message}`, { status: response.status, code: loginCode })
  }
  return { status: response.status, text }
}

async function readPayload(filePath, secretsFile = null) {
  if (!filePath) {
    return null
  }
  const rawText = filePath === "-" ? await readStdin() : await readUtf8File(filePath, "Payload file not found")
  const text = stripUtf8Bom(rawText)
  if (!text.trim()) {
    throw new ConfigClientError("Payload file/stdin is empty.")
  }
  let parsedValue
  let isJson = false
  try {
    parsedValue = JSON.parse(text)
    isJson = true
  } catch (jsonError) {
    try {
      parsedValue = parseSimpleYaml(text)
    } catch (yamlError) {
      throw new ConfigClientError(`Payload must be UTF-8 JSON or supported YAML: ${jsonError.message}; ${yamlError.message}`)
    }
  }

  const referencedKeys = collectSecretPlaceholders(parsedValue)
  if (referencedKeys.size === 0) {
    return {
      body: isJson ? text : JSON.stringify(parsedValue),
      secretValues: [],
    }
  }
  if (!secretsFile) {
    throw new ConfigClientError("Payload contains {{secret:...}} placeholders and requires --secrets-file.")
  }
  const secretsText = stripUtf8Bom(await readUtf8File(path.resolve(secretsFile), "Secrets file not found"))
  const secretsMap = parseProperties(secretsText, "secrets file", { allowExportPrefix: true, stripQuotes: true })
  const resolvedMap = {}
  const secretValues = []
  for (const key of referencedKeys) {
    if (!(key in secretsMap)) {
      throw new ConfigClientError(
        `Secrets file is missing required key '${key}'. Ask the user to fill it before continuing.`,
        { status: 400, code: "placeholder_not_replaced" },
      )
    }
    const val = String(secretsMap[key] ?? "").trim()
    if (isPlaceholderValue(val)) {
      throw new ConfigClientError(
        `Secrets file key '${key}' still contains an empty or unreplaced placeholder value. Ask the user to edit and save the file.`,
        { status: 400, code: "placeholder_not_replaced" },
      )
    }
    resolvedMap[key] = val
    secretValues.push(val)
  }
  const injectedValue = injectSecretsIntoValue(parsedValue, resolvedMap)
  return {
    body: JSON.stringify(injectedValue),
    secretValues,
  }
}

function collectSecretPlaceholders(value, found = new Set()) {
  if (typeof value === "string") {
    SECRET_PLACEHOLDER_PATTERN.lastIndex = 0
    let match
    while ((match = SECRET_PLACEHOLDER_PATTERN.exec(value)) !== null) {
      found.add(match[1])
    }
    return found
  }
  if (Array.isArray(value)) {
    for (const item of value) {
      collectSecretPlaceholders(item, found)
    }
    return found
  }
  if (value && typeof value === "object") {
    for (const child of Object.values(value)) {
      collectSecretPlaceholders(child, found)
    }
  }
  return found
}

function injectSecretsIntoValue(value, resolvedMap) {
  if (typeof value === "string") {
    SECRET_PLACEHOLDER_PATTERN.lastIndex = 0
    return value.replace(SECRET_PLACEHOLDER_PATTERN, (_full, key) => resolvedMap[key])
  }
  if (Array.isArray(value)) {
    return value.map(item => injectSecretsIntoValue(item, resolvedMap))
  }
  if (value && typeof value === "object") {
    const out = {}
    for (const [k, v] of Object.entries(value)) {
      out[k] = injectSecretsIntoValue(v, resolvedMap)
    }
    return out
  }
  return value
}

function parseSimpleYaml(text) {
  const lines = text.split(/\r?\n/)
  const state = { index: 0 }
  const result = parseYamlBlock(lines, state, 0)
  skipYamlBlankAndComments(lines, state)
  if (state.index < lines.length) {
    throw new Error(`unsupported YAML structure near line ${state.index + 1}`)
  }
  return result
}

function skipYamlBlankAndComments(lines, state) {
  while (state.index < lines.length) {
    const trimmed = lines[state.index].trim()
    if (trimmed && !trimmed.startsWith("#")) {
      return
    }
    state.index += 1
  }
}

function yamlIndent(line) {
  const match = line.match(/^\s*/)
  return match ? match[0].length : 0
}

function nextYamlContentIndent(lines, startIndex) {
  for (let index = startIndex; index < lines.length; index += 1) {
    const trimmed = lines[index].trim()
    if (trimmed && !trimmed.startsWith("#")) {
      return yamlIndent(lines[index])
    }
  }
  return -1
}

function parseYamlBlock(lines, state, minIndent) {
  skipYamlBlankAndComments(lines, state)
  if (state.index >= lines.length) {
    return null
  }
  const lineIndent = yamlIndent(lines[state.index])
  if (lineIndent < minIndent) {
    return null
  }
  const trimmed = lines[state.index].slice(lineIndent).trimEnd()
  if (trimmed.startsWith("-")) {
    return parseYamlList(lines, state, lineIndent)
  }
  return parseYamlMap(lines, state, lineIndent)
}

function parseYamlMap(lines, state, blockIndent) {
  const map = {}
  while (true) {
    skipYamlBlankAndComments(lines, state)
    if (state.index >= lines.length) {
      break
    }
    const line = lines[state.index]
    const lineIndent = yamlIndent(line)
    if (lineIndent < blockIndent || lineIndent !== blockIndent) {
      break
    }
    const trimmed = line.slice(lineIndent).trimEnd()
    if (trimmed.startsWith("-")) {
      break
    }
    const match = trimmed.match(/^([^:]+):(.*)$/)
    if (!match) {
      throw new Error(`expected key/value mapping near line ${state.index + 1}`)
    }
    const key = yamlKey(match[1])
    const rest = match[2].trim()
    state.index += 1
    map[key] = readYamlValue(rest, lines, state, lineIndent)
  }
  return map
}

function parseYamlList(lines, state, blockIndent) {
  const list = []
  while (true) {
    skipYamlBlankAndComments(lines, state)
    if (state.index >= lines.length) {
      break
    }
    const line = lines[state.index]
    const lineIndent = yamlIndent(line)
    if (lineIndent < blockIndent || lineIndent !== blockIndent) {
      break
    }
    const trimmed = line.slice(lineIndent).trimEnd()
    if (!trimmed.startsWith("-")) {
      break
    }
    const itemText = trimmed.slice(1).trimStart()
    state.index += 1
    let item
    if (!itemText.trim()) {
      const nextIndent = nextYamlContentIndent(lines, state.index)
      item = nextIndent > lineIndent ? parseYamlBlock(lines, state, nextIndent) : null
    } else {
      const match = itemText.match(/^([^:]+):(.*)$/)
      if (match) {
        item = {}
        item[yamlKey(match[1])] = readYamlValue(match[2].trim(), lines, state, lineIndent)
        const nextIndent = nextYamlContentIndent(lines, state.index)
        if (nextIndent > lineIndent) {
          Object.assign(item, parseYamlMap(lines, state, nextIndent))
        }
      } else {
        item = parseYamlScalar(itemText)
      }
    }
    list.push(item)
  }
  return list
}

function readYamlValue(rest, lines, state, parentIndent) {
  if (!rest.trim()) {
    const nextIndent = nextYamlContentIndent(lines, state.index)
    return nextIndent > parentIndent ? parseYamlBlock(lines, state, nextIndent) : null
  }
  if (rest === "|" || rest === ">") {
    return readYamlBlockScalar(lines, state, parentIndent, rest)
  }
  return parseYamlScalar(rest)
}

function readYamlBlockScalar(lines, state, parentIndent, style) {
  const scalarLines = []
  const stripIndent = parentIndent + 2
  while (state.index < lines.length) {
    const line = lines[state.index]
    if (!line.trim()) {
      scalarLines.push("")
      state.index += 1
      continue
    }
    const lineIndent = yamlIndent(line)
    if (lineIndent <= parentIndent) {
      break
    }
    const removeCount = Math.min(lineIndent < stripIndent ? lineIndent : stripIndent, line.length)
    scalarLines.push(line.slice(removeCount))
    state.index += 1
  }
  if (style === ">") {
    return scalarLines.map(line => line.trim()).join(" ")
  }
  return scalarLines.join("\n")
}

function yamlKey(value) {
  return value.trim().replace(/^['\"]|['\"]$/g, "")
}

function parseYamlScalar(value) {
  const trimmed = value.trim()
  if (trimmed === "null" || trimmed === "~") return null
  if (trimmed === "true") return true
  if (trimmed === "false") return false
  if ((trimmed.startsWith("\"") && trimmed.endsWith("\"")) || (trimmed.startsWith("'") && trimmed.endsWith("'"))) {
    return trimmed.slice(1, -1)
  }
  if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
    try {
      return JSON.parse(trimmed)
    } catch {
      // Fall through to string.
    }
  }
  if (/^-?\d+$/.test(trimmed)) {
    return Number.parseInt(trimmed, 10)
  }
  if (/^-?(?:\d+\.\d*|\d*\.\d+)(?:e[+-]?\d+)?$/i.test(trimmed)) {
    return Number.parseFloat(trimmed)
  }
  return trimmed
}

async function readUtf8File(filePath, missingPrefix) {
  try {
    return await fs.readFile(filePath, "utf8")
  } catch (error) {
    if (error && error.code === "ENOENT") {
      throw new ConfigClientError(`${missingPrefix}: ${filePath}`)
    }
    throw error
  }
}

function readStdin() {
  return new Promise((resolve, reject) => {
    let data = ""
    process.stdin.setEncoding("utf8")
    process.stdin.on("data", chunk => {
      data += chunk
    })
    process.stdin.on("end", () => resolve(data))
    process.stdin.on("error", reject)
  })
}

function stripUtf8Bom(text) {
  return text.replace(/^\uFEFF/, "")
}

function parseJsonObject(text, message) {
  let parsed
  try {
    parsed = JSON.parse(stripUtf8Bom(text))
  } catch (error) {
    throw new ConfigClientError(`${message}: ${error.message}`)
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new ConfigClientError(`${message}: expected a JSON object`)
  }
  return parsed
}

function parseJsonOrText(text) {
  try {
    return JSON.parse(text)
  } catch {
    return { text }
  }
}

function configErrorFromResponse(text, statusText, status) {
  const parsed = parseResponseBody(text)
  const message = responseErrorMessage(parsed, text, statusText)
  const explicitCode = parsed && typeof parsed === "object" && typeof parsed.code === "string"
    ? parsed.code
    : null
  const code = explicitCode || authErrorCode(status, message, parsed)
  return new ConfigClientError(message, { status, code })
}

function parseResponseBody(text) {
  if (!text.trim()) {
    return null
  }
  try {
    return JSON.parse(text)
  } catch {
    return null
  }
}

function responseErrorMessage(parsed, text, statusText) {
  if (!text.trim()) {
    return statusText || "Runtime request failed"
  }
  if (parsed && typeof parsed === "object") {
    if (typeof parsed.detail === "string") {
      return parsed.detail
    }
    if (typeof parsed.error === "string") {
      return parsed.error
    }
    return JSON.stringify(parsed)
  }
  if (parsed !== null) {
    return JSON.stringify(parsed)
  }
  return text.trim()
}

function authErrorCode(status, message, parsed) {
  if (status !== 401 && status !== 403) {
    return null
  }
  const text = `${message} ${JSON.stringify(parsed || {})}`.toLowerCase()
  if (text.includes("expired") || text.includes("过期")) {
    return "token_expired"
  }
  if (status === 401) {
    return "auth_required"
  }
  return "permission_denied"
}

function writeJson(value, stream) {
  stream.write(`${JSON.stringify(value, null, 2)}\n`)
}

process.exitCode = await main(process.argv.slice(2))
