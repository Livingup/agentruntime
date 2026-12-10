#!/usr/bin/env node
import fs from "node:fs/promises"
import path from "node:path"
import process from "node:process"
import { fileURLToPath } from "node:url"

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const DEFAULT_SOURCE_DIR = path.resolve(__dirname, "..", "resources", "skills")

class InstallerError extends Error {
  constructor(message, { exitCode = 1 } = {}) {
    super(message)
    this.name = "InstallerError"
    this.exitCode = exitCode
  }
}

async function main(argv) {
  try {
    const args = parseArgs(argv)
    const result = await execute(args)
    process.stdout.write(`${JSON.stringify(result, null, 2)}\n`)
    return 0
  } catch (error) {
    if (error instanceof InstallerError) {
      if (error.exitCode === 0) {
        process.stdout.write(`${error.message}\n`)
        return 0
      }
      process.stderr.write(`${JSON.stringify({ error: error.message }, null, 2)}\n`)
      return error.exitCode
    }
    const message = error instanceof Error ? error.message : String(error)
    process.stderr.write(`${JSON.stringify({ error: message }, null, 2)}\n`)
    return 1
  }
}

function parseArgs(argv) {
  const options = {
    targetDir: null,
    only: null,
    overwrite: false,
    list: false,
  }
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index]
    switch (arg) {
      case "--target-dir":
        options.targetDir = requireValue(argv, ++index, arg)
        break
      case "--only":
        options.only = requireValue(argv, ++index, arg)
          .split(",")
          .map((item) => item.trim())
          .filter(Boolean)
        break
      case "--overwrite":
        options.overwrite = true
        break
      case "--list":
        options.list = true
        break
      case "--help":
      case "-h":
        throw new InstallerError(helpText(), { exitCode: 0 })
      default:
        throw new InstallerError(`Unknown option: ${arg}`)
    }
  }
  if (!options.list && !options.targetDir) {
    throw new InstallerError("--target-dir is required unless --list is specified.")
  }
  return options
}

function requireValue(argv, index, flag) {
  const value = argv[index]
  if (!value || value.startsWith("--")) {
    throw new InstallerError(`${flag} requires a value.`)
  }
  return value
}

function helpText() {
  return [
    "Usage: node scripts/install-bundled-skills.mjs [--target-dir <skills_dir>] [--only <id1,id2>] [--overwrite] [--list]",
    "Installs the skill packages bundled inside spread-ai-onboarding-guide/resources/skills into the configured Spread AI skills directory.",
  ].join("\n")
}

async function discoverBundledSkills(sourceDir) {
  let entries
  try {
    entries = await fs.readdir(sourceDir, { withFileTypes: true })
  } catch (error) {
    if (error && error.code === "ENOENT") {
      throw new InstallerError(`Bundled skills directory not found: ${sourceDir}`)
    }
    throw error
  }
  const skillIds = []
  for (const entry of entries) {
    if (!entry.isDirectory()) {
      continue
    }
    const skillMd = path.join(sourceDir, entry.name, "SKILL.md")
    try {
      const stat = await fs.stat(skillMd)
      if (stat.isFile()) {
        skillIds.push(entry.name)
      }
    } catch {
      // Ignore directories without SKILL.md.
    }
  }
  skillIds.sort((a, b) => a.localeCompare(b, "en"))
  return skillIds
}

async function pathExists(targetPath) {
  try {
    await fs.lstat(targetPath)
    return true
  } catch (error) {
    if (error && error.code === "ENOENT") {
      return false
    }
    throw error
  }
}

async function execute(args) {
  const sourceDir = DEFAULT_SOURCE_DIR
  const available = await discoverBundledSkills(sourceDir)

  if (args.list) {
    return {
      source_dir: sourceDir,
      skills: available,
      total: available.length,
    }
  }

  let selected = available
  if (args.only && args.only.length > 0) {
    const availableSet = new Set(available)
    const unknown = args.only.filter((skillId) => !availableSet.has(skillId))
    if (unknown.length > 0) {
      throw new InstallerError(`Unknown bundled skill IDs: ${unknown.join(", ")}`)
    }
    const seen = new Set()
    selected = []
    for (const skillId of args.only) {
      if (!seen.has(skillId)) {
        seen.add(skillId)
        selected.push(skillId)
      }
    }
  }

  const targetDir = path.resolve(args.targetDir)
  await fs.mkdir(targetDir, { recursive: true })

  const installed = []
  const overwritten = []
  const skippedExisting = []

  for (const skillId of selected) {
    const srcSkillDir = path.join(sourceDir, skillId)
    const dstSkillDir = path.join(targetDir, skillId)
    const exists = await pathExists(dstSkillDir)
    if (exists && !args.overwrite) {
      skippedExisting.push(skillId)
      continue
    }
    if (exists && args.overwrite) {
      await fs.rm(dstSkillDir, { recursive: true, force: true })
      await fs.cp(srcSkillDir, dstSkillDir, { recursive: true })
      overwritten.push(skillId)
      continue
    }
    await fs.cp(srcSkillDir, dstSkillDir, { recursive: true })
    installed.push(skillId)
  }

  return {
    target_dir: targetDir,
    source_dir: sourceDir,
    installed,
    overwritten,
    skipped_existing: skippedExisting,
    total: selected.length,
  }
}

process.exitCode = await main(process.argv.slice(2))
