#!/usr/bin/env bun

import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";

const workflowLabels = new Set(["ubuntu-26.04", "ubuntu-26.04-arm", "ubuntu-26.04-scale-set"]);
const hostedLabels = new Set(["ubuntu-26.04", "ubuntu-26.04-arm"]);
const publishLabels = new Set(["ubuntu-26.04-scale-set"]);
const velnorRunnerPrefix =
  "${{ (!startsWith(github.event_name, 'pull_request') || " +
  "github.event.pull_request.head.repo.full_name == github.repository) && ";

type Diagnostic = { line: number; message: string };

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isWorkflowRunner(value: unknown): boolean {
  if (typeof value !== "string") return false;
  if (workflowLabels.has(value)) return true;
  if (!value.startsWith(velnorRunnerPrefix)) return false;
  const branches = /^'([^']+)' \|\| '([^']+)' \}\}$/.exec(value.slice(velnorRunnerPrefix.length));
  const primary = branches?.[1];
  const fork = branches?.[2];
  return primary !== undefined && fork !== undefined && workflowLabels.has(primary) && hostedLabels.has(fork);
}

function staticRunnerMatrix(runner: unknown, strategy: unknown): readonly unknown[] | undefined {
  if (typeof runner !== "string" || !isRecord(strategy) || !isRecord(strategy.matrix)) return;
  const key = /^\$\{\{\s*matrix\.([a-zA-Z_][a-zA-Z0-9_-]*)\s*\}\}$/.exec(runner)?.[1];
  if (key === undefined || key === "include" || key === "exclude") return;
  const axes = Object.keys(strategy.matrix);
  if (axes.length !== 1 || axes[0] !== key) return;
  const labels: unknown = strategy.matrix[key];
  return Array.isArray(labels) ? labels : undefined;
}

function mappingKeyLine(lines: readonly string[], parent: number, key: string): number {
  const header = lines[parent];
  const parentIndent = header === undefined ? -1 : header.length - header.trimStart().length;
  const spellings = [key, `"${key}"`, `'${key}'`];
  let keyIndent: number | undefined;
  for (const [index, line] of lines.slice(parent + 1).entries()) {
    const content = line.trimStart();
    if (content.length === 0 || content.startsWith("#") || /^(?:---|\.\.\.)(?:\s|$)/.test(content)) continue;
    const indent = line.length - content.length;
    if (indent <= parentIndent) break;
    keyIndent ??= indent;
    const separator = content.indexOf(":");
    if (indent === keyIndent && separator >= 0 && spellings.includes(content.slice(0, separator).trimEnd())) {
      return parent + index + 1;
    }
  }
  return -1;
}

function workflowRunnerLine(lines: readonly string[], job: string): number {
  const jobsLine = mappingKeyLine(lines, -1, "jobs");
  if (jobsLine < 0) return 1;
  const jobLine = mappingKeyLine(lines, jobsLine, job);
  if (jobLine < 0) return jobsLine + 1;
  const runnerLine = mappingKeyLine(lines, jobLine, "runs-on");
  return (runnerLine < 0 ? jobLine : runnerLine) + 1;
}

function checkWorkflow(source: string): Diagnostic[] {
  const document: unknown = Bun.YAML.parse(source);
  if (!isRecord(document) || !isRecord(document.jobs)) {
    return [{ line: 1, message: "expected a mapping of workflow jobs" }];
  }
  const lines = source.split(/\r?\n/);
  const diagnostics: Diagnostic[] = [];
  for (const [job, definition] of Object.entries(document.jobs)) {
    if (!isRecord(definition) || !Object.hasOwn(definition, "runs-on")) continue;
    const value = definition["runs-on"];
    const matrix = staticRunnerMatrix(value, definition.strategy);
    const runners: readonly unknown[] = matrix ?? (Array.isArray(value) ? value : [value]);
    const line = workflowRunnerLine(lines, job);
    if (runners.length === 0) diagnostics.push({ line, message: `${job} has no runner labels` });
    for (const label of runners) {
      const allowed =
        matrix === undefined ? isWorkflowRunner(label) : typeof label === "string" && workflowLabels.has(label);
      if (!allowed) {
        diagnostics.push({ line, message: `${job} has unsupported runs-on label ${JSON.stringify(label)}` });
      }
    }
  }
  return diagnostics;
}

function checkToml(source: string): Diagnostic[] {
  const config: unknown = Bun.TOML.parse(source);
  if (!isRecord(config)) return [{ line: 1, message: "expected a runner configuration table" }];
  const lines = source.split(/\r?\n/);
  const diagnostics: Diagnostic[] = [];
  const validate = (key: string, value: unknown, allowed: ReadonlySet<string>, start: number) => {
    if (value === undefined || (typeof value === "string" && allowed.has(value))) return;
    const assignment = new RegExp(`^\\s*(?:${key}|"${key}"|'${key}')\\s*=`);
    const index = lines.findIndex((line, i) => i >= start && assignment.test(line));
    diagnostics.push({
      line: index < 0 ? start + 1 : index + 1,
      message: `unsupported ${key} value ${JSON.stringify(value)}`,
    });
  };

  validate("runner", config.runner, workflowLabels, 0);
  validate("fork_runner", config.fork_runner, hostedLabels, 0);
  validate("publish_runner", config.publish_runner, publishLabels, 0);
  if (Array.isArray(config.image)) {
    const imageStarts = lines.flatMap((line, index) =>
      /^\s*\[\[\s*image\s*\]\]/.test(line) ? [index] : [],
    );
    for (const [index, image] of config.image.entries()) {
      if (isRecord(image)) {
        validate("publish_runner", image.publish_runner, publishLabels, imageStarts[index] ?? 0);
      }
    }
  }
  return diagnostics;
}

async function main(): Promise<number> {
  let failed = false;
  const workflowDirectory = join(".github", "workflows");
  const files = (await readdir(workflowDirectory))
    .filter((name) => /\.ya?ml$/.test(name))
    .sort();
  const toml = join(".velnor", "rust-ci.toml");
  const inputs = [...files.map((name) => join(workflowDirectory, name)), toml];
  for (const file of inputs) {
    try {
      const source = await readFile(file, "utf8");
      const diagnostics = file === toml ? checkToml(source) : checkWorkflow(source);
      for (const { line, message } of diagnostics) console.error(`${file}:${line}: ${message}`);
      failed ||= diagnostics.length > 0;
    } catch (error) {
      if (file === toml && error instanceof Error && "code" in error && error.code === "ENOENT") {
        continue;
      }
      console.error(`${file}:1: ${error instanceof Error ? error.message : String(error)}`);
      failed = true;
    }
  }
  if (failed) return 1;
  console.log("runner labels are permitted");
  return 0;
}

if (import.meta.main) process.exitCode = await main();
