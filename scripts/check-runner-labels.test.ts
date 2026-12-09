import { afterEach, describe, expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

const temporaryRoots: string[] = [];
const script = join(import.meta.dir, "check-runner-labels.ts");

afterEach(async () => {
  await Promise.all(temporaryRoots.splice(0).map((path) => rm(path, { recursive: true, force: true })));
});

async function fixture(files: Record<string, string>): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "runner-labels-"));
  temporaryRoots.push(root);
  await mkdir(join(root, ".github", "workflows"), { recursive: true });
  for (const [path, contents] of Object.entries(files)) {
    const destination = join(root, path);
    await mkdir(dirname(destination), { recursive: true });
    await writeFile(destination, contents);
  }
  return root;
}

function run(root: string) {
  return spawnSync(process.execPath, [script], { encoding: "utf8", cwd: root });
}

describe("runner label policy", () => {
  test.each(["ubuntu-24.04", "ubuntu-latest"])("rejects workflow label %s with source location", async (label) => {
    const root = await fixture({ ".github/workflows/ci.yml": `jobs:\n  check:\n    runs-on: ${label}\n` });
    const result = run(root);
    expect(result.status).toBe(1);
    expect(result.stderr).toContain(".github/workflows/ci.yml:3:");
  });

  test("rejects unsupported expressions instead of guessing", async () => {
    const root = await fixture({ ".github/workflows/ci.yml": "jobs:\n  check:\n    runs-on: ${{ matrix.runner }}\n" });
    const result = run(root);
    expect(result.status).toBe(1);
    expect(result.stderr).toContain("unsupported runs-on label");
  });

  test.each([
    ["os: [ubuntu-26.04, ubuntu-26.04-arm]", 0],
    ["os: [ubuntu-26.04, ubuntu-latest]", 1],
    ["os: []", 1],
    ["os: ${{ inputs.runners }}", 1],
    ["os: [ubuntu-26.04]\n        include: [{os: ubuntu-latest}]", 1],
  ] as const)("checks a runner matrix with %s", async (matrix, status) => {
    const root = await fixture({
      ".github/workflows/ci.yml": [
        "jobs:",
        "  check:",
        "    strategy:",
        "      matrix:",
        `        ${matrix}`,
        "    runs-on: ${{ matrix.os }}",
      ].join("\n"),
    });
    expect(run(root).status).toBe(status);
  });

  test.each([
    ["ubuntu-26.04", 0],
    ["ubuntu-26.04-arm", 0],
    ["ubuntu-latest", 1],
    ["ubuntu-26.04-scale-set", 1],
  ] as const)("checks the generated Velnor fork runner %s", async (label, status) => {
    const expression = [
      "${{ (!startsWith(github.event_name, 'pull_request') ||",
      "github.event.pull_request.head.repo.full_name == github.repository) &&",
      `'ubuntu-26.04-scale-set' || '${label}' }}`,
    ].join(" ");
    const root = await fixture({
      ".github/workflows/ci.yml": `jobs:\n  check:\n    runs-on: ${JSON.stringify(expression)}\n`,
    });
    expect(run(root).status).toBe(status);
  });

  test("reports the runner line of the rejected job", async () => {
    const root = await fixture({
      ".github/workflows/ci.yml": [
        "jobs:",
        "  first:",
        "    runs-on: ubuntu-26.04",
        "  second:",
        "    runs-on: ubuntu-latest",
      ].join("\n"),
    });
    const result = run(root);
    expect(result.status).toBe(1);
    expect(result.stderr).toContain(".github/workflows/ci.yml:5: second");
  });

  test("locates the runner within a job that shares an event name", async () => {
    const root = await fixture({
      ".github/workflows/ci.yml": [
        "on:",
        "  push:",
        "    branches: [main]",
        "jobs:",
        "  push:",
        "    env:",
        "      runs-on: metadata",
        "    'runs-on': ubuntu-latest",
      ].join("\n"),
    });
    const result = run(root);
    expect(result.status).toBe(1);
    expect(result.stderr).toContain(".github/workflows/ci.yml:8: push");
  });

  test("checks workflows with a .yaml extension", async () => {
    const root = await fixture({
      ".github/workflows/ci.yaml": "jobs:\n  check:\n    runs-on: ubuntu-latest\n",
    });
    const result = run(root);
    expect(result.status).toBe(1);
    expect(result.stderr).toContain(".github/workflows/ci.yaml:3:");
  });

  test("rejects an unapproved fork runner in TOML", async () => {
    const root = await fixture({
      ".github/workflows/ci.yml": "jobs:\n  check:\n    runs-on: ubuntu-26.04\n",
      ".velnor/rust-ci.toml": 'runner = "ubuntu-26.04-scale-set"\nfork_runner = "ubuntu-latest"\n',
    });
    const result = run(root);
    expect(result.status).toBe(1);
    expect(result.stderr).toContain(".velnor/rust-ci.toml:2:");
  });

  test("accepts scale-set primary and hosted fork runners", async () => {
    const root = await fixture({
      ".github/workflows/ci.yml": "jobs:\n  check:\n    runs-on: [ubuntu-26.04-scale-set, ubuntu-26.04]\n",
      ".velnor/rust-ci.toml": 'runner = "ubuntu-26.04-scale-set"\nfork_runner = "ubuntu-26.04"\npublish_runner = "ubuntu-26.04-scale-set"\n',
    });
    expect(run(root).status).toBe(0);
  });

  test("flags unrecognized runner block syntax", async () => {
    const root = await fixture({ ".github/workflows/ci.yml": "jobs:\n  check:\n    runs-on:\n      custom: ubuntu-26.04\n" });
    const result = run(root);
    expect(result.status).toBe(1);
    expect(result.stderr).toContain("unsupported runs-on label");
  });

  test.each([
    "runs-on: [ubuntu-26.04, ubuntu-latest]",
    "runs-on:\n      - ubuntu-latest",
    "runs-on: { label: ubuntu-26.04 }",
    "runs-on:\n      - ${{ matrix.runner }}",
  ])("rejects unsupported YAML job form: %s", async (runner) => {
    const root = await fixture({ ".github/workflows/ci.yml": `jobs:\n  check:\n    ${runner.replaceAll("\n", "\n    ")}\n    steps:\n      - run: |\n          echo runs-on: ubuntu-latest\n` });
    expect(run(root).status).toBe(1);
  });

  test.each(["ubuntu-26.04", "ubuntu-26.04-arm", "ubuntu-latest"])("rejects hosted publish runner %s", async (label) => {
    const root = await fixture({
      ".velnor/rust-ci.toml": `runner = "ubuntu-26.04-scale-set"\nfork_runner = "ubuntu-26.04"\npublish_runner = "${label}"\n`,
    });
    expect(run(root).status).toBe(1);
  });

  test("checks runner labels inside image array tables", async () => {
    const root = await fixture({
      ".velnor/rust-ci.toml": 'runner = "ubuntu-26.04-scale-set"\nfork_runner = "ubuntu-26.04"\n[[image]]\nname = "publish"\npublish_runner = "ubuntu-latest"\n',
    });
    const result = run(root);
    expect(result.status).toBe(1);
    expect(result.stderr).toContain(".velnor/rust-ci.toml:5:");
  });

  test("ignores nested TOML keys with runner-like names", async () => {
    const root = await fixture({
      ".velnor/rust-ci.toml": 'runner = "ubuntu-26.04-scale-set"\nfork_runner = "ubuntu-26.04"\n[other]\nrunner = "ubuntu-latest"\n',
    });
    expect(run(root).status).toBe(0);
  });
});
