import { afterEach, describe, expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

// The exit contract of `bun scripts/check-etl-pin.ts` (10 T4.5): exit 0 on a pinned tree, exit 1 when
// a Cargo.toml names a branch, with the offending file in the message. The script's own --self-test
// checks inline fixtures; these tests run the command a person or CI runs, on a tree of files.

const temporaryRoots: string[] = [];
const script = join(import.meta.dir, "check-etl-pin.ts");
const repoRoot = join(import.meta.dir, "..");
const GOOD_REV = "c22ffc4ce2189c8d089e901baad1f79930bc620f";

afterEach(async () => {
  await Promise.all(temporaryRoots.splice(0).map((path) => rm(path, { recursive: true, force: true })));
});

async function tree(files: Record<string, string>): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "etl-pin-"));
  temporaryRoots.push(root);
  for (const [path, contents] of Object.entries(files)) {
    const destination = join(root, path);
    await mkdir(dirname(destination), { recursive: true });
    await writeFile(destination, contents);
  }
  return root;
}

function run(cwd: string, ...args: string[]) {
  return spawnSync(process.execPath, [script, ...args], { encoding: "utf8", cwd });
}

const etl = (pin: string) => `[workspace.dependencies]\netl = { git = "https://github.com/supabase/etl", ${pin} }\n`;

describe("etl pin check", () => {
  test("this repository is pinned: exit 0, and --print-rev prints the pin of Cargo.toml", () => {
    expect(run(repoRoot).status).toBe(0);
    const printed = run(repoRoot, "--print-rev");
    expect(printed.status).toBe(0);
    expect(printed.stdout.trim()).toMatch(/^[0-9a-f]{40}$/);
  });

  test("a tree pinned by a full rev passes and the rev is printed", async () => {
    const root = await tree({ "Cargo.toml": etl(`rev = "${GOOD_REV}"`) });
    expect(run(root).status).toBe(0);
    expect(run(root, "--print-rev").stdout.trim()).toBe(GOOD_REV);
  });

  test.each([
    ['branch = "main"', "uses `branch`"],
    ['tag = "v1.0.0"', "uses `tag`"],
    ["", "has no `rev`"],
    ['rev = "c22ffc4"', "is not 40 lowercase hex characters"],
  ])("a Cargo.toml that names %p exits 1 and says why", async (pin, problem) => {
    const root = await tree({ "Cargo.toml": etl(`rev = "${GOOD_REV}"`), "crates/a/Cargo.toml": etl(pin) });
    const result = run(root);
    expect(result.status).toBe(1);
    expect(result.stderr).toContain("crates/a/Cargo.toml");
    expect(result.stderr).toContain(problem);
    expect(run(root, "--print-rev").status).toBe(1);
  });

  test("a tree with no supabase/etl dependency exits 1", async () => {
    const root = await tree({ "Cargo.toml": '[workspace.dependencies]\nserde = "1"\n' });
    const result = run(root);
    expect(result.status).toBe(1);
    expect(result.stderr).toContain("no github.com/supabase/etl git dependency");
  });

  test("a Cargo.toml under target/ is not read", async () => {
    const root = await tree({
      "Cargo.toml": etl(`rev = "${GOOD_REV}"`),
      "target/debug/build/x/Cargo.toml": etl('branch = "main"'),
    });
    expect(run(root).status).toBe(0);
  });

  test("a Cargo.toml that does not parse exits 1 and names the file", async () => {
    const root = await tree({ "Cargo.toml": etl(`rev = "${GOOD_REV}"`), "b/Cargo.toml": "[workspace\n" });
    const result = run(root);
    expect(result.status).toBe(1);
    expect(result.stderr).toContain("b/Cargo.toml: cannot parse TOML");
  });
});
