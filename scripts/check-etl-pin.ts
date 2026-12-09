// Fails when a Cargo.toml names a supabase git dependency (supabase/etl and the supabase forks
// in [patch.crates-io]) without `rev = "<40 hex>"`. See docs/etl-pin.md.
//
//   bun scripts/check-etl-pin.ts              check every Cargo.toml in the repository
//   bun scripts/check-etl-pin.ts --self-test  run the check against inline fixtures
//   bun scripts/check-etl-pin.ts --print-rev  print the pinned supabase/etl rev
import { Glob } from "bun";

const SUPABASE_GIT = /^(?:https?:\/\/|ssh:\/\/git@|git@)github\.com[/:]supabase\/([^/]+?)(?:\.git)?\/?$/i;
const FULL_REV = /^[0-9a-f]{40}$/;

export interface SupabaseDep {
  readonly file: string;
  readonly path: string;
  readonly repo: string;
  readonly rev: string | undefined;
  readonly problem: string | undefined;
}

type Json = unknown;

function isRecord(v: Json): v is Record<string, Json> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function walk(node: Json, path: string, visit: (path: string, dep: Record<string, Json>) => void): void {
  if (Array.isArray(node)) {
    node.forEach((v, i) => walk(v, `${path}[${i}]`, visit));
    return;
  }
  if (!isRecord(node)) return;
  if (typeof node["git"] === "string") visit(path, node);
  for (const [k, v] of Object.entries(node)) walk(v, path === "" ? k : `${path}.${k}`, visit);
}

export function findSupabaseDeps(file: string, toml: string): SupabaseDep[] {
  const parsed: Json = Bun.TOML.parse(toml);
  const found: SupabaseDep[] = [];
  walk(parsed, "", (path, dep) => {
    const m = SUPABASE_GIT.exec(String(dep["git"]));
    if (m === null) return;
    const rev = typeof dep["rev"] === "string" ? dep["rev"] : undefined;
    let problem: string | undefined;
    if ("branch" in dep) problem = "uses `branch`";
    else if ("tag" in dep) problem = "uses `tag`";
    else if (rev === undefined) problem = "has no `rev`";
    else if (!FULL_REV.test(rev)) problem = `rev "${rev}" is not 40 lowercase hex characters`;
    found.push({ file, path, repo: m[1] ?? "", rev, problem });
  });
  return found;
}

export function checkFiles(files: ReadonlyMap<string, string>): { deps: SupabaseDep[]; errors: string[] } {
  const deps: SupabaseDep[] = [];
  const errors: string[] = [];
  for (const [file, text] of files) {
    try {
      deps.push(...findSupabaseDeps(file, text));
    } catch (e) {
      errors.push(`${file}: cannot parse TOML: ${e instanceof Error ? e.message : String(e)}`);
    }
  }
  if (!deps.some((d) => d.repo.toLowerCase() === "etl")) {
    errors.push("no github.com/supabase/etl git dependency found in any Cargo.toml");
  }
  for (const d of deps) {
    if (d.problem !== undefined) {
      errors.push(`${d.file}: [${d.path}] supabase/${d.repo} ${d.problem}; pin with rev = "<40 hex>" (docs/etl-pin.md)`);
    }
  }
  return { deps, errors };
}

async function readRepo(): Promise<Map<string, string>> {
  const files = new Map<string, string>();
  for await (const f of new Glob("**/Cargo.toml").scan({ cwd: ".", onlyFiles: true })) {
    if (f.startsWith("target/") || f.includes("/target/") || f.includes("node_modules/")) continue;
    files.set(f, await Bun.file(f).text());
  }
  return new Map([...files].sort(([a], [b]) => a.localeCompare(b)));
}

const GOOD_REV = "c22ffc4ce2189c8d089e901baad1f79930bc620f";

function selfTest(): number {
  const dep = (line: string) => `[workspace.dependencies]\n${line}\n`;
  const cases: { name: string; toml: string; wantOk: boolean }[] = [
    { name: "rev passes", toml: dep(`etl = { git = "https://github.com/supabase/etl", rev = "${GOOD_REV}" }`), wantOk: true },
    { name: "branch fails", toml: dep(`etl = { git = "https://github.com/supabase/etl", branch = "main" }`), wantOk: false },
    { name: "tag fails", toml: dep(`etl = { git = "https://github.com/supabase/etl", tag = "v1.0.0" }`), wantOk: false },
    { name: "no rev fails", toml: dep(`etl = { git = "https://github.com/supabase/etl" }`), wantOk: false },
    { name: "short rev fails", toml: dep(`etl = { git = "https://github.com/supabase/etl", rev = "c22ffc4" }`), wantOk: false },
    {
      name: "fork in patch without rev fails",
      toml: `${dep(`etl = { git = "https://github.com/supabase/etl", rev = "${GOOD_REV}" }`)}[patch.crates-io]\nsqlx-core = { git = "https://github.com/supabase/sqlx", branch = "x" }\n`,
      wantOk: false,
    },
    {
      name: "fork in patch with rev passes",
      toml: `${dep(`etl = { git = "https://github.com/supabase/etl", rev = "${GOOD_REV}" }`)}[patch.crates-io]\nsqlx-core = { git = "https://github.com/supabase/sqlx", rev = "${GOOD_REV}" }\n`,
      wantOk: true,
    },
    { name: "missing etl fails", toml: dep(`serde = "1"`), wantOk: false },
  ];
  let failed = 0;
  for (const c of cases) {
    const ok = checkFiles(new Map([["fixture/Cargo.toml", c.toml]])).errors.length === 0;
    const pass = ok === c.wantOk;
    if (!pass) failed++;
    console.log(`${pass ? "ok  " : "FAIL"} ${c.name} (exit would be ${ok ? 0 : 1})`);
  }
  return failed === 0 ? 0 : 1;
}

async function main(): Promise<number> {
  const args = process.argv.slice(2);
  if (args.includes("--self-test")) return selfTest();
  const { deps, errors } = checkFiles(await readRepo());
  if (args.includes("--print-rev")) {
    const rev = deps.find((d) => d.repo.toLowerCase() === "etl")?.rev;
    if (errors.length > 0 || rev === undefined) {
      errors.forEach((e) => console.error(e));
      return 1;
    }
    console.log(rev);
    return 0;
  }
  if (errors.length > 0) {
    errors.forEach((e) => console.error(`error: ${e}`));
    return 1;
  }
  for (const d of deps) console.log(`ok   ${d.file} [${d.path}] supabase/${d.repo} @ ${d.rev}`);
  return 0;
}

process.exit(await main());
