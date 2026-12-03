// A permanent audit of the PostgreSQL code: inside a transaction, nothing is awaited but work on
// the transaction's own client. A transaction holds a connection and its locks until it ends;
// awaiting anything else there (a timer, a webhook, an event, another store, the pool) holds them
// for as long as that takes, and awaiting the pool can deadlock on the connection the transaction
// itself holds. (At run time, Db.transaction also refuses a query on the pool from inside a
// transaction; this catches the rest, before anything runs.)
//
// The audit reads the source with the TypeScript compiler. For every `transaction(fn)` call, each
// `await` in `fn` must be: a query on the client (`tx.query`, `tx.exec`), a helper called with the
// client (whose own body is then audited the same way), or `Promise.all` of those. Calls to
// timers, event emitters, `fetch`, loggers or `this.db` anywhere in it are findings too. The only
// exceptions are listed below, each with its reason, and each must still be needed.
import { readFileSync } from "node:fs";
import ts from "typescript";
import { describe, expect, it } from "vitest";

const FILES = ["src/storage/postgres/postgres-store.ts", "src/storage/transfer.ts"];

const EXCEPTIONS = [
  {
    file: "src/storage/transfer.ts",
    text: "it.next()",
    reason:
      "The import is one transaction that reads the export file as it goes (streaming, so memory stays flat). It runs in a process of its own, turns the idle-in-transaction backstop off for itself, and holds its table locks on purpose.",
  },
];

interface Finding {
  file: string;
  line: number;
  text: string;
  why: string;
}

const FORBIDDEN_CALL = /^(setTimeout|setInterval|setImmediate|fetch|sleep)$|\.emit$|^this\.db\.|^this\.conveyor\b|logger\.|console\./;

export function audit(file: string, source: string): Finding[] {
  const sf = ts.createSourceFile(file, source, ts.ScriptTarget.Latest, true);
  const findings: Finding[] = [];
  const line = (n: ts.Node) => sf.getLineAndCharacterOfPosition(n.getStart(sf)).line + 1;
  type Fn = ts.FunctionLikeDeclaration;
  // Functions by name: class methods, function declarations, and `const f = (...) => ...`.
  const functions = new Map<string, Fn>();
  (function collect(n: ts.Node) {
    if ((ts.isMethodDeclaration(n) || ts.isFunctionDeclaration(n)) && n.name && n.body) {
      functions.set(n.name.getText(sf), n);
      // The event log's helper (PgEventLog) shares the file with the stores, and its methods share names with theirs.
      if (ts.isClassDeclaration(n.parent) && n.parent.name?.text === "PgEventLog") functions.set(`PgEventLog.${n.name.getText(sf)}`, n);
    }
    if (ts.isVariableDeclaration(n) && ts.isIdentifier(n.name) && n.initializer && (ts.isArrowFunction(n.initializer) || ts.isFunctionExpression(n.initializer))) {
      functions.set(n.name.text, n.initializer);
    }
    ts.forEachChild(n, collect);
  })(sf);

  const audited = new Set<string>();
  /** Audit a function body in which `clients` name the transaction's client. */
  function auditBody(body: ts.Node, clients: Set<string>, context: string): void {
    (function walk(n: ts.Node) {
      if (ts.isAwaitExpression(n) && !isClientWork(n.expression, clients)) {
        findings.push({ file, line: line(n), text: n.expression.getText(sf).slice(0, 100), why: `awaits something other than the transaction's client (${context})` });
      }
      if (ts.isCallExpression(n) && FORBIDDEN_CALL.test(n.expression.getText(sf))) {
        findings.push({ file, line: line(n), text: n.getText(sf).slice(0, 100), why: `calls ${n.expression.getText(sf)} inside a transaction (${context})` });
      }
      ts.forEachChild(n, walk);
    })(body);
  }

  const unwrap = (e: ts.Expression): ts.Expression => {
    for (;;) {
      if (ts.isParenthesizedExpression(e) || ts.isAwaitExpression(e)) e = e.expression;
      else if (ts.isCallExpression(e) && ts.isPropertyAccessExpression(e.expression) && ["then", "catch", "finally"].includes(e.expression.name.text)) e = e.expression.expression;
      else return e;
    }
  };

  /** Whether awaiting `expr` only waits on the client (auditing helpers it calls with the client). */
  function isClientWork(expr: ts.Expression, clients: Set<string>): boolean {
    const e = unwrap(expr);
    if (!ts.isCallExpression(e)) return false;
    const callee = e.expression.getText(sf);
    const [object, method] = callee.split(".");
    if (ts.isPropertyAccessExpression(e.expression) && clients.has(object!) && (method === "query" || method === "exec")) return true;
    if (callee === "Promise.all" || callee === "Promise.allSettled") {
      let ok = true;
      (function each(n: ts.Node) {
        if (ts.isCallExpression(n) && n !== e && !["map", "filter", "flat"].includes((n.expression as ts.PropertyAccessExpression).name?.text ?? "")) {
          if (!isClientWork(n, clients)) ok = false;
          return;
        }
        ts.forEachChild(n, each);
      })(e.arguments[0]!);
      return ok;
    }
    // A helper of this store (`this.helper(tx)`), or of one of its tenant views
    // (`this.view(tenant).helper(tx)`: PostgresTenantStore, in the same file).
    // Or of the event log it shares (`this.log.recordEvents(tx, ...)`: PgEventLog).
    const viaView = /^this\.view\([^()]*\)\.(\w+)$/.exec(callee);
    const viaLog = /^this\.log\.(\w+)$/.exec(callee);
    const name = viaLog ? `PgEventLog.${viaLog[1]}` : viaView ? viaView[1]! : callee.startsWith("this.") ? callee.slice(5) : callee;
    const fn = functions.get(name);
    if (!fn) return false;
    // The client passed on: which of the helper's parameters receive it.
    const inner = new Set<string>();
    e.arguments.forEach((arg, i) => {
      if (ts.isIdentifier(arg) && clients.has(arg.text)) {
        const p = fn.parameters[i];
        if (p && ts.isIdentifier(p.name)) inner.add(p.name.text);
      }
    });
    // A closure declared with no parameters (flush, say) sees the same client.
    if (fn.parameters.length === 0) for (const c of clients) inner.add(c);
    if (inner.size === 0) return false;
    const key = `${name}(${[...inner].join(",")})`;
    if (!audited.has(key)) {
      audited.add(key);
      auditBody(fn.body!, inner, `in ${name}`);
    }
    return true;
  }

  let transactions = 0;
  (function find(n: ts.Node) {
    if (ts.isCallExpression(n) && n.expression.getText(sf).endsWith(".transaction") && n.arguments[0]) {
      let fn: ts.Node = n.arguments[0];
      if (ts.isIdentifier(fn)) fn = functions.get(fn.text) ?? fn;
      if (ts.isArrowFunction(fn) || ts.isFunctionExpression(fn)) {
        transactions++;
        const client = fn.parameters[0]?.name;
        const clients = new Set(client && ts.isIdentifier(client) ? [client.text] : []);
        const where = `transaction at line ${line(n)}`;
        if (ts.isBlock(fn.body) || !ts.isCallExpression(unwrap(fn.body))) auditBody(fn.body, clients, where);
        else if (!isClientWork(fn.body, clients)) findings.push({ file, line: line(fn.body), text: fn.body.getText(sf).slice(0, 100), why: `returns something other than the client's work (${where})` });
      }
    }
    ts.forEachChild(n, find);
  })(sf);
  if (transactions === 0) findings.push({ file, line: 1, text: "", why: "no transactions found: the audit is not looking at the right code" });
  return findings;
}

describe("transaction audit", () => {
  it("finds nothing awaited in a transaction but the transaction's own client, except the listed exceptions", () => {
    const findings = FILES.flatMap((f) => audit(f, readFileSync(f, "utf8")));
    const excepted = (x: Finding) => EXCEPTIONS.some((e) => e.file === x.file && x.text.startsWith(e.text));
    expect(findings.filter((x) => !excepted(x))).toEqual([]);
    // Every exception is still needed (one that no longer matches anything must be removed).
    for (const e of EXCEPTIONS) expect(findings.some((x) => x.file === e.file && x.text.startsWith(e.text)), e.text).toBe(true);
  });

  it("audits every transaction in the store (so that a new one can't slip past)", () => {
    const source = readFileSync(FILES[0]!, "utf8");
    const calls = source.match(/\.transaction\(/g)!.length;
    expect(calls).toBeGreaterThanOrEqual(17);
    // Each is an inline function the audit reads (none is passed in from elsewhere).
    expect(audit(FILES[0]!, source)).toEqual([]);
  });

  // The audit itself must catch what it is for.
  it("catches timers, other stores, the pool, webhooks and events inside a transaction", () => {
    const bad = `
      class S {
        async a() { return this.db.transaction(async (tx) => { await tx.query("x"); await new Promise((r) => setTimeout(r, 10)); }); }
        async b() { return this.db.transaction(async (tx) => { await other.getJob("id"); }); }
        async c() { return this.db.transaction(async (tx) => { await this.db.query("x"); }); }
        async d() { return this.db.transaction(async (tx) => { await this.helper(tx); }); }
        async helper(q) { await q.query("y"); await fetch("https://example.test"); }
        async e() { return this.db.transaction(async (tx) => { this.events.emit("job.completed"); await tx.query("z"); }); }
        async f() { return this.db.transaction(async (tx) => { await Promise.all([tx.query("a"), sleep(5)]); }); }
        async ok() { return this.db.transaction(async (tx) => { await tx.query("a"); await this.helper2(tx); return (await tx.query("b")).rows; }); }
        async helper2(q) { await q.exec("c"); }
      }`;
    const found = audit("synthetic.ts", bad).map((f) => f.text);
    expect(found).toEqual(
      expect.arrayContaining([
        "new Promise((r) => setTimeout(r, 10))",
        "setTimeout(r, 10)",
        'other.getJob("id")',
        'this.db.query("x")',
        'fetch("https://example.test")',
        'this.events.emit("job.completed")',
        'Promise.all([tx.query("a"), sleep(5)])',
      ]),
    );
    expect(audit("synthetic.ts", bad).some((f) => f.why.includes("ok"))).toBe(false);
    expect(audit("synthetic.ts", bad).filter((f) => /helper2|"a"\); await this.helper2/.test(f.text))).toEqual([]);
  });
});
