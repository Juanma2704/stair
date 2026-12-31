// SPDX-License-Identifier: Apache-2.0
/// <reference types="node" />
// D2's body rule (P19.3 PD4): one TypeScript program over `stair/` with the project's compiler
// options. Each free identifier of a body resolves through the checker; a `Param` used as a
// condition is refused, as are a statement built and not returned and a `fail` without a literal
// message (PD25, PD28); a builder call that no export binds warns. Lines come from the source.

import { existsSync } from "node:fs";
import { join } from "node:path";

import ts from "typescript";

import { type Loaded, type Problem, projectPath } from "./load.ts";

/** Modules whose imports a body may name: the builders and Kysely's `sql`. */
const BUILDER_MODULES = new Set(["stairlabs", "stairlabs/declare", "kysely"]);

/** Builders whose call makes a stair object. */
const BUILDERS = new Set(["table", "lakeTable", "retired", "query", "write", "materializedView", "pipeline", "every", "onChange"]);

/** Builders that take a `body`, in the last argument they are called with. */
const BODY_BUILDERS = new Set(["query", "write", "materializedView"]);

/** Binary operators whose operands may not be a `Param`. */
const CONDITION_OPERATORS = new Map<ts.SyntaxKind, string>([
  [ts.SyntaxKind.AmpersandAmpersandToken, "&&"],
  [ts.SyntaxKind.BarBarToken, "||"],
  [ts.SyntaxKind.QuestionQuestionToken, "??"],
  [ts.SyntaxKind.EqualsEqualsToken, "=="],
  [ts.SyntaxKind.EqualsEqualsEqualsToken, "==="],
  [ts.SyntaxKind.ExclamationEqualsToken, "!="],
  [ts.SyntaxKind.ExclamationEqualsEqualsToken, "!=="],
  [ts.SyntaxKind.LessThanToken, "<"],
  [ts.SyntaxKind.LessThanEqualsToken, "<="],
  [ts.SyntaxKind.GreaterThanToken, ">"],
  [ts.SyntaxKind.GreaterThanEqualsToken, ">="],
]);

const DEFAULT_OPTIONS: ts.CompilerOptions = {
  target: ts.ScriptTarget.ES2022,
  module: ts.ModuleKind.ESNext,
  moduleResolution: ts.ModuleResolutionKind.Bundler,
  strict: true,
  allowImportingTsExtensions: true,
  skipLibCheck: true,
};

/** The project's compiler options from its `tsconfig.json`, else a bundler's defaults, which
 * resolve extension-less imports as esbuild does; never emits. */
function compilerOptions(project: string): ts.CompilerOptions {
  const path = join(project, "tsconfig.json");
  if (!existsSync(path)) {
    return { ...DEFAULT_OPTIONS, noEmit: true };
  }
  const read = ts.readConfigFile(path, (file) => ts.sys.readFile(file));
  const parsed = ts.parseJsonConfigFileContent(read.config ?? {}, ts.sys, project);
  return { ...parsed.options, noEmit: true };
}

function unwrap(expression: ts.Expression): ts.Expression {
  let current = expression;
  while (ts.isParenthesizedExpression(current) || ts.isAsExpression(current) || ts.isSatisfiesExpression(current)) {
    current = current.expression;
  }
  return current;
}

/** A string, number, boolean or `null` literal, or an array or object built only of those. */
function isLiteral(expression: ts.Expression): boolean {
  const node = unwrap(expression);
  if (
    ts.isStringLiteral(node) ||
    ts.isNoSubstitutionTemplateLiteral(node) ||
    ts.isNumericLiteral(node) ||
    node.kind === ts.SyntaxKind.TrueKeyword ||
    node.kind === ts.SyntaxKind.FalseKeyword ||
    node.kind === ts.SyntaxKind.NullKeyword
  ) {
    return true;
  }
  if (ts.isPrefixUnaryExpression(node) && node.operator === ts.SyntaxKind.MinusToken) {
    return ts.isNumericLiteral(node.operand);
  }
  if (ts.isArrayLiteralExpression(node)) {
    return node.elements.every((element) => !ts.isSpreadElement(element) && isLiteral(element));
  }
  if (ts.isObjectLiteralExpression(node)) {
    return node.properties.every(
      (property) => ts.isPropertyAssignment(property) && !ts.isComputedPropertyName(property.name) && isLiteral(property.initializer),
    );
  }
  return false;
}

interface Context {
  readonly checker: ts.TypeChecker;
  readonly project: string;
  readonly problems: Problem[];
}

/** The module an imported identifier comes from, or `undefined` for a non-import. */
function importModule(symbol: ts.Symbol): string | undefined {
  let node: ts.Node | undefined = symbol.declarations?.[0];
  while (node !== undefined && !ts.isImportDeclaration(node)) {
    node = node.parent;
  }
  return node !== undefined && ts.isStringLiteral(node.moduleSpecifier) ? node.moduleSpecifier.text : undefined;
}

/** The builder a callee names (`query`, `r.query`), when it is imported from the builders. */
function builderName(context: Context, callee: ts.Expression): string | undefined {
  const name = ts.isIdentifier(callee) ? callee : ts.isPropertyAccessExpression(callee) ? callee.name : undefined;
  if (name === undefined || !BUILDERS.has(name.text)) {
    return undefined;
  }
  const root = ts.isPropertyAccessExpression(callee) ? callee.expression : callee;
  if (!ts.isIdentifier(root)) {
    return undefined;
  }
  const symbol = context.checker.getSymbolAtLocation(root);
  if (symbol === undefined || (symbol.flags & ts.SymbolFlags.Alias) === 0) {
    return undefined;
  }
  const module = importModule(symbol);
  return module === "stairlabs" || module === "stairlabs/declare" ? name.text : undefined;
}

/** The builder call at the root of a chain such as `table(...).dataset(...)`. */
function chainBuilder(context: Context, expression: ts.Expression): { call: ts.CallExpression; builder: string } | undefined {
  let node: ts.Expression = unwrap(expression);
  for (;;) {
    if (ts.isCallExpression(node)) {
      const builder = builderName(context, node.expression);
      if (builder !== undefined) {
        return { call: node, builder };
      }
      node = node.expression;
    } else if (ts.isPropertyAccessExpression(node)) {
      node = node.expression;
    } else {
      return undefined;
    }
  }
}

/** The calls of a chain, from the outermost in. */
function chainCalls(expression: ts.Expression): Set<ts.Node> {
  const calls = new Set<ts.Node>();
  let node: ts.Expression = unwrap(expression);
  while (ts.isCallExpression(node) || ts.isPropertyAccessExpression(node)) {
    calls.add(node);
    node = node.expression;
  }
  return calls;
}

function isStairDeclaration(context: Context, declaration: ts.Declaration | undefined): boolean {
  return (
    declaration !== undefined &&
    ts.isVariableDeclaration(declaration) &&
    declaration.initializer !== undefined &&
    chainBuilder(context, declaration.initializer) !== undefined
  );
}

function lineOf(node: ts.Node): number {
  const file = node.getSourceFile();
  return file.getLineAndCharacterOfPosition(node.getStart(file)).line + 1;
}

function report(context: Context, node: ts.Node, exportName: string, rule: string, level: Problem["level"] = "error"): void {
  context.problems.push({
    level,
    file: projectPath(context.project, node.getSourceFile().fileName),
    line: lineOf(node),
    export: exportName,
    rule,
  });
}

/** Whether `callee` is the builders' `fail`, renamed or namespaced imports included. */
function isFailCallee(context: Context, callee: ts.Expression): boolean {
  const root = ts.isPropertyAccessExpression(callee) ? callee.expression : callee;
  const symbol = ts.isIdentifier(root) ? context.checker.getSymbolAtLocation(root) : undefined;
  if (symbol === undefined || (symbol.flags & ts.SymbolFlags.Alias) === 0) {
    return false;
  }
  const module = importModule(symbol);
  if (module !== "stairlabs" && module !== "stairlabs/declare") {
    return false;
  }
  if (ts.isPropertyAccessExpression(callee)) {
    return callee.name.text === "fail";
  }
  const imported = symbol.declarations?.[0];
  return imported !== undefined && ts.isImportSpecifier(imported) && (imported.propertyName ?? imported.name).text === "fail";
}

/** A short form, a Kysely statement, a `fail` or a run-later, by its type. */
function isStatement(context: Context, expression: ts.Expression): boolean {
  const type = context.checker.getTypeAtLocation(unwrap(expression));
  const has = (name: string) => type.getProperty(name) !== undefined;
  return (has("compile") && has("toOperationNode")) || (has("op") && (has("table") || has("unless") || has("target")));
}

/** Every symbol the body's returned expressions name, through the variables they name. */
function returnedSymbols(context: Context, body: ts.Node): Set<ts.Symbol> {
  const named = new Set<ts.Symbol>();
  const follow = (node: ts.Node): void => {
    if (ts.isIdentifier(node)) {
      const symbol = ts.isShorthandPropertyAssignment(node.parent)
        ? context.checker.getShorthandAssignmentValueSymbol(node.parent)
        : context.checker.getSymbolAtLocation(node);
      if (symbol === undefined || named.has(symbol)) {
        return;
      }
      named.add(symbol);
      const declaration = symbol.valueDeclaration;
      if (declaration !== undefined && ts.isVariableDeclaration(declaration) && declaration.initializer !== undefined) {
        follow(declaration.initializer);
      }
      return;
    }
    ts.forEachChild(node, follow);
  };
  const returns = (node: ts.Node): void => {
    if (ts.isReturnStatement(node) && node.expression !== undefined) {
      follow(node.expression);
    }
    ts.forEachChild(node, returns);
  };
  if (ts.isArrowFunction(body) && !ts.isBlock(body.body)) {
    follow(body.body);
  }
  returns(body);
  return named;
}

/** A Kysely expression type: what a `Param` is. */
function isParam(context: Context, expression: ts.Expression): boolean {
  const type = context.checker.getTypeAtLocation(unwrap(expression));
  return type.getProperty("toOperationNode") !== undefined && type.getProperty("expressionType") !== undefined;
}

/** Whether `identifier` names something rather than refers to it. */
function isNamePosition(identifier: ts.Identifier): boolean {
  const parent = identifier.parent;
  if (ts.isPropertyAccessExpression(parent)) {
    return parent.name === identifier;
  }
  if (ts.isQualifiedName(parent)) {
    return parent.right === identifier;
  }
  if (ts.isPropertyAssignment(parent) || ts.isMethodDeclaration(parent) || ts.isPropertyDeclaration(parent)) {
    return parent.name === identifier;
  }
  if (ts.isBindingElement(parent)) {
    return parent.name === identifier || parent.propertyName === identifier;
  }
  if (
    ts.isVariableDeclaration(parent) ||
    ts.isParameter(parent) ||
    ts.isFunctionDeclaration(parent) ||
    ts.isFunctionExpression(parent) ||
    ts.isClassDeclaration(parent)
  ) {
    return parent.name === identifier;
  }
  return ts.isLabeledStatement(parent) || ts.isBreakOrContinueStatement(parent);
}

function checkIdentifier(context: Context, body: ts.Node, identifier: ts.Identifier, exportName: string): void {
  const { checker } = context;
  const symbol = ts.isShorthandPropertyAssignment(identifier.parent)
    ? checker.getShorthandAssignmentValueSymbol(identifier.parent)
    : checker.getSymbolAtLocation(identifier);
  if (symbol === undefined) {
    if (identifier.text !== "undefined") {
      report(context, identifier, exportName, `\`${identifier.text}\` is not an argument, a stair declaration, a builder import or a literal constant`);
    }
    return;
  }
  const declarations = symbol.declarations ?? [];
  const sourceFile = body.getSourceFile();
  if (declarations.some((d) => d.getSourceFile() === sourceFile && d.pos >= body.pos && d.end <= body.end)) {
    return;
  }
  const name = identifier.text;
  if ((symbol.flags & ts.SymbolFlags.Alias) !== 0) {
    const module = importModule(symbol);
    if (module !== undefined && BUILDER_MODULES.has(module)) {
      return;
    }
    const target = checker.getAliasedSymbol(symbol);
    if (isStairDeclaration(context, target.valueDeclaration ?? target.declarations?.[0])) {
      return;
    }
    report(context, identifier, exportName, `\`${name}\` is imported from another file and is not a stair declaration`);
    return;
  }
  const declaration = declarations[0];
  if (declaration === undefined || declaration.getSourceFile().isDeclarationFile) {
    if (name !== "undefined") {
      report(context, identifier, exportName, `\`${name}\` is a global; a body reads only its arguments, stair declarations and literal constants`);
    }
    return;
  }
  if (isStairDeclaration(context, declaration)) {
    return;
  }
  if (
    ts.isVariableDeclaration(declaration) &&
    ts.isVariableDeclarationList(declaration.parent) &&
    (declaration.parent.flags & ts.NodeFlags.Const) !== 0 &&
    declaration.initializer !== undefined &&
    isLiteral(declaration.initializer)
  ) {
    return;
  }
  report(context, identifier, exportName, `\`${name}\` is not an argument, a stair declaration, a builder import or a literal constant`);
}

function checkCondition(context: Context, operand: ts.Expression | undefined, exportName: string, where: string): void {
  if (operand !== undefined && isParam(context, operand)) {
    report(context, operand, exportName, `a Param is used as ${where}; compare it in the query instead`);
  }
}

function checkBody(context: Context, body: ts.Node, exportName: string): void {
  const returned = returnedSymbols(context, body);
  const dropped = (node: ts.Node) =>
    report(context, node, exportName, "this statement is built and not returned, so it never runs; put it in the returned list");
  const visit = (node: ts.Node): void => {
    if (ts.isTypeNode(node)) {
      return;
    }
    if (ts.isMetaProperty(node)) {
      const what = node.keywordToken === ts.SyntaxKind.ImportKeyword ? "import.meta" : "new.target";
      report(context, node, exportName, `\`${what}\` is not allowed in a body`);
      return;
    }
    if (ts.isCallExpression(node) && node.expression.kind === ts.SyntaxKind.ImportKeyword) {
      report(context, node, exportName, "a dynamic `import()` is not allowed in a body");
      return;
    }
    if (ts.isExpressionStatement(node)) {
      const value = ts.isVoidExpression(node.expression) ? node.expression.expression : node.expression;
      if (isStatement(context, value)) {
        dropped(node);
      }
    } else if (ts.isVariableDeclaration(node) && ts.isIdentifier(node.name) && node.initializer !== undefined) {
      const symbol = context.checker.getSymbolAtLocation(node.name);
      if (symbol !== undefined && !returned.has(symbol) && isStatement(context, node.initializer)) {
        dropped(node);
      }
    }
    if (ts.isCallExpression(node) && isFailCallee(context, node.expression)) {
      const message = node.arguments[0];
      if (message === undefined || !ts.isStringLiteralLike(unwrap(message))) {
        report(context, node, exportName, "a `fail` message is a string literal");
      }
    }
    if (ts.isIdentifier(node)) {
      if (!isNamePosition(node)) {
        checkIdentifier(context, body, node, exportName);
      }
      return;
    }
    if (ts.isIfStatement(node) || ts.isWhileStatement(node) || ts.isDoStatement(node)) {
      checkCondition(context, node.expression, exportName, "a condition");
    } else if (ts.isForStatement(node)) {
      checkCondition(context, node.condition, exportName, "a condition");
    } else if (ts.isConditionalExpression(node)) {
      checkCondition(context, node.condition, exportName, "a condition");
    } else if (ts.isPrefixUnaryExpression(node) && node.operator === ts.SyntaxKind.ExclamationToken) {
      checkCondition(context, node.operand, exportName, "an operand of `!`");
    } else if (ts.isBinaryExpression(node)) {
      const operator = CONDITION_OPERATORS.get(node.operatorToken.kind);
      if (operator !== undefined) {
        checkCondition(context, node.left, exportName, `an operand of \`${operator}\``);
        checkCondition(context, node.right, exportName, `an operand of \`${operator}\``);
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(body);
}

/** The `body` function of a builder's spec object. */
function bodyOf(call: ts.CallExpression): ts.Node | undefined {
  const spec = call.arguments.at(-1);
  if (spec === undefined || !ts.isObjectLiteralExpression(spec)) {
    return undefined;
  }
  for (const property of spec.properties) {
    if (ts.isPropertyAssignment(property) && ts.isIdentifier(property.name) && property.name.text === "body") {
      return property.initializer;
    }
    if (ts.isMethodDeclaration(property) && ts.isIdentifier(property.name) && property.name.text === "body") {
      return property;
    }
  }
  return undefined;
}

/** Builder calls under `node` outside function bodies and outside `bound`. */
function strayBuilders(context: Context, node: ts.Node, bound: Set<ts.Node>, out: ts.CallExpression[]): void {
  if (ts.isFunctionLike(node)) {
    return;
  }
  if (ts.isCallExpression(node) && !bound.has(node) && builderName(context, node.expression) !== undefined) {
    out.push(node);
  }
  ts.forEachChild(node, (child) => strayBuilders(context, child, bound, out));
}

/** Names a file exports through `export { local as name }`, by local name. */
function exportedLocals(file: ts.SourceFile): Set<string> {
  const locals = new Set<string>();
  for (const statement of file.statements) {
    if (ts.isExportDeclaration(statement) && statement.moduleSpecifier === undefined && statement.exportClause && ts.isNamedExports(statement.exportClause)) {
      for (const element of statement.exportClause.elements) {
        locals.add((element.propertyName ?? element.name).text);
      }
    }
  }
  return locals;
}

function isExported(statement: ts.Statement): boolean {
  return ts.canHaveModifiers(statement) && (ts.getModifiers(statement) ?? []).some((m) => m.kind === ts.SyntaxKind.ExportKeyword);
}

function warnStray(context: Context, call: ts.CallExpression): void {
  const builder = builderName(context, call.expression) ?? "builder";
  report(context, call, "", `this \`${builder}\` call is not bound by an export, so deploy ignores it`, "warning");
}

/** Checks one expression a top-level statement holds: its body, and stray builder calls. */
function checkTopLevel(context: Context, expression: ts.Expression, exportName: string | undefined): void {
  const chain = chainBuilder(context, expression);
  const bound = exportName === undefined ? new Set<ts.Node>() : chainCalls(expression);
  if (chain !== undefined && exportName !== undefined && BODY_BUILDERS.has(chain.builder)) {
    const body = bodyOf(chain.call);
    if (body !== undefined) {
      checkBody(context, body, exportName);
    }
  }
  const stray: ts.CallExpression[] = [];
  strayBuilders(context, expression, bound, stray);
  for (const call of stray) {
    warnStray(context, call);
  }
}

function checkFile(context: Context, file: ts.SourceFile): void {
  const locals = exportedLocals(file);
  for (const statement of file.statements) {
    if (ts.isVariableStatement(statement)) {
      const exported = isExported(statement);
      for (const declaration of statement.declarationList.declarations) {
        if (declaration.initializer === undefined || !ts.isIdentifier(declaration.name)) {
          continue;
        }
        const name = declaration.name.text;
        checkTopLevel(context, declaration.initializer, exported || locals.has(name) ? name : undefined);
      }
    } else if (ts.isExportAssignment(statement)) {
      checkTopLevel(context, statement.expression, "default");
    } else if (ts.isExpressionStatement(statement)) {
      checkTopLevel(context, statement.expression, undefined);
    }
  }
}

/** D2's body rule and the unexported-builder warning over every `stair/` file. */
export function checkBodies(loaded: Pick<Loaded, "project" | "files">): Problem[] {
  const program = ts.createProgram([...loaded.files], compilerOptions(loaded.project));
  const context: Context = { checker: program.getTypeChecker(), project: loaded.project, problems: [] };
  for (const path of loaded.files) {
    const file = program.getSourceFile(path);
    if (file !== undefined) {
      checkFile(context, file);
    }
  }
  return context.problems;
}
