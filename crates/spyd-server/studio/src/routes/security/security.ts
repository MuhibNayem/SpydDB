// Shared vocabulary and statement builders for the Security screen.
//
// Every form compiles to one SpydQL statement, shown before it runs. Editing
// compiles to `create or replace`, so a change never leaves a gap in which
// the old definition is gone and the new one is not yet in place.

import type { Policy, PrivilegeRule, Role, RulePolicy } from "$lib/api";
import { ident } from "$lib/spydql";

/** Permissions in plain words, with the engine privilege each one grants. */
export const PERMISSIONS: { value: string; label: string; hint: string }[] = [
  { value: "select", label: "Read", hint: "See records" },
  { value: "insert", label: "Add", hint: "Create records" },
  { value: "update", label: "Edit", hint: "Change records" },
  { value: "delete", label: "Delete", hint: "Remove records" },
  { value: "create", label: "Create", hint: "Create collections and indexes" },
  { value: "alter", label: "Alter", hint: "Change collection structure" },
  { value: "drop", label: "Drop", hint: "Remove collections" },
  { value: "manage", label: "Administer", hint: "Security, backups and settings" },
  { value: "all", label: "Everything", hint: "Every permission" },
];

const LABEL: Record<string, string> = Object.fromEntries(
  PERMISSIONS.map((entry) => [entry.value, entry.label]),
);

/** Permissions that may be limited to particular fields. */
export const FIELD_PERMISSIONS = ["select", "insert", "update"];

export type Scope = "collections" | "all_collections" | "database" | "system";

export const SCOPES: { value: Scope; label: string; hint: string }[] = [
  { value: "collections", label: "Chosen collections", hint: "Only the collections you pick" },
  { value: "all_collections", label: "Every collection", hint: "Including ones made later" },
  { value: "database", label: "The whole database", hint: "Data and administration" },
  { value: "system", label: "System operations", hint: "Statistics and maintenance" },
];

export interface RuleDraft {
  effect: "grant" | "deny";
  privileges: string[];
  scope: Scope;
  objects: string[];
  /** Field limits for read, add and edit; empty means every field. */
  fields: string[];
}

export function emptyRule(): RuleDraft {
  return { effect: "grant", privileges: ["select"], scope: "collections", objects: [], fields: [] };
}

export function permissionLabel(privilege: string): string {
  return LABEL[privilege.toLowerCase()] ?? privilege.toLowerCase();
}

/** "Read, Edit on orders, customers" style summary of one stored rule. */
export function describeRule(rule: PrivilegeRule): string {
  const verbs = rule.privileges.map(permissionLabel).join(", ");
  const kind = rule.object_kind.toLowerCase();
  const all = !rule.objects.length || rule.objects.includes("*");
  let target: string;
  if (kind === "database") target = "the whole database";
  else if (kind === "system") target = "system operations";
  else if (kind === "all") target = "everything";
  else if (kind === "collection") target = all ? "every collection" : rule.objects.join(", ");
  else target = `${kind} ${all ? "(all)" : rule.objects.join(", ")}`;
  const limits = Object.entries(rule.fields);
  const suffix = limits.length
    ? ` (fields: ${[...new Set(limits.flatMap(([, names]) => names))].join(", ")})`
    : "";
  return `${rule.grant ? "Allow" : "Deny"} ${verbs} on ${target}${suffix}`;
}

/** Turn a stored rule back into an editable draft. */
export function draftFromRule(rule: PrivilegeRule): RuleDraft {
  const kind = rule.object_kind.toLowerCase();
  const all = !rule.objects.length || rule.objects.includes("*");
  const scope: Scope =
    kind === "database"
      ? "database"
      : kind === "system"
        ? "system"
        : all
          ? "all_collections"
          : "collections";
  const fields = [...new Set(Object.values(rule.fields).flat())];
  return {
    effect: rule.grant ? "grant" : "deny",
    privileges: rule.privileges.map((entry) => entry.toLowerCase()),
    scope,
    objects: all ? [] : [...rule.objects],
    fields,
  };
}

const NAME = /^[A-Za-z_]\w*$/;

export function checkName(name: string, what: string): string {
  const trimmed = name.trim();
  if (!trimmed) throw new Error(`Name the ${what}.`);
  if (!NAME.test(trimmed))
    throw new Error(
      `A ${what} name uses letters, digits and underscores, and starts with a letter.`,
    );
  return trimmed;
}

function compileRule(rule: RuleDraft, index: number): string {
  const at = index > 0 ? ` (rule ${index + 1})` : "";
  if (!rule.privileges.length) throw new Error(`Choose at least one permission${at}.`);
  if (rule.scope === "collections" && !rule.objects.length)
    throw new Error(`Choose at least one collection${at}, or pick "Every collection".`);
  const limited =
    rule.scope === "collections" && rule.objects.length === 1 && rule.fields.length > 0;
  const privileges = rule.privileges
    .map((privilege) =>
      limited && FIELD_PERMISSIONS.includes(privilege)
        ? `${privilege}(${rule.fields.join(", ")})`
        : privilege,
    )
    .join(", ");
  const target =
    rule.scope === "collections"
      ? `collection(${rule.objects.join(", ")})`
      : rule.scope === "all_collections"
        ? "collection(*)"
        : rule.scope === "database"
          ? "database(*)"
          : "system(*)";
  return `  ${rule.effect} ${privileges} on ${target}`;
}

export function compileRole(name: string, rules: RuleDraft[], replace: boolean): string {
  const role = checkName(name, "role");
  if (!rules.length) throw new Error("Add at least one rule.");
  const body = rules.map(compileRule).join("\n");
  return `create ${replace ? "or replace " : ""}role ${ident(role)} {\n${body}\n}`;
}

export interface MaskDraft {
  field: string;
  shownAs: string;
  /** Roles that see the mask; empty means everyone. */
  roles: string[];
}

export function compilePolicy(
  name: string,
  collection: string,
  filter: string,
  hideWhen: string,
  masks: MaskDraft[],
  replace: boolean,
): string {
  const policy = checkName(name, "policy");
  if (!collection) throw new Error("Choose a collection.");
  const lines: string[] = [];
  if (filter.trim()) lines.push(`  filter: ${filter.trim()}`);
  if (hideWhen.trim()) lines.push(`  deny where ${hideWhen.trim()}`);
  masks.forEach((mask, index) => {
    if (!mask.field) throw new Error(`Choose the field for mask ${index + 1}.`);
    if (!mask.shownAs.trim()) throw new Error(`Say what ${mask.field} is shown as.`);
    const target = mask.roles.length
      ? ` for role(${mask.roles.map((role) => JSON.stringify(role)).join(", ")})`
      : "";
    lines.push(`  mask ${ident(mask.field)}: ${mask.shownAs.trim()}${target}`);
  });
  if (!lines.length) throw new Error("Add a visibility condition, a hide condition, or a mask.");
  return `create ${replace ? "or replace " : ""}policy ${ident(policy)} on ${ident(collection)} {\n${lines.join("\n")}\n}`;
}

export interface ConditionDraft {
  when: string;
  then: "deny" | "audit";
}

export function compileAccessRule(
  name: string,
  conditions: ConditionDraft[],
  log: boolean,
  replace: boolean,
): string {
  const rule = checkName(name, "rule");
  if (!conditions.length) throw new Error("Add at least one condition.");
  const lines = conditions.map((condition, index) => {
    if (!condition.when.trim()) throw new Error(`Write condition ${index + 1}.`);
    return `  when ${condition.when.trim()} then ${condition.then}`;
  });
  if (log) lines.push("  log: true");
  return `create ${replace ? "or replace " : ""}policy ${ident(rule)} {\n${lines.join("\n")}\n}`;
}

/** Strip a string literal's quotes for display: `"***"` reads as ***. */
export function literal(expression: string): string {
  const match = /^"(.*)"$/.exec(expression.trim());
  return match ? match[1]! : expression;
}

/** Whether `role` alone can administer security, as the engine decides it. */
export function managesSecurity(role: Role): boolean {
  let granted = false;
  for (const rule of role.rules) {
    const privilege = rule.privileges.some((entry) =>
      ["manage", "all"].includes(entry.toLowerCase()),
    );
    const kind = ["database", "all"].includes(rule.object_kind.toLowerCase());
    const target = rule.objects.some((entry) => entry === "*" || entry === "security");
    if (!privilege || !kind || !target) continue;
    if (!rule.grant) return false;
    granted = true;
  }
  return granted;
}

export type { Policy, RulePolicy };
