import type { Component } from "svelte";
import Table2 from "@lucide/svelte/icons/table-2";
import Database from "@lucide/svelte/icons/database";
import Search from "@lucide/svelte/icons/search";
import SquareTerminal from "@lucide/svelte/icons/square-terminal";
import ShieldCheck from "@lucide/svelte/icons/shield-check";
import Activity from "@lucide/svelte/icons/activity";
import Waypoints from "@lucide/svelte/icons/waypoints";
import BellRing from "@lucide/svelte/icons/bell-ring";
import type { RouteId } from "$lib/router.svelte";

export interface NavItem {
  id: RouteId;
  label: string;
  /** Plain description used by the command palette. */
  hint: string;
  icon: Component;
  /** Soft colour that marks this area wherever its icon appears. */
  tone: Tone;
  /** Sections inside the area, shown as a submenu while it is open. */
  children?: { id: string; label: string }[];
}

export type Tone = "blue" | "sage" | "violet" | "sand" | "rose" | "teal" | "sky" | "coral";

/** Icon colour and tinted tile background for each tone, as Tailwind classes. */
export const TONES: Record<Tone, { icon: string; tile: string }> = {
  blue: { icon: "text-tone-blue", tile: "bg-tone-blue/14 text-tone-blue" },
  sage: { icon: "text-tone-sage", tile: "bg-tone-sage/14 text-tone-sage" },
  violet: { icon: "text-tone-violet", tile: "bg-tone-violet/14 text-tone-violet" },
  sand: { icon: "text-tone-sand", tile: "bg-tone-sand/16 text-tone-sand" },
  rose: { icon: "text-tone-rose", tile: "bg-tone-rose/14 text-tone-rose" },
  teal: { icon: "text-tone-teal", tile: "bg-tone-teal/14 text-tone-teal" },
  sky: { icon: "text-tone-sky", tile: "bg-tone-sky/14 text-tone-sky" },
  coral: { icon: "text-tone-coral", tile: "bg-tone-coral/14 text-tone-coral" },
};

export interface NavGroup {
  label: string;
  items: NavItem[];
}

export const NAV: NavGroup[] = [
  {
    label: "Data",
    items: [
      { id: "data", label: "Explore", hint: "Browse and edit records", icon: Table2, tone: "blue" },
      {
        id: "schema",
        label: "Schema",
        hint: "Collections, fields, and indexes",
        icon: Database,
        tone: "violet",
      },
      {
        id: "search",
        label: "Search",
        hint: "Full-text search and relevance",
        icon: Search,
        tone: "teal",
      },
      {
        id: "query",
        label: "Query",
        hint: "Run SpydQL statements",
        icon: SquareTerminal,
        tone: "sand",
      },
    ],
  },
  {
    label: "Access",
    items: [
      {
        id: "security",
        label: "Security",
        hint: "Roles, policies, and audit",
        icon: ShieldCheck,
        tone: "sage",
      },
    ],
  },
  {
    label: "Observability",
    items: [
      {
        id: "monitor",
        label: "Monitor",
        hint: "Engine health and cluster",
        icon: Activity,
        tone: "sky",
      },
      {
        id: "apm",
        label: "APM",
        hint: "Services, traces, and errors",
        icon: Waypoints,
        tone: "coral",
        children: [
          { id: "services", label: "Services" },
          { id: "traces", label: "Traces" },
          { id: "map", label: "Service map" },
          { id: "errors", label: "Errors" },
          { id: "browser", label: "Browser" },
          { id: "synthetics", label: "Synthetics" },
          { id: "profiles", label: "Profiles" },
          { id: "sampling", label: "Sampling" },
        ],
      },
      {
        id: "alerts",
        label: "Alerts",
        hint: "Alert rules and service objectives",
        icon: BellRing,
        tone: "rose",
      },
    ],
  },
];

export const NAV_ITEMS: NavItem[] = NAV.flatMap((group) => group.items);

export function navItem(id: RouteId): NavItem {
  return NAV_ITEMS.find((item) => item.id === id) ?? NAV_ITEMS[0]!;
}
