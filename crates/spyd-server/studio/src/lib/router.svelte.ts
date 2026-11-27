// A small history-API router for the studio's routes under /studio.
//
// The server answers every unknown /studio/* path with the app shell, so deep
// links and reloads land on the right screen.

export type RouteId =
  "data" | "schema" | "search" | "query" | "security" | "monitor" | "apm" | "alerts";

export const ROUTES: readonly RouteId[] = [
  "data",
  "schema",
  "search",
  "query",
  "security",
  "monitor",
  "apm",
  "alerts",
];

const BASE = "/studio";

function parse(pathname: string): { id: RouteId; rest: string[] } {
  const trimmed = pathname.startsWith(BASE) ? pathname.slice(BASE.length) : pathname;
  const parts = trimmed.split("/").filter(Boolean).map(decodeURIComponent);
  const head = parts[0] as RouteId | undefined;
  if (head && ROUTES.includes(head)) return { id: head, rest: parts.slice(1) };
  return { id: "data", rest: [] };
}

class Router {
  id = $state<RouteId>("data");
  /** Path segments after the route id, e.g. a collection name. */
  rest = $state<string[]>([]);

  constructor() {
    this.sync();
    window.addEventListener("popstate", () => this.sync());
  }

  private sync(): void {
    const parsed = parse(window.location.pathname);
    this.id = parsed.id;
    this.rest = parsed.rest;
  }

  href(id: RouteId, ...rest: string[]): string {
    const tail = rest.map(encodeURIComponent).join("/");
    return `${BASE}/${id}${tail ? `/${tail}` : ""}`;
  }

  go(id: RouteId, ...rest: string[]): void {
    const target = this.href(id, ...rest);
    if (target !== window.location.pathname) window.history.pushState({}, "", target);
    this.id = id;
    this.rest = rest;
  }

  /** Update the trailing segments without adding a history entry. */
  replace(id: RouteId, ...rest: string[]): void {
    window.history.replaceState({}, "", this.href(id, ...rest));
    this.id = id;
    this.rest = rest;
  }
}

export const router = new Router();
