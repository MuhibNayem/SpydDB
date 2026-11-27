<script lang="ts" module>
  export interface FlameNode {
    name: string;
    value: number;
    children: FlameNode[];
  }
</script>

<script lang="ts">
  import { formatCompact } from "$lib/format";

  let {
    root,
    unit = "samples",
    highlight = "",
    rowHeight = 22,
    label,
  }: {
    root: FlameNode;
    unit?: string;
    /** Frames whose name contains this text are emphasised. */
    highlight?: string;
    rowHeight?: number;
    label: string;
  } = $props();

  interface Cell {
    node: FlameNode;
    depth: number;
    x: number;
    w: number;
    path: string;
  }

  let width = $state(0);
  let focusPath = $state("");
  let hover = $state<Cell | null>(null);

  /** Find the focused frame by its path of names from the root. */
  const focus = $derived.by(() => {
    if (!focusPath) return { node: root, depth: 0, ancestors: [] as FlameNode[] };
    const names = focusPath.split("\u0000").slice(1);
    let node = root;
    const ancestors: FlameNode[] = [];
    for (const name of names) {
      const next = node.children.find((c) => c.name === name);
      if (!next) return { node: root, depth: 0, ancestors: [] as FlameNode[] };
      ancestors.push(node);
      node = next;
    }
    return { node, depth: names.length, ancestors };
  });

  const cells = $derived.by(() => {
    const out: Cell[] = [];
    const total = Math.max(1, focus.node.value);
    // Ancestors of the focus span the full width, so the context stays visible.
    let prefix = "";
    focus.ancestors.forEach((node, depth) => {
      prefix = depth === 0 ? node.name : `${prefix}\u0000${node.name}`;
      out.push({ node, depth, x: 0, w: width, path: prefix });
    });
    const walk = (node: FlameNode, depth: number, x: number, path: string): void => {
      const w = (node.value / total) * width;
      if (w < 0.5) return;
      out.push({ node, depth, x, w, path });
      let cx = x;
      for (const child of node.children) {
        walk(child, depth + 1, cx, `${path}\u0000${child.name}`);
        cx += (child.value / total) * width;
      }
    };
    walk(focus.node, focus.depth, 0, focusPath || root.name);
    return out;
  });

  const depth = $derived(Math.max(1, ...cells.map((c) => c.depth + 1)));
  const height = $derived(depth * rowHeight);

  const HUES = ["tone-sand", "tone-coral", "tone-rose", "tone-violet", "tone-blue", "tone-teal"];
  function tone(name: string): string {
    let hash = 0;
    for (const char of name) hash = (hash * 31 + char.charCodeAt(0)) >>> 0;
    return HUES[hash % HUES.length]!;
  }

  function matches(name: string): boolean {
    return !!highlight && name.toLowerCase().includes(highlight.toLowerCase());
  }
  let tipX = $state(0);
  let tipY = $state(0);
</script>

<div class="relative w-full select-none" bind:clientWidth={width}>
  {#if width > 0}
    <svg {width} {height} role="img" aria-label={label} class="block">
      {#each cells as cell (cell.path)}
        {@const y = cell.depth * rowHeight}
        {@const dim = !!highlight && !matches(cell.node.name)}
        <g
          class="cursor-pointer"
          role="button"
          tabindex="-1"
          onclick={() => (focusPath = cell.path === root.name ? "" : cell.path)}
          onkeydown={(event) => event.key === "Enter" && (focusPath = cell.path)}
          onpointerenter={() => (hover = cell)}
          onpointerleave={() => (hover = null)}
          onpointermove={(event) => {
            const rect = (
              event.currentTarget as SVGGElement
            ).ownerSVGElement!.getBoundingClientRect();
            tipX = event.clientX - rect.left;
            tipY = event.clientY - rect.top;
          }}
        >
          <rect
            x={cell.x + 0.5}
            y={y + 0.5}
            width={Math.max(0, cell.w - 1)}
            height={rowHeight - 1}
            rx="3"
            class="flame transition-opacity duration-150"
            style:fill={`var(--${tone(cell.node.name)})`}
            opacity={dim
              ? 0.18
              : hover && hover.path === cell.path
                ? 1
                : matches(cell.node.name)
                  ? 1
                  : 0.72}
          />
          {#if cell.w > 34}
            <text
              x={cell.x + 6}
              y={y + rowHeight / 2}
              dominant-baseline="central"
              class="pointer-events-none fill-foreground text-[11px]"
              opacity={dim ? 0.4 : 1}
            >
              {cell.node.name.length * 6.2 > cell.w - 10
                ? `${cell.node.name.slice(0, Math.max(1, Math.floor((cell.w - 16) / 6.2)))}…`
                : cell.node.name}
            </text>
          {/if}
        </g>
      {/each}
    </svg>
    {#if hover}
      <div
        class={[
          "pointer-events-none absolute z-10 max-w-80 rounded-lg border bg-popover/95 px-3 py-2 text-xs shadow-float backdrop-blur-sm",
          tipX > width / 2 && "-translate-x-full",
        ]}
        style:left={`${tipX > width / 2 ? tipX - 12 : tipX + 12}px`}
        style:top={`${tipY + 14}px`}
      >
        <p class="font-medium break-all">{hover.node.name}</p>
        <p class="tabular mt-1 text-muted-foreground">
          {formatCompact(hover.node.value)}
          {unit} · {((hover.node.value / Math.max(1, root.value)) * 100).toFixed(1)}% of total
        </p>
      </div>
    {/if}
  {/if}
  {#if focusPath}
    <button
      type="button"
      class="mt-2 text-xs text-primary hover:underline"
      onclick={() => (focusPath = "")}
    >
      Reset zoom
    </button>
  {/if}
</div>

<style>
  .flame {
    animation: flame-in 360ms ease-out both;
  }
  @keyframes flame-in {
    from {
      opacity: 0;
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .flame {
      animation: none;
    }
  }
</style>
