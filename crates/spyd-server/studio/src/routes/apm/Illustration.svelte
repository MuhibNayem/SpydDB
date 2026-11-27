<script lang="ts">
  // Original line illustrations for APM empty states. They use theme tokens,
  // so they follow light and dark mode, and their motion is slow and quiet.
  let {
    kind,
  }: {
    kind: "telemetry" | "traces" | "map" | "errors" | "browser" | "monitors" | "profiles";
  } = $props();

  const WATERFALL = [
    { y: 30, x: 26, w: 160 },
    { y: 46, x: 42, w: 92 },
    { y: 62, x: 58, w: 54 },
    { y: 78, x: 74, w: 70 },
    { y: 94, x: 112, w: 64 },
  ];
  const FLAME = [
    { x: 30, w: 160, d: 0 },
    { x: 30, w: 96, d: 1 },
    { x: 126, w: 64, d: 1 },
    { x: 30, w: 52, d: 2 },
    { x: 82, w: 36, d: 2 },
    { x: 126, w: 40, d: 2 },
  ];
</script>

<svg
  viewBox="0 0 220 120"
  width="220"
  height="120"
  aria-hidden="true"
  class="illustration text-primary"
  fill="none"
>
  <defs>
    <pattern id="ill-dots" width="10" height="10" patternUnits="userSpaceOnUse">
      <circle cx="1" cy="1" r="0.8" class="fill-border" />
    </pattern>
    <radialGradient id="ill-fade" cx="50%" cy="50%" r="55%">
      <stop offset="0%" stop-color="white" stop-opacity="1" />
      <stop offset="100%" stop-color="white" stop-opacity="0" />
    </radialGradient>
    <mask id="ill-mask">
      <rect width="220" height="120" fill="url(#ill-fade)" />
    </mask>
  </defs>
  <rect width="220" height="120" fill="url(#ill-dots)" mask="url(#ill-mask)" />

  {#if kind === "telemetry" || kind === "map"}
    <!-- Three services joined by requests flowing left to right. -->
    <path d="M52 60 C 80 60, 84 36, 110 36" class="stroke-border" stroke-width="1.5" />
    <path d="M52 60 C 80 60, 84 84, 110 84" class="stroke-border" stroke-width="1.5" />
    <path d="M134 36 C 150 36, 152 60, 168 60" class="stroke-border" stroke-width="1.5" />
    <path d="M134 84 C 150 84, 152 60, 168 60" class="stroke-border" stroke-width="1.5" />
    <path
      class="flow stroke-current"
      d="M52 60 C 80 60, 84 36, 110 36"
      stroke-width="1.5"
      stroke-dasharray="3 9"
    />
    <path
      class="flow stroke-current"
      style:animation-delay="-0.6s"
      d="M52 60 C 80 60, 84 84, 110 84"
      stroke-width="1.5"
      stroke-dasharray="3 9"
    />
    <path
      class="flow stroke-current"
      style:animation-delay="-0.3s"
      d="M134 36 C 150 36, 152 60, 168 60"
      stroke-width="1.5"
      stroke-dasharray="3 9"
    />
    <path
      class="flow stroke-current"
      style:animation-delay="-0.9s"
      d="M134 84 C 150 84, 152 60, 168 60"
      stroke-width="1.5"
      stroke-dasharray="3 9"
    />
    <rect
      x="28"
      y="48"
      width="24"
      height="24"
      rx="7"
      class="fill-card stroke-current"
      stroke-width="1.5"
    />
    <rect
      x="110"
      y="24"
      width="24"
      height="24"
      rx="7"
      class="fill-card stroke-border"
      stroke-width="1.5"
    />
    <rect
      x="110"
      y="72"
      width="24"
      height="24"
      rx="7"
      class="fill-card stroke-border"
      stroke-width="1.5"
    />
    <circle cx="180" cy="60" r="12" class="fill-card stroke-border" stroke-width="1.5" />
    <path
      d="M174 57 h12 M174 63 h12"
      class="stroke-subtle"
      stroke-width="1.5"
      stroke-linecap="round"
    />
    <circle cx="40" cy="60" r="3" class="fill-current" />
  {:else if kind === "traces"}
    <!-- A trace waterfall whose spans draw in one after another. -->
    {#each WATERFALL as { y, x, w }, i (i)}
      <rect {x} y={y - 5} width={w} height="9" rx="3" class="fill-border" />
      <rect
        class="span fill-current"
        style:animation-delay={`${i * 0.18}s`}
        {x}
        y={y - 5}
        width={w}
        height="9"
        rx="3"
        opacity={0.35 + i * 0.12}
      />
    {/each}
    <line x1="20" x2="20" y1="16" y2="104" class="stroke-border" stroke-width="1.5" />
  {:else if kind === "errors"}
    <!-- A calm baseline with one resolved spike. -->
    <path d="M24 84 H196" class="stroke-border" stroke-width="1.5" />
    <path
      class="draw stroke-current"
      d="M24 78 L60 76 L84 79 L100 44 L112 74 L140 77 L170 75 L196 77"
      stroke-width="1.75"
      stroke-linejoin="round"
      stroke-linecap="round"
    />
    <circle cx="100" cy="44" r="5" class="fill-card stroke-current" stroke-width="1.5" />
    <path d="M97 44 l2 2 l4 -4" class="stroke-current" stroke-width="1.5" stroke-linecap="round" />
  {:else if kind === "browser"}
    <rect
      x="46"
      y="22"
      width="128"
      height="80"
      rx="9"
      class="fill-card stroke-border"
      stroke-width="1.5"
    />
    <path d="M46 36 H174" class="stroke-border" stroke-width="1.5" />
    <circle cx="56" cy="29" r="2" class="fill-border" />
    <circle cx="63" cy="29" r="2" class="fill-border" />
    <circle cx="70" cy="29" r="2" class="fill-border" />
    <path
      d="M78 84 a32 32 0 0 1 64 0"
      class="stroke-border"
      stroke-width="6"
      stroke-linecap="round"
    />
    <path
      class="gauge stroke-current"
      d="M78 84 a32 32 0 0 1 64 0"
      stroke-width="6"
      stroke-linecap="round"
    />
  {:else if kind === "monitors"}
    {#each Array.from({ length: 24 }, (_, i) => i) as i (i)}
      <rect
        class="beat"
        style:animation-delay={`${i * 0.06}s`}
        x={34 + i * 6.5}
        y="48"
        width="4"
        height="24"
        rx="1.5"
        fill="currentColor"
        opacity={i === 15 ? 0.25 : 0.75}
      />
    {/each}
    <path d="M30 86 H190" class="stroke-border" stroke-width="1.5" />
  {:else}
    {#each FLAME as { x, w, d }, i (i)}
      <rect
        class="span fill-current"
        style:animation-delay={`${i * 0.12}s`}
        {x}
        y={30 + d * 16}
        width={w - 2}
        height="13"
        rx="3"
        opacity={0.75 - d * 0.18}
      />
    {/each}
  {/if}
</svg>

<style>
  .flow {
    animation: flow 1.6s linear infinite;
  }
  @keyframes flow {
    to {
      stroke-dashoffset: -24;
    }
  }
  .span {
    transform-box: fill-box;
    transform-origin: left;
    animation: span-in 900ms cubic-bezier(0.22, 1, 0.36, 1) both;
  }
  @keyframes span-in {
    from {
      transform: scaleX(0);
    }
  }
  .draw {
    stroke-dasharray: 220;
    animation: draw 1.6s cubic-bezier(0.22, 1, 0.36, 1) both;
  }
  @keyframes draw {
    from {
      stroke-dashoffset: 220;
    }
  }
  .gauge {
    stroke-dasharray: 101;
    stroke-dashoffset: 30;
    animation: gauge 1.4s cubic-bezier(0.22, 1, 0.36, 1) both;
  }
  @keyframes gauge {
    from {
      stroke-dashoffset: 101;
    }
  }
  .beat {
    transform-box: fill-box;
    transform-origin: bottom;
    animation: span-in 600ms cubic-bezier(0.22, 1, 0.36, 1) both;
  }
  @media (prefers-reduced-motion: reduce) {
    .flow,
    .span,
    .draw,
    .gauge,
    .beat {
      animation: none;
    }
  }
</style>
