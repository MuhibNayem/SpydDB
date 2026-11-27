<script lang="ts">
  import { onMount } from "svelte";
  import Eye from "@lucide/svelte/icons/eye";
  import EyeOff from "@lucide/svelte/icons/eye-off";
  import Table2 from "@lucide/svelte/icons/table-2";
  import Search from "@lucide/svelte/icons/search";
  import ShieldCheck from "@lucide/svelte/icons/shield-check";
  import LoaderCircle from "@lucide/svelte/icons/loader-circle";
  import { Button } from "$lib/components/ui/button";
  import { Input } from "$lib/components/ui/input";
  import { Label } from "$lib/components/ui/label";
  import { Checkbox } from "$lib/components/ui/checkbox";
  import { api, type AuthProviders } from "$lib/api";
  import { auth } from "$lib/session.svelte";

  type Method = "password" | "token";

  let method = $state<Method>("password");
  let username = $state("");
  let password = $state("");
  let token = $state("");
  let database = $state("");
  let remember = $state(false);
  let reveal = $state(false);
  let busy = $state(false);
  let error = $state(auth.signOutMessage);
  let providers = $state<AuthProviders | null>(null);

  onMount(async () => {
    try {
      providers = await api<AuthProviders>("/v1/auth/providers", { allowUnauthorized: true });
    } catch {
      providers = null;
    }
  });

  function select(next: Method): void {
    method = next;
    error = "";
    reveal = false;
  }

  async function submit(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    error = "";
    if (method === "password" && (!username.trim() || !password)) {
      error = "Enter your username and password.";
      return;
    }
    if (method === "token" && !token.trim()) {
      error = "Paste an access token to continue.";
      return;
    }
    busy = true;
    try {
      if (method === "password") {
        await auth.signInWithPassword(username.trim(), password, database, remember);
      } else {
        await auth.authenticate(token, database, remember);
      }
      password = "";
      token = "";
    } catch (cause) {
      error = cause instanceof Error ? cause.message : "Sign-in failed.";
    } finally {
      busy = false;
    }
  }
</script>

<main class="auth-screen grid min-h-dvh place-items-center p-4 sm:p-8">
  <div
    class="auth-shell grid w-full max-w-[980px] overflow-hidden rounded-2xl md:grid-cols-[1.15fr_0.85fr]"
  >
    <section
      class="auth-hero hidden flex-col justify-center gap-5 border-e p-9 md:flex"
      aria-label="About SpydDB Studio"
    >
      <div class="flex items-center gap-3">
        <img src="/studio/icon.svg" alt="" width="40" height="40" />
        <div>
          <p class="text-[1.15rem] font-bold tracking-tight">SpydDB Studio</p>
          <p class="text-xs text-muted-foreground">Multi-model database console</p>
        </div>
      </div>

      <div>
        <h1 class="mb-2 text-[1.7rem] leading-tight font-bold tracking-tight">
          One console for every data model
        </h1>
        <p class="text-[0.9rem] leading-relaxed text-muted-foreground">
          Browse data, design schemas, search, run queries, manage access, and watch the engine, all
          in one workspace.
        </p>
      </div>

      <svg class="topology" viewBox="0 0 420 176" fill="none" aria-hidden="true">
        <defs>
          <linearGradient id="topo-blue" x1="0%" y1="0%" x2="100%" y2="0%">
            <stop offset="0%" stop-color="#3b82f6" stop-opacity="0.45" />
            <stop offset="100%" stop-color="#0891b2" stop-opacity="0.78" />
          </linearGradient>
          <linearGradient id="topo-indigo" x1="0%" y1="0%" x2="100%" y2="100%">
            <stop offset="0%" stop-color="#6366f1" stop-opacity="0.72" />
            <stop offset="100%" stop-color="#10b981" stop-opacity="0.58" />
          </linearGradient>
        </defs>
        <path
          class="line l1"
          d="M134 88 C 175 88, 192 33, 244 33"
          stroke="url(#topo-blue)"
          stroke-width="1.6"
        />
        <path
          class="line l2"
          d="M134 88 C 180 88, 196 69, 244 69"
          stroke="url(#topo-indigo)"
          stroke-width="1.6"
        />
        <path
          class="line l3"
          d="M134 88 C 180 88, 196 105, 244 105"
          stroke="url(#topo-blue)"
          stroke-width="1.6"
        />
        <path
          class="line l4"
          d="M134 88 C 175 88, 192 141, 244 141"
          stroke="url(#topo-indigo)"
          stroke-width="1.6"
        />
        <circle class="orbit" cx="88" cy="88" r="46" stroke-width="1" />
        <g class="core"><image href="/studio/icon.svg" x="54" y="54" width="68" height="68" /></g>
        {#each [{ y: 18, color: "#3b82f6", label: "Relational · SQL" }, { y: 54, color: "#6366f1", label: "Document · JSON" }, { y: 90, color: "#0891b2", label: "Full-text search" }, { y: 126, color: "#10b981", label: "Columnar · Vector" }] as node (node.y)}
          <rect class="node" x="244" y={node.y} width="154" height="30" rx="8" />
          <circle cx="260" cy={node.y + 15} r="3.5" fill={node.color} />
          <text class="node-text" x="272" y={node.y + 19} font-size="11.5" font-weight="600">
            {node.label}
          </text>
        {/each}
      </svg>

      <ul class="flex flex-col gap-2 text-[0.84rem] text-muted-foreground">
        <li class="flex items-center gap-2">
          <Table2 class="size-4 text-primary" />Schema designer, data editing, and query console
        </li>
        <li class="flex items-center gap-2">
          <Search class="size-4 text-primary" />Relevance search with highlights and facets
        </li>
        <li class="flex items-center gap-2">
          <ShieldCheck class="size-4 text-primary" />Roles, row-level policies, and audit
        </li>
      </ul>
    </section>

    <section
      class="flex items-center justify-center bg-card p-7 sm:p-9"
      aria-labelledby="sign-in-heading"
    >
      <div class="w-full max-w-[380px]">
        <div class="mb-5 flex items-center gap-3">
          <img class="md:hidden" src="/studio/icon.svg" alt="" width="28" height="28" />
          <div>
            <h2 id="sign-in-heading" class="text-xl font-semibold tracking-tight">Sign in</h2>
            <p class="mt-0.5 text-[0.84rem] text-muted-foreground">
              Use your SpydDB account or an access token.
            </p>
          </div>
        </div>

        <div
          class="segmented mb-5 grid grid-cols-2 gap-1 rounded-[9px] border p-1"
          role="tablist"
          aria-label="Sign-in method"
        >
          {#each [{ id: "password", label: "Password" }, { id: "token", label: "Access token" }] as tab (tab.id)}
            <button
              type="button"
              role="tab"
              aria-selected={method === tab.id}
              class="tab"
              onclick={() => select(tab.id as Method)}
            >
              {tab.label}
            </button>
          {/each}
        </div>

        <form class="flex flex-col gap-4" onsubmit={submit} novalidate>
          {#if method === "password"}
            <div class="grid gap-1.5">
              <Label for="username">Username</Label>
              <Input
                id="username"
                bind:value={username}
                autocomplete="username"
                autocapitalize="none"
                spellcheck={false}
                placeholder="e.g. admin"
              />
            </div>
            <div class="grid gap-1.5">
              <Label for="password">Password</Label>
              <div class="relative">
                <Input
                  id="password"
                  type={reveal ? "text" : "password"}
                  bind:value={password}
                  autocomplete="current-password"
                  placeholder="Enter your password"
                  class="pe-10"
                />
                <button
                  type="button"
                  class="reveal"
                  aria-label={reveal ? "Hide password" : "Show password"}
                  aria-pressed={reveal}
                  onclick={() => (reveal = !reveal)}
                >
                  {#if reveal}<EyeOff class="size-4" />{:else}<Eye class="size-4" />{/if}
                </button>
              </div>
            </div>
          {:else}
            <div class="grid gap-1.5">
              <Label for="token">Access token</Label>
              <div class="relative">
                <Input
                  id="token"
                  type={reveal ? "text" : "password"}
                  bind:value={token}
                  autocomplete="off"
                  autocapitalize="none"
                  spellcheck={false}
                  placeholder="Paste a bearer token or JWT"
                  class="pe-10"
                  aria-describedby="token-help"
                />
                <button
                  type="button"
                  class="reveal"
                  aria-label={reveal ? "Hide token" : "Show token"}
                  aria-pressed={reveal}
                  onclick={() => (reveal = !reveal)}
                >
                  {#if reveal}<EyeOff class="size-4" />{:else}<Eye class="size-4" />{/if}
                </button>
              </div>
              <p id="token-help" class="text-xs text-muted-foreground">
                Sent only to this server, in the Authorization header.
              </p>
            </div>
          {/if}

          <div class="grid gap-1.5">
            <Label for="database">
              Database <span class="font-normal text-muted-foreground">(optional)</span>
            </Label>
            <Input
              id="database"
              bind:value={database}
              autocapitalize="none"
              spellcheck={false}
              placeholder="Server default"
            />
          </div>

          <div class="flex items-center gap-2">
            <Checkbox id="remember" bind:checked={remember} />
            <Label for="remember" class="font-normal">Keep me signed in on this browser</Label>
          </div>

          {#if error}
            <p
              class="rounded-md border border-destructive/30 bg-danger-soft px-3 py-2 text-[0.84rem] text-destructive"
              role="alert"
            >
              {error}
            </p>
          {/if}

          <Button type="submit" class="h-9 w-full" disabled={busy}>
            {#if busy}<LoaderCircle class="size-4 animate-spin" />{/if}
            Sign in
          </Button>
        </form>

        {#if providers && providers.sso.length > 0}
          <div class="my-4 flex items-center gap-3 text-xs text-muted-foreground">
            <span class="h-px flex-1 bg-border"></span>Single sign-on<span
              class="h-px flex-1 bg-border"
            ></span>
          </div>
          <div class="flex flex-col gap-2">
            {#each providers.sso as provider (provider.name)}
              <Button
                variant="outline"
                href={`/v1/auth/${encodeURIComponent(provider.name)}/login`}
              >
                Continue with {provider.name}
              </Button>
            {/each}
          </div>
        {/if}
      </div>
    </section>
  </div>
</main>

<style>
  .auth-screen {
    background-color: var(--auth-bg);
    background-image: url("/studio/bg.svg");
    background-size: cover;
    background-position: center;
  }
  :global(.dark) .auth-screen {
    background-image: none;
  }
  .auth-shell {
    border: 1px solid var(--auth-shell-border);
    box-shadow: var(--auth-shell-shadow);
  }
  .auth-hero {
    background: var(--auth-hero-bg);
    backdrop-filter: blur(14px);
  }
  .topology {
    width: 100%;
    height: auto;
    border-radius: 10px;
    background: var(--topo-canvas);
    border: 1px solid var(--topo-canvas-border);
  }
  .node {
    fill: var(--topo-card-bg);
    stroke: var(--topo-card-border);
  }
  .node-text {
    fill: var(--topo-ink);
    font-family: inherit;
  }
  .orbit {
    stroke: var(--topo-orbit);
  }
  .segmented {
    background: var(--muted);
  }
  .tab {
    position: relative;
    border-radius: 7px;
    padding: 0.45rem 0.65rem;
    font-size: 0.84rem;
    font-weight: 600;
    color: var(--muted-foreground);
    transition: color 120ms ease;
  }
  .tab:hover {
    color: var(--foreground);
  }
  .tab[aria-selected="true"] {
    background: var(--card);
    color: var(--foreground);
    box-shadow: 0 1px 3px rgb(15 23 42 / 0.1);
  }
  .tab[aria-selected="true"]::after {
    content: "";
    position: absolute;
    inset: auto 24% 2px;
    border-block-end: 2px solid var(--primary);
    border-radius: 2px;
  }
  .reveal {
    position: absolute;
    inset-block: 0;
    inset-inline-end: 0;
    display: grid;
    place-items: center;
    width: 2.25rem;
    color: var(--muted-foreground);
  }
  .reveal:hover {
    color: var(--foreground);
  }
  @media (prefers-reduced-motion: no-preference) {
    .line {
      stroke-dasharray: 240;
      stroke-dashoffset: 240;
      animation: draw 1.05s cubic-bezier(0.22, 1, 0.36, 1) forwards;
    }
    .l2 {
      animation-delay: 0.1s;
    }
    .l3 {
      animation-delay: 0.2s;
    }
    .l4 {
      animation-delay: 0.3s;
    }
    .core {
      transform-box: fill-box;
      transform-origin: center;
      animation: core-in 0.6s cubic-bezier(0.22, 1, 0.36, 1) forwards;
    }
  }
  @keyframes draw {
    to {
      stroke-dashoffset: 0;
    }
  }
  @keyframes core-in {
    from {
      opacity: 0;
      transform: scale(0.96);
    }
    to {
      opacity: 1;
      transform: scale(1);
    }
  }
</style>
