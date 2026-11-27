<script lang="ts">
  import ChevronsUpDown from "@lucide/svelte/icons/chevrons-up-down";
  import LogOut from "@lucide/svelte/icons/log-out";
  import Sun from "@lucide/svelte/icons/sun";
  import Moon from "@lucide/svelte/icons/moon";
  import Monitor from "@lucide/svelte/icons/monitor";
  import Check from "@lucide/svelte/icons/check";
  import * as Sidebar from "$lib/components/ui/sidebar";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu";
  import { NAV, TONES } from "$lib/nav";
  import { router } from "$lib/router.svelte";
  import { auth } from "$lib/session.svelte";
  import { theme, type ThemeChoice } from "$lib/theme.svelte";

  const sidebar = Sidebar.useSidebar();

  const themes: { id: ThemeChoice; label: string; icon: typeof Sun }[] = [
    { id: "light", label: "Light", icon: Sun },
    { id: "dark", label: "Dark", icon: Moon },
    { id: "system", label: "System", icon: Monitor },
  ];

  const initial = $derived((auth.session?.user ?? "?").slice(0, 1).toUpperCase());

  function navigate(
    event: MouseEvent,
    id: (typeof NAV)[number]["items"][number]["id"],
    ...rest: string[]
  ): void {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.button !== 0) return;
    event.preventDefault();
    router.go(id, ...rest);
    if (sidebar.isMobile) sidebar.setOpenMobile(false);
  }
</script>

<Sidebar.Root collapsible="icon">
  <Sidebar.Header class="h-12 justify-center border-b px-3">
    <a
      href={router.href("data")}
      class="flex items-center gap-2.5 overflow-hidden"
      onclick={(event) => navigate(event, "data")}
    >
      <img src="/studio/icon.svg" alt="" width="24" height="24" class="shrink-0" />
      <span
        class="truncate text-[0.95rem] font-semibold tracking-tight group-data-[collapsible=icon]:hidden"
      >
        SpydDB
      </span>
    </a>
  </Sidebar.Header>

  <Sidebar.Content class="pt-1">
    {#each NAV as group (group.label)}
      <Sidebar.Group>
        <Sidebar.GroupLabel class="text-2xs font-medium text-subtle">
          {group.label}
        </Sidebar.GroupLabel>
        <Sidebar.GroupContent>
          <Sidebar.Menu>
            {#each group.items as item (item.id)}
              <Sidebar.MenuItem>
                <Sidebar.MenuButton isActive={router.id === item.id} tooltipContent={item.label}>
                  {#snippet child({ props })}
                    <a
                      {...props}
                      href={router.href(item.id)}
                      aria-current={router.id === item.id ? "page" : undefined}
                      onclick={(event) => navigate(event, item.id)}
                    >
                      <item.icon class={TONES[item.tone].icon} />
                      <span>{item.label}</span>
                    </a>
                  {/snippet}
                </Sidebar.MenuButton>
                {#if item.children && router.id === item.id}
                  {@const current = router.rest[0] ?? item.children[0]?.id}
                  <Sidebar.MenuSub>
                    {#each item.children as sub (sub.id)}
                      <Sidebar.MenuSubItem>
                        <Sidebar.MenuSubButton isActive={current === sub.id}>
                          {#snippet child({ props })}
                            <a
                              {...props}
                              href={router.href(item.id, sub.id)}
                              aria-current={current === sub.id ? "page" : undefined}
                              onclick={(event) => navigate(event, item.id, sub.id)}
                            >
                              <span>{sub.label}</span>
                            </a>
                          {/snippet}
                        </Sidebar.MenuSubButton>
                      </Sidebar.MenuSubItem>
                    {/each}
                  </Sidebar.MenuSub>
                {/if}
              </Sidebar.MenuItem>
            {/each}
          </Sidebar.Menu>
        </Sidebar.GroupContent>
      </Sidebar.Group>
    {/each}
  </Sidebar.Content>

  <Sidebar.Footer class="border-t">
    <Sidebar.Menu>
      <Sidebar.MenuItem>
        <DropdownMenu.Root>
          <DropdownMenu.Trigger>
            {#snippet child({ props })}
              <Sidebar.MenuButton {...props} size="lg" class="data-[state=open]:bg-sidebar-accent">
                <span
                  class="grid size-8 shrink-0 place-items-center rounded-md bg-primary/10 text-sm font-semibold text-primary"
                  aria-hidden="true"
                >
                  {initial}
                </span>
                <span class="grid flex-1 text-left leading-tight">
                  <span class="truncate text-sm font-medium">{auth.session?.user}</span>
                  <span class="truncate text-xs text-muted-foreground">
                    {auth.session?.can_manage ? "Administrator" : "Member"}
                  </span>
                </span>
                <ChevronsUpDown class="ms-auto text-muted-foreground" />
              </Sidebar.MenuButton>
            {/snippet}
          </DropdownMenu.Trigger>
          <DropdownMenu.Content
            side={sidebar.isMobile ? "bottom" : "right"}
            align="end"
            class="w-60"
          >
            <DropdownMenu.Label class="font-normal">
              <p class="text-sm font-medium">{auth.session?.user}</p>
              <p class="text-xs text-muted-foreground">
                {auth.session?.roles.length ? auth.session.roles.join(", ") : "No roles"}
              </p>
            </DropdownMenu.Label>
            <DropdownMenu.Separator />
            <DropdownMenu.Group>
              <DropdownMenu.Label class="text-xs font-normal text-muted-foreground">
                Appearance
              </DropdownMenu.Label>
              {#each themes as option (option.id)}
                <DropdownMenu.Item onSelect={() => theme.set(option.id)}>
                  <option.icon />
                  {option.label}
                  {#if theme.choice === option.id}<Check class="ms-auto" />{/if}
                </DropdownMenu.Item>
              {/each}
            </DropdownMenu.Group>
            <DropdownMenu.Separator />
            <DropdownMenu.Item onSelect={() => auth.signOut()}>
              <LogOut />
              Sign out
            </DropdownMenu.Item>
          </DropdownMenu.Content>
        </DropdownMenu.Root>
      </Sidebar.MenuItem>
    </Sidebar.Menu>
  </Sidebar.Footer>
  <Sidebar.Rail />
</Sidebar.Root>
