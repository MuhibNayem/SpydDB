<script lang="ts">
  import type { Snippet } from 'svelte';
  import { tv, type VariantProps } from 'tailwind-variants';
  import { cn } from '$lib/utils';

  const badgeVariants = tv({
    base: 'inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-medium whitespace-nowrap transition-colors',
    variants: {
      variant: {
        default: 'border-transparent bg-primary text-primary-foreground',
        secondary: 'border-border bg-secondary text-secondary-foreground',
        outline: 'border-border bg-card text-muted-foreground',
        info: 'border-primary/25 bg-[var(--info-soft)] text-[var(--info)]',
        success: 'border-[var(--success)]/30 bg-[var(--success-soft)] text-[var(--success)]',
        warning: 'border-[var(--warning)]/30 bg-[var(--warning-soft)] text-[var(--warning)]',
      },
    },
    defaultVariants: {
      variant: 'secondary',
    },
  });

  type Variants = VariantProps<typeof badgeVariants>;

  interface Props {
    variant?: Variants['variant'];
    class?: string;
    children?: Snippet;
  }

  let { variant = 'secondary', class: className, children }: Props = $props();
</script>

<span class={cn(badgeVariants({ variant }), className)}>
  {@render children?.()}
</span>
