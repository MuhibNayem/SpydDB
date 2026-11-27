<script lang="ts">
  // Renders server highlights (`<em>…</em>`) as <mark> without parsing HTML.
  let { text }: { text: string } = $props();

  const parts = $derived.by(() => {
    const out: { text: string; hit: boolean }[] = [];
    let position = 0;
    while (position < text.length) {
      const start = text.indexOf("<em>", position);
      if (start === -1) {
        out.push({ text: text.slice(position), hit: false });
        break;
      }
      if (start > position) out.push({ text: text.slice(position, start), hit: false });
      const end = text.indexOf("</em>", start + 4);
      if (end === -1) {
        out.push({ text: text.slice(start + 4), hit: true });
        break;
      }
      out.push({ text: text.slice(start + 4, end), hit: true });
      position = end + 5;
    }
    return out;
  });
</script>

<!-- prettier-ignore -->
{#each parts as part, index (index)}{#if part.hit}<mark class="rounded-[3px] bg-tone-sand/25 px-0.5 font-medium text-foreground">{part.text}</mark>{:else}{part.text}{/if}{/each}
