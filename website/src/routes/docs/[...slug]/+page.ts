import { error } from '@sveltejs/kit';
import manifest from '$lib/generated/manifest.json';
import type { EntryGenerator, PageLoad } from './$types';

export interface DocPayload {
  slug: string;
  title: string;
  navTitle: string;
  description: string;
  sectionId: string;
  sectionTitle: string;
  source: string;
  readingMinutes: number;
  wordCount: number;
  toc: Array<{ id: string; text: string; level: number }>;
  html: string;
  prev: { slug: string; title: string; sectionTitle: string } | null;
  next: { slug: string; title: string; sectionTitle: string } | null;
}

const docModules = import.meta.glob<DocPayload>('/src/lib/generated/docs/**/*.json', {
  import: 'default',
});

export const entries: EntryGenerator = () => {
  return manifest.flat
    .filter((d) => d.kind !== 'openapi')
    .map((d) => ({ slug: d.slug }));
};

export const load: PageLoad = async ({ params }) => {
  const cleanSlug = params.slug.replace(/^\/+|\/+$/g, '');
  const key = `/src/lib/generated/docs/${cleanSlug}.json`;
  const loader = docModules[key];
  if (!loader) {
    error(404, `Documentation page "${cleanSlug}" not found.`);
  }
  const doc = await loader();
  return { doc };
};
