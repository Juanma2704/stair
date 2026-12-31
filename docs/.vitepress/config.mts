// SPDX-License-Identifier: Apache-2.0
import { existsSync } from 'node:fs'
import { defineConfig } from 'vitepress'

// The public copy of the docs has no enterprise pages: their links open one
// page that says so.
const hasEnterprise = existsSync(new URL('../enterprise', import.meta.url))
const enterprise = (link: string) => (hasEnterprise ? link : '/enterprise-edition')

// The product's display name. Change it here and the title, navigation and page
// titles follow; page bodies spell it out (see docs/README.md for a rename).
const product = 'Stair'
// The path the site is served under, for example `/docs/` behind the website.
const base = process.env.DOCS_BASE ?? '/'
const repo = 'https://github.com/juanma2704/stair'

// Marks an enterprise page in the sidebar.
const ee = (text: string) => `${text} <span class="ee">Enterprise</span>`

// A sidebar group title with a small line icon.
const group = (body: string, text: string) =>
  `<svg class="side-ico" viewBox="0 0 24 24" aria-hidden="true">${body}</svg>${text}`
const icons = {
  start: '<circle cx="12" cy="12" r="9"/><path d="M10 8l4 4-4 4"/>',
  products: '<rect x="4" y="4" width="7" height="7" rx="1.5"/><rect x="13" y="4" width="7" height="7" rx="1.5"/><rect x="4" y="13" width="7" height="7" rx="1.5"/><rect x="13" y="13" width="7" height="7" rx="1.5"/>',
  develop: '<path d="M7 17L17 7M9 7h8v8"/>',
  manage: '<path d="M4 8h10M18 8h2M4 16h2M10 16h10"/><circle cx="16" cy="8" r="2"/><circle cx="8" cy="16" r="2"/>',
  server: '<rect x="4" y="4" width="16" height="7" rx="1.5"/><rect x="4" y="13" width="16" height="7" rx="1.5"/><path d="M8 7.5h.01M8 16.5h.01"/>',
  reference: '<path d="M9 7l-5 5 5 5M15 7l5 5-5 5"/>',
}

// Code colours of the website's code windows.
const code = {
  name: 'stair',
  type: 'dark' as const,
  colors: { 'editor.background': '#0a0a0a', 'editor.foreground': '#edefee' },
  tokenColors: [
    { scope: ['comment', 'punctuation.definition.comment'], settings: { foreground: '#989a99' } },
    { scope: ['keyword', 'storage'], settings: { foreground: '#ff6082' } },
    { scope: ['string', 'punctuation.definition.string'], settings: { foreground: '#62c073' } },
    { scope: ['entity.name.function', 'support.function'], settings: { foreground: '#bf8cff' } },
    { scope: ['constant', 'variable.parameter'], settings: { foreground: '#f7b955' } },
    { scope: ['punctuation', 'meta.brace'], settings: { foreground: '#b4b6b5' } },
  ],
}

export default defineConfig({
  title: product,
  titleTemplate: `:title · ${product} docs`,
  description: `${product} is an open-source backend for apps and AI agents, with analytics built in.`,
  base,
  cleanUrls: true,
  lastUpdated: false,
  appearance: 'force-dark',
  srcExclude: ['README.md'],
  head: [
    ['link', { rel: 'icon', type: 'image/svg+xml', href: `${base}favicon.svg` }],
    ['meta', { name: 'theme-color', content: '#000000' }],
  ],
  markdown: {
    theme: code,
    config: (md) => {
      md.core.ruler.push('enterprise-links', (state) => {
        for (const token of state.tokens.flatMap((block) => block.children ?? [])) {
          const href = token.type === 'link_open' ? token.attrGet('href') : null
          if (href?.startsWith('/enterprise/')) token.attrSet('href', enterprise(href))
        }
      })
    },
  },
  themeConfig: {
    // The wordmark already says the product name.
    logo: { src: '/logo.svg', alt: product },
    siteTitle: 'Docs',
    socialLinks: [{ icon: 'github', link: repo }],
    sidebar: [
      {
        text: group(icons.start, 'Start'),
        collapsed: true,
        items: [
          { text: `What is ${product}`, link: '/introduction' },
          { text: 'Quickstart: open source', link: '/quickstart-open-source' },
          { text: 'Quickstart: Cloud', link: '/quickstart' },
          { text: 'Next.js quickstart', link: '/guides/nextjs' },
          { text: 'Build with AI tools', link: '/guides/ai-tools' },
          { text: 'API keys and tokens', link: '/guides/api-keys' },
          { text: 'The Stair way to build', link: '/guides/the-stair-way' },
        ],
      },
      {
        text: group(icons.products, 'Products'),
        collapsed: true,
        items: [
          {
            text: 'Database',
            collapsed: true,
            items: [
              { text: 'Tables', link: '/database/tables' },
              { text: 'Connection string', link: '/database/connect' },
              { text: 'Read and write rows', link: '/guides/rows' },
              { text: 'Views', link: '/database/views' },
              { text: 'Partitions', link: '/database/partitions' },
              { text: 'Analytical tables', link: '/guides/lake' },
              { text: 'Synced tables', link: '/guides/synced-tables' },
              { text: 'Project document', link: '/guides/org-documents' },
            ],
          },
          { text: 'Functions', link: '/guides/functions' },
          { text: 'Files', link: '/guides/files' },
          { text: 'Schedules and pipelines', link: '/guides/pipelines' },
          { text: ee('Webhooks'), link: '/database/webhooks' },
          { text: ee('Connector sources'), link: enterprise('/enterprise/connectors') },
          {
            text: 'AI agents',
            collapsed: true,
            items: [
              { text: 'Ways to connect', link: '/guides/connect-agents' },
              { text: 'Connect an agent with MCP', link: '/guides/mcp' },
              { text: ee('Keys for apps and agents'), link: '/guides/agent-apps' },
              { text: ee('Hosted MCP'), link: enterprise('/enterprise/hosted-mcp') },
            ],
          },
        ],
      },
      {
        text: group(icons.develop, 'Develop and deploy'),
        collapsed: true,
        items: [
          { text: 'Local development', link: '/local-development/' },
          { text: 'CLI: getting started', link: '/local-development/cli-getting-started' },
          { text: 'CLI workflows', link: '/local-development/cli-workflows' },
          { text: 'Managing configuration', link: '/local-development/configuration' },
          { text: 'Declare and deploy', link: '/guides/sdk-deploy' },
          { text: 'Query from your code', link: '/guides/client' },
        ],
      },
      {
        text: group(icons.manage, 'Run and manage'),
        collapsed: true,
        items: [
          { text: 'Access control', link: '/guides/access-control' },
          { text: 'Access tokens', link: '/guides/access-tokens' },
          { text: 'Sign-in and tokens', link: '/guides/security' },
          { text: 'Replication', link: '/database/replication' },
          { text: 'Monitor replication', link: '/database/replication-monitoring' },
          { text: 'Copy tables out', link: '/guides/sinks' },
          { text: 'Execution log', link: '/guides/logs' },
          { text: 'Usage', link: '/guides/usage' },
        ],
      },
      {
        text: group(icons.server, 'Self-hosting'),
        collapsed: true,
        items: [
          { text: 'Overview', link: '/self-hosting/' },
          { text: 'Docker', link: '/self-hosting/docker' },
          { text: 'Keys', link: '/self-hosting/keys' },
          { text: 'Local install security', link: '/self-hosting/local-security' },
          { text: 'S3 storage', link: '/self-hosting/s3' },
          { text: 'Docker Hub image', link: '/guides/docker' },
          { text: 'Processes and failover', link: '/guides/deployment' },
          { text: 'Postgres requirements', link: '/guides/postgres' },
          { text: 'Neon', link: '/postgres/neon' },
          { text: 'Supabase', link: '/postgres/supabase' },
          { text: 'Enterprise edition', link: enterprise('/enterprise/') },
        ],
      },
      {
        text: group(icons.reference, 'Reference'),
        collapsed: true,
        items: [
          { text: 'Table API', link: '/reference/api' },
          { text: 'Command line', link: '/reference/cli' },
          { text: 'MCP tools', link: '/reference/mcp' },
          { text: 'Configuration', link: '/reference/configuration' },
          { text: 'Releasing the SDK', link: '/guides/releasing-sdk' },
        ],
      },
      { text: 'Core concepts', link: '/concepts' },
      { text: 'Architecture', link: '/architecture' },
      { text: 'What works today', link: '/status' },
    ],
    search: { provider: 'local' },
    outline: [2, 3],
    footer: {
      message: 'Released under the Apache 2.0 license.',
      copyright: 'Copyright 2026 Juan Martin Varela',
    },
  },
})
