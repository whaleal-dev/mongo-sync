import {themes as prismThemes} from 'prism-react-renderer';
import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';

/** 公开文档站：https://docs.whaleal.com/mongo-sync/ */
const siteUrl = process.env.DOCS_SITE_URL ?? 'https://docs.whaleal.com';
const siteBaseUrl = process.env.DOCS_SITE_BASE_URL ?? '/mongo-sync/';

const config: Config = {
  title: 'mongo-sync MongoDB 数据同步工具 | Whaleal 文档',
  tagline: 'MongoDB 数据同步工具 · 全量 + 增量 · DDL 跟随 · 多库表过滤',
  favicon: 'img/favicon.png',
  future: {v4: true},
  url: siteUrl,
  baseUrl: siteBaseUrl,
  organizationName: 'whaleal-dev',
  projectName: 'mongo-sync',
  onBrokenLinks: 'throw',

  // 手册是纯 GFM Markdown：正文里有 <version>、<hash> 这类占位符和原生 HTML 横幅。
  // 按 MDX 解析会把它们当成 JSX 表达式而构建失败，所以显式声明用 CommonMark。
  markdown: {format: 'md'},

  i18n: {
    defaultLocale: 'zh-Hans',
    locales: ['zh-Hans'],
  },
  presets: [
    [
      'classic',
      {
        docs: {
          routeBasePath: 'docs',
          sidebarPath: './sidebars.ts',
          // 站点内容由 scripts/sync-docs.mjs 从仓库 doc/ 生成，编辑入口指回真源
          editUrl: 'https://github.com/whaleal-dev/mongo-sync/tree/main/doc/',
        },
        blog: false,
        theme: {
          customCss: './src/css/custom.css',
        },
      } satisfies Preset.Options,
    ],
  ],
  themes: [
    [
      require.resolve('@easyops-cn/docusaurus-search-local'),
      {
        hashed: true,
        language: ['zh', 'en'],
        indexDocs: true,
        indexBlog: false,
        docsRouteBasePath: 'docs',
        searchResultLimits: 10,
        searchResultContextMaxLength: 80,
      },
    ],
  ],
  themeConfig: {
    image: 'https://docs.whaleal.com/img/social-card.svg',
    navbar: {
      title: 'mongo-sync · Whaleal',
      logo: {
        alt: 'Whaleal',
        src: 'img/logo.svg',
      },
      items: [
        {
          type: 'docSidebar',
          sidebarId: 'tutorialSidebar',
          position: 'left',
          label: '使用手册',
        },
        {
          type: 'search',
          position: 'right',
        },
        {
          href: 'https://github.com/whaleal-dev/mongo-sync',
          label: 'GitHub',
          position: 'right',
        },
      ],
    },
    footer: {
      style: 'dark',
      links: [
        {
          title: '手册',
          items: [
            {label: '手册首页', to: '/docs/'},
            {label: '快速开始', to: '/docs/getting-started/quickstart'},
            {label: '配置项全解', to: '/docs/guide/configuration'},
            {label: '运行与排障', to: '/docs/guide/operations'},
          ],
        },
        {
          title: '资源',
          items: [
            {label: 'GitHub', href: 'https://github.com/whaleal-dev/mongo-sync'},
            {label: 'Issues', href: 'https://github.com/whaleal-dev/mongo-sync/issues'},
            {label: '仓库 README', href: 'https://github.com/whaleal-dev/mongo-sync#readme'},
            {label: '姊妹产品 rds-sync', href: 'https://docs.whaleal.com/rds-sync/'},
          ],
        },
        {
          title: '独立子站',
          items: [
            {label: 'quick-sms', href: 'https://docs.whaleal.com/quick-sms/'},
            {label: 'aihub', href: 'https://docs.whaleal.com/aihub/'},
            {label: 'mongo-sync', href: 'https://docs.whaleal.com/mongo-sync/'},
            {label: 'rds-sync', href: 'https://docs.whaleal.com/rds-sync/'},
            {label: 'mongo-analyzer', href: 'https://docs.whaleal.com/mongo-analyzer/'},
            {label: 'mongodb-exam-web', href: 'https://docs.whaleal.com/mongodb-exam-web/'},
            {label: 'IELTS 雅思学习', href: 'https://ielts.whaleal.com/'},
          ],
        },
        {
          title: 'Whaleal 站点',
          items: [
            {label: '官网', href: 'https://www.whaleal.com'},
            {label: '产品', href: 'https://www.whaleal.com/zh/products/'},
            {label: '消息平台', href: 'https://www.whaleal.com/zh/platform/'},
            {label: '渠道集成', href: 'https://www.whaleal.com/zh/integrations/'},
            {label: '定价', href: 'https://www.whaleal.com/zh/pricing/'},
            {label: '帮助中心', href: 'https://www.whaleal.com/zh/help/cart/'},
            {label: '控制台', href: 'https://console.whaleal.com'},
            {label: '弃单召回', href: 'https://cart.whaleal.com'},
          ],
        },
      ],
      copyright: `Copyright (c) ${new Date().getFullYear()} Whaleal. All rights reserved.`,
    },
    prism: {
      theme: prismThemes.github,
      darkTheme: prismThemes.dracula,
      additionalLanguages: ['java', 'bash', 'json', 'properties'],
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
