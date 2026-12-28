import {themes as prismThemes} from 'prism-react-renderer';
import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';

/** 公开文档站：https://docs.whaleal.com/mongo-sync/ */
const siteUrl = process.env.DOCS_SITE_URL ?? 'https://docs.whaleal.com';
const siteBaseUrl = process.env.DOCS_SITE_BASE_URL ?? '/mongo-sync/';

const config: Config = {
  title: 'mongo-sync 同步工具',
  tagline: 'MongoDB 数据同步工具 · 全量 + 增量 · DDL 跟随 · 多库表过滤',
  favicon: 'img/favicon.png',
  future: {v4: true},
  headTags: [
    {
      tagName: 'script',
      attributes: {type: 'application/ld+json'},
      innerHTML: JSON.stringify({
        '@context': 'https://schema.org',
        '@type': 'WebSite',
        name: 'mongo-sync MongoDB 数据同步工具',
        url: 'https://docs.whaleal.com/mongo-sync/',
        inLanguage: 'zh-CN',
        description: 'mongo-sync 是 MongoDB 数据同步工具：全量 + 增量、DDL 跟随、多库表过滤与数据校验；提供安装、配置、同步模式、控制面与排障手册。',
      }),
    },
    {
      // 百度统计（docs.whaleal.com 站点）：docs 域各站共用同一 ID。
      tagName: 'script',
      attributes: {},
      innerHTML: `var _hmt = _hmt || [];
if (location.hostname === 'docs.whaleal.com') {
(function() {
var hm = document.createElement("script");
hm.src = "https://hm.baidu.com/hm.js?a592df7e4a0c989182fad01e4332e365";
var s = document.getElementsByTagName("script")[0];
s.parentNode.insertBefore(hm, s);
})();
}`,
    },
  ],
  url: siteUrl,
  baseUrl: siteBaseUrl,
  organizationName: 'whaleal-dev',
  projectName: 'mongo-sync',
  // GA4：Docusaurus SPA 站内跳转不整页刷新，用 clientModule 的 onRouteDidUpdate
  // 统一上报 page_view（与 www/console 共用 G-JPFTDT5XS2，报表按 hostname 区分）。
  // GA4 + 百度统计 SPA 站内路由补报（百度统计首屏由 <head> hm.js 上报，故仅补站内跳转）
  clientModules: [
    require.resolve('./src/client/analytics.ts'),
    require.resolve('./src/client/baidu-tongji.ts'),
  ],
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
        },
        blog: false,
        theme: {
          customCss: './src/css/custom.css',
        },
        sitemap: {
          // 搜索页自带 noindex, follow，不能同时出现在 sitemap 里（信号自相矛盾）。
          ignorePatterns: ['**/search'],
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
        {type: 'search', position: 'right'},
        {href: 'https://www.whaleal.com', label: '官网', position: 'right'},
        {href: 'https://console.whaleal.com', label: '控制台', position: 'right'},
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
            {label: 'wdp', href: 'https://docs.whaleal.com/wdp/'},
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
            {label: '弃单挽回', href: 'https://www.whaleal.com/install/'},
          ],
        },
      ],
      copyright: `Copyright (c) ${new Date().getFullYear()} Whaleal. All rights reserved. · 沪ICP备16014802号-2`,
    },
    prism: {
      theme: prismThemes.github,
      darkTheme: prismThemes.dracula,
      additionalLanguages: ['java', 'bash', 'json', 'properties'],
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
