import type {SidebarsConfig} from '@docusaurus/plugin-content-docs';

/**
 * 侧边栏结构对应手册章节。
 * 文档内容由 scripts/sync-docs.mjs 从仓库 doc/ 生成，这里的 id 就是那批文件名（README.md → index.md）。
 */
const sidebars: SidebarsConfig = {
  tutorialSidebar: [
    'index',
    'intro',
    {
      type: 'category',
      label: '同步概念',
      items: ['concepts/overview'],
    },
    {
      type: 'category',
      label: '入门',
      items: ['getting-started/quickstart'],
    },
    {
      type: 'category',
      label: '使用指南',
      items: [
        'guide/configuration',
        'guide/sync-modes',
        'guide/api',
        'guide/verify',
        'guide/operations',
      ],
    },
    {
      type: 'category',
      label: '参考',
      items: ['ARCHITECTURE'],
    },
    {
      type: 'category',
      label: 'mongo-sync（原 DDT）手册',
      items: [
        'ddt/index',
        {
          type: 'category',
          label: '概述',
          items: [
            'ddt/introduction/architecture',
            'ddt/introduction/customer-case',
          ],
        },
        {
          type: 'category',
          label: '安装',
          items: [
            'ddt/install/requirement',
            'ddt/install/installation',
            'ddt/install/quick-start',
            'ddt/install/configuring',
          ],
        },
        {
          type: 'category',
          label: '用例',
          items: [
            'ddt/use-case/functional-test',
            'ddt/use-case/full-test',
            'ddt/use-case/real-time-test',
            'ddt/use-case/mongodb-version',
          ],
        },
      ],
    },
  ],
};

export default sidebars;
