# AIstock 双栏轻轨导航（F1）

## 背景与范围

按已确认的方案三统一全站外框与荐股工作台的配色。保留 ba8d8c939 的导航数据，用一列图标切换工作域，另一列展示域内页面或全站检索结果。

## 非目标

不调整分组、路由、权限、业务逻辑、后端接口或告警口径。不退役历史模块。旧页只适配浅色外框和可用宽度。

## Design Acceptance Index

- F-001 保留 11 组、54 项的原始名称、顺序、归属与链接，展示层使用单色图标和简短组标。
- F-002 柔和灰底与白面板，主区可收缩。常用桌面高度可访问全部分组，窄屏默认收起并可关闭抽屉。旧页文字保持可读，宽表在容器内滚动，参数可换行。
- F-003 按路径段最长匹配，页面和分组同步，跨组检索支持 Ctrl/⌘ K 与 Esc。
- F-004 桌面两处可折叠，刷新恢复偏好并保持服务端与首次客户端渲染一致。
- F-005 系统域和本地数据管理共享未确认告警。首轮立即读取，每轮结束后 60 秒再请求。等待达到 60 秒标记延迟，继续接收该轮结果，只有卸载时取消请求。

## 实施方案

保留 nav-groups.ts 为唯一目录。展示映射以组名和 href 为键，匹配先看完整路径，再看带斜杠边界的父路径。浏览其他分组不触发跳转。桌面偏好和临时抽屉独立。沿用 RootLayout 的 aside 与 main，移除旧荐股子页覆盖全局导航的媒体规则。LocalSIM 两个容器按主区实际宽度布局，取消对旧侧栏宽度的固定扣减。

## 风险

跨域父子路径可能同时命中，尤其是 RD 调度与系统监控。禁用浏览器存储时仅保留本次会话交互并报告读写失败。告警请求失败标识不可用，避免伪造零值。

## 验证方案

以原目录序列摘要核验全部条目，用 Playwright 从 QE 切换至 HMM，检查全站检索、刷新、折叠、窄屏和告警。同步 LocalSIM 原有宽度断言。静态构建与浏览器验证隔离业务服务。提交前执行类型、lint、构建、l0 和 F1 校验，交付核对 PR 当前提交的 CI verdict。

## 生产门禁

仅提交源码及 PR，等待 CI。无生产数据库操作、依赖安装、服务控制或运行时激活。

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
| --- | --- | --- | --- | --- |
| F-001 | src/lib/navigation/sidebar.ts | playwright test tests/hmm-evolution/sidebar-navigation.spec.ts，原目录摘要及全部精确、下钻匹配 | passed | |
| F-002 | globals.css, Sidebar.module.css, paper-v2.css, localsim.module.css, trading-workbench.module.css，实验设计、LLM 配置、自选股、调度及预测存储页 | playwright test tests/hmm-evolution/sidebar-layout.spec.ts，三页对比度 ≥ 4.5∶1，七页 1280/1024/900/768/390px、折叠、末列及高级配置。tests/paper-v2/localsim-trading-workbench.spec.ts 的 overview shows separate 验证桌面 280px、手机 60px、内容区 390px | passed | |
| F-003 | Sidebar.tsx, src/lib/navigation/sidebar.ts | playwright test tests/hmm-evolution/sidebar-navigation.spec.ts，QE 到 HMM 跳转与后退 | passed | |
| F-004 | Sidebar.tsx, Sidebar.module.css | playwright test tests/hmm-evolution/sidebar-navigation.spec.ts，折叠刷新、键盘展开和窄屏关闭 | passed | |
| F-005 | Sidebar.tsx, src/lib/navigation/data-alerts.ts | playwright test tests/hmm-evolution/sidebar-navigation.spec.ts，模拟时钟验证 65 秒慢响应双向变更、首轮悬挂、失败与恢复、卸载及迟到响应 | passed | |
